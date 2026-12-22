#include <grpcpp/grpcpp.h>
#include <zlib.h>

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <iterator>
#include <sstream>
#include <nlohmann/json.hpp>
#include <stdexcept>

#include "service.hpp"
namespace fs = std::filesystem;
using namespace wb;
static void check(bool result, const char* msg) {
  if (!result) throw std::runtime_error(msg);
}
struct Fixture {
  Service svc;
  std::unique_ptr<grpc::Server> server;
  std::unique_ptr<pb::Core::Stub> client;
  explicit Fixture(const std::string& dir) : svc({dir, 8, 2, {}}) {
    int port = 0;
    grpc::ServerBuilder b;
    b.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
    b.RegisterService(&svc);
    server = b.BuildAndStart();
    check(server != nullptr && port != 0, "bind loopback");
    client = pb::Core::NewStub(
        grpc::CreateChannel("127.0.0.1:" + std::to_string(port),
                            grpc::InsecureChannelCredentials()));
  }
  ~Fixture() {
    if (server) server->Shutdown();
  }
};
struct Temp {
  std::string path;
  Temp() {
    char dir[] = "/tmp/card-attrs-test-XXXXXX";
    if (!mkdtemp(dir)) throw std::runtime_error("mkdtemp");
    path = dir;
  }
  ~Temp() {
    std::error_code e;
    fs::remove_all(path, e);
  }
};
template <class Q, class R, class Method>
auto call(Fixture& f, Method method, const Q& q, R& r) {
  grpc::ClientContext ctx;
  ctx.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
  return ((*f.client).*method)(&ctx, q, &r);
}
static pb::InitRequest catalog() {
  pb::InitRequest init;
  for (auto [name, type, enc] :
       std::vector<std::tuple<std::string, pb::KeyType, pb::Encoding>>{
           {"country", pb::KEY_TYPE_STRING, pb::ENCODING_DICT},
           {"items_in_pack", pb::KEY_TYPE_INT, pb::ENCODING_NUM},
           {"weight_kg", pb::KEY_TYPE_FLOAT, pb::ENCODING_NUM},
           {"certificate_code", pb::KEY_TYPE_STRING, pb::ENCODING_SPARSE}}) {
    auto* k = init.add_keys();
    k->set_name(name);
    k->set_type(type);
    k->set_encoding(enc);
  }
  return init;
}
static pb::Row rec(Id a, Id v) {
  pb::Row r;
  r.set_article(a);
  r.set_version(v);
  r.set_updated_at_unix_nano(1700000000000000001);
  r.add_cells()->set_status(pb::CELL_STATUS_UNPARSED);
  r.add_cells()->set_status(pb::CELL_STATUS_PRESENT);
  auto* n = r.add_cells();
  n->set_status(pb::CELL_STATUS_PRESENT);
  n->set_float_value(18.4);
  r.add_cells()->set_status(pb::CELL_STATUS_PRESENT);
  return r;
}
static auto load(Fixture& f) {
  pb::LoadSnapshotResponse res;
  check(call(f, &pb::Core::Stub::LoadSnapshot, pb::LoadSnapshotRequest{}, res)
            .ok(),
        "LoadSnapshot");
  return res;
}
static void init(Fixture& f) {
  pb::InitResponse ir;
  check(call(f, &pb::Core::Stub::Init, catalog(), ir).ok(), "Init");
  check(ir.schema_hash() == "ef40a7b7", "schema hash");
}
static std::string test_crc(const std::string& bytes) {
  std::ostringstream s;
  s << std::hex << std::setfill('0') << std::setw(8)
    << crc32_z(0, reinterpret_cast<const Bytef*>(bytes.data()), bytes.size());
  return s.str();
}

static void snapshot_edges(const fs::path& original) {
  Temp tmp;
  const fs::path root(tmp.path);
  for (const char* v : {"2", "3"})
    fs::copy(original / v, root / v, fs::copy_options::recursive);
  fs::create_directory(root / "4");
  fs::copy_file(root / "3" / "part-000.bin", root / "4" / "part-000.bin");
  {
    Fixture f(tmp.path);
    init(f);
    const auto r = load(f);
    check(r.result() == pb::LOAD_RESULT_OK && r.version() == 3 &&
              r.offsets().at(2) == 13 && r.attempts_size() == 1 &&
              r.attempts(0).version() == 3 &&
              r.attempts(0).result() == pb::ATTEMPT_RESULT_OK,
          "ignore newer partial directory without manifest");
  }

  const auto manifest = root / "3" / "manifest.json";
  nlohmann::json m;
  { std::ifstream in(manifest); in >> m; }
  auto& entry = m.at("files").at(0);
  const auto part = root / "3" / entry.at("name").get<std::string>();
  std::ifstream in(part, std::ios::binary);
  std::string bytes((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>{});
  in.close();
  check(bytes.size() >= 8 && bytes.compare(0, 4, "CATC") == 0 &&
            static_cast<unsigned char>(bytes[4]) == 1 &&
            test_crc(bytes) == entry.at("crc32").get<std::string>(),
        "known format and CRC before editing fixture");
  bytes[4] = 2;  // format_version uint32 LE; the remaining layout is intact.
  entry["crc32"] = test_crc(bytes);
  {
    std::ofstream out(part, std::ios::binary | std::ios::trunc);
    out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    out.close();
    check(out.good(), "write partition with newer format");
  }
  {
    std::ofstream out(manifest);
    out << m.dump();
    out.close();
    check(out.good(), "write matching CRC");
  }
  Fixture f(tmp.path);
  init(f);
  const auto r = load(f);
  check(r.result() == pb::LOAD_RESULT_OK && r.version() == 2 &&
            r.rows() == 2 && r.offsets().at(2) == 12 && r.attempts_size() == 2 &&
            r.attempts(0).version() == 3 &&
            r.attempts(0).result() == pb::ATTEMPT_RESULT_CRC_MISMATCH &&
            r.attempts(1).version() == 2 &&
            r.attempts(1).result() == pb::ATTEMPT_RESULT_OK,
        "unsupported format with matching CRC falls back to prior offsets");
}

static void run(const std::string& dir) {
  using Stub = pb::Core::Stub;
  {
    Fixture f(dir);
    pb::StateResponse state;
    check(call(f, &Stub::State, pb::StateRequest{}, state).error_code() ==
              grpc::StatusCode::FAILED_PRECONDITION,
          "before Init");
    init(f);
    auto no = load(f);
    check(no.result() == pb::LOAD_RESULT_NONE && no.attempts_size() == 1,
          "empty snapshot directory");
    grpc::ClientContext cx;
    pb::BootstrapResponse br;
    auto stream = f.client->Bootstrap(&cx, &br);
    pb::BootstrapChunk one;
    *one.add_rows() = rec(11, 1);
    *one.add_rows() = rec(9, 2);
    check(stream->Write(one), "bootstrap first chunk");
    pb::BootstrapChunk two;
    *two.add_rows() = rec(11, 1);
    *two.add_rows() = rec(11, 3);
    *two.add_rows() = rec(11, 2);
    check(stream->Write(two), "bootstrap second chunk");
    stream->WritesDone();
    check(stream->Finish().ok() && br.rows() == 2 && br.applied() == 3 &&
              br.rejected_size() == 2 && br.rejected(0) == 2 &&
              br.rejected(1) == 4,
          "stream decisions");
    pb::LookupRequest q;
    for (auto a : {11, 111111, 11}) q.add_articles(a);
    for (auto k : {3, 0, 2, 1}) q.add_keys(k);
    pb::LookupResponse lr;
    check(call(f, &Stub::Lookup, q, lr).ok() && lr.not_found_size() == 1 &&
              lr.not_found(0) == 1,
          "lookup positions");
    check(lr.columns(0).sparse().present_size() == 2 &&
              lr.columns(0).sparse().value(0).empty(),
          "sparse empty value");
    check(
        lr.columns(1).dict().idx(0) == -2 && lr.columns(1).dict().idx(1) == -1,
        "dict sentinels");
    check(lr.columns(2).num().val(0) == 18.4 && lr.columns(3).num().valid(2) &&
              lr.columns(3).num().val(2) == 0,
          "float64 and valid zero");
    pb::ApplyRequest aq;
    (*aq.mutable_offsets())[2] = 10;
    pb::ApplyResponse ar;
    check(call(f, &Stub::Apply, aq, ar).ok() && ar.rows() == 2 &&
              ar.overlay_rows() == 0,
          "offsets-only Apply");
    for (int version = 1; version <= 3; ++version) {
      aq.Clear();
      ar.Clear();
      auto* rr = aq.add_rows();
      *rr = rec(9, version + 2);
      if (version == 3) {
        rr->set_deleted(true);
        rr->clear_cells();
      }
      *aq.add_rows() = *rr;
      (*aq.mutable_offsets())[2] = version + 10;
      check(call(f, &Stub::Apply, aq, ar).ok() &&
                ar.results(0) == pb::DECISION_APPLIED &&
                ar.results(1) == pb::DECISION_DUPLICATE,
            "sequenced Apply");
      pb::WriteSnapshotRequest w;
      w.set_now_unix_ms(1700000000123LL + version * 1000);
      pb::WriteSnapshotResponse wr;
      check(call(f, &Stub::WriteSnapshot, w, wr).ok() &&
                wr.version() == version && wr.files() == 8 && wr.rebased() &&
                wr.offsets().at(2) == 10 + version,
            "atomic snapshot");
    }
    pb::StatsResponse sr;
    check(call(f, &Stub::Stats, pb::StatsRequest{}, sr).ok() && sr.ready() &&
              sr.dataset_rows() == 1 && sr.base_rows() == 2 &&
              sr.overlay_rows() == 0,
          "Stats/tombstone");
    check(!fs::exists(fs::path(dir) / "1" / "manifest.json"), "retention");
  }
  {
    Fixture f(dir);
    init(f);
    auto l = load(f);
    check(l.result() == pb::LOAD_RESULT_OK && l.version() == 3 &&
              l.rows() == 1 && l.offsets().at(2) == 13,
          "load latest");
    pb::StateRequest q;
    q.set_article(9);
    pb::StateResponse r;
    check(call(f, &Stub::State, q, r).ok() && !r.found(), "restored tombstone");
    pb::ApplyRequest a;
    *a.add_rows() = rec(9, 2);
    pb::ApplyResponse st;
    check(call(f, &Stub::Apply, a, st).ok() &&
              st.results(0) == pb::DECISION_STALE && st.known_versions(0) == 5,
          "known tombstone version");
  }
  snapshot_edges(dir);
  {
    std::ofstream broken(fs::path(dir) / "3" / "part-000.bin",
                         std::ios::binary | std::ios::trunc);
    broken << "damaged";
  }
  {
    Fixture f(dir);
    init(f);
    auto l = load(f);
    check(l.attempts_size() == 2 &&
              l.attempts(0).result() == pb::ATTEMPT_RESULT_CRC_MISMATCH &&
              l.version() == 2 && l.rows() == 2 && l.offsets().at(2) == 12,
          "whole-version fallback");
    pb::StateRequest q;
    q.set_article(9);
    pb::StateResponse r;
    check(call(f, &Stub::State, q, r).ok() && r.found() && r.version() == 4 &&
              r.source() == pb::SOURCE_BASE,
          "fallback state");
  }
}
static void schema_hash_changes(const std::string& dir) {
  using Stub = pb::Core::Stub;
  for (int kind = 0; kind < 4; ++kind) {
    Fixture f(dir);
    auto q = catalog();
    if (kind == 0) q.mutable_keys(0)->set_name("country_new");
    if (kind == 1) q.mutable_keys(1)->set_type(pb::KEY_TYPE_FLOAT);
    if (kind == 2) q.mutable_keys(0)->set_encoding(pb::ENCODING_SPARSE);
    if (kind == 3) q.mutable_keys()->SwapElements(0, 1);
    pb::InitResponse a;
    check(call(f, &Stub::Init, q, a).ok() && a.schema_hash() != "ef40a7b7",
          "schema hash must change");
    pb::InitResponse b;
    check(call(f, &Stub::Init, q, b).ok() && b.schema_hash() == a.schema_hash(),
          "schema hash stable");
    check(call(f, &Stub::Init, catalog(), b).error_code() ==
              grpc::StatusCode::FAILED_PRECONDITION,
          "cannot change an initialized catalog");
  }
}
// Simulate a change of catalog hash without damaging the partition CRC.
static void change_schema(const fs::path& dir, int version) {
  auto path = dir / std::to_string(version) / "manifest.json";
  std::ifstream input(path);
  nlohmann::json m;
  input >> m;
  input.close();
  m["schema_hash"] = "00000000";
  std::ofstream output(path);
  output << m.dump();
}
static void schema_rollback(const std::string& dir) {
  using Stub = pb::Core::Stub;
  // A fresh run started with the catalog of the old schema.
  {
    Fixture f(dir);
    init(f);
    grpc::ClientContext ctx;
    pb::BootstrapResponse br;
    auto stream = f.client->Bootstrap(&ctx, &br);
    pb::BootstrapChunk chunk;
    *chunk.add_rows() = rec(11, 1);
    check(stream->Write(chunk), "schema bootstrap");
    stream->WritesDone();
    check(stream->Finish().ok(), "schema bootstrap finish");
    pb::ApplyRequest aq;
    (*aq.mutable_offsets())[2] = 7;
    pb::ApplyResponse ar;
    check(call(f, &Stub::Apply, aq, ar).ok(), "schema offsets");
    for (int i = 1; i <= 3; ++i) {
      pb::WriteSnapshotRequest w;
      w.set_now_unix_ms(1700000000000LL + i * 1000);
      pb::WriteSnapshotResponse wr;
      check(call(f, &Stub::WriteSnapshot, w, wr).ok(), "schema snapshot");
      if (i == 1) change_schema(dir, 1);
    }
    check(fs::exists(fs::path(dir) / "1" / "manifest.json"),
          "previous schema preserved beyond keep");
  }
  // With the current schema, skip a newer foreign version, return its own offsets.
  change_schema(dir, 3);
  {
    Fixture f(dir);
    init(f);
    auto l = load(f);
    check(l.result() == pb::LOAD_RESULT_OK && l.version() == 2 &&
              l.attempts(0).result() == pb::ATTEMPT_RESULT_SCHEMA_MISMATCH &&
              l.offsets().at(2) == 7, "schema mismatch fallback");
  }
  change_schema(dir, 2);
  {
    Fixture f(dir);
    init(f);
    auto l = load(f);
    check(l.result() == pb::LOAD_RESULT_NONE &&
              l.attempts_size() == 4 &&
              l.attempts(0).result() == pb::ATTEMPT_RESULT_SCHEMA_MISMATCH &&
              l.attempts(3).result() == pb::ATTEMPT_RESULT_MISSING,
          "only foreign snapshots require bootstrap");
  }
}
int main() try {
  Temp t;
  run(t.path);
  Temp schema;
  schema_hash_changes(schema.path);
  schema_rollback(schema.path);
  std::cout
      << "gRPC integration tests passed (8 RPCs, restart, CRC fallback)\n";
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
