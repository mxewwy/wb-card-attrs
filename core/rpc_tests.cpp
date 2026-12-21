#include <grpcpp/grpcpp.h>

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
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
int main() try {
  Temp t;
  run(t.path);
  std::cout
      << "gRPC integration tests passed (8 RPCs, restart, CRC fallback)\n";
} catch (const std::exception& e) {
  std::cerr << e.what() << '\n';
  return 1;
}
