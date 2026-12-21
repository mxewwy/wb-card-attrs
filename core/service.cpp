#include "service.hpp"

#include <zlib.h>

#include <chrono>
#include <cstdio>
#include <set>

namespace wb {
using Code = grpc::StatusCode;
using Status = grpc::Status;
using Clock = std::chrono::steady_clock;
static auto elapsed(Clock::time_point t) {
  return std::chrono::duration_cast<std::chrono::microseconds>(Clock::now() - t)
      .count();
}
static Status uninitialized() {
  return {Code::FAILED_PRECONDITION, "call Init first"};
}
static Status guarded_error(const std::exception& e) {
  return {Code::INTERNAL, e.what()};
}
static std::string schema_hash(const Keys& keys) {
  std::string s = "format=1";
  std::set<std::string> names;
  for (const auto& k : keys) {
    if (k.name().empty() || !names.insert(k.name()).second)
      throw std::invalid_argument("duplicate or empty key");
    const char* type = nullptr;
    const char* enc = nullptr;
    if (k.type() == pb::KEY_TYPE_STRING &&
        (k.encoding() == pb::ENCODING_DICT ||
         k.encoding() == pb::ENCODING_SPARSE)) {
      type = "string";
      enc = k.encoding() == pb::ENCODING_DICT ? "dict" : "sparse";
    } else if (k.encoding() == pb::ENCODING_NUM &&
               (k.type() == pb::KEY_TYPE_FLOAT ||
                k.type() == pb::KEY_TYPE_INT)) {
      type = k.type() == pb::KEY_TYPE_INT ? "int" : "float";
      enc = "num";
    } else
      throw std::invalid_argument("unsupported key type/encoding");
    s += ";" + k.name() + ":" + type + ":" + enc;
  }
  char out[9];
  std::snprintf(out, sizeof(out), "%08x",
                static_cast<unsigned>(crc32_z(
                    0, reinterpret_cast<const Bytef*>(s.data()), s.size())));
  return out;
}
static bool same_keys(const Keys& a, const Keys& b) {
  if (a.size() != b.size()) return false;
  for (std::size_t i = 0; i < a.size(); ++i)
    if (a[i].name() != b[i].name() || a[i].type() != b[i].type() ||
        a[i].encoding() != b[i].encoding())
      return false;
  return true;
}
template <class M>
static void offsets_to(const Offsets& from, M* out) {
  for (auto [k, v] : from) (*out)[k] = v;
}

Status Service::Init(grpc::ServerContext*, const pb::InitRequest* q,
                     pb::InitResponse* r) try {
  Keys keys(q->keys().begin(), q->keys().end());
  std::lock_guard lock(writer_);
  auto cur = head_.load();
  if (cur && !same_keys(cur->keys, keys))
    return {Code::FAILED_PRECONDITION, "another catalog is initialized"};
  if (!cur) {
    auto n = std::make_shared<View>();
    n->schema = schema_hash(keys);
    n->base = std::make_shared<Table>(keys);
    config_.keys = keys;
    n->keys = std::move(keys);
    head_.store(n);
    cur = std::move(n);
  }
  r->set_schema_hash(cur->schema);
  r->set_loaded(cur->ready);
  offsets_to(cur->offsets, r->mutable_offsets());
  r->set_snapshot_version(cur->snap_version);
  r->set_snapshot_unix_ms(cur->snap_ms);
  return Status::OK;
} catch (const std::invalid_argument& e) {
  return {Code::INVALID_ARGUMENT, e.what()};
} catch (const std::exception& e) {
  return guarded_error(e);
}

Status Service::Bootstrap(grpc::ServerContext* ctx,
                          grpc::ServerReader<pb::BootstrapChunk>* stream,
                          pb::BootstrapResponse* r) try {
  auto start = Clock::now();
  std::lock_guard lock(writer_);
  auto cur = head_.load();
  if (!cur) return uninitialized();
  Builder b(cur->keys);
  pb::BootstrapChunk chunk;
  std::uint64_t pos = 0;
  Id applied = 0;
  while (stream->Read(&chunk)) {
    for (const auto& row : chunk.rows()) {
      if (pos >= missing)
        return {Code::OUT_OF_RANGE, "bootstrap position overflow"};
      if (b.insert(row))
        ++applied;
      else
        r->add_rejected(static_cast<Pos>(pos));
      ++pos;
    }
  }
  if (ctx->IsCancelled())
    return {Code::CANCELLED, "bootstrap stream was cancelled"};
  auto n = std::make_shared<View>();
  n->keys = cur->keys;
  n->schema = cur->schema;
  n->swaps = cur->swaps;
  n->base = b.finish();
  n->ready = true;
  n->rows = static_cast<Id>(n->base->live);
  r->set_applied(applied);
  r->set_rows(n->rows);
  publish(std::move(n));
  r->set_duration_us(elapsed(start));
  return Status::OK;
} catch (const std::invalid_argument& e) {
  return {Code::INVALID_ARGUMENT, e.what()};
} catch (const std::exception& e) {
  return guarded_error(e);
}

Status Service::State(grpc::ServerContext*, const pb::StateRequest* q,
                      pb::StateResponse* r) try {
  const auto v = head_.load();
  if (!v) return uninitialized();
  const auto x = resolve(*v->base, *v->delta, q->article());
  if (!x.exists() || x.deleted(*v->base)) return Status::OK;
  r->set_found(true);
  r->set_version(x.version(*v->base));
  r->set_source(x.delta ? pb::SOURCE_OVERLAY : pb::SOURCE_BASE);
  r->set_updated_at_unix_nano(x.delta ? x.delta->updated_at_unix_nano()
                                      : v->base->times[x.pos]);
  for (Pos k = 0; k < v->keys.size(); ++k)
    *r->add_cells() = x.cell(*v->base, k);
  return Status::OK;
} catch (const std::exception& e) {
  return guarded_error(e);
}

Status Service::Lookup(grpc::ServerContext*, const pb::LookupRequest* q,
                       pb::LookupResponse* r) try {
  const auto v = head_.load();
  if (!v) return uninitialized();
  std::vector<Slot> slots;
  slots.reserve(q->articles_size());
  for (auto a : q->articles()) {
    auto x = resolve(*v->base, *v->delta, a);
    if (!x.exists() || x.deleted(*v->base)) {
      r->add_not_found(checked_pos(slots.size()));
      x = {};
    }
    slots.push_back(x);
  }
  for (auto k : q->keys()) {
    if (k >= v->keys.size())
      return {Code::INVALID_ARGUMENT, "unknown key index"};
    auto* out = r->add_columns();
    std::unordered_map<std::string, int> dict;
    const auto enc = v->keys[k].encoding();
    // Set oneof even for an empty batch.
    auto* d = enc == pb::ENCODING_DICT ? out->mutable_dict() : nullptr;
    auto* n = enc == pb::ENCODING_NUM ? out->mutable_num() : nullptr;
    auto* s = enc == pb::ENCODING_SPARSE ? out->mutable_sparse() : nullptr;
    for (Pos i = 0; i < slots.size(); ++i) {
      auto c = slots[i].exists() ? slots[i].cell(*v->base, k) : pb::Cell();
      bool present = c.status() == pb::CELL_STATUS_PRESENT,
           bad = c.status() == pb::CELL_STATUS_UNPARSED;
      if (d) {
        int idx = bad ? -2 : -1;
        if (present) {
          auto [it, fresh] = dict.emplace(c.str_value(), d->dict_size());
          if (fresh) d->add_dict(it->first);
          idx = it->second;
        }
        d->add_idx(idx);
      } else if (n) {
        n->add_valid(present);
        n->add_val(v->keys[k].type() == pb::KEY_TYPE_INT ? c.int_value()
                                                         : c.float_value());
        if (bad) n->add_unparsed(i);
      } else if (s) {
        if (present) {
          s->add_present(i);
          s->add_value(c.str_value());
        } else if (bad)
          s->add_unparsed(i);
      }
    }
  }
  return Status::OK;
} catch (const std::exception& e) {
  return guarded_error(e);
}

Status Service::Apply(grpc::ServerContext*, const pb::ApplyRequest* q,
                      pb::ApplyResponse* r) try {
  std::lock_guard lock(writer_);
  const auto cur = head_.load();
  if (!cur) return uninitialized();
  auto n = std::make_shared<View>(*cur);
  std::shared_ptr<Delta> d;
  if (q->rows_size()) d = std::make_shared<Delta>(*cur->delta);
  for (const auto& row : q->rows()) {
    if (!valid_row(row, n->keys))
      return {Code::INVALID_ARGUMENT, "row does not match key catalog"};
    const auto prev = resolve(*n->base, *d, row.article());
    const auto known = prev.exists() ? prev.version(*n->base) : 0;
    r->add_known_versions(known);
    if (prev.exists() && known >= row.version()) {
      r->add_results(known == row.version() ? pb::DECISION_DUPLICATE
                                            : pb::DECISION_STALE);
      continue;
    }
    const bool was = prev.exists() && !prev.deleted(*n->base);
    n->rows += static_cast<int>(!row.deleted()) - static_cast<int>(was);
    (*d)[row.article()] = row;
    r->add_results(pb::DECISION_APPLIED);
    r->set_applied(r->applied() + 1);
  }
  if (d) n->delta = std::move(d);
  for (const auto& kv : q->offsets()) n->offsets[kv.first] = kv.second;
  r->set_rows(n->rows);
  r->set_overlay_rows(n->delta->size());
  publish(std::move(n));
  return Status::OK;
} catch (const std::exception& e) {
  return guarded_error(e);
}

Status Service::Stats(grpc::ServerContext*, const pb::StatsRequest*,
                      pb::StatsResponse* r) try {
  const auto v = head_.load();
  if (!v) return Status::OK;
  r->set_ready(v->ready);
  r->set_dataset_rows(v->rows);
  r->set_base_rows(v->base->articles.size());
  r->set_overlay_rows(v->delta->size());
  r->set_view_swaps_total(v->swaps);
  r->set_snapshot_version(v->snap_version);
  r->set_snapshot_unix_ms(v->snap_ms);
  offsets_to(v->offsets, r->mutable_offsets());
  const auto& b = *v->base;
  auto add = [&](const std::string& k, std::size_t size) {
    auto* c = r->add_column_bytes();
    c->set_column(k);
    c->set_bytes(size);
  };
  add("index", bytes(b.articles));
  add("version", bytes(b.versions));
  add("updated_at", bytes(b.times));
  add("deleted", bytes(b.deleted.data));
  std::size_t status = 0;
  for (const auto& c : b.cols) {
    status += bytes(c.status.data);
    add(c.key.name(), c.size_bytes());
  }
  add("status", status);
  return Status::OK;
} catch (const std::exception& e) {
  return guarded_error(e);
}

Status Service::WriteSnapshot(grpc::ServerContext*,
                              const pb::WriteSnapshotRequest* q,
                              pb::WriteSnapshotResponse* r) try {
  auto start = Clock::now();
  std::lock_guard lock(writer_);
  const auto cur = head_.load();
  if (!cur) return uninitialized();
  auto n = std::make_shared<View>(*cur);
  bool rebased = !cur->delta->empty();
  if (rebased) {
    Builder b(n->keys);
    merged(*cur->base, *cur->delta, [&](const pb::Row& row) { b.insert(row); });
    n->base = b.finish();
    n->delta = std::make_shared<Delta>();
  }
  auto ver =
      write_snapshot(config_, cur->schema, cur->snap_version, q->now_unix_ms(),
                     cur->offsets, [&](const auto& consume) {
                       for (Pos i = 0; i < n->base->articles.size(); ++i)
                         consume(n->base->row(i));
                     });
  n->snap_version = ver;
  n->snap_ms = q->now_unix_ms();
  r->set_version(ver);
  r->set_rows(n->rows);
  r->set_files(config_.partitions);
  r->set_rebased(rebased);
  r->set_dataset_rows(n->rows);
  r->set_overlay_rows(0);
  offsets_to(n->offsets, r->mutable_offsets());
  publish(std::move(n));
  r->set_duration_us(elapsed(start));
  return Status::OK;
} catch (const std::exception& e) {
  return guarded_error(e);
}

Status Service::LoadSnapshot(grpc::ServerContext*,
                             const pb::LoadSnapshotRequest*,
                             pb::LoadSnapshotResponse* r) try {
  std::lock_guard lock(writer_);
  const auto cur = head_.load();
  if (!cur) return uninitialized();
  auto loaded = load_snapshot(config_, cur->schema);
  *r = std::move(loaded.meta);
  if (r->result() == pb::LOAD_RESULT_OK) {
    Builder b(cur->keys);
    for (const auto& row : loaded.rows) b.insert(row);
    auto n = std::make_shared<View>(*cur);
    n->base = b.finish();
    n->delta = std::make_shared<Delta>();
    n->rows = static_cast<Id>(n->base->live);
    n->ready = true;
    n->offsets.clear();
    for (const auto& kv : r->offsets()) n->offsets[kv.first] = kv.second;
    n->snap_version = r->version();
    n->snap_ms = r->created_unix_ms();
    publish(std::move(n));
  }
  return Status::OK;
} catch (const std::exception& e) {
  return guarded_error(e);
}
}  // namespace wb
