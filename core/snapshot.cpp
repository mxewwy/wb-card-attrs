#include "snapshot.hpp"
#include "log.hpp"

#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <climits>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <limits>
#include <nlohmann/json.hpp>
#include <sstream>
#include <stdexcept>
#include <string_view>
#include <system_error>
#include <unordered_map>
#include <utility>

namespace wb {
namespace {
namespace pb = cardattrs::core::v1;
namespace fs = std::filesystem;
using Json = nlohmann::json;
using Bytes = std::string;
using Slice = std::string_view;
using Clock = std::chrono::steady_clock;

void check(bool ok, const char* message) {
  if (!ok) throw std::runtime_error(message);
}
uint64_t number(Slice s, uint64_t max) {
  uint64_t n = 0;
  auto r = std::from_chars(s.data(), s.data() + s.size(), n);
  check(!s.empty() && r.ec == std::errc{} && r.ptr == s.data() + s.size() &&
            (s.size() == 1 || s.front() != '0') && n <= max,
        "invalid unsigned integer");
  return n;
}
int64_t json_number(const Json& j) {
  check(j.is_number_integer() &&
            (!j.is_number_unsigned() || j.get<uint64_t>() <= INT64_MAX),
        "invalid JSON integer");
  auto n = j.get<int64_t>();
  check(n >= 0, "negative JSON integer");
  return n;
}
void append(Bytes& s, uint64_t v, unsigned bytes) {
  for (unsigned i = 0; i < bytes; ++i) {
    s.push_back(static_cast<char>(v & 255));
    v >>= 8;
  }
}
void bitset_append(Bytes& s, size_t index, unsigned bits, unsigned value) {
  size_t byte = index / (8 / bits);
  if (s.size() == byte) s += '\0';
  s[byte] = static_cast<char>(static_cast<unsigned char>(s[byte]) |
                              (value << ((index % (8 / bits)) * bits)));
}
size_t product(size_t n, size_t factor) {
  check(factor == 0 || n <= SIZE_MAX / factor, "block size overflow");
  return n * factor;
}
size_t packed_size(size_t n, size_t per_byte) {
  return n / per_byte + (n % per_byte != 0);
}
uint64_t at(Slice s, size_t pos, size_t width) {
  check(pos <= s.size() && width <= s.size() - pos, "truncated field");
  uint64_t x = 0;
  for (size_t i = 0; i < width; ++i)
    x |= uint64_t(static_cast<unsigned char>(s[pos + i])) << (8 * i);
  return x;
}
unsigned bits_at(Slice s, size_t index, unsigned bits) {
  unsigned n = 8 / bits;
  return (static_cast<unsigned char>(s[index / n]) >> ((index % n) * bits)) &
         ((1U << bits) - 1);
}
template <typename To, typename From>
To bit_copy(From from) {
  static_assert(sizeof(To) == sizeof(From));
  To out;
  std::memcpy(&out, &from, sizeof(out));
  return out;
}
static_assert(sizeof(double) == 8 && std::numeric_limits<double>::is_iec559);

std::string checksum(Slice s) {
  static const auto table = [] {
    std::array<uint32_t, 256> t{};
    for (uint32_t i = 0; i < t.size(); ++i) {
      auto x = i;
      for (int j = 0; j < 8; ++j) x = (x >> 1) ^ ((x & 1) ? 0xedb88320u : 0u);
      t[i] = x;
    }
    return t;
  }();
  uint32_t x = UINT32_MAX;
  for (unsigned char c : s) x = (x >> 8) ^ table[(x ^ c) & 255];
  std::ostringstream oss;
  oss << std::hex << std::setfill('0') << std::setw(8) << (x ^ UINT32_MAX);
  return oss.str();
}
size_t partition(int64_t article, int count) {
  uint64_t v = static_cast<uint64_t>(article), hash = 14695981039346656037ull;
  for (int i = 0; i < 8; ++i) {
    hash ^= v & 255;
    hash *= 1099511628211ull;
    v >>= 8;
  }
  return hash % count;
}
std::string filename(int part) {
  std::ostringstream oss;
  oss << "part-" << std::setw(3) << std::setfill('0') << part << ".bin";
  return oss.str();
}
std::string stamp(int64_t ms) {
  time_t t = ms / 1000 - (ms % 1000 < 0);
  std::tm tm{};
  char s[32];
  check(gmtime_r(&t, &tm) &&
            std::strftime(s, sizeof(s), "%Y-%m-%dT%H:%M:%SZ", &tm) == 20,
        "timestamp out of RFC3339 range");
  return s;
}
int64_t parse_stamp(const std::string& s) {
  std::tm tm{};
  char* end = strptime(s.c_str(), "%Y-%m-%dT%H:%M:%SZ", &tm);
  check(s.size() == 20 && end && end == s.data() + s.size(),
        "invalid created_at");
  int64_t ms = static_cast<int64_t>(timegm(&tm)) * 1000;
  check(stamp(ms) == s, "invalid calendar date");
  return ms;
}
void io_error(const fs::path& path) {
  throw std::system_error(errno, std::generic_category(), path.string());
}
class Descriptor {
 public:
  explicit Descriptor(int fd) : fd_(fd) {}
  Descriptor(const Descriptor&) = delete;
  Descriptor& operator=(const Descriptor&) = delete;
  ~Descriptor() {
    if (fd_ >= 0) ::close(fd_);
  }
  int fd() const { return fd_; }
  void finish(const fs::path& path) {
    if (::fsync(fd_) < 0) io_error(path);
    auto fd = std::exchange(fd_, -1);
    if (::close(fd) < 0) io_error(path);
  }

 private:
  int fd_;
};
void sync_dir(const fs::path& path) {
  Descriptor fd(::open(path.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC));
  if (fd.fd() < 0) io_error(path);
  fd.finish(path);
}
void atomic_file(const fs::path& path, Slice bytes) {
  const fs::path tmp = path.string() + ".tmp";
  Descriptor fd(
      ::open(tmp.c_str(), O_EXCL | O_WRONLY | O_CREAT | O_CLOEXEC, 0644));
  if (fd.fd() < 0) io_error(tmp);
  while (!bytes.empty()) {
    auto n =
        ::write(fd.fd(), bytes.data(), std::min(bytes.size(), size_t(1) << 30));
    if (n < 0 && errno == EINTR) continue;
    if (n < 0) io_error(tmp);
    check(n > 0, "empty write");
    bytes.remove_prefix(static_cast<size_t>(n));
  }
  fd.finish(tmp);
  fs::rename(tmp, path);
}
Bytes read_file(const fs::path& path) {
  check(fs::is_regular_file(fs::symlink_status(path)),
        "missing or non-regular file");
  size_t n = fs::file_size(path);
  check(n <= size_t(std::numeric_limits<std::streamsize>::max()),
        "file too large");
  Bytes bytes(n, '\0');
  std::ifstream input(path, std::ios::binary);
  check(input.good() &&
            bool(input.read(bytes.data(), static_cast<std::streamsize>(n))) &&
            input.peek() == std::char_traits<char>::eof(),
        "file unreadable or changed");
  return bytes;
}
std::vector<int64_t> versions(const fs::path& root) {
  std::vector<int64_t> v;
  if (!fs::exists(root)) return v;
  for (const auto& entry : fs::directory_iterator(root)) {
    if (!fs::is_directory(entry.symlink_status())) continue;
    auto s = entry.path().filename().string();
    int64_t ver = 0;
    auto r = std::from_chars(s.data(), s.data() + s.size(), ver);
    if (r.ec == std::errc{} && r.ptr == s.data() + s.size() && ver > 0 &&
        s == std::to_string(ver))
      v.push_back(ver);
  }
  std::sort(v.rbegin(), v.rend());
  return v;
}

// Common fixed blocks: articles, versions, timestamps, deleted and packed
// statuses. Value blocks follow Init key order; dict and sparse take two
// blocks, numbers one.
enum class Kind { Dict, Int, Float, Sparse };
Kind kind(const pb::Key& k) {
  if (k.encoding() == pb::ENCODING_DICT && k.type() == pb::KEY_TYPE_STRING)
    return Kind::Dict;
  if (k.encoding() == pb::ENCODING_SPARSE && k.type() == pb::KEY_TYPE_STRING)
    return Kind::Sparse;
  if (k.encoding() == pb::ENCODING_NUM && k.type() == pb::KEY_TYPE_INT)
    return Kind::Int;
  if (k.encoding() == pb::ENCODING_NUM && k.type() == pb::KEY_TYPE_FLOAT)
    return Kind::Float;
  throw std::runtime_error("unsupported column type/encoding");
}
struct Column {
  explicit Column(Kind k) : k(k) {
    if (k == Kind::Sparse) append(first, 0, 4);
  }
  Kind k;
  Bytes first, second;
  std::unordered_map<std::string, uint16_t> dict;
  void add(const pb::Cell* cell) {
    switch (k) {
      case Kind::Int:
        append(first, cell ? static_cast<uint32_t>(cell->int_value()) : 0, 4);
        break;
      case Kind::Float:
        append(first, cell ? bit_copy<uint64_t>(cell->float_value()) : 0, 8);
        break;
      case Kind::Dict: {
        uint16_t id = 0;
        if (cell) {
          const auto& str = cell->str_value();
          auto it = dict.find(str);
          if (it == dict.end()) {
            check(dict.size() <= UINT16_MAX && str.size() <= UINT32_MAX,
                  "dictionary index/length overflow");
            id = static_cast<uint16_t>(dict.size());
            dict.emplace(str, id);
            append(first, str.size(), 4);
            first += str;
          } else
            id = it->second;
        }
        append(second, id, 2);
        break;
      }
      case Kind::Sparse:
        if (cell) {
          check(cell->str_value().size() <= UINT32_MAX - second.size(),
                "sparse arena overflow");
          second += cell->str_value();
        }
        append(first, second.size(), 4);
        break;
    }
  }
};
struct Part {
  explicit Part(const SnapConfig& cfg) {
    for (auto& k : cfg.keys) cols.emplace_back(kind(k));
  }
  size_t n = 0, live = 0;
  std::array<Bytes, 5> fixed;
  std::vector<Column> cols;
  void add(const pb::Row& r) {
    check(r.deleted() || static_cast<size_t>(r.cells_size()) == cols.size(),
          "row/catalog size mismatch");
    append(fixed[0], r.article(), 8);
    append(fixed[1], r.version(), 8);
    append(fixed[2], r.updated_at_unix_nano(), 8);
    bitset_append(fixed[3], n, 1, r.deleted());
    for (size_t i = 0; i < cols.size(); ++i) {
      const auto* cell = r.deleted() ? nullptr : &r.cells(static_cast<int>(i));
      auto status = cell ? cell->status() : pb::CELL_STATUS_ABSENT;
      check(status >= pb::CELL_STATUS_ABSENT &&
                status <= pb::CELL_STATUS_UNPARSED,
            "unknown cell status");
      bitset_append(fixed[4], n * cols.size() + i, 2, status);
      cols[i].add(status == pb::CELL_STATUS_PRESENT ? cell : nullptr);
    }
    ++n;
    if (!r.deleted()) ++live;
  }
  Bytes encode() const {
    size_t count = fixed.size();
    for (const auto& c : cols)
      count += 1 + (c.k == Kind::Dict || c.k == Kind::Sparse);
    check(count <= UINT32_MAX, "too many blocks");
    Bytes out = "CATC";
    append(out, 1, 4);
    append(out, n, 8);
    append(out, count, 4);
    auto block = [&](const Bytes& b) {
      append(out, b.size(), 8);
      out += b;
    };
    for (const auto& b : fixed) block(b);
    for (const auto& c : cols) {
      if (c.k == Kind::Dict) {
        append(out, c.first.size() + 4, 8);
        append(out, c.dict.size(), 4);
        out += c.first;
        block(c.second);
      } else {
        block(c.first);
        if (c.k == Kind::Sparse) block(c.second);
      }
    }
    return out;
  }
};

struct Reader {
  Slice rest;
  Slice take(uint64_t n) {
    check(n <= rest.size(), "truncated block");
    auto out = rest.substr(0, static_cast<size_t>(n));
    rest.remove_prefix(out.size());
    return out;
  }
  uint64_t integer(unsigned width) { return at(take(width), 0, width); }
  Slice block() { return take(integer(8)); }
};

int64_t decode(Slice bytes, const SnapConfig& cfg, int part,
               std::vector<pb::Row>& result) {
  Reader r{bytes};
  check(r.take(4) == "CATC" && r.integer(4) == 1, "unknown partition format");
  auto count = r.integer(8);
  check(count <= SIZE_MAX && count <= bytes.size() / 24,
        "impossible partition row count");
  size_t n = static_cast<size_t>(count), nfields = cfg.keys.size(),
         expected = 5;
  for (const auto& k : cfg.keys)
    expected += 1 + (kind(k) == Kind::Dict || kind(k) == Kind::Sparse);
  check(r.integer(4) == expected, "wrong block count");
  auto articles = r.block(), versions = r.block(), timestamps = r.block(),
       deleted = r.block(), states = r.block();
  check(articles.size() == product(n, 8) &&
            versions.size() == articles.size() &&
            timestamps.size() == articles.size() &&
            deleted.size() == packed_size(n, 8) &&
            states.size() == packed_size(product(n, nfields), 4),
        "wrong fixed block length");
  size_t begin = result.size();
  int64_t visible = 0;
  check(n <= result.max_size() - begin, "row count overflow");
  result.resize(begin + n);
  for (size_t i = 0; i < n; ++i) {
    auto& row = result[begin + i];
    int64_t a = bit_copy<int64_t>(at(articles, 8 * i, 8));
    check((i == 0 || a > result[begin + i - 1].article()) &&
              partition(a, cfg.partitions) == static_cast<size_t>(part),
          "article order or partition mismatch");
    row.set_article(a);
    row.set_version(bit_copy<int64_t>(at(versions, 8 * i, 8)));
    row.set_updated_at_unix_nano(bit_copy<int64_t>(at(timestamps, 8 * i, 8)));
    row.set_deleted(bits_at(deleted, i, 1));
    if (!row.deleted()) {
      row.mutable_cells()->Reserve(static_cast<int>(nfields));
      ++visible;
    }
    for (size_t j = 0; j < nfields; ++j) {
      auto s = bits_at(states, i * nfields + j, 2);
      check(s <= pb::CELL_STATUS_UNPARSED && (!row.deleted() || s == 0),
            "invalid cell status");
      if (!row.deleted())
        row.add_cells()->set_status(static_cast<pb::CellStatus>(s));
    }
  }
  for (size_t j = 0; j < nfields; ++j) {
    auto k = kind(cfg.keys[j]);
    auto values = r.block();
    std::vector<Slice> dict;
    Slice arena;
    size_t width = 0;
    if (k == Kind::Dict) {
      Reader d{values};
      size_t num = d.integer(4);
      check(num <= UINT16_MAX + 1u && num <= d.rest.size() / 4,
            "invalid dictionary count");
      dict.reserve(num);
      for (size_t v = 0; v < num; ++v) dict.push_back(d.take(d.integer(4)));
      check(d.rest.empty(), "dictionary trailing bytes");
      values = r.block();
      width = 2;
    } else if (k == Kind::Sparse) {
      arena = r.block();
      check(values.size() == product(n + 1, 4) && at(values, 0, 4) == 0 &&
                at(values, n * 4, 4) == arena.size(),
            "sparse arena length mismatch");
    } else
      width = k == Kind::Int ? 4 : 8;
    if (width)
      check(values.size() == product(n, width), "wrong value block length");
    for (size_t i = 0; i < n; ++i) {
      auto& row = result[begin + i];
      auto present =
          bits_at(states, i * nfields + j, 2) == pb::CELL_STATUS_PRESENT;
      pb::Cell* cell =
          present ? row.mutable_cells(static_cast<int>(j)) : nullptr;
      if (k == Kind::Sparse) {
        size_t a = at(values, i * 4, 4), b = at(values, (i + 1) * 4, 4);
        check(a <= b && b <= arena.size() && (cell || a == b),
              "sparse offset out of range");
        if (cell) cell->set_str_value(arena.data() + a, b - a);
      } else {
        auto v = at(values, i * width, width);
        if (!cell) continue;
        if (k == Kind::Dict) {
          check(v < dict.size(), "dictionary index out of range");
          cell->set_str_value(dict[v].data(), dict[v].size());
        } else if (k == Kind::Int)
          cell->set_int_value(bit_copy<int32_t>(static_cast<uint32_t>(v)));
        else
          cell->set_float_value(bit_copy<double>(v));
      }
    }
  }
  check(r.rest.empty(), "partition trailing bytes");
  return visible;
}

void validate_config(const SnapConfig& cfg) {
  check(!cfg.dir.empty() && cfg.partitions > 0 && cfg.keep > 0 &&
            cfg.keys.size() <= INT_MAX,
        "invalid snapshot configuration");
}
bool has_manifest(const fs::path& path) {
  // A directory or unreadable file named manifest.json is a failed attempt, not
  // an incomplete write.
  return fs::symlink_status(path / "manifest.json").type() !=
         fs::file_type::not_found;
}
void record(pb::LoadSnapshotResponse& meta, int64_t v, pb::AttemptResult result,
            Clock::time_point start) {
  auto* a = meta.add_attempts();
  a->set_version(v);
  a->set_result(result);
  a->set_duration_us(std::chrono::duration_cast<std::chrono::microseconds>(
                         Clock::now() - start)
                         .count());
}
}  // namespace

int64_t write_snapshot(const SnapConfig& cfg, const std::string& schema,
                       int64_t last_version, int64_t now_ms,
                       const Offsets& offsets, const SnapshotScan& scan) {
  validate_config(cfg);
  fs::path root(cfg.dir);
  fs::create_directories(root);
  auto old = versions(root);
  int64_t high = std::max(last_version, old.empty() ? int64_t(0) : old.front());
  check(high >= 0 && high < INT64_MAX, "snapshot version overflow");
  const auto ver = high + 1;
  std::vector<Part> parts;
  parts.reserve(cfg.partitions);
  for (int i = 0; i < cfg.partitions; ++i) parts.emplace_back(cfg);
  bool seen = false;
  int64_t last = 0;
  scan([&](const pb::Row& row) {
    check(!seen || last < row.article(),
          "snapshot enumeration not strictly ordered");
    seen = true;
    last = row.article();
    parts[partition(last, cfg.partitions)].add(row);
  });

  auto dir = root / std::to_string(ver);
  check(fs::create_directory(dir), "snapshot version already exists");
  sync_dir(root);
  Json m{{"schema_hash", schema},
         {"version", ver},
         {"created_at", stamp(now_ms)},
         {"kafka_offsets", Json::object()},
         {"files", Json::array()}};
  for (const auto& [p, off] : offsets) {
    check(p >= 0 && off >= 0, "negative partition/offset");
    m["kafka_offsets"][std::to_string(p)] = off;
  }
  for (int i = 0; i < cfg.partitions; ++i) {
    auto name = filename(i);
    auto bytes = parts[i].encode();
    atomic_file(dir / name, bytes);
    m["files"].push_back(
        {{"name", name}, {"crc32", checksum(bytes)}, {"rows", parts[i].live}});
  }
  // Persist the partition renames *before* making the manifest visible.
  sync_dir(dir);
  atomic_file(dir / "manifest.json", m.dump(2) + "\n");
  sync_dir(dir);

  // The committed version must not be reported as failed because of post-commit
  // housekeeping. Keep the configured newest complete versions. Orphan
  // directories are never readable versions.
  size_t kept = 1;
  bool kept_previous_schema = false;
  for (auto v : old) {
    try {
      auto path = root / std::to_string(v);
      if (has_manifest(path)) {
        // A manifest from another catalog is not part of the current
        // retention count. Pin the latest complete version of that catalog
        // for rollback. The operator removes it after the rollback window
        // and after verifying that Kafka still retains the required offsets.
        bool foreign = false;
        try {
          const auto manifest = Json::parse(read_file(path / "manifest.json"));
          foreign = manifest.at("schema_hash").get<std::string>() != schema;
        } catch (const std::exception&) {
          // A damaged manifest counts against ordinary retention, as before.
        }
        if (foreign) {
          if (!kept_previous_schema) {
            kept_previous_schema = true;
            continue;
          }
        } else if (kept++ < static_cast<size_t>(cfg.keep)) {
          continue;
        }
      }
      fs::remove_all(path);
    } catch (const fs::filesystem_error& e) {
      // Retry cleanup on the next commit; the new version is committed.
      log_line("warn", "snapshot_prune_failed", e.what());
    }
  }
  return ver;
}

Loaded load_snapshot(const SnapConfig& cfg, const std::string& schema) {
  Loaded out;
  auto start = Clock::now();
  out.meta.set_result(pb::LOAD_RESULT_NONE);
  try {
    validate_config(cfg);
    const fs::path root(cfg.dir);
    for (int64_t ver : versions(root)) {
      auto dir = root / std::to_string(ver);
      if (!has_manifest(dir)) continue;
      auto attempt = Clock::now();
      try {
        auto m = Json::parse(read_file(dir / "manifest.json"));
        check(json_number(m.at("version")) == ver, "manifest version mismatch");
        auto ts = parse_stamp(m.at("created_at").get<std::string>());
        const auto& files = m.at("files");
        check(files.is_array() &&
                  files.size() == static_cast<size_t>(cfg.partitions),
              "wrong file count");
        Offsets offsets;
        const auto& om = m.at("kafka_offsets");
        check(om.is_object(), "kafka_offsets is not an object");
        for (auto it = om.begin(); it != om.end(); ++it)
          offsets.emplace(number(it.key(), INT32_MAX), json_number(it.value()));
        const auto recorded_schema = m.at("schema_hash").get<std::string>();
        std::map<std::string, const Json*> entries;
        for (const auto& f : files) {
          auto name = f.at("name").get<std::string>();
          check(entries.emplace(name, &f).second, "duplicate partition file");
          (void)json_number(f.at("rows"));
        }
        // Verify all files even on a catalog mismatch: corruption takes
        // precedence. On a matching schema stage decoded rows privately;
        // publish only after final validation.
        std::vector<pb::Row> candidate;
        int64_t live = 0;
        for (int p = 0; p < cfg.partitions; ++p) {
          auto name = filename(p);
          const auto& f = *entries.at(name);
          auto bytes = read_file(dir / name);
          check(f.at("crc32").get<std::string>() == checksum(bytes),
                "partition checksum mismatch");
          if (recorded_schema == schema) {
            auto visible = decode(bytes, cfg, p, candidate);
            check(visible == json_number(f.at("rows")),
                  "manifest visible row count mismatch");
            live += visible;
          }
        }
        if (recorded_schema != schema) {
          record(out.meta, ver, pb::ATTEMPT_RESULT_SCHEMA_MISMATCH, attempt);
          continue;
        }
        std::sort(candidate.begin(), candidate.end(),
                  [](const auto& a, const auto& b) {
                    return a.article() < b.article();
                  });
        for (auto [p, off] : offsets) (*out.meta.mutable_offsets())[p] = off;
        out.rows = std::move(candidate);
        out.meta.set_result(pb::LOAD_RESULT_OK);
        out.meta.set_version(ver);
        out.meta.set_rows(live);
        out.meta.set_created_unix_ms(ts);
        record(out.meta, ver, pb::ATTEMPT_RESULT_OK, attempt);
        return out;
      } catch (const std::bad_alloc&) {
        throw;  // resource exhaustion is not a corrupt snapshot
      } catch (const std::exception&) {
        record(out.meta, ver, pb::ATTEMPT_RESULT_CRC_MISMATCH, attempt);
      }
    }
  } catch (const std::exception& e) {
    out.meta.set_error(e.what());
  }
  record(out.meta, 0, pb::ATTEMPT_RESULT_MISSING, start);
  return out;
}
}  // namespace wb
