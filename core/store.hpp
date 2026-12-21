#pragma once
#include <algorithm>
#include <cstdint>
#include <limits>
#include <map>
#include <memory>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "core/v1/core.pb.h"

namespace wb {
namespace pb = ::cardattrs::core::v1;
using Keys = std::vector<pb::Key>;
using Id = std::int64_t;
using Pos = std::uint32_t;
inline constexpr Pos missing = std::numeric_limits<Pos>::max();
inline Pos checked_pos(std::size_t n) {
  if (n >= missing)
    throw std::length_error("column exceeds 32-bit offset limit");
  return static_cast<Pos>(n);
}
template <class T>
std::size_t bytes(const std::vector<T>& v) {
  return v.capacity() * sizeof(T);
}

// Append-only packed 1- or 2-bit fields; reserved tail bits never imply
// PRESENT.
struct Bits {
  unsigned width;
  std::vector<std::uint8_t> data;
  explicit Bits(unsigned w) : width(w) {}
  void put(std::size_t p, unsigned value) {
    auto bit = p * width;
    if (bit / 8 == data.size()) data.push_back(0);
    data[bit / 8] |= static_cast<std::uint8_t>(value << (bit % 8));
  }
  unsigned get(std::size_t p) const {
    auto bit = p * width;
    return (data[bit / 8] >> (bit % 8)) & ((1u << width) - 1);
  }
};

// UTF-8 bytes live in a single pool; every string, including "", has a range.
struct Pool {
  std::vector<Pos> ends{0};
  std::vector<char> chars;
  Pos append(const std::string& value) {
    auto end = checked_pos(chars.size() + value.size());
    chars.insert(chars.end(), value.begin(), value.end());
    ends.push_back(end);
    return checked_pos(ends.size() - 2);
  }
  std::string get(Pos i) const {
    auto n = ends[i + 1] - ends[i];
    return n ? std::string(chars.data() + ends[i], n) : std::string();
  }
  void seal() {
    ends.shrink_to_fit();
    chars.shrink_to_fit();
  }
  std::size_t size_bytes() const { return bytes(ends) + bytes(chars); }
};

struct Column {
  pb::Key key;
  Bits status{2};
  std::vector<std::int32_t> integers;
  std::vector<double> floats;
  std::vector<Pos> ids;  // dictionary codes only when a catalog exceeds uint16
  std::vector<std::uint16_t> narrow_ids;
  Pool words;
  std::unordered_map<std::string, Pos> dictionary;  // construction only
  explicit Column(const pb::Key& k) : key(k) {}
  void append(Pos i, const pb::Cell& c) {
    bool present = c.status() == pb::CELL_STATUS_PRESENT;
    status.put(i, c.status());
    switch (key.encoding()) {
      case pb::ENCODING_DICT: {
        Pos v = 0;
        if (present) {
          auto it = dictionary.find(c.str_value());
          if (it == dictionary.end()) {
            v = words.append(c.str_value());
            dictionary.emplace(c.str_value(), v);
          } else
            v = it->second;
        }
        if (v > std::numeric_limits<std::uint16_t>::max() && ids.empty()) {
          ids.assign(narrow_ids.begin(), narrow_ids.end());
          decltype(narrow_ids){}.swap(narrow_ids);
        }
        if (ids.empty() && v <= std::numeric_limits<std::uint16_t>::max())
          narrow_ids.push_back(static_cast<std::uint16_t>(v));
        else
          ids.push_back(v);
        break;
      }
      case pb::ENCODING_NUM:
        if (key.type() == pb::KEY_TYPE_INT)
          integers.push_back(present ? c.int_value() : 0);
        else
          floats.push_back(present ? c.float_value() : 0);
        break;
      case pb::ENCODING_SPARSE:
        words.append(present ? c.str_value() : std::string{});
        break;
      default:
        throw std::invalid_argument("unsupported encoding");
    }
  }
  pb::Cell cell(Pos i) const {
    pb::Cell c;
    c.set_status(static_cast<pb::CellStatus>(status.get(i)));
    if (c.status() != pb::CELL_STATUS_PRESENT) return c;
    switch (key.encoding()) {
      case pb::ENCODING_DICT:
        c.set_str_value(words.get(ids.empty() ? narrow_ids[i] : ids[i]));
        break;
      case pb::ENCODING_NUM:
        if (key.type() == pb::KEY_TYPE_INT)
          c.set_int_value(integers[i]);
        else
          c.set_float_value(floats[i]);
        break;
      case pb::ENCODING_SPARSE:
        c.set_str_value(words.get(i));
        break;
      default:
        throw std::logic_error("unsupported column");
    }
    return c;
  }
  void seal() {
    decltype(dictionary){}.swap(dictionary);
    ids.shrink_to_fit();
    integers.shrink_to_fit();
    narrow_ids.shrink_to_fit();
    floats.shrink_to_fit();
    status.data.shrink_to_fit();
    words.seal();
  }
  std::size_t size_bytes() const {
    return bytes(ids) + bytes(narrow_ids) + bytes(integers) + bytes(floats) +
           words.size_bytes();
  }
};

inline bool valid_row(const pb::Row& r, const Keys& keys) {
  if (r.deleted()) return true;
  if (r.cells_size() != static_cast<int>(keys.size())) return false;
  for (const auto& c : r.cells())
    if (c.status() < pb::CELL_STATUS_ABSENT ||
        c.status() > pb::CELL_STATUS_UNPARSED)
      return false;
  return true;
}

struct Table {
  std::vector<Id> articles, versions, times;
  Bits deleted{1};
  std::vector<Column> cols;
  std::size_t live = 0;
  explicit Table(const Keys& keys) {
    for (const auto& k : keys) cols.emplace_back(k);
  }
  void append(const pb::Row& r) {
    const Pos i = checked_pos(articles.size());
    articles.push_back(r.article());
    versions.push_back(r.version());
    times.push_back(r.updated_at_unix_nano());
    deleted.put(i, r.deleted());
    if (!r.deleted()) ++live;
    for (std::size_t k = 0; k < cols.size(); ++k)
      cols[k].append(i, r.deleted() ? pb::Cell::default_instance()
                                    : r.cells(static_cast<int>(k)));
  }
  Pos find(Id a) const {
    auto it = std::lower_bound(articles.begin(), articles.end(), a);
    return it == articles.end() || *it != a
               ? missing
               : static_cast<Pos>(it - articles.begin());
  }
  pb::Row row(Pos i) const {
    pb::Row r;
    r.set_article(articles[i]);
    r.set_version(versions[i]);
    r.set_updated_at_unix_nano(times[i]);
    r.set_deleted(deleted.get(i));
    if (!r.deleted())
      for (const auto& col : cols) *r.add_cells() = col.cell(i);
    return r;
  }
  void seal() {
    articles.shrink_to_fit();
    versions.shrink_to_fit();
    times.shrink_to_fit();
    deleted.data.shrink_to_fit();
    for (auto& c : cols) c.seal();
  }
};

// Input is often already in article order. Keep no row-object heap or hash
// index on that path. The first out-of-order key activates an index into
// compact staging.
class Builder {
  const Keys& keys_;
  std::shared_ptr<Table> staging_;
  bool indexed_ = false;
  std::unordered_map<Id, Pos> winners_;

 public:
  explicit Builder(const Keys& keys)
      : keys_(keys), staging_(std::make_shared<Table>(keys)) {}
  bool insert(const pb::Row& r) {
    if (!valid_row(r, keys_))
      throw std::invalid_argument("row does not match key catalog");
    if (!indexed_ && !staging_->articles.empty() &&
        r.article() <= staging_->articles.back()) {
      indexed_ = true;
      for (std::size_t i = 0; i < staging_->articles.size(); ++i)
        winners_.emplace(staging_->articles[i], static_cast<Pos>(i));
    }
    if (indexed_) {
      auto it = winners_.find(r.article());
      if (it != winners_.end() && r.version() <= staging_->versions[it->second])
        return false;
      winners_[r.article()] = checked_pos(staging_->articles.size());
    }
    staging_->append(r);
    return true;
  }
  std::shared_ptr<const Table> finish() {
    if (!indexed_) {
      staging_->seal();
      return std::move(staging_);
    }
    std::vector<Pos> order;
    order.reserve(winners_.size());
    for (const auto& item : winners_) order.push_back(item.second);
    decltype(winners_){}.swap(winners_);
    std::sort(order.begin(), order.end(), [&](Pos a, Pos b) {
      return staging_->articles[a] < staging_->articles[b];
    });
    auto result = std::make_shared<Table>(keys_);
    for (auto i : order) result->append(staging_->row(i));
    staging_.reset();
    result->seal();
    return result;
  }
};

using Delta = std::map<Id, pb::Row>;
struct Slot {
  Pos pos = missing;
  const pb::Row* delta = nullptr;
  bool exists() const { return pos != missing || delta != nullptr; }
  bool deleted(const Table& t) const {
    return delta ? delta->deleted() : t.deleted.get(pos) != 0;
  }
  Id version(const Table& t) const {
    return delta ? delta->version() : t.versions[pos];
  }
  pb::Cell cell(const Table& t, Pos k) const {
    return delta ? delta->cells(static_cast<int>(k)) : t.cols[k].cell(pos);
  }
};
inline Slot resolve(const Table& base, const Delta& overlay, Id article) {
  auto it = overlay.find(article);
  return it != overlay.end() ? Slot{missing, &it->second}
                             : Slot{base.find(article), nullptr};
}
template <class F>
void merged(const Table& b, const Delta& d, const F& f) {
  Pos i = 0;
  auto it = d.begin();
  while (i < b.articles.size() || it != d.end()) {
    if (it != d.end() &&
        (i == b.articles.size() || it->first <= b.articles[i])) {
      if (i < b.articles.size() && it->first == b.articles[i]) ++i;
      f(it->second);
      ++it;
    } else
      f(b.row(i++));
  }
}
}  // namespace wb
