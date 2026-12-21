#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <string>
#include <vector>

#include "core/v1/core.pb.h"

namespace wb {

struct SnapConfig {
  std::string dir;
  int partitions;
  int keep;
  std::vector<cardattrs::core::v1::Key>
      keys;  // Init order, matches schema_hash.
};
using Offsets = std::map<int32_t, int64_t>;
using RowSink = std::function<void(const cardattrs::core::v1::Row&)>;
using SnapshotScan = std::function<void(const RowSink&)>;

struct Loaded {
  cardattrs::core::v1::LoadSnapshotResponse meta;
  std::vector<cardattrs::core::v1::Row> rows;
};

// The caller pins a view and serializes writers. scan emits every row
// (including tombstones) in strictly increasing article order. The return is a
// committed version.
int64_t write_snapshot(const SnapConfig&, const std::string& schema,
                       int64_t last_version, int64_t now_ms, const Offsets&,
                       const SnapshotScan& scan);
Loaded load_snapshot(const SnapConfig&, const std::string& schema);

}  // namespace wb
