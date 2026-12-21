#pragma once
#include <atomic>
#include <mutex>

#include "core/v1/core.grpc.pb.h"
#include "snapshot.hpp"
#include "store.hpp"

namespace wb {
struct View {
  Keys keys;
  std::string schema;
  std::shared_ptr<const Table> base;
  std::shared_ptr<const Delta> delta = std::make_shared<Delta>();
  Offsets offsets;
  Id rows = 0, snap_version = 0, snap_ms = 0;
  std::uint64_t swaps = 0;
  bool ready = false;
};
class Service final : public pb::Core::Service {
  std::mutex writer_;
  std::atomic<std::shared_ptr<const View>> head_;
  SnapConfig config_;
  void publish(std::shared_ptr<View> n) {
    ++n->swaps;
    head_.store(std::move(n));
  }

 public:
  explicit Service(SnapConfig cfg) : config_(std::move(cfg)) {}
#define WB_RPC(name)                                                \
  grpc::Status name(grpc::ServerContext*, const pb::name##Request*, \
                    pb::name##Response*) override
  WB_RPC(Init);
  WB_RPC(LoadSnapshot);
  grpc::Status Bootstrap(grpc::ServerContext*,
                         grpc::ServerReader<pb::BootstrapChunk>*,
                         pb::BootstrapResponse*) override;
  WB_RPC(Lookup);
  WB_RPC(State);
  WB_RPC(Apply);
  WB_RPC(WriteSnapshot);
  WB_RPC(Stats);
#undef WB_RPC
};
}  // namespace wb
