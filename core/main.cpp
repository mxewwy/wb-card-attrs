#include <grpcpp/grpcpp.h>
#include <pthread.h>

#include <charconv>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <iostream>
#include <string>

#include "service.hpp"
#include "log.hpp"

namespace {
std::string env(const char* key, const char* fallback) {
  const char* value = std::getenv(key);
  return value && *value ? value : fallback;
}
int count(const char* key, const char* fallback) {
  auto s = env(key, fallback);
  int n = 0;
  auto p = std::from_chars(s.data(), s.data() + s.size(), n);
  if (p.ec != std::errc{} || p.ptr != s.data() + s.size() || n < 1 || n > 65535)
    throw std::invalid_argument(key);
  return n;
}
}  // namespace
int main() try {
  sigset_t stop;
  sigemptyset(&stop);
  sigaddset(&stop, SIGINT);
  sigaddset(&stop, SIGTERM);
  if (pthread_sigmask(SIG_BLOCK, &stop, nullptr) != 0)
    throw std::runtime_error("cannot set signal mask");
  wb::Service core({env("SNAPSHOT_DIR", "/data/snapshots"),
                    count("PARTITIONS", "16"),
                    count("SNAPSHOT_KEEP", "3"),
                    {}});
  auto addr = env("CORE_LISTEN", ":9090");
  if (addr.front() == ':') addr = "0.0.0.0" + addr;
  grpc::ServerBuilder builder;
  builder.SetMaxReceiveMessageSize(64 << 20);
  builder.SetMaxSendMessageSize(64 << 20);
  builder.AddListeningPort(addr, grpc::InsecureServerCredentials());
  builder.RegisterService(&core);
  auto server = builder.BuildAndStart();
  if (!server) throw std::runtime_error("cannot start gRPC listener: " + addr);
  const auto level = env("LOG_LEVEL", "info");
  if (level != "warn" && level != "error")
    wb::log_line("info", "service", "card-attrs core listening on " + addr);
  int signal = 0;
  if (sigwait(&stop, &signal) != 0) throw std::runtime_error("sigwait failed");
  server->Shutdown(std::chrono::system_clock::now() + std::chrono::seconds(10));
  server->Wait();
  if (level != "warn" && level != "error")
    wb::log_line("info", "service", "stopped");
  return 0;
} catch (const std::exception& e) {
  wb::log_line("error", "service", e.what());
  return 1;
}
