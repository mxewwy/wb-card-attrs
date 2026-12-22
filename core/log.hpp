#pragma once

#include <chrono>
#include <ctime>
#include <iomanip>
#include <iostream>
#include <nlohmann/json.hpp>
#include <sstream>
#include <string>
#include <string_view>
#include <syncstream>

namespace wb {
inline void log_line(std::string_view level, std::string_view event,
                     std::string_view msg) {
  const auto now = std::chrono::system_clock::to_time_t(
      std::chrono::system_clock::now());
  std::tm tm{};
  gmtime_r(&now, &tm);
  std::ostringstream ts;
  ts << std::put_time(&tm, "%Y-%m-%dT%H:%M:%SZ");
  const nlohmann::json line{{"ts", ts.str()},
                            {"level", std::string(level)},
                            {"event", std::string(event)},
                            {"msg", std::string(msg)}};
  std::osyncstream(std::clog) << line.dump() << '\n';
}
}
