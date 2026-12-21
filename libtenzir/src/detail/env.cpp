//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2021 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/detail/env.hpp"

#include "tenzir/detail/posix.hpp"
#include "tenzir/error.hpp"

#include <fmt/format.h>
#ifdef _WIN32
#  include "tenzir/detail/scope_guard.hpp"

#  include <boost/nowide/convert.hpp>

#  include <vector>
#  include <windows.h>
#else
#  include <folly/portability/Stdlib.h>
#endif

#include <cstdio>
#include <cstdlib>
#include <mutex>
#include <string_view>

#if ! defined(_WIN32) && ! defined(__APPLE__)
extern char** environ;
#endif

namespace tenzir::detail {

namespace {

// A mutex for locking calls to functions that mutate `environ`. Global to this
// translation unit.
auto env_mutex = std::mutex{};

} // namespace

Option<std::string> getenv(std::string_view var) {
  auto lock = std::scoped_lock{env_mutex};
#ifdef _WIN32
  auto name = boost::nowide::widen(var);
  auto value = std::wstring(128, L'\0');
  for (;;) {
    SetLastError(ERROR_SUCCESS);
    auto size
      = GetEnvironmentVariableW(name.c_str(), value.data(), value.size());
    if (size == 0 and GetLastError() != ERROR_SUCCESS) {
      return {};
    }
    if (size < value.size()) {
      return boost::nowide::narrow(value.data(), size);
    }
    value.resize(size);
  }
#else
  // NOLINTNEXTLINE(concurrency-mt-unsafe)
  if (const char* result = ::getenv(std::string{var}.c_str())) {
    return std::string{result};
  }
  return {};
#endif
}

caf::error setenv(std::string_view key, std::string_view value, int overwrite) {
  auto lock = std::scoped_lock{env_mutex};
#ifdef _WIN32
  const auto name = boost::nowide::widen(key);
  if (! overwrite and ::_wgetenv(name.c_str())) {
    return {};
  }
  if (::_wputenv_s(name.c_str(), boost::nowide::widen(value).c_str()) == 0) {
#else
  // NOLINTNEXTLINE(concurrency-mt-unsafe)
  if (::setenv(std::string{key}.c_str(), std::string{value}.c_str(), overwrite)
      == 0) {
#endif
    return {};
  }
  return caf::make_error( //
    ec::system_error,
    fmt::format("failed in setenv(3): {}", detail::describe_errno()));
}

caf::error unsetenv(std::string_view var) {
  auto lock = std::scoped_lock{env_mutex};
#ifdef _WIN32
  if (::_wputenv_s(boost::nowide::widen(var).c_str(), L"") == 0) {
#else
  // NOLINTNEXTLINE(concurrency-mt-unsafe)
  if (::unsetenv(std::string{var}.c_str()) == 0) {
#endif
    return {};
  }
  return caf::make_error( //
    ec::system_error,
    fmt::format("failed in unsetenv(3): {}", detail::describe_errno()));
}

generator<std::pair<std::string_view, std::string_view>> environment() {
#ifdef _WIN32
  auto entries = std::vector<std::string>{};
  if (auto* block = GetEnvironmentStringsW()) {
    auto free_block = scope_guard{[block]() noexcept {
      FreeEnvironmentStringsW(block);
    }};
    for (auto* entry = block; *entry != L'\0';) {
      auto wide = std::wstring_view{entry};
      // Windows reserves entries starting with '=' for drive directories.
      if (wide.front() != L'=') {
        entries.push_back(boost::nowide::narrow(wide));
      }
      entry += wide.size() + 1;
    }
  }
  for (const auto& entry : entries) {
    auto str = std::string_view{entry};
#else
  auto lock = std::scoped_lock{env_mutex};
  for (auto env = environ; *env != nullptr; ++env) {
    auto str = std::string_view{*env};
#endif
    auto i = str.find('=');
    if (i != std::string::npos) {
      auto key = str.substr(0, i);
      auto value = str.substr(i + 1);
      co_yield std::pair{key, value};
    }
  }
}

} // namespace tenzir::detail
