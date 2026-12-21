//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/detail/logger.hpp"

#include <boost/algorithm/string/replace.hpp>
#include <folly/Demangle.h>

namespace tenzir::detail {

auto pretty_type_name(const char* name) -> std::string {
  auto result = folly::toStdString(folly::demangle(name));
  // Keep the names used in human-readable variant serialization and dumps.
  boost::replace_all(result, "::", ".");
  boost::replace_all(result, "(anonymous namespace)", "ANON");
  boost::replace_all(result, ".__1.", ".");
  // MSVC-ABI RTTI names spell out the class key, also in template arguments.
  boost::replace_all(result, "class ", ".");
  boost::replace_all(result, "struct ", ".");
  result.erase(0, result.find_first_not_of(". "));
  if (auto pos = result.find('<'); pos != std::string::npos) {
    result.erase(pos);
  }
  boost::replace_all(result, " ", "%20");
  return result;
}

} // namespace tenzir::detail
