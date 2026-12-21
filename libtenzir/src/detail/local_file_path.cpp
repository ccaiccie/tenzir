//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/detail/local_file_path.hpp"

#include "tenzir/detail/path.hpp"
#include "tenzir/diagnostics.hpp"
#include "tenzir/file.hpp"

#include <filesystem>

namespace tenzir::detail {

auto resolve_local_file_path(StartupArgument<nova::Secret> const& url,
                             OpCtx& ctx) -> Task<failure_or<std::string>> {
  CO_TRY(auto input, co_await url.evaluate_string(ctx, "url"));
  try {
    auto path = path_from_utf8(expand_home(std::move(input)));
    if (path.is_relative()) {
      path = std::filesystem::path{"."} / path;
    }
    // `weakly_canonical` resolves only the prefix that exists and treats `*`
    // and `{` as ordinary characters, so glob and template segments after
    // that prefix survive unchanged.
    auto name = std::filesystem::weakly_canonical(path).generic_u8string();
    co_return std::string{name.begin(), name.end()};
  } catch (std::filesystem::filesystem_error const& e) {
    // The exception text would contain the path in the narrow encoding, so
    // report only the system's message.
    diagnostic::error("failed to canonicalize path: {}", e.code().message())
      .primary(url)
      .emit(ctx.dh());
    co_return failure::promise();
  }
}

} // namespace tenzir::detail
