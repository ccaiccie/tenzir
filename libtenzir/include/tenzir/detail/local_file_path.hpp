//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/startup_argument.hpp"

#include <string>

namespace tenzir::detail {

/// Evaluates the `url` argument of a local file operator and returns it as an
/// absolute UTF-8 path with generic slash separators. Glob and template
/// segments after the longest existing prefix are kept unchanged.
auto resolve_local_file_path(StartupArgument<nova::Secret> const& url,
                             OpCtx& ctx) -> Task<failure_or<std::string>>;

} // namespace tenzir::detail
