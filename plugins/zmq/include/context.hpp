//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include <memory>
#include <mutex>
#include <zmq.hpp>

namespace tenzir::plugins::zmq {

/// Returns the context that all live sockets share, so that their inproc
/// endpoints can reach each other. The context lives only as long as someone
/// holds it, and the next call after that creates a new one.
inline auto global_context() -> std::shared_ptr<::zmq::context_t> {
  static auto mutex = std::mutex{};
  static auto current = std::weak_ptr<::zmq::context_t>{};
  auto lock = std::lock_guard{mutex};
  auto context = current.lock();
  if (not context) {
    context = std::make_shared<::zmq::context_t>();
    current = context;
  }
  return context;
}

} // namespace tenzir::plugins::zmq
