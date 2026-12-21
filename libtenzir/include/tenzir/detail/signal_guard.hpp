//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2025 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/async/notify.hpp"
#include "tenzir/atomic.hpp"
#include "tenzir/logger.hpp"
#include "tenzir/ref.hpp"

#include <boost/asio/io_context.hpp>
#include <boost/asio/signal_set.hpp>
#include <boost/asio/steady_timer.hpp>
#include <fmt/format.h>
#include <folly/CancellationToken.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <thread>

namespace tenzir::detail {

/// Intercepts SIGINT/SIGTERM for graceful two-phase shutdown.
///
/// The first signal notifies the pipeline so it can drain. A second signal
/// or an expired grace period requests cancellation.
///
/// A non-positive grace period means the pipeline is allowed to drain
/// indefinitely: it is never force-cancelled on a timeout, only by a
/// second signal.
///
/// The destructor joins the thread and restores the original handlers.
class SignalGuard {
public:
  SignalGuard(Notify& graceful_stop, folly::CancellationSource& cancel_source,
              std::chrono::milliseconds grace)
    : graceful_stop_{graceful_stop}, cancel_source_{cancel_source} {
#ifdef _WIN32
    signals_.add(SIGBREAK);
#endif
    signals_.async_wait([this, grace](boost::system::error_code ec,
                                      int signal) {
      if (ec) {
        return;
      }
      TENZIR_DEBUG("received signal {}, initiating graceful shutdown", signal);
      fmt::print(stderr, "\rinitiating graceful shutdown... "
                         "(repeat to terminate immediately)\n");
      stop_requested_.store(true, std::memory_order_relaxed);
      graceful_stop_->notify_one();
      signals_.async_wait([this](boost::system::error_code error, int) {
        if (not error) {
          TENZIR_DEBUG("received second signal, force-cancelling pipeline");
          force_cancel();
        }
      });
      if (grace > std::chrono::milliseconds::zero()) {
        timer_.expires_after(grace);
        timer_.async_wait([this](boost::system::error_code error) {
          if (not error) {
            TENZIR_DEBUG("grace period expired, force-cancelling pipeline");
            force_cancel();
          }
        });
      }
    });
    thread_ = std::thread{[this] {
      io_.run();
    }};
  }

  ~SignalGuard() {
    io_.stop();
    thread_.join();
  }

  SignalGuard(const SignalGuard&) = delete;
  auto operator=(const SignalGuard&) -> SignalGuard& = delete;
  SignalGuard(SignalGuard&&) = delete;
  auto operator=(SignalGuard&&) -> SignalGuard& = delete;
  auto stop_requested() const -> bool {
    return stop_requested_.load(std::memory_order_relaxed);
  }

private:
  auto force_cancel() -> void {
    io_.stop();
    cancel_source_->requestCancellation();
  }

  Ref<Notify> graceful_stop_;
  Ref<folly::CancellationSource> cancel_source_;
  boost::asio::io_context io_;
  boost::asio::signal_set signals_{io_, SIGINT, SIGTERM};
  boost::asio::steady_timer timer_{io_};
  std::thread thread_;
  Atomic<bool> stop_requested_{false};
};

} // namespace tenzir::detail
