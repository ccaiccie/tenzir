//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include "tenzir/async/blocking_executor.hpp"

#include "tenzir/detail/assert.hpp"

#include <folly/Singleton.h>
#include <folly/executors/thread_factory/NamedThreadFactory.h>

namespace tenzir {

namespace {

// Join the workers while folly::Init is shutting down. On Windows, DLL
// static destructors run after the OS has terminated the other threads.
folly::Singleton<BlockingExecutor> blocking_executor;

} // namespace

auto BlockingExecutor::get() -> BlockingExecutor& {
  auto instance = blocking_executor.try_get();
  TENZIR_ASSERT(instance, "the blocking executor is only available while "
                          "`folly::Init` is alive");
  return *instance;
}

BlockingExecutor::BlockingExecutor(BlockingExecutorConfig config)
  : pool_{std::make_pair(config.max_threads, config.min_threads),
          folly::CPUThreadPoolExecutor::makeLifoSemQueue(),
          std::make_shared<folly::NamedThreadFactory>("TenzirBlocking")} {
  pool_.setThreadDeathTimeout(config.idle_timeout);
}

BlockingExecutor::~BlockingExecutor() {
  pool_.join();
}

} // namespace tenzir
