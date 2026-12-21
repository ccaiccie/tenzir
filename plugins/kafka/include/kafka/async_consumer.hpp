//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2024 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#pragma once

#include "tenzir/option.hpp"

#include <tenzir/async.hpp>
#include <tenzir/async/notify.hpp>
#include <tenzir/async/task.hpp>
#include <tenzir/box.hpp>
#include <tenzir/logger.hpp>

#include <folly/coro/Collect.h>
#include <folly/coro/CurrentExecutor.h>
#include <folly/coro/Task.h>
#include <folly/io/async/EventBase.h>
#include <librdkafka/rdkafka.h>
#include <librdkafka/rdkafkacpp.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <memory>
#include <string>
#include <utility>
#include <vector>

namespace tenzir::plugins::kafka {

namespace detail {

/// RAII wrapper for a raw librdkafka queue handle.
class QueueHandle {
public:
  static auto from_consumer(rd_kafka_t* client) -> QueueHandle {
    return QueueHandle{rd_kafka_queue_get_consumer(client)};
  }

  QueueHandle() = default;
  explicit QueueHandle(rd_kafka_queue_t* queue) : queue_{queue} {
  }

  ~QueueHandle() {
    reset();
  }

  QueueHandle(QueueHandle const&) = delete;
  auto operator=(QueueHandle const&) -> QueueHandle& = delete;

  QueueHandle(QueueHandle&& other) noexcept
    : queue_{std::exchange(other.queue_, nullptr)} {
  }

  auto operator=(QueueHandle&& other) noexcept -> QueueHandle& {
    if (this == &other) {
      return *this;
    }
    reset();
    queue_ = std::exchange(other.queue_, nullptr);
    return *this;
  }

  explicit operator bool() const {
    return queue_ != nullptr;
  }

  [[nodiscard]] auto get() const -> rd_kafka_queue_t* {
    return queue_;
  }

private:
  auto reset() -> void {
    if (queue_ != nullptr) {
      rd_kafka_queue_destroy(queue_);
      queue_ = nullptr;
    }
  }

  rd_kafka_queue_t* queue_ = nullptr;
};

} // namespace detail

/// Forwards librdkafka queue notifications to the consumer's event base.
class AsyncConsumerQueue final {
public:
  /// Move-only ownership wrapper for one `rd_kafka_message_t*`.
  class Message {
  public:
    Message() = default;

    explicit Message(rd_kafka_message_t* message) : message_{message} {
    }

    ~Message() {
      reset();
    }

    Message(Message const&) = delete;
    auto operator=(Message const&) -> Message& = delete;

    Message(Message&& other) noexcept
      : message_{std::exchange(other.message_, nullptr)} {
    }

    auto operator=(Message&& other) noexcept -> Message& {
      if (this == &other) {
        return *this;
      }
      reset();
      message_ = std::exchange(other.message_, nullptr);
      return *this;
    }

    /// Returns true when a message handle is present.
    explicit operator bool() const {
      return message_ != nullptr;
    }

    /// Returns the librdkafka message error code.
    [[nodiscard]] auto err() const -> rd_kafka_resp_err_t {
      if (not message_) {
        return RD_KAFKA_RESP_ERR__BAD_MSG;
      }
      return message_->err;
    }

    /// Returns a readable error string for the current message state.
    [[nodiscard]] auto errstr() const -> std::string {
      if (not message_) {
        return "invalid kafka message handle";
      }
      return std::string{rd_kafka_message_errstr(message_)};
    }

    /// Returns payload bytes, or an error when the message is malformed.
    [[nodiscard]] auto payload() const
      -> Result<std::span<const std::byte>, std::string> {
      if (not message_) {
        return Err{std::string{"missing kafka message handle"}};
      }
      if (message_->len == 0) {
        return std::span<const std::byte>{};
      }
      if (message_->payload == nullptr) {
        return Err{
          std::string{"kafka message payload is null with non-zero length"},
        };
      }
      auto* data = static_cast<const std::byte*>(message_->payload);
      return std::span<const std::byte>{data, message_->len};
    }

    /// A null Kafka value is a tombstone; a non-null empty value is not.
    [[nodiscard]] auto is_tombstone() const -> bool {
      return message_ and not message_->payload and message_->len == 0;
    }

    /// Borrow the last header value; a null value falls back to payload framing.
    auto last_header(char const* name)
      -> Result<Option<std::span<std::byte const>>, std::string> {
      auto* headers = static_cast<rd_kafka_headers_t*>(nullptr);
      auto err = rd_kafka_message_headers(message_, &headers);
      if (err == RD_KAFKA_RESP_ERR__NOENT) {
        return None{};
      }
      if (err != RD_KAFKA_RESP_ERR_NO_ERROR) {
        return Err{std::string{rd_kafka_err2str(err)}};
      }
      auto const* value = static_cast<void const*>(nullptr);
      auto size = size_t{0};
      err = rd_kafka_header_get_last(headers, name, &value, &size);
      if (err == RD_KAFKA_RESP_ERR__NOENT
          or (err == RD_KAFKA_RESP_ERR_NO_ERROR and not value)) {
        return None{};
      }
      if (err != RD_KAFKA_RESP_ERR_NO_ERROR) {
        return Err{std::string{rd_kafka_err2str(err)}};
      }
      return Option<std::span<std::byte const>>{
        std::span{static_cast<std::byte const*>(value), size}};
    }

    /// Returns the message payload length in bytes.
    [[nodiscard]] auto len() const -> size_t {
      return message_ ? message_->len : 0;
    }

    /// Returns the source partition id.
    [[nodiscard]] auto partition() const -> int32_t {
      return message_ ? message_->partition : -1;
    }

    /// Returns the source topic name.
    [[nodiscard]] auto topic() const -> std::string {
      if (not message_ or not message_->rkt) {
        return {};
      }
      return rd_kafka_topic_name(message_->rkt);
    }

    /// Returns the source offset for this message.
    [[nodiscard]] auto offset() const -> int64_t {
      return message_ ? message_->offset : 0;
    }

  private:
    /// Destroys the wrapped librdkafka message handle if present.
    auto reset() noexcept -> void {
      if (message_ != nullptr) {
        rd_kafka_message_destroy(message_);
        message_ = nullptr;
      }
    }

    rd_kafka_message_t* message_ = nullptr;
  };

  /// Result of waiting for and draining a message batch.
  struct MessageBatch {
    std::vector<Message> messages;
    bool timed_out = false;
  };

  /// Returns how a queue-notification wait completed.
  enum class NotificationWaitResult { notified, timed_out, stopped };

  // Construction stays funneled through this factory: it performs fallible
  // setup (consumer handle lookup and queue acquisition) before constructing
  // the object. Keeping the constructor non-public avoids bypassing these
  // checks and creating a partially initialized queue wrapper.
  static auto
  make(folly::EventBase& event_base, RdKafka::KafkaConsumer& consumer)
    -> Result<Box<AsyncConsumerQueue>, std::string> {
    auto const client = consumer.c_ptr();
    if (client == nullptr) {
      return Err{std::string{"kafka consumer is missing underlying handle"}};
    }
    auto queue = detail::QueueHandle::from_consumer(client);
    if (not queue) {
      return Err{std::string{"failed to acquire consumer queue"}};
    }
    return Box<AsyncConsumerQueue>::from_non_null(
      std::unique_ptr<AsyncConsumerQueue>{
        new AsyncConsumerQueue(event_base, std::move(queue))});
  }

  ~AsyncConsumerQueue() {
    request_stop();
  }

  AsyncConsumerQueue(AsyncConsumerQueue const&) = delete;
  auto operator=(AsyncConsumerQueue const&) -> AsyncConsumerQueue& = delete;
  AsyncConsumerQueue(AsyncConsumerQueue&&) = delete;
  auto operator=(AsyncConsumerQueue&&) -> AsyncConsumerQueue& = delete;

  /// Drains up to `max_messages`, waiting for queue activity if there is none.
  ///
  /// With a `timeout`, gives up waiting after that long. Draining also serves
  /// librdkafka callbacks, such as rebalances. Never blocks the thread.
  [[nodiscard]] auto
  next_batch(size_t max_messages, Option<std::chrono::milliseconds> timeout
                                  = None{}) -> folly::coro::Task<MessageBatch> {
    TENZIR_ASSERT(max_messages > 0);
    // One deadline for the whole call: a wakeup that only serves a callback,
    // such as a rebalance, yields no message and must not restart the wait.
    auto deadline = Option<std::chrono::steady_clock::time_point>{};
    if (timeout) {
      deadline = std::chrono::steady_clock::now() + *timeout;
    }
    while (not is_stopped()) {
      auto messages = std::vector<Message>{};
      messages.reserve(max_messages);
      auto token = co_await folly::coro::co_current_cancellation_token;
      if (token.isCancellationRequested()) {
        request_stop();
        break;
      }
      consume_available_into(max_messages, messages);
      if (not messages.empty()) {
        co_return MessageBatch{
          .messages = std::move(messages),
          .timed_out = false,
        };
      }
      auto remaining = Option<std::chrono::milliseconds>{};
      if (deadline) {
        auto left = std::chrono::ceil<std::chrono::milliseconds>(
          *deadline - std::chrono::steady_clock::now());
        if (left <= std::chrono::milliseconds::zero()) {
          co_return MessageBatch{
            .messages = {},
            .timed_out = true,
          };
        }
        remaining = left;
      }
      auto wait_result = co_await wait_for_notification(remaining);
      if (wait_result == NotificationWaitResult::timed_out) {
        co_return MessageBatch{
          .messages = {},
          .timed_out = true,
        };
      }
      if (wait_result == NotificationWaitResult::stopped) {
        break;
      }
    }
    co_return MessageBatch{
      .messages = {},
      .timed_out = false,
    };
  }

  auto request_stop() -> void {
    if (stopped_.exchange(true, std::memory_order_acq_rel)) {
      return;
    }
    rd_kafka_queue_cb_event_enable(queue_.get(), nullptr, nullptr);
    ready_->notify_one();
  }

  /// Returns whether a stop was requested.
  auto is_stopped() const -> bool {
    return stopped_.load(std::memory_order_acquire);
  }

private:
  AsyncConsumerQueue(folly::EventBase& event_base, detail::QueueHandle queue)
    : event_base_{event_base}, queue_{std::move(queue)} {
    rd_kafka_queue_cb_event_enable(queue_.get(), &queue_ready, this);
  }

  static auto queue_ready(rd_kafka_t*, void* opaque) noexcept -> void {
    // librdkafka holds its queue lock here. Never resume the consumer inline.
    // The queued notification may outlive the queue after shutdown.
    auto& self = *static_cast<AsyncConsumerQueue*>(opaque);
    self.event_base_.runInEventBaseThreadAlwaysEnqueue([ready = self.ready_] {
      ready->notify_one();
    });
  }

  /// Waits for a queue wakeup or stop notification, at most for `timeout`.
  auto wait_for_notification(Option<std::chrono::milliseconds> timeout)
    -> folly::coro::Task<NotificationWaitResult> {
    if (is_stopped()) {
      co_return NotificationWaitResult::stopped;
    }
    if (not timeout) {
      co_await ready_->wait();
    } else {
      // A cancelled `Notify::wait()` consumes no notification, so a wakeup that
      // loses the race stays pending for the next wait.
      auto [slept, woke] = co_await folly::coro::collectAnyNoDiscard(
        sleep_for(*timeout), ready_->wait());
      if (not woke.hasValue()) {
        auto const& token = co_await folly::coro::co_current_cancellation_token;
        if (token.isCancellationRequested()) {
          co_yield folly::coro::co_stopped_may_throw;
        }
        co_return NotificationWaitResult::timed_out;
      }
    }
    co_return is_stopped() ? NotificationWaitResult::stopped
                           : NotificationWaitResult::notified;
  }

  /// Appends up to `max_messages` in one librdkafka batch call, without
  /// waiting for more to arrive. Returns how many it appended.
  [[nodiscard]] auto
  consume_batch_into(size_t max_messages, std::vector<Message>& messages)
    -> size_t {
    TENZIR_ASSERT(max_messages > 0);
    if (not queue_) {
      return 0;
    }
    if (batch_consume_buffer_.size() < max_messages) {
      batch_consume_buffer_.resize(max_messages, nullptr);
    }
    auto consumed = rd_kafka_consume_batch_queue(
      queue_.get(), 0, batch_consume_buffer_.data(), max_messages);
    if (consumed == 0) {
      return 0;
    }
    if (consumed < 0) {
      auto* fallback = rd_kafka_consume_queue(queue_.get(), 0);
      if (fallback == nullptr) {
        return 0;
      }
      messages.emplace_back(fallback);
      return 1;
    }
    auto count = static_cast<size_t>(consumed);
    auto appended = size_t{0};
    messages.reserve(messages.size() + count);
    for (size_t i = 0; i < count; ++i) {
      auto* raw = batch_consume_buffer_[i];
      batch_consume_buffer_[i] = nullptr;
      if (raw == nullptr) {
        continue;
      }
      messages.emplace_back(raw);
      ++appended;
    }
    return appended;
  }

  /// Drains all immediately available messages into `messages`.
  auto consume_available_into(size_t max_messages,
                              std::vector<Message>& messages) -> void {
    if (max_messages == 0) {
      return;
    }
    auto target_size = messages.size() + max_messages;
    while (messages.size() < target_size) {
      auto remaining = target_size - messages.size();
      if (consume_batch_into(remaining, messages) == 0) {
        break;
      }
    }
  }

  folly::EventBase& event_base_;
  detail::QueueHandle queue_;
  // Invariant: `next_batch()` is single-consumer in the current operator
  // pipeline, so this scratch storage is never touched concurrently.
  mutable std::vector<rd_kafka_message_t*> batch_consume_buffer_;
  std::atomic<bool> stopped_ = false;
  /// Signaled by queue wakeups and by `request_stop()`.
  std::shared_ptr<Notify> ready_ = std::make_shared<Notify>();
};

} // namespace tenzir::plugins::kafka
