/*
 * Copyright (c) 2026, Alibaba Group Holding Limited;
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <type_traits>
#include <utility>
#include <vector>

namespace coro_io::detail {

// Bits is a wire-format choice supplied by the transport integration.
template <unsigned Bits>
struct urma_order_sequence {
  static_assert(Bits > 1 && Bits <= 32);
  static constexpr uint32_t mask =
      static_cast<uint32_t>((uint64_t{1} << Bits) - 1);
  static constexpr uint32_t half_range = uint32_t{1} << (Bits - 1);

  static constexpr uint32_t next(uint32_t value) noexcept {
    return (value + uint32_t{1}) & mask;
  }

  static constexpr uint32_t distance(uint32_t base,
                                    uint32_t incoming) noexcept {
    return (incoming - base) & mask;
  }
};

inline constexpr unsigned kUrmaOrderSequenceBits = 21;

inline constexpr bool urma_order_compatible(uint32_t local_mode,
                                            uint32_t remote_mode,
                                            unsigned remote_bits) noexcept {
  return local_mode <= 2 && local_mode == remote_mode &&
         (local_mode == 0 || remote_bits == kUrmaOrderSequenceBits);
}

enum class urma_post_outcome { accepted, rejected, unknown };

class urma_send_ordering {
 public:
  explicit urma_send_ordering(uint32_t initial_sequence = 0)
      : next_(initial_sequence & sequence::mask) {}
  uint32_t current() const noexcept { return next_; }
  bool failed() const noexcept { return failed_; }

  void finish(urma_post_outcome outcome) noexcept {
    if (failed_ || outcome == urma_post_outcome::rejected)
      return;
    next_ = sequence::next(next_);
    failed_ = outcome == urma_post_outcome::unknown;
  }

 private:
  using sequence = urma_order_sequence<kUrmaOrderSequenceBits>;
  uint32_t next_;
  bool failed_ = false;
};

enum class urma_order_result {
  ready,
  buffered,
  duplicate,
  invalid_sequence,
  window_exceeded,
  timed_out,
};

// Single executor only. T owns its receive resource and releases it on
// destruction. Only a buffered result moves from the supplied value.
// On ready, deliver the caller's value, then repeatedly call pop_ready().
// Drain ready values before accepting another completion. No callbacks run
// inside this component. The caller must check connection lifetime before
// continuing delivery after each callback.
template <typename T, unsigned Bits>
class urma_receive_ordering {
  static_assert(std::is_nothrow_move_constructible_v<T>);
  using sequence = urma_order_sequence<Bits>;

 public:
  using clock = std::chrono::steady_clock;
  using time_point = clock::time_point;
  using duration = clock::duration;

  urma_receive_ordering(std::size_t capacity, duration timeout,
                        uint32_t initial_sequence = 0)
      : expected_(initial_sequence), timeout_(timeout) {
    if (capacity == 0 || capacity >= sequence::half_range ||
        timeout <= duration::zero() || initial_sequence > sequence::mask) {
      throw std::invalid_argument("Invalid URMA receive ordering limits");
    }
    slots_.resize(capacity);
  }

  urma_receive_ordering(const urma_receive_ordering&) = delete;
  urma_receive_ordering& operator=(const urma_receive_ordering&) = delete;

  urma_order_result accept(uint32_t incoming, T&& value, time_point now) {
    if (check_timeout(now))
      return *failure_;
    if (incoming > sequence::mask)
      return fail(urma_order_result::invalid_sequence);

    const auto gap = sequence::distance(expected_, incoming);
    if (gap > sequence::half_range)
      return urma_order_result::duplicate;
    // Exactly half a cycle is ambiguous. Reject it along with large gaps.
    if (gap >= slots_.size())
      return fail(urma_order_result::window_exceeded);

    auto& slot = slots_[(head_ + gap) % slots_.size()];
    if (slot)
      return urma_order_result::duplicate;
    if (gap == 0) {
      advance(now);
      return urma_order_result::ready;
    }
    slot.emplace(std::move(value));
    ++buffered_;
    if (!gap_since_)
      gap_since_ = now;
    return urma_order_result::buffered;
  }

  std::optional<T> pop_ready(time_point now) {
    if (failure_ || !slots_[head_])
      return std::nullopt;
    std::optional<T> value(std::move(*slots_[head_]));
    slots_[head_].reset();
    --buffered_;
    advance(now);
    return value;
  }

  // Call from an independent timer as well as the completion path.
  // Failure is sticky until the connection is destroyed.
  bool check_timeout(time_point now) noexcept {
    if (!failure_ && gap_since_ && now - *gap_since_ >= timeout_)
      fail(urma_order_result::timed_out);
    return failure_.has_value();
  }

  std::optional<time_point> deadline() const noexcept {
    if (!gap_since_ || failure_)
      return std::nullopt;
    return *gap_since_ + timeout_;
  }

  uint32_t expected() const noexcept { return expected_; }
  std::size_t buffered() const noexcept { return buffered_; }
  std::optional<urma_order_result> failure() const noexcept { return failure_; }

  // Releases buffered resources on close. Sequence and failure remain intact.
  // Each new connection must construct its own ordering state.
  void clear() noexcept {
    for (auto& slot : slots_)
      slot.reset();
    buffered_ = 0;
    gap_since_.reset();
  }

 private:
  urma_order_result fail(urma_order_result result) noexcept {
    failure_ = result;
    return result;
  }

  void advance(time_point now) noexcept {
    expected_ = sequence::next(expected_);
    head_ = (head_ + 1) % slots_.size();
    // A new gap gets a new deadline only after actual sequence progress.
    // Ready entries must be drained before returning to the executor.
    gap_since_.reset();
    if (buffered_ != 0 && !slots_[head_])
      gap_since_ = now;
  }

  std::vector<std::optional<T>> slots_;
  uint32_t expected_;
  std::size_t head_ = 0;
  std::size_t buffered_ = 0;
  duration timeout_;
  std::optional<time_point> gap_since_;
  std::optional<urma_order_result> failure_;
};

}  // namespace coro_io::detail
