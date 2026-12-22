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
#include <algorithm>
#include <array>
#include <chrono>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include "doctest.h"
#include "ylt/coro_io/urma/urma_ordering.hpp"

namespace {
using namespace std::chrono_literals;
using result = coro_io::detail::urma_order_result;
using handle = std::unique_ptr<int>;
using ordering = coro_io::detail::urma_receive_ordering<handle, 8>;
const ordering::time_point start{};

result receive(ordering& queue, uint32_t sequence, int payload,
               std::vector<int>& delivered,
               ordering::time_point now = start) {
  auto value = std::make_unique<int>(payload);
  const auto status = queue.accept(sequence, std::move(value), now);
  if (status == result::ready) {
    REQUIRE(value);
    delivered.push_back(*value);
    while (auto ready = queue.pop_ready(now))
      delivered.push_back(**ready);
  }
  else if (status == result::buffered) {
    CHECK_FALSE(value);
  }
  else {
    CHECK(value);
  }
  return status;
}
}  // namespace

TEST_CASE("urma ordering validates limits and sequence arithmetic") {
  CHECK_THROWS_AS(ordering(0, 10ms), std::invalid_argument);
  CHECK_THROWS_AS(ordering(128, 10ms), std::invalid_argument);
  CHECK_THROWS_AS(ordering(4, 0ms), std::invalid_argument);
  CHECK_THROWS_AS(ordering(4, -1ms), std::invalid_argument);
  CHECK_THROWS_AS(ordering(4, 10ms, 256), std::invalid_argument);
  using sequence = coro_io::detail::urma_order_sequence<32>;
  CHECK(sequence::next(UINT32_MAX) == 0);
  CHECK(sequence::distance(UINT32_MAX, 0) == 1);
  CHECK(sequence::distance(0, UINT32_MAX) == UINT32_MAX);
}

TEST_CASE("urma ordering fast path crosses multiple sequence cycles") {
  ordering queue(7, 10ms);
  std::vector<int> delivered;
  for (uint32_t i = 0; i < 800; ++i) {
    REQUIRE(receive(queue, i & 255, static_cast<int>(i), delivered) ==
            result::ready);
    CHECK(queue.buffered() == 0);
    CHECK_FALSE(queue.deadline());
  }
  REQUIRE(delivered.size() == 800);
  for (int i = 0; i < 800; ++i)
    CHECK(delivered[static_cast<std::size_t>(i)] == i);
}

TEST_CASE("urma ordering drains every permutation across wraparound") {
  std::array<uint32_t, 5> permutation{0, 1, 2, 3, 4};
  do {
    // Capacity deliberately does not divide the sequence space.
    ordering queue(7, 10ms, 254);
    std::vector<int> delivered;
    for (auto offset : permutation) {
      const auto status =
          receive(queue, (254 + offset) & 255, static_cast<int>(offset),
                  delivered);
      CHECK((status == result::ready || status == result::buffered));
    }
    CHECK(delivered == std::vector<int>{0, 1, 2, 3, 4});
    CHECK(queue.expected() == 3);
    CHECK(queue.buffered() == 0);
    CHECK_FALSE(queue.deadline());
  } while (std::next_permutation(permutation.begin(), permutation.end()));
}

TEST_CASE("urma ordering discards duplicates without replacing payload") {
  ordering queue(4, 10ms);
  std::vector<int> delivered;
  CHECK(receive(queue, 1, 10, delivered) == result::buffered);
  CHECK(receive(queue, 1, 99, delivered) == result::duplicate);
  CHECK(receive(queue, 0, 0, delivered) == result::ready);
  CHECK(receive(queue, 0, 99, delivered) == result::duplicate);
  CHECK(delivered == std::vector<int>{0, 10});
  CHECK_FALSE(queue.failure());
}

TEST_CASE("urma ordering enforces window and ambiguous half range") {
  for (auto incoming : {4u, 128u}) {
    ordering queue(4, 10ms);
    auto value = std::make_unique<int>(9);
    CHECK(queue.accept(incoming, std::move(value), start) ==
          result::window_exceeded);
    CHECK(value);
    CHECK(queue.accept(0, std::move(value), start) ==
          result::window_exceeded);
    CHECK(queue.expected() == 0);
    CHECK(queue.buffered() == 0);
  }
  ordering queue(4, 10ms);
  std::vector<int> delivered;
  CHECK(receive(queue, 3, 3, delivered) == result::buffered);
  CHECK(receive(queue, 0, 0, delivered) == result::ready);
  CHECK(receive(queue, 1, 1, delivered) == result::ready);
  CHECK(receive(queue, 2, 2, delivered) == result::ready);
  CHECK(delivered == std::vector<int>{0, 1, 2, 3});
}

TEST_CASE("urma ordering timeout fires without new completions") {
  ordering queue(5, 10ms);
  std::vector<int> delivered;
  REQUIRE(receive(queue, 2, 2, delivered) == result::buffered);
  CHECK(queue.deadline() == start + 10ms);
  CHECK_FALSE(queue.check_timeout(start + 9ms));
  CHECK(receive(queue, 2, 99, delivered, start + 9ms) == result::duplicate);
  CHECK(queue.deadline() == start + 10ms);
  CHECK(queue.check_timeout(start + 10ms));
  CHECK(queue.failure() == result::timed_out);
  CHECK(receive(queue, 0, 0, delivered, start + 11ms) == result::timed_out);
  CHECK(delivered.empty());
  CHECK(queue.buffered() == 1);
  CHECK_FALSE(queue.deadline());
}

TEST_CASE("urma ordering progress starts deadline for next gap") {
  ordering queue(6, 10ms);
  std::vector<int> delivered;
  REQUIRE(receive(queue, 3, 3, delivered) == result::buffered);
  REQUIRE(receive(queue, 1, 1, delivered) == result::buffered);
  REQUIRE(receive(queue, 0, 0, delivered, start + 9ms) == result::ready);
  CHECK(delivered == std::vector<int>{0, 1});
  CHECK(queue.expected() == 2);
  CHECK(queue.deadline() == start + 19ms);
  CHECK_FALSE(queue.check_timeout(start + 18ms));
  REQUIRE(receive(queue, 2, 2, delivered, start + 18ms) == result::ready);
  CHECK(delivered == std::vector<int>{0, 1, 2, 3});
  CHECK_FALSE(queue.check_timeout(start + 100ms));
  CHECK_FALSE(queue.deadline());
}

TEST_CASE("urma ordering rejects late gap recovery and invalid sequence") {
  ordering queue(4, 10ms);
  std::vector<int> delivered;
  REQUIRE(receive(queue, 1, 1, delivered) == result::buffered);
  CHECK(receive(queue, 0, 0, delivered, start + 10ms) == result::timed_out);
  CHECK(delivered.empty());

  ordering invalid(4, 10ms);
  CHECK(receive(invalid, 256, 0, delivered) == result::invalid_sequence);
  CHECK(invalid.failure() == result::invalid_sequence);
}

TEST_CASE("urma ordering resource lifetime follows delivery clear and destruction") {
  using owner = std::shared_ptr<int>;
  using owned_ordering = coro_io::detail::urma_receive_ordering<owner, 8>;
  auto value = std::make_shared<int>(7);
  std::weak_ptr<int> retained = value;
  {
    owned_ordering queue(4, 10ms);
    REQUIRE(queue.accept(1, std::move(value), start) == result::buffered);
    CHECK_FALSE(retained.expired());
    owner first = std::make_shared<int>(0);
    REQUIRE(queue.accept(0, std::move(first), start) == result::ready);
    auto ready = queue.pop_ready(start);
    REQUIRE(ready);
    CHECK_FALSE(retained.expired());
    ready.reset();
    CHECK(retained.expired());

    value = std::make_shared<int>(9);
    retained = value;
    REQUIRE(queue.accept(3, std::move(value), start) == result::buffered);
    queue.clear();
    CHECK(retained.expired());
    CHECK(queue.buffered() == 0);
    CHECK_FALSE(queue.deadline());
    CHECK(queue.expected() == 2);

    value = std::make_shared<int>(10);
    retained = value;
    REQUIRE(queue.accept(3, std::move(value), start) == result::buffered);
  }
  CHECK(retained.expired());
}

TEST_CASE("urma ordering connections isolate sequence buffers and failures") {
  ordering first(4, 10ms);
  ordering second(4, 10ms);
  std::vector<int> first_data;
  std::vector<int> second_data;
  CHECK(receive(first, 1, 1, first_data) == result::buffered);
  CHECK(receive(second, 0, 10, second_data) == result::ready);
  CHECK(first.check_timeout(start + 10ms));
  CHECK(receive(second, 1, 11, second_data, start + 20ms) == result::ready);
  CHECK(first_data.empty());
  CHECK(second_data == std::vector<int>{10, 11});
  CHECK_FALSE(second.failure());
}

TEST_CASE("urma ordering send sequence follows provider acceptance") {
  using coro_io::detail::urma_post_outcome;
  using coro_io::detail::urma_send_ordering;
  using sequence = coro_io::detail::urma_order_sequence<
      coro_io::detail::kUrmaOrderSequenceBits>;
  urma_send_ordering sender(sequence::mask);
  CHECK(sender.current() == sequence::mask);
  sender.finish(urma_post_outcome::rejected);
  CHECK(sender.current() == sequence::mask);
  sender.finish(urma_post_outcome::accepted);
  CHECK(sender.current() == 0);
  sender.finish(urma_post_outcome::accepted);
  CHECK(sender.current() == 1);
  sender.finish(urma_post_outcome::unknown);
  CHECK(sender.failed());
  CHECK(sender.current() == 2);
  sender.finish(urma_post_outcome::rejected);
  sender.finish(urma_post_outcome::accepted);
  CHECK(sender.current() == 2);
}

TEST_CASE("urma ordering handshake requires matching mode and width") {
  using coro_io::detail::kUrmaOrderSequenceBits;
  using coro_io::detail::urma_order_compatible;
  for (uint32_t local = 0; local <= 3; ++local) {
    for (uint32_t remote = 0; remote <= 3; ++remote) {
      CHECK(urma_order_compatible(local, remote, kUrmaOrderSequenceBits) ==
            (local <= 2 && local == remote));
    }
  }
  CHECK(urma_order_compatible(0, 0, 0));
  CHECK_FALSE(urma_order_compatible(1, 1, 24));
  CHECK_FALSE(urma_order_compatible(2, 2, 64));
}

TEST_CASE("urma ordering 21 bit message fragments preserve byte stream") {
  using bytes = std::unique_ptr<std::string>;
  using queue_type = coro_io::detail::urma_receive_ordering<
      bytes, coro_io::detail::kUrmaOrderSequenceBits>;
  constexpr auto mask = coro_io::detail::urma_order_sequence<
      coro_io::detail::kUrmaOrderSequenceBits>::mask;
  queue_type queue(8, 10ms, mask - 1);
  std::string delivered;
  const auto feed = [&](uint32_t sn, std::string payload) {
    auto value = std::make_unique<std::string>(std::move(payload));
    auto status = queue.accept(sn, std::move(value), start);
    if (status == result::ready) {
      delivered += *value;
      while (auto next = queue.pop_ready(start))
        delivered += **next;
    }
    return status;
  };
  CHECK(feed(0, "body") == result::buffered);
  CHECK(feed(mask, std::string(8192, 'x')) == result::buffered);
  CHECK(feed(1, "") == result::buffered);  // zero-length close marker
  CHECK(delivered.empty());
  CHECK(feed(mask - 1, "header") == result::ready);
  CHECK(delivered == "header" + std::string(8192, 'x') + "body");
  CHECK(queue.expected() == 2);
  CHECK(queue.buffered() == 0);
}
