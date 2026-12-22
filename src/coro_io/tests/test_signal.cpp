#include <doctest.h>

#include <chrono>
#include <future>
#include <memory>
#include <thread>
#include <vector>

#include "async_simple/Signal.h"
#include "async_simple/coro/Collect.h"
#include "async_simple/coro/Lazy.h"
#include "async_simple/coro/SyncAwait.h"

namespace {
constexpr auto repeat_signal = static_cast<async_simple::SignalType>(1ull << 32);

async_simple::coro::Lazy<int> signal_value(int value) { co_return value; }

async_simple::coro::Lazy<void> repeat_signal_collect() {
  for (int i = 0; i < 32; ++i) {
    std::vector<async_simple::coro::Lazy<int>> tasks;
    tasks.push_back(signal_value(i));
    tasks.push_back(signal_value(i + 1));
    auto results = co_await async_simple::coro::collectAll(std::move(tasks));
    REQUIRE(results.size() == 2);
    CHECK(results[0].value() == i);
    CHECK(results[1].value() == i + 1);
  }
}
}  // namespace

TEST_CASE("signal chain replaces and clears its target") {
  auto parent = async_simple::Signal::create();
  async_simple::Slot slot(parent.get());
  for (int i = 0; i < 32; ++i) {
    auto previous = async_simple::Signal::create();
    auto current = async_simple::Signal::create();
    slot.chainedSignal(previous.get());
    slot.chainedSignal(current.get());
    parent->emits(repeat_signal);
    CHECK(previous->state() == async_simple::None);
    CHECK(current->state() == repeat_signal);
    slot.chainedSignal(nullptr);
    parent->emits(static_cast<async_simple::SignalType>(1ull << 33));
    CHECK(current->state() == repeat_signal);
  }
}

TEST_CASE("signal chain allows rebinding from its callback") {
  auto parent = async_simple::Signal::create();
  auto previous = async_simple::Signal::create();
  auto current = async_simple::Signal::create();
  async_simple::Slot slot(parent.get());
  async_simple::Slot receiver(previous.get());
  int calls = 0;
  REQUIRE(receiver.emplace(repeat_signal, [&](auto, auto*) {
    ++calls;
    slot.chainedSignal(current.get());
    parent->emits(repeat_signal);
  }));
  slot.chainedSignal(previous.get());
  parent->emits(repeat_signal);
  CHECK(calls == 1);
  CHECK(current->state() == repeat_signal);
}

TEST_CASE("signal chain keeps an active callback alive during replacement") {
  auto parent = async_simple::Signal::create();
  auto previous = async_simple::Signal::create();
  auto current = async_simple::Signal::create();
  std::weak_ptr<async_simple::Signal> previous_lifetime = previous;
  async_simple::Slot slot(parent.get());
  auto receiver = std::make_unique<async_simple::Slot>(previous.get());
  std::promise<void> entered;
  auto entered_future = entered.get_future();
  std::promise<void> resume;
  auto resume_future = resume.get_future();
  REQUIRE(receiver->emplace(repeat_signal, [&](auto, auto*) {
    entered.set_value();
    resume_future.wait();
  }));
  slot.chainedSignal(previous.get());
  std::thread emitter([&] { parent->emits(repeat_signal); });
  const bool active = entered_future.wait_for(std::chrono::seconds(5)) ==
                      std::future_status::ready;
  CHECK(active);
  if (active) {
    slot.chainedSignal(current.get());
    receiver.reset();
    previous.reset();
    CHECK_FALSE(previous_lifetime.expired());
    parent->emits(repeat_signal);
    CHECK(current->state() == repeat_signal);
    slot.chainedSignal(nullptr);
  }
  resume.set_value();
  emitter.join();
  if (active)
    CHECK(previous_lifetime.expired());
}

TEST_CASE("signal chain releases repeated collectAll bindings") {
  auto parent = async_simple::Signal::create();
  async_simple::coro::syncAwait(repeat_signal_collect().setLazyLocal(parent.get()));
}
