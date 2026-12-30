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
#include <array>
#include <cstdlib>
#include <memory>
#include <string>
#include <sstream>
#include <thread>
#include <variant>
#include <vector>
#include <ylt/coro_rpc/coro_rpc_client.hpp>

#include "doctest.h"

#ifdef _WIN32
inline void set_test_env(const char* name, const char* value) {
  _putenv_s(name, value);
}
inline void unset_test_env(const char* name) { _putenv_s(name, ""); }
#else
inline void set_test_env(const char* name, const char* value) {
  setenv(name, value, 1);
}
inline void unset_test_env(const char* name) { unsetenv(name); }
#endif

class scoped_env_var {
 public:
  scoped_env_var(const char* name, const char* value) : name_(name) {
    const char* old = std::getenv(name);
    if (old) {
      old_value_ = old;
      had_value_ = true;
    }
    set_test_env(name, value);
  }

  ~scoped_env_var() {
    if (had_value_) {
      set_test_env(name_.c_str(), old_value_.c_str());
    }
    else {
      unset_test_env(name_.c_str());
    }
  }

 private:
  std::string name_;
  std::string old_value_;
  bool had_value_ = false;
};

#ifdef YLT_ENABLE_URMA
#include <ylt/coro_io/urma/urma_async_event.hpp>
#include <ylt/coro_io/urma/urma_jfc_group.hpp>
#include <ylt/coro_io/urma/urma_rpc_env.hpp>


TEST_CASE("urma rpc ordering env defaults and explicit options") {
  scoped_env_var mode("MC_YLT_URMA_ORDER_MODE", "");
  scoped_env_var window("MC_YLT_URMA_ORDER_WINDOW", "");
  scoped_env_var timeout("MC_YLT_URMA_ORDER_TIMEOUT_MS", "");
  auto config = coro_io::detail::make_urma_rpc_config_from_env();
  CHECK(config.order_mode == 0);
  CHECK(config.order_window == 64);
  CHECK(config.order_timeout_ms == 1000);
  for (const char* value : {"0", "1", "2"}) {
    scoped_env_var selected("MC_YLT_URMA_ORDER_MODE", value);
    scoped_env_var selected_window("MC_YLT_URMA_ORDER_WINDOW", "16");
    scoped_env_var selected_timeout("MC_YLT_URMA_ORDER_TIMEOUT_MS", "20");
    config = coro_io::detail::make_urma_rpc_config_from_env();
    CHECK(config.order_mode == static_cast<uint32_t>(*value - '0'));
    CHECK(config.order_window == 16);
    CHECK(config.order_timeout_ms == 20);
  }
}

TEST_CASE("urma rpc ordering env rejects invalid values") {
  scoped_env_var mode("MC_YLT_URMA_ORDER_MODE", "2");
  scoped_env_var window("MC_YLT_URMA_ORDER_WINDOW", "64");
  scoped_env_var timeout("MC_YLT_URMA_ORDER_TIMEOUT_MS", "1000");
  for (const char* value : {"-1", "3", "abc", "2x", "4294967296"}) {
    scoped_env_var invalid("MC_YLT_URMA_ORDER_MODE", value);
    CHECK_THROWS_AS(coro_io::detail::make_urma_rpc_config_from_env(),
                    std::invalid_argument);
  }
  for (const char* value : {"0", "1048576", "-1", "abc"}) {
    scoped_env_var invalid("MC_YLT_URMA_ORDER_WINDOW", value);
    CHECK_THROWS_AS(coro_io::detail::make_urma_rpc_config_from_env(),
                    std::invalid_argument);
  }
  {
    scoped_env_var invalid("MC_YLT_URMA_ORDER_TIMEOUT_MS", "0");
    CHECK_THROWS_AS(coro_io::detail::make_urma_rpc_config_from_env(),
                    std::invalid_argument);
  }
}

TEST_CASE("reliable pool cannot silently fall back to native URMA") {
  scoped_env_var pool("MC_YLT_URMA_POOL_ENABLE", "1");
  scoped_env_var disabled("MC_YLT_URMA_RELIABILITY_ENABLE", "0");
  CHECK_THROWS_AS(coro_io::detail::make_urma_rpc_config_from_env(),
                  std::invalid_argument);
#ifndef YLT_URMA_RELIABILITY_PROVIDER
  scoped_env_var enabled("MC_YLT_URMA_RELIABILITY_ENABLE", "1");
  CHECK_THROWS_AS(coro_io::detail::make_urma_rpc_config_from_env(),
                  std::invalid_argument);
#endif
}

TEST_CASE("urma rpc env enable parsing") {
  {
    scoped_env_var env("MC_YLT_URMA_ENABLE", "");
    scoped_env_var legacy_env("URMA_RPC_ENABLE", "1");
    CHECK_FALSE(coro_io::detail::urma_rpc_env_enabled());
  }
  {
    scoped_env_var env("MC_YLT_URMA_ENABLE", "1");
    CHECK(coro_io::detail::urma_rpc_env_enabled());
  }
  {
    scoped_env_var env("MC_YLT_URMA_ENABLE", "ON");
    CHECK(coro_io::detail::urma_rpc_env_enabled());
  }
  {
    scoped_env_var env("MC_YLT_URMA_ENABLE", "true");
    CHECK(coro_io::detail::urma_rpc_env_enabled());
  }
  {
    scoped_env_var env("MC_YLT_URMA_ENABLE", "yes");
    CHECK(coro_io::detail::urma_rpc_env_enabled());
  }
  {
    scoped_env_var env("MC_YLT_URMA_ENABLE", "0");
    CHECK_FALSE(coro_io::detail::urma_rpc_env_enabled());
  }
  {
    scoped_env_var env("MC_YLT_URMA_ENABLE", "abc");
    CHECK_FALSE(coro_io::detail::urma_rpc_env_enabled());
  }
}

TEST_CASE("urma rpc env config parsing uses defaults for invalid values") {
  scoped_env_var enable("MC_YLT_URMA_ENABLE", "1");
  scoped_env_var device("MC_YLT_URMA_DEVICE", "test_dev");
  scoped_env_var eid("MC_YLT_URMA_EID_INDEX", "7");
  scoped_env_var cq("MC_YLT_URMA_CQ_SIZE", "abc");
  scoped_env_var recv("MC_YLT_URMA_RECV_BUFFER_CNT", "9");
  scoped_env_var send("MC_YLT_URMA_SEND_BUFFER_CNT", "10");
  scoped_env_var buffer("MC_YLT_URMA_BUFFER_SIZE", "8192");
  scoped_env_var memory("MC_YLT_URMA_MAX_MEMORY_USAGE", "16777216");
  scoped_env_var tp("MC_YLT_URMA_TP_TYPE", "rtp");
  scoped_env_var priority("MC_YLT_URMA_PRIORITY", "7");

  auto config = coro_io::detail::make_urma_rpc_config_from_env();
  CHECK(config.device_name == "test_dev");
  CHECK(config.eid_index == 7);
  CHECK(config.cq_size == coro_io::urma_socket_t::config_t{}.cq_size);
  CHECK(config.recv_buffer_cnt == 9);
  CHECK(config.send_buffer_cnt == 10);
  CHECK(config.buffer_size == 8192);
  CHECK(config.max_memory_usage == 16777216);
  CHECK(config.tp_type == URMA_RTP);
  CHECK(config.jfs_priority == 7);
}

TEST_CASE("urma priority selection follows transport type capability") {
  urma_device_attr_t attr{};
  attr.dev_cap.priority_info[3].tp_type.bs.rtp = 1;
  attr.dev_cap.priority_info[7].tp_type.bs.ctp = 1;
  attr.dev_cap.priority_info[11].tp_type.bs.utp = 1;

  using state_t = coro_io::detail::urma_socket_shared_state_t;
  CHECK(state_t::get_priority(attr, 3, URMA_RTP).value() == 3);
  CHECK(state_t::get_priority(attr, 3, URMA_CTP).value() == 7);
  CHECK(state_t::get_priority(attr, 3, URMA_UTP).value() == 11);
  CHECK_FALSE(state_t::get_priority(attr, 16, URMA_RTP).has_value());
}

TEST_CASE("urma buffer pool exposes initialization failure") {
  coro_io::urma_buffer_pool_t pool(nullptr, 0, 1);
  CHECK_FALSE(pool.is_valid());
  CHECK(pool.total_buffer_count() == 0);
}

TEST_CASE("urma client init recovers after failure") {
  auto executor = coro_io::get_global_executor();
  coro_io::urma_socket_t::config_t valid_config;
  bool found_usable_device = false;
  for (const auto& device :
       coro_io::urma_device_manager::instance().get_all_devices()) {
    auto pool = device->get_buffer_pool();
    if (!pool)
      continue;
    valid_config.device_name = device->name();
    valid_config.eid_index = device->eid_index();
    valid_config.buffer_size = static_cast<uint32_t>(pool->buffer_size());
    valid_config.max_memory_usage = pool->total_memory_size();
    valid_config.tp_type =
        device->supports_rm_rtp() && !device->supports_rm_ctp() ? URMA_RTP
                                                                : URMA_CTP;
    valid_config.event_mode = false;
    coro_io::socket_wrapper_t probe(executor);
    if (probe.init_client(valid_config)) {
      found_usable_device = true;
      break;
    }
  }
  if (!found_usable_device)
    return;

  coro_io::socket_wrapper_t socket(executor);
  auto invalid_config = valid_config;
  invalid_config.device_name = "device_that_should_not_exist_for_test";
  CHECK_FALSE(socket.init_client(invalid_config));
  CHECK_FALSE(socket.init_ok());
  REQUIRE(socket.init_client(valid_config));
  CHECK(socket.init_ok());
}

TEST_CASE("urma rpc env event mode defaults to on and can be overridden") {
  {
    scoped_env_var enable("MC_YLT_URMA_ENABLE", "1");
    auto config = coro_io::detail::make_urma_rpc_config_from_env();
    CHECK(config.event_mode == true);
    CHECK(config.busy_poll_budget ==
          coro_io::urma_socket_t::config_t{}.busy_poll_budget);
  }
  {
    scoped_env_var enable("MC_YLT_URMA_ENABLE", "1");
    scoped_env_var mode("MC_YLT_URMA_EVENT_MODE", "0");
    auto config = coro_io::detail::make_urma_rpc_config_from_env();
    CHECK(config.event_mode == false);
  }
  {
    scoped_env_var enable("MC_YLT_URMA_ENABLE", "1");
    scoped_env_var mode("MC_YLT_URMA_EVENT_MODE", "off");
    auto config = coro_io::detail::make_urma_rpc_config_from_env();
    CHECK(config.event_mode == false);
  }
  {
    scoped_env_var enable("MC_YLT_URMA_ENABLE", "1");
    scoped_env_var budget("MC_YLT_URMA_BUSY_POLL_BUDGET", "32");
    auto config = coro_io::detail::make_urma_rpc_config_from_env();
    CHECK(config.busy_poll_budget == 32);
  }
}

TEST_CASE("urma rpc env pending poll budget and jfc moderation") {
  {
    scoped_env_var enable("MC_YLT_URMA_ENABLE", "1");
    auto config = coro_io::detail::make_urma_rpc_config_from_env();
    // A productive event must not be followed by extra polling: the jfce fd
    // already signalled. 1 leaves headroom for a CQE that lands between the
    // last drain and the rearm.
    CHECK(config.pending_poll_budget == 1);
    // Event wake-up latency is bounded by CQ event moderation, so the default
    // asks for one event per CQE and leaves the period to the driver.
    CHECK(config.jfc_moderate_count == 1);
    CHECK(config.jfc_moderate_period == -1);
    // Timer-mode fallback polls from the reactor thread instead of arming an
    // asio timer per tick; MC_YLT_URMA_POLL_SPIN=0 restores the timer cadence.
    CHECK(config.poll_spin == true);
  }
  {
    scoped_env_var enable("MC_YLT_URMA_ENABLE", "1");
    scoped_env_var spin("MC_YLT_URMA_POLL_SPIN", "0");
    auto config = coro_io::detail::make_urma_rpc_config_from_env();
    CHECK(config.poll_spin == false);
  }
  {
    scoped_env_var enable("MC_YLT_URMA_ENABLE", "1");
    scoped_env_var spin("MC_YLT_URMA_POLL_SPIN", "on");
    auto config = coro_io::detail::make_urma_rpc_config_from_env();
    CHECK(config.poll_spin == true);
  }
  {
    scoped_env_var enable("MC_YLT_URMA_ENABLE", "1");
    auto config = coro_io::detail::make_urma_rpc_config_from_env();
    // I/O time share in percent; 50% == 8 poll rounds before a yield.
    CHECK(config.io_rate == 50);
    CHECK(config.poll_rounds == 0);
  }
  {
    scoped_env_var enable("MC_YLT_URMA_ENABLE", "1");
    scoped_env_var rate("MC_YLT_URMA_IO_RATE", "64");
    auto config = coro_io::detail::make_urma_rpc_config_from_env();
    CHECK(config.io_rate == 64);
  }
  {
    scoped_env_var enable("MC_YLT_URMA_ENABLE", "1");
    scoped_env_var rate("MC_YLT_URMA_IO_RATE", "4096");
    auto config = coro_io::detail::make_urma_rpc_config_from_env();
    // 100% would never yield the reactor loop; clamp to the 1..99 range.
    CHECK(config.io_rate == 99);
  }
  {
    scoped_env_var enable("MC_YLT_URMA_ENABLE", "1");
    scoped_env_var rate("MC_YLT_URMA_IO_RATE", "0");
    auto config = coro_io::detail::make_urma_rpc_config_from_env();
    CHECK(config.io_rate == 1);  // 0 would mean "never poll"
  }
  {
    scoped_env_var enable("MC_YLT_URMA_ENABLE", "1");
    scoped_env_var rounds("MC_YLT_URMA_POLL_ROUNDS", "64");
    auto config = coro_io::detail::make_urma_rpc_config_from_env();
    // Raw override wins over the percentage.
    CHECK(config.poll_rounds == 64);
  }
  {
    scoped_env_var enable("MC_YLT_URMA_ENABLE", "1");
    scoped_env_var rounds("MC_YLT_URMA_POLL_ROUNDS", "9999");
    auto config = coro_io::detail::make_urma_rpc_config_from_env();
    CHECK(config.poll_rounds == coro_io::detail::kMaxPollRounds);  // clamped
  }
  {
    scoped_env_var enable("MC_YLT_URMA_ENABLE", "1");
    scoped_env_var pending("MC_YLT_URMA_PENDING_POLL_BUDGET", "8");
    scoped_env_var count("MC_YLT_URMA_JFC_MODERATE_COUNT", "-1");
    scoped_env_var period("MC_YLT_URMA_JFC_MODERATE_PERIOD", "50");
    auto config = coro_io::detail::make_urma_rpc_config_from_env();
    CHECK(config.pending_poll_budget == 8);
    CHECK(config.jfc_moderate_count == -1);
    CHECK(config.jfc_moderate_period == 50);
  }
  {
    // count=-1 and period=-1 is the A/B control arm: urma_modify_jfc is skipped
    // entirely and the driver default moderation applies.
    scoped_env_var enable("MC_YLT_URMA_ENABLE", "1");
    scoped_env_var count("MC_YLT_URMA_JFC_MODERATE_COUNT", "-1");
    scoped_env_var period("MC_YLT_URMA_JFC_MODERATE_PERIOD", "-1");
    auto config = coro_io::detail::make_urma_rpc_config_from_env();
    CHECK(config.jfc_moderate_count == -1);
    CHECK(config.jfc_moderate_period == -1);
  }
  {
    scoped_env_var enable("MC_YLT_URMA_ENABLE", "1");
    scoped_env_var count("MC_YLT_URMA_JFC_MODERATE_COUNT", "70000");
    scoped_env_var period("MC_YLT_URMA_JFC_MODERATE_PERIOD", "70000");
    auto config = coro_io::detail::make_urma_rpc_config_from_env();
    // Out of uint16 range: fall back to the driver default instead of failing.
    CHECK(config.jfc_moderate_count == -1);
    CHECK(config.jfc_moderate_period == -1);
  }
  {
    scoped_env_var enable("MC_YLT_URMA_ENABLE", "1");
    scoped_env_var count("MC_YLT_URMA_JFC_MODERATE_COUNT", "0");
    auto config = coro_io::detail::make_urma_rpc_config_from_env();
    // 0 is not a meaningful CQ event count: treat it as "driver default".
    CHECK(config.jfc_moderate_count == -1);
  }
  {
    scoped_env_var enable("MC_YLT_URMA_ENABLE", "1");
    scoped_env_var pending("MC_YLT_URMA_PENDING_POLL_BUDGET", "100000");
    auto config = coro_io::detail::make_urma_rpc_config_from_env();
    // Unbounded spins would hold the reactor thread; clamp instead.
    CHECK(config.pending_poll_budget == 4096);
  }
  {
    scoped_env_var enable("MC_YLT_URMA_ENABLE", "1");
    scoped_env_var pending("MC_YLT_URMA_PENDING_POLL_BUDGET", "abc");
    auto config = coro_io::detail::make_urma_rpc_config_from_env();
    CHECK(config.pending_poll_budget == 1);
  }
  {
    scoped_env_var enable("MC_YLT_URMA_ENABLE", "1");
    scoped_env_var pending("MC_YLT_URMA_PENDING_POLL_BUDGET", "-5");
    auto config = coro_io::detail::make_urma_rpc_config_from_env();
    // Negative values do not parse into std::size_t: keep the default.
    CHECK(config.pending_poll_budget == 1);
  }
}

TEST_CASE("urma rpc shared jfc env defaults and clamping") {
  {
    scoped_env_var enable("MC_YLT_URMA_ENABLE", "1");
    auto config = coro_io::detail::make_urma_rpc_config_from_env();
    // Sharing a JFC between sockets is opt-in: it needs driver support for
    // several jetties on one completion queue.
    CHECK(config.shared_jfc == false);
    CHECK(config.group_cq_size == 2048);
    // The shared poll loop sleeps after 1ms without completions by default.
    CHECK(config.shared_jfc_idle_us == 1000);
  }
  {
    scoped_env_var enable("MC_YLT_URMA_ENABLE", "1");
    scoped_env_var idle("MC_YLT_URMA_SHARED_JFC_IDLE_US", "0");
    auto config = coro_io::detail::make_urma_rpc_config_from_env();
    CHECK(config.shared_jfc_idle_us == 0);  // always spin
  }
  {
    scoped_env_var enable("MC_YLT_URMA_ENABLE", "1");
    scoped_env_var idle("MC_YLT_URMA_SHARED_JFC_IDLE_US", "99999999");
    auto config = coro_io::detail::make_urma_rpc_config_from_env();
    CHECK(config.shared_jfc_idle_us == 1000000);
  }
  {
    scoped_env_var enable("MC_YLT_URMA_ENABLE", "1");
    scoped_env_var idle("MC_YLT_URMA_SHARED_JFC_IDLE_US", "abc");
    auto config = coro_io::detail::make_urma_rpc_config_from_env();
    CHECK(config.shared_jfc_idle_us == 1000);  // invalid: default kept
  }
}

TEST_CASE("urma rpc env tcp liveness defaults to on") {
  {
    scoped_env_var enable("MC_YLT_URMA_ENABLE", "1");
    auto config = coro_io::detail::make_urma_rpc_config_from_env();
    // The handshake TCP connection stays open so a vanished peer is noticed.
    CHECK(config.tcp_liveness == true);
  }
  {
    scoped_env_var enable("MC_YLT_URMA_ENABLE", "1");
    scoped_env_var liveness("MC_YLT_URMA_TCP_LIVENESS", "0");
    auto config = coro_io::detail::make_urma_rpc_config_from_env();
    CHECK(config.tcp_liveness == false);
  }
  {
    scoped_env_var enable("MC_YLT_URMA_ENABLE", "1");
    scoped_env_var shared("MC_YLT_URMA_SHARED_JFC", "on");
    scoped_env_var cq("MC_YLT_URMA_GROUP_CQ_SIZE", "4096");
    auto config = coro_io::detail::make_urma_rpc_config_from_env();
    CHECK(config.shared_jfc == true);
    CHECK(config.group_cq_size == 4096);
  }
  {
    scoped_env_var enable("MC_YLT_URMA_ENABLE", "1");
    scoped_env_var cq("MC_YLT_URMA_GROUP_CQ_SIZE", "1");
    auto config = coro_io::detail::make_urma_rpc_config_from_env();
    CHECK(config.group_cq_size == 64);  // clamped to the minimum useful depth
  }
  {
    scoped_env_var enable("MC_YLT_URMA_ENABLE", "1");
    scoped_env_var cq("MC_YLT_URMA_GROUP_CQ_SIZE", "1000000");
    auto config = coro_io::detail::make_urma_rpc_config_from_env();
    CHECK(config.group_cq_size == 65536);
  }
}

TEST_CASE("urma shared jfc user_ctx codec round trips") {
  using coro_io::detail::decode_ctx;
  using coro_io::detail::encode_ctx;
  using coro_io::detail::urma_ctx_op;
  for (auto op : {urma_ctx_op::send, urma_ctx_op::recv}) {
    for (uint32_t sid : {0u, 1u, 12345u, (1u << 28) - 1}) {
      for (uint32_t seq : {0u, 1u, 0x12345678u, 0xFFFFFFFFu}) {
        const auto decoded = decode_ctx(encode_ctx(op, sid, seq));
        CHECK(decoded.op == op);
        CHECK(decoded.sid == sid);
        CHECK(decoded.seq == seq);
      }
    }
  }
  // Same sid+seq must still differ between send and recv, so a mis-tagged work
  // request is detectable instead of being dispatched to the wrong handler.
  CHECK(encode_ctx(urma_ctx_op::send, 7, 9) !=
        encode_ctx(urma_ctx_op::recv, 7, 9));
}

TEST_CASE("urma seq slot ring matches out-of-order completions") {
  coro_io::detail::seq_slot_ring<int> ring(8);
  CHECK(ring.push(1, 11));
  CHECK(ring.push(2, 22));
  CHECK(ring.in_flight() == 2);
  CHECK(ring.contains(2));
  auto v2 = ring.take(2);  // a shared CQ delivers completions out of order
  REQUIRE(v2.has_value());
  CHECK(*v2 == 22);
  CHECK(!ring.contains(2));
  auto v1 = ring.take(1);  // free slot 1 so seq 9 can wrap onto it
  REQUIRE(v1.has_value());
  CHECK(*v1 == 11);
  CHECK(ring.push(9, 99));  // 9 % 8 == 1
  auto v9 = ring.take(9);
  REQUIRE(v9.has_value());
  CHECK(*v9 == 99);
  CHECK(ring.in_flight() == 0);
  CHECK_FALSE(ring.take(2).has_value());  // already taken
  // A slot that is still occupied refuses a new seq mapping onto it instead of
  // silently overwriting a pending send (which would leak its buffer).
  CHECK(ring.push(3, 33));
  CHECK_FALSE(ring.push(3 + 8, 44));
  CHECK(ring.in_flight() == 1);
}

namespace {
struct mock_group_socket : coro_io::detail::jfc_group_socket {
  int sends = 0;
  int recvs = 0;
  int errors = 0;
  int hw_constructed = 0;
  void on_send_completion(const urma_cr_t&) override { ++sends; }
  void on_recv_completion(const urma_cr_t&) override { ++recvs; }
  void on_group_error(std::error_code) override { ++errors; }
  void on_hw_constructed_completion(const urma_cr_t&) override {
    ++hw_constructed;
  }
};

urma_cr_t make_flush_err_done(uint32_t jetty_id) {
  urma_cr_t cr{};
  cr.status = URMA_CR_WR_FLUSH_ERR_DONE;
  cr.flag.bs.jetty = 1;  // local_id is a jetty id
  cr.local_id = jetty_id;
  cr.user_ctx = 0xDEADBEEFCAFEull;  // documented as invalid
  return cr;
}

urma_cr_t make_group_cr(coro_io::detail::urma_ctx_op op, uint32_t sid,
                        uint32_t seq) {
  urma_cr_t cr{};
  cr.user_ctx = coro_io::detail::encode_ctx(op, sid, seq);
  cr.flag.bs.s_r = (op == coro_io::detail::urma_ctx_op::recv) ? 1 : 0;
  cr.status = URMA_CR_SUCCESS;
  return cr;
}
}  // namespace

TEST_CASE("urma jfc group registry dispatches by socket id") {
  using coro_io::detail::jfc_group_registry;
  using coro_io::detail::jfc_group_socket;
  using coro_io::detail::urma_ctx_op;

  jfc_group_registry registry(/*max_wr=*/512);
  auto a = std::make_shared<mock_group_socket>();
  auto b = std::make_shared<mock_group_socket>();
  const int sid_a = registry.attach(a, 64);
  const int sid_b = registry.attach(b, 64);
  REQUIRE(sid_a >= 0);
  REQUIRE(sid_b >= 0);
  CHECK(sid_a != sid_b);
  CHECK(registry.size() == 2);
  CHECK(registry.used_wr() == 128);

  CHECK(registry.dispatch(make_group_cr(urma_ctx_op::send, sid_a, 1)));
  CHECK(registry.dispatch(make_group_cr(urma_ctx_op::recv, sid_b, 7)));
  CHECK(a->sends == 1);
  CHECK(a->recvs == 0);
  CHECK(b->sends == 0);
  CHECK(b->recvs == 1);

  // Unknown socket id (or a completion that raced with close): dropped.
  CHECK_FALSE(registry.dispatch(make_group_cr(urma_ctx_op::send, 9999u, 1)));

  // Detached socket releases its CQ reservation and stops receiving dispatch.
  CHECK(registry.detach(sid_b));
  CHECK_FALSE(registry.dispatch(make_group_cr(urma_ctx_op::recv, sid_b, 8)));
  CHECK(registry.used_wr() == 64);
  CHECK(registry.size() == 1);

  // The next socket cannot exceed the group CQ depth.
  CHECK(registry.attach(std::make_shared<mock_group_socket>(), 512) == -2);

  // Group-level failure is fanned out to every attached socket.
  mock_group_socket* raw_a = a.get();
  registry.for_each([&registry](jfc_group_socket& socket) {
    socket.on_group_error(std::make_error_code(std::errc::io_error));
  });
  CHECK(raw_a->errors == 1);
}

TEST_CASE("urma jfc group registry never reuses a socket id") {
  using coro_io::detail::jfc_group_registry;
  using coro_io::detail::urma_ctx_op;

  jfc_group_registry registry(/*max_wr=*/512);
  auto old_socket = std::make_shared<mock_group_socket>();
  const int old_sid = registry.attach(old_socket, 64);
  REQUIRE(old_sid >= 0);
  auto stale_cr = make_group_cr(urma_ctx_op::send, old_sid, 1);
  CHECK(registry.detach(old_sid));

  auto new_socket = std::make_shared<mock_group_socket>();
  const int new_sid = registry.attach(new_socket, 64);
  REQUIRE(new_sid >= 0);
  // A completion of the detached socket must not be dispatched to the next
  // socket, which is why ids are monotonic instead of reusing free slots.
  CHECK(new_sid != old_sid);
  CHECK_FALSE(registry.dispatch(stale_cr));
  CHECK(new_socket->sends == 0);
}

TEST_CASE(
    "urma jfc group registry prunes dead sockets and rejects bad records") {
  using coro_io::detail::jfc_group_registry;
  using coro_io::detail::urma_ctx_op;

  jfc_group_registry registry(/*max_wr=*/512);
  {
    auto dead = std::make_shared<mock_group_socket>();
    REQUIRE(registry.attach(dead, 256) >= 0);
  }  // destroyed without detach: attach() must prune the reservation
  auto live = std::make_shared<mock_group_socket>();
  const int sid = registry.attach(live, 256);
  CHECK(sid >= 0);
  CHECK(registry.used_wr() == 256);
  CHECK(registry.size() == 1);

  // Invalid inputs are dropped instead of being misdispatched.
  CHECK(registry.attach(nullptr, 16) == -1);
  urma_cr_t empty_ctx{};
  CHECK_FALSE(registry.dispatch(empty_ctx));
  urma_cr_t bad_op{};
  bad_op.user_ctx =
      coro_io::detail::encode_ctx(static_cast<coro_io::detail::urma_ctx_op>(9),
                                  static_cast<uint32_t>(sid), 1);
  CHECK_FALSE(registry.dispatch(bad_op));

  // max_wr == 0 means "no capacity accounting".
  jfc_group_registry unbounded(/*max_wr=*/0);
  CHECK(unbounded.attach(std::make_shared<mock_group_socket>(), 1000000) >= 0);
}

TEST_CASE("urma jfc group registry drops hardware-constructed records") {
  using coro_io::detail::is_hw_constructed_cr;
  using coro_io::detail::jfc_group_registry;
  using coro_io::detail::urma_ctx_op;

  jfc_group_registry registry(/*max_wr=*/512);
  auto victim = std::make_shared<mock_group_socket>();
  const int sid = registry.attach(victim, 64);
  REQUIRE(sid >= 0);

  // SUSPEND_DONE / FLUSH_ERR_DONE are faked by the hardware and carry an
  // invalid user_ctx. Even when that garbage happens to decode to a live sid,
  // the record must not reach the socket: a zero-length recv would otherwise
  // be taken as a peer close and shut a healthy connection down.
  for (auto status : {URMA_CR_WR_SUSPEND_DONE, URMA_CR_WR_FLUSH_ERR_DONE}) {
    auto recv_cr = make_group_cr(urma_ctx_op::recv, sid, 1);
    recv_cr.status = status;
    CHECK(is_hw_constructed_cr(recv_cr));
    CHECK_FALSE(registry.dispatch(recv_cr));
    auto send_cr = make_group_cr(urma_ctx_op::send, sid, 1);
    send_cr.status = status;
    CHECK_FALSE(registry.dispatch(send_cr));
  }
  CHECK(victim->recvs == 0);
  CHECK(victim->sends == 0);

  // A real error completion still carries a valid user_ctx and is delivered,
  // so the owning socket can fail its pending work.
  auto flushed = make_group_cr(urma_ctx_op::send, sid, 2);
  flushed.status = URMA_CR_WR_FLUSH_ERR;
  CHECK_FALSE(is_hw_constructed_cr(flushed));
  CHECK(registry.dispatch(flushed));
  CHECK(victim->sends == 1);
}

TEST_CASE("urma jfc group registry routes faked records by jetty id") {
  using coro_io::detail::jfc_group_registry;
  using coro_io::detail::urma_ctx_op;

  jfc_group_registry registry(/*max_wr=*/512);
  auto a = std::make_shared<mock_group_socket>();
  auto b = std::make_shared<mock_group_socket>();
  const int sid_a = registry.attach(a, 64);
  const int sid_b = registry.attach(b, 64);
  REQUIRE(sid_a >= 0);
  REQUIRE(sid_b >= 0);
  CHECK(registry.bind_jetty(sid_a, 100));
  CHECK(registry.bind_jetty(sid_b, 200));
  CHECK_FALSE(registry.bind_jetty(9999, 300));  // unknown sid

  // Routed by local_id, never by the garbage user_ctx, and only to the
  // dedicated callback: it must not settle a pending send or recv.
  CHECK(registry.dispatch(make_flush_err_done(200)));
  CHECK(b->hw_constructed == 1);
  CHECK(b->sends == 0);
  CHECK(b->recvs == 0);
  CHECK(a->hw_constructed == 0);

  // local_id is only a jetty id when flag.jetty == 1; JFS/JFR ids live in
  // other id spaces and may alias a bound jetty id.
  auto jfr_record = make_flush_err_done(100);
  jfr_record.flag.bs.jetty = 0;
  CHECK_FALSE(registry.dispatch(jfr_record));
  CHECK_FALSE(registry.dispatch(make_flush_err_done(300)));  // unbound id
  CHECK(a->hw_constructed == 0);

  // Detach drops the jetty route together with the sid.
  CHECK(registry.detach(sid_b));
  CHECK_FALSE(registry.dispatch(make_flush_err_done(200)));
  CHECK(b->hw_constructed == 1);
}

namespace {
// Re-enters the registry from its destructor, as a socket state does through
// release_resources() -> close() -> detach().
struct reentrant_socket : mock_group_socket {
  coro_io::detail::jfc_group_registry* registry = nullptr;
  int sid = -1;
  bool* destroyed = nullptr;
  ~reentrant_socket() override {
    registry->detach(sid);
    *destroyed = true;
  }
};
}  // namespace

TEST_CASE("urma jfc group registry keeps a draining socket pinned") {
  using coro_io::detail::jfc_group_registry;

  jfc_group_registry registry(/*max_wr=*/128);
  bool destroyed = false;
  auto socket = std::make_shared<reentrant_socket>();
  socket->registry = &registry;
  socket->destroyed = &destroyed;
  socket->sid = registry.attach(socket, 64);
  REQUIRE(socket->sid >= 0);
  const int sid = socket->sid;
  CHECK(registry.pin(sid, socket));
  CHECK_FALSE(registry.pin(9999, socket));

  // The application drops its handle while the jetty is still draining: the
  // pin keeps the socket, its routing and its CQ reservation alive.
  socket.reset();
  CHECK_FALSE(destroyed);
  CHECK(registry.has_live_socket());
  CHECK(registry.used_wr() == 64);
  CHECK(registry.attach(std::make_shared<mock_group_socket>(), 128) == -2);

  // Drained: detach releases the reservation and then the pin. The pin is
  // dropped after the registry lock is released, otherwise the destructor's
  // re-entrant detach() would deadlock here.
  CHECK(registry.detach(sid));
  CHECK(destroyed);
  CHECK(registry.used_wr() == 0);
  CHECK_FALSE(registry.has_live_socket());
}

TEST_CASE("urma jfc group registry reports whether a socket still fits") {
  using coro_io::detail::jfc_group_registry;

  jfc_group_registry registry(/*max_wr=*/128);
  CHECK(registry.has_room(128));
  CHECK_FALSE(registry.has_room(129));  // larger than the whole CQ
  auto a = std::make_shared<mock_group_socket>();
  const int sid = registry.attach(a, 100);
  REQUIRE(sid >= 0);
  CHECK(registry.has_room(28));
  CHECK_FALSE(registry.has_room(29));  // the group spills to a new one then
  {
    auto dead = std::make_shared<mock_group_socket>();
    REQUIRE(registry.attach(dead, 28) >= 0);
    CHECK_FALSE(registry.has_room(1));
  }  // died without detaching: has_room() prunes it like attach() does
  CHECK(registry.has_room(28));
  CHECK(registry.detach(sid));
  CHECK(registry.has_room(128));
  CHECK(jfc_group_registry(/*max_wr=*/0).has_room(1u << 30));  // unbounded
}

TEST_CASE("urma jfc group registry resolves a completion batch at once") {
  using coro_io::detail::jfc_group_registry;
  using coro_io::detail::jfc_group_socket;
  using coro_io::detail::urma_ctx_op;

  jfc_group_registry registry(/*max_wr=*/512);
  auto a = std::make_shared<mock_group_socket>();
  auto b = std::make_shared<mock_group_socket>();
  const int sid_a = registry.attach(a, 64);
  const int sid_b = registry.attach(b, 64);
  REQUIRE(sid_a >= 0);
  REQUIRE(sid_b >= 0);
  CHECK(registry.has_live_socket());

  std::array<urma_cr_t, 4> batch{
      make_group_cr(urma_ctx_op::send, sid_a, 1),
      make_group_cr(urma_ctx_op::recv, sid_b, 1),
      make_group_cr(urma_ctx_op::send, 9999u, 1),  // unknown sid
      make_group_cr(urma_ctx_op::recv, sid_a, 1)};
  batch[1].status = URMA_CR_WR_FLUSH_ERR_DONE;  // faked: must be dropped
  std::array<std::shared_ptr<jfc_group_socket>, 4> owners{};
  CHECK(registry.resolve(batch.data(), batch.size(), owners.data()) == 2);
  CHECK(owners[0].get() == a.get());
  CHECK(owners[1] == nullptr);
  CHECK(owners[2] == nullptr);
  CHECK(owners[3].get() == a.get());

  for (std::size_t i = 0; i < batch.size(); ++i)
    if (owners[i])
      jfc_group_registry::deliver(*owners[i], batch[i]);
  CHECK(a->sends == 1);
  CHECK(a->recvs == 1);
  CHECK(b->recvs == 0);

  CHECK(registry.detach(sid_a));
  CHECK(registry.detach(sid_b));
  CHECK_FALSE(registry.has_live_socket());
}

TEST_CASE("urma seq slot ring rejects a completion whose seq tag differs") {
  coro_io::detail::seq_slot_ring<int> ring(8);
  CHECK(ring.push(1, 11));
  // 9 % 8 == 1 but the slot belongs to seq 1: a stale completion must not take
  // it.
  CHECK_FALSE(ring.take(9).has_value());
  CHECK(ring.in_flight() == 1);
  auto v1 = ring.take(1);
  REQUIRE(v1.has_value());
  CHECK(*v1 == 11);
}

TEST_CASE("urma seq slot ring keeps its value when push fails") {
  coro_io::detail::seq_slot_ring<int> ring(8);
  CHECK(ring.push(3, 33));
  // 11 % 8 == 3 is still occupied: a failed push must not overwrite (or
  // consume) the pending value, or the caller would leak its buffer and lose
  // its callback.
  CHECK_FALSE(ring.push(11, 44));
  CHECK(ring.in_flight() == 1);
  auto v3 = ring.take(3);
  REQUIRE(v3.has_value());
  CHECK(*v3 == 33);
}

TEST_CASE("urma seq slot ring drains entries across sequence holes") {
  coro_io::detail::seq_slot_ring<int> ring(8);
  CHECK(ring.push(1, 11));
  auto first = ring.take(1);
  REQUIRE(first.has_value());
  CHECK(*first == 11);
  // seq 9 lands in slot 1 with tag 9, i.e. not congruent to the slot index: a
  // drain that iterated take(0..capacity) would miss it and strand the send.
  CHECK(ring.push(9, 99));
  int drained = 0;
  ring.drain_each([&drained](int&& value) {
    CHECK(value == 99);
    ++drained;
  });
  CHECK(drained == 1);
  CHECK(ring.in_flight() == 0);
}

TEST_CASE("urma io_rate percentage maps to poll rounds per yield") {
  using coro_io::detail::kMaxPollRounds;
  using coro_io::detail::poll_rounds_from_io_rate;

  // rounds = k * P / (100 - P) with k = 8 (one yielded io_context iteration
  // costs about 8 poll rounds). 50% keeps the previous default of 8 rounds.
  CHECK(poll_rounds_from_io_rate(50) == 8);
  CHECK(poll_rounds_from_io_rate(80) == 32);
  CHECK(poll_rounds_from_io_rate(90) == 72);
  CHECK(poll_rounds_from_io_rate(95) == 152);
  CHECK(poll_rounds_from_io_rate(99) == 792);
  CHECK(poll_rounds_from_io_rate(1) == 1);
  // Out-of-range percentages are clamped: 0/100 are not meaningful shares.
  CHECK(poll_rounds_from_io_rate(0) == 1);
  CHECK(poll_rounds_from_io_rate(100) == 792);
  CHECK(poll_rounds_from_io_rate(2000) == 792);
  CHECK(poll_rounds_from_io_rate(50) < poll_rounds_from_io_rate(90));
  for (uint32_t percent = 1; percent <= 99; ++percent)
    CHECK(poll_rounds_from_io_rate(percent) <= kMaxPollRounds);
}

TEST_CASE("urma shared jfc group needs an executor and a device context") {
  using coro_io::detail::urma_jfc_group;
  // Degenerate inputs must fail instead of dereferencing a null executor.
  CHECK(urma_jfc_group::get(nullptr, nullptr, urma_jfc_group::options{}) ==
        nullptr);
}

TEST_CASE("urma async event hub routes object errors to live subscribers") {
  coro_io::urma_async_event_hub hub(/*context=*/nullptr);
  int jetty_a = 0, jetty_b = 0;  // stand-ins for urma objects (addresses)
  auto owner_a = std::make_shared<int>(0);
  auto owner_b = std::make_shared<int>(0);
  std::vector<urma_async_event_type_t> seen_a, seen_b;
  hub.subscribe(&jetty_a, owner_a, [&](urma_async_event_type_t type) {
    seen_a.push_back(type);
  });
  hub.subscribe(&jetty_b, owner_b, [&](urma_async_event_type_t type) {
    seen_b.push_back(type);
  });
  // Without a context there is no async fd, hence no watcher thread.
  CHECK_FALSE(hub.running());
  CHECK(hub.subscriber_count() == 2);

  // An object error reaches only the subscriber of that object.
  CHECK(hub.dispatch(URMA_EVENT_JETTY_ERR, &jetty_a) == 1);
  CHECK(hub.dispatch(URMA_EVENT_JFC_ERR, &jetty_b) == 1);
  CHECK(seen_a == std::vector{URMA_EVENT_JETTY_ERR});
  CHECK(seen_b == std::vector{URMA_EVENT_JFC_ERR});

  // Watermark and port notifications do not close anything.
  CHECK(hub.dispatch(URMA_EVENT_JETTY_LIMIT, &jetty_a) == 0);
  CHECK(hub.dispatch(URMA_EVENT_PORT_DOWN, nullptr) == 0);
  int unknown = 0;
  CHECK(hub.dispatch(URMA_EVENT_JETTY_ERR, &unknown) == 0);

  // A device-fatal event fails every live subscriber.
  CHECK(hub.dispatch(URMA_EVENT_DEV_FATAL, nullptr) == 2);

  // An expired owner is skipped (a recycled address must not reach it), and
  // an unsubscribed object is gone.
  owner_b.reset();
  CHECK(hub.dispatch(URMA_EVENT_JETTY_ERR, &jetty_b) == 0);
  hub.unsubscribe(&jetty_a);
  CHECK(hub.dispatch(URMA_EVENT_JETTY_ERR, &jetty_a) == 0);
  CHECK(seen_a.size() == 2);
  CHECK(seen_b.size() == 2);

  // A new subscription prunes expired entries.
  int jetty_c = 0;
  auto owner_c = std::make_shared<int>(0);
  hub.subscribe(&jetty_c, owner_c, [](urma_async_event_type_t) {
  });
  CHECK(hub.subscriber_count() == 1);
  hub.shutdown();
}

TEST_CASE("urma rpc env disabled keeps default client tcp config") {
  scoped_env_var enable("MC_YLT_URMA_ENABLE", "0");

  coro_rpc::coro_rpc_client client;
  CHECK(std::holds_alternative<coro_rpc::coro_rpc_client::tcp_config>(
      client.get_config().socket_config));
}

TEST_CASE("urma rpc enabled without usable device keeps client constructible") {
  scoped_env_var enable("MC_YLT_URMA_ENABLE", "1");
  scoped_env_var device("MC_YLT_URMA_DEVICE",
                        "device_that_should_not_exist_for_test");

  coro_rpc::coro_rpc_client client;
  CHECK(std::holds_alternative<coro_rpc::coro_rpc_client::tcp_config>(
      client.get_config().socket_config));
}

#else
TEST_CASE("urma rpc env tests compile without urma support") {
  coro_rpc::coro_rpc_client client;
  CHECK(std::holds_alternative<coro_rpc::coro_rpc_client::tcp_config>(
      client.get_config().socket_config));
}
#endif

// Dedicated Mock builds override SDK entry points for Socket integration tests.
#if defined(YLT_ENABLE_URMA) && defined(YLT_URMA_ORDERING_MOCK)
#if defined(YLT_URMA_MOCK_EXPECT_PERF) && !defined(YLT_RPC_PERF_ENABLED)
#error "The performance Mock target requires YLT_RPC_PERF_ENABLED"
#endif
#include <deque>

namespace mock_sdk {
struct posted { uint64_t ctx; char* data; uint32_t length; };
std::deque<posted> recvs;
std::vector<uint64_t> sent;
std::vector<int> sent_opcodes;
std::vector<std::string> accepted_payloads;
std::size_t reject_send_number = 0;
int send_result = 0;
int recv_result = 0;
int poll_result = 0;
bool flush_on_poll = false;
urma_status_t rearm_result = URMA_SUCCESS;
}

extern "C" urma_target_seg_t* urma_register_seg(urma_context_t*, urma_seg_cfg_t* cfg) {
  auto* seg = new urma_target_seg_t{};
  seg->seg.ubva.va = reinterpret_cast<uint64_t>(cfg->va);
  seg->seg.len = cfg->len;
  return seg;
}
extern "C" urma_status_t urma_unregister_seg(urma_target_seg_t* seg) {
  delete seg;
  return URMA_SUCCESS;
}
extern "C" urma_status_t urma_post_jfr_wr(urma_jfr_t*, urma_jfr_wr_t* wr,
                                          urma_jfr_wr_t** bad) {
  if (mock_sdk::recv_result) {
    *bad = mock_sdk::recv_result == 1 ? wr : nullptr;
    return URMA_EAGAIN;
  }
  mock_sdk::recvs.push_back({wr->user_ctx,
      reinterpret_cast<char*>(wr->src.sge[0].addr), wr->src.sge[0].len});
  return URMA_SUCCESS;
}
extern "C" urma_status_t urma_post_jetty_send_wr(urma_jetty_t*, urma_jfs_wr_t* wr,
                                                 urma_jfs_wr_t** bad) {
  mock_sdk::sent.push_back(wr->send.imm_data);
  mock_sdk::sent_opcodes.push_back(static_cast<int>(wr->opcode));
  if (mock_sdk::reject_send_number == mock_sdk::sent.size()) {
    *bad = wr;
    return URMA_EAGAIN;
  }
  if (mock_sdk::send_result) {
    *bad = mock_sdk::send_result == 1 ? wr : nullptr;
    return URMA_EAGAIN;
  }
  if (wr->send.src.num_sge != 0) {
    const auto& sge = wr->send.src.sge[0];
    mock_sdk::accepted_payloads.emplace_back(
        reinterpret_cast<const char*>(sge.addr), sge.len);
  }
  return URMA_SUCCESS;
}
extern "C" urma_status_t urma_delete_jfr(urma_jfr_t* obj) {
  delete obj;
  return URMA_SUCCESS;
}
extern "C" urma_status_t urma_delete_jetty(urma_jetty_t* obj) {
  delete obj;
  return URMA_SUCCESS;
}
extern "C" urma_status_t urma_unimport_jetty(urma_target_jetty_t* obj) {
  delete obj;
  return URMA_SUCCESS;
}

namespace {
using state_type = coro_io::detail::urma_socket_shared_state_t;
struct fixture {
  asio::io_context io;
  coro_io::ExecutorWrapper<> executor{io.get_executor()};
  std::shared_ptr<coro_io::urma_buffer_pool_t> pool;
  std::shared_ptr<state_type> state;

  fixture(uint32_t mode = 2, uint32_t timeout_ms = 10, std::size_t buffers = 32) {
    mock_sdk::recvs.clear();
    mock_sdk::sent.clear();
    mock_sdk::sent_opcodes.clear();
    mock_sdk::accepted_payloads.clear();
    mock_sdk::reject_send_number = 0;
    mock_sdk::recv_result = mock_sdk::send_result = 0;
    mock_sdk::poll_result = 0;
    mock_sdk::flush_on_poll = false;
    mock_sdk::rearm_result = URMA_SUCCESS;
    pool = std::make_shared<coro_io::urma_buffer_pool_t>(nullptr, 4096, buffers);
    REQUIRE(pool->is_valid());
    state = std::make_shared<state_type>(
        std::make_shared<coro_io::urma_device_wrapper_t>(), &executor, 4, 4, 16);
    state->buffer_pool_ = pool;
    state->configure_ordering(mode, 8, std::chrono::milliseconds(timeout_ms));
    state->jfr_.reset(new urma_jfr_t{});
    state->jetty_.reset(new urma_jetty_t{});
    state->remote_jetty_.reset(new urma_target_jetty_t{});
    REQUIRE_FALSE(state->fill_recv_queue());
  }
  ~fixture() {
    if (state) {
      state->close();
      state->finish_drain(true);
      state.reset();
    }
    io.restart();
    io.poll();
    CHECK(pool->outstanding_buffer_count() == 0);
  }

  void complete(std::size_t index, uint32_t sequence, std::string_view payload) {
    REQUIRE(index < mock_sdk::recvs.size());
    const auto item = mock_sdk::recvs[index];
    mock_sdk::recvs.erase(mock_sdk::recvs.begin() + index);
    std::memcpy(item.data, payload.data(), payload.size());
    urma_cr_t cr{};
    cr.status = URMA_CR_SUCCESS;
    cr.opcode = URMA_CR_OPC_SEND_WITH_IMM;
    cr.flag.bs.s_r = 1;
    cr.user_ctx = item.ctx;
    cr.imm_data = sequence;
    cr.completion_len = static_cast<uint32_t>(payload.size());
    state->on_recv_completion(cr);
  }

  std::string receive() {
    std::string value;
    bool called = false;
    state->async_receive([&](auto result) {
      called = true;
      REQUIRE_FALSE(result.first);
      value.assign(static_cast<char*>(state->recv_buffer_.addr), result.second);
      pool->return_buffer(state->recv_buffer_);
    });
    REQUIRE(called);
    return value;
  }
};
}


namespace coro_io {
struct urma_handshake_test {
  static void backend(urma_socket_t& socket, int version) {
    socket.conf_.reliability = version >= 4;
    socket.conf_.send_pool = version == 5;
  }

  static auto write(urma_socket_t& socket, uint32_t mode,
                    const std::vector<uint8_t>& context) {
    socket.conf_.order_mode = mode;
    return socket.write_handshake_frame(context);
  }

  static auto read(urma_socket_t& socket, uint32_t mode,
                   urma_socket_t::urma_socket_info& info,
                   std::vector<uint8_t>& context, std::string_view magic) {
    socket.conf_.order_mode = mode;
    return socket.read_handshake(info, context, magic);
  }
};
}  // namespace coro_io

namespace {
void check_handshake(uint32_t sender, uint32_t receiver, bool dispatched,
                     bool bad_width = false, size_t truncate = 0,
                     int tx_version = 0, int rx_version = 0) {
  using tcp = asio::ip::tcp;
  using handshake = coro_io::urma_handshake_test;
  using socket_type = coro_io::urma_socket_t;
  fixture f(receiver);
  socket_type socket(&f.executor, f.state, 4096, 4);
  tcp::acceptor listener(f.io, {asio::ip::address_v4::loopback(), 0});
  tcp::socket peer(f.io);
  peer.connect(listener.local_endpoint());
  listener.accept(f.state->socket_);
  auto run = [&](auto task) {
    std::optional<std::error_code> result;
    f.io.restart();
    std::move(task).start([&](auto&& value) { result = value.value(); });
    f.io.run();
    REQUIRE(result.has_value());
    return *result;
  };

  const std::vector<uint8_t> context(sizeof(urma_seg_t) + 7, 0xa5);
  handshake::backend(socket, tx_version);
  REQUIRE_FALSE(run(handshake::write(socket, sender, context)));
  f.state->socket_.shutdown(tcp::socket::shutdown_send);
  std::vector<char> frame(1024 + context.size());
  std::error_code ec;
  auto size = asio::read(peer, asio::buffer(frame), ec);
  REQUIRE(ec == asio::error::eof);
  frame.resize(size);
  const auto header = struct_pack::get_needed_size(
      socket_type::urma_socket_info{}).size();
  REQUIRE(size == (sender ? 4 : 2) + header + context.size());
  CHECK(frame[0] == socket_type::urma_md5_first_header);
  CHECK(frame[1] == (tx_version ? tx_version : sender ? 3 : 2));
  if (sender) {
    CHECK(static_cast<uint32_t>(frame[2]) == sender);
    CHECK(frame[3] == 21);
    if (bad_width)
      frame[3] = 20;
  }
  REQUIRE(truncate < size);
  frame.resize(size - truncate);
  const size_t skip = dispatched ? 1 : 0;
  asio::write(peer, asio::buffer(frame.data() + skip, frame.size() - skip));
  peer.shutdown(tcp::socket::shutdown_send);
  socket_type::urma_socket_info info{};
  std::vector<uint8_t> received;
  handshake::backend(socket, rx_version);
  auto error = run(handshake::read(socket, receiver, info, received,
                                   {frame.data(), skip}));
  if (truncate) {
    CHECK(error == asio::error::eof);
  }
  else if (bad_width || sender != receiver || tx_version != rx_version) {
    CHECK(error == std::errc::protocol_error);
  }
  else {
    REQUIRE_FALSE(error);
    CHECK(info.buffer_size == 4096);
    CHECK(info.seg_ctx_size == context.size());
    CHECK(received == context);
  }
}
}  // namespace

TEST_CASE("socket mock handshake checks wire versions and RPC dispatch") {
  for (uint32_t sender = 0; sender <= 2; ++sender) {
    for (uint32_t receiver = 0; receiver <= 2; ++receiver) {
      CAPTURE(sender);
      CAPTURE(receiver);
      check_handshake(sender, receiver, false);
      check_handshake(sender, receiver, true);
    }
  }
}

TEST_CASE("socket mock handshake rejects invalid width and truncated frames") {
  for (int tx : {0, 4, 5})
    for (int rx : {0, 4, 5})
      check_handshake(2, 2, true, false, 0, tx, rx);
  check_handshake(2, 2, true, true);
  check_handshake(1, 1, false, false, 1);
  check_handshake(0, 0, true, false, sizeof(urma_seg_t) + 8);
}

namespace profile = coro_io::urma_benchmark_profile;

struct scoped_profile {
  bool previous_enabled = profile::enabled();
  uint32_t previous_rate = profile::sample_rate_value().load();

  explicit scoped_profile(bool enabled, uint32_t rate = 1) {
    profile::configure(false, 1);
    profile::flush_local_samples();
    profile::reset_merged();
    profile::configure(enabled, rate);
  }
  ~scoped_profile() {
    profile::configure(false, 1);
    profile::flush_local_samples();
    profile::reset_merged();
    profile::configure(previous_enabled, previous_rate);
  }
};

TEST_CASE("socket mock maps actual buffers before message ordering") {
  fixture f;
  // Complete a locally later posted buffer first and retain its payload.
  f.complete(2, 1, "tail");
  CHECK(f.state->recv_order_->buffered() == 1);
  f.complete(0, 0, "head");
  CHECK(f.receive() == "head");
  CHECK(f.receive() == "tail");
  CHECK_FALSE(f.state->has_close_);
  CHECK(f.state->posted_recv_count() == 4);
}

TEST_CASE("socket mock zero length close follows preceding data") {
  fixture f;
  f.complete(2, 2, "");
  f.complete(0, 1, "B");
  CHECK_FALSE(f.state->has_close_);
  f.complete(0, 0, "A");
  CHECK(f.state->has_close_);
  CHECK(f.receive() == "A");
  CHECK(f.receive() == "B");
}

TEST_CASE("socket mock independent timer fires without additional CQE") {
  fixture f(2, 1);
  bool failed = false;
  f.state->async_receive([&](auto result) {
    CHECK(result.first == std::errc::timed_out);
    failed = true;
  });
  f.complete(0, 1, "held");
  f.io.run_for(std::chrono::milliseconds(20));
  CHECK(failed);
  CHECK(f.state->has_close_);
  CHECK(f.state->recv_order_->buffered() == 0);
}

TEST_CASE("socket mock check mode rejects disorder") {
  fixture f(1);
  f.complete(0, 1, "tail");
  CHECK(f.state->has_close_);
}

TEST_CASE("socket mock duplicate local completion cannot consume another buffer") {
  fixture f;
  auto item = mock_sdk::recvs.front();
  f.complete(0, 0, "A");
  CHECK(f.receive() == "A");
  urma_cr_t cr{};
  cr.status = URMA_CR_SUCCESS;
  cr.opcode = URMA_CR_OPC_SEND_WITH_IMM;
  cr.flag.bs.s_r = 1;
  cr.user_ctx = item.ctx;
  cr.imm_data = 1;
  cr.completion_len = 1;
  f.state->on_recv_completion(cr);
  CHECK(f.state->has_close_);
  CHECK(f.state->posted_recv_count() == 4);
}

TEST_CASE("socket mock sender closes on rejection without consuming sequence") {
  fixture f;
  bool rejected = false;
  mock_sdk::send_result = 1;
  f.state->post_send(f.pool->get_buffer(), 1, [&](auto result) {
    rejected = bool(result.first);
  });
  CHECK(rejected);
  CHECK(f.state->wire_send_order_.current() == 0);
  CHECK(f.state->has_close_);
  mock_sdk::send_result = 0;
  int blocked = 0;
  for (int i = 0; i < 2; ++i) {
    f.state->post_send(f.pool->get_buffer(), 1, [&](auto result) {
      CHECK(result.first == std::errc::not_connected);
      ++blocked;
    });
  }
  CHECK(blocked == 2);
  CHECK(mock_sdk::sent == std::vector<uint64_t>{0});
  CHECK(f.state->in_flight_sends() == 0);
  CHECK(f.state->wire_send_order_.current() == 0);
}

TEST_CASE("socket mock unknown send acceptance quarantines until drain") {
  fixture f;
  mock_sdk::send_result = 2;
  bool failed = false;
  f.state->post_send(f.pool->get_buffer(), 1, [&](auto result) {
    failed = bool(result.first);
  });
  CHECK(failed);
  CHECK(f.state->has_close_);
  CHECK(f.state->wire_send_order_.failed());
  CHECK(f.state->quarantined_.size() == 1);
}

TEST_CASE("socket mock unknown receive acceptance keeps posted buffers until drain") {
  fixture f;
  mock_sdk::recv_result = 2;
  f.complete(0, 0, "A");
  CHECK(f.state->has_close_);
  CHECK(f.state->posted_recv_count() == 4);
}

TEST_CASE("socket mock buffer exhaustion fails connection without skipping gap") {
  fixture f(2, 10, 4);
  f.complete(0, 1, "held");
  CHECK(f.state->has_close_);
}

extern "C" urma_jfc_t* urma_create_jfc(urma_context_t*, urma_jfc_cfg_t*) {
  return new urma_jfc_t{};
}
extern "C" urma_status_t urma_delete_jfc(urma_jfc_t* obj) {
  delete obj;
  return URMA_SUCCESS;
}

TEST_CASE("socket mock error callback cannot reenter sending before close") {
  fixture f;
  mock_sdk::send_result = 2;
  bool reentered = false;
  f.state->post_send(f.pool->get_buffer(), 1, [&](auto result) {
    CHECK(result.first);
    CHECK(f.state->has_close_);
    f.state->post_send(f.pool->get_buffer(), 1, [&](auto nested) {
      CHECK(nested.first == std::errc::not_connected);
      reentered = true;
    });
  });
  CHECK(reentered);
  CHECK(mock_sdk::sent.size() == 1);
}

TEST_CASE("socket mock resolved gap cancels independent timer") {
  fixture f(2, 1);
  f.complete(1, 1, "B");
  f.complete(0, 0, "A");
  CHECK(f.receive() == "A");
  CHECK(f.receive() == "B");
  f.io.run_for(std::chrono::milliseconds(5));
  CHECK_FALSE(f.state->has_close_);
}

TEST_CASE("socket mock shared JFC interleaves isolated receive streams") {
  fixture f;
  urma_context_t context{};
  coro_io::detail::urma_jfc_group::options opts{};
  opts.cq_size = 64;
  auto group = coro_io::detail::urma_jfc_group::get(&f.executor, &context, opts);
  REQUIRE(group);
  f.state->group_ = group;
  f.state->group_sid_ = group->attach(f.state, 8);
  REQUIRE(f.state->group_sid_ == 0);
  auto second = std::make_shared<state_type>(
      std::make_shared<coro_io::urma_device_wrapper_t>(), &f.executor, 4, 4, 16);
  second->buffer_pool_ = f.pool;
  second->configure_ordering(2, 8, std::chrono::milliseconds(10));
  second->jfr_.reset(new urma_jfr_t{});
  second->jetty_.reset(new urma_jetty_t{});
  second->group_ = group;
  second->group_sid_ = group->attach(second, 8);
  REQUIRE(second->group_sid_ == 1);
  REQUIRE_FALSE(second->fill_recv_queue());

  coro_io::detail::jfc_group_registry registry(64);
  REQUIRE(registry.attach(f.state, 8) == 0);
  REQUIRE(registry.attach(second, 8) == 1);
  const auto dispatch = [&](std::size_t index, uint32_t sn, const char* data) {
    auto posted = mock_sdk::recvs[index];
    std::memcpy(posted.data, data, 1);
    urma_cr_t cr{};
    cr.status = URMA_CR_SUCCESS;
    cr.opcode = URMA_CR_OPC_SEND_WITH_IMM;
    cr.flag.bs.s_r = 1;
    cr.user_ctx = posted.ctx;
    cr.completion_len = 1;
    cr.imm_data = sn;
    CHECK(registry.dispatch(cr));
  };
  dispatch(2, 1, "B");
  dispatch(6, 0, "X");
  dispatch(0, 0, "A");
  dispatch(4, 1, "Y");
  CHECK(f.receive() == "A");
  CHECK(f.receive() == "B");
  std::string second_data;
  for (int i = 0; i < 2; ++i) {
    second->async_receive([&](auto result) {
      CHECK_FALSE(result.first);
      second_data.append(static_cast<char*>(second->recv_buffer_.addr),
                         result.second);
      f.pool->return_buffer(second->recv_buffer_);
    });
  }
  CHECK(second_data == "XY");
  CHECK_FALSE(f.state->has_close_);
  CHECK_FALSE(second->has_close_);
  second->close();
  second->finish_drain(true);
  second.reset();
  group->stop();
}

TEST_CASE("socket diagnostics distinguish native posts and cancel on close") {
  fixture f;
  CHECK_FALSE(f.state->stats_timer_.has_value());
  f.state->connected(true, 42);
  REQUIRE(f.state->stats_timer_.has_value());
  f.state->post_send(f.pool->get_buffer(), 1, [](auto) {});
  REQUIRE(f.state->stats_);
  CHECK(f.state->stats_->native == 1);
  CHECK(f.state->stats_->reliable == 0);
  CHECK(f.state->stats_->peak == 1);
  f.state->close();
  CHECK_FALSE(f.state->stats_timer_.has_value());
}

TEST_CASE("socket mock shared send completion ring preserves wire sequence") {
  fixture f;
  urma_context_t context{};
  coro_io::detail::urma_jfc_group::options opts{};
  opts.cq_size = 64;
  auto group = coro_io::detail::urma_jfc_group::get(&f.executor, &context, opts);
  REQUIRE(group);
  f.state->group_ = group;
  f.state->group_sid_ = group->attach(f.state, 8);
  f.state->send_slots_ =
      std::make_unique<coro_io::detail::seq_slot_ring<state_type::pending_send>>(8);
  int completed = 0;
  f.state->post_send(f.pool->get_buffer(), 1, [&](auto result) {
    CHECK_FALSE(result.first);
    ++completed;
  });
  f.state->post_send(f.pool->get_buffer(), 1, [&](auto result) {
    CHECK_FALSE(result.first);
    ++completed;
  });
  CHECK(mock_sdk::sent == std::vector<uint64_t>{0, 1});
  CHECK(f.state->send_slots_->in_flight() == 2);
  for (uint32_t seq : {2u, 1u}) {
    urma_cr_t cr{};
    cr.status = URMA_CR_SUCCESS;
    cr.user_ctx = coro_io::detail::encode_ctx(
        coro_io::detail::urma_ctx_op::send, f.state->group_sid_, seq);
    f.state->on_send_completion(cr);
  }
  CHECK(completed == 2);
  CHECK(f.state->send_slots_->in_flight() == 0);
  CHECK(f.state->wire_send_order_.current() == 2);
  mock_sdk::send_result = 2;
  bool failed = false;
  f.state->post_send(f.pool->get_buffer(), 1, [&](auto result) {
    failed = bool(result.first);
  });
  CHECK(failed);
  CHECK(f.state->has_close_);
  CHECK(f.state->send_slots_->in_flight() == 0);
  CHECK(f.state->quarantined_.size() == 1);
  group->stop();
}



TEST_CASE("socket mock async_write stops after a rejected middle WR") {
  for (uint32_t mode : {1u, 2u}) {
    fixture f(mode);
    mock_sdk::reject_send_number = 2;
    coro_io::urma_socket_t socket(&f.executor, f.state, 4, 3);
    std::string payload = "AAAABBBBCCCC";
    std::optional<std::pair<std::error_code, std::size_t>> result;
    auto buffer = asio::buffer(payload);
    auto write = coro_io::async_write(socket, buffer);
    std::move(write).via(&f.executor).start([&](auto completed) {
      REQUIRE_FALSE(completed.hasError());
      result = completed.value();
    });
    f.io.run_for(std::chrono::milliseconds(20));
    REQUIRE(result);
    CHECK(result->first);
    CHECK(f.state->has_close_);
    CHECK(f.state->wire_send_order_.current() == 1);
    CHECK(mock_sdk::sent == std::vector<uint64_t>{0, 1});
    CHECK(mock_sdk::accepted_payloads == std::vector<std::string>{"AAAA"});
    CHECK(f.state->quarantined_.size() == 1);
  }
}

TEST_CASE("socket mock error CQE closes before invoking send callback") {
  for (bool shared : {false, true}) {
    fixture f;
    urma_context_t context{};
    std::shared_ptr<coro_io::detail::urma_jfc_group> group;
    if (shared) {
      coro_io::detail::urma_jfc_group::options opts{};
      opts.cq_size = 64;
      group = coro_io::detail::urma_jfc_group::get(&f.executor, &context, opts);
      REQUIRE(group);
      f.state->group_ = group;
      f.state->group_sid_ = group->attach(f.state, 8);
      f.state->send_slots_ = std::make_unique<
          coro_io::detail::seq_slot_ring<state_type::pending_send>>(8);
    }
    bool reentered = false;
    f.state->post_send(f.pool->get_buffer(), 1, [&](auto result) {
      CHECK(result.first);
      CHECK(f.state->has_close_);
      f.state->post_send(f.pool->get_buffer(), 1, [&](auto nested) {
        CHECK(nested.first == std::errc::not_connected);
        reentered = true;
      });
    });
    urma_cr_t cr{};
    cr.status = URMA_CR_WR_FLUSH_ERR;
    cr.user_ctx = shared ? coro_io::detail::encode_ctx(
                              coro_io::detail::urma_ctx_op::send,
                              f.state->group_sid_, 1)
                        : 1;
    f.state->on_send_completion(cr);
    CHECK(reentered);
    CHECK(mock_sdk::sent.size() == 1);
    CHECK(f.state->in_flight_sends() == 0);
    if (group)
      group->stop();
  }
}

TEST_CASE("socket mock shared rejection settles other WRs before callbacks") {
  fixture f;
  urma_context_t context{};
  coro_io::detail::urma_jfc_group::options opts{};
  opts.cq_size = 64;
  auto group = coro_io::detail::urma_jfc_group::get(&f.executor, &context, opts);
  REQUIRE(group);
  f.state->group_ = group;
  f.state->group_sid_ = group->attach(f.state, 8);
  f.state->send_slots_ = std::make_unique<
      coro_io::detail::seq_slot_ring<state_type::pending_send>>(8);
  int failed = 0;
  const auto callback = [&](auto result) {
    CHECK(result.first);
    CHECK(f.state->has_close_);
    ++failed;
  };
  f.state->post_send(f.pool->get_buffer(), 1, callback);
  mock_sdk::send_result = 1;
  f.state->post_send(f.pool->get_buffer(), 1, callback);
  CHECK(failed == 2);
  CHECK(f.state->wire_send_order_.current() == 1);
  CHECK(f.state->send_slots_->in_flight() == 0);
  CHECK(f.state->quarantined_.size() == 1);
  CHECK(f.pool->outstanding_buffer_count() == 5);
  group->stop();
}


TEST_CASE("socket mock shared reservation failure closes before advancing stream") {
  fixture f;
  urma_context_t context{};
  coro_io::detail::urma_jfc_group::options opts{};
  opts.cq_size = 64;
  auto group = coro_io::detail::urma_jfc_group::get(&f.executor, &context, opts);
  REQUIRE(group);
  f.state->group_ = group;
  f.state->group_sid_ = group->attach(f.state, 8);
  f.state->send_slots_ = std::make_unique<
      coro_io::detail::seq_slot_ring<state_type::pending_send>>(1);
  int failed = 0;
  const auto callback = [&](auto result) {
    CHECK(result.first);
    CHECK(f.state->has_close_);
    ++failed;
  };
  f.state->post_send(f.pool->get_buffer(), 1, callback);
  f.state->post_send(f.pool->get_buffer(), 1, callback);
  CHECK(failed == 2);
  CHECK(mock_sdk::sent == std::vector<uint64_t>{0});
  CHECK(f.state->wire_send_order_.current() == 1);
  CHECK(f.state->quarantined_.size() == 1);
  group->stop();
}

TEST_CASE("socket mock closing survives an error callback releasing its owner") {
  fixture f;
  std::weak_ptr<state_type> weak = f.state;
  auto owner = std::move(f.state);
  owner->post_send(f.pool->get_buffer(), 1, [&](auto result) {
    CHECK(result.first);
    owner.reset();
  });
  mock_sdk::send_result = 1;
  bool rejected = false;
  owner->post_send(f.pool->get_buffer(), 1, [&](auto result) {
    rejected = bool(result.first);
  });
  f.state = weak.lock();
  REQUIRE(f.state);
  CHECK(f.state->has_close_);
  CHECK(rejected);
  CHECK_FALSE(owner);
}

TEST_CASE("socket mock TCP failure closes before waking receiver") {
  fixture f;
  f.state->handshake_done_ =
      std::chrono::steady_clock::now() - std::chrono::seconds(3);
  bool blocked = false;
  f.state->async_receive([&](auto result) {
    CHECK(result.first == std::errc::connection_reset);
    CHECK(f.state->has_close_);
    f.state->post_send(f.pool->get_buffer(), 1, [&](auto nested) {
      CHECK(nested.first == std::errc::not_connected);
      blocked = true;
    });
  });
  f.state->on_tcp_liveness(
      std::make_error_code(std::errc::connection_reset), 0);
  CHECK(blocked);
  CHECK(mock_sdk::sent.empty());
}


TEST_CASE("socket mock group and poll failures close before callbacks") {
  for (int source : {0, 1, 2}) {
    fixture f;
    bool blocked = false;
    f.state->async_receive([&](auto result) {
      CHECK(result.first);
      CHECK(f.state->has_close_);
      f.state->post_send(f.pool->get_buffer(), 1, [&](auto nested) {
        CHECK(nested.first == std::errc::not_connected);
        blocked = true;
      });
    });
    if (source == 0) {
      f.state->on_group_error(std::make_error_code(std::errc::io_error));
    }
    else if (source == 1) {
      mock_sdk::poll_result = -1;
      f.state->poll_once();
    }
    else {
      mock_sdk::poll_result = -1;
      mock_sdk::rearm_result = URMA_EAGAIN;
      bool done = false;
      f.state->event_loop().via(&f.executor).start([&](auto completed) {
        CHECK_FALSE(completed.hasError());
        done = true;
      });
      f.io.run_for(std::chrono::milliseconds(5));
      CHECK(done);
    }
    CHECK(blocked);
    CHECK(mock_sdk::sent.empty());
  }
}

TEST_CASE("socket mock rejected receive refill releases only rejected buffer") {
  fixture f;
  mock_sdk::recv_result = 1;
  f.complete(0, 1, "held");
  CHECK(f.state->has_close_);
  CHECK(f.state->posted_recv_count() == 3);
  CHECK(f.pool->outstanding_buffer_count() == 3);
}

TEST_CASE("socket mock disabled ordering keeps original send and receive path") {
  fixture f(0);
  f.complete(0, 0, "plain");
  CHECK(f.receive() == "plain");
  CHECK_FALSE(f.state->recv_order_);
  CHECK_FALSE(f.state->ordered_recv_slots_);
  f.state->post_send(f.pool->get_buffer(), 1, [](auto) {});
  CHECK(mock_sdk::sent_opcodes ==
        std::vector<int>{static_cast<int>(URMA_OPC_SEND)});
  CHECK(f.state->wire_send_order_.current() == 0);
}


#ifdef YLT_RPC_PERF_ENABLED
TEST_CASE("socket mock synchronous drain outlives local performance handles") {
  for (uint32_t mode : {1u, 2u}) {
    fixture f(mode);
    std::weak_ptr<state_type> weak = f.state;
    auto owner = std::move(f.state);
    owner->post_send(f.pool->get_buffer(), 1, [&](auto result) {
      CHECK(result.first);
      owner.reset();
    });
    mock_sdk::send_result = 1;
    mock_sdk::flush_on_poll = true;
    bool rejected = false;
    owner->post_send(f.pool->get_buffer(), 1, [&](auto result) {
      CHECK(result.first);
      CHECK_FALSE(weak.expired());
      rejected = true;
    });
    CHECK(rejected);
    CHECK_FALSE(owner);
    CHECK(weak.expired());
    CHECK(f.pool->outstanding_buffer_count() == 0);
  }
}
#endif


TEST_CASE("socket mock disabled profiling leaves ordering statistics empty") {
  scoped_profile profiling(false);
  fixture f;
  f.complete(1, 1, "B");
  f.complete(0, 0, "A");
  CHECK(f.receive() == "A");
  CHECK(f.receive() == "B");
  const auto stats = profile::get_ordering_statistics();
  CHECK(stats.out_of_order_wr == 0);
  CHECK(stats.max_buffered_wr == 0);
  profile::flush_local_samples();
  CHECK(profile::merged_counters()[static_cast<std::size_t>(
            profile::stage::urma_recv_process)] == 0);
  CHECK(profile::merged_counters()[static_cast<std::size_t>(
            profile::stage::urma_order_wait)] == 0);
}

TEST_CASE("socket mock profiles ordered receive completion in all modes") {
  scoped_profile profiling(true);
  for (uint32_t mode : {0u, 1u, 2u}) {
    fixture f(mode);
    f.complete(0, 0, "A");
    CHECK(f.receive() == "A");
  }
  profile::flush_local_samples();
  CHECK(profile::merged_counters()[static_cast<std::size_t>(
            profile::stage::urma_recv_process)] == 3);
  CHECK(profile::merged_counters()[static_cast<std::size_t>(
            profile::stage::urma_order_wait)] == 0);
  CHECK(profile::get_ordering_statistics().out_of_order_wr == 0);
}

TEST_CASE("socket mock profiles cached WRs without counting duplicates") {
  for (uint32_t rate : {1u, 2u}) {
    scoped_profile profiling(true, rate);
    fixture f;
    f.complete(2, 2, "C");
    f.complete(0, 1, "B");
    f.complete(0, 1, "duplicate");
    f.complete(0, 0, "A");
    CHECK(f.receive() == "A");
    CHECK(f.receive() == "B");
    CHECK(f.receive() == "C");
    const auto stats = profile::get_ordering_statistics();
    CHECK(stats.out_of_order_wr == 2);
    CHECK(stats.max_buffered_wr == 2);
    const auto wait = static_cast<std::size_t>(profile::stage::urma_order_wait);
    // Wait samples publish immediately, even if no further CQE arrives.
    CHECK(profile::merged_counters()[wait] == 2);
    CHECK(profile::merged_samples()[wait][0].size() == 2 / rate);
    profile::flush_local_samples();
    CHECK(profile::merged_counters()[static_cast<std::size_t>(
              profile::stage::urma_recv_process)] == 4);
    std::ostringstream output;
    profile::print(output);
    CHECK(output.str().find("out_of_order_wr=2 max_buffered_wr=2") !=
          std::string::npos);
    CHECK(output.str().find("urma.recv_process") != std::string::npos);
    CHECK(output.str().find("urma.order_wait") != std::string::npos);
    CHECK(output.str().find("p95=") != std::string::npos);
  }
}

TEST_CASE("socket mock discarded cache does not become a delivery wait sample") {
  scoped_profile profiling(true);
  fixture f;
  f.complete(0, 1, "held");
  f.state->close();
  CHECK(profile::get_ordering_statistics().out_of_order_wr == 1);
  CHECK(profile::get_ordering_statistics().max_buffered_wr == 1);
  profile::flush_local_samples();
  CHECK(profile::merged_counters()[static_cast<std::size_t>(
            profile::stage::urma_order_wait)] == 0);
}

TEST_CASE("socket mock check mode reports disorder without cache depth") {
  scoped_profile profiling(true);
  fixture f(1);
  f.complete(0, 1, "tail");
  CHECK(f.state->has_close_);
  CHECK(profile::get_ordering_statistics().out_of_order_wr == 1);
  CHECK(profile::get_ordering_statistics().max_buffered_wr == 0);
}

TEST_CASE("socket mock ordering counters reset between measurements") {
  scoped_profile profiling(true);
  profile::record_out_of_order(3);
  profile::record_out_of_order(1);
  CHECK(profile::get_ordering_statistics().out_of_order_wr == 2);
  CHECK(profile::get_ordering_statistics().max_buffered_wr == 3);
  profile::reset_merged();
  CHECK(profile::get_ordering_statistics().out_of_order_wr == 0);
  CHECK(profile::get_ordering_statistics().max_buffered_wr == 0);
  profile::record_out_of_order(1);
  CHECK(profile::get_ordering_statistics().out_of_order_wr == 1);
  CHECK(profile::get_ordering_statistics().max_buffered_wr == 1);
}


TEST_CASE("socket mock ordering counters aggregate concurrent IO threads") {
  scoped_profile profiling(true);
  std::vector<std::thread> workers;
  for (uint32_t depth = 1; depth <= 4; ++depth) {
    workers.emplace_back([depth] {
      for (int i = 0; i < 100; ++i)
        profile::record_out_of_order(depth);
    });
  }
  for (auto& worker : workers)
    worker.join();
  CHECK(profile::get_ordering_statistics().out_of_order_wr == 400);
  CHECK(profile::get_ordering_statistics().max_buffered_wr == 4);
}

extern "C" urma_status_t urma_modify_jetty(urma_jetty_t*, urma_jetty_attr_t*) {
  return URMA_SUCCESS;
}
extern "C" int urma_poll_jfc(urma_jfc_t*, int, urma_cr_t* records) {
  if (mock_sdk::flush_on_poll) {
    records[0] = {};
    records[0].status = URMA_CR_WR_FLUSH_ERR_DONE;
    records[0].flag.bs.jetty = 1;
    records[0].local_id = 0;  // The fixture's local_jetty_id_.
    return 1;
  }
  return mock_sdk::poll_result;
}
extern "C" urma_status_t urma_rearm_jfc(urma_jfc_t*, bool) {
  return mock_sdk::rearm_result;
}

#endif
