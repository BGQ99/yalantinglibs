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

// Supplies the Point interface for the instrumented Mock build.
// SlotHandle and its storage lifetime use the production rpc_perf.hpp code.
namespace ylt::rpc_perf {

enum class Key {
  YLT_RPC_CLIENT_DESERIALIZE,
  YLT_RPC_CLIENT_GET_CONNECTION,
  YLT_RPC_CLIENT_REQUEST_SETUP,
  YLT_RPC_CLIENT_RESPONSE_BODY_READ,
  YLT_RPC_CLIENT_RESPONSE_MATCH,
  YLT_RPC_CLIENT_RESPONSE_RESUME,
  YLT_RPC_CLIENT_RESPONSE_WAIT,
  YLT_RPC_CLIENT_SERIALIZE,
  YLT_RPC_CLIENT_WRITE_LOCK_POST,
  YLT_RPC_CLIENT_WRITE_LOCK_WAIT,
  YLT_RPC_SERVER_DESERIALIZE,
  YLT_RPC_SERVER_FULL,
  YLT_RPC_SERVER_QUERY_REPLY_IO_QUEUE_WAIT,
  YLT_RPC_SERVER_RESPONSE_QUEUE,
  YLT_RPC_SERVER_SERIALIZE,
  YLT_URMA_C_RECV_PROCESS,
  YLT_URMA_C_SEND_BUFFER_ACQUIRE,
  YLT_URMA_C_SEND_COPY,
  YLT_URMA_C_SEND_CQ_WAIT,
  YLT_URMA_C_SEND_DISPATCH,
  YLT_URMA_C_SEND_FULL,
  YLT_URMA_C_SEND_POST,
  YLT_URMA_C_SEND_WINDOW_WAIT,
  YLT_URMA_S_RECV_PROCESS,
  YLT_URMA_S_SEND_COPY,
  YLT_URMA_S_SEND_CQ_WAIT,
  YLT_URMA_S_SEND_FULL,
  YLT_URMA_S_SEND_IO_PREP,
  YLT_URMA_S_SEND_POST,
  YLT_URMA_S_SEND_WR_PREP,
};

enum class Level { DEBUG, KEY_MODULE, MODULE, SUB_SYSTEM };

struct Point {
  Point() = default;
  Point(Key, Level, bool = true, bool = true) noexcept {}
  void start(Key, Level, bool = true) noexcept {}
  void end(bool) noexcept {}
  void abandon() noexcept {}
};

}  // namespace ylt::rpc_perf
