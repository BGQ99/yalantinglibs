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
#include <urma_api.h>

#include <cstdio>
#include <cstdlib>

// The dedicated Mock target links these definitions instead of liburma.
// Socket data-path overrides are defined in test_urma_rpc.cpp.
namespace {
[[noreturn]] void unexpected_urma_call(const char* name) {
  std::fprintf(stderr, "Unexpected SDK call in URMA Mock test: %s\n", name);
  std::abort();
}
}  // namespace

void urma_ack_async_event(urma_async_event_t *event) {
  unexpected_urma_call("urma_ack_async_event");
}

void urma_ack_jfc(urma_jfc_t *jfc[], uint32_t nevents[], uint32_t jfc_cnt) {
  unexpected_urma_call("urma_ack_jfc");
}

urma_context_t *urma_create_context(urma_device_t *dev, uint32_t eid_index) {
  unexpected_urma_call("urma_create_context");
}

urma_jetty_t *urma_create_jetty(urma_context_t *ctx, urma_jetty_cfg_t *jetty_cfg) {
  unexpected_urma_call("urma_create_jetty");
}

urma_jfce_t *urma_create_jfce(urma_context_t *ctx) {
  unexpected_urma_call("urma_create_jfce");
}

urma_jfr_t *urma_create_jfr(urma_context_t *ctx, urma_jfr_cfg_t *jfr_cfg) {
  unexpected_urma_call("urma_create_jfr");
}

urma_status_t urma_delete_context(urma_context_t *ctx) {
  unexpected_urma_call("urma_delete_context");
}

urma_status_t urma_delete_jfce(urma_jfce_t *jfce) {
  unexpected_urma_call("urma_delete_jfce");
}

void urma_free_device_list(urma_device_t **device_list) {
  if (device_list)
    unexpected_urma_call("urma_free_device_list");
}

void urma_free_eid_list(urma_eid_info_t *eid_list) {
  unexpected_urma_call("urma_free_eid_list");
}

urma_status_t urma_get_async_event(urma_context_t *ctx, urma_async_event_t *event) {
  unexpected_urma_call("urma_get_async_event");
}

urma_device_t **urma_get_device_list(int *num_devices) {
  *num_devices = 0;
  return nullptr;
}

urma_eid_info_t *urma_get_eid_list(urma_device_t *dev, uint32_t *cnt) {
  unexpected_urma_call("urma_get_eid_list");
}

urma_status_t urma_get_seg_ctx(urma_target_seg_t *tseg, urma_seg_t **seg, uint32_t *size) {
  unexpected_urma_call("urma_get_seg_ctx");
}

urma_target_jetty_t *urma_import_jetty(urma_context_t *ctx, urma_rjetty_t *rjetty, urma_token_t *token_value) {
  unexpected_urma_call("urma_import_jetty");
}

urma_target_seg_t *urma_import_seg(urma_context_t *ctx, urma_seg_t *seg, urma_token_t *token_value, uint64_t addr,
                                   urma_import_seg_flag_t flag) {
  unexpected_urma_call("urma_import_seg");
}

urma_status_t urma_init(urma_init_attr_t *conf) {
  return URMA_SUCCESS;
}

urma_status_t urma_modify_jfc(urma_jfc_t *jfc, urma_jfc_attr_t *attr) {
  unexpected_urma_call("urma_modify_jfc");
}

void urma_put_seg_ctx(urma_seg_t *seg) {
  unexpected_urma_call("urma_put_seg_ctx");
}

urma_status_t urma_query_device(urma_device_t *dev, urma_device_attr_t *dev_attr) {
  unexpected_urma_call("urma_query_device");
}

urma_status_t urma_unimport_seg(urma_target_seg_t *tseg) {
  unexpected_urma_call("urma_unimport_seg");
}

urma_status_t urma_user_ctl(urma_context_t *ctx, urma_user_ctl_in_t *in, urma_user_ctl_out_t *out) {
  unexpected_urma_call("urma_user_ctl");
}

int urma_wait_jfc(urma_jfce_t *jfce, uint32_t jfc_cnt, int time_out, urma_jfc_t *jfc[]) {
  unexpected_urma_call("urma_wait_jfc");
}

