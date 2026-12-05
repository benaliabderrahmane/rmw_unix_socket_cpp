// Copyright 2026 Abderahmane BENALI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include "drain.hpp"
#include "events.hpp"
#include "identifier.hpp"
#include "listener.hpp"
#include "logging.hpp"
#include "registry.hpp"
#include "qos.hpp"
#include "serialization.hpp"
#include "transport.hpp"
#include "types.hpp"
#include "validate.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstring>
#include <functional>
#include <new>

#include "rcutils/strdup.h"
#include "rmw/allocators.h"
#include "rmw/check_type_identifiers_match.h"
#include "rmw/error_handling.h"
#include "rmw/rmw.h"
#include "tracetools/tracetools.h"

static int64_t system_now_ns()
{
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
    std::chrono::system_clock::now().time_since_epoch()).count();
}

// Messages a take found lapped in the publisher's ring, reported once the take
// has released queue_mutex (record_message_lost runs user callbacks): declared
// before the lock, so it is destroyed after it.
struct LostAtTake
{
  rmw_uds::UdsSubscription * sub;
  size_t count = 0;
  ~LostAtTake()
  {
    if (count > 0) {
      rmw_uds::record_message_lost(sub, count);
    }
  }
};

// Pops the next queued message into msg and hands its CDR bytes to read: from
// its buffer, or for a large payload from the publisher's ring record (#86).
// A record the publisher already overwrote is counted in lost and the next
// message is tried. False when the queue ran out; read_ok tells whether read
// succeeded. Caller holds queue_mutex, and recycles msg.payload when done.
static bool take_front(
  rmw_uds::UdsSubscription * sub, rmw_uds::ReceivedMessage & msg, LostAtTake & lost,
  const std::function<bool(const uint8_t *, size_t)> & read, bool & read_ok)
{
  // One take spends one credit, whatever it finds: the executor takes once per
  // credit, so credited stays what it still holds. A take that leaves the
  // queue empty clears it: no credit has anything left to cover, and a
  // consumer that stops there (at a take that finds nothing, at the queue's
  // size, or when rmw_wait stops reporting it ready) must hear of the next
  // message.
  sub->credited -= sub->credited > 0 ? 1 : 0;
  while (!sub->message_queue.empty()) {
    rmw_uds::recycle_payload(sub->spare_payloads, msg.payload);  // a lost one's scratch
    msg = std::move(sub->message_queue.front());
    sub->message_queue.pop_front();
    if (sub->message_queue.empty()) {
      sub->credited = 0;
    }
    if (!(msg.header.msg_type & rmw_uds::SHM_PAYLOAD_FLAG)) {
      read_ok = read(msg.payload.data(), msg.payload.size());
      return true;
    }
    if (!sub->spare_payloads.empty()) {  // scratch, if the record must be copied
      msg.payload = std::move(sub->spare_payloads.back());
      sub->spare_payloads.pop_back();
    }
    const auto r = rmw_uds::shm_read_pinned(sub->shm_cache, msg.shm_desc, msg.payload, read);
    if (r != rmw_uds::ShmRead::lost) {
      read_ok = r == rmw_uds::ShmRead::ok;
      return true;
    }
    ++lost.count;
  }
  sub->credited = 0;  // the queue was empty already, so the take left it empty
  return false;
}

extern "C"
{

rmw_subscription_t * rmw_create_subscription(
  const rmw_node_t * node,
  const rosidl_message_type_support_t * type_support,
  const char * topic_name,
  const rmw_qos_profile_t * qos_policies,
  const rmw_subscription_options_t * subscription_options)
{
  RMW_CHECK_ARGUMENT_FOR_NULL(node, nullptr);
  RMW_CHECK_ARGUMENT_FOR_NULL(type_support, nullptr);
  RMW_CHECK_ARGUMENT_FOR_NULL(topic_name, nullptr);
  RMW_CHECK_ARGUMENT_FOR_NULL(qos_policies, nullptr);
  RMW_CHECK_TYPE_IDENTIFIERS_MATCH(
    node, node->implementation_identifier,
    rmw_uds::identifier, return nullptr);
  RMW_CHECK_ARGUMENT_FOR_NULL(subscription_options, nullptr);
  if (!rmw_uds::endpoint_name_ok(topic_name, *qos_policies) || !rmw_uds::qos_known(*qos_policies)) {
    return nullptr;
  }

  auto * node_data = static_cast<rmw_uds::UdsNode *>(node->data);
  auto * ctx = node_data->context;

  const auto * callbacks = rmw_uds::get_callbacks(type_support);
  if (!callbacks) {
    RMW_SET_ERROR_MSG("failed to get fastrtps type support callbacks");
    return nullptr;
  }

  // Out of memory in here (the BEST_AVAILABLE registry read included) fails the create.
  rmw_uds::UdsSubscription * sub_data = nullptr;
  try {
    sub_data = new rmw_uds::UdsSubscription();
    sub_data->gid.generate(ctx->context_id);
    sub_data->topic_name = topic_name;
    sub_data->type_name = rmw_uds::make_ros_type_name(
      callbacks->message_namespace_, callbacks->message_name_);
    // Peers match by the type name in a registry slot: one cut there would
    // never match its own type.
    if (sub_data->type_name.size() >= sizeof(rmw_uds::RegistryEntry::type_name)) {
      delete sub_data;
      RMW_SET_ERROR_MSG("type name longer than a registry slot holds");
      return nullptr;
    }
    sub_data->qos = rmw_uds::resolve_qos(
      *qos_policies, rmw_uds::QosSide::Subscription,
      rmw_uds::peer_qos(ctx->registry_ptr, *qos_policies, rmw_uds::ENTRY_PUBLISHER, topic_name));
    sub_data->socket_path = rmw_uds::make_socket_path(ctx->domain_id, "sub");
  } catch (const std::bad_alloc &) {
    delete sub_data;
    RMW_SET_ERROR_MSG("failed to allocate subscription data");
    return nullptr;
  }
  sub_data->queue_depth = sub_data->qos.depth;
  sub_data->type_support = type_support;
  sub_data->callbacks = callbacks;
  sub_data->context = ctx;
  sub_data->node = node_data;
  sub_data->ignore_local_publications = subscription_options ?
    subscription_options->ignore_local_publications : false;

  // Create and bind socket
  sub_data->socket_fd = rmw_uds::create_bound_socket(sub_data->socket_path);
  if (sub_data->socket_fd < 0) {
    RMW_UDS_LOG_ERROR(
      "failed to create subscription socket for topic '%s' at '%s'",
      topic_name, sub_data->socket_path.c_str());
    delete sub_data;
    RMW_SET_ERROR_MSG("failed to create subscription socket");
    return nullptr;
  }

  // Register in shared memory
  auto * header = rmw_uds::registry_header(ctx->registry_ptr);
  rmw_uds::RegistryEntry entry;
  std::memset(&entry, 0, sizeof(entry));
  entry.type = rmw_uds::ENTRY_SUBSCRIPTION;
  entry.pid = getpid();
  std::memcpy(entry.gid, sub_data->gid.data, sizeof(entry.gid));
  std::strncpy(entry.node_name, node_data->name.c_str(), sizeof(entry.node_name) - 1);
  std::strncpy(entry.node_namespace, node_data->ns.c_str(), sizeof(entry.node_namespace) - 1);
  std::strncpy(entry.topic_name, topic_name, sizeof(entry.topic_name) - 1);
  std::strncpy(entry.type_name, sub_data->type_name.c_str(), sizeof(entry.type_name) - 1);
  std::strncpy(entry.socket_path, sub_data->socket_path.c_str(), sizeof(entry.socket_path) - 1);
  rmw_uds::registry_entry_set_qos(
    entry, sub_data->qos,
    type_support->get_type_hash_func ? type_support->get_type_hash_func(type_support) : nullptr);

  sub_data->registry_index = rmw_uds::registry_add(header, entry);

  if (sub_data->registry_index < 0) {
    RMW_UDS_LOG_ERROR(
      "no free registry slot — cannot create subscription for topic '%s' (node=%s%s). "
      "Free /dev/shm if it is full, otherwise increase REGISTRY_MAX_ENTRIES or check "
      "for slot leaks.",
      topic_name, node_data->ns.c_str(), node_data->name.c_str());
    rmw_uds::close_socket(sub_data->socket_fd, sub_data->socket_path);
    delete sub_data;
    RMW_SET_ERROR_MSG(
      "no free registry slot (registry or /dev/shm full) — cannot create subscription");
    return nullptr;
  }

  auto * sub = rmw_subscription_allocate();
  if (!sub) {
    rmw_uds::registry_remove(header, sub_data->registry_index);
    rmw_uds::close_socket(sub_data->socket_fd, sub_data->socket_path);
    delete sub_data;
    RMW_SET_ERROR_MSG("failed to allocate rmw_subscription_t");
    return nullptr;
  }

  sub->implementation_identifier = rmw_uds::identifier;
  sub->data = sub_data;
  sub->topic_name = rcutils_strdup(topic_name, node->context->options.allocator);
  if (!sub->topic_name) {
    auto _r [[maybe_unused]] = rmw_destroy_subscription(const_cast<rmw_node_t *>(node), sub);
    RMW_SET_ERROR_MSG("failed to copy subscription topic name");
    return nullptr;
  }
  sub->options = subscription_options ?
    *subscription_options : rmw_get_default_subscription_options();
  sub->can_loan_messages = false;
  sub->is_cft_enabled = false;

  // TRANSIENT_LOCAL late-joiner replay, pull-based: this subscription reads
  // each matched latched publisher's cache ITSELF — the publisher process is
  // never woken, polled, or rung. The seq_cst fence after registry_add above
  // mirrors the publisher's ring-write -> fence -> generation-load order
  // (store-buffering pair): every latched sample is either in a cache this
  // pull observes, or its publisher observed our registration and sends it
  // as a datagram; the overlap is deduped by the per-publisher watermark.
  // Runs to completion before the handle is returned, so pulled history
  // always precedes live samples in the queue.
  if (sub_data->qos.durability == RMW_QOS_POLICY_DURABILITY_TRANSIENT_LOCAL) {
    std::atomic_thread_fence(std::memory_order_seq_cst);
    // Resolve pulled descriptors through a pull-local reader cache: durable
    // segments are one-shot (fresh owner_id per sample), so retained
    // mappings would never hit again — tear the cache down with the pull.
    rmw_uds::ShmReaderCache pull_cache;
    try {
      auto pubs = rmw_uds::registry_query(
        header, rmw_uds::ENTRY_PUBLISHER, sub_data->topic_name.c_str(),
        nullptr, nullptr);
      for (const auto & p : pubs) {
        if (p.qos.durability != RMW_QOS_POLICY_DURABILITY_TRANSIENT_LOCAL ||
          p.socket_path.empty())
        {
          continue;  // volatile, ring-less, or old-binary publisher: no cache
        }
        if (!rmw_uds::endpoints_match(p.type_name, p.qos, sub_data->type_name, sub_data->qos)) {
          continue;  // another type or incompatible QoS: not matched
        }
        if (sub_data->ignore_local_publications) {
          rmw_uds::WireHeader gid_probe;
          std::memcpy(gid_probe.gid, p.gid, sizeof(gid_probe.gid));
          if (rmw_uds::is_same_context(gid_probe, ctx->context_id)) {
            continue;  // same-context history is filtered exactly like live
          }
        }
        std::vector<rmw_uds::TlPulledRecord> records;
        int64_t max_seq = 0;
        bool overlapped = false;
        if (!rmw_uds::tl_ring_pull(
            p.socket_path, p.gid, sub_data->queue_depth, records, max_seq,
            &overlapped))
        {
          continue;  // stale incarnation, empty cache, or poisoned writer: skip
        }
        if (overlapped) {
          // A writer latched during the scan, so the snapshot is not
          // point-in-time: a sequence gap may hide a sample the scan missed
          // whose datagram is in flight to us (our slot was already visible).
          // Keep only the contiguous prefix and let everything above the first
          // gap arrive as datagrams — extending the watermark across the gap
          // would silently drop the missed sample. Without overlap, a gap can
          // only be a dead writer's poisoned slot, where the datagrams will
          // never come: keep everything (partial history, documented).
          size_t keep = records.size();
          for (size_t i = 1; i < records.size(); ++i) {
            if (records[i].sequence_number != records[i - 1].sequence_number + 1) {
              keep = i;
              break;
            }
          }
          if (keep < records.size()) {
            records.resize(keep);
          }
          max_seq = records.empty() ? 0 : records.back().sequence_number;
          if (records.empty()) {
            continue;  // nothing safely claimable; datagrams will deliver
          }
        }
        const int64_t now_ns = system_now_ns();
        {
          std::lock_guard<std::mutex> lock(sub_data->queue_mutex);
          for (auto & rec : records) {
            rmw_uds::ReceivedMessage msg;
            std::memcpy(&msg.header, rec.wire_header, sizeof(msg.header));
            msg.payload = std::move(rec.payload);
            if (!rmw_uds::shm_resolve_incoming(
                pull_cache, ctx->domain_id, msg.header, msg.payload))
            {
              // The slot was overwritten and its segment unlinked between the
              // scan and this resolve, so the sample is not delivered here. A
              // watermark cannot express a hole: it stops below this sequence
              // and the rest arrives as datagrams — claiming the sequence would
              // drop the in-flight datagram carrying that very sample.
              max_seq = rec.sequence_number - 1;
              break;
            }
            msg.received_timestamp_ns = now_ns;
            sub_data->message_queue.push_back(std::move(msg));
            ++sub_data->unnotified;
            while (sub_data->message_queue.size() > sub_data->queue_depth) {
              sub_data->message_queue.pop_front();
            }
            sub_data->unnotified = std::min(sub_data->unnotified, sub_data->message_queue.size());
          }
          // Watermark AFTER a validated pull only — a publisher whose cache was
          // not pulled must never have its datagrams dropped.
          std::array<uint8_t, 16> key;
          std::memcpy(key.data(), p.gid, key.size());
          sub_data->replayed_watermarks[key] = max_seq;
        }
      }
    } catch (const std::bad_alloc &) {
      // A pull stopped part way would leave history queued with no watermark to dedupe
      // it against the datagrams, so the create fails instead.
      rmw_uds::shm_reader_close(pull_cache);
      auto _r [[maybe_unused]] = rmw_destroy_subscription(const_cast<rmw_node_t *>(node), sub);
      RMW_SET_ERROR_MSG("out of memory pulling TRANSIENT_LOCAL history");
      return nullptr;
    }
    rmw_uds::shm_reader_close(pull_cache);
  }
  TRACETOOLS_TRACEPOINT(rmw_subscription_init, sub, sub_data->gid.data);
  return sub;
}

rmw_ret_t rmw_destroy_subscription(
  rmw_node_t * node,
  rmw_subscription_t * subscription)
{
  RMW_CHECK_ARGUMENT_FOR_NULL(node, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(subscription, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_TYPE_IDENTIFIERS_MATCH(
    node, node->implementation_identifier,
    rmw_uds::identifier, return RMW_RET_INCORRECT_RMW_IMPLEMENTATION);
  RMW_CHECK_TYPE_IDENTIFIERS_MATCH(
    subscription, subscription->implementation_identifier,
    rmw_uds::identifier, return RMW_RET_INCORRECT_RMW_IMPLEMENTATION);

  auto * sub_data = static_cast<rmw_uds::UdsSubscription *>(subscription->data);
  if (sub_data) {
    // Stop the listener watching this socket before anything is torn down.
    // listener_unwatch blocks until an in-flight drain of this subscription
    // has returned, so the delete below cannot race it.
    rmw_uds::listener_unwatch(sub_data->context, sub_data->socket_fd);
    // Likewise for a listener recompute of its matched event, whose state it
    // releases.
    for (auto type : {RMW_EVENT_SUBSCRIPTION_MATCHED, RMW_EVENT_REQUESTED_QOS_INCOMPATIBLE,
        RMW_EVENT_SUBSCRIPTION_INCOMPATIBLE_TYPE, RMW_EVENT_LIVELINESS_CHANGED})
    {
      rmw_uds::forget_graph_events(sub_data->context, sub_data, type);
    }
    if (sub_data->context && sub_data->registry_index >= 0) {
      auto * header = rmw_uds::registry_header(sub_data->context->registry_ptr);
      rmw_uds::registry_remove(header, sub_data->registry_index);
    }
    rmw_uds::close_socket(sub_data->socket_fd, sub_data->socket_path);
    rmw_uds::shm_reader_close(sub_data->shm_cache);
    delete sub_data;
  }

  rcutils_allocator_t alloc = node->context->options.allocator;
  if (subscription->topic_name) {
    alloc.deallocate(const_cast<char *>(subscription->topic_name), alloc.state);
  }
  rmw_subscription_free(subscription);
  return RMW_RET_OK;
}

rmw_ret_t rmw_take(
  const rmw_subscription_t * subscription,
  void * ros_message,
  bool * taken,
  rmw_subscription_allocation_t * allocation)
{
  (void)allocation;
  RMW_CHECK_ARGUMENT_FOR_NULL(subscription, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(ros_message, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(taken, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_TYPE_IDENTIFIERS_MATCH(
    subscription, subscription->implementation_identifier,
    rmw_uds::identifier, return RMW_RET_INCORRECT_RMW_IMPLEMENTATION);

  *taken = false;
  auto * sub_data = static_cast<rmw_uds::UdsSubscription *>(subscription->data);

  // Drain any pending messages
  rmw_uds::drain_endpoint(rmw_uds::drain_target(sub_data));

  LostAtTake lost{sub_data};
  std::lock_guard<std::mutex> lock(sub_data->queue_mutex);
  rmw_uds::ReceivedMessage msg;
  rmw_uds::PayloadRecycler recycle{sub_data->spare_payloads, msg.payload};
  bool ok = false;
  if (!take_front(sub_data, msg, lost, [&](const uint8_t * data, size_t size) {
      return rmw_uds::deserialize(data, size, sub_data->callbacks, ros_message);
    }, ok))
  {
    return RMW_RET_OK;
  }

  if (!ok) {
    // Surface to the log too: rcl only prints the SET_ERROR_MSG string if
    // the caller checks the return code, but a corrupted/truncated payload
    // (e.g. silently truncated by the kernel on send) is something the
    // operator needs to see regardless. Throttle to bound the rate.
    RMW_UDS_LOG_ERROR_THROTTLE(
      1000,
      "rmw_take: CDR deserialization failed on topic '%s' (payload=%zu bytes) "
      "— likely truncated or type mismatch with publisher",
      sub_data->topic_name.c_str(), size_t{msg.header.payload_size});
    char err_buf[512];
    std::snprintf(err_buf, sizeof(err_buf),
      "failed to deserialize message on topic '%s' (payload=%zu bytes)",
      sub_data->topic_name.c_str(),
      size_t{msg.header.payload_size});
    RMW_SET_ERROR_MSG(err_buf);
    return RMW_RET_ERROR;
  }

  *taken = true;
  TRACETOOLS_TRACEPOINT(
    rmw_take, subscription, ros_message, msg.header.source_timestamp_ns, *taken);
  return RMW_RET_OK;
}

rmw_ret_t rmw_take_with_info(
  const rmw_subscription_t * subscription,
  void * ros_message,
  bool * taken,
  rmw_message_info_t * message_info,
  rmw_subscription_allocation_t * allocation)
{
  (void)allocation;
  RMW_CHECK_ARGUMENT_FOR_NULL(subscription, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(ros_message, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(taken, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(message_info, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_TYPE_IDENTIFIERS_MATCH(
    subscription, subscription->implementation_identifier,
    rmw_uds::identifier, return RMW_RET_INCORRECT_RMW_IMPLEMENTATION);

  *taken = false;
  auto * sub_data = static_cast<rmw_uds::UdsSubscription *>(subscription->data);

  rmw_uds::drain_endpoint(rmw_uds::drain_target(sub_data));

  LostAtTake lost{sub_data};
  std::lock_guard<std::mutex> lock(sub_data->queue_mutex);
  rmw_uds::ReceivedMessage msg;
  rmw_uds::PayloadRecycler recycle{sub_data->spare_payloads, msg.payload};
  bool ok = false;
  if (!take_front(sub_data, msg, lost, [&](const uint8_t * data, size_t size) {
      return rmw_uds::deserialize(data, size, sub_data->callbacks, ros_message);
    }, ok))
  {
    return RMW_RET_OK;
  }

  if (!ok) {
    // Surface to the log too: rcl only prints the SET_ERROR_MSG string if
    // the caller checks the return code, but a corrupted/truncated payload
    // (e.g. silently truncated by the kernel on send) is something the
    // operator needs to see regardless. Throttle to bound the rate.
    RMW_UDS_LOG_ERROR_THROTTLE(
      1000,
      "rmw_take: CDR deserialization failed on topic '%s' (payload=%zu bytes) "
      "— likely truncated or type mismatch with publisher",
      sub_data->topic_name.c_str(), size_t{msg.header.payload_size});
    char err_buf[512];
    std::snprintf(err_buf, sizeof(err_buf),
      "failed to deserialize message on topic '%s' (payload=%zu bytes)",
      sub_data->topic_name.c_str(),
      size_t{msg.header.payload_size});
    RMW_SET_ERROR_MSG(err_buf);
    return RMW_RET_ERROR;
  }

  message_info->source_timestamp = msg.header.source_timestamp_ns;
  message_info->received_timestamp = msg.received_timestamp_ns;
  message_info->publication_sequence_number =
    static_cast<uint64_t>(msg.header.sequence_number);
  message_info->reception_sequence_number =
    sub_data->reception_seq.fetch_add(1, std::memory_order_relaxed);
  std::memcpy(
    message_info->publisher_gid.data, msg.header.gid, RMW_GID_STORAGE_SIZE);
  message_info->publisher_gid.implementation_identifier = rmw_uds::identifier;
  message_info->from_intra_process = false;

  *taken = true;
  TRACETOOLS_TRACEPOINT(
    rmw_take, subscription, ros_message, msg.header.source_timestamp_ns, *taken);
  return RMW_RET_OK;
}

rmw_ret_t rmw_take_sequence(
  const rmw_subscription_t * subscription,
  size_t count,
  rmw_message_sequence_t * message_sequence,
  rmw_message_info_sequence_t * message_info_sequence,
  size_t * taken,
  rmw_subscription_allocation_t * allocation)
{
  (void)allocation;
  RMW_CHECK_ARGUMENT_FOR_NULL(subscription, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(message_sequence, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(message_info_sequence, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(taken, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_TYPE_IDENTIFIERS_MATCH(
    subscription, subscription->implementation_identifier,
    rmw_uds::identifier, return RMW_RET_INCORRECT_RMW_IMPLEMENTATION);
  if (count == 0) {
    RMW_SET_ERROR_MSG("count cannot be zero");
    return RMW_RET_INVALID_ARGUMENT;
  }
  if (count > message_sequence->capacity || count > message_info_sequence->capacity) {
    RMW_SET_ERROR_MSG("count exceeds the capacity of the message or message info sequence");
    return RMW_RET_INVALID_ARGUMENT;
  }

  *taken = 0;

  auto * sub_data = static_cast<rmw_uds::UdsSubscription *>(subscription->data);
  rmw_uds::drain_endpoint(rmw_uds::drain_target(sub_data));

  LostAtTake lost{sub_data};
  std::lock_guard<std::mutex> lock(sub_data->queue_mutex);

  size_t to_take = count;
  if (message_sequence->capacity < to_take) {to_take = message_sequence->capacity;}
  if (message_info_sequence->capacity < to_take) {to_take = message_info_sequence->capacity;}
  if (sub_data->message_queue.size() < to_take) {to_take = sub_data->message_queue.size();}

  for (size_t i = 0; i < to_take; ++i) {
    rmw_uds::ReceivedMessage msg;
    rmw_uds::PayloadRecycler recycle{sub_data->spare_payloads, msg.payload};

    // Write successes contiguously at the *taken cursor (not the loop counter):
    // a skipped failure must not leave an uninitialized hole that the consumer
    // would read as a valid message, nor push a later success past size==*taken.
    bool ok = false;
    if (!take_front(sub_data, msg, lost, [&](const uint8_t * data, size_t size) {
        return rmw_uds::deserialize(
          data, size, sub_data->callbacks, message_sequence->data[*taken]);
      }, ok))
    {
      break;  // the rest of the queue was lapped in the publisher's ring
    }
    if (!ok) {
      // Dropped datagram already popped from the queue — log like the other
      // take paths so the operator sees a truncated/mismatched payload. Throttle.
      RMW_UDS_LOG_ERROR_THROTTLE(
        1000,
        "rmw_take_sequence: CDR deserialization failed on topic '%s' (payload=%zu bytes) "
        "— likely truncated or type mismatch with publisher",
        sub_data->topic_name.c_str(), size_t{msg.header.payload_size});
      continue;
    }

    auto & info = message_info_sequence->data[*taken];
    info.source_timestamp = msg.header.source_timestamp_ns;
    info.received_timestamp = msg.received_timestamp_ns;
    info.publication_sequence_number = static_cast<uint64_t>(msg.header.sequence_number);
    info.reception_sequence_number =
      sub_data->reception_seq.fetch_add(1, std::memory_order_relaxed);
    std::memcpy(info.publisher_gid.data, msg.header.gid, RMW_GID_STORAGE_SIZE);
    info.publisher_gid.implementation_identifier = rmw_uds::identifier;
    info.from_intra_process = false;

    TRACETOOLS_TRACEPOINT(
      rmw_take, subscription, message_sequence->data[*taken],
      msg.header.source_timestamp_ns, true);
    (*taken)++;
  }

  message_sequence->size = *taken;
  message_info_sequence->size = *taken;
  return RMW_RET_OK;
}

rmw_ret_t rmw_take_serialized_message(
  const rmw_subscription_t * subscription,
  rmw_serialized_message_t * serialized_message,
  bool * taken,
  rmw_subscription_allocation_t * allocation)
{
  (void)allocation;
  RMW_CHECK_ARGUMENT_FOR_NULL(subscription, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(serialized_message, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(taken, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_TYPE_IDENTIFIERS_MATCH(
    subscription, subscription->implementation_identifier,
    rmw_uds::identifier, return RMW_RET_INCORRECT_RMW_IMPLEMENTATION);

  *taken = false;
  auto * sub_data = static_cast<rmw_uds::UdsSubscription *>(subscription->data);
  rmw_uds::drain_endpoint(rmw_uds::drain_target(sub_data));

  LostAtTake lost{sub_data};
  std::lock_guard<std::mutex> lock(sub_data->queue_mutex);
  rmw_uds::ReceivedMessage msg;
  rmw_uds::PayloadRecycler recycle{sub_data->spare_payloads, msg.payload};
  rmw_ret_t ret = RMW_RET_OK;
  bool ok = false;
  // The bytes are copied out here, under the same seqlock checks as a deserialize.
  if (!take_front(sub_data, msg, lost, [&](const uint8_t * data, size_t size) {
      ret = rmw_serialized_message_resize(serialized_message, size);
      if (ret != RMW_RET_OK) {return false;}
      std::memcpy(serialized_message->buffer, data, size);
      serialized_message->buffer_length = size;
      return true;
    }, ok))
  {
    return RMW_RET_OK;
  }
  if (!ok) {return ret;}

  *taken = true;
  TRACETOOLS_TRACEPOINT(
    rmw_take, subscription, serialized_message, msg.header.source_timestamp_ns, *taken);
  return RMW_RET_OK;
}

rmw_ret_t rmw_take_serialized_message_with_info(
  const rmw_subscription_t * subscription,
  rmw_serialized_message_t * serialized_message,
  bool * taken,
  rmw_message_info_t * message_info,
  rmw_subscription_allocation_t * allocation)
{
  (void)allocation;
  RMW_CHECK_ARGUMENT_FOR_NULL(subscription, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(serialized_message, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(taken, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(message_info, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_TYPE_IDENTIFIERS_MATCH(
    subscription, subscription->implementation_identifier,
    rmw_uds::identifier, return RMW_RET_INCORRECT_RMW_IMPLEMENTATION);

  *taken = false;
  auto * sub_data = static_cast<rmw_uds::UdsSubscription *>(subscription->data);
  rmw_uds::drain_endpoint(rmw_uds::drain_target(sub_data));

  LostAtTake lost{sub_data};
  std::lock_guard<std::mutex> lock(sub_data->queue_mutex);
  rmw_uds::ReceivedMessage msg;
  rmw_uds::PayloadRecycler recycle{sub_data->spare_payloads, msg.payload};
  rmw_ret_t ret = RMW_RET_OK;
  bool ok = false;
  // The bytes are copied out here, under the same seqlock checks as a deserialize.
  if (!take_front(sub_data, msg, lost, [&](const uint8_t * data, size_t size) {
      ret = rmw_serialized_message_resize(serialized_message, size);
      if (ret != RMW_RET_OK) {return false;}
      std::memcpy(serialized_message->buffer, data, size);
      serialized_message->buffer_length = size;
      return true;
    }, ok))
  {
    return RMW_RET_OK;
  }
  if (!ok) {return ret;}

  message_info->source_timestamp = msg.header.source_timestamp_ns;
  message_info->received_timestamp = msg.received_timestamp_ns;
  message_info->publication_sequence_number =
    static_cast<uint64_t>(msg.header.sequence_number);
  message_info->reception_sequence_number =
    sub_data->reception_seq.fetch_add(1, std::memory_order_relaxed);
  std::memcpy(message_info->publisher_gid.data, msg.header.gid, RMW_GID_STORAGE_SIZE);
  message_info->publisher_gid.implementation_identifier = rmw_uds::identifier;
  message_info->from_intra_process = false;

  *taken = true;
  TRACETOOLS_TRACEPOINT(
    rmw_take, subscription, serialized_message, msg.header.source_timestamp_ns, *taken);
  return RMW_RET_OK;
}

rmw_ret_t rmw_subscription_count_matched_publishers(
  const rmw_subscription_t * subscription,
  size_t * publisher_count)
{
  RMW_CHECK_ARGUMENT_FOR_NULL(subscription, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(publisher_count, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_TYPE_IDENTIFIERS_MATCH(
    subscription, subscription->implementation_identifier,
    rmw_uds::identifier, return RMW_RET_INCORRECT_RMW_IMPLEMENTATION);

  auto * sub_data = static_cast<rmw_uds::UdsSubscription *>(subscription->data);
  auto * header = rmw_uds::registry_header(sub_data->context->registry_ptr);

  auto pubs = rmw_uds::registry_query(
    header, rmw_uds::ENTRY_PUBLISHER, sub_data->topic_name.c_str(), nullptr, nullptr);

  *publisher_count = std::count_if(
    pubs.begin(), pubs.end(), [sub_data](const rmw_uds::RegistryQueryResult & p) {
      return rmw_uds::endpoints_match(p.type_name, p.qos, sub_data->type_name, sub_data->qos);
    });
  return RMW_RET_OK;
}

rmw_ret_t rmw_subscription_get_actual_qos(
  const rmw_subscription_t * subscription,
  rmw_qos_profile_t * qos)
{
  RMW_CHECK_ARGUMENT_FOR_NULL(subscription, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(qos, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_TYPE_IDENTIFIERS_MATCH(
    subscription, subscription->implementation_identifier,
    rmw_uds::identifier, return RMW_RET_INCORRECT_RMW_IMPLEMENTATION);

  auto * sub_data = static_cast<rmw_uds::UdsSubscription *>(subscription->data);
  *qos = sub_data->qos;
  return RMW_RET_OK;
}

rmw_ret_t rmw_subscription_set_content_filter(
  rmw_subscription_t * subscription,
  const rmw_subscription_content_filter_options_t * options)
{
  (void)subscription;
  (void)options;
  RMW_SET_ERROR_MSG("content filtering not supported");
  return RMW_RET_UNSUPPORTED;
}

rmw_ret_t rmw_subscription_get_content_filter(
  const rmw_subscription_t * subscription,
  rcutils_allocator_t * allocator,
  rmw_subscription_content_filter_options_t * options)
{
  (void)subscription;
  (void)allocator;
  (void)options;
  RMW_SET_ERROR_MSG("content filtering not supported");
  return RMW_RET_UNSUPPORTED;
}

rmw_ret_t rmw_subscription_set_on_new_message_callback(
  rmw_subscription_t * subscription,
  rmw_event_callback_t callback,
  const void * user_data)
{
  RMW_CHECK_ARGUMENT_FOR_NULL(subscription, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_TYPE_IDENTIFIERS_MATCH(
    subscription, subscription->implementation_identifier,
    rmw_uds::identifier, return RMW_RET_INCORRECT_RMW_IMPLEMENTATION);

  auto * sub_data = static_cast<rmw_uds::UdsSubscription *>(subscription->data);
  return rmw_uds::listener_set_callback(
    sub_data->context, rmw_uds::drain_target(sub_data),
    rmw_uds::ARMED_SUBSCRIPTION, sub_data, sub_data->uid, callback, user_data);
}

}  // extern "C"
