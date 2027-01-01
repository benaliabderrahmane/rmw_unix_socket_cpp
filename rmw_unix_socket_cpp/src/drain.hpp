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

#ifndef RMW_UNIX_SOCKET_CPP__DRAIN_HPP_
#define RMW_UNIX_SOCKET_CPP__DRAIN_HPP_

#include "types.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <map>
#include <mutex>
#include <vector>

namespace rmw_uds
{

// The request/response queue bound for KEEP_ALL services and clients, and the
// least a KEEP_LAST one keeps: a larger QoS depth raises it, a smaller one does
// not lower it, as a dropped request leaves its caller waiting forever.
// This is the bound rmw_wait has always applied to both queues; drain_target()
// hands it to the take path too, so a caller that only ever calls
// rmw_take_request() cannot grow one without limit.
//
// Deliberate: this makes the take path drop-oldest where it used to be
// unbounded, so a client with more outstanding responses than its bound
// (service_queue_depth below) can lose the one it is waiting on. rclcpp
// always waits before it takes, and rmw_wait trims to the same bound on every
// call, so the take path drops nothing an executor would have kept. The only
// caller affected is one that polls rmw_take_response() and never waits - and
// for that caller unbounded growth is the worse failure of the two.
static constexpr size_t SERVICE_QUEUE_DEPTH = 100;

inline size_t service_queue_depth(const rmw_qos_profile_t & qos)
{
  return qos.history == RMW_QOS_POLICY_HISTORY_KEEP_ALL ?
         SERVICE_QUEUE_DEPTH : std::max(SERVICE_QUEUE_DEPTH, qos.depth);
}

// Everything drain_endpoint() needs to move datagrams off one endpoint's
// socket into its queue. Every endpoint drains identically; only the policy
// below differs, so each type fills this in from its own impl struct via the
// drain_target() overloads.
struct DrainTarget
{
  int fd = -1;
  // Held across the receive loop only - released before the notification - so
  // two drains of one endpoint cannot interleave their recv/push pairs and
  // reorder the queue, and no user code runs under it. See UdsSubscription.
  std::mutex * drain_mutex = nullptr;
  std::mutex * queue_mutex = nullptr;
  std::deque<ReceivedMessage> * queue = nullptr;
  // The endpoint's spare buffers (guarded by *queue_mutex) and the buffer
  // the drain receives into (guarded by *drain_mutex). See SparePayloads.
  SparePayloads * spares = nullptr;
  std::vector<uint8_t> * recv_payload = nullptr;
  // Trim the queue to this many entries after each push.
  size_t max_depth = SERVICE_QUEUE_DEPTH;
  // The newest entries no on-new callback has reported (guarded by *queue_mutex):
  // a callback taking over reports only these, as DDS's unread count does.
  size_t * unnotified = nullptr;
  // Take credits the current callback holds (guarded by *queue_mutex). A
  // subscription take spends one whatever it finds; a service or client take
  // spends one per entry it pops. A clear, or a subscription take or drop that
  // leaves the queue empty, voids them. Reports never push it past the queue size.
  size_t * credited = nullptr;
  // The WireHeader::msg_type this endpoint accepts: 0 topic, 1 request,
  // 2 response. One process reuses a socket path pattern across endpoint
  // kinds, so anything else on this fd belongs to someone else and is
  // dropped.
  uint8_t msg_type = 0;
  ShmReaderCache * shm_cache = nullptr;
  size_t domain_id = 0;
  // Subscriptions only: rmw_subscription_options_t::ignore_local_publications.
  bool ignore_local = false;
  uint64_t context_id = 0;
  // Subscriptions only: TRANSIENT_LOCAL replay dedup. Written only while the
  // subscription is created, before any drain can run; a drain looks a
  // publisher up once, under *queue_mutex, and reads the entry it found after.
  std::map<std::array<uint8_t, 16>, int64_t> * replay_watermarks = nullptr;
  // Subscriptions only: message_lost. The highest sequence number seen per
  // publisher GID, guarded by *drain_mutex; what a drain finds missing is
  // handed to record_message_lost(lost_sub) after it releases that mutex.
  std::map<std::array<uint8_t, 16>, int64_t> * last_sequence = nullptr;
  UdsSubscription * lost_sub = nullptr;
  // Fired under *callback_mutex after a drain that queued entries, with the
  // count report_fresh gives (new entries no credit covers yet), and not at
  // all when that is 0. Null on endpoints with no listener callback.
  std::recursive_mutex * callback_mutex = nullptr;
  rmw_event_callback_t * callback = nullptr;
  const void ** callback_user_data = nullptr;
  // Topic or service name, named in the queue-overflow warning.
  const char * log_name = nullptr;
};

// How many new entries to announce to the callback, recording them as told of
// and credited. Caller holds *t.queue_mutex. The takes pop the oldest entries
// without touching unnotified, so it can exceed the queue: then every entry
// left is one no callback was told of.
inline size_t report_fresh(const DrainTarget & t)
{
  const size_t size = t.queue->size();
  const size_t room = size > *t.credited ? size - *t.credited : 0;
  const size_t unnotified = std::min(*t.unnotified, size);
  const size_t fresh = std::min(unnotified, room);
  *t.unnotified = unnotified - fresh;
  *t.credited += fresh;
  return fresh;
}

// After the drain drops queued entries. Caller holds *t.queue_mutex. Drops take
// the oldest entries; the unnotified ones are the newest. While entries remain,
// credited stays: the executor still holds a dropped entry's credit, and a take
// lowers credited even when it finds nothing (take_front). Drops that empty the
// queue clear it, as a take that empties it does: a record can lap between the
// pin and the prune, and a consumer that waits then sees nothing ready, makes
// no take, and must still hear of the next message.
inline void settle_after_drops(const DrainTarget & t)
{
  *t.unnotified = std::min(*t.unnotified, t.queue->size());
  if (t.queue->empty()) {
    *t.credited = 0;
  }
}

DrainTarget drain_target(UdsSubscription * sub);
DrainTarget drain_target(UdsService * srv);
DrainTarget drain_target(UdsClient * cli);

// Move every datagram waiting on the endpoint's socket into its queue and
// return how many were enqueued. The caller must not hold *queue_mutex.
size_t drain_endpoint(const DrainTarget & target);

}  // namespace rmw_uds

#endif  // RMW_UNIX_SOCKET_CPP__DRAIN_HPP_
