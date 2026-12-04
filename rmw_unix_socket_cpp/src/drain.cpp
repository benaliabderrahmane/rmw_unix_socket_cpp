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
#include "logging.hpp"
#include "shm_transport.hpp"
#include "transport.hpp"

#include <algorithm>
#include <chrono>
#include <cstring>
#include <new>
#include <utility>
#include <vector>

namespace rmw_uds
{

static int64_t received_now_ns()
{
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
    std::chrono::system_clock::now().time_since_epoch()).count();
}

DrainTarget drain_target(UdsSubscription * sub)
{
  DrainTarget t;
  t.fd = sub->socket_fd;
  t.drain_mutex = &sub->drain_mutex;
  t.queue_mutex = &sub->queue_mutex;
  t.queue = &sub->message_queue;
  t.unnotified = &sub->unnotified;
  t.credited = &sub->credited;
  t.spares = &sub->spare_payloads;
  t.recv_payload = &sub->recv_payload;
  t.max_depth = sub->queue_depth;
  t.msg_type = 0;
  t.shm_cache = &sub->shm_cache;
  t.domain_id = sub->context->domain_id;
  t.ignore_local = sub->ignore_local_publications;
  t.context_id = sub->context->context_id;
  t.replay_watermarks = &sub->replayed_watermarks;
  t.last_sequence = &sub->last_sequence;
  t.lost_sub = sub;
  t.callback_mutex = &sub->callback_mutex;
  t.callback = &sub->on_new_message_cb;
  t.callback_user_data = &sub->on_new_message_user_data;
  t.log_name = sub->topic_name.c_str();
  return t;
}

DrainTarget drain_target(UdsService * srv)
{
  DrainTarget t;
  t.fd = srv->socket_fd;
  t.drain_mutex = &srv->drain_mutex;
  t.queue_mutex = &srv->queue_mutex;
  t.queue = &srv->request_queue;
  t.unnotified = &srv->unnotified;
  t.credited = &srv->credited;
  t.spares = &srv->spare_payloads;
  t.recv_payload = &srv->recv_payload;
  t.max_depth = service_queue_depth(srv->qos);
  t.msg_type = 1;
  t.shm_cache = &srv->shm_cache;
  t.domain_id = srv->context->domain_id;
  t.callback_mutex = &srv->callback_mutex;
  t.callback = &srv->on_new_request_cb;
  t.callback_user_data = &srv->on_new_request_user_data;
  t.log_name = srv->service_name.c_str();
  return t;
}

DrainTarget drain_target(UdsClient * cli)
{
  DrainTarget t;
  t.fd = cli->socket_fd;
  t.drain_mutex = &cli->drain_mutex;
  t.queue_mutex = &cli->queue_mutex;
  t.queue = &cli->response_queue;
  t.unnotified = &cli->unnotified;
  t.credited = &cli->credited;
  t.spares = &cli->spare_payloads;
  t.recv_payload = &cli->recv_payload;
  t.max_depth = service_queue_depth(cli->qos);
  t.msg_type = 2;
  t.shm_cache = &cli->shm_cache;
  t.domain_id = cli->context->domain_id;
  t.callback_mutex = &cli->callback_mutex;
  t.callback = &cli->on_new_response_cb;
  t.callback_user_data = &cli->on_new_response_user_data;
  t.log_name = cli->service_name.c_str();
  return t;
}

size_t drain_endpoint(const DrainTarget & t)
{
  size_t enqueued = 0;
  size_t lost = 0;

  // Scoped to the receive loop only. It serialises drains of this endpoint:
  // recv_from() runs outside queue_mutex, so without it the listener thread
  // and an rmw_wait/rmw_take on an application thread can interleave as
  // recv A / recv B / push B / push A and land same-publisher datagrams out
  // of order. It is released before the notification below, so no user code
  // ever runs under it. Taken before queue_mutex, and nothing acquires
  // listener_mutex while holding it, so the lock graph stays acyclic.
  {
    std::lock_guard<std::mutex> drain_lock(*t.drain_mutex);

    WireHeader hdr;
    // Received into a spare buffer when there is one: no allocation, and no
    // page faults on a buffer the heap just gave back. Taken under queue_mutex.
    std::vector<uint8_t> & payload = *t.recv_payload;
    auto take_spare = [&]() {
        if (!t.spares->empty()) {
          payload = std::move(t.spares->back());
          t.spares->pop_back();
        }
      };
    if (payload.capacity() == 0) {
      // try_lock: a take deserializes under queue_mutex, and a drain that
      // finds the socket empty must not wait on it. Contended, it allocates.
      std::unique_lock<std::mutex> lock(*t.queue_mutex, std::try_to_lock);
      if (lock.owns_lock()) {
        take_spare();
      }
    }
    // The publisher the two lookups below were made for. A drain usually
    // carries one publisher's datagrams back to back, so each map is searched
    // once per publisher per drain, not per datagram; std::map entries never
    // move, so the pointers stay valid.
    std::array<uint8_t, 16> cached_key{};
    bool cached = false;
    int64_t * seen = nullptr;             // message_lost: its high-water mark
    const int64_t * watermark = nullptr;  // TRANSIENT_LOCAL: its pull watermark

    while (recv_from(t.fd, hdr, payload)) {
      if ((hdr.msg_type & ~SHM_PAYLOAD_FLAG) != t.msg_type) {
        continue;
      }
      // Checked before the descriptor resolve, for the same reason the dedup
      // below is: is_same_context() reads only WireHeader::gid, so an ignored
      // large payload need never be mapped and copied out of the sender's ring.
      // And before the gap check: what this subscription drops on purpose
      // cannot be lost to it.
      if (t.ignore_local && is_same_context(hdr, t.context_id)) {
        continue;  // ignore_local_publications: drop same-context publications
      }
      std::array<uint8_t, 16> key;
      std::memcpy(key.data(), hdr.gid, key.size());
      if (!cached || key != cached_key) {
        cached_key = key;
        cached = true;
        seen = nullptr;
        watermark = nullptr;
        if (t.replay_watermarks) {
          std::lock_guard<std::mutex> lock(*t.queue_mutex);
          auto w = t.replay_watermarks->find(key);
          if (w != t.replay_watermarks->end()) {
            watermark = &w->second;
          }
        }
      }
      bool fresh = false;  // a publish newer than any seen from its publisher
      if (t.last_sequence && hdr.sequence_number > 0) {
        // message_lost. A publisher numbers each publish once, for every
        // subscriber, in send order (UdsPublisher::send_mutex), so a jump in
        // its sequence is datagrams that never arrived here (the kernel
        // dropped them, or the sender did on a full socket). Checked before
        // the dedup below, which drops on purpose. The first datagram from a
        // publisher only sets the baseline. Publishers number from 1, so a
        // number below that is not one of their publishes, and keeping it out
        // keeps the arithmetic below on wire values from overflowing.
        const int64_t seq = hdr.sequence_number;  // packed: no reference to it
        if (!seen) {
          auto it = t.last_sequence->find(key);
          if (it == t.last_sequence->end()) {
            // The baseline is the first datagram - or, for a TRANSIENT_LOCAL
            // late joiner, the creation-time pull's watermark when higher:
            // sequences up to it came through the pull, not the socket.
            int64_t base = seq - 1;
            if (watermark && *watermark > base) {
              base = *watermark;
            }
            try {
              it = t.last_sequence->emplace(key, base).first;
            } catch (const std::bad_alloc &) {
              // Out of memory: skip this datagram's check rather than let the
              // exception escape a C entry point or the listener thread. The
              // next datagram from the publisher tries again.
              it = t.last_sequence->end();
            }
          }
          seen = it == t.last_sequence->end() ? nullptr : &it->second;
        }
        if (seen && seq > *seen) {
          // Unsigned: exact for any seq > seen, whatever the wire carried.
          lost += static_cast<size_t>(
            static_cast<uint64_t>(seq) - static_cast<uint64_t>(*seen) - 1);
          *seen = seq;
          fresh = true;
        }
      }
      if (watermark && hdr.sequence_number <= *watermark) {
        // TRANSIENT_LOCAL dedup: drop this datagram when its sample was already
        // delivered by the creation-time pull - the sender's GID has a watermark
        // and the sequence number is at or below it. Sequence numbers are
        // assigned inside the publisher's latch critical section and the pull
        // never extends the watermark across a scan-overlap gap, so anything
        // <= the watermark was either pulled or already lapped out of the
        // publisher's ring at pull time - history DDS would not owe a late
        // joiner either. Checked before the descriptor resolve so a duplicate
        // never maps a segment.
        continue;
      }
      // A KEEP_LAST subscription queues a large payload's descriptor and its
      // take reads the ring record (#86). Services and clients have no
      // message_lost to report a lapped record to, and a KEEP_ALL subscription
      // must not lose what it already received, so they copy it out now.
      ReceivedMessage msg;
      const bool in_ring = t.lost_sub && (hdr.msg_type & SHM_PAYLOAD_FLAG) &&
        t.lost_sub->qos.history != RMW_QOS_POLICY_HISTORY_KEEP_ALL;
      if (in_ring ?
        !shm_pin_payload(*t.shm_cache, t.domain_id, payload, msg.shm_desc) :
        !shm_resolve_incoming(*t.shm_cache, t.domain_id, hdr, payload))
      {
        // shm descriptor unresolvable (sender gone / ring lapped): the
        // datagram arrived but the message is gone, so it counts as lost -
        // once, and only as a publish the gap check had not already passed.
        lost += fresh ? 1 : 0;
        continue;
      }

      msg.header = hdr;
      if (in_ring) {
        msg.header.payload_size = msg.shm_desc.payload_size;
      } else {
        msg.payload = std::move(payload);
      }
      msg.received_timestamp_ns = received_now_ns();

      bool overflow = false;
      {
        std::lock_guard<std::mutex> lock(*t.queue_mutex);
        t.queue->push_back(std::move(msg));
        ++*t.unnotified;
        // Any pop here drops a datagram the kernel already delivered to us
        // because the take() side isn't keeping up. This is the rcl-layer
        // equivalent of "slow subscriber".
        while (t.queue->size() > t.max_depth) {
          if (t.lost_sub && (t.queue->front().header.msg_type & SHM_PAYLOAD_FLAG)) {
            shm_unpin(*t.shm_cache, t.queue->front().shm_desc);
          }
          recycle_payload(*t.spares, t.queue->front().payload);
          t.queue->pop_front();
          overflow = true;
        }
        // Queued records the publisher has since overwritten can no longer be
        // delivered: drop them now, so the take credit below counts only what a
        // take can still return. shortcut: checks the front only, so a lapped
        // record behind another publisher's live one costs a credit until it
        // reaches the front.
        while (t.lost_sub && !t.queue->empty() &&
          (t.queue->front().header.msg_type & SHM_PAYLOAD_FLAG) &&
          shm_pinned_lapped(*t.shm_cache, t.queue->front().shm_desc))
        {
          shm_unpin(*t.shm_cache, t.queue->front().shm_desc);
          recycle_payload(*t.spares, t.queue->front().payload);
          t.queue->pop_front();
          ++lost;
        }
        // Drops take the oldest entries; the unnotified ones are the newest.
        // An overflow keeps the queue full, but a lapped drop shrinks it, and
        // the credits of the entries it dropped are void: the executor spends
        // them on takes that find nothing, which never lower credited.
        *t.unnotified = std::min(*t.unnotified, t.queue->size());
        *t.credited = std::min(*t.credited, t.queue->size());
        if (payload.capacity() == 0) {
          take_spare();  // for the next datagram (a pinned one left it in place)
        }
      }

      if (overflow) {
        RMW_UDS_LOG_WARN_THROTTLE(
          1000,
          "queue overflow on '%s' (depth=%zu) — dropping oldest. "
          "Application is not calling take() fast enough.",
          t.log_name, t.max_depth);
      }
      ++enqueued;
    }
  }

  // With drain_mutex released, like the notification below. Signals every
  // wait set itself, so the return value below counts enqueues only.
  if (lost > 0 && t.lost_sub) {
    record_message_lost(t.lost_sub, lost);
  }

  // One notification for the whole batch. rmw_event_callback_t takes the
  // number of events since it was last called and must never be handed zero
  // (rmw/event_callback_type.h), so a drain that gained nothing stays silent
  // and a drain that gained ten reports ten rather than calling ten times.
  //
  // The count is the queued entries no callback has been told of, but never so
  // many that the callback's credits outgrow the queue: number_of_events is a
  // take credit - the executor calls take() once per event - so an overflow
  // that pushed 100 into a depth of 10 reports at most 10, and credits already
  // held for entries the overflow evicted still count against it.
  if (enqueued == 0 || !t.callback_mutex) {
    return enqueued;
  }
  // Notified with queue_mutex released. A callback is user code, and one that
  // calls rmw_take on its own endpoint would deadlock against a queue lock
  // held across it. The set_on_new_*_callback() backlog flush follows the same
  // rule, so neither path ever runs user code under queue_mutex.
  std::lock_guard<std::recursive_mutex> lock(*t.callback_mutex);
  if (*t.callback) {
    size_t fresh = 0;
    {
      std::lock_guard<std::mutex> qlock(*t.queue_mutex);
      fresh = report_fresh(t);
    }
    if (fresh > 0) {
      (*t.callback)(*t.callback_user_data, fresh);
    }
  }
  return enqueued;
}

}  // namespace rmw_uds
