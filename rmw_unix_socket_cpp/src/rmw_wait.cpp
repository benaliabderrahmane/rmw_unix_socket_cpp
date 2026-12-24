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
#include "types.hpp"

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <ctime>
#include <limits>
#include <unordered_map>
#include <unordered_set>

#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <unistd.h>

#include "rmw/allocators.h"
#include "rmw/check_type_identifiers_match.h"
#include "rmw/error_handling.h"
#include "rmw/rmw.h"

static int64_t steady_now_ns()
{
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
    std::chrono::steady_clock::now().time_since_epoch()).count();
}

// Block in epoll for up to `timeout_ns` nanoseconds; -1 blocks forever.
// epoll_pwait2 (Linux 5.11, glibc 2.35) takes the timeout with nanosecond
// resolution. epoll_wait only takes milliseconds, so it is the fallback where
// epoll_pwait2 is missing: an older glibc at build time, or an older kernel
// (ENOSYS) or a container seccomp profile that blocks it (EPERM) at run time.
static int epoll_wait_ns(
  int epfd, struct epoll_event * events, int max_events, int64_t timeout_ns)
{
#if defined(__GLIBC__) && (__GLIBC__ > 2 || (__GLIBC__ == 2 && __GLIBC_MINOR__ >= 35))
  static std::atomic<bool> pwait2_unavailable{false};
  if (!pwait2_unavailable.load(std::memory_order_relaxed)) {
    struct timespec ts;
    ts.tv_sec = static_cast<time_t>(timeout_ns / 1000000000);
    ts.tv_nsec = static_cast<decltype(ts.tv_nsec)>(timeout_ns % 1000000000);
    int n = epoll_pwait2(epfd, events, max_events, timeout_ns < 0 ? nullptr : &ts, nullptr);
    if (n >= 0 || (errno != ENOSYS && errno != EPERM)) {
      return n;
    }
    pwait2_unavailable.store(true, std::memory_order_relaxed);
  }
#endif
  // Round up so the fallback never returns before the caller's deadline.
  int timeout_ms = -1;
  if (timeout_ns >= 0) {
    timeout_ms = static_cast<int>(std::min<int64_t>(
      (timeout_ns + 999999) / 1000000, std::numeric_limits<int>::max()));
  }
  return epoll_wait(epfd, events, max_events, timeout_ms);
}

namespace rmw_uds
{

// The doorbell slot is registered LAZILY: only graph-event consumers need
// registry wakeups (TRANSIENT_LOCAL replay is pull-based and needs none), so a
// plain pub/sub process never registers one. Called by the first rmw_wait whose
// set holds a graph guard condition or a matched event, and by a matched event
// callback registration. The socket was bound at rmw_init, so a mutation either
// predates the registration (caught by the caller's generation check after
// this) or rings the already-bound socket.
bool ensure_doorbell_registered(UdsContext * ctx)
{
  if (ctx->doorbell_registered.load(std::memory_order_acquire)) {
    return true;
  }
  if (!ctx->registry_ptr) {
    return false;
  }
  {
    std::lock_guard<std::mutex> reg_lock(ctx->doorbell_reg_mutex);
    if (ctx->doorbell_registered.load(std::memory_order_relaxed)) {
      return true;
    }
    auto * reg_header = registry_header(ctx->registry_ptr);
    RegistryEntry dentry;
    std::memset(&dentry, 0, sizeof(dentry));
    dentry.type = ENTRY_DOORBELL;
    dentry.pid = getpid();
    std::strncpy(dentry.socket_path, ctx->doorbell_path.c_str(), sizeof(dentry.socket_path) - 1);
    const RegistryIndex idx = registry_add(reg_header, dentry);
    if (idx < 0) {
      // No slot, or no tmpfs page for one. The flag stays unlatched, so the
      // next call retries.
      RMW_UDS_LOG_WARN_THROTTLE(
        5000,
        "cannot register the graph-event doorbell (registry or /dev/shm full); graph "
        "waits poll until a later wait registers it");
      return false;
    }
    ctx->doorbell_registry_index = idx;
    ctx->doorbell_registered.store(true, std::memory_order_release);
  }
  // A matched callback listed while the registry was full is waiting for
  // this doorbell: wake the listener to take it up (doorbell_watch_wanted).
  // Outside doorbell_reg_mutex, which stays a leaf.
  if (ctx->doorbell_watch_wanted.load(std::memory_order_acquire)) {
    listener_graph_changed(ctx);
  }
  return true;
}

// What a wait set's epoll reports for fd: the number, and in the upper half the
// entity it was armed for, which tells a socket from a later one with its number.
static uint64_t watch_id(int fd, uint64_t uid)
{
  return uid << 32 | static_cast<uint32_t>(fd);
}

static int watch(int epoll_fd, int fd, uint64_t uid)
{
  struct epoll_event ev = {};
  ev.events = EPOLLIN;
  ev.data.u64 = watch_id(fd, uid);
  return epoll_ctl(epoll_fd, EPOLL_CTL_ADD, fd, &ev);
}

// Closing a socket takes it out of an epoll set, unless a fork()ed child still has it
// open. EPOLL_CTL_DEL cannot either: the number is closed, or names another file. With a
// message unread it stays ready for good, and every wait would spin. So go on with a
// new set, which holds only what the present wait armed.
static void replace_epoll(UdsWaitSet * ws, const std::unordered_set<int> & armed_this_call)
{
  const int fresh = epoll_create1(EPOLL_CLOEXEC);
  if (fresh < 0) {
    return;
  }
  for (auto it = ws->armed.begin(); it != ws->armed.end(); ) {
    if (armed_this_call.count(it->first) == 0) {
      it = ws->armed.erase(it);
    } else if (watch(fresh, it->first, it->second.uid) == 0) {
      ++it;
    } else {
      close(fresh);  // no room for a second set: keep the old one
      return;
    }
  }
  close(ws->epoll_fd);
  ws->epoll_fd = fresh;
}

bool observe_generation(UdsContext * ctx)
{
  if (!ctx || !ctx->registry_ptr) {
    return false;
  }
  const uint64_t gen = registry_generation(registry_header(ctx->registry_ptr));
  uint64_t seen = ctx->last_registry_generation.load(std::memory_order_relaxed);
  // Only ever forward: an observer holding an older generation must not move
  // it back and fan the same change out twice - or worse, skip a newer one.
  while (gen > seen) {
    if (ctx->last_registry_generation.compare_exchange_weak(
        seen, gen, std::memory_order_relaxed, std::memory_order_relaxed))
    {
      return true;
    }
  }
  return false;
}

void trigger_graph_gcs(UdsContext * ctx)
{
  // Wake graph listeners: trigger every node's graph guard condition (rclcpp's
  // GraphListener waits on these). rmw_destroy_node removes a node's GC from
  // this list under the same mutex before destroying it, so a freed guard
  // condition is never triggered.
  std::lock_guard<std::mutex> gc_lock(ctx->graph_gcs_mutex);
  for (auto * gc : ctx->graph_gcs) {
    if (rmw_trigger_guard_condition(gc) != RMW_RET_OK) {
      rmw_reset_error();  // a wake-up hint: nothing to report the failure to
    }
  }
}

}  // namespace rmw_uds

extern "C"
{

rmw_wait_set_t * rmw_create_wait_set(rmw_context_t * context, size_t max_conditions)
{
  (void)max_conditions;
  RMW_CHECK_ARGUMENT_FOR_NULL(context, nullptr);
  RMW_CHECK_TYPE_IDENTIFIERS_MATCH(
    context, context->implementation_identifier,
    rmw_uds::identifier, return nullptr);

  auto * ws_data = new (std::nothrow) rmw_uds::UdsWaitSet();
  if (!ws_data) {
    RMW_SET_ERROR_MSG("failed to allocate wait set data");
    return nullptr;
  }
  ws_data->context = reinterpret_cast<rmw_uds::UdsContext *>(context->impl);

  ws_data->epoll_fd = epoll_create1(EPOLL_CLOEXEC);
  if (ws_data->epoll_fd < 0) {
    RMW_SET_ERROR_MSG_WITH_FORMAT_STRING("failed to create epoll fd: %s", std::strerror(errno));
    delete ws_data;
    return nullptr;
  }

  // Created here, before any listener exists, so a callback registered while
  // this wait set is already blocked in epoll_wait still has an armed fd to
  // signal. Resolving it at the top of rmw_wait instead would read a
  // listener-running flag that is still false and arm nothing at all.
  ws_data->delivery_fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
  if (ws_data->delivery_fd < 0) {
    RMW_SET_ERROR_MSG_WITH_FORMAT_STRING(
      "failed to create the wait set's delivery eventfd: %s", std::strerror(errno));
    close(ws_data->epoll_fd);
    delete ws_data;
    return nullptr;
  }

  auto * ws = rmw_wait_set_allocate();
  if (!ws) {
    close(ws_data->delivery_fd);
    close(ws_data->epoll_fd);
    delete ws_data;
    RMW_SET_ERROR_MSG("failed to allocate rmw_wait_set_t");
    return nullptr;
  }
  rmw_uds::listener_add_delivery_fd(ws_data->context, ws_data->delivery_fd);

  ws->implementation_identifier = rmw_uds::identifier;
  ws->data = ws_data;
  ws->guard_conditions = nullptr;
  return ws;
}

rmw_ret_t rmw_destroy_wait_set(rmw_wait_set_t * wait_set)
{
  RMW_CHECK_ARGUMENT_FOR_NULL(wait_set, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_TYPE_IDENTIFIERS_MATCH(
    wait_set, wait_set->implementation_identifier,
    rmw_uds::identifier, return RMW_RET_INCORRECT_RMW_IMPLEMENTATION);

  auto * ws_data = static_cast<rmw_uds::UdsWaitSet *>(wait_set->data);
  if (ws_data && ws_data->pid == getpid()) {
    // Deregister strictly BEFORE the close, under delivery_fds_mutex: the
    // other order lets a signal write 8 bytes into a recycled fd number.
    rmw_uds::listener_remove_delivery_fd(ws_data->context, ws_data->delivery_fd);
    if (ws_data->delivery_fd >= 0) {
      close(ws_data->delivery_fd);
    }
    if (ws_data->epoll_fd >= 0) {
      close(ws_data->epoll_fd);
    }
    delete ws_data;
  }

  rmw_wait_set_free(wait_set);
  return RMW_RET_OK;
}

rmw_ret_t rmw_wait(
  rmw_subscriptions_t * subscriptions,
  rmw_guard_conditions_t * guard_conditions,
  rmw_services_t * services,
  rmw_clients_t * clients,
  rmw_events_t * events,
  rmw_wait_set_t * wait_set,
  const rmw_time_t * wait_timeout)
{
  RMW_CHECK_ARGUMENT_FOR_NULL(wait_set, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_TYPE_IDENTIFIERS_MATCH(
    wait_set, wait_set->implementation_identifier,
    rmw_uds::identifier, return RMW_RET_INCORRECT_RMW_IMPLEMENTATION);

  auto * ws_data = static_cast<rmw_uds::UdsWaitSet *>(wait_set->data);

  // 1. Graph-event wiring. The context comes from the wait set itself (set at
  // rmw_create_wait_set): a guard-condition-only wait set (rclcpp's
  // GraphListener) has no entity to scavenge it from, and this must run for
  // those waits too.
  rmw_uds::UdsContext * ctx = ws_data->context;

  // Lazy doorbell registration (see ensure_doorbell_registered), on the first
  // wait whose set holds one of this context's graph guard conditions or a
  // matched event - strictly before the generation check below. Registration
  // failure (registry full) never turns the wait into an error.
  bool graph_gc_unwired = false;  // graph wake wanted, doorbell unregistered
  if (ctx && ctx->registry_ptr && !ctx->doorbell_registered.load(std::memory_order_acquire)) {
    bool wants_graph_wake = false;
    if (guard_conditions) {
      std::lock_guard<std::mutex> gc_lock(ctx->graph_gcs_mutex);
      for (size_t i = 0;
        !wants_graph_wake && i < guard_conditions->guard_condition_count; ++i)
      {
        for (auto * gc : ctx->graph_gcs) {
          if (gc && gc->data == guard_conditions->guard_conditions[i]) {
            wants_graph_wake = true;
            break;
          }
        }
      }
    }
    for (size_t i = 0; events && !wants_graph_wake && i < events->event_count; ++i) {
      const auto * ev = static_cast<const rmw_event_t *>(events->events[i]);
      wants_graph_wake = ev && rmw_uds::event_is_graph_driven(ev);
    }
    if (wants_graph_wake && !rmw_uds::ensure_doorbell_registered(ctx)) {
      // This graph wait has no wakeup wiring. Returning an error would be
      // executor-fatal, and blocking unbounded would lose graph events
      // forever, so the block below is bounded instead: the wait degrades to a
      // coarse retry loop (spurious OK wakes) until registration succeeds.
      graph_gc_unwired = true;
    }
  }

  // Every signal this wait sends goes to the other wait sets (see
  // OwnDeliveryFd): it re-checks its own queues and events after each.
  const rmw_uds::OwnDeliveryFd own_delivery(ws_data->delivery_fd);

  const int doorbell_fd = ctx ? ctx->doorbell_fd : -1;
  // This wait set's own delivery eventfd. Armed unconditionally: gating it on
  // a listener-running flag read here would arm nothing for a wait that
  // blocked before the first callback was registered, and rmw.h allows that
  // registration from any thread at any time. A process that never registers
  // one just holds an eventfd nobody writes.
  const int delivery_fd = ws_data->delivery_fd;
  auto run_generation_check = [&]() {
      // Drain the doorbell strictly BEFORE reading the generation: paired with
      // ring_doorbells running strictly AFTER the bump, a mutation either lands
      // in this generation read or leaves a queued datagram that keeps the
      // level-triggered fd readable — no lost wakeup.
      if (doorbell_fd >= 0) {
        uint8_t buf[16];
        while (recv(doorbell_fd, buf, sizeof(buf), MSG_DONTWAIT) > 0) {
        }
      }
      // The ring may have been the one another wait or the listener was
      // blocked on, so whoever sees the change tells them all (see
      // observe_generation).
      if (rmw_uds::observe_generation(ctx)) {
        rmw_uds::trigger_graph_gcs(ctx);
        rmw_uds::listener_graph_changed(ctx);
      }
    };
  run_generation_check();

  // 2. Arm every entity fd with epoll, but only when it is not already armed
  // for this same entity. ws_data->armed remembers what each fd was armed for
  // and survives across calls, so in the steady state this pass costs no
  // syscall at all. A fd number reused after its previous owner closed carries
  // a different uid and is re-armed. A ready fd is dispatched below only when
  // this call armed it (armed_this_call); stale entries are pruned there.
  //
  // gc_index maps a guard condition back to its slot in the caller's array, so
  // an epoll result can mark the right entry in gc_triggered below.
  std::unordered_map<const void *, size_t> gc_index;
  // Fds armed by THIS call: the caller's entities plus the doorbell. The
  // dispatch loop never touches an entity outside this set — it may already
  // be destroyed, or belong to a wait set that is actually waiting on it.
  std::unordered_set<int> armed_this_call;
  // Entities epoll could not watch (e.g. watch exhaustion): drained directly
  // each call below so they degrade to polling instead of vanishing.
  std::vector<rmw_uds::ArmedEntry> unarmed;
  // Subscriptions armed only for a waited-on message_lost event: a loss is
  // found by draining, and the caller need not have passed the subscription.
  // Their queues are not progress - nobody here asked for their messages.
  std::vector<const void *> event_only_subs;
  // A drain for such an event may queue messages another wait set is blocked
  // on, having emptied its socket, so it wakes the wait sets as the listener
  // does.
  auto drain_subscription = [&](rmw_uds::UdsSubscription * sub) {
      const size_t enqueued = rmw_uds::drain_endpoint(rmw_uds::drain_target(sub));
      if (enqueued > 0 &&
        std::find(event_only_subs.begin(), event_only_subs.end(), sub) != event_only_subs.end())
      {
        rmw_uds::signal_delivery_fds(ws_data->context);
      }
    };
  {
    auto register_fd = [&](int fd, uint8_t kind, void * entity, uint64_t uid) {
        if (fd < 0) {return;}
        armed_this_call.insert(fd);
        auto it = ws_data->armed.find(fd);
        if (it != ws_data->armed.end() && it->second.uid == uid) {
          return;  // Already armed for this entity.
        }
        // EEXIST means the fd is already armed in the kernel -> treat as
        // success so the entry still lands in `armed`. Returning here instead
        // would leave the fd armed but unmapped, and every event on it would
        // then be dropped by the lookup below.
        if (rmw_uds::watch(ws_data->epoll_fd, fd, uid) != 0 && errno != EEXIST) {
          // Without a watch this entity is never reported ready, and there is
          // no unconditional pre-drain any more — a silent skip would leave it
          // permanently invisible. Surface the error (epoll watch exhaustion
          // is an operator-level sysctl problem) and fall back to polling.
          RMW_UDS_LOG_ERROR_THROTTLE(
            1000,
            "epoll_ctl ADD failed for fd %d: %s (errno=%d) — entity degraded "
            "to per-wait polling",
            fd, std::strerror(errno), errno);
          armed_this_call.erase(fd);
          unarmed.push_back(rmw_uds::ArmedEntry{kind, entity, uid});
          return;
        }
        ws_data->armed[fd] = rmw_uds::ArmedEntry{kind, entity, uid};
      };

    if (subscriptions) {
      for (size_t i = 0; i < subscriptions->subscriber_count; ++i) {
        if (!subscriptions->subscribers[i]) {continue;}
        auto * sub = static_cast<rmw_uds::UdsSubscription *>(subscriptions->subscribers[i]);
        register_fd(sub->socket_fd, rmw_uds::ARMED_SUBSCRIPTION, sub, sub->uid);
      }
    }
    if (services) {
      for (size_t i = 0; i < services->service_count; ++i) {
        if (!services->services[i]) {continue;}
        auto * srv = static_cast<rmw_uds::UdsService *>(services->services[i]);
        register_fd(srv->socket_fd, rmw_uds::ARMED_SERVICE, srv, srv->uid);
      }
    }
    if (clients) {
      for (size_t i = 0; i < clients->client_count; ++i) {
        if (!clients->clients[i]) {continue;}
        auto * cli = static_cast<rmw_uds::UdsClient *>(clients->clients[i]);
        register_fd(cli->socket_fd, rmw_uds::ARMED_CLIENT, cli, cli->uid);
      }
    }
    if (guard_conditions) {
      for (size_t i = 0; i < guard_conditions->guard_condition_count; ++i) {
        if (!guard_conditions->guard_conditions[i]) {continue;}
        auto * gc = static_cast<rmw_uds::UdsGuardCondition *>(
          guard_conditions->guard_conditions[i]);
        gc_index[gc] = i;
        register_fd(gc->eventfd_fd, rmw_uds::ARMED_GUARD_CONDITION, gc, gc->uid);
      }
    }
    // The context's doorbell: rung by another process after a registry
    // mutation, once this context lazily registers it (graph-GC waits only).
    // It has no entity, so uid 0 (never handed out by next_entity_uid) arms
    // it exactly once for the life of the wait set.
    register_fd(doorbell_fd, rmw_uds::ARMED_DOORBELL, nullptr, 0);
    // This wait set's delivery eventfd. Like the doorbell it has no entity, so
    // uid 0 arms it once for the life of the wait set. The listener signals it
    // for any endpoint it drains, which need not be one this wait set holds —
    // the dispatch below therefore re-checks the caller's queues instead of
    // treating the wake itself as progress.
    register_fd(delivery_fd, rmw_uds::ARMED_DELIVERY, nullptr, 0);
    for (size_t i = 0; events && i < events->event_count; ++i) {
      const auto * event = static_cast<const rmw_event_t *>(events->events[i]);
      if (!event || event->event_type != RMW_EVENT_MESSAGE_LOST) {
        continue;
      }
      auto * sub = static_cast<rmw_uds::UdsSubscription *>(event->data);
      bool requested = false;
      for (size_t j = 0; subscriptions && !requested && j < subscriptions->subscriber_count; ++j) {
        requested = subscriptions->subscribers[j] == sub;
      }
      if (!requested) {
        event_only_subs.push_back(sub);
        register_fd(sub->socket_fd, rmw_uds::ARMED_SUBSCRIPTION, sub, sub->uid);
      }
    }
  }

  // Fallback for entities epoll cannot watch: drain their sockets directly so
  // the queue check below still sees their data, and bound the block below so
  // the drain recurs. Guard-condition eventfds need no drain here — step 3
  // reads every caller GC that epoll does not watch.
  for (const auto & ue : unarmed) {
    switch (ue.kind) {
      case rmw_uds::ARMED_SUBSCRIPTION:
        drain_subscription(static_cast<rmw_uds::UdsSubscription *>(ue.entity));
        break;
      case rmw_uds::ARMED_SERVICE: {
          auto * srv = static_cast<rmw_uds::UdsService *>(ue.entity);
          rmw_uds::drain_endpoint(rmw_uds::drain_target(srv));
          break;
        }
      case rmw_uds::ARMED_CLIENT: {
          auto * cli = static_cast<rmw_uds::UdsClient *>(ue.entity);
          rmw_uds::drain_endpoint(rmw_uds::drain_target(cli));
          break;
        }
      default:
        break;
    }
  }

  // 3. Check if anything is already ready, without blocking. drain_endpoint()
  // reads until EAGAIN, so an earlier wait can leave more messages queued than
  // rmw_take has consumed since. Those are invisible to epoll (their socket is
  // already empty), so the internal queues must be checked directly. This is a
  // mutex and a deque test per entity, no syscalls.
  // Drain the delivery eventfd strictly BEFORE the queue scan below. Paired
  // with the listener signalling strictly AFTER it enqueues, a message it took
  // off a socket either shows up in this scan or leaves the level-triggered
  // eventfd readable for the epoll below — the wait cannot end up blocked on
  // an empty socket whose datagram is already sitting in the queue.
  if (delivery_fd >= 0) {
    uint64_t val;
    while (read(delivery_fd, &val, sizeof(val)) == static_cast<ssize_t>(sizeof(val))) {
    }
  }

  // Events the caller waits on with untaken status changes. A message_lost
  // gains them in the drains, a matched one when the registry moves.
  auto caller_event_ready = [&]() {
      for (size_t i = 0; events && i < events->event_count; ++i) {
        const auto * ev = static_cast<const rmw_event_t *>(events->events[i]);
        if (ev && rmw_uds::event_has_unread(ev)) {
          return true;
        }
      }
      return false;
    };

  auto caller_queue_has_work = [&]() {
      if (subscriptions) {
        for (size_t i = 0; i < subscriptions->subscriber_count; ++i) {
          if (!subscriptions->subscribers[i]) {continue;}
          auto * sub =
            static_cast<rmw_uds::UdsSubscription *>(subscriptions->subscribers[i]);
          std::lock_guard<std::mutex> lock(sub->queue_mutex);
          if (!sub->message_queue.empty()) {
            return true;
          }
        }
      }
      if (services) {
        for (size_t i = 0; i < services->service_count; ++i) {
          if (!services->services[i]) {continue;}
          auto * srv = static_cast<rmw_uds::UdsService *>(services->services[i]);
          std::lock_guard<std::mutex> lock(srv->queue_mutex);
          if (!srv->request_queue.empty()) {
            return true;
          }
        }
      }
      if (clients) {
        for (size_t i = 0; i < clients->client_count; ++i) {
          if (!clients->clients[i]) {continue;}
          auto * cli = static_cast<rmw_uds::UdsClient *>(clients->clients[i]);
          std::lock_guard<std::mutex> lock(cli->queue_mutex);
          if (!cli->response_queue.empty()) {
            return true;
          }
        }
      }
      return false;
    };

  bool something_ready = caller_queue_has_work() || caller_event_ready();

  // Per-GC readiness from the consuming reads, carried to the output pass.
  // One read drains the whole eventfd counter, so we never write it back (a
  // non-atomic read-back would race a concurrent trigger and inflate it).
  std::vector<bool> gc_triggered;
  // An armed GC eventfd is level-triggered in epoll, so step 4 reports and
  // consumes a pending trigger for one syscall per wait, not one read per GC
  // (#85). Only a GC epoll could not watch is read directly, here and in the
  // output pass.
  auto gc_polled = [&](const rmw_uds::UdsGuardCondition * gc) {
      return armed_this_call.find(gc->eventfd_fd) == armed_this_call.end();
    };

  if (guard_conditions) {
    gc_triggered.assign(guard_conditions->guard_condition_count, false);
    for (size_t i = 0; i < guard_conditions->guard_condition_count; ++i) {
      if (!guard_conditions->guard_conditions[i]) {continue;}
      auto * gc = static_cast<rmw_uds::UdsGuardCondition *>(
        guard_conditions->guard_conditions[i]);
      if (!gc_polled(gc)) {continue;}
      uint64_t val;
      ssize_t r = read(gc->eventfd_fd, &val, sizeof(val));
      if (r == static_cast<ssize_t>(sizeof(val))) {
        something_ready = true;
        gc_triggered[i] = true;
      }
    }
  }

  // Compute timeout in nanoseconds. -1 means block forever.
  int64_t timeout_ns = -1;
  if (wait_timeout) {
    // Accumulate in int64_t; RMW_DURATION_INFINITE (~9.2e12 ms) overflows int.
    int64_t ms = static_cast<int64_t>(wait_timeout->sec) * 1000 +
      static_cast<int64_t>(wait_timeout->nsec) / 1000000;
    if (ms > std::numeric_limits<int>::max()) {
      timeout_ns = -1;  // Infinite (or beyond epoll's range) -> block forever
    } else {
      timeout_ns = static_cast<int64_t>(wait_timeout->sec) * 1000000000 +
        static_cast<int64_t>(wait_timeout->nsec);
    }
  }

  // Block until something the caller waits on fires, or the caller's own
  // deadline. There is no internal poll: a registry mutation in any process
  // rings this context's doorbell if it registered one (ring_doorbells in
  // registry.cpp), which wakes the epoll; the doorbell is drained, the
  // registry re-checked (graph guard conditions; TRANSIENT_LOCAL replay is
  // pull-based), and — if nothing the caller waits on became ready — the wait
  // re-blocks. RMW_RET_TIMEOUT surfaces only at the caller's own deadline; an
  // infinite wait never surfaces a synthetic timeout. EINTR re-enters the
  // loop, so a signal neither returns TIMEOUT early nor busy-loops.
  const bool infinite = (timeout_ns < 0);
  const int64_t caller_deadline_ns =
    infinite ? 0 : steady_now_ns() + timeout_ns;
  // 4. Block on epoll, then drain only the fds it reported ready. This is what
  // keeps the wait O(ready) instead of O(entities in the wait set). When step 3
  // already found queued work we still make one non-blocking pass, so an entity
  // whose data is sitting unread in its socket is reported in this call rather
  // than the next one. That is what the old unconditional pre-drain bought, for
  // a single syscall instead of one per entity.
  const bool poll_only = something_ready;
  {
    struct epoll_event ready_events[64];
    // A full batch means more fds may be ready than one epoll_wait reports: a
    // sweep pass follows, non-blocking, in every mode. Otherwise a batch of
    // stale fds could hide a ready guard condition or socket behind the
    // deadline check, and a wait would report only the first 64 ready fds.
    bool sweep = false;
    bool progressed_any = false;
    while (true) {
      int64_t block_ns = 0;
      if (!poll_only && !sweep) {
        block_ns = -1;
        if (!infinite) {
          const int64_t rem_ns = caller_deadline_ns - steady_now_ns();
          block_ns = (rem_ns > 0) ? rem_ns : 0;
        }
        if ((graph_gc_unwired || !unarmed.empty()) &&
          (block_ns < 0 || block_ns > 200000000))
        {
          // No doorbell wiring (registry full), or an entity epoll cannot
          // watch: never block unbounded, or its event is silently lost
          // forever. The early return is a spurious wake (OK, nothing ready)
          // that lets the next rmw_wait retry registration / re-drain.
          block_ns = 200000000;  // 200 ms
        }
      }
      int n = epoll_wait_ns(ws_data->epoll_fd, ready_events, 64, block_ns);
      if (n < 0) {
        if (errno == EINTR) {
          continue;
        }
        RMW_SET_ERROR_MSG("epoll_wait failed");
        return RMW_RET_ERROR;
      }
      if (n == 0 && !sweep) {
        break;  // Caller's deadline passed, or the poll-only pass found nothing.
      }
      // Only actual progress ends the wait: an entity the caller waits on now
      // holds data, or a guard condition fired. A wake alone is not enough. A
      // doorbell ring carries no caller work, and a datagram that drain_endpoint
      // filters out (an ignored local publication, a replayed-duplicate
      // TRANSIENT_LOCAL sample, a foreign message type, an unresolvable shm
      // descriptor) leaves the queue empty. Ending the wait on those would
      // return RMW_RET_OK with nothing ready and wake the executor for every
      // such message.
      bool progressed = false;
      bool rang = false;
      bool delivered = false;
      bool stuck = false;
      for (int e = 0; e < n; ++e) {
        const int rfd = static_cast<int32_t>(ready_events[e].data.u64);
        auto it = ws_data->armed.find(rfd);
        if (it != ws_data->armed.end() &&
          ready_events[e].data.u64 != rmw_uds::watch_id(rfd, it->second.uid))
        {
          stuck = true;  // left by a destroyed entity whose number is now another's
          continue;
        }
        if (it == ws_data->armed.end() ||
          armed_this_call.find(rfd) == armed_this_call.end())
        {
          // Not armed by this call: the entity may belong to another wait set
          // now, or may already be destroyed. Never touch it — consuming its
          // event here would steal a wakeup the owning wait set never gets
          // back, and dereferencing a destroyed entity is a use-after-free.
          // Withdraw the fd so a readable level-triggered fd cannot spin this
          // loop; a later call that waits on the entity re-arms it.
          if (it != ws_data->armed.end()) {
            ws_data->armed.erase(it);
          }
          if (epoll_ctl(ws_data->epoll_fd, EPOLL_CTL_DEL, rfd, nullptr) != 0) {
            stuck = true;
          }
          continue;  // Not progress: nothing the caller waits on changed.
        }
        const rmw_uds::ArmedEntry & entry = it->second;
        switch (entry.kind) {
          case rmw_uds::ARMED_SUBSCRIPTION: {
              auto * sub = static_cast<rmw_uds::UdsSubscription *>(entry.entity);
              drain_subscription(sub);
              const bool requested = std::find(
                event_only_subs.begin(), event_only_subs.end(), sub) == event_only_subs.end();
              std::lock_guard<std::mutex> lock(sub->queue_mutex);
              if (requested && !sub->message_queue.empty()) {
                progressed = true;
              }
              break;
            }
          case rmw_uds::ARMED_SERVICE: {
              auto * srv = static_cast<rmw_uds::UdsService *>(entry.entity);
              rmw_uds::drain_endpoint(rmw_uds::drain_target(srv));
              std::lock_guard<std::mutex> lock(srv->queue_mutex);
              if (!srv->request_queue.empty()) {
                progressed = true;
              }
              break;
            }
          case rmw_uds::ARMED_CLIENT: {
              auto * cli = static_cast<rmw_uds::UdsClient *>(entry.entity);
              rmw_uds::drain_endpoint(rmw_uds::drain_target(cli));
              std::lock_guard<std::mutex> lock(cli->queue_mutex);
              if (!cli->response_queue.empty()) {
                progressed = true;
              }
              break;
            }
          case rmw_uds::ARMED_GUARD_CONDITION: {
              // Consume the trigger here and remember it by the GC's slot in the
              // caller's array, so the output pass reports the right entry even
              // though this read already emptied the eventfd.
              auto * gc = static_cast<rmw_uds::UdsGuardCondition *>(entry.entity);
              uint64_t val;
              const ssize_t r = read(gc->eventfd_fd, &val, sizeof(val));
              if (r == static_cast<ssize_t>(sizeof(val))) {
                progressed = true;
                const auto gi = gc_index.find(gc);
                if (gi != gc_index.end()) {
                  gc_triggered[gi->second] = true;
                }
              }
              break;
            }
          case rmw_uds::ARMED_DOORBELL:
            rang = true;
            break;
          case rmw_uds::ARMED_DELIVERY: {
              // The listener enqueued for some endpoint in this context, or a
              // thread recorded a lost message. Drain the counter so a
              // level-triggered fd cannot spin this loop, and note that the
              // caller's queues need re-checking.
              uint64_t val;
              while (read(rfd, &val, sizeof(val)) ==
                static_cast<ssize_t>(sizeof(val)))
              {
              }
              delivered = true;
              break;
            }
          default:
            break;
        }
      }
      if (stuck) {
        rmw_uds::replace_epoll(ws_data, armed_this_call);
      }
      if (rang) {
        run_generation_check();  // Drains the doorbell, triggers graph GCs.
      }
      if (delivered && !progressed) {
        // The listener drains endpoints across the whole context, so the wake
        // says nothing about whether THIS caller's entities gained work. Only
        // a non-empty queue among them is progress.
        progressed = caller_queue_has_work();
      }
      if (!progressed) {
        // A drain - above, or on another thread, which then signals this
        // wait's delivery_fd - can find messages lost, and a graph change -
        // seen here, or fanned out to that fd by whoever saw it - can move a
        // match.
        progressed = caller_event_ready();
      }
      progressed_any = progressed_any || progressed;
      if (n == 64) {
        sweep = true;
        continue;  // Terminates because drained fds stop being ready.
      }
      sweep = false;
      if (poll_only) {
        break;  // Non-blocking sweep: a single pass is all it is for.
      }
      if (progressed_any) {
        break;  // Something the caller waits on became ready.
      }
      if (!infinite && steady_now_ns() >= caller_deadline_ns) {
        break;  // Doorbell-only wake at the deadline -> timeout.
      }
      if (graph_gc_unwired || !unarmed.empty()) {
        break;  // Bounded degraded wait: surface the spurious wake so the
                // caller's next rmw_wait retries registration / re-drains.
      }
      // Doorbell-only wake: re-block for the caller's remaining time.
    }
    // Fds stay registered across calls; the gate above prunes stale ones.
  }

  // 5. Set output: ready entities stay, non-ready set to NULL
  bool any_ready = false;

  if (subscriptions) {
    for (size_t i = 0; i < subscriptions->subscriber_count; ++i) {
      if (!subscriptions->subscribers[i]) {continue;}
      auto * sub = static_cast<rmw_uds::UdsSubscription *>(subscriptions->subscribers[i]);
      std::lock_guard<std::mutex> lock(sub->queue_mutex);
      if (sub->message_queue.empty()) {
        subscriptions->subscribers[i] = nullptr;
      } else {
        any_ready = true;
      }
    }
  }

  if (guard_conditions) {
    for (size_t i = 0; i < guard_conditions->guard_condition_count; ++i) {
      if (!guard_conditions->guard_conditions[i]) {continue;}
      auto * gc = static_cast<rmw_uds::UdsGuardCondition *>(
        guard_conditions->guard_conditions[i]);
      uint64_t val;
      // A polled GC: consume a trigger that landed during the bounded block.
      // An armed one that fired after epoll returned stays readable for the
      // next wait.
      if (gc_triggered[i] ||
        (gc_polled(gc) &&
        read(gc->eventfd_fd, &val, sizeof(val)) == static_cast<ssize_t>(sizeof(val))))
      {
        any_ready = true;
      } else {
        guard_conditions->guard_conditions[i] = nullptr;
      }
    }
  }

  if (services) {
    for (size_t i = 0; i < services->service_count; ++i) {
      if (!services->services[i]) {continue;}
      auto * srv = static_cast<rmw_uds::UdsService *>(services->services[i]);
      std::lock_guard<std::mutex> lock(srv->queue_mutex);
      if (srv->request_queue.empty()) {
        services->services[i] = nullptr;
      } else {
        any_ready = true;
      }
    }
  }

  if (clients) {
    for (size_t i = 0; i < clients->client_count; ++i) {
      if (!clients->clients[i]) {continue;}
      auto * cli = static_cast<rmw_uds::UdsClient *>(clients->clients[i]);
      std::lock_guard<std::mutex> lock(cli->queue_mutex);
      if (cli->response_queue.empty()) {
        clients->clients[i] = nullptr;
      } else {
        any_ready = true;
      }
    }
  }

  // Events: ready while they hold untaken status changes. An unsupported event
  // never got past *_event_init, so it cannot be here.
  if (events) {
    for (size_t i = 0; i < events->event_count; ++i) {
      const auto * ev = static_cast<const rmw_event_t *>(events->events[i]);
      if (ev && rmw_uds::event_has_unread(ev)) {
        any_ready = true;
      } else {
        events->events[i] = nullptr;
      }
    }
  }

  // Only the caller's own deadline may report a timeout. Waking up and finding
  // nothing to take is a spurious wake: report OK with every entry nulled.
  if (!any_ready && !infinite && steady_now_ns() >= caller_deadline_ns) {
    return RMW_RET_TIMEOUT;
  }

  return RMW_RET_OK;
}

}  // extern "C"
