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

#include "listener.hpp"

#include "drain.hpp"
#include "events.hpp"
#include "logging.hpp"

#include "rmw/error_handling.h"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <exception>
#include <new>
#include <mutex>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <unistd.h>

namespace rmw_uds
{

// Poke the listener out of epoll_wait so it re-reads its target map or sees a
// cleared running flag.
static void wake_listener(UdsContext * ctx)
{
  if (ctx->listener_wake_fd < 0) {
    return;
  }
  uint64_t val = 1;
  ssize_t ret = write(ctx->listener_wake_fd, &val, sizeof(val));
  (void)ret;
}

static void drain_eventfd(int fd)
{
  uint64_t val;
  while (read(fd, &val, sizeof(val)) == static_cast<ssize_t>(sizeof(val))) {
  }
}

static thread_local int t_own_delivery_fd = -1;

OwnDeliveryFd::OwnDeliveryFd(int fd)
: previous_(t_own_delivery_fd)
{
  t_own_delivery_fd = fd;
}

OwnDeliveryFd::~OwnDeliveryFd()
{
  t_own_delivery_fd = previous_;
}

void signal_delivery_fds(UdsContext * ctx)
{
  if (!ctx) {
    return;
  }
  std::lock_guard<std::mutex> lock(ctx->delivery_fds_mutex);
  uint64_t val = 1;
  for (const int delivery_fd : ctx->delivery_fds) {
    if (delivery_fd == t_own_delivery_fd) {
      continue;
    }
    ssize_t ret = write(delivery_fd, &val, sizeof(val));
    (void)ret;
  }
}

// A matched callback listed while the registry was full has no doorbell to
// watch (doorbell_watch_wanted). Retried after every listener pass - at most
// once a second while the registry stays full, since a failed registry_add
// scans for stale slots, and the loop then wakes on its own within the second
// (listener_loop) - and immediately once a wait has registered the doorbell,
// which wakes this thread. The watch is made under listener_mutex only while a
// matched callback is still listed, so a concurrent clear, which unlists under
// the same mutex before it unwatches, cannot be undone here; then the matched
// events are recomputed for whatever the deaf window missed.
static void retry_doorbell_watch(
  UdsContext * ctx, std::chrono::steady_clock::time_point & last_try)
{
  if (!ctx->doorbell_watch_wanted.load(std::memory_order_acquire) || ctx->doorbell_fd < 0) {
    return;
  }
  const auto now = std::chrono::steady_clock::now();
  if (!ctx->doorbell_registered.load(std::memory_order_acquire) &&
    now - last_try < std::chrono::seconds(1))
  {
    return;
  }
  last_try = now;
  if (!ensure_doorbell_registered(ctx)) {
    return;
  }
  std::lock_guard<std::mutex> lock(ctx->listener_mutex);
  ctx->doorbell_watch_wanted.store(false, std::memory_order_relaxed);
  if (ctx->graph_events.empty() || ctx->listener_targets.count(ctx->doorbell_fd) != 0) {
    return;
  }
  struct epoll_event ev;
  std::memset(&ev, 0, sizeof(ev));
  ev.events = EPOLLIN;
  ev.data.fd = ctx->doorbell_fd;
  if (epoll_ctl(ctx->listener_epoll_fd, EPOLL_CTL_ADD, ctx->doorbell_fd, &ev) != 0 &&
    errno != EEXIST)
  {
    ctx->doorbell_watch_wanted.store(true, std::memory_order_relaxed);  // the next pass retries
    return;
  }
  try {
    ctx->listener_targets[ctx->doorbell_fd] = ArmedEntry{ARMED_DOORBELL, nullptr, 0};
  } catch (const std::bad_alloc &) {
    // Not on the listener thread, where it would std::terminate: unwatch and
    // let the next pass retry.
    (void)epoll_ctl(ctx->listener_epoll_fd, EPOLL_CTL_DEL, ctx->doorbell_fd, nullptr);
    ctx->doorbell_watch_wanted.store(true, std::memory_order_relaxed);
    return;
  }
  notify_graph_events(ctx);
}

static void listener_loop(UdsContext * ctx)
{
  struct epoll_event ready[16];
  std::chrono::steady_clock::time_point last_doorbell_try{};
  while (ctx->listener_running.load(std::memory_order_acquire)) {
    // Event-driven: no timeout, except while a matched callback waits for a
    // doorbell the full registry had no slot for. Then the loop also wakes
    // within the second to retry, as rmw_wait bounds its block while its own
    // doorbell is unregistered - a degraded state, polled until a slot frees.
    const int timeout_ms = ctx->doorbell_watch_wanted.load(std::memory_order_acquire) ? 1000 : -1;
    const int n = epoll_wait(ctx->listener_epoll_fd, ready, 16, timeout_ms);
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      // Nothing can be recovered here and spinning on a broken epoll would
      // burn a core, so the thread leaves. Endpoints stay usable through
      // rmw_wait; only callback-driven delivery stops.
      RMW_UDS_LOG_ERROR(
        "listener epoll_wait failed: %s (errno=%d) — callback delivery stopped",
        std::strerror(errno), errno);
      return;
    }
    for (int i = 0; i < n; ++i) {
      const int fd = ready[i].data.fd;
      if (fd == ctx->listener_wake_fd) {
        drain_eventfd(fd);
        // Watch-list change or stop - the loop condition re-checks - or a
        // graph change another thread saw (listener_graph_changed), so
        // recompute the matched events; one generation compare each if not.
        if (ctx->listener_running.load(std::memory_order_acquire)) {
          std::lock_guard<std::mutex> lock(ctx->listener_mutex);
          notify_graph_events(ctx);
        }
        continue;
      }

      // Held across the drain: listener_unwatch() takes this mutex, so a
      // thread destroying an endpoint blocks here until the drain - and the
      // callback it fires - has returned.
      std::lock_guard<std::mutex> lock(ctx->listener_mutex);
      auto it = ctx->listener_targets.find(fd);
      if (it == ctx->listener_targets.end()) {
        continue;  // Unwatched between the wake and this lookup.
      }
      size_t enqueued = 0;
      const ArmedEntry & entry = it->second;
      switch (entry.kind) {
        case ARMED_SUBSCRIPTION:
          enqueued = drain_endpoint(
            drain_target(static_cast<UdsSubscription *>(entry.entity)));
          break;
        case ARMED_SERVICE:
          enqueued = drain_endpoint(
            drain_target(static_cast<UdsService *>(entry.entity)));
          break;
        case ARMED_CLIENT:
          enqueued = drain_endpoint(
            drain_target(static_cast<UdsClient *>(entry.entity)));
          break;
        case ARMED_DOORBELL: {
            // Watched while matched callbacks exist: a registry mutation
            // somewhere. The rmw_waits read this socket too, so if this drain
            // is what sees the generation move it fans the change out to them,
            // exactly as rmw_wait does: the graph guard conditions, and every
            // delivery_fd below.
            uint8_t buf[16];
            while (recv(fd, buf, sizeof(buf), MSG_DONTWAIT) > 0) {
            }
            if (observe_generation(ctx)) {
              trigger_graph_gcs(ctx);
              enqueued = 1;
            }
            notify_graph_events(ctx);
            break;
          }
        default:
          break;
      }

      // Signal strictly AFTER the enqueue, and signal EVERY live wait set. An
      // rmw_wait drains its own delivery fd strictly BEFORE checking its
      // queues, so this datagram either lands in that queue check or leaves
      // the level-triggered eventfd readable for its epoll — a wait cannot
      // block on a socket this thread already emptied. Same ordering pair as
      // ring_doorbells. One fd per wait set rather than one shared fd, since
      // a read drains the whole counter and would otherwise let the first wait
      // set to wake consume a credit another one needed.
      if (enqueued > 0) {
        signal_delivery_fds(ctx);
      }
    }
    // After the ready fds - so after the wake fd is drained: a retry flag set
    // and woken for before the drain is seen here, and one set after it
    // leaves the wake fd readable for the next pass. Checking first and
    // draining after would consume a wake whose flag the check missed.
    retry_doorbell_watch(ctx, last_doorbell_try);
  }
}

static void listener_release_fds(UdsContext * ctx)
{
  if (ctx->listener_wake_fd >= 0) {
    std::lock_guard<std::mutex> lock(ctx->delivery_fds_mutex);  // see listener_graph_changed
    close(ctx->listener_wake_fd);
    ctx->listener_wake_fd = -1;
  }
  if (ctx->listener_epoll_fd >= 0) {
    close(ctx->listener_epoll_fd);
    ctx->listener_epoll_fd = -1;
  }
}

// Create the epoll instance and the wake eventfd, then start the thread.
// Called with listener_mutex held. The delivery eventfds are not created here:
// they belong to the wait sets and already exist by the time a callback is
// registered.
static rmw_ret_t listener_start(UdsContext * ctx)
{
  ctx->listener_epoll_fd = epoll_create1(EPOLL_CLOEXEC);
  if (ctx->listener_epoll_fd < 0) {
    RMW_SET_ERROR_MSG("failed to create listener epoll");
    return RMW_RET_ERROR;
  }
  {
    std::lock_guard<std::mutex> lock(ctx->delivery_fds_mutex);  // see listener_graph_changed
    ctx->listener_wake_fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
  }
  if (ctx->listener_wake_fd < 0) {
    listener_release_fds(ctx);
    RMW_SET_ERROR_MSG("failed to create listener eventfd");
    return RMW_RET_ERROR;
  }

  struct epoll_event ev;
  std::memset(&ev, 0, sizeof(ev));
  ev.events = EPOLLIN;
  ev.data.fd = ctx->listener_wake_fd;
  if (epoll_ctl(ctx->listener_epoll_fd, EPOLL_CTL_ADD, ctx->listener_wake_fd, &ev) != 0) {
    listener_release_fds(ctx);
    RMW_SET_ERROR_MSG("failed to watch the listener wake eventfd");
    return RMW_RET_ERROR;
  }

  // The flag has to be set before the thread exists, or the loop condition
  // can read false and the thread exits immediately - so it is cleared again
  // if the construction throws. std::thread throws std::system_error when the
  // process is out of threads and std::bad_alloc when it is out of memory, and
  // this runs under an extern "C" entry point where an escaping exception is
  // undefined behavior.
  ctx->listener_pid = getpid();
  ctx->listener_running.store(true, std::memory_order_release);
  try {
    ctx->listener_thread = std::thread(listener_loop, ctx);
  } catch (const std::exception & e) {
    ctx->listener_running.store(false, std::memory_order_release);
    listener_release_fds(ctx);
    RMW_UDS_LOG_ERROR("failed to start the listener thread: %s", e.what());
    RMW_SET_ERROR_MSG("failed to start the listener thread");
    return RMW_RET_ERROR;
  }
  return RMW_RET_OK;
}

bool listener_is_inherited(const UdsContext * ctx)
{
  return ctx->listener_running.load(std::memory_order_acquire) && ctx->listener_pid != getpid();
}

rmw_ret_t set_callback_without_listener(rmw_event_callback_t callback)
{
  if (!callback) {
    return RMW_RET_OK;
  }
  RMW_SET_ERROR_MSG("a fork()ed child needs a context of its own to set callbacks");
  return RMW_RET_ERROR;
}

rmw_ret_t listener_set_callback(
  UdsContext * ctx, const DrainTarget & t, uint8_t kind, void * entity,
  uint64_t uid, rmw_event_callback_t callback, const void * user_data)
{
  if (listener_is_inherited(ctx)) {
    return set_callback_without_listener(callback);
  }
  // rmw.h requires these setters to be thread-safe; see
  // listener_registration_mutex for the race this closes.
  std::lock_guard<std::recursive_mutex> registration(ctx->listener_registration_mutex);
  // The backlog includes what is still in the socket, so queue that first -
  // silently, as no callback is set yet. Only setters write *t.callback, and
  // registration excludes them.
  if (callback && !*t.callback) {
    try {
      if (drain_endpoint(t) > 0) {
        signal_delivery_fds(ctx);  // a wait may be blocked on the emptied socket
      }
    } catch (const std::bad_alloc &) {
      signal_delivery_fds(ctx);  // it may have queued some before it failed
      RMW_SET_ERROR_MSG("out of memory reading the messages already received");
      return RMW_RET_BAD_ALLOC;
    }
  }
  {
    std::lock_guard<std::recursive_mutex> lock(*t.callback_mutex);
    // Flush the backlog only when a callback is taking over from none. rclcpp
    // sets the callback twice in a row on purpose - a stack temporary, then
    // its permanent storage (subscription_base.hpp) - and paying the same
    // backlog out twice hands the executor two events per queued message.
    const bool taking_over = !*t.callback;
    *t.callback = callback;
    *t.callback_user_data = user_data;

    if (callback && taking_over) {
      size_t backlog = 0;
      {
        // With no drain mid-loop, so each one either has all its entries
        // counted here, and sees the flush, or starts after it.
        std::lock_guard<std::mutex> drain_lock(*t.drain_mutex);
        ++*t.callback_flushes;
        std::lock_guard<std::mutex> qlock(*t.queue_mutex);
        backlog = t.queue->size();
      }
      // Fired with queue_mutex released. A callback is user code: holding the
      // queue lock across it means a callback that calls rmw_take on its own
      // endpoint deadlocks against itself. drain_endpoint() notifies the same
      // way.
      if (backlog > 0) {
        callback(user_data, backlog);
      }
    }
  }

  // Hand the socket to the listener, or take it back. Deliberately outside
  // callback_mutex: the listener holds listener_mutex across a drain and takes
  // callback_mutex inside it, so acquiring them in the other order here would
  // deadlock against a drain already in flight.
  //
  // The flush above covered what had arrived by then; the watch below covers
  // the socket, which epoll reports level-triggered, so datagrams that arrived
  // between the two are delivered rather than dropped or double-reported.
  if (!callback) {
    // Another callback on a subscription may still need the socket drained.
    if (!(kind == ARMED_SUBSCRIPTION &&
      subscription_needs_listener(static_cast<UdsSubscription *>(entity))))
    {
      listener_unwatch(ctx, t.fd);
    }
    return RMW_RET_OK;
  }
  const rmw_ret_t ret = listener_watch(ctx, t.fd, kind, entity, uid);
  if (ret != RMW_RET_OK) {
    // A failure has to mean the callback is not set. Leaving it installed
    // behind an error is the worst of both: the caller is told the
    // registration failed and still gets fired at.
    std::lock_guard<std::recursive_mutex> lock(*t.callback_mutex);
    *t.callback = nullptr;
    *t.callback_user_data = nullptr;
  }
  return ret;
}

void listener_graph_changed(UdsContext * ctx)
{
  if (!ctx || ctx->matched_events.load(std::memory_order_acquire) == 0) {
    return;
  }
  signal_delivery_fds(ctx);
  // Not under listener_mutex, which the listener holds across a whole drain:
  // an rmw_wait that saw the change must not stall behind one. The wake fd is
  // replaced and closed under delivery_fds_mutex too, so that is enough here.
  // A listener with no matched callback recomputes an empty list.
  std::lock_guard<std::mutex> lock(ctx->delivery_fds_mutex);
  if (ctx->listener_wake_fd >= 0) {
    uint64_t val = 1;
    ssize_t ret = write(ctx->listener_wake_fd, &val, sizeof(val));
    (void)ret;
  }
}

void listener_add_delivery_fd(UdsContext * ctx, int fd)
{
  if (!ctx || fd < 0) {
    return;
  }
  std::lock_guard<std::mutex> lock(ctx->delivery_fds_mutex);
  ctx->delivery_fds.push_back(fd);
}

void listener_remove_delivery_fd(UdsContext * ctx, int fd)
{
  if (!ctx || fd < 0) {
    return;
  }
  std::lock_guard<std::mutex> lock(ctx->delivery_fds_mutex);
  auto & fds = ctx->delivery_fds;
  fds.erase(std::remove(fds.begin(), fds.end(), fd), fds.end());
}

rmw_ret_t listener_watch(
  UdsContext * ctx, int fd, uint8_t kind, void * entity, uint64_t uid)
{
  if (!ctx || fd < 0) {
    return RMW_RET_INVALID_ARGUMENT;
  }
  std::lock_guard<std::mutex> lock(ctx->listener_mutex);
  // Both read under the mutex. A context past rmw_shutdown has already joined
  // its thread, and restarting it for an endpoint on its way out would leak
  // the thread. Reading is_shutdown before taking the mutex - and without
  // listener_stopping beside it - let a registration slip into the window
  // where listener_stop has released the mutex but not yet joined, and
  // listener_start there either terminates the process or loses the stop's
  // wake-up forever. See UdsContext::listener_stopping.
  if (ctx->is_shutdown.load(std::memory_order_acquire) || ctx->listener_stopping) {
    return RMW_RET_OK;
  }

  if (!ctx->listener_running.load(std::memory_order_relaxed)) {
    const rmw_ret_t ret = listener_start(ctx);
    if (ret != RMW_RET_OK) {
      return ret;
    }
  }

  struct epoll_event ev;
  std::memset(&ev, 0, sizeof(ev));
  ev.events = EPOLLIN;
  ev.data.fd = fd;
  // EEXIST means this fd is already watched, which happens when a callback is
  // re-registered on the same endpoint; the map entry below is still refreshed.
  if (epoll_ctl(ctx->listener_epoll_fd, EPOLL_CTL_ADD, fd, &ev) != 0 &&
    errno != EEXIST)
  {
    RMW_UDS_LOG_ERROR(
      "listener epoll_ctl ADD failed for fd %d: %s (errno=%d) — this endpoint "
      "delivers only while a thread is inside rmw_wait",
      fd, std::strerror(errno), errno);
    RMW_SET_ERROR_MSG("failed to watch the endpoint socket on the listener");
    return RMW_RET_ERROR;
  }
  try {
    ctx->listener_targets[fd] = ArmedEntry{kind, entity, uid};
  } catch (const std::bad_alloc &) {
    (void)epoll_ctl(ctx->listener_epoll_fd, EPOLL_CTL_DEL, fd, nullptr);
    RMW_SET_ERROR_MSG("out of memory watching the endpoint socket on the listener");
    return RMW_RET_BAD_ALLOC;
  }

  // The socket may already hold datagrams that arrived before the callback was
  // registered. epoll is level-triggered, so the wake alone makes the listener
  // notice them.
  wake_listener(ctx);
  return RMW_RET_OK;
}

rmw_ret_t listener_ensure_running(UdsContext * ctx)
{
  std::lock_guard<std::mutex> lock(ctx->listener_mutex);
  // The same shutdown guard as listener_watch.
  if (ctx->is_shutdown.load(std::memory_order_acquire) || ctx->listener_stopping ||
    ctx->listener_running.load(std::memory_order_relaxed))
  {
    return RMW_RET_OK;
  }
  return listener_start(ctx);
}

void listener_unwatch(UdsContext * ctx, int fd)
{
  if (!ctx || fd < 0 || listener_is_inherited(ctx)) {
    return;
  }
  std::lock_guard<std::mutex> lock(ctx->listener_mutex);
  if (ctx->listener_targets.erase(fd) == 0) {
    return;
  }
  if (ctx->listener_epoll_fd >= 0) {
    (void)epoll_ctl(ctx->listener_epoll_fd, EPOLL_CTL_DEL, fd, nullptr);
  }
}

void listener_stop(UdsContext * ctx)
{
  // A fork()ed child has only the listener it started itself, and a thread it does not
  // have may hold listener_mutex.
  const pid_t self = getpid();
  if (!ctx || (ctx->pid != self && ctx->listener_pid != self)) {
    return;
  }
  // Clear the flag and wake the thread before joining: it blocks in
  // epoll_wait with no timeout, so nothing else would end the wait.
  {
    std::lock_guard<std::mutex> lock(ctx->listener_mutex);
    if (!ctx->listener_running.load(std::memory_order_relaxed) &&
      !ctx->listener_thread.joinable())
    {
      return;
    }
    // Closes the window below against a concurrent listener_watch.
    ctx->listener_stopping = true;
    ctx->listener_running.store(false, std::memory_order_release);
    wake_listener(ctx);
  }

  // Joined outside the mutex: the thread takes it around every drain.
  if (ctx->listener_thread.joinable()) {
    ctx->listener_thread.join();
  }

  std::lock_guard<std::mutex> lock(ctx->listener_mutex);
  ctx->listener_targets.clear();
  // delivery_fds are the wait sets' own fds, closed by rmw_destroy_wait_set.
  listener_release_fds(ctx);
  ctx->listener_stopping = false;
}

}  // namespace rmw_uds
