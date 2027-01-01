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

#include "transport.hpp"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <mutex>

#include <dirent.h>
#include <fcntl.h>
#include <linux/sockios.h>
#include <sys/ioctl.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>

#include "logging.hpp"
#include "process.hpp"
#include "serialization.hpp"

namespace rmw_uds
{

static constexpr int SEND_BUF_SIZE = 48 * 1024 * 1024;  // 48 MB

// How much a context may leave unread before send_to() stops renewing its
// budget: the kernel charges these datagrams to this process's memory limit.
// More than one stopped subscription can hold at the usual queue length (512
// datagrams of at most 70 KB), so a single one never silences the others.
// shortcut: a stopped node can, with several subscriptions to messages of tens of
// KB; count per peer, and drop only what goes to that one, when that happens.
static constexpr int64_t MAX_UNREAD_BYTES = 40 * 1024 * 1024;

static long read_proc_int(const char * path)
{
  FILE * f = std::fopen(path, "r");
  if (!f) {
    return -1;
  }
  long v = -1;
  if (std::fscanf(f, "%ld", &v) != 1) {
    v = -1;
  }
  std::fclose(f);
  return v;
}

static constexpr char SOCKET_ROOT[] = "/tmp/ros2_uds";

// Open the directory /tmp/ros2_uds/<domain>, given by its last component. Both
// levels belong to whoever ran first, who can swap either for a symlink at any
// time: by path, a process running as root would then create and delete files
// in a directory of that user's choice. So neither level may be a symlink, and
// callers work relative to the descriptor. Returns -1, with errno set, if there
// is no such directory.
static int open_socket_dir(const std::string & domain, bool create = false)
{
  constexpr int flags = O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC;
  if (create) {
    mkdir(SOCKET_ROOT, 0777);
  }
  const int root = open(SOCKET_ROOT, flags);
  if (root < 0) {
    return -1;
  }
  if (create) {
    mkdirat(root, domain.c_str(), 0777);
  }
  const int dir = openat(root, domain.c_str(), flags);
  const int err = errno;
  close(root);
  errno = err;
  return dir;
}

bool ensure_socket_dir(size_t domain_id)
{
  const int dir = open_socket_dir(std::to_string(domain_id), true);
  if (dir < 0) {
    return false;
  }
  close(dir);
  return true;
}

int create_bound_socket(const std::string & path)
{
  int fd = socket(AF_UNIX, SOCK_DGRAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
  if (fd < 0) {
    const int error = errno;
    RMW_UDS_LOG_ERROR(
      "socket(AF_UNIX, SOCK_DGRAM) failed: %s (errno=%d) — out of file descriptors?",
      std::strerror(error), error);
    errno = error;
    return -1;
  }

  // path is /tmp/ros2_uds/<domain>/<name>. bind() takes no directory
  // descriptor, so it goes through /proc: see open_socket_dir.
  const size_t slash = path.rfind('/');
  const char * name = path.c_str() + slash + 1;
  const int dir = open_socket_dir(path.substr(sizeof(SOCKET_ROOT), slash - sizeof(SOCKET_ROOT)));
  int bound = -1;
  if (dir >= 0) {
    unlinkat(dir, name, 0);  // Remove stale socket file

    struct sockaddr_un addr;
    std::memset(&addr, 0, sizeof(addr));
    addr.sun_family = AF_UNIX;
    std::snprintf(addr.sun_path, sizeof(addr.sun_path), "/proc/self/fd/%d/%s", dir, name);
    bound = bind(fd, reinterpret_cast<struct sockaddr *>(&addr), sizeof(addr));
  }
  const int error = errno;
  if (bound != 0) {
    RMW_UDS_LOG_ERROR(
      "bind('%s') failed: %s (errno=%d)",
      path.c_str(), std::strerror(error), error);
  }
  if (dir >= 0) {
    close(dir);
  }
  if (bound != 0) {
    close(fd);
    errno = error;
    return -1;
  }

  return fd;
}

int create_send_socket()
{
  int fd = socket(AF_UNIX, SOCK_DGRAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
  if (fd < 0) {
    RMW_UDS_LOG_ERROR_THROTTLE(
      5000, "send socket(AF_UNIX, SOCK_DGRAM) failed: %s (errno=%d)",
      std::strerror(errno), errno);
    return -1;
  }

  int buf = SEND_BUF_SIZE;
  if (setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &buf, sizeof(buf)) != 0) {
    RMW_UDS_LOG_WARN(
      "setsockopt(SO_SNDBUF=%d) failed: %s — send buffer left at kernel default",
      SEND_BUF_SIZE, std::strerror(errno));
  }

  return fd;
}

static int unread_bytes(int fd)
{
  int bytes = 0;
  (void)ioctl(fd, SIOCOUTQ, &bytes);
  return bytes;
}

// After an EAGAIN: if our own budget is spent, renew it with another socket.
// Returns the bytes still unread when it is spent but too much is unread (or no
// descriptor is left) to renew it, else 0: then a second try either succeeds or
// means that the peer's own queue is full.
static int64_t renew_spent_budget(SendSocket & socket)
{
  std::lock_guard<std::mutex> lock(socket.mutex);
  int budget = 0;
  socklen_t len = sizeof(budget);
  int64_t unread = unread_bytes(socket.fd);
  if (getsockopt(socket.fd, SOL_SOCKET, SO_SNDBUF, &budget, &len) != 0 || unread < budget) {
    return 0;
  }
  // Close the sockets that were read empty, add up the others, and find one that
  // is half free: a new socket each time could leave one descriptor open per
  // unread datagram.
  int next = -1;
  auto drained = [&](int fd) {
      const int bytes = unread_bytes(fd);
      unread += bytes;
      if (bytes == 0) {
        close(fd);
      } else if (bytes <= budget / 2) {
        next = fd;
      }
      return bytes == 0;
    };
  auto & replaced = socket.replaced;
  replaced.erase(std::remove_if(replaced.begin(), replaced.end(), drained), replaced.end());
  if (unread > MAX_UNREAD_BYTES) {
    return unread;
  }
  if (next >= 0) {
    replaced.erase(std::find(replaced.begin(), replaced.end(), next));
  } else {
    next = create_send_socket();
  }
  const int spent = fcntl(socket.fd, F_DUPFD_CLOEXEC, 0);
  // dup3 swaps the socket under the descriptor, which other threads may be using.
  const bool renewed = spent >= 0 && next >= 0 && dup3(next, socket.fd, O_CLOEXEC) >= 0;
  if (next >= 0) {
    close(next);
  }
  if (renewed) {
    replaced.push_back(spent);
  } else if (spent >= 0) {
    close(spent);
  }
  return renewed ? 0 : unread;
}

std::string make_peer_label(
  const char * node_namespace, const char * node_name, const char * topic)
{
  std::string out = "node '";
  // ROS fully-qualified node name: namespace + '/' + name, with a "/" (root)
  // namespace collapsing so we emit "/name" rather than "//name".
  if (node_namespace && node_namespace[0] && std::strcmp(node_namespace, "/") != 0) {
    out += node_namespace;
  }
  out += '/';
  out += (node_name && node_name[0]) ? node_name : "<unknown>";
  out += '\'';
  if (topic && topic[0]) {
    out += " on topic '";
    out += topic;
    out += '\'';
  }
  return out;
}

SendResult send_to(
  SendSocket & socket,
  const std::string & dest_path,
  const WireHeader & header,
  const uint8_t * payload,
  size_t payload_size,
  const char * peer_label)
{
  struct sockaddr_un addr;
  std::memset(&addr, 0, sizeof(addr));
  addr.sun_family = AF_UNIX;
  std::strncpy(addr.sun_path, dest_path.c_str(), sizeof(addr.sun_path) - 1);

  struct iovec iov[2];
  iov[0].iov_base = const_cast<WireHeader *>(&header);
  iov[0].iov_len = sizeof(WireHeader);
  iov[1].iov_base = const_cast<uint8_t *>(payload);
  iov[1].iov_len = payload_size;

  struct msghdr msg;
  std::memset(&msg, 0, sizeof(msg));
  msg.msg_name = &addr;
  msg.msg_namelen = sizeof(addr);
  msg.msg_iov = iov;
  msg.msg_iovlen = (payload_size > 0) ? 2 : 1;

  ssize_t sent = sendmsg(socket.fd, &msg, MSG_DONTWAIT | MSG_NOSIGNAL);
  int64_t unread = 0;
  if (sent < 0 && errno == EAGAIN) {
    unread = renew_spent_budget(socket);
    sent = sendmsg(socket.fd, &msg, MSG_DONTWAIT | MSG_NOSIGNAL);
  }
  if (sent >= 0) {
    return SendResult::Ok;
  }

  // Classify the failure. Hot path — every category is throttled so a
  // persistently-failing peer can't drown the log. `peer_label` (when the
  // caller supplies one) names the offending subscriber; the destination
  // path also encodes its prefix+pid (see make_socket_path).
  int err = errno;
  // From about 4 MB up most kernels cannot allocate a datagram, whatever the send buffer
  // allows. Such a message is only sent through a socket when /dev/shm is full.
  if (err == ENOBUFS && payload_size >= SHM_PAYLOAD_THRESHOLD) {
    err = EMSGSIZE;
  }
  const size_t total = sizeof(WireHeader) + payload_size;
  SendResult result = SendResult::SoftDrop;
  switch (err) {
    case EMSGSIZE:
      // Message exceeds the kernel's per-datagram cap (the send buffer size).
      // This is a configuration-level problem, not transient backpressure —
      // log every 5s with full size context.
      RMW_UDS_LOG_ERROR_THROTTLE(
        5000,
        "UDS send to '%s' failed: message too big for a socket (%zu bytes incl. "
        "header). Messages of this size go through /dev/shm: make room there.",
        dest_path.c_str(), total);
      result = SendResult::ConfigError;
      break;
    case EAGAIN:
#if defined(EWOULDBLOCK) && EWOULDBLOCK != EAGAIN
    case EWOULDBLOCK:
#endif
      // The byte count is the dropped datagram's size, not a fill level - and
      // for a payload routed through shm the datagram is only its descriptor.
      if (unread > 0) {
        RMW_UDS_LOG_WARN_THROTTLE(
          1000,
          "UDS send to %s (socket '%s') dropped a %zu-byte datagram: %lld bytes sent by "
          "this process are still unread, so it can send nothing more. A peer has "
          "stopped reading, perhaps this one.",
          peer_label ? peer_label : "peer", dest_path.c_str(), total,
          static_cast<long long>(unread));
      } else {
        // The classic "slow subscriber" symptom: it does not call rmw_take
        // often enough to drain its socket.
        RMW_UDS_LOG_WARN_THROTTLE(
          1000,
          "UDS send to %s (socket '%s') dropped a %zu-byte datagram: its receive queue is "
          "full (net.unix.max_dgram_qlen=%ld datagrams). It reads too slowly.",
          peer_label ? peer_label : "peer", dest_path.c_str(), total,
          read_proc_int("/proc/sys/net/unix/max_dgram_qlen"));
      }
      break;
    case ENOENT:
    case ECONNREFUSED:
      // Peer's socket file is gone (ENOENT) or unbound (ECONNREFUSED).
      // Happens routinely during graceful shutdown — the publisher's
      // cached subscriber list lags one graph-generation behind reality.
      // Demote to debug to avoid scaring users at every node teardown.
      RMW_UDS_LOG_DEBUG(
        "UDS send to '%s' skipped: peer gone (%s) — likely subscriber teardown",
        dest_path.c_str(), std::strerror(err));
      break;
    default:
      RMW_UDS_LOG_WARN_THROTTLE(
        1000,
        "UDS send to '%s' failed: %s (errno=%d, %zu bytes)",
        dest_path.c_str(), std::strerror(err), err, total);
      break;
  }
  return result;
}

bool recv_from(
  int socket_fd,
  WireHeader & header_out,
  std::vector<uint8_t> & payload_out)
{
  // Peek to get message size
  // Use a fixed buffer approach: header + payload up to recv buffer
  static thread_local std::vector<uint8_t> recv_buf(256 * 1024);  // 256KB initial

  // Junk datagrams (zero-length, runt) are consumed and skipped here rather
  // than returned as false: every drain loop stops on the first false, so
  // ending the call on consumed junk would strand real messages queued behind
  // it until the next wake. False means the socket is genuinely empty.
  while (true) {
    ssize_t n = recv(socket_fd, recv_buf.data(), recv_buf.size(),
      MSG_DONTWAIT | MSG_PEEK | MSG_TRUNC);

    if (n < 0) {
      // EAGAIN is the steady-state "nothing to read" case driven by wait()
      // loops; staying silent is intentional. Anything else (EBADF, EINVAL,
      // EINTR-after-shutdown) is worth surfacing.
      if (errno != EAGAIN && errno != EWOULDBLOCK) {
        RMW_UDS_LOG_WARN_THROTTLE(
          1000,
          "UDS recv (peek) failed: %s (errno=%d)",
          std::strerror(errno), errno);
      }
      return false;
    }

    // Resize if needed
    if (static_cast<size_t>(n) > recv_buf.size()) {
      recv_buf.resize(static_cast<size_t>(n));
    }

    // Actually receive the message. Concurrent drains of the same fd race the
    // peek, so only this recv decides what was dequeued: a zero-length
    // datagram peeked above may be gone by now with a real message at the
    // head, which is why the n == 0 case is handled after the consume — a
    // blind fixed-size discard here could destroy that real message.
    n = recv(socket_fd, recv_buf.data(), recv_buf.size(), MSG_DONTWAIT | MSG_TRUNC);
    if (n < 0) {
      if (errno != EAGAIN && errno != EWOULDBLOCK) {
        RMW_UDS_LOG_WARN_THROTTLE(
          1000, "UDS recv failed: %s (errno=%d)",
          std::strerror(errno), errno);
      }
      return false;
    }
    if (static_cast<size_t>(n) > recv_buf.size()) {
      // A datagram larger than the buffer raced in behind a smaller peek; the
      // kernel discarded its tail, so the prefix must not be delivered as a
      // complete message.
      RMW_UDS_LOG_WARN_THROTTLE(
        5000,
        "UDS recv: datagram truncated (%zd > %zu bytes) — dropped",
        n, recv_buf.size());
      continue;
    }
    if (n == 0) {
      // A zero-length datagram carries no WireHeader, so it is not a message.
      // It was consumed just above: leaving it queued would keep the socket
      // permanently readable, which spins every wait that polls this fd.
      RMW_UDS_LOG_WARN_THROTTLE(5000, "UDS recv: zero-length datagram — dropped");
      continue;
    }
    if (n < static_cast<ssize_t>(sizeof(WireHeader))) {
      RMW_UDS_LOG_WARN_THROTTLE(
        5000,
        "UDS recv: runt datagram (%zd bytes, expected >= %zu) — dropped",
        n, sizeof(WireHeader));
      continue;
    }

    std::memcpy(&header_out, recv_buf.data(), sizeof(WireHeader));

    const size_t payload_len = static_cast<size_t>(n) - sizeof(WireHeader);
    if (payload_len < header_out.payload_size) {
      // Not whole, so not a message. Its publisher's next one shows the gap.
      RMW_UDS_LOG_WARN_THROTTLE(
        5000,
        "UDS recv: payload size mismatch (got %zu, header says %u) — dropped",
        payload_len, header_out.payload_size);
      continue;
    }

    payload_out.assign(
      recv_buf.data() + sizeof(WireHeader),
      recv_buf.data() + sizeof(WireHeader) + header_out.payload_size);

    return true;
  }
}

OutboundPayload shm_prepare_send(
  ShmRingWriter & ring,
  std::mutex & mtx,
  size_t domain_id,
  const uint8_t * payload,
  size_t payload_size,
  WireHeader & hdr,
  ShmPayloadDescriptor & desc)
{
  OutboundPayload out{payload, payload_size};
  if (payload_size < SHM_PAYLOAD_THRESHOLD) {
    return out;
  }
  std::lock_guard<std::mutex> lock(mtx);
  if (shm_stage_payload(ring, domain_id, payload, payload_size, desc)) {
    hdr.msg_type |= SHM_PAYLOAD_FLAG;
    hdr.payload_size = static_cast<uint32_t>(sizeof(desc));
    out.data = reinterpret_cast<const uint8_t *>(&desc);
    out.size = sizeof(desc);
  }
  return out;
}

bool shm_serialize_prepare_send(
  ShmRingWriter & ring,
  std::mutex & mtx,
  size_t domain_id,
  const void * ros_message,
  const message_type_support_callbacks_t * callbacks,
  WireHeader & hdr,
  ShmPayloadDescriptor & desc,
  std::vector<uint8_t> & payload,
  OutboundPayload & wire)
{
  size_t est = 0;
  if (!serialized_size(ros_message, callbacks, est)) {
    return false;  // the size walk already rejected the message
  }

  if (est >= SHM_PAYLOAD_THRESHOLD) {
    // Serialize straight into the reserved ring record: one write pass, no
    // heap payload, no staging copy. The mutex covers reserve..commit — the
    // serializer writes into the ring, so this hold is the staging work.
    std::lock_guard<std::mutex> lock(mtx);
    uint8_t * dst = shm_stage_reserve(ring, domain_id, est);
    if (dst) {
      size_t actual = 0;
      if (serialize_into(ros_message, callbacks, dst, est, actual) &&
        shm_stage_commit(ring, actual, desc))
      {
        hdr.msg_type |= SHM_PAYLOAD_FLAG;
        hdr.payload_size = static_cast<uint32_t>(sizeof(desc));
        wire = {reinterpret_cast<const uint8_t *>(&desc), sizeof(desc)};
        return true;
      }
      // Never publish a half-written record; fall through to the inline
      // path, which re-serializes into `payload` and fails there too if the
      // message itself is broken.
      shm_stage_abort(ring);
    }
    // dst == nullptr: shared memory unavailable — inline fallback below,
    // where an over-cap datagram surfaces EMSGSIZE at send, as before.
  }

  // Inline path (small payload, or shm fallback). resize + serialize_into
  // keeps this to the single size walk already done above. The resize is
  // contained like serialize()'s: bad_alloc/length_error (e.g. a huge est
  // after a refused reservation) must not cross the extern "C" boundary.
  try {
    payload.resize(est);
  } catch (const std::exception &) {
    return false;
  }
  size_t actual = 0;
  if (!serialize_into(ros_message, callbacks, payload.data(), est, actual)) {
    return false;
  }
  payload.resize(actual);
  hdr.payload_size = static_cast<uint32_t>(actual);
  wire = {payload.data(), actual};
  return true;
}

bool shm_resolve_incoming(
  ShmReaderCache & cache,
  size_t domain_id,
  WireHeader & hdr,
  std::vector<uint8_t> & payload)
{
  if (!(hdr.msg_type & SHM_PAYLOAD_FLAG)) {
    return true;  // inline payload — nothing to resolve
  }
  // A failed fetch (sender gone or ring lapped) means drop the datagram, the
  // same outcome a socket-buffer overflow produces on the inline path.
  if (!shm_fetch_payload(cache, domain_id, payload)) {
    return false;
  }
  hdr.msg_type &= ~SHM_PAYLOAD_FLAG;
  hdr.payload_size = static_cast<uint32_t>(payload.size());
  return true;
}

std::string make_socket_path(size_t domain_id, const char * prefix)
{
  // Use PID + a globally unique counter to avoid path collisions.
  // The counter persists across the process lifetime and is unique per-process.
  // Combined with PID, this guarantees uniqueness even across process restarts
  // (different PID) and within a single process (incrementing counter).
  // Adding a time component avoids collisions when PIDs are reused by the OS.
  static std::atomic<uint32_t> counter{0};
  auto now = std::chrono::steady_clock::now().time_since_epoch();
  uint32_t time_component = static_cast<uint32_t>(
    std::chrono::duration_cast<std::chrono::microseconds>(now).count() & 0xFFFF);
  uint32_t unique_id = (counter.fetch_add(1, std::memory_order_relaxed) << 16) | time_component;
  char path[128];
  std::snprintf(path, sizeof(path), "/tmp/ros2_uds/%zu/%s_%d_%x.sock",
    domain_id, prefix, getpid(), unique_id);
  return std::string(path);
}

void close_socket(int fd, const std::string & path)
{
  if (fd >= 0) {
    close(fd);
  }
  if (!path.empty()) {
    unlink(path.c_str());
  }
}

void cleanup_orphan_socket_files(size_t domain_id)
{
  // File name format (see make_socket_path): <prefix>_<pid>_<unique>.sock
  // Parse the PID out of the filename. If that process is not alive in our PID
  // namespace, the file is an orphan and we unlink it, as registry_cleanup_stale
  // does with its slots.
  const int dir_fd = open_socket_dir(std::to_string(domain_id));
  if (dir_fd < 0) {
    return;
  }
  DIR * dir = fdopendir(dir_fd);  // closedir closes dir_fd
  if (!dir) {
    close(dir_fd);
    return;
  }

  struct dirent * ent;
  while ((ent = readdir(dir)) != nullptr) {
    if (ent->d_name[0] == '.') {
      continue;
    }

    const char * first_us = std::strchr(ent->d_name, '_');
    if (!first_us) {
      continue;
    }
    const char * pid_start = first_us + 1;
    char * end = nullptr;
    long pid = std::strtol(pid_start, &end, 10);
    if (end == pid_start || *end != '_' || pid <= 0) {
      continue;
    }

    if (!process_is_alive(static_cast<pid_t>(pid))) {
      unlinkat(dir_fd, ent->d_name, 0);
    }
  }

  closedir(dir);
}

}  // namespace rmw_uds
