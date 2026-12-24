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

#include <gtest/gtest.h>

#include <cerrno>
#include <cstdarg>
#include <cstdio>
#include <cstring>
#include <string>
#include <utility>
#include <vector>
#include <linux/sockios.h>
#include <sys/ioctl.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>

#include "rcutils/logging.h"

#include "../src/transport.hpp"
#include "../src/types.hpp"

class TransportTest : public ::testing::Test
{
protected:
  size_t domain_id = 97;

  void SetUp() override
  {
    rmw_uds::ensure_socket_dir(domain_id);
  }
};

TEST_F(TransportTest, MakePeerLabelFormatsNodeAndTopic)
{
  EXPECT_EQ(
    "node '/ns/talker' on topic '/chatter'",
    rmw_uds::make_peer_label("/ns", "talker", "/chatter"));
  // Root namespace "/" collapses to a single leading slash (not "//talker").
  EXPECT_EQ(
    "node '/talker' on topic '/chatter'",
    rmw_uds::make_peer_label("/", "talker", "/chatter"));
  // Empty namespace behaves like root; a null topic drops the topic clause.
  EXPECT_EQ("node '/talker'", rmw_uds::make_peer_label("", "talker", nullptr));
  // All-null is tolerated (name falls back to a placeholder).
  EXPECT_EQ("node '/<unknown>'", rmw_uds::make_peer_label(nullptr, nullptr, nullptr));
}

TEST_F(TransportTest, CreateBoundSocket)
{
  auto path = rmw_uds::make_socket_path(domain_id, "test");
  int fd = rmw_uds::create_bound_socket(path);
  ASSERT_GE(fd, 0);
  rmw_uds::close_socket(fd, path);
}

TEST_F(TransportTest, CreateSendSocket)
{
  int fd = rmw_uds::create_send_socket();
  ASSERT_GE(fd, 0);
  close(fd);
}

TEST_F(TransportTest, SendAndReceive)
{
  auto recv_path = rmw_uds::make_socket_path(domain_id, "recv");
  int recv_fd = rmw_uds::create_bound_socket(recv_path);
  ASSERT_GE(recv_fd, 0);

  rmw_uds::SendSocket sender;
  sender.fd = rmw_uds::create_send_socket();
  ASSERT_GE(sender.fd, 0);

  // Build a message
  rmw_uds::WireHeader send_hdr;
  std::memset(&send_hdr, 0, sizeof(send_hdr));
  send_hdr.sequence_number = 42;
  send_hdr.source_timestamp_ns = 123456789;
  send_hdr.msg_type = 0;

  std::vector<uint8_t> payload = {1, 2, 3, 4, 5};
  send_hdr.payload_size = static_cast<uint32_t>(payload.size());

  ASSERT_EQ(
    rmw_uds::SendResult::Ok,
    rmw_uds::send_to(
      sender, recv_path, send_hdr, payload.data(), payload.size()));

  // Receive
  rmw_uds::WireHeader recv_hdr;
  std::vector<uint8_t> recv_payload;
  ASSERT_TRUE(rmw_uds::recv_from(recv_fd, recv_hdr, recv_payload));

  EXPECT_EQ(42, recv_hdr.sequence_number);
  EXPECT_EQ(123456789, recv_hdr.source_timestamp_ns);
  EXPECT_EQ(0, recv_hdr.msg_type);
  EXPECT_EQ(payload, recv_payload);

  rmw_uds::close_socket(recv_fd, recv_path);
}

TEST_F(TransportTest, RecvFromEmptyReturnsF)
{
  auto path = rmw_uds::make_socket_path(domain_id, "empty");
  int fd = rmw_uds::create_bound_socket(path);
  ASSERT_GE(fd, 0);

  rmw_uds::WireHeader hdr;
  std::vector<uint8_t> payload;
  EXPECT_FALSE(rmw_uds::recv_from(fd, hdr, payload));

  rmw_uds::close_socket(fd, path);
}

TEST_F(TransportTest, RecvFromConsumesZeroLengthDatagram)
{
  auto path = rmw_uds::make_socket_path(domain_id, "zerolen");
  int recv_fd = rmw_uds::create_bound_socket(path);
  ASSERT_GE(recv_fd, 0);

  int send_fd = rmw_uds::create_send_socket();
  ASSERT_GE(send_fd, 0);

  struct sockaddr_un addr;
  std::memset(&addr, 0, sizeof(addr));
  addr.sun_family = AF_UNIX;
  std::strncpy(addr.sun_path, path.c_str(), sizeof(addr.sun_path) - 1);
  ASSERT_EQ(
    0, sendto(
      send_fd, nullptr, 0, 0,
      reinterpret_cast<struct sockaddr *>(&addr), sizeof(addr)));

  // A zero-length datagram carries no WireHeader, so it is not a message.
  rmw_uds::WireHeader hdr;
  std::vector<uint8_t> payload;
  EXPECT_FALSE(rmw_uds::recv_from(recv_fd, hdr, payload));

  // It must still have been consumed. MSG_PEEK does not dequeue, so leaving it
  // would keep the socket readable forever and spin every wait polling this fd.
  char probe = 0;
  errno = 0;
  const ssize_t left = recv(recv_fd, &probe, sizeof(probe), MSG_DONTWAIT | MSG_PEEK);
  EXPECT_EQ(-1, left) << "zero-length datagram was left queued on the socket";
  EXPECT_TRUE(errno == EAGAIN || errno == EWOULDBLOCK);

  close(send_fd);
  rmw_uds::close_socket(recv_fd, path);
}

// A junk datagram must not end a drain: with a zero-length datagram queued
// ahead of a real message, a single recv_from call must consume the junk and
// return the real message. Every drain loop stops on the first false, so
// returning false here would leave the real message stranded until the next
// wake.
TEST_F(TransportTest, RecvFromSkipsZeroLengthDatagramToRealMessage)
{
  auto path = rmw_uds::make_socket_path(domain_id, "zerolen_then_real");
  int recv_fd = rmw_uds::create_bound_socket(path);
  ASSERT_GE(recv_fd, 0);

  rmw_uds::SendSocket sender;
  sender.fd = rmw_uds::create_send_socket();
  ASSERT_GE(sender.fd, 0);

  struct sockaddr_un addr;
  std::memset(&addr, 0, sizeof(addr));
  addr.sun_family = AF_UNIX;
  std::strncpy(addr.sun_path, path.c_str(), sizeof(addr.sun_path) - 1);
  ASSERT_EQ(
    0, sendto(
      sender.fd, nullptr, 0, 0,
      reinterpret_cast<struct sockaddr *>(&addr), sizeof(addr)));

  rmw_uds::WireHeader send_hdr;
  std::memset(&send_hdr, 0, sizeof(send_hdr));
  send_hdr.sequence_number = 7;
  std::vector<uint8_t> payload = {9, 8, 7};
  send_hdr.payload_size = static_cast<uint32_t>(payload.size());
  ASSERT_EQ(
    rmw_uds::SendResult::Ok,
    rmw_uds::send_to(sender, path, send_hdr, payload.data(), payload.size()));

  rmw_uds::WireHeader hdr;
  std::vector<uint8_t> recv_payload;
  EXPECT_TRUE(rmw_uds::recv_from(recv_fd, hdr, recv_payload)) <<
    "the zero-length datagram terminated the drain with a real message queued";
  EXPECT_EQ(7, hdr.sequence_number);
  EXPECT_EQ(payload, recv_payload);

  // Nothing left: the junk was consumed, not skipped over.
  EXPECT_FALSE(rmw_uds::recv_from(recv_fd, hdr, recv_payload));

  rmw_uds::close_socket(recv_fd, path);
}

TEST_F(TransportTest, MultipleMessages)
{
  auto path = rmw_uds::make_socket_path(domain_id, "multi");
  int recv_fd = rmw_uds::create_bound_socket(path);
  rmw_uds::SendSocket sender;
  sender.fd = rmw_uds::create_send_socket();
  ASSERT_GE(recv_fd, 0);
  ASSERT_GE(sender.fd, 0);

  constexpr int N = 10;
  for (int i = 0; i < N; ++i) {
    rmw_uds::WireHeader hdr;
    std::memset(&hdr, 0, sizeof(hdr));
    hdr.sequence_number = i;
    hdr.payload_size = sizeof(int);
    hdr.msg_type = 0;
    ASSERT_EQ(
      rmw_uds::SendResult::Ok,
      rmw_uds::send_to(
        sender, path, hdr, reinterpret_cast<const uint8_t *>(&i), sizeof(i)));
  }

  for (int i = 0; i < N; ++i) {
    rmw_uds::WireHeader recv_hdr;
    std::vector<uint8_t> recv_payload;
    ASSERT_TRUE(rmw_uds::recv_from(recv_fd, recv_hdr, recv_payload));
    EXPECT_EQ(i, recv_hdr.sequence_number);
    int val;
    std::memcpy(&val, recv_payload.data(), sizeof(val));
    EXPECT_EQ(i, val);
  }

  rmw_uds::close_socket(recv_fd, path);
}

static void set_send_budget(const rmw_uds::SendSocket & sender, int bytes)
{
  ASSERT_EQ(0, setsockopt(sender.fd, SOL_SOCKET, SO_SNDBUF, &bytes, sizeof(bytes)));
}

// A peer that stops reading holds the sender's budget, whatever the queue length
// and buffer limits of the host. It must not cost any other peer a datagram.
TEST_F(TransportTest, APeerThatStopsReadingDoesNotSilenceTheOthers)
{
  const auto stopped_path = rmw_uds::make_socket_path(domain_id, "stopped");
  const auto healthy_path = rmw_uds::make_socket_path(domain_id, "healthy");
  const int stopped = rmw_uds::create_bound_socket(stopped_path);
  const int healthy = rmw_uds::create_bound_socket(healthy_path);
  rmw_uds::SendSocket sender;
  sender.fd = rmw_uds::create_send_socket();
  ASSERT_GE(stopped, 0);
  ASSERT_GE(healthy, 0);
  ASSERT_GE(sender.fd, 0);

  std::vector<uint8_t> payload(1000);
  rmw_uds::WireHeader hdr;
  std::memset(&hdr, 0, sizeof(hdr));
  hdr.payload_size = static_cast<uint32_t>(payload.size());
  for (int i = 0; i < 100; ++i) {
    set_send_budget(sender, 2304);  // room for two of these datagrams
    hdr.sequence_number = i;
    (void)rmw_uds::send_to(sender, stopped_path, hdr, payload.data(), payload.size());
    ASSERT_EQ(
      rmw_uds::SendResult::Ok,
      rmw_uds::send_to(sender, healthy_path, hdr, payload.data(), payload.size())) << i;
    rmw_uds::WireHeader got;
    std::vector<uint8_t> got_payload;
    ASSERT_TRUE(rmw_uds::recv_from(healthy, got, got_payload));
    ASSERT_EQ(i, got.sequence_number);
  }
  // Datagrams sent through a replaced socket arrive like any other, in order.
  rmw_uds::WireHeader got;
  std::vector<uint8_t> got_payload;
  int arrived = 0;
  while (rmw_uds::recv_from(stopped, got, got_payload)) {
    ASSERT_EQ(arrived++, got.sequence_number);
  }
  EXPECT_GT(arrived, 5) << "the peer never held more than one budget: nothing was tested";

  rmw_uds::close_socket(stopped, stopped_path);
  rmw_uds::close_socket(healthy, healthy_path);
}

// Bursts to healthy peers spend the budget too. A replaced socket on which only
// a few datagrams are still unread is used again, or every burst would leave one
// more descriptor open for as long as the stopped peer does not read.
TEST_F(TransportTest, AReplacedSocketWithRoomIsUsedAgain)
{
  const auto stopped_path = rmw_uds::make_socket_path(domain_id, "stopped");
  const auto healthy_path = rmw_uds::make_socket_path(domain_id, "healthy");
  const int stopped = rmw_uds::create_bound_socket(stopped_path);
  const int healthy = rmw_uds::create_bound_socket(healthy_path);
  rmw_uds::SendSocket sender;
  sender.fd = rmw_uds::create_send_socket();
  ASSERT_GE(stopped, 0);
  ASSERT_GE(healthy, 0);
  ASSERT_GE(sender.fd, 0);

  std::vector<uint8_t> payload(1000);
  rmw_uds::WireHeader hdr;
  std::memset(&hdr, 0, sizeof(hdr));
  hdr.payload_size = static_cast<uint32_t>(payload.size());
  auto send = [&](const std::string & path) {
      set_send_budget(sender, 8 * 2304 / 2);  // room for eight of these datagrams
      return rmw_uds::send_to(sender, path, hdr, payload.data(), payload.size());
    };
  for (int burst = 0; burst < 11; ++burst) {
    ASSERT_EQ(rmw_uds::SendResult::Ok, send(stopped_path));
    for (int i = 0; i < 9; ++i) {
      ASSERT_EQ(rmw_uds::SendResult::Ok, send(healthy_path)) << burst << " " << i;
    }
    rmw_uds::WireHeader got;
    std::vector<uint8_t> got_payload;
    while (rmw_uds::recv_from(healthy, got, got_payload)) {}
  }
  EXPECT_LE(sender.replaced.size(), 4u);  // eleven when none is used again

  rmw_uds::close_socket(stopped, stopped_path);
  rmw_uds::close_socket(healthy, healthy_path);
}

// The unread datagrams are charged to the sending process, so there is a limit.
TEST_F(TransportTest, WhatStoppedPeersHoldIsBounded)
{
  rmw_uds::SendSocket sender;
  sender.fd = rmw_uds::create_send_socket();
  ASSERT_GE(sender.fd, 0);
  std::vector<uint8_t> payload(60000);
  rmw_uds::WireHeader hdr;
  std::memset(&hdr, 0, sizeof(hdr));
  hdr.payload_size = static_cast<uint32_t>(payload.size());

  // Enough peers to pass 40 MB with a queue length of 10, the default in a container.
  std::vector<std::pair<int, std::string>> peers;
  for (int i = 0; i < 100; ++i) {
    const auto path = rmw_uds::make_socket_path(domain_id, "holder");
    peers.emplace_back(rmw_uds::create_bound_socket(path), path);
    ASSERT_GE(peers.back().first, 0);
    do {
      set_send_budget(sender, 212992);  // a stock kernel's, also on a tuned host
    } while (rmw_uds::send_to(sender, path, hdr, payload.data(), payload.size()) ==
      rmw_uds::SendResult::Ok);
  }
  auto unread = [&sender]() {
      int64_t total = 0;
      sender.replaced.push_back(sender.fd);
      for (int fd : sender.replaced) {
        int bytes = 0;
        EXPECT_EQ(0, ioctl(fd, SIOCOUTQ, &bytes));
        total += bytes;
      }
      sender.replaced.pop_back();
      return total;
    };
  EXPECT_GT(unread(), 40 * 1024 * 1024);
  EXPECT_LT(unread(), 41 * 1024 * 1024);

  // Once they are read, sending works again and the old sockets are closed.
  for (const auto & peer : peers) {
    rmw_uds::WireHeader got;
    std::vector<uint8_t> got_payload;
    while (rmw_uds::recv_from(peer.first, got, got_payload)) {}
  }
  EXPECT_EQ(0, unread());
  set_send_budget(sender, 2304);
  payload.resize(1000);
  hdr.payload_size = static_cast<uint32_t>(payload.size());
  for (int i = 0; i < 3; ++i) {
    EXPECT_EQ(
      rmw_uds::SendResult::Ok,
      rmw_uds::send_to(sender, peers[0].second, hdr, payload.data(), payload.size()));
  }
  EXPECT_EQ(1u, sender.replaced.size());
  for (const auto & peer : peers) {
    rmw_uds::close_socket(peer.first, peer.second);
  }
}

// Helper: write an empty file with a specific name under the test domain dir.
// Returns the full path written.
static std::string write_fake_sock(size_t domain_id, const char * name)
{
  char path[256];
  std::snprintf(path, sizeof(path), "/tmp/ros2_uds/%zu/%s", domain_id, name);
  FILE * f = std::fopen(path, "w");
  if (f) {std::fclose(f);}
  return std::string(path);
}

static bool file_exists(const std::string & path)
{
  struct stat st;
  return stat(path.c_str(), &st) == 0;
}

TEST_F(TransportTest, CleanupOrphanFilesRemovesDeadPidFiles)
{
  // Create files shaped like make_socket_path() output:
  //   sub_<pid>_<hex>.sock
  // One with a dead PID (should be unlinked), one with our own PID (kept).
  const std::string dead = write_fake_sock(domain_id, "sub_2147483000_deadbeef.sock");
  char live_name[64];
  std::snprintf(live_name, sizeof(live_name), "cli_%d_cafebabe.sock", getpid());
  const std::string live = write_fake_sock(domain_id, live_name);

  ASSERT_TRUE(file_exists(dead));
  ASSERT_TRUE(file_exists(live));

  rmw_uds::cleanup_orphan_socket_files(domain_id);

  EXPECT_FALSE(file_exists(dead)) << "dead-PID socket file should have been unlinked";
  EXPECT_TRUE(file_exists(live)) << "live-PID socket file must not be unlinked";

  // Clean up the live one we created.
  unlink(live.c_str());
}

TEST_F(TransportTest, CleanupOrphanFilesIgnoresUnparsableNames)
{
  // A file that doesn't match our <prefix>_<pid>_<unique>.sock pattern
  // must be left alone. We don't want to unlink random files placed in
  // /tmp/ros2_uds/<N>/ by third parties.
  const std::string weird1 = write_fake_sock(domain_id, "noprefix");
  const std::string weird2 = write_fake_sock(domain_id, "prefix_notanumber_x.sock");
  const std::string weird3 = write_fake_sock(domain_id, "only_one_underscore.sock");

  ASSERT_TRUE(file_exists(weird1));
  ASSERT_TRUE(file_exists(weird2));
  ASSERT_TRUE(file_exists(weird3));

  rmw_uds::cleanup_orphan_socket_files(domain_id);

  EXPECT_TRUE(file_exists(weird1));
  EXPECT_TRUE(file_exists(weird2));
  EXPECT_TRUE(file_exists(weird3));

  unlink(weird1.c_str());
  unlink(weird2.c_str());
  unlink(weird3.c_str());
}

TEST_F(TransportTest, CleanupOrphanFilesMissingDirIsNoop)
{
  // Non-existent domain directory must not crash or error.
  rmw_uds::cleanup_orphan_socket_files(99999);
  SUCCEED();
}

namespace
{
std::vector<std::string> g_warnings;

void capture_warnings(
  const rcutils_log_location_t *, int severity, const char * name,
  rcutils_time_point_value_t, const char * format, va_list * args)
{
  if (severity < RCUTILS_LOG_SEVERITY_WARN || !name ||
    std::strcmp(name, "rmw_unix_socket_cpp") != 0)
  {
    return;
  }
  char buf[512];
  va_list copy;
  va_copy(copy, *args);
  std::vsnprintf(buf, sizeof(buf), format, copy);
  va_end(copy);
  g_warnings.emplace_back(buf);
}

long read_sysctl(const char * path)
{
  long v = -1;
  if (FILE * f = std::fopen(path, "r")) {
    if (std::fscanf(f, "%ld", &v) != 1) {
      v = -1;
    }
    std::fclose(f);
  }
  return v;
}
}  // namespace

// rmw_init warned once per process when net.core.wmem_max sat below the 48 MiB
// socket buffer transport.cpp asks for. Every ros2 CLI call
// then printed it, and tests that parse CLI output (ros2doctor, ros2param)
// failed on that line. No datagram comes near those caps, as payloads from
// SHM_PAYLOAD_THRESHOLD up go through shm, and a real EMSGSIZE is logged where
// it happens: the check must not warn.
TEST_F(TransportTest, SocketBufferSysctlCheckDoesNotWarn)
{
  constexpr long kRequested = 48 * 1024 * 1024;  // SEND_BUF_SIZE
  const long wmax = read_sysctl("/proc/sys/net/core/wmem_max");
  if (wmax < 0 || wmax >= kRequested) {
    GTEST_SKIP() << "net.core.wmem_max=" << wmax <<
      " leaves the check nothing to report on this host";
  }
  ASSERT_EQ(RCUTILS_RET_OK, rcutils_logging_initialize());
  const rcutils_logging_output_handler_t previous = rcutils_logging_get_output_handler();
  rcutils_logging_set_output_handler(capture_warnings);
  rmw_uds::warn_if_sysctl_buffers_undersized();
  rcutils_logging_set_output_handler(previous);
  EXPECT_TRUE(g_warnings.empty()) << g_warnings.front();
}
