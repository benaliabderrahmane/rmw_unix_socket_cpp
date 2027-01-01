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

// Branches of already-tested calls that no other test reaches: junk on an
// endpoint's socket, endpoints epoll cannot watch, queued work found without a
// new datagram, latched history deeper than the late joiner, a stale client
// cache, C type support names, a peer socket of the wrong type, no file
// descriptor left, a callback set while out of memory, and the endpoints a
// crashed process leaves behind.

#include "test_base.hpp"

#include <dirent.h>
#include <dlfcn.h>
#include <sys/epoll.h>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <mutex>
#include <new>
#include <string>
#include <thread>
#include <vector>

#include "rmw/error_handling.h"
#include "rmw/get_topic_names_and_types.h"
#include "rmw/names_and_types.h"
#include "rmw/qos_profiles.h"
#include "rmw/time.h"
#include "rosidl_typesupport_cpp/message_type_support.hpp"
#include "rosidl_typesupport_cpp/service_type_support.hpp"
#include "test_msgs/msg/basic_types.h"
#include "test_msgs/msg/basic_types.hpp"
#include "test_msgs/srv/basic_types.hpp"

#include "../src/types.hpp"

// epoll_ctl interposer, as in test_rmw_wait: EPOLL_CTL_ADD fails with ENOSPC
// for the fds listed here, as watch exhaustion would.
static std::atomic<int> g_unwatchable[3] = {{-1}, {-1}, {-1}};
extern "C" int epoll_ctl(int epfd, int op, int fd, struct epoll_event * event)
{
  using epoll_ctl_fn = int (*)(int, int, int, struct epoll_event *);
  static const auto real = reinterpret_cast<epoll_ctl_fn>(dlsym(RTLD_NEXT, "epoll_ctl"));
  for (const auto & u : g_unwatchable) {
    if (op == EPOLL_CTL_ADD && fd >= 0 && fd == u.load()) {
      errno = ENOSPC;
      return -1;
    }
  }
  return real(epfd, op, fd, event);
}

// operator new interposer: once this thread has made the given number of
// allocations, every further one throws, as when memory has run out.
static thread_local int t_allocations_left = -1;  // -1: no limit
void * operator new(size_t size)
{
  using new_fn = void * (*)(size_t);
  static const auto real = reinterpret_cast<new_fn>(dlsym(RTLD_NEXT, "_Znwm"));
  if (t_allocations_left == 0) {
    throw std::bad_alloc();
  }
  if (t_allocations_left > 0) {
    --t_allocations_left;
  }
  return real(size);
}

static void send_datagram(const std::string & path, const std::vector<uint8_t> & bytes)
{
  int fd = socket(AF_UNIX, SOCK_DGRAM, 0);
  ASSERT_GE(fd, 0);
  struct sockaddr_un addr;
  std::memset(&addr, 0, sizeof(addr));
  addr.sun_family = AF_UNIX;
  std::strncpy(addr.sun_path, path.c_str(), sizeof(addr.sun_path) - 1);
  EXPECT_EQ(
    static_cast<ssize_t>(bytes.size()),
    sendto(fd, bytes.data(), bytes.size(), 0,
    reinterpret_cast<struct sockaddr *>(&addr), sizeof(addr)));
  close(fd);
}

// A datagram as the transport frames it: a WireHeader claiming `payload_size`
// bytes, then `payload`.
static std::vector<uint8_t> frame(
  uint8_t msg_type, size_t payload_size, const std::vector<uint8_t> & payload)
{
  rmw_uds::WireHeader hdr;
  std::memset(&hdr, 0, sizeof(hdr));
  hdr.msg_type = msg_type;
  hdr.payload_size = static_cast<uint32_t>(payload_size);
  std::vector<uint8_t> out(sizeof(hdr));
  std::memcpy(out.data(), &hdr, sizeof(hdr));
  out.insert(out.end(), payload.begin(), payload.end());
  return out;
}

class BranchTest : public RmwUdsNodeTest
{
protected:
  const rosidl_message_type_support_t * msg_ts =
    rosidl_typesupport_cpp::get_message_type_support_handle<test_msgs::msg::BasicTypes>();
  const rosidl_service_type_support_t * srv_ts =
    rosidl_typesupport_cpp::get_service_type_support_handle<test_msgs::srv::BasicTypes>();
  rmw_qos_profile_t qos = rmw_qos_profile_default;
  rmw_publisher_options_t pub_opts = rmw_get_default_publisher_options();
  rmw_subscription_options_t sub_opts = rmw_get_default_subscription_options();

  std::vector<uint8_t> cdr_of(const test_msgs::msg::BasicTypes & msg)
  {
    rcutils_allocator_t allocator = rcutils_get_default_allocator();
    rmw_serialized_message_t ser = rmw_get_zero_initialized_serialized_message();
    EXPECT_EQ(RMW_RET_OK, rmw_serialized_message_init(&ser, 0, &allocator));
    EXPECT_EQ(RMW_RET_OK, rmw_serialize(&msg, msg_ts, &ser));
    std::vector<uint8_t> out(ser.buffer, ser.buffer + ser.buffer_length);
    EXPECT_EQ(RMW_RET_OK, rmw_serialized_message_fini(&ser));
    return out;
  }

  // The int32_value of every message the subscription has, in order.
  std::vector<int32_t> take_all(rmw_subscription_t * sub)
  {
    std::vector<int32_t> values;
    while (true) {
      test_msgs::msg::BasicTypes msg;
      bool taken = false;
      EXPECT_EQ(RMW_RET_OK, rmw_take(sub, &msg, &taken, nullptr));
      if (!taken) {
        return values;
      }
      values.push_back(msg.int32_value);
    }
  }

  rmw_qos_profile_t latched(size_t depth)
  {
    rmw_qos_profile_t q = rmw_qos_profile_default;
    q.durability = RMW_QOS_POLICY_DURABILITY_TRANSIENT_LOCAL;
    q.depth = depth;
    return q;
  }
};

// Junk on a subscription's socket is consumed and dropped; messages behind it
// still arrive. A datagram longer than its header says is cut to the header.
TEST_F(BranchTest, JunkDatagramsAreDroppedAndTheSubscriptionKeepsWorking)
{
  auto * sub = rmw_create_subscription(node, msg_ts, "/junk", &qos, &sub_opts);
  ASSERT_NE(nullptr, sub);
  auto * pub = rmw_create_publisher(node, msg_ts, "/junk", &qos, &pub_opts);
  ASSERT_NE(nullptr, pub);
  const std::string path = static_cast<rmw_uds::UdsSubscription *>(sub->data)->socket_path;

  test_msgs::msg::BasicTypes first;
  first.int32_value = 1;
  const auto cdr = cdr_of(first);
  auto longer = cdr;
  longer.insert(longer.end(), 8, 0xFF);
  send_datagram(path, {});                         // zero-length
  send_datagram(path, {1, 2, 3});                  // shorter than a WireHeader
  send_datagram(path, frame(7, cdr.size(), cdr));  // a kind no endpoint takes
  send_datagram(path, frame(0, cdr.size(), longer));
  test_msgs::msg::BasicTypes second;
  second.int32_value = 2;
  ASSERT_EQ(RMW_RET_OK, rmw_publish(pub, &second, nullptr));

  EXPECT_EQ((std::vector<int32_t>{1, 2}), take_all(sub));

  EXPECT_EQ(RMW_RET_OK, rmw_destroy_publisher(node, pub));
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_subscription(node, sub));
}

// A request or response that does not deserialize is dropped, and the take
// returns the valid one queued behind it in the same call.
TEST_F(BranchTest, UndecodableRequestAndResponseAreSkipped)
{
  auto * srv = rmw_create_service(node, srv_ts, "/undecodable", &qos);
  ASSERT_NE(nullptr, srv);
  auto * cli = rmw_create_client(node, srv_ts, "/undecodable", &qos);
  ASSERT_NE(nullptr, cli);
  const std::vector<uint8_t> junk{0xDE, 0xAD, 0xBE, 0xEF};

  send_datagram(
    static_cast<rmw_uds::UdsService *>(srv->data)->socket_path, frame(1, junk.size(), junk));
  test_msgs::srv::BasicTypes_Request req;
  req.int32_value = 5;
  int64_t seq = 0;
  ASSERT_EQ(RMW_RET_OK, rmw_send_request(cli, &req, &seq));

  test_msgs::srv::BasicTypes_Request got_req;
  rmw_service_info_t info;
  bool taken = false;
  ASSERT_EQ(RMW_RET_OK, rmw_take_request(srv, &info, &got_req, &taken));
  ASSERT_TRUE(taken);
  EXPECT_EQ(5, got_req.int32_value);

  send_datagram(
    static_cast<rmw_uds::UdsClient *>(cli->data)->socket_path, frame(2, junk.size(), junk));
  test_msgs::srv::BasicTypes_Response resp;
  resp.int32_value = 6;
  ASSERT_EQ(RMW_RET_OK, rmw_send_response(srv, &info.request_id, &resp));

  test_msgs::srv::BasicTypes_Response got_resp;
  ASSERT_EQ(RMW_RET_OK, rmw_take_response(cli, &info, &got_resp, &taken));
  ASSERT_TRUE(taken);
  EXPECT_EQ(6, got_resp.int32_value);
  EXPECT_EQ(seq, info.request_id.sequence_number);
  EXPECT_EQ(RMW_RET_OK, rmw_take_response(cli, &info, &got_resp, &taken));
  EXPECT_FALSE(taken);
  EXPECT_EQ(RMW_RET_OK, rmw_take_request(srv, &info, &got_req, &taken));
  EXPECT_FALSE(taken);

  EXPECT_EQ(RMW_RET_OK, rmw_destroy_client(node, cli));
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_service(node, srv));
}

// A subscription, service and client whose sockets epoll refuses to watch are
// drained by every wait, so a zero-timeout wait still reports their data.
TEST_F(BranchTest, EndpointsEpollCannotWatchAreDrainedByTheWait)
{
  auto * pub = rmw_create_publisher(node, msg_ts, "/unwatched", &qos, &pub_opts);
  ASSERT_NE(nullptr, pub);
  auto * sub = rmw_create_subscription(node, msg_ts, "/unwatched", &qos, &sub_opts);
  ASSERT_NE(nullptr, sub);
  auto * srv = rmw_create_service(node, srv_ts, "/unwatched", &qos);
  ASSERT_NE(nullptr, srv);
  auto * cli = rmw_create_client(node, srv_ts, "/unwatched", &qos);
  ASSERT_NE(nullptr, cli);
  auto * ws = rmw_create_wait_set(&context, 3);
  ASSERT_NE(nullptr, ws);
  g_unwatchable[0] = static_cast<rmw_uds::UdsSubscription *>(sub->data)->socket_fd;
  g_unwatchable[1] = static_cast<rmw_uds::UdsService *>(srv->data)->socket_fd;
  g_unwatchable[2] = static_cast<rmw_uds::UdsClient *>(cli->data)->socket_fd;

  test_msgs::msg::BasicTypes msg;
  ASSERT_EQ(RMW_RET_OK, rmw_publish(pub, &msg, nullptr));
  test_msgs::srv::BasicTypes_Request req;
  int64_t seq = 0;
  ASSERT_EQ(RMW_RET_OK, rmw_send_request(cli, &req, &seq));

  const rmw_time_t zero{0, 0};
  void * sub_slot = sub->data;
  void * srv_slot = srv->data;
  void * cli_slot = cli->data;
  rmw_subscriptions_t subs{1, &sub_slot};
  rmw_services_t srvs{1, &srv_slot};
  rmw_clients_t clis{1, &cli_slot};
  ASSERT_EQ(RMW_RET_OK, rmw_wait(&subs, nullptr, &srvs, &clis, nullptr, ws, &zero));
  EXPECT_NE(nullptr, sub_slot);
  EXPECT_NE(nullptr, srv_slot);
  EXPECT_EQ(nullptr, cli_slot);

  bool taken = false;
  ASSERT_EQ(RMW_RET_OK, rmw_take(sub, &msg, &taken, nullptr));
  EXPECT_TRUE(taken);
  rmw_service_info_t info;
  ASSERT_EQ(RMW_RET_OK, rmw_take_request(srv, &info, &req, &taken));
  ASSERT_TRUE(taken);
  test_msgs::srv::BasicTypes_Response resp;
  ASSERT_EQ(RMW_RET_OK, rmw_send_response(srv, &info.request_id, &resp));

  sub_slot = sub->data;
  srv_slot = srv->data;
  cli_slot = cli->data;
  ASSERT_EQ(RMW_RET_OK, rmw_wait(&subs, nullptr, &srvs, &clis, nullptr, ws, &zero));
  EXPECT_EQ(nullptr, sub_slot);
  EXPECT_EQ(nullptr, srv_slot);
  EXPECT_NE(nullptr, cli_slot);
  ASSERT_EQ(RMW_RET_OK, rmw_take_response(cli, &info, &resp, &taken));
  EXPECT_TRUE(taken);

  for (auto & u : g_unwatchable) {
    u = -1;  // before the fd numbers can be reused
  }
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_wait_set(ws));
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_client(node, cli));
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_service(node, srv));
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_subscription(node, sub));
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_publisher(node, pub));
}

// Setting a callback allocates: the thread's receive buffer, the messages it
// queues, and the listener thread and its watch. Whichever of them fails, the
// setter returns an error, as rmw.h has no exceptions, and a later call works.
TEST_F(BranchTest, SettingACallbackOutOfMemoryReturnsAnError)
{
  auto * pub = rmw_create_publisher(node, msg_ts, "/out_of_memory", &qos, &pub_opts);
  ASSERT_NE(nullptr, pub);
  auto * sub = rmw_create_subscription(node, msg_ts, "/out_of_memory", &qos, &sub_opts);
  ASSERT_NE(nullptr, sub);

  std::atomic<size_t> reported{0};
  auto count = [](const void * user_data, size_t events) {
      *static_cast<std::atomic<size_t> *>(const_cast<void *>(user_data)) += events;
    };
  int failures = 0;
  rmw_ret_t ret = RMW_RET_ERROR;
  for (int allowed = 0; ret != RMW_RET_OK && allowed < 100; ++allowed) {
    test_msgs::msg::BasicTypes msg;
    ASSERT_EQ(RMW_RET_OK, rmw_publish(pub, &msg, nullptr));
    reported = 0;
    // A new thread each time: a thread keeps its receive buffer.
    std::thread([&]() {
        t_allocations_left = allowed;
        ret = rmw_subscription_set_on_new_message_callback(sub, count, &reported);
        t_allocations_left = -1;
        rmw_reset_error();
      }).join();
    failures += ret != RMW_RET_OK;
  }
  EXPECT_EQ(RMW_RET_OK, ret);
  EXPECT_GT(failures, 0);
  EXPECT_EQ(take_all(sub).size(), reported.load());

  EXPECT_EQ(RMW_RET_OK, rmw_destroy_subscription(node, sub));
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_publisher(node, pub));
}

// A wait drains every queued datagram, so the second request and response sit
// in the endpoint's queue with the socket empty: the next wait must find them
// in the queue before it blocks, not at its 10 s deadline. A client with
// nothing is nulled.
TEST_F(BranchTest, QueuedRequestsAndResponsesAreReportedWithoutANewDatagram)
{
  auto * srv = rmw_create_service(node, srv_ts, "/queued", &qos);
  ASSERT_NE(nullptr, srv);
  auto * cli = rmw_create_client(node, srv_ts, "/queued", &qos);
  ASSERT_NE(nullptr, cli);
  auto * ws = rmw_create_wait_set(&context, 2);
  ASSERT_NE(nullptr, ws);
  const rmw_time_t ten_s{10, 0};
  void * srv_slot = nullptr;
  void * cli_slot = nullptr;
  rmw_services_t srvs{1, &srv_slot};
  rmw_clients_t clis{1, &cli_slot};
  auto wait = [&](bool with_srv, bool with_cli) {
      srv_slot = srv->data;
      cli_slot = cli->data;
      const auto t0 = std::chrono::steady_clock::now();
      const rmw_ret_t ret = rmw_wait(
        nullptr, nullptr, with_srv ? &srvs : nullptr, with_cli ? &clis : nullptr,
        nullptr, ws, &ten_s);
      EXPECT_LT(std::chrono::steady_clock::now() - t0, std::chrono::seconds(5));
      return ret;
    };

  test_msgs::srv::BasicTypes_Request req;
  int64_t seq = 0;
  ASSERT_EQ(RMW_RET_OK, rmw_send_request(cli, &req, &seq));
  ASSERT_EQ(RMW_RET_OK, rmw_send_request(cli, &req, &seq));
  rmw_service_info_t info[2];
  bool taken = false;
  for (auto & i : info) {
    ASSERT_EQ(RMW_RET_OK, wait(true, true));
    EXPECT_NE(nullptr, srv_slot);
    EXPECT_EQ(nullptr, cli_slot);
    ASSERT_EQ(RMW_RET_OK, rmw_take_request(srv, &i, &req, &taken));
    ASSERT_TRUE(taken);
  }

  test_msgs::srv::BasicTypes_Response resp;
  for (auto & i : info) {
    ASSERT_EQ(RMW_RET_OK, rmw_send_response(srv, &i.request_id, &resp));
  }
  for (int i = 0; i < 2; ++i) {
    ASSERT_EQ(RMW_RET_OK, wait(false, true));
    EXPECT_NE(nullptr, cli_slot);
    ASSERT_EQ(RMW_RET_OK, rmw_take_response(cli, &info[0], &resp, &taken));
    ASSERT_TRUE(taken);
  }

  EXPECT_EQ(RMW_RET_OK, rmw_destroy_wait_set(ws));
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_client(node, cli));
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_service(node, srv));
}

// RMW_DURATION_INFINITE overflows epoll's int milliseconds: the wait must block
// until the guard condition fires, not time out.
TEST_F(BranchTest, InfiniteTimeoutWaitsForTheGuardCondition)
{
  auto * gc = rmw_create_guard_condition(&context);
  ASSERT_NE(nullptr, gc);
  auto * ws = rmw_create_wait_set(&context, 1);
  ASSERT_NE(nullptr, ws);
  std::thread trigger([gc] {
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
      auto _r [[maybe_unused]] = rmw_trigger_guard_condition(gc);
    });
  void * gc_slot = gc->data;
  rmw_guard_conditions_t gcs{1, &gc_slot};
  const rmw_time_t forever = RMW_DURATION_INFINITE;
  EXPECT_EQ(RMW_RET_OK, rmw_wait(nullptr, &gcs, nullptr, nullptr, nullptr, ws, &forever));
  EXPECT_NE(nullptr, gc_slot);
  trigger.join();
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_wait_set(ws));
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_guard_condition(gc));
}

// A late joiner shallower than the latched history gets only the newest
// samples, from one publisher and from two.
TEST_F(BranchTest, LateJoinerGetsOnlyItsDepthOfLatchedHistory)
{
  const auto deep = latched(5);
  const auto shallow = latched(2);
  auto * pub = rmw_create_publisher(node, msg_ts, "/latched_deep", &deep, &pub_opts);
  ASSERT_NE(nullptr, pub);
  test_msgs::msg::BasicTypes msg;
  for (int32_t i = 1; i <= 5; ++i) {
    msg.int32_value = i;
    ASSERT_EQ(RMW_RET_OK, rmw_publish(pub, &msg, nullptr));
  }
  auto * sub = rmw_create_subscription(node, msg_ts, "/latched_deep", &shallow, &sub_opts);
  ASSERT_NE(nullptr, sub);
  EXPECT_EQ((std::vector<int32_t>{4, 5}), take_all(sub));
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_subscription(node, sub));
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_publisher(node, pub));

  // Each of two publishers fits the depth; together they do not.
  rmw_publisher_t * pubs[2];
  for (int p = 0; p < 2; ++p) {
    pubs[p] = rmw_create_publisher(node, msg_ts, "/latched_two", &shallow, &pub_opts);
    ASSERT_NE(nullptr, pubs[p]);
    for (int32_t i = 1; i <= 2; ++i) {
      msg.int32_value = p * 10 + i;
      ASSERT_EQ(RMW_RET_OK, rmw_publish(pubs[p], &msg, nullptr));
    }
  }
  sub = rmw_create_subscription(node, msg_ts, "/latched_two", &shallow, &sub_opts);
  ASSERT_NE(nullptr, sub);
  EXPECT_EQ(2u, take_all(sub).size());
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_subscription(node, sub));
  for (auto * p : pubs) {
    EXPECT_EQ(RMW_RET_OK, rmw_destroy_publisher(node, p));
  }
}

// rmw_init sweeps /dev/shm for latched caches whose owner is gone; the cache
// of a live publisher must survive another context's init.
TEST_F(BranchTest, InitOfAnotherContextKeepsALiveLatchedCache)
{
  const auto q = latched(1);
  auto * pub = rmw_create_publisher(node, msg_ts, "/live_cache", &q, &pub_opts);
  ASSERT_NE(nullptr, pub);
  test_msgs::msg::BasicTypes msg;
  msg.int32_value = 3;
  ASSERT_EQ(RMW_RET_OK, rmw_publish(pub, &msg, nullptr));

  rmw_context_t other = rmw_get_zero_initialized_context();
  ASSERT_EQ(RMW_RET_OK, rmw_init(&options, &other));
  auto * sub = rmw_create_subscription(node, msg_ts, "/live_cache", &q, &sub_opts);
  ASSERT_NE(nullptr, sub);
  EXPECT_EQ((std::vector<int32_t>{3}), take_all(sub));

  EXPECT_EQ(RMW_RET_OK, rmw_shutdown(&other));
  EXPECT_EQ(RMW_RET_OK, rmw_context_fini(&other));
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_subscription(node, sub));
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_publisher(node, pub));
}

// A response to a client missing from the service's client cache (stale, with
// no registry change to refresh it) still reaches that client.
TEST_F(BranchTest, ResponseReachesAClientMissingFromAStaleCache)
{
  auto * srv = rmw_create_service(node, srv_ts, "/stale_cache", &qos);
  ASSERT_NE(nullptr, srv);
  rmw_client_t * clis[2];
  for (auto & c : clis) {
    c = rmw_create_client(node, srv_ts, "/stale_cache", &qos);
    ASSERT_NE(nullptr, c);
  }
  test_msgs::srv::BasicTypes_Request req;
  test_msgs::srv::BasicTypes_Response resp;
  rmw_service_info_t info;
  bool taken = false;
  for (int round = 0; round < 2; ++round) {
    SCOPED_TRACE(round);
    if (round == 1) {
      // The first response filled the cache; empty it.
      auto * srv_data = static_cast<rmw_uds::UdsService *>(srv->data);
      std::lock_guard<std::mutex> lock(srv_data->client_cache_mutex);
      srv_data->cached_clients.clear();
    }
    int64_t seq = 0;
    req.int32_value = round;
    ASSERT_EQ(RMW_RET_OK, rmw_send_request(clis[round], &req, &seq));
    ASSERT_EQ(RMW_RET_OK, rmw_take_request(srv, &info, &req, &taken));
    ASSERT_TRUE(taken);
    resp.int32_value = 100 + round;
    ASSERT_EQ(RMW_RET_OK, rmw_send_response(srv, &info.request_id, &resp));
    ASSERT_EQ(RMW_RET_OK, rmw_take_response(clis[round], &info, &resp, &taken));
    ASSERT_TRUE(taken);
    EXPECT_EQ(100 + round, resp.int32_value);
    EXPECT_EQ(seq, info.request_id.sequence_number);
  }
  for (auto * c : clis) {
    EXPECT_EQ(RMW_RET_OK, rmw_destroy_client(node, c));
  }
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_service(node, srv));
}

// An endpoint made from C type support (the fastrtps_c fallback) reports the
// same ROS type name as a C++ one on the same topic.
TEST_F(BranchTest, CTypeSupportReportsTheRosTypeName)
{
  const auto * c_ts = ROSIDL_GET_MSG_TYPE_SUPPORT(test_msgs, msg, BasicTypes);
  auto * pub = rmw_create_publisher(node, c_ts, "/c_type_name", &qos, &pub_opts);
  ASSERT_NE(nullptr, pub);
  auto * sub = rmw_create_subscription(node, msg_ts, "/c_type_name", &qos, &sub_opts);
  ASSERT_NE(nullptr, sub);

  rcutils_allocator_t allocator = rcutils_get_default_allocator();
  rmw_names_and_types_t names = rmw_get_zero_initialized_names_and_types();
  ASSERT_EQ(RMW_RET_OK, rmw_get_topic_names_and_types(node, &allocator, false, &names));
  bool found = false;
  for (size_t i = 0; i < names.names.size; ++i) {
    if (std::strcmp(names.names.data[i], "/c_type_name") == 0) {
      found = true;
      ASSERT_EQ(1u, names.types[i].size);
      EXPECT_STREQ("test_msgs/msg/BasicTypes", names.types[i].data[0]);
    }
  }
  EXPECT_TRUE(found);
  EXPECT_EQ(RMW_RET_OK, rmw_names_and_types_fini(&names));
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_subscription(node, sub));
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_publisher(node, pub));
}

// A subscriber socket replaced by a stream socket fails the send with an
// errno no other case handles: the publish still succeeds for the others.
TEST_F(BranchTest, PublishSkipsAPeerWhoseSocketIsNotADatagramSocket)
{
  auto * pub = rmw_create_publisher(node, msg_ts, "/wrong_socket", &qos, &pub_opts);
  ASSERT_NE(nullptr, pub);
  rmw_subscription_t * subs[2];
  for (auto & s : subs) {
    s = rmw_create_subscription(node, msg_ts, "/wrong_socket", &qos, &sub_opts);
    ASSERT_NE(nullptr, s);
  }
  const std::string path = static_cast<rmw_uds::UdsSubscription *>(subs[0]->data)->socket_path;
  ASSERT_EQ(0, unlink(path.c_str()));
  int stream = socket(AF_UNIX, SOCK_STREAM, 0);
  ASSERT_GE(stream, 0);
  struct sockaddr_un addr;
  std::memset(&addr, 0, sizeof(addr));
  addr.sun_family = AF_UNIX;
  std::strncpy(addr.sun_path, path.c_str(), sizeof(addr.sun_path) - 1);
  ASSERT_EQ(0, bind(stream, reinterpret_cast<struct sockaddr *>(&addr), sizeof(addr)));

  test_msgs::msg::BasicTypes msg;
  msg.int32_value = 7;
  EXPECT_EQ(RMW_RET_OK, rmw_publish(pub, &msg, nullptr));
  EXPECT_EQ((std::vector<int32_t>{7}), take_all(subs[1]));

  close(stream);
  for (auto * s : subs) {
    EXPECT_EQ(RMW_RET_OK, rmw_destroy_subscription(node, s));
  }
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_publisher(node, pub));
}

static bool name_with_prefix_exists(const std::string & where, const std::string & prefix)
{
  DIR * dir = opendir(where.c_str());
  if (!dir) {
    return false;
  }
  bool found = false;
  while (struct dirent * ent = readdir(dir)) {
    found = found || std::strncmp(ent->d_name, prefix.c_str(), prefix.size()) == 0;
  }
  closedir(dir);
  return found;
}

// Run in a forked child: makes one endpoint of each kind, a latched publisher
// among them, and returns without destroying anything.
static bool leave_endpoints_behind()
{
  rcutils_allocator_t allocator = rcutils_get_default_allocator();
  rmw_init_options_t options = rmw_get_zero_initialized_init_options();
  rmw_context_t context = rmw_get_zero_initialized_context();
  if (rmw_init_options_init(&options, allocator) != RMW_RET_OK) {return false;}
  options.domain_id = RMW_TEST_DOMAIN_ID;
  options.enclave = rcutils_strdup("/", allocator);
  if (rmw_init(&options, &context) != RMW_RET_OK) {return false;}
  rmw_node_t * node = rmw_create_node(&context, "crashed", "/");
  if (!node) {return false;}
  rmw_qos_profile_t qos = rmw_qos_profile_default;
  qos.durability = RMW_QOS_POLICY_DURABILITY_TRANSIENT_LOCAL;
  auto msg_ts =
    rosidl_typesupport_cpp::get_message_type_support_handle<test_msgs::msg::BasicTypes>();
  auto srv_ts =
    rosidl_typesupport_cpp::get_service_type_support_handle<test_msgs::srv::BasicTypes>();
  auto pub_opts = rmw_get_default_publisher_options();
  auto sub_opts = rmw_get_default_subscription_options();
  return rmw_create_publisher(node, msg_ts, "/crashed", &qos, &pub_opts) &&
         rmw_create_subscription(node, msg_ts, "/crashed", &qos, &sub_opts) &&
         rmw_create_service(node, srv_ts, "/crashed", &rmw_qos_profile_services_default) &&
         rmw_create_client(node, srv_ts, "/crashed", &rmw_qos_profile_services_default);
}

// rmw_init reclaims the registry slots and the latched cache of a process that
// died without cleaning up. Forks before this process touches rmw.
// The caller sees this text in an exception, and may never look at the log.
TEST_F(BranchTest, WithoutADescriptorLeftTheErrorSaysSo)
{
  // Loads the type support libraries, which takes a descriptor too.
  ASSERT_EQ(RMW_RET_OK, rmw_destroy_service(node, rmw_create_service(node, srv_ts, "/s", &qos)));
  ASSERT_EQ(
    RMW_RET_OK, rmw_destroy_subscription(
      node, rmw_create_subscription(node, msg_ts, "/t", &qos, &sub_opts)));

  struct rlimit before;
  ASSERT_EQ(0, getrlimit(RLIMIT_NOFILE, &before));
  const int next_fd = dup(STDERR_FILENO);
  close(next_fd);
  struct rlimit none_left = before;
  none_left.rlim_cur = next_fd;
  ASSERT_EQ(0, setrlimit(RLIMIT_NOFILE, &none_left));

  std::vector<std::string> errors;
  auto expect_none = [&errors](const void * entity) {
      EXPECT_EQ(nullptr, entity);
      errors.push_back(rmw_get_error_string().str);
      rmw_reset_error();
    };
  expect_none(rmw_create_service(node, srv_ts, "/s", &qos));
  expect_none(rmw_create_client(node, srv_ts, "/s", &qos));
  expect_none(rmw_create_subscription(node, msg_ts, "/t", &qos, &sub_opts));
  expect_none(rmw_create_guard_condition(&context));
  expect_none(rmw_create_wait_set(&context, 0));
  ASSERT_EQ(0, setrlimit(RLIMIT_NOFILE, &before));
  for (const std::string & error : errors) {
    EXPECT_NE(std::string::npos, error.find(std::strerror(EMFILE))) << error;
  }
}

TEST(DeadProcess, InitReclaimsItsEndpointsAndLatchedCache)
{
  const pid_t pid = fork();
  ASSERT_GE(pid, 0);
  if (pid == 0) {
    _exit(leave_endpoints_behind() ? 0 : 1);
  }
  int status = 0;
  ASSERT_EQ(pid, waitpid(pid, &status, 0));
  ASSERT_TRUE(WIFEXITED(status));
  ASSERT_EQ(0, WEXITSTATUS(status));
  const std::string cache_prefix = "ros2_uds_tl_" + std::to_string(RMW_TEST_DOMAIN_ID) +
    "_" + std::to_string(pid) + "_";
  ASSERT_TRUE(name_with_prefix_exists("/dev/shm", cache_prefix));

  rcutils_allocator_t allocator = rcutils_get_default_allocator();
  rmw_init_options_t options = rmw_get_zero_initialized_init_options();
  rmw_context_t context = rmw_get_zero_initialized_context();
  ASSERT_EQ(RMW_RET_OK, rmw_init_options_init(&options, allocator));
  options.domain_id = RMW_TEST_DOMAIN_ID;
  options.enclave = rcutils_strdup("/", allocator);
  ASSERT_EQ(RMW_RET_OK, rmw_init(&options, &context));

  EXPECT_FALSE(name_with_prefix_exists("/dev/shm", cache_prefix));
  rmw_node_t * node = rmw_create_node(&context, "observer", "/");
  ASSERT_NE(nullptr, node);
  size_t count = 1;
  EXPECT_EQ(RMW_RET_OK, rmw_count_publishers(node, "/crashed", &count));
  EXPECT_EQ(0u, count);
  count = 1;
  EXPECT_EQ(RMW_RET_OK, rmw_count_subscribers(node, "/crashed", &count));
  EXPECT_EQ(0u, count);

  EXPECT_EQ(RMW_RET_OK, rmw_destroy_node(node));
  EXPECT_EQ(RMW_RET_OK, rmw_shutdown(&context));
  EXPECT_EQ(RMW_RET_OK, rmw_context_fini(&context));
  EXPECT_EQ(RMW_RET_OK, rmw_init_options_fini(&options));
}

// A context that is already up cleans up after a process that dies later: the
// sweep of a graph query deletes its sockets and its latched cache too. Forks
// before this process touches rmw; the child waits for the context.
TEST(DeadProcess, AGraphQueryDeletesItsSocketsAndLatchedCache)
{
  int go[2];
  ASSERT_EQ(0, pipe(go));
  const pid_t pid = fork();
  ASSERT_GE(pid, 0);
  if (pid == 0) {
    char c;
    _exit(read(go[0], &c, 1) == 1 && leave_endpoints_behind() ? 0 : 1);
  }
  rcutils_allocator_t allocator = rcutils_get_default_allocator();
  rmw_init_options_t options = rmw_get_zero_initialized_init_options();
  rmw_context_t context = rmw_get_zero_initialized_context();
  ASSERT_EQ(RMW_RET_OK, rmw_init_options_init(&options, allocator));
  options.domain_id = RMW_TEST_DOMAIN_ID;
  options.enclave = rcutils_strdup("/", allocator);
  ASSERT_EQ(RMW_RET_OK, rmw_init(&options, &context));
  rmw_node_t * node = rmw_create_node(&context, "observer", "/");
  ASSERT_NE(nullptr, node);

  ASSERT_EQ(1, write(go[1], "x", 1));
  int status = 0;
  ASSERT_EQ(pid, waitpid(pid, &status, 0));
  ASSERT_TRUE(WIFEXITED(status));
  ASSERT_EQ(0, WEXITSTATUS(status));
  const std::string domain = std::to_string(RMW_TEST_DOMAIN_ID);
  const std::string sockets = "/tmp/ros2_uds/" + domain;
  auto left = [&]() {
      const std::string id = "_" + std::to_string(pid) + "_";
      std::string names;
      for (const char * kind : {"sub", "srv", "cli", "ctl"}) {
        names += name_with_prefix_exists(sockets, kind + id) ? std::string(kind) + " " : "";
      }
      const bool cache = name_with_prefix_exists("/dev/shm", "ros2_uds_tl_" + domain + id);
      return names + (cache ? "cache" : "");
    };
  ASSERT_EQ("sub srv cli ctl cache", left());

  // A context sweeps at most once a second.
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (!left().empty() && std::chrono::steady_clock::now() < deadline) {
    size_t count = 0;
    ASSERT_EQ(RMW_RET_OK, rmw_count_publishers(node, "/crashed", &count));
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }
  EXPECT_EQ("", left());

  close(go[0]);
  close(go[1]);
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_node(node));
  EXPECT_EQ(RMW_RET_OK, rmw_shutdown(&context));
  EXPECT_EQ(RMW_RET_OK, rmw_context_fini(&context));
  EXPECT_EQ(RMW_RET_OK, rmw_init_options_fini(&options));
}
