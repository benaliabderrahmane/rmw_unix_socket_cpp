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

// fork() copies a process with all its endpoints. What a copy stands for - registry
// slots, socket files, shared memory, epoll sets - still belongs to the process that
// created it.

#include "test_base.hpp"

#include <signal.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <filesystem>
#include <mutex>
#include <string>
#include <vector>

#include "rmw/event.h"
#include "rmw/events_statuses/events_statuses.h"
#include "rmw/get_node_info_and_types.h"
#include "rmw/names_and_types.h"
#include "rmw/qos_profiles.h"
#include "rosidl_typesupport_cpp/message_type_support.hpp"
#include "rosidl_typesupport_cpp/service_type_support.hpp"
#include "test_msgs/msg/unbounded_sequences.hpp"
#include "test_msgs/srv/basic_types.hpp"
#include "../src/types.hpp"

using Msg = test_msgs::msg::UnboundedSequences;

static void count_messages(const void * count, size_t n)
{
  *static_cast<std::atomic<size_t> *>(const_cast<void *>(count)) += n;
}

class ForkTest : public RmwUdsNodeTest
{
protected:
  const rosidl_message_type_support_t * type_support =
    rosidl_typesupport_cpp::get_message_type_support_handle<Msg>();
  const rosidl_service_type_support_t * service_type_support =
    rosidl_typesupport_cpp::get_service_type_support_handle<test_msgs::srv::BasicTypes>();

  rmw_publisher_t * create_publisher(const char * topic, const rmw_qos_profile_t & qos)
  {
    const rmw_publisher_options_t opts = rmw_get_default_publisher_options();
    return rmw_create_publisher(node, type_support, topic, &qos, &opts);
  }

  rmw_subscription_t * create_subscription(const char * topic)
  {
    const rmw_subscription_options_t opts = rmw_get_default_subscription_options();
    return rmw_create_subscription(node, type_support, topic, &rmw_qos_profile_default, &opts);
  }

  // What this domain shares with other processes: its files and its endpoints.
  std::vector<std::string> shared_state()
  {
    std::vector<std::string> state;
    const std::string domain = std::to_string(domain_id);
    for (const auto & f : std::filesystem::directory_iterator("/tmp/ros2_uds/" + domain)) {
      state.push_back(f.path().filename());
    }
    for (const auto & f : std::filesystem::directory_iterator("/dev/shm")) {
      const std::string name = f.path().filename();
      if (name.find("_" + domain + "_") != std::string::npos) {
        state.push_back(name);
      }
    }
    size_t publishers = 0, subscriptions = 0, services = 0, clients = 0;
    EXPECT_EQ(RMW_RET_OK, rmw_count_publishers(node, "/latched", &publishers));
    EXPECT_EQ(RMW_RET_OK, rmw_count_subscribers(node, "/topic", &subscriptions));
    EXPECT_EQ(RMW_RET_OK, rmw_count_services(node, "/service", &services));
    EXPECT_EQ(RMW_RET_OK, rmw_count_clients(node, "/service", &clients));
    auto names = rcutils_get_zero_initialized_string_array();
    auto namespaces = rcutils_get_zero_initialized_string_array();
    EXPECT_EQ(RMW_RET_OK, rmw_get_node_names(node, &names, &namespaces));
    state.push_back(
      "publishers " + std::to_string(publishers) + " subscriptions " +
      std::to_string(subscriptions) + " services " + std::to_string(services) + " clients " +
      std::to_string(clients) + " nodes " + std::to_string(names.size));
    EXPECT_EQ(RCUTILS_RET_OK, rcutils_string_array_fini(&names));
    EXPECT_EQ(RCUTILS_RET_OK, rcutils_string_array_fini(&namespaces));
    std::sort(state.begin(), state.end());
    return state;
  }

  // The exit status of a child that runs f(), or -1 if it hung or crashed.
  template<typename F>
  int in_child(F f)
  {
    const pid_t child = fork();
    if (child == 0) {
      alarm(10);
      _exit(f());
    }
    int status = 0;
    return child > 0 && waitpid(child, &status, 0) == child && WIFEXITED(status) ?
           WEXITSTATUS(status) : -1;
  }

  static bool wait_for(const std::atomic<size_t> & count, size_t n)
  {
    for (int i = 0; i < 5000 && count < n; ++i) {
      usleep(1000);
    }
    return count >= n;
  }
};

// As when a script calls os.fork() and its child ends with sys.exit(): the child
// tears down every endpoint it finds.
TEST_F(ForkTest, AChildThatShutsDownLeavesItsParentAlone)
{
  rmw_qos_profile_t latched_qos = rmw_qos_profile_default;
  latched_qos.durability = RMW_QOS_POLICY_DURABILITY_TRANSIENT_LOCAL;
  rmw_publisher_t * latched = create_publisher("/latched", latched_qos);
  rmw_publisher_t * pub = create_publisher("/topic", rmw_qos_profile_default);
  rmw_subscription_t * sub = create_subscription("/topic");
  rmw_service_t * service = rmw_create_service(
    node, service_type_support, "/service", &rmw_qos_profile_services_default);
  rmw_client_t * client = rmw_create_client(
    node, service_type_support, "/service", &rmw_qos_profile_services_default);
  rmw_wait_set_t * wait_set = rmw_create_wait_set(&context, 0);
  ASSERT_TRUE(latched && pub && sub && service && client && wait_set);

  Msg msg;
  msg.uint8_values.assign(100 * 1024, 1);  // through the ring
  ASSERT_EQ(RMW_RET_OK, rmw_publish(pub, &msg, nullptr));
  msg.uint8_values.assign(4096, 1);  // a latched sample in a segment of its own
  ASSERT_EQ(RMW_RET_OK, rmw_publish(latched, &msg, nullptr));

  std::atomic<size_t> received{0};
  std::atomic<size_t> matched{0};
  ASSERT_EQ(
    RMW_RET_OK, rmw_subscription_set_on_new_message_callback(sub, count_messages, &received));
  rmw_event_t event = rmw_get_zero_initialized_event();
  ASSERT_EQ(RMW_RET_OK, rmw_subscription_event_init(&event, sub, RMW_EVENT_SUBSCRIPTION_MATCHED));
  ASSERT_EQ(RMW_RET_OK, rmw_event_set_callback(&event, count_messages, &matched));
  ASSERT_TRUE(wait_for(received, 1));
  ASSERT_TRUE(wait_for(matched, 1));

  const auto before = shared_state();
  {
    // In the child nobody would ever unlock what another thread has locked here.
    auto * ctx = reinterpret_cast<rmw_uds::UdsContext *>(context.impl);
    std::scoped_lock busy(
      ctx->listener_registration_mutex, ctx->listener_mutex, ctx->graph_gcs_mutex,
      ctx->delivery_fds_mutex);
    EXPECT_EQ(
      0, in_child(
        [&] {
          return rmw_event_set_callback(&event, nullptr, nullptr) +
                 rmw_subscription_set_on_new_message_callback(sub, nullptr, nullptr) +
                 rmw_destroy_wait_set(wait_set) +
                 rmw_destroy_client(node, client) +
                 rmw_destroy_service(node, service) +
                 rmw_destroy_subscription(node, sub) +
                 rmw_destroy_publisher(node, pub) +
                 rmw_destroy_publisher(node, latched) +
                 rmw_destroy_node(node) +
                 rmw_shutdown(&context) +
                 rmw_context_fini(&context);
        }));
  }
  EXPECT_EQ(before, shared_state());

  // The listener's epoll set, which no file shows.
  EXPECT_EQ(RMW_RET_OK, rmw_publish(pub, &msg, nullptr));
  EXPECT_TRUE(wait_for(received, 2)) << "the listener no longer watches the subscription";
  rmw_matched_status_t status;
  bool taken = false;
  EXPECT_EQ(RMW_RET_OK, rmw_take_event(&event, &status, &taken));  // or it does not call again
  rmw_publisher_t * other = create_publisher("/topic", rmw_qos_profile_default);
  EXPECT_TRUE(wait_for(matched, 2)) << "the listener no longer watches the doorbell";

  EXPECT_EQ(RMW_RET_OK, rmw_destroy_publisher(node, other));
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_wait_set(wait_set));
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_client(node, client));
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_service(node, service));
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_subscription(node, sub));
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_publisher(node, pub));
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_publisher(node, latched));
}

// The same in a process without callbacks, which has no listener thread.
TEST_F(ForkTest, AChildThatShutsDownWaitsForNoLockOfItsParent)
{
  auto * ctx = reinterpret_cast<rmw_uds::UdsContext *>(context.impl);
  std::lock_guard<std::mutex> busy(ctx->listener_mutex);
  EXPECT_EQ(
    0, in_child(
      [&] {
        return rmw_destroy_node(node) + rmw_shutdown(&context) + rmw_context_fini(&context);
      }));
}

// A process may initialize ROS, fork, and let the child do the work: a daemon does.
TEST_F(ForkTest, AChildCleansUpWhatItCreated)
{
  const auto before = shared_state();
  EXPECT_EQ(
    0, in_child(
      [&] {
        rmw_publisher_t * pub = create_publisher("/topic", rmw_qos_profile_default);
        rmw_subscription_t * sub = create_subscription("/topic");
        std::atomic<size_t> received{0};
        if (!pub || !sub || rmw_subscription_set_on_new_message_callback(
          sub, count_messages, &received) != RMW_RET_OK)
        {
          return 1;
        }
        Msg msg;
        msg.uint8_values.assign(100 * 1024, 1);
        if (rmw_publish(pub, &msg, nullptr) != RMW_RET_OK || !wait_for(received, 1)) {
          return 2;
        }
        if (rmw_destroy_subscription(node, sub) + rmw_destroy_publisher(node, pub) +
          rmw_shutdown(&context) != RMW_RET_OK)
        {
          return 3;
        }
        return shared_state() == before ? 0 : 4;
      }));
  EXPECT_EQ(before, shared_state());
}

// Closing a socket takes it out of an epoll set only if no child still has it open.
// Left in there with a message unread, it is ready for good.
TEST_F(ForkTest, AWaitSleepsWhileAChildKeepsADestroyedSocketOpen)
{
  for (const bool number_reused : {false, true}) {
    SCOPED_TRACE(number_reused ? "its number names a new socket" : "its number is free");
    rmw_wait_set_t * wait_set = rmw_create_wait_set(&context, 0);
    rmw_publisher_t * pub = create_publisher("/topic", rmw_qos_profile_default);
    rmw_subscription_t * sub = create_subscription("/topic");
    ASSERT_TRUE(wait_set && pub && sub);
    const Msg small;
    void * waited_on[] = {sub->data};
    rmw_subscriptions_t subs = {1, waited_on};
    const rmw_time_t no_time = {0, 0};
    ASSERT_EQ(
      RMW_RET_TIMEOUT,
      rmw_wait(&subs, nullptr, nullptr, nullptr, nullptr, wait_set, &no_time));  // arms it
    ASSERT_EQ(RMW_RET_OK, rmw_publish(pub, &small, nullptr));
    const int fd = static_cast<rmw_uds::UdsSubscription *>(sub->data)->socket_fd;

    const pid_t child = fork();
    ASSERT_GE(child, 0);
    if (child == 0) {
      alarm(20);
      for (;;) {pause();}
    }
    EXPECT_EQ(RMW_RET_OK, rmw_destroy_subscription(node, sub));
    sub = number_reused ? create_subscription("/topic") : nullptr;
    if (sub) {
      EXPECT_EQ(fd, static_cast<rmw_uds::UdsSubscription *>(sub->data)->socket_fd);
    }

    waited_on[0] = sub ? sub->data : nullptr;
    struct timespec from, to;
    const rmw_time_t a_while = {0, 300000000};
    clock_gettime(CLOCK_THREAD_CPUTIME_ID, &from);
    EXPECT_EQ(
      RMW_RET_TIMEOUT,
      rmw_wait(&subs, nullptr, nullptr, nullptr, nullptr, wait_set, &a_while));
    clock_gettime(CLOCK_THREAD_CPUTIME_ID, &to);
    const int64_t busy_us =
      (to.tv_sec - from.tv_sec) * 1000000 + (to.tv_nsec - from.tv_nsec) / 1000;
    EXPECT_LT(busy_us, 100000) << "of 300000";

    if (sub) {
      waited_on[0] = sub->data;
      EXPECT_EQ(RMW_RET_OK, rmw_publish(pub, &small, nullptr));
      EXPECT_EQ(
        RMW_RET_OK, rmw_wait(&subs, nullptr, nullptr, nullptr, nullptr, wait_set, &a_while));
      EXPECT_EQ(RMW_RET_OK, rmw_destroy_subscription(node, sub));
    }
    kill(child, SIGKILL);
    waitpid(child, nullptr, 0);
    EXPECT_EQ(RMW_RET_OK, rmw_destroy_publisher(node, pub));
    EXPECT_EQ(RMW_RET_OK, rmw_destroy_wait_set(wait_set));
  }
}
