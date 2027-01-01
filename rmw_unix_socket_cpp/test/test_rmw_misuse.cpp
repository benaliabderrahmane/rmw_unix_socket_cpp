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

// Calls that break the rmw contract (bad names, unknown QoS, a context used
// out of order, a take_sequence that cannot fit) must fail cleanly, and the
// SYSTEM_DEFAULT QoS values must resolve to concrete policies.

#include "test_base.hpp"

#include "rmw/error_handling.h"
#include "rmw/qos_profiles.h"
#include "rosidl_typesupport_cpp/message_type_support.hpp"
#include "rosidl_typesupport_cpp/service_type_support.hpp"
#include "test_msgs/msg/basic_types.hpp"
#include "test_msgs/srv/basic_types.hpp"

class MisuseTest : public RmwUdsNodeTest
{
protected:
  const rosidl_message_type_support_t * msg_ts =
    rosidl_typesupport_cpp::get_message_type_support_handle<test_msgs::msg::BasicTypes>();
  const rosidl_service_type_support_t * srv_ts =
    rosidl_typesupport_cpp::get_service_type_support_handle<test_msgs::srv::BasicTypes>();
  rmw_publisher_options_t pub_opts = rmw_get_default_publisher_options();
  rmw_subscription_options_t sub_opts = rmw_get_default_subscription_options();

  // Every create call refuses `name` with `qos`.
  void expect_all_creates_fail(const char * name, const rmw_qos_profile_t & qos)
  {
    EXPECT_EQ(nullptr, rmw_create_publisher(node, msg_ts, name, &qos, &pub_opts));
    rmw_reset_error();
    EXPECT_EQ(nullptr, rmw_create_subscription(node, msg_ts, name, &qos, &sub_opts));
    rmw_reset_error();
    EXPECT_EQ(nullptr, rmw_create_service(node, srv_ts, name, &qos));
    rmw_reset_error();
    EXPECT_EQ(nullptr, rmw_create_client(node, srv_ts, name, &qos));
    rmw_reset_error();
  }
};

TEST(MisuseInitOptions, InitTwiceRejected)
{
  rmw_init_options_t options = rmw_get_zero_initialized_init_options();
  ASSERT_EQ(RMW_RET_OK, rmw_init_options_init(&options, rcutils_get_default_allocator()));
  EXPECT_EQ(
    RMW_RET_INVALID_ARGUMENT,
    rmw_init_options_init(&options, rcutils_get_default_allocator()));
  rmw_reset_error();
  EXPECT_EQ(RMW_RET_OK, rmw_init_options_fini(&options));
}

TEST(MisuseInitOptions, CopyNeedsInitializedSrcAndZeroDst)
{
  rmw_init_options_t src = rmw_get_zero_initialized_init_options();
  rmw_init_options_t dst = rmw_get_zero_initialized_init_options();
  EXPECT_EQ(RMW_RET_INVALID_ARGUMENT, rmw_init_options_copy(&src, &dst));
  rmw_reset_error();

  ASSERT_EQ(RMW_RET_OK, rmw_init_options_init(&src, rcutils_get_default_allocator()));
  ASSERT_EQ(RMW_RET_OK, rmw_init_options_init(&dst, rcutils_get_default_allocator()));
  EXPECT_EQ(RMW_RET_INVALID_ARGUMENT, rmw_init_options_copy(&src, &dst));
  rmw_reset_error();
  EXPECT_EQ(RMW_RET_OK, rmw_init_options_fini(&dst));
  EXPECT_EQ(RMW_RET_OK, rmw_init_options_fini(&src));
}

TEST_F(RmwUdsTestBase, InitOnAnInitializedContextRejected)
{
  EXPECT_EQ(RMW_RET_INVALID_ARGUMENT, rmw_init(&options, &context));
  rmw_reset_error();
  // The context is untouched: it still makes nodes.
  rmw_node_t * node = rmw_create_node(&context, "still_alive", "/");
  ASSERT_NE(nullptr, node);
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_node(node));
}

TEST_F(RmwUdsTestBase, ContextFiniBeforeShutdownRejected)
{
  EXPECT_EQ(RMW_RET_INVALID_ARGUMENT, rmw_context_fini(&context));
  rmw_reset_error();
  rmw_node_t * node = rmw_create_node(&context, "still_alive", "/");
  ASSERT_NE(nullptr, node);
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_node(node));
}

TEST_F(RmwUdsTestBase, NodeOnAShutDownContextRejected)
{
  ASSERT_EQ(RMW_RET_OK, rmw_shutdown(&context));
  EXPECT_EQ(nullptr, rmw_create_node(&context, "too_late", "/"));
  rmw_reset_error();
}

TEST_F(RmwUdsTestBase, InvalidNodeNameOrNamespaceRejected)
{
  EXPECT_EQ(nullptr, rmw_create_node(&context, "bad name", "/"));
  rmw_reset_error();
  EXPECT_EQ(nullptr, rmw_create_node(&context, "good_name", "not_absolute"));
  rmw_reset_error();
}

TEST_F(MisuseTest, EmptyEndpointNameRejected)
{
  expect_all_creates_fail("", rmw_qos_profile_default);
}

TEST_F(MisuseTest, InvalidEndpointNameRejected)
{
  expect_all_creates_fail("/bad name", rmw_qos_profile_default);
}

TEST_F(MisuseTest, UnknownQosPolicyRejected)
{
  rmw_qos_profile_t qos = rmw_qos_profile_default;
  qos.reliability = RMW_QOS_POLICY_RELIABILITY_UNKNOWN;
  expect_all_creates_fail("/unknown_qos", qos);
}

TEST_F(MisuseTest, SystemDefaultQosResolvesToConcretePolicies)
{
  const rmw_qos_profile_t qos = rmw_qos_profile_system_default;
  auto expect_resolved = [](const rmw_qos_profile_t & actual) {
      EXPECT_EQ(RMW_QOS_POLICY_HISTORY_KEEP_LAST, actual.history);
      EXPECT_EQ(10u, actual.depth);
      EXPECT_EQ(RMW_QOS_POLICY_RELIABILITY_RELIABLE, actual.reliability);
      EXPECT_EQ(RMW_QOS_POLICY_DURABILITY_VOLATILE, actual.durability);
    };
  rmw_qos_profile_t actual;

  auto * pub = rmw_create_publisher(node, msg_ts, "/sys_default", &qos, &pub_opts);
  ASSERT_NE(nullptr, pub);
  ASSERT_EQ(RMW_RET_OK, rmw_publisher_get_actual_qos(pub, &actual));
  expect_resolved(actual);

  auto * sub = rmw_create_subscription(node, msg_ts, "/sys_default", &qos, &sub_opts);
  ASSERT_NE(nullptr, sub);
  ASSERT_EQ(RMW_RET_OK, rmw_subscription_get_actual_qos(sub, &actual));
  expect_resolved(actual);

  auto * srv = rmw_create_service(node, srv_ts, "/sys_default_srv", &qos);
  ASSERT_NE(nullptr, srv);
  ASSERT_EQ(RMW_RET_OK, rmw_service_request_subscription_get_actual_qos(srv, &actual));
  expect_resolved(actual);

  auto * cli = rmw_create_client(node, srv_ts, "/sys_default_srv", &qos);
  ASSERT_NE(nullptr, cli);
  ASSERT_EQ(RMW_RET_OK, rmw_client_request_publisher_get_actual_qos(cli, &actual));
  expect_resolved(actual);

  EXPECT_EQ(RMW_RET_OK, rmw_destroy_client(node, cli));
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_service(node, srv));
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_subscription(node, sub));
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_publisher(node, pub));
}

TEST_F(MisuseTest, TakeSequenceRejectsZeroCountAndOverCapacity)
{
  auto * sub = rmw_create_subscription(
    node, msg_ts, "/take_seq_bad_count", &rmw_qos_profile_default, &sub_opts);
  ASSERT_NE(nullptr, sub);
  rcutils_allocator_t allocator = rcutils_get_default_allocator();
  rmw_message_sequence_t seq = rmw_get_zero_initialized_message_sequence();
  rmw_message_info_sequence_t infos = rmw_get_zero_initialized_message_info_sequence();
  ASSERT_EQ(RMW_RET_OK, rmw_message_sequence_init(&seq, 2, &allocator));
  ASSERT_EQ(RMW_RET_OK, rmw_message_info_sequence_init(&infos, 1, &allocator));
  test_msgs::msg::BasicTypes msgs[2];
  seq.data[0] = &msgs[0];
  seq.data[1] = &msgs[1];
  size_t taken = 0;

  EXPECT_EQ(RMW_RET_INVALID_ARGUMENT, rmw_take_sequence(sub, 0, &seq, &infos, &taken, nullptr));
  rmw_reset_error();
  // Fits the message sequence (2) but not the info sequence (1).
  EXPECT_EQ(RMW_RET_INVALID_ARGUMENT, rmw_take_sequence(sub, 2, &seq, &infos, &taken, nullptr));
  rmw_reset_error();
  EXPECT_EQ(RMW_RET_INVALID_ARGUMENT, rmw_take_sequence(sub, 3, &seq, &infos, &taken, nullptr));
  rmw_reset_error();
  EXPECT_EQ(RMW_RET_OK, rmw_take_sequence(sub, 1, &seq, &infos, &taken, nullptr));
  EXPECT_EQ(0u, taken);

  EXPECT_EQ(RMW_RET_OK, rmw_message_info_sequence_fini(&infos));
  EXPECT_EQ(RMW_RET_OK, rmw_message_sequence_fini(&seq));
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_subscription(node, sub));
}
