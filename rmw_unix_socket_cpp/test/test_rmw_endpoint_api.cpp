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

#include "test_base.hpp"

#include <functional>

#include "rmw/dynamic_message_type_support.h"
#include "rmw/error_handling.h"
#include "rmw/features.h"
#include "rmw/get_network_flow_endpoints.h"
#include "rmw/network_flow_endpoint_array.h"
#include "rmw/qos_profiles.h"
#include "rmw/serialized_message.h"
#include "rmw/subscription_content_filter_options.h"
#include "rosidl_typesupport_cpp/message_type_support.hpp"
#include "rosidl_typesupport_cpp/service_type_support.hpp"
#include "test_msgs/msg/basic_types.hpp"
#include "test_msgs/srv/basic_types.hpp"

// One endpoint of each kind, all made with a profile whose depth, reliability
// and durability each differ from what this RMW picks for SYSTEM_DEFAULT.
class EndpointApiTest : public RmwUdsNodeTest
{
protected:
  const rosidl_message_type_support_t * msg_ts =
    rosidl_typesupport_cpp::get_message_type_support_handle<test_msgs::msg::BasicTypes>();
  const rosidl_service_type_support_t * srv_ts =
    rosidl_typesupport_cpp::get_service_type_support_handle<test_msgs::srv::BasicTypes>();
  rmw_qos_profile_t qos = rmw_qos_profile_default;
  rmw_publisher_t * pub = nullptr;
  rmw_subscription_t * sub = nullptr;
  rmw_service_t * srv = nullptr;
  rmw_client_t * cli = nullptr;

  void SetUp() override
  {
    RmwUdsNodeTest::SetUp();
    qos.depth = 7;
    qos.reliability = RMW_QOS_POLICY_RELIABILITY_BEST_EFFORT;
    qos.durability = RMW_QOS_POLICY_DURABILITY_TRANSIENT_LOCAL;
    auto pub_opts = rmw_get_default_publisher_options();
    auto sub_opts = rmw_get_default_subscription_options();
    pub = rmw_create_publisher(node, msg_ts, "/endpoint_api", &qos, &pub_opts);
    sub = rmw_create_subscription(node, msg_ts, "/endpoint_api", &qos, &sub_opts);
    srv = rmw_create_service(node, srv_ts, "/endpoint_api_srv", &qos);
    cli = rmw_create_client(node, srv_ts, "/endpoint_api_srv", &qos);
    ASSERT_NE(nullptr, pub);
    ASSERT_NE(nullptr, sub);
    ASSERT_NE(nullptr, srv);
    ASSERT_NE(nullptr, cli);
  }

  void TearDown() override
  {
    if (cli) {EXPECT_EQ(RMW_RET_OK, rmw_destroy_client(node, cli));}
    if (srv) {EXPECT_EQ(RMW_RET_OK, rmw_destroy_service(node, srv));}
    if (sub) {EXPECT_EQ(RMW_RET_OK, rmw_destroy_subscription(node, sub));}
    if (pub) {EXPECT_EQ(RMW_RET_OK, rmw_destroy_publisher(node, pub));}
    RmwUdsNodeTest::TearDown();
  }
};

TEST_F(EndpointApiTest, GetActualQosReportsTheProfileAsCreated)
{
  const struct
  {
    const char * name;
    std::function<rmw_ret_t(rmw_qos_profile_t *)> get;
  } getters[] = {
    {"publisher", [&](rmw_qos_profile_t * q) {return rmw_publisher_get_actual_qos(pub, q);}},
    {"subscription",
      [&](rmw_qos_profile_t * q) {return rmw_subscription_get_actual_qos(sub, q);}},
    {"client request publisher",
      [&](rmw_qos_profile_t * q) {return rmw_client_request_publisher_get_actual_qos(cli, q);}},
    {"client response subscription",
      [&](rmw_qos_profile_t * q) {
        return rmw_client_response_subscription_get_actual_qos(cli, q);
      }},
    {"service request subscription",
      [&](rmw_qos_profile_t * q) {
        return rmw_service_request_subscription_get_actual_qos(srv, q);
      }},
    {"service response publisher",
      [&](rmw_qos_profile_t * q) {return rmw_service_response_publisher_get_actual_qos(srv, q);}},
  };
  for (const auto & g : getters) {
    SCOPED_TRACE(g.name);
    rmw_qos_profile_t actual = rmw_qos_profile_unknown;
    ASSERT_EQ(RMW_RET_OK, g.get(&actual));
    EXPECT_EQ(qos.history, actual.history);
    EXPECT_EQ(qos.depth, actual.depth);
    EXPECT_EQ(qos.reliability, actual.reliability);
    EXPECT_EQ(qos.durability, actual.durability);
    EXPECT_EQ(RMW_RET_INVALID_ARGUMENT, g.get(nullptr));
    rmw_reset_error();
  }
}

// rosbag2 and generic subscriptions take through this call, never through
// rmw_take_serialized_message.
TEST_F(EndpointApiTest, TakeSerializedMessageWithInfoFillsTheInfo)
{
  test_msgs::msg::BasicTypes sent;
  sent.int32_value = 42;
  ASSERT_EQ(RMW_RET_OK, rmw_publish(pub, &sent, nullptr));

  rcutils_allocator_t allocator = rcutils_get_default_allocator();
  rmw_serialized_message_t ser = rmw_get_zero_initialized_serialized_message();
  ASSERT_EQ(RMW_RET_OK, rmw_serialized_message_init(&ser, 0, &allocator));
  bool taken = false;
  rmw_message_info_t info = rmw_get_zero_initialized_message_info();
  EXPECT_EQ(RMW_RET_OK, rmw_take_serialized_message_with_info(sub, &ser, &taken, &info, nullptr));
  ASSERT_TRUE(taken);

  test_msgs::msg::BasicTypes received;
  EXPECT_EQ(RMW_RET_OK, rmw_deserialize(&ser, msg_ts, &received));
  EXPECT_EQ(42, received.int32_value);
  rmw_gid_t pub_gid;
  ASSERT_EQ(RMW_RET_OK, rmw_get_gid_for_publisher(pub, &pub_gid));
  bool same = false;
  EXPECT_EQ(RMW_RET_OK, rmw_compare_gids_equal(&pub_gid, &info.publisher_gid, &same));
  EXPECT_TRUE(same);
  EXPECT_GT(info.source_timestamp, 0);
  EXPECT_GT(info.received_timestamp, 0);
  // rmw_feature_supported says both are filled in.
  EXPECT_NE(RMW_MESSAGE_INFO_SEQUENCE_NUMBER_UNSUPPORTED, info.publication_sequence_number);
  EXPECT_NE(RMW_MESSAGE_INFO_SEQUENCE_NUMBER_UNSUPPORTED, info.reception_sequence_number);

  // Nothing left to take.
  EXPECT_EQ(RMW_RET_OK, rmw_take_serialized_message_with_info(sub, &ser, &taken, &info, nullptr));
  EXPECT_FALSE(taken);

  EXPECT_EQ(
    RMW_RET_INVALID_ARGUMENT,
    rmw_take_serialized_message_with_info(sub, &ser, &taken, nullptr, nullptr));
  rmw_reset_error();
  EXPECT_EQ(RMW_RET_OK, rmw_serialized_message_fini(&ser));
}

TEST_F(EndpointApiTest, ClientGidsAreOursAndDifferPerClient)
{
  rmw_client_t * other = rmw_create_client(node, srv_ts, "/endpoint_api_srv", &qos);
  ASSERT_NE(nullptr, other);
  rmw_gid_t gid, other_gid;
  EXPECT_EQ(RMW_RET_OK, rmw_get_gid_for_client(cli, &gid));
  EXPECT_EQ(RMW_RET_OK, rmw_get_gid_for_client(other, &other_gid));
  EXPECT_EQ(uds_id(), gid.implementation_identifier);
  bool same = true;
  EXPECT_EQ(RMW_RET_OK, rmw_compare_gids_equal(&gid, &other_gid, &same));
  EXPECT_FALSE(same);

  EXPECT_EQ(RMW_RET_INVALID_ARGUMENT, rmw_get_gid_for_client(cli, nullptr));
  rmw_reset_error();
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_client(node, other));
}

// Not rmw_node_assert_liveliness: deprecated in Jazzy and gone from rmw.h after.
TEST_F(EndpointApiTest, PublisherLivelinessAssertionSucceeds)
{
  EXPECT_EQ(RMW_RET_OK, rmw_publisher_assert_liveliness(pub));
}

// As test_rmw_implementation checks it: a best-effort publisher returns at once.
TEST_F(EndpointApiTest, WaitForAllAckedReturnsAtOnce)
{
  EXPECT_EQ(RMW_RET_OK, rmw_publisher_wait_for_all_acked(pub, {0, 0}));
  EXPECT_EQ(RMW_RET_INVALID_ARGUMENT, rmw_publisher_wait_for_all_acked(nullptr, {0, 0}));
  rmw_reset_error();
}

TEST(RmwFeatureTest, FeatureSupportedMatchesWhatTheRmwDoes)
{
  EXPECT_TRUE(rmw_feature_supported(RMW_FEATURE_MESSAGE_INFO_PUBLICATION_SEQUENCE_NUMBER));
  EXPECT_TRUE(rmw_feature_supported(RMW_FEATURE_MESSAGE_INFO_RECEPTION_SEQUENCE_NUMBER));
  // rmw_take_dynamic_message* return RMW_RET_UNSUPPORTED.
  EXPECT_FALSE(rmw_feature_supported(RMW_MIDDLEWARE_SUPPORTS_TYPE_DISCOVERY));
  EXPECT_FALSE(rmw_feature_supported(RMW_MIDDLEWARE_CAN_TAKE_DYNAMIC_MESSAGE));
}

TEST(RmwFeatureTest, SetLogSeverityAcceptsEachSeverity)
{
  // INFO last: the default, for the tests that run after this one.
  for (auto severity : {RMW_LOG_SEVERITY_DEBUG, RMW_LOG_SEVERITY_WARN, RMW_LOG_SEVERITY_ERROR,
      RMW_LOG_SEVERITY_FATAL, RMW_LOG_SEVERITY_INFO})
  {
    EXPECT_EQ(RMW_RET_OK, rmw_set_log_severity(severity)) << severity;
  }
}

// Each call returns what rmw_unsupported.cpp (or the comment at its definition)
// says: no loans, no dynamic messages, no network flows, no content filter, no
// serialized size; the allocation calls succeed and do nothing.
TEST_F(EndpointApiTest, UnsupportedCallsReturnWhatTheyDocument)
{
  rcutils_allocator_t allocator = rcutils_get_default_allocator();
  void * loan = nullptr;
  bool taken = false;
  rmw_message_info_t info = rmw_get_zero_initialized_message_info();
  rmw_publisher_allocation_t pub_alloc;
  rmw_subscription_allocation_t sub_alloc;
  rosidl_dynamic_typesupport_serialization_support_t support{};
  rmw_network_flow_endpoint_array_t flows = rmw_get_zero_initialized_network_flow_endpoint_array();
  rmw_subscription_content_filter_options_t filter =
    rmw_get_zero_initialized_content_filter_options();
  size_t size = 0;

  const struct
  {
    const char * name;
    std::function<rmw_ret_t()> call;
    rmw_ret_t expected;
  } calls[] = {
    {"rmw_borrow_loaned_message",
      [&] {return rmw_borrow_loaned_message(pub, msg_ts, &loan);}, RMW_RET_UNSUPPORTED},
    {"rmw_return_loaned_message_from_publisher",
      [&] {return rmw_return_loaned_message_from_publisher(pub, loan);}, RMW_RET_UNSUPPORTED},
    {"rmw_publish_loaned_message",
      [&] {return rmw_publish_loaned_message(pub, loan, nullptr);}, RMW_RET_UNSUPPORTED},
    {"rmw_take_loaned_message",
      [&] {return rmw_take_loaned_message(sub, &loan, &taken, nullptr);}, RMW_RET_UNSUPPORTED},
    {"rmw_take_loaned_message_with_info",
      [&] {return rmw_take_loaned_message_with_info(sub, &loan, &taken, &info, nullptr);},
      RMW_RET_UNSUPPORTED},
    {"rmw_return_loaned_message_from_subscription",
      [&] {return rmw_return_loaned_message_from_subscription(sub, loan);}, RMW_RET_UNSUPPORTED},
    {"rmw_init_publisher_allocation",
      [&] {return rmw_init_publisher_allocation(msg_ts, nullptr, &pub_alloc);}, RMW_RET_OK},
    {"rmw_fini_publisher_allocation",
      [&] {return rmw_fini_publisher_allocation(&pub_alloc);}, RMW_RET_OK},
    {"rmw_init_subscription_allocation",
      [&] {return rmw_init_subscription_allocation(msg_ts, nullptr, &sub_alloc);}, RMW_RET_OK},
    {"rmw_fini_subscription_allocation",
      [&] {return rmw_fini_subscription_allocation(&sub_alloc);}, RMW_RET_OK},
    {"rmw_take_dynamic_message",
      [&] {return rmw_take_dynamic_message(sub, nullptr, &taken, nullptr);}, RMW_RET_UNSUPPORTED},
    {"rmw_take_dynamic_message_with_info",
      [&] {return rmw_take_dynamic_message_with_info(sub, nullptr, &taken, &info, nullptr);},
      RMW_RET_UNSUPPORTED},
    {"rmw_serialization_support_init",
      [&] {return rmw_serialization_support_init("", &allocator, &support);},
      RMW_RET_UNSUPPORTED},
    {"rmw_publisher_get_network_flow_endpoints",
      [&] {return rmw_publisher_get_network_flow_endpoints(pub, &allocator, &flows);},
      RMW_RET_UNSUPPORTED},
    {"rmw_subscription_get_network_flow_endpoints",
      [&] {return rmw_subscription_get_network_flow_endpoints(sub, &allocator, &flows);},
      RMW_RET_UNSUPPORTED},
    {"rmw_subscription_set_content_filter",
      [&] {return rmw_subscription_set_content_filter(sub, &filter);}, RMW_RET_UNSUPPORTED},
    {"rmw_subscription_get_content_filter",
      [&] {return rmw_subscription_get_content_filter(sub, &allocator, &filter);},
      RMW_RET_UNSUPPORTED},
    {"rmw_get_serialized_message_size",
      [&] {return rmw_get_serialized_message_size(msg_ts, nullptr, &size);},
      RMW_RET_UNSUPPORTED},
  };
  for (const auto & c : calls) {
    EXPECT_EQ(c.expected, c.call()) << c.name;
    rmw_reset_error();
  }
  EXPECT_EQ(nullptr, loan);
  EXPECT_FALSE(taken);
}
