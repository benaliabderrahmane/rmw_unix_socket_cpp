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

#include <cstring>
#include <map>
#include <string>
#include <vector>

#include "rmw/error_handling.h"
#include "rmw/get_node_info_and_types.h"
#include "rmw/get_service_names_and_types.h"
#include "rmw/get_topic_endpoint_info.h"
#include "rmw/names_and_types.h"
#include "rmw/qos_profiles.h"
#include "rmw/topic_endpoint_info_array.h"
#include "rosidl_typesupport_cpp/message_type_support.hpp"
#include "rosidl_typesupport_cpp/service_type_support.hpp"
#include "test_msgs/msg/basic_types.hpp"
#include "test_msgs/srv/basic_types.hpp"

// A second node owns one endpoint of each kind, and the fixture's node asks
// the graph about them.
class GraphQueryTest : public RmwUdsNodeTest
{
protected:
  rcutils_allocator_t allocator = rcutils_get_default_allocator();
  rmw_qos_profile_t qos = rmw_qos_profile_default;
  rmw_node_t * peer = nullptr;
  rmw_publisher_t * pub = nullptr;
  rmw_subscription_t * sub = nullptr;
  rmw_service_t * srv = nullptr;
  rmw_client_t * cli = nullptr;

  void SetUp() override
  {
    RmwUdsNodeTest::SetUp();
    qos.depth = 7;
    peer = rmw_create_node(&context, "graph_peer", "/graph_ns");
    ASSERT_NE(nullptr, peer);
    auto * msg_ts = rosidl_typesupport_cpp::get_message_type_support_handle<
      test_msgs::msg::BasicTypes>();
    auto * srv_ts = rosidl_typesupport_cpp::get_service_type_support_handle<
      test_msgs::srv::BasicTypes>();
    auto pub_opts = rmw_get_default_publisher_options();
    auto sub_opts = rmw_get_default_subscription_options();
    pub = rmw_create_publisher(peer, msg_ts, "/graph_pub", &qos, &pub_opts);
    sub = rmw_create_subscription(peer, msg_ts, "/graph_sub", &qos, &sub_opts);
    srv = rmw_create_service(peer, srv_ts, "/graph_srv", &qos);
    cli = rmw_create_client(peer, srv_ts, "/graph_cli", &qos);
    ASSERT_NE(nullptr, pub);
    ASSERT_NE(nullptr, sub);
    ASSERT_NE(nullptr, srv);
    ASSERT_NE(nullptr, cli);
  }

  void TearDown() override
  {
    if (cli) {EXPECT_EQ(RMW_RET_OK, rmw_destroy_client(peer, cli));}
    if (srv) {EXPECT_EQ(RMW_RET_OK, rmw_destroy_service(peer, srv));}
    if (sub) {EXPECT_EQ(RMW_RET_OK, rmw_destroy_subscription(peer, sub));}
    if (pub) {EXPECT_EQ(RMW_RET_OK, rmw_destroy_publisher(peer, pub));}
    if (peer) {EXPECT_EQ(RMW_RET_OK, rmw_destroy_node(peer));}
    RmwUdsNodeTest::TearDown();
  }
};

// name -> types, so a test can look one name up.
static std::map<std::string, std::vector<std::string>> to_map(const rmw_names_and_types_t & nt)
{
  std::map<std::string, std::vector<std::string>> out;
  for (size_t i = 0; i < nt.names.size; ++i) {
    auto & types = out[nt.names.data[i]];
    for (size_t j = 0; j < nt.types[i].size; ++j) {
      types.push_back(nt.types[i].data[j]);
    }
  }
  return out;
}

TEST_F(GraphQueryTest, ByNodeQueriesReportOnlyThatNodesEndpoints)
{
  using ByNode = rmw_ret_t (*)(
    const rmw_node_t *, rcutils_allocator_t *, const char *, const char *,
    rmw_names_and_types_t *);
  const struct
  {
    ByNode get;
    const char * name;
    const char * type;
  } queries[] = {
    {[](const rmw_node_t * n, rcutils_allocator_t * a, const char * nn, const char * ns,
      rmw_names_and_types_t * out) {
        return rmw_get_publisher_names_and_types_by_node(n, a, nn, ns, false, out);
      }, "/graph_pub", "test_msgs/msg/BasicTypes"},
    {[](const rmw_node_t * n, rcutils_allocator_t * a, const char * nn, const char * ns,
      rmw_names_and_types_t * out) {
        return rmw_get_subscriber_names_and_types_by_node(n, a, nn, ns, false, out);
      }, "/graph_sub", "test_msgs/msg/BasicTypes"},
    {rmw_get_service_names_and_types_by_node, "/graph_srv", "test_msgs/srv/BasicTypes"},
    {rmw_get_client_names_and_types_by_node, "/graph_cli", "test_msgs/srv/BasicTypes"},
  };
  for (const auto & q : queries) {
    SCOPED_TRACE(q.name);
    rmw_names_and_types_t nt = rmw_get_zero_initialized_names_and_types();
    ASSERT_EQ(RMW_RET_OK, q.get(node, &allocator, "graph_peer", "/graph_ns", &nt));
    using Types = std::vector<std::string>;
    EXPECT_EQ((std::map<std::string, Types>{{q.name, Types{q.type}}}), to_map(nt));
    EXPECT_EQ(RMW_RET_OK, rmw_names_and_types_fini(&nt));

    // The asking node owns no endpoint.
    ASSERT_EQ(RMW_RET_OK, q.get(node, &allocator, "test_node", "/test_ns", &nt));
    EXPECT_EQ(0u, nt.names.size);
    EXPECT_EQ(RMW_RET_OK, rmw_names_and_types_fini(&nt));

    EXPECT_EQ(
      RMW_RET_NODE_NAME_NON_EXISTENT,
      q.get(node, &allocator, "no_such_node", "/graph_ns", &nt));
    rmw_reset_error();
  }
}

TEST_F(GraphQueryTest, ServiceNamesAndTypesListServicesAndClientsButNoTopics)
{
  rmw_names_and_types_t nt = rmw_get_zero_initialized_names_and_types();
  ASSERT_EQ(RMW_RET_OK, rmw_get_service_names_and_types(node, &allocator, &nt));
  auto services = to_map(nt);
  EXPECT_EQ(RMW_RET_OK, rmw_names_and_types_fini(&nt));

  using Types = std::vector<std::string>;
  EXPECT_EQ(Types{"test_msgs/srv/BasicTypes"}, services["/graph_srv"]);
  EXPECT_EQ(Types{"test_msgs/srv/BasicTypes"}, services["/graph_cli"]);
  EXPECT_EQ(0u, services.count("/graph_pub"));
  EXPECT_EQ(0u, services.count("/graph_sub"));
}

TEST_F(GraphQueryTest, InfoByTopicDescribesEachEndpoint)
{
  rmw_gid_t pub_gid;
  ASSERT_EQ(RMW_RET_OK, rmw_get_gid_for_publisher(pub, &pub_gid));

  auto expect_endpoint = [&](const rmw_topic_endpoint_info_t & info, rmw_endpoint_type_t kind) {
      EXPECT_STREQ("graph_peer", info.node_name);
      EXPECT_STREQ("/graph_ns", info.node_namespace);
      EXPECT_STREQ("test_msgs/msg/BasicTypes", info.topic_type);
      EXPECT_EQ(kind, info.endpoint_type);
      EXPECT_EQ(qos.history, info.qos_profile.history);
      EXPECT_EQ(qos.depth, info.qos_profile.depth);
      EXPECT_EQ(qos.reliability, info.qos_profile.reliability);
      EXPECT_EQ(qos.durability, info.qos_profile.durability);
    };

  rmw_topic_endpoint_info_array_t info = rmw_get_zero_initialized_topic_endpoint_info_array();
  ASSERT_EQ(
    RMW_RET_OK, rmw_get_publishers_info_by_topic(node, &allocator, "/graph_pub", false, &info));
  ASSERT_EQ(1u, info.size);
  expect_endpoint(info.info_array[0], RMW_ENDPOINT_PUBLISHER);
  EXPECT_EQ(0, std::memcmp(pub_gid.data, info.info_array[0].endpoint_gid, RMW_GID_STORAGE_SIZE));
  EXPECT_EQ(RMW_RET_OK, rmw_topic_endpoint_info_array_fini(&info, &allocator));

  ASSERT_EQ(
    RMW_RET_OK,
    rmw_get_subscriptions_info_by_topic(node, &allocator, "/graph_sub", false, &info));
  ASSERT_EQ(1u, info.size);
  expect_endpoint(info.info_array[0], RMW_ENDPOINT_SUBSCRIPTION);
  EXPECT_EQ(RMW_RET_OK, rmw_topic_endpoint_info_array_fini(&info, &allocator));

  // A topic with a subscription but no publisher.
  ASSERT_EQ(
    RMW_RET_OK, rmw_get_publishers_info_by_topic(node, &allocator, "/graph_sub", false, &info));
  EXPECT_EQ(0u, info.size);
  EXPECT_EQ(RMW_RET_OK, rmw_topic_endpoint_info_array_fini(&info, &allocator));
}
