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

#include <chrono>
#include <cstdlib>
#include <cstring>
#include <string>

#include <unistd.h>

#include "../src/registry.hpp"
#include "../src/types.hpp"

#include "test_msgs/msg/basic_types.hpp"

#include "rcutils/strdup.h"
#include "rmw/get_topic_names_and_types.h"
#include "rmw/names_and_types.h"
#include "rmw/qos_profiles.h"
#include "rosidl_typesupport_cpp/message_type_support.hpp"
#if __has_include("rmw/get_service_endpoint_info.h")
#include "rmw/error_handling.h"
#include "rmw/get_service_endpoint_info.h"
#include "rosidl_typesupport_cpp/service_type_support.hpp"
#include "test_msgs/srv/basic_types.hpp"
#endif

TEST_F(RmwUdsNodeTest, GetNodeNames)
{
  rcutils_string_array_t names = rcutils_get_zero_initialized_string_array();
  rcutils_string_array_t namespaces = rcutils_get_zero_initialized_string_array();

  ASSERT_EQ(RMW_RET_OK, rmw_get_node_names(node, &names, &namespaces));
  ASSERT_GE(names.size, 1u);

  // Our test_node should be in the list
  bool found = false;
  for (size_t i = 0; i < names.size; ++i) {
    if (std::string(names.data[i]) == "test_node") {
      found = true;
      EXPECT_STREQ("/test_ns", namespaces.data[i]);
    }
  }
  EXPECT_TRUE(found);

  auto _r1 [[maybe_unused]] = rcutils_string_array_fini(&names);
  auto _r2 [[maybe_unused]] = rcutils_string_array_fini(&namespaces);
}

// Each node reports its own context's enclave: "/test_enclave" for the second
// context, "/" for the fixture's.
TEST_F(RmwUdsNodeTest, GetNodeNamesWithEnclavesReportsEachNodesEnclave)
{
  rcutils_allocator_t allocator = rcutils_get_default_allocator();
  rmw_init_options_t options2 = rmw_get_zero_initialized_init_options();
  ASSERT_EQ(RMW_RET_OK, rmw_init_options_init(&options2, allocator));
  options2.domain_id = domain_id;
  options2.enclave = rcutils_strdup("/test_enclave", allocator);
  ASSERT_NE(nullptr, options2.enclave);
  rmw_context_t context2 = rmw_get_zero_initialized_context();
  ASSERT_EQ(RMW_RET_OK, rmw_init(&options2, &context2));
  rmw_node_t * node2 = rmw_create_node(&context2, "enclave_node", "/test_ns");
  ASSERT_NE(nullptr, node2);

  rcutils_string_array_t names = rcutils_get_zero_initialized_string_array();
  rcutils_string_array_t namespaces = rcutils_get_zero_initialized_string_array();
  rcutils_string_array_t enclaves = rcutils_get_zero_initialized_string_array();
  ASSERT_EQ(
    RMW_RET_OK, rmw_get_node_names_with_enclaves(node, &names, &namespaces, &enclaves));
  ASSERT_EQ(names.size, enclaves.size);
  // Counted per node: one node reported twice must not stand in for another.
  int enclave_node_seen = 0;
  int test_node_seen = 0;
  for (size_t i = 0; i < names.size; ++i) {
    if (std::string(namespaces.data[i]) != "/test_ns") {
      continue;
    }
    if (std::string(names.data[i]) == "enclave_node") {
      EXPECT_STREQ("/test_enclave", enclaves.data[i]);
      ++enclave_node_seen;
    } else if (std::string(names.data[i]) == "test_node") {
      EXPECT_STREQ("/", enclaves.data[i]);
      ++test_node_seen;
    }
  }
  EXPECT_EQ(1, enclave_node_seen);
  EXPECT_EQ(1, test_node_seen);

  auto _r1 [[maybe_unused]] = rcutils_string_array_fini(&names);
  auto _r2 [[maybe_unused]] = rcutils_string_array_fini(&namespaces);
  auto _r3 [[maybe_unused]] = rcutils_string_array_fini(&enclaves);
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_node(node2));
  EXPECT_EQ(RMW_RET_OK, rmw_shutdown(&context2));
  EXPECT_EQ(RMW_RET_OK, rmw_context_fini(&context2));
  EXPECT_EQ(RMW_RET_OK, rmw_init_options_fini(&options2));
}

// rmw_context_fini drops the endpoints its context never destroyed. The
// publisher is a seeded registry slot carrying the context's id in GID bytes
// 8-15, as rmw_create_publisher writes it: a real publisher left undestroyed
// would leak its heap state under ASAN.
TEST_F(RmwUdsNodeTest, ContextFiniDropsItsUndestroyedEndpoints)
{
  rcutils_allocator_t allocator = rcutils_get_default_allocator();
  rmw_init_options_t options2 = rmw_get_zero_initialized_init_options();
  ASSERT_EQ(RMW_RET_OK, rmw_init_options_init(&options2, allocator));
  options2.domain_id = domain_id;
  options2.enclave = rcutils_strdup("/", allocator);
  ASSERT_NE(nullptr, options2.enclave);
  rmw_context_t context2 = rmw_get_zero_initialized_context();
  ASSERT_EQ(RMW_RET_OK, rmw_init(&options2, &context2));
  auto * ctx2 = reinterpret_cast<rmw_uds::UdsContext *>(context2.impl);

  const char * topic = "/context_fini_drops_endpoints";
  rmw_uds::RegistryEntry entry;
  std::memset(&entry, 0, sizeof(entry));
  entry.type = rmw_uds::ENTRY_PUBLISHER;
  entry.pid = getpid();
  std::memcpy(entry.gid + 8, &ctx2->context_id, sizeof(ctx2->context_id));
  std::strncpy(entry.topic_name, topic, sizeof(entry.topic_name) - 1);
  ASSERT_GE(rmw_uds::registry_add(rmw_uds::registry_header(ctx2->registry_ptr), entry), 0);

  size_t count = 0;
  ASSERT_EQ(RMW_RET_OK, rmw_count_publishers(node, topic, &count));
  EXPECT_EQ(1u, count);

  EXPECT_EQ(RMW_RET_OK, rmw_shutdown(&context2));
  EXPECT_EQ(RMW_RET_OK, rmw_context_fini(&context2));
  EXPECT_EQ(RMW_RET_OK, rmw_init_options_fini(&options2));

  ASSERT_EQ(RMW_RET_OK, rmw_count_publishers(node, topic, &count));
  EXPECT_EQ(0u, count);
}

// registry_cleanup_stale walks every live slot and stats /proc/<pid> for each
// one. That is garbage collection, and it must not run on every graph query.
//
// Private domain: the assertions below are negatives on shared registry state,
// and domain 99 is one machine-global segment that every fixture-based test
// binary sweeps unthrottled at rmw_init — under parallel ctest that reclaims
// the ghost mid-test. (94-98 are taken by the other binaries, 99 by fixtures.)
class RmwUdsGraphThrottleTest : public RmwUdsNodeTest
{
protected:
  RmwUdsGraphThrottleTest() {domain_id = 93;}
};

TEST_F(RmwUdsGraphThrottleTest, GraphQueryThrottlesStaleCleanup)
{
  auto * nd = static_cast<rmw_uds::UdsNode *>(node->data);
  auto * header = rmw_uds::registry_header(nd->context->registry_ptr);

  // A PID that cannot be running, so cleanup_stale sees the entry as dead.
  constexpr pid_t DEAD_PID = 2147483000;
  auto add_ghost = [&](const char * name) {
      rmw_uds::RegistryEntry e;
      std::memset(&e, 0, sizeof(e));
      e.type = rmw_uds::ENTRY_NODE;
      e.pid = DEAD_PID;
      std::strncpy(e.node_name, name, sizeof(e.node_name) - 1);
      return rmw_uds::registry_add(header, e);
    };

  auto graph_lists = [&](const char * name) {
      rcutils_string_array_t names = rcutils_get_zero_initialized_string_array();
      rcutils_string_array_t namespaces = rcutils_get_zero_initialized_string_array();
      EXPECT_EQ(RMW_RET_OK, rmw_get_node_names(node, &names, &namespaces));
      bool found = false;
      for (size_t i = 0; i < names.size; ++i) {
        if (std::string(names.data[i]) == name) {
          found = true;
        }
      }
      auto _r1 [[maybe_unused]] = rcutils_string_array_fini(&names);
      auto _r2 [[maybe_unused]] = rcutils_string_array_fini(&namespaces);
      return found;
    };

  auto steady_ns = [] {
      return std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now().time_since_epoch()).count();
    };

  // Age the stamp past the interval so the first query sweeps regardless of
  // how recently rmw_init dated its own sweep.
  nd->context->last_cleanup_ns.store(
    steady_ns() - 2 * 1000000000LL, std::memory_order_relaxed);
  const int32_t first = add_ghost("ghost_first");
  ASSERT_GE(first, 0);
  EXPECT_FALSE(graph_lists("ghost_first")) <<
    "the first graph query should still reclaim dead slots";

  // Re-arm the throttle deterministically rather than racing the 1 s interval
  // against the wall clock (a slow/sanitized run can lose that race).
  nd->context->last_cleanup_ns.store(steady_ns(), std::memory_order_relaxed);

  // A second dead slot added now must survive: the sweep is throttled, so the
  // very next query does not pay for another full stat() pass.
  const int32_t second = add_ghost("ghost_second");
  ASSERT_GE(second, 0);
  EXPECT_TRUE(graph_lists("ghost_second")) <<
    "cleanup_stale ran again right away; the throttle is not in effect";

  // And the sweep must resume once the interval has passed — "once per process
  // lifetime" would satisfy the two assertions above. Age the stamp again
  // instead of sleeping through the interval.
  nd->context->last_cleanup_ns.store(
    steady_ns() - 2 * 1000000000LL, std::memory_order_relaxed);
  EXPECT_FALSE(graph_lists("ghost_second")) <<
    "the sweep never resumed after the throttle interval passed";

  // A failed assertion above strands a ghost in the persistent segment; remove
  // unconditionally (no-op for slots the sweeps already reclaimed — nothing
  // else writes this private domain, so the indices cannot have been reused).
  rmw_uds::registry_remove(header, first);
  rmw_uds::registry_remove(header, second);
}

TEST_F(RmwUdsNodeTest, CountPublishersAndSubscribers)
{
  auto * ts = rosidl_typesupport_cpp::get_message_type_support_handle<
    test_msgs::msg::BasicTypes>();
  rmw_qos_profile_t qos;
  std::memset(&qos, 0, sizeof(qos));
  qos.history = RMW_QOS_POLICY_HISTORY_KEEP_LAST;
  qos.depth = 10;
  qos.reliability = RMW_QOS_POLICY_RELIABILITY_RELIABLE;
  qos.durability = RMW_QOS_POLICY_DURABILITY_VOLATILE;

  // Initially zero
  size_t count = 99;
  EXPECT_EQ(RMW_RET_OK, rmw_count_publishers(node, "/graph_topic", &count));
  EXPECT_EQ(0u, count);

  EXPECT_EQ(RMW_RET_OK, rmw_count_subscribers(node, "/graph_topic", &count));
  EXPECT_EQ(0u, count);

  // Create publisher
  auto pub_opts = rmw_get_default_publisher_options();
  auto * pub = rmw_create_publisher(node, ts, "/graph_topic", &qos, &pub_opts);
  ASSERT_NE(nullptr, pub);

  EXPECT_EQ(RMW_RET_OK, rmw_count_publishers(node, "/graph_topic", &count));
  EXPECT_EQ(1u, count);

  // Create subscription
  auto sub_opts = rmw_get_default_subscription_options();
  auto * sub = rmw_create_subscription(node, ts, "/graph_topic", &qos, &sub_opts);
  ASSERT_NE(nullptr, sub);

  EXPECT_EQ(RMW_RET_OK, rmw_count_subscribers(node, "/graph_topic", &count));
  EXPECT_EQ(1u, count);

  // Cleanup
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_subscription(node, sub));
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_publisher(node, pub));

  // Counts should be zero again
  EXPECT_EQ(RMW_RET_OK, rmw_count_publishers(node, "/graph_topic", &count));
  EXPECT_EQ(0u, count);
}

TEST_F(RmwUdsNodeTest, GetTopicNamesAndTypes)
{
  auto * ts = rosidl_typesupport_cpp::get_message_type_support_handle<
    test_msgs::msg::BasicTypes>();
  rmw_qos_profile_t qos;
  std::memset(&qos, 0, sizeof(qos));
  qos.history = RMW_QOS_POLICY_HISTORY_KEEP_LAST;
  qos.depth = 10;
  qos.reliability = RMW_QOS_POLICY_RELIABILITY_RELIABLE;
  qos.durability = RMW_QOS_POLICY_DURABILITY_VOLATILE;

  auto pub_opts = rmw_get_default_publisher_options();
  auto * pub = rmw_create_publisher(node, ts, "/typed_topic", &qos, &pub_opts);
  ASSERT_NE(nullptr, pub);

  rcutils_allocator_t alloc = rcutils_get_default_allocator();
  rmw_names_and_types_t names_types = rmw_get_zero_initialized_names_and_types();
  ASSERT_EQ(RMW_RET_OK, rmw_get_topic_names_and_types(node, &alloc, false, &names_types));

  bool found = false;
  for (size_t i = 0; i < names_types.names.size; ++i) {
    if (std::string(names_types.names.data[i]) == "/typed_topic") {
      found = true;
      ASSERT_GE(names_types.types[i].size, 1u);
    }
  }
  EXPECT_TRUE(found);

  auto _r3 [[maybe_unused]] = rmw_names_and_types_fini(&names_types);
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_publisher(node, pub));
}

TEST_F(RmwUdsNodeTest, CompareGidsEqual)
{
  rmw_gid_t gid1, gid2;
  std::memset(&gid1, 0, sizeof(gid1));
  std::memset(&gid2, 0, sizeof(gid2));
  gid1.implementation_identifier = rmw_get_implementation_identifier();
  gid2.implementation_identifier = rmw_get_implementation_identifier();
  gid1.data[0] = 1;
  gid2.data[0] = 1;

  bool result = false;
  EXPECT_EQ(RMW_RET_OK, rmw_compare_gids_equal(&gid1, &gid2, &result));
  EXPECT_TRUE(result);

  gid2.data[0] = 2;
  EXPECT_EQ(RMW_RET_OK, rmw_compare_gids_equal(&gid1, &gid2, &result));
  EXPECT_FALSE(result);
}

#if __has_include("rmw/get_service_endpoint_info.h")
// Services and clients report the history and depth they were created with,
// as publishers and subscriptions do.
TEST_F(RmwUdsNodeTest, InfoByServiceReportsHistoryAndDepth)
{
  auto * ts = rosidl_typesupport_cpp::get_service_type_support_handle<
    test_msgs::srv::BasicTypes>();
  rmw_qos_profile_t qos = rmw_qos_profile_services_default;
  qos.history = RMW_QOS_POLICY_HISTORY_KEEP_LAST;
  qos.depth = 7;
  auto * srv = rmw_create_service(node, ts, "/info_by_service", &qos);
  auto * cli = rmw_create_client(node, ts, "/info_by_service", &qos);
  ASSERT_NE(nullptr, srv);
  ASSERT_NE(nullptr, cli);

  rcutils_allocator_t alloc = rcutils_get_default_allocator();
  for (bool servers : {true, false}) {
    auto info = rmw_get_zero_initialized_service_endpoint_info_array();
    ASSERT_EQ(
      RMW_RET_OK, servers ?
      rmw_get_servers_info_by_service(node, &alloc, "/info_by_service", false, &info) :
      rmw_get_clients_info_by_service(node, &alloc, "/info_by_service", false, &info));
    ASSERT_EQ(1u, info.size);
    EXPECT_EQ(RMW_QOS_POLICY_HISTORY_KEEP_LAST, info.info_array[0].qos_profiles[0].history);
    EXPECT_EQ(7u, info.info_array[0].qos_profiles[0].depth);
    EXPECT_EQ(RMW_RET_OK, rmw_service_endpoint_info_array_fini(&info, &alloc));
  }

  EXPECT_EQ(RMW_RET_OK, rmw_destroy_client(node, cli));
  EXPECT_EQ(RMW_RET_OK, rmw_destroy_service(node, srv));
}

// Allocates while *state is positive, counting it down, then fails.
static void * allocate_then_fail(size_t size, void * state)
{
  auto * left = static_cast<int *>(state);
  return (*left)-- > 0 ? std::malloc(size) : nullptr;
}

// The array is allocated and the first name copy fails: that failure is
// reported as RMW_RET_BAD_ALLOC, not RMW_RET_ERROR.
TEST_F(RmwUdsNodeTest, InfoByServiceReportsBadAllocFromSetters)
{
  auto * ts = rosidl_typesupport_cpp::get_service_type_support_handle<
    test_msgs::srv::BasicTypes>();
  auto * srv = rmw_create_service(node, ts, "/info_by_service_oom", &rmw_qos_profile_services_default);
  ASSERT_NE(nullptr, srv);

  int left = 1;
  rcutils_allocator_t alloc = rcutils_get_default_allocator();
  alloc.allocate = allocate_then_fail;
  alloc.state = &left;
  auto info = rmw_get_zero_initialized_service_endpoint_info_array();
  EXPECT_EQ(
    RMW_RET_BAD_ALLOC,
    rmw_get_servers_info_by_service(node, &alloc, "/info_by_service_oom", false, &info));
  EXPECT_EQ(nullptr, info.info_array);
  rmw_reset_error();

  EXPECT_EQ(RMW_RET_OK, rmw_destroy_service(node, srv));
}

// A valid allocator may return null for a zero-size request.
static void * null_for_zero_allocate(size_t size, void *)
{
  return size ? std::malloc(size) : nullptr;
}

// With no endpoint the result is empty and nothing is allocated, as rmw_dds_common returns it.
TEST_F(RmwUdsNodeTest, InfoByServiceWithoutEndpointsAllocatesNothing)
{
  rcutils_allocator_t alloc = rcutils_get_default_allocator();
  alloc.allocate = null_for_zero_allocate;
  for (bool servers : {true, false}) {
    auto info = rmw_get_zero_initialized_service_endpoint_info_array();
    EXPECT_EQ(
      RMW_RET_OK, servers ?
      rmw_get_servers_info_by_service(node, &alloc, "/no_such_service", false, &info) :
      rmw_get_clients_info_by_service(node, &alloc, "/no_such_service", false, &info));
    EXPECT_EQ(0u, info.size);
    EXPECT_EQ(nullptr, info.info_array);
  }
  rmw_reset_error();
}
#endif
