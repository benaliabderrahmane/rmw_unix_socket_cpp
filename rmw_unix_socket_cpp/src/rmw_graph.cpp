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

#include "identifier.hpp"
#include "registry.hpp"
#include "types.hpp"
#include "validate.hpp"

#include <chrono>
#include <cstring>
#include <map>
#include <new>
#include <set>
#include <string>
#include <vector>

#include "rcutils/strdup.h"
#include "rmw/check_type_identifiers_match.h"
#include "rmw/error_handling.h"
#include "rmw/get_node_info_and_types.h"
#if __has_include("rmw/get_service_endpoint_info.h")
#include "rmw/get_service_endpoint_info.h"
#endif
#include "rmw/get_service_names_and_types.h"
#include "rmw/get_topic_endpoint_info.h"
#include "rmw/get_topic_names_and_types.h"
#include "rmw/names_and_types.h"
#include "rmw/rmw.h"
#include "rmw/sanity_checks.h"
#include "rmw/topic_endpoint_info_array.h"
#include "rmw/topic_endpoint_info.h"

static rmw_uds::UdsContext * get_context(const rmw_node_t * node)
{
  if (!node->data) {
    return nullptr;
  }
  auto * nd = static_cast<rmw_uds::UdsNode *>(node->data);
  return nd->context;
}

static int64_t steady_now_ns()
{
  return std::chrono::duration_cast<std::chrono::nanoseconds>(
    std::chrono::steady_clock::now().time_since_epoch()).count();
}

// Shortest gap between two stale-slot sweeps in one context.
static constexpr int64_t CLEANUP_MIN_INTERVAL_NS = 1000000000;  // 1 s

// Reclaiming slots whose owner died is garbage collection: it walks every live
// entry and stats /proc/<pid> for each one. Running that on every graph query
// made a single call cost tens of milliseconds on a large registry, and a tool
// polling the graph paid it several times a second whether or not anything had
// changed. Sweep at most once per interval instead.
//
// This does not weaken any guarantee. A graph query can already return an
// entity whose owner died a microsecond after the sweep that vetted it, so the
// answer was never a liveness statement to begin with; the throttle only
// widens a window that was always open. The observable cost is crash-detection
// latency: reclaiming a dead process's slots — and with them the doorbell
// rings and latched-cache teardown only a sweep produces — now lags up to one
// interval per polling context. The full-registry path in registry_add still
// sweeps unconditionally: there it is the last resort before entity creation
// fails, and also a recurring retry path (a graph wait whose doorbell
// registration failed on a full registry retries registry_add every wait).
static void maybe_cleanup_stale(rmw_uds::UdsContext * ctx, rmw_uds::RegistryHeader * header)
{
  const int64_t now = steady_now_ns();
  int64_t last = ctx->last_cleanup_ns.load(std::memory_order_relaxed);
  if (now - last < CLEANUP_MIN_INTERVAL_NS) {
    return;
  }
  // Whoever wins the CAS sweeps; the others skip rather than queue up behind
  // it, which is the pile-up this change exists to remove.
  if (!ctx->last_cleanup_ns.compare_exchange_strong(
      last, now, std::memory_order_relaxed, std::memory_order_relaxed))
  {
    return;
  }
  rmw_uds::registry_cleanup_stale(header);
}

static std::vector<rmw_uds::RegistryQueryResult> query_all(
  rmw_uds::UdsContext * ctx,
  rmw_uds::RegistryEntryType type,
  const char * topic = nullptr,
  const char * node_name = nullptr,
  const char * node_ns = nullptr)
{
  auto * header = rmw_uds::registry_header(ctx->registry_ptr);
  // Lock-free: cleanup_stale + query both use the per-slot seqlock protocol
  // and may safely run concurrently with other readers/writers.
  maybe_cleanup_stale(ctx, header);
  return rmw_uds::registry_query(header, type, topic, node_name, node_ns);
}

// Helper: build names_and_types from a map of topic -> set<type>
static rmw_ret_t fill_names_and_types(
  const std::map<std::string, std::set<std::string>> & topic_types,
  rcutils_allocator_t * allocator,
  rmw_names_and_types_t * names_and_types)
{
  auto ret = rmw_names_and_types_init(names_and_types, topic_types.size(), allocator);
  if (ret != RMW_RET_OK) {return ret;}

  size_t idx = 0;
  for (const auto & [topic, types] : topic_types) {
    names_and_types->names.data[idx] = rcutils_strdup(topic.c_str(), *allocator);
    if (!names_and_types->names.data[idx]) {
      auto _r [[maybe_unused]] = rmw_names_and_types_fini(names_and_types);
      RMW_SET_ERROR_MSG("failed to allocate topic name");
      return RMW_RET_BAD_ALLOC;
    }

    auto ret2 = rcutils_string_array_init(
      &names_and_types->types[idx], types.size(), allocator);
    if (ret2 != RCUTILS_RET_OK) {
      auto _r [[maybe_unused]] = rmw_names_and_types_fini(names_and_types);
      return RMW_RET_ERROR;
    }

    size_t tidx = 0;
    for (const auto & t : types) {
      names_and_types->types[idx].data[tidx] = rcutils_strdup(t.c_str(), *allocator);
      if (!names_and_types->types[idx].data[tidx]) {
        auto _r [[maybe_unused]] = rmw_names_and_types_fini(names_and_types);
        RMW_SET_ERROR_MSG("failed to allocate type name");
        return RMW_RET_BAD_ALLOC;
      }
      tidx++;
    }
    idx++;
  }
  return RMW_RET_OK;
}

extern "C"
{

// One registry query for names, namespaces and (when non-null) enclaves, so the
// three arrays always describe the same set of nodes.
static rmw_ret_t get_node_names_impl(
  const rmw_node_t * node,
  rcutils_string_array_t * node_names,
  rcutils_string_array_t * node_namespaces,
  rcutils_string_array_t * enclaves)
{
  auto * ctx = get_context(node);
  auto nodes = query_all(ctx, rmw_uds::ENTRY_NODE);

  rcutils_allocator_t alloc = rcutils_get_default_allocator();
  auto fini_all = [&]() {
      auto _rn [[maybe_unused]] = rcutils_string_array_fini(node_names);
      auto _rns [[maybe_unused]] = rcutils_string_array_fini(node_namespaces);
      if (enclaves) {
        auto _re [[maybe_unused]] = rcutils_string_array_fini(enclaves);
      }
    };
  if (rcutils_string_array_init(node_names, nodes.size(), &alloc) != RCUTILS_RET_OK ||
    rcutils_string_array_init(node_namespaces, nodes.size(), &alloc) != RCUTILS_RET_OK ||
    (enclaves && rcutils_string_array_init(enclaves, nodes.size(), &alloc) != RCUTILS_RET_OK))
  {
    fini_all();
    return RMW_RET_ERROR;
  }

  for (size_t i = 0; i < nodes.size(); ++i) {
    node_names->data[i] = rcutils_strdup(nodes[i].node_name.c_str(), alloc);
    node_namespaces->data[i] = rcutils_strdup(nodes[i].node_namespace.c_str(), alloc);
    // Node slots keep the enclave in topic_name (see rmw_create_node).
    if (enclaves) {
      enclaves->data[i] = rcutils_strdup(nodes[i].topic_name.c_str(), alloc);
    }
    if (!node_names->data[i] || !node_namespaces->data[i] || (enclaves && !enclaves->data[i])) {
      fini_all();
      RMW_SET_ERROR_MSG("failed to allocate node name/namespace/enclave");
      return RMW_RET_BAD_ALLOC;
    }
  }

  return RMW_RET_OK;
}

rmw_ret_t rmw_get_node_names(
  const rmw_node_t * node,
  rcutils_string_array_t * node_names,
  rcutils_string_array_t * node_namespaces)
{
  RMW_CHECK_ARGUMENT_FOR_NULL(node, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(node_names, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(node_namespaces, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_TYPE_IDENTIFIERS_MATCH(
    node, node->implementation_identifier,
    rmw_uds::identifier, return RMW_RET_INCORRECT_RMW_IMPLEMENTATION);
  if (rmw_check_zero_rmw_string_array(node_names) != RMW_RET_OK ||
    rmw_check_zero_rmw_string_array(node_namespaces) != RMW_RET_OK)
  {
    return RMW_RET_INVALID_ARGUMENT;
  }
  return get_node_names_impl(node, node_names, node_namespaces, nullptr);
}

rmw_ret_t rmw_get_node_names_with_enclaves(
  const rmw_node_t * node,
  rcutils_string_array_t * node_names,
  rcutils_string_array_t * node_namespaces,
  rcutils_string_array_t * enclaves)
{
  RMW_CHECK_ARGUMENT_FOR_NULL(node, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(node_names, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(node_namespaces, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(enclaves, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_TYPE_IDENTIFIERS_MATCH(
    node, node->implementation_identifier,
    rmw_uds::identifier, return RMW_RET_INCORRECT_RMW_IMPLEMENTATION);
  if (rmw_check_zero_rmw_string_array(node_names) != RMW_RET_OK ||
    rmw_check_zero_rmw_string_array(node_namespaces) != RMW_RET_OK ||
    rmw_check_zero_rmw_string_array(enclaves) != RMW_RET_OK)
  {
    return RMW_RET_INVALID_ARGUMENT;
  }
  return get_node_names_impl(node, node_names, node_namespaces, enclaves);
}

rmw_ret_t rmw_count_publishers(
  const rmw_node_t * node,
  const char * topic_name,
  size_t * count)
{
  RMW_CHECK_ARGUMENT_FOR_NULL(node, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(topic_name, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(count, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_TYPE_IDENTIFIERS_MATCH(
    node, node->implementation_identifier,
    rmw_uds::identifier, return RMW_RET_INCORRECT_RMW_IMPLEMENTATION);

  auto name_ret = rmw_uds::check_topic_name(topic_name);
  if (name_ret != RMW_RET_OK) {return name_ret;}

  auto * ctx = get_context(node);
  auto pubs = query_all(ctx, rmw_uds::ENTRY_PUBLISHER, topic_name);
  *count = pubs.size();
  return RMW_RET_OK;
}

rmw_ret_t rmw_count_subscribers(
  const rmw_node_t * node,
  const char * topic_name,
  size_t * count)
{
  RMW_CHECK_ARGUMENT_FOR_NULL(node, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(topic_name, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(count, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_TYPE_IDENTIFIERS_MATCH(
    node, node->implementation_identifier,
    rmw_uds::identifier, return RMW_RET_INCORRECT_RMW_IMPLEMENTATION);

  auto name_ret = rmw_uds::check_topic_name(topic_name);
  if (name_ret != RMW_RET_OK) {return name_ret;}

  auto * ctx = get_context(node);
  auto subs = query_all(ctx, rmw_uds::ENTRY_SUBSCRIPTION, topic_name);
  *count = subs.size();
  return RMW_RET_OK;
}

rmw_ret_t rmw_count_clients(
  const rmw_node_t * node,
  const char * service_name,
  size_t * count)
{
  RMW_CHECK_ARGUMENT_FOR_NULL(node, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(service_name, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(count, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_TYPE_IDENTIFIERS_MATCH(
    node, node->implementation_identifier,
    rmw_uds::identifier, return RMW_RET_INCORRECT_RMW_IMPLEMENTATION);

  auto name_ret = rmw_uds::check_topic_name(service_name);
  if (name_ret != RMW_RET_OK) {return name_ret;}

  auto * ctx = get_context(node);
  auto clients = query_all(ctx, rmw_uds::ENTRY_CLIENT, service_name);
  *count = clients.size();
  return RMW_RET_OK;
}

rmw_ret_t rmw_count_services(
  const rmw_node_t * node,
  const char * service_name,
  size_t * count)
{
  RMW_CHECK_ARGUMENT_FOR_NULL(node, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(service_name, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(count, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_TYPE_IDENTIFIERS_MATCH(
    node, node->implementation_identifier,
    rmw_uds::identifier, return RMW_RET_INCORRECT_RMW_IMPLEMENTATION);

  auto name_ret = rmw_uds::check_topic_name(service_name);
  if (name_ret != RMW_RET_OK) {return name_ret;}

  auto * ctx = get_context(node);
  auto services = query_all(ctx, rmw_uds::ENTRY_SERVICE, service_name);
  *count = services.size();
  return RMW_RET_OK;
}

rmw_ret_t rmw_get_topic_names_and_types(
  const rmw_node_t * node,
  rcutils_allocator_t * allocator,
  bool no_demangle,
  rmw_names_and_types_t * topic_names_and_types)
{
  (void)no_demangle;
  RMW_CHECK_ARGUMENT_FOR_NULL(node, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(allocator, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(topic_names_and_types, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_TYPE_IDENTIFIERS_MATCH(
    node, node->implementation_identifier,
    rmw_uds::identifier, return RMW_RET_INCORRECT_RMW_IMPLEMENTATION);
  RCUTILS_CHECK_ALLOCATOR_WITH_MSG(
    allocator, "allocator argument is invalid", return RMW_RET_INVALID_ARGUMENT);
  if (rmw_names_and_types_check_zero(topic_names_and_types) != RMW_RET_OK) {
    return RMW_RET_INVALID_ARGUMENT;
  }

  auto * ctx = get_context(node);
  auto pubs = query_all(ctx, rmw_uds::ENTRY_PUBLISHER);
  auto subs = query_all(ctx, rmw_uds::ENTRY_SUBSCRIPTION);

  std::map<std::string, std::set<std::string>> topic_types;
  for (const auto & p : pubs) {
    topic_types[p.topic_name].insert(p.type_name);
  }
  for (const auto & s : subs) {
    topic_types[s.topic_name].insert(s.type_name);
  }

  return fill_names_and_types(topic_types, allocator, topic_names_and_types);
}

rmw_ret_t rmw_get_service_names_and_types(
  const rmw_node_t * node,
  rcutils_allocator_t * allocator,
  rmw_names_and_types_t * service_names_and_types)
{
  RMW_CHECK_ARGUMENT_FOR_NULL(node, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(allocator, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(service_names_and_types, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_TYPE_IDENTIFIERS_MATCH(
    node, node->implementation_identifier,
    rmw_uds::identifier, return RMW_RET_INCORRECT_RMW_IMPLEMENTATION);
  RCUTILS_CHECK_ALLOCATOR_WITH_MSG(
    allocator, "allocator argument is invalid", return RMW_RET_INVALID_ARGUMENT);
  if (rmw_names_and_types_check_zero(service_names_and_types) != RMW_RET_OK) {
    return RMW_RET_INVALID_ARGUMENT;
  }

  auto * ctx = get_context(node);
  auto services = query_all(ctx, rmw_uds::ENTRY_SERVICE);
  auto clients = query_all(ctx, rmw_uds::ENTRY_CLIENT);

  std::map<std::string, std::set<std::string>> service_types;
  for (const auto & s : services) {
    service_types[s.topic_name].insert(s.type_name);
  }
  for (const auto & c : clients) {
    service_types[c.topic_name].insert(c.type_name);
  }

  return fill_names_and_types(service_types, allocator, service_names_and_types);
}

// Helper for get_*_names_and_types_by_node
static rmw_ret_t get_names_types_by_node(
  const rmw_node_t * node,
  rcutils_allocator_t * allocator,
  const char * node_name,
  const char * node_namespace,
  rmw_names_and_types_t * names_and_types,
  rmw_uds::RegistryEntryType entry_type)
{
  RMW_CHECK_ARGUMENT_FOR_NULL(node, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(allocator, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(node_name, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(node_namespace, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(names_and_types, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_TYPE_IDENTIFIERS_MATCH(
    node, node->implementation_identifier,
    rmw_uds::identifier, return RMW_RET_INCORRECT_RMW_IMPLEMENTATION);
  RCUTILS_CHECK_ALLOCATOR_WITH_MSG(
    allocator, "allocator argument is invalid", return RMW_RET_INVALID_ARGUMENT);
  if (!rmw_uds::node_name_ok(node_name, node_namespace)) {
    return RMW_RET_INVALID_ARGUMENT;
  }
  if (rmw_names_and_types_check_zero(names_and_types) != RMW_RET_OK) {
    return RMW_RET_INVALID_ARGUMENT;
  }

  auto * ctx = get_context(node);
  if (query_all(ctx, rmw_uds::ENTRY_NODE, nullptr, node_name, node_namespace).empty()) {
    RMW_SET_ERROR_MSG_WITH_FORMAT_STRING(
      "cannot find node '%s' in namespace '%s'", node_name, node_namespace);
    return RMW_RET_NODE_NAME_NON_EXISTENT;
  }
  auto results = query_all(ctx, entry_type, nullptr, node_name, node_namespace);

  std::map<std::string, std::set<std::string>> topic_types;
  for (const auto & r : results) {
    topic_types[r.topic_name].insert(r.type_name);
  }

  return fill_names_and_types(topic_types, allocator, names_and_types);
}

rmw_ret_t rmw_get_subscriber_names_and_types_by_node(
  const rmw_node_t * node,
  rcutils_allocator_t * allocator,
  const char * node_name,
  const char * node_namespace,
  bool no_demangle,
  rmw_names_and_types_t * topic_names_and_types)
{
  (void)no_demangle;
  return get_names_types_by_node(
    node, allocator, node_name, node_namespace,
    topic_names_and_types, rmw_uds::ENTRY_SUBSCRIPTION);
}

rmw_ret_t rmw_get_publisher_names_and_types_by_node(
  const rmw_node_t * node,
  rcutils_allocator_t * allocator,
  const char * node_name,
  const char * node_namespace,
  bool no_demangle,
  rmw_names_and_types_t * topic_names_and_types)
{
  (void)no_demangle;
  return get_names_types_by_node(
    node, allocator, node_name, node_namespace,
    topic_names_and_types, rmw_uds::ENTRY_PUBLISHER);
}

rmw_ret_t rmw_get_service_names_and_types_by_node(
  const rmw_node_t * node,
  rcutils_allocator_t * allocator,
  const char * node_name,
  const char * node_namespace,
  rmw_names_and_types_t * service_names_and_types)
{
  return get_names_types_by_node(
    node, allocator, node_name, node_namespace,
    service_names_and_types, rmw_uds::ENTRY_SERVICE);
}

rmw_ret_t rmw_get_client_names_and_types_by_node(
  const rmw_node_t * node,
  rcutils_allocator_t * allocator,
  const char * node_name,
  const char * node_namespace,
  rmw_names_and_types_t * service_names_and_types)
{
  return get_names_types_by_node(
    node, allocator, node_name, node_namespace,
    service_names_and_types, rmw_uds::ENTRY_CLIENT);
}

rmw_ret_t rmw_get_publishers_info_by_topic(
  const rmw_node_t * node,
  rcutils_allocator_t * allocator,
  const char * topic_name,
  bool no_mangle,
  rmw_topic_endpoint_info_array_t * publishers_info)
{
  (void)no_mangle;
  RMW_CHECK_ARGUMENT_FOR_NULL(node, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(allocator, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(topic_name, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(publishers_info, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_TYPE_IDENTIFIERS_MATCH(
    node, node->implementation_identifier,
    rmw_uds::identifier, return RMW_RET_INCORRECT_RMW_IMPLEMENTATION);
  RCUTILS_CHECK_ALLOCATOR_WITH_MSG(
    allocator, "allocator argument is invalid", return RMW_RET_INVALID_ARGUMENT);
  if (rmw_topic_endpoint_info_array_check_zero(publishers_info) != RMW_RET_OK) {
    return RMW_RET_INVALID_ARGUMENT;
  }

  auto * ctx = get_context(node);
  auto pubs = query_all(ctx, rmw_uds::ENTRY_PUBLISHER, topic_name);

  auto ret = rmw_topic_endpoint_info_array_init_with_size(publishers_info, pubs.size(), allocator);
  if (ret != RMW_RET_OK) {return ret;}

  for (size_t i = 0; i < pubs.size(); ++i) {
    auto & info = publishers_info->info_array[i];
    rmw_ret_t r;
    r = rmw_topic_endpoint_info_set_node_name(&info, pubs[i].node_name.c_str(), allocator);
    if (r != RMW_RET_OK) {goto fail_pub;}
    r = rmw_topic_endpoint_info_set_node_namespace(&info, pubs[i].node_namespace.c_str(), allocator);
    if (r != RMW_RET_OK) {goto fail_pub;}
    r = rmw_topic_endpoint_info_set_topic_type(&info, pubs[i].type_name.c_str(), allocator);
    if (r != RMW_RET_OK) {goto fail_pub;}
    r = rmw_topic_endpoint_info_set_topic_type_hash(&info, &pubs[i].type_hash);
    if (r != RMW_RET_OK) {goto fail_pub;}
    r = rmw_topic_endpoint_info_set_endpoint_type(&info, RMW_ENDPOINT_PUBLISHER);
    if (r != RMW_RET_OK) {goto fail_pub;}
    r = rmw_topic_endpoint_info_set_qos_profile(&info, &pubs[i].qos);
    if (r != RMW_RET_OK) {goto fail_pub;}
    r = rmw_topic_endpoint_info_set_gid(&info, pubs[i].gid, RMW_GID_STORAGE_SIZE);
    if (r != RMW_RET_OK) {goto fail_pub;}
  }

  return RMW_RET_OK;

fail_pub:
  auto _rp [[maybe_unused]] = rmw_topic_endpoint_info_array_fini(publishers_info, allocator);
  return RMW_RET_ERROR;
}

rmw_ret_t rmw_get_subscriptions_info_by_topic(
  const rmw_node_t * node,
  rcutils_allocator_t * allocator,
  const char * topic_name,
  bool no_mangle,
  rmw_topic_endpoint_info_array_t * subscriptions_info)
{
  (void)no_mangle;
  RMW_CHECK_ARGUMENT_FOR_NULL(node, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(allocator, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(topic_name, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(subscriptions_info, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_TYPE_IDENTIFIERS_MATCH(
    node, node->implementation_identifier,
    rmw_uds::identifier, return RMW_RET_INCORRECT_RMW_IMPLEMENTATION);
  RCUTILS_CHECK_ALLOCATOR_WITH_MSG(
    allocator, "allocator argument is invalid", return RMW_RET_INVALID_ARGUMENT);
  if (rmw_topic_endpoint_info_array_check_zero(subscriptions_info) != RMW_RET_OK) {
    return RMW_RET_INVALID_ARGUMENT;
  }

  auto * ctx = get_context(node);
  auto subs = query_all(ctx, rmw_uds::ENTRY_SUBSCRIPTION, topic_name);

  auto ret = rmw_topic_endpoint_info_array_init_with_size(
    subscriptions_info, subs.size(), allocator);
  if (ret != RMW_RET_OK) {return ret;}

  for (size_t i = 0; i < subs.size(); ++i) {
    auto & info = subscriptions_info->info_array[i];
    rmw_ret_t r;
    r = rmw_topic_endpoint_info_set_node_name(&info, subs[i].node_name.c_str(), allocator);
    if (r != RMW_RET_OK) {goto fail_sub;}
    r = rmw_topic_endpoint_info_set_node_namespace(&info, subs[i].node_namespace.c_str(), allocator);
    if (r != RMW_RET_OK) {goto fail_sub;}
    r = rmw_topic_endpoint_info_set_topic_type(&info, subs[i].type_name.c_str(), allocator);
    if (r != RMW_RET_OK) {goto fail_sub;}
    r = rmw_topic_endpoint_info_set_topic_type_hash(&info, &subs[i].type_hash);
    if (r != RMW_RET_OK) {goto fail_sub;}
    r = rmw_topic_endpoint_info_set_endpoint_type(&info, RMW_ENDPOINT_SUBSCRIPTION);
    if (r != RMW_RET_OK) {goto fail_sub;}
    r = rmw_topic_endpoint_info_set_qos_profile(&info, &subs[i].qos);
    if (r != RMW_RET_OK) {goto fail_sub;}
    r = rmw_topic_endpoint_info_set_gid(&info, subs[i].gid, RMW_GID_STORAGE_SIZE);
    if (r != RMW_RET_OK) {goto fail_sub;}
  }

  return RMW_RET_OK;

fail_sub:
  auto _rs [[maybe_unused]] = rmw_topic_endpoint_info_array_fini(subscriptions_info, allocator);
  return RMW_RET_ERROR;
}

#if __has_include("rmw/get_service_endpoint_info.h")
// Lyrical and later. One endpoint per entity: a service or client is one socket, not a DDS
// request/reply reader-writer pair.
static rmw_ret_t get_info_by_service(
  const rmw_node_t * node,
  rcutils_allocator_t * allocator,
  const char * service_name,
  rmw_service_endpoint_info_array_t * info_array,
  rmw_uds::RegistryEntryType entry_type,
  rmw_endpoint_type_t endpoint_type)
{
  RMW_CHECK_ARGUMENT_FOR_NULL(node, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(allocator, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(service_name, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(info_array, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_TYPE_IDENTIFIERS_MATCH(
    node, node->implementation_identifier,
    rmw_uds::identifier, return RMW_RET_INCORRECT_RMW_IMPLEMENTATION);
  RCUTILS_CHECK_ALLOCATOR_WITH_MSG(
    allocator, "allocator argument is invalid", return RMW_RET_INVALID_ARGUMENT);
  if (rmw_service_endpoint_info_array_check_zero(info_array) != RMW_RET_OK) {
    return RMW_RET_INVALID_ARGUMENT;
  }

  std::vector<rmw_uds::RegistryQueryResult> entries;
  try {
    entries = query_all(get_context(node), entry_type, service_name);
  } catch (const std::bad_alloc &) {
    RMW_SET_ERROR_MSG("out of memory reading the registry");
    return RMW_RET_BAD_ALLOC;
  }
  // Empty result: the zeroed array as given, since an allocator may return null for allocate(0).
  if (entries.empty()) {return RMW_RET_OK;}
  auto ret = rmw_service_endpoint_info_array_init_with_size(info_array, entries.size(), allocator);
  if (ret != RMW_RET_OK) {return ret;}

  for (size_t i = 0; i < entries.size(); ++i) {
    auto & info = info_array->info_array[i];
    const auto & e = entries[i];
    // Each setter's code is kept, so an allocation failure returns RMW_RET_BAD_ALLOC.
    if ((ret = rmw_service_endpoint_info_set_node_name(&info, e.node_name.c_str(), allocator)) ||
      (ret = rmw_service_endpoint_info_set_node_namespace(
        &info, e.node_namespace.c_str(), allocator)) ||
      (ret = rmw_service_endpoint_info_set_service_type(&info, e.type_name.c_str(), allocator)) ||
      (ret = rmw_service_endpoint_info_set_service_type_hash(&info, &e.type_hash)) ||
      (ret = rmw_service_endpoint_info_set_endpoint_type(&info, endpoint_type)) ||
      (ret = rmw_service_endpoint_info_set_endpoint_count(&info, 1)) ||
      (ret = rmw_service_endpoint_info_set_gids(
        &info, e.gid, 1, RMW_GID_STORAGE_SIZE, allocator)) ||
      (ret = rmw_service_endpoint_info_set_qos_profiles(&info, &e.qos, 1, allocator)))
    {
      auto _r [[maybe_unused]] = rmw_service_endpoint_info_array_fini(info_array, allocator);
      return ret;
    }
  }
  return RMW_RET_OK;
}

rmw_ret_t rmw_get_clients_info_by_service(
  const rmw_node_t * node,
  rcutils_allocator_t * allocator,
  const char * service_name,
  bool no_mangle,
  rmw_service_endpoint_info_array_t * clients_info)
{
  (void)no_mangle;
  return get_info_by_service(
    node, allocator, service_name, clients_info, rmw_uds::ENTRY_CLIENT, RMW_ENDPOINT_CLIENT);
}

rmw_ret_t rmw_get_servers_info_by_service(
  const rmw_node_t * node,
  rcutils_allocator_t * allocator,
  const char * service_name,
  bool no_mangle,
  rmw_service_endpoint_info_array_t * servers_info)
{
  (void)no_mangle;
  return get_info_by_service(
    node, allocator, service_name, servers_info, rmw_uds::ENTRY_SERVICE, RMW_ENDPOINT_SERVER);
}
#endif

rmw_ret_t rmw_compare_gids_equal(
  const rmw_gid_t * gid1,
  const rmw_gid_t * gid2,
  bool * result)
{
  RMW_CHECK_ARGUMENT_FOR_NULL(gid1, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(gid2, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_ARGUMENT_FOR_NULL(result, RMW_RET_INVALID_ARGUMENT);
  RMW_CHECK_TYPE_IDENTIFIERS_MATCH(
    gid1, gid1->implementation_identifier,
    rmw_uds::identifier, return RMW_RET_INCORRECT_RMW_IMPLEMENTATION);
  RMW_CHECK_TYPE_IDENTIFIERS_MATCH(
    gid2, gid2->implementation_identifier,
    rmw_uds::identifier, return RMW_RET_INCORRECT_RMW_IMPLEMENTATION);
  *result = (std::memcmp(gid1->data, gid2->data, RMW_GID_STORAGE_SIZE) == 0);
  return RMW_RET_OK;
}

}  // extern "C"
