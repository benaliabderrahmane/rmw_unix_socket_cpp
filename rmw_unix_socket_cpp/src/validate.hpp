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

#ifndef VALIDATE_HPP_
#define VALIDATE_HPP_

#include "rmw/error_handling.h"
#include "rmw/types.h"
#include "rmw/validate_full_topic_name.h"
#include "rmw/validate_namespace.h"
#include "rmw/validate_node_name.h"

namespace rmw_uds
{

// Names come straight from the caller: reject malformed ones as the DDS RMWs do.
inline rmw_ret_t check_topic_name(const char * name)
{
  int result = RMW_TOPIC_VALID;
  rmw_ret_t ret = rmw_validate_full_topic_name(name, &result, nullptr);
  if (ret != RMW_RET_OK) {return ret;}
  if (result != RMW_TOPIC_VALID) {
    RMW_SET_ERROR_MSG_WITH_FORMAT_STRING(
      "name argument is invalid: %s", rmw_full_topic_name_validation_result_string(result));
    return RMW_RET_INVALID_ARGUMENT;
  }
  return RMW_RET_OK;
}

// For the create calls: a topic or service name, unless the QoS opts out of ROS naming.
inline bool endpoint_name_ok(const char * name, const rmw_qos_profile_t & qos)
{
  if (name[0] == '\0') {
    RMW_SET_ERROR_MSG("name argument is an empty string");
    return false;
  }
  return qos.avoid_ros_namespace_conventions || check_topic_name(name) == RMW_RET_OK;
}

inline bool qos_known(const rmw_qos_profile_t & qos)
{
  if (qos.history == RMW_QOS_POLICY_HISTORY_UNKNOWN ||
    qos.reliability == RMW_QOS_POLICY_RELIABILITY_UNKNOWN ||
    qos.durability == RMW_QOS_POLICY_DURABILITY_UNKNOWN ||
    qos.liveliness == RMW_QOS_POLICY_LIVELINESS_UNKNOWN)
  {
    RMW_SET_ERROR_MSG("qos profile has an unknown policy");
    return false;
  }
  return true;
}

inline bool node_name_ok(const char * name, const char * namespace_)
{
  int result = RMW_NODE_NAME_VALID;
  if (rmw_validate_node_name(name, &result, nullptr) != RMW_RET_OK) {return false;}
  if (result != RMW_NODE_NAME_VALID) {
    RMW_SET_ERROR_MSG_WITH_FORMAT_STRING(
      "invalid node name: %s", rmw_node_name_validation_result_string(result));
    return false;
  }
  result = RMW_NAMESPACE_VALID;
  if (rmw_validate_namespace(namespace_, &result, nullptr) != RMW_RET_OK) {return false;}
  if (result != RMW_NAMESPACE_VALID) {
    RMW_SET_ERROR_MSG_WITH_FORMAT_STRING(
      "invalid node namespace: %s", rmw_namespace_validation_result_string(result));
    return false;
  }
  return true;
}

}  // namespace rmw_uds

#endif  // VALIDATE_HPP_
