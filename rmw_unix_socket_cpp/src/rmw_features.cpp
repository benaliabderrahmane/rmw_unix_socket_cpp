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
#include "qos.hpp"

#include <cstdio>
#include <string>

#include "rmw/error_handling.h"
#include "rmw/features.h"
#include "rmw/qos_profiles.h"
#include "rmw/rmw.h"

extern "C"
{

const char * rmw_get_implementation_identifier(void)
{
  return rmw_uds::identifier;
}

const char * rmw_get_serialization_format(void)
{
  return rmw_uds::serialization_format;
}

bool rmw_feature_supported(rmw_feature_t feature)
{
  switch (feature) {
    case RMW_FEATURE_MESSAGE_INFO_PUBLICATION_SEQUENCE_NUMBER:
      return true;
    case RMW_FEATURE_MESSAGE_INFO_RECEPTION_SEQUENCE_NUMBER:
      return true;
    default:
      return false;
  }
}

rmw_ret_t rmw_set_log_severity(rmw_log_severity_t severity)
{
  (void)severity;
  return RMW_RET_OK;
}

rmw_ret_t rmw_qos_profile_check_compatible(
  const rmw_qos_profile_t publisher_profile,
  const rmw_qos_profile_t subscription_profile,
  rmw_qos_compatibility_type_t * compatibility,
  char * reason,
  size_t reason_size)
{
  RMW_CHECK_ARGUMENT_FOR_NULL(compatibility, RMW_RET_INVALID_ARGUMENT);
  if (!reason && reason_size != 0) {
    RMW_SET_ERROR_MSG("reason parameter is null, but reason_size parameter is not zero");
    return RMW_RET_INVALID_ARGUMENT;
  }
  std::string why;
  *compatibility = rmw_uds::qos_compatibility(
    publisher_profile, subscription_profile, nullptr, &why);
  if (reason && reason_size > 0) {
    std::snprintf(reason, reason_size, "%s", why.c_str());
  }
  return RMW_RET_OK;
}

}  // extern "C"
