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

#ifndef QOS_HPP_
#define QOS_HPP_

#include <vector>

#include "registry.hpp"
#include "rmw/qos_profiles.h"
#include "rmw/time.h"
#include "rmw/types.h"

namespace rmw_uds
{

enum class QosSide { Publisher, Subscription, Service };

// By total nanoseconds (saturating), since nsec may exceed a second: {0, 2e9} is two seconds.
inline bool qos_time_less(const rmw_time_t & a, const rmw_time_t & b)
{
  return rmw_time_total_nsec(a) < rmw_time_total_nsec(b);
}

inline bool qos_has_best_available(const rmw_qos_profile_t & qos)
{
  const rmw_time_t best = RMW_QOS_DEADLINE_BEST_AVAILABLE;
  return qos.reliability == RMW_QOS_POLICY_RELIABILITY_BEST_AVAILABLE ||
         qos.durability == RMW_QOS_POLICY_DURABILITY_BEST_AVAILABLE ||
         qos.liveliness == RMW_QOS_POLICY_LIVELINESS_BEST_AVAILABLE ||
         rmw_time_equal(qos.deadline, best) || rmw_time_equal(qos.liveliness_lease_duration, best);
}

// The profile this RMW applies: SYSTEM_DEFAULT and unspecified durations get concrete values, so
// get_actual_qos and the graph report what is in effect. BEST_AVAILABLE follows rmw_dds_common:
// a publisher offers the most any existing subscription asks for; a subscription asks no more than
// every existing publisher offers. `peers` holds the resolved QoS of the other side on the topic.
inline rmw_qos_profile_t resolve_qos(
  const rmw_qos_profile_t & qos, QosSide side, const std::vector<rmw_qos_profile_t> & peers = {})
{
  const rmw_time_t infinite = RMW_DURATION_INFINITE;
  const rmw_time_t best = RMW_QOS_DEADLINE_BEST_AVAILABLE;
  bool all_reliable = true, all_transient_local = true, all_manual = true, any_manual = false;
  rmw_time_t max_deadline{0, 0}, min_deadline = infinite, max_lease{0, 0}, min_lease = infinite;
  for (const auto & p : peers) {
    all_reliable &= p.reliability == RMW_QOS_POLICY_RELIABILITY_RELIABLE;
    all_transient_local &= p.durability == RMW_QOS_POLICY_DURABILITY_TRANSIENT_LOCAL;
    const bool manual = p.liveliness == RMW_QOS_POLICY_LIVELINESS_MANUAL_BY_TOPIC;
    all_manual &= manual;
    any_manual |= manual;
    if (qos_time_less(max_deadline, p.deadline)) {max_deadline = p.deadline;}
    if (qos_time_less(p.deadline, min_deadline)) {min_deadline = p.deadline;}
    if (qos_time_less(max_lease, p.liveliness_lease_duration)) {
      max_lease = p.liveliness_lease_duration;
    }
    if (qos_time_less(p.liveliness_lease_duration, min_lease)) {
      min_lease = p.liveliness_lease_duration;
    }
  }
  const bool sub_with_peers = side == QosSide::Subscription && !peers.empty();

  rmw_qos_profile_t r = qos;
  if (r.history == RMW_QOS_POLICY_HISTORY_SYSTEM_DEFAULT) {
    r.history = RMW_QOS_POLICY_HISTORY_KEEP_LAST;
  }
  if (r.depth == 0) {
    r.depth = 10;
  }
  if (r.reliability == RMW_QOS_POLICY_RELIABILITY_SYSTEM_DEFAULT) {
    r.reliability = RMW_QOS_POLICY_RELIABILITY_RELIABLE;
  } else if (r.reliability == RMW_QOS_POLICY_RELIABILITY_BEST_AVAILABLE) {
    r.reliability = side == QosSide::Subscription && !(sub_with_peers && all_reliable) ?
      RMW_QOS_POLICY_RELIABILITY_BEST_EFFORT : RMW_QOS_POLICY_RELIABILITY_RELIABLE;
  }
  if (r.durability == RMW_QOS_POLICY_DURABILITY_SYSTEM_DEFAULT) {
    r.durability = RMW_QOS_POLICY_DURABILITY_VOLATILE;
  } else if (r.durability == RMW_QOS_POLICY_DURABILITY_BEST_AVAILABLE) {
    const bool tl = side == QosSide::Publisher || (sub_with_peers && all_transient_local);
    r.durability = tl ?
      RMW_QOS_POLICY_DURABILITY_TRANSIENT_LOCAL : RMW_QOS_POLICY_DURABILITY_VOLATILE;
  }
  if (r.liveliness == RMW_QOS_POLICY_LIVELINESS_SYSTEM_DEFAULT ||
    r.liveliness == RMW_QOS_POLICY_LIVELINESS_UNKNOWN)
  {
    r.liveliness = RMW_QOS_POLICY_LIVELINESS_AUTOMATIC;
  } else if (r.liveliness == RMW_QOS_POLICY_LIVELINESS_BEST_AVAILABLE) {
    const bool manual =
      (side == QosSide::Publisher && any_manual) || (sub_with_peers && all_manual);
    r.liveliness = manual ?
      RMW_QOS_POLICY_LIVELINESS_MANUAL_BY_TOPIC : RMW_QOS_POLICY_LIVELINESS_AUTOMATIC;
  }
  if (rmw_time_equal(r.deadline, best)) {
    r.deadline = side == QosSide::Publisher ? min_deadline :
      (sub_with_peers ? max_deadline : infinite);
  }
  if (rmw_time_equal(r.liveliness_lease_duration, best)) {
    r.liveliness_lease_duration = side == QosSide::Publisher ? min_lease :
      (sub_with_peers ? max_lease : infinite);
  }
  for (rmw_time_t * t : {&r.deadline, &r.lifespan, &r.liveliness_lease_duration}) {
    if (t->sec == 0 && t->nsec == 0) {
      *t = infinite;
    }
  }
  return r;
}

// The resolved QoS of the endpoints of `peer_type` on `topic`, needed only when `qos` asks for
// BEST_AVAILABLE (empty otherwise, so plain creates skip the registry scan).
inline std::vector<rmw_qos_profile_t> peer_qos(
  void * registry_ptr, const rmw_qos_profile_t & qos, RegistryEntryType peer_type,
  const char * topic)
{
  std::vector<rmw_qos_profile_t> peers;
  if (qos_has_best_available(qos)) {
    for (const auto & e : registry_query(registry_header(registry_ptr), peer_type, topic, nullptr,
      nullptr))
    {
      peers.push_back(e.qos);
    }
  }
  return peers;
}

}  // namespace rmw_uds

#endif  // QOS_HPP_
