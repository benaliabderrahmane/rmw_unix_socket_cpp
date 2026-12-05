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

#include <algorithm>
#include <cstdio>
#include <string>
#include <vector>

#include "registry.hpp"
#include "rmw/qos_policy_kind.h"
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

// DDS compatibility rules (rmw_dds_common's qos_profile_check_compatible): ERROR when the publisher
// offers less than the subscription requests, WARNING when a policy that is not resolved yet
// (system default, unknown, best available) on either side may turn out incompatible.
// `kind` gets the first incompatible policy; `reason`, when given, collects every finding,
// truncated to `reason_size` and always NUL-terminated. Allocates nothing, as
// rmw_qos_profile_check_compatible promises. Unspecified durations mean "none".
inline rmw_qos_compatibility_type_t qos_compatibility(
  const rmw_qos_profile_t & pub, const rmw_qos_profile_t & sub,
  rmw_qos_policy_kind_t * kind = nullptr, char * reason = nullptr, size_t reason_size = 0)
{
  rmw_qos_compatibility_type_t result = RMW_QOS_COMPATIBILITY_OK;
  size_t used = 0;
  if (reason && reason_size > 0) {
    reason[0] = '\0';
  }
  auto note = [&](const char * why) {
      if (!reason || used + 1 >= reason_size) {
        return;
      }
      const int n = std::snprintf(reason + used, reason_size - used, "%s%s", used ? "; " : "", why);
      if (n > 0) {
        used = std::min(used + static_cast<size_t>(n), reason_size - 1);
      }
    };
  auto error = [&](rmw_qos_policy_kind_t k, const char * why) {
      if (result != RMW_QOS_COMPATIBILITY_ERROR && kind) {*kind = k;}
      result = RMW_QOS_COMPATIBILITY_ERROR;
      note(why);
    };
  // A subscription accepts a publisher whose period is no longer than its own.
  // BEST_AVAILABLE compares as the nearly infinite value it is, as in rmw_dds_common.
  auto shorter = [&](rmw_time_t s, rmw_time_t p) {
      const rmw_time_t infinite = RMW_DURATION_INFINITE;
      if (s.sec == 0 && s.nsec == 0) {s = infinite;}
      if (p.sec == 0 && p.nsec == 0) {p = infinite;}
      return qos_time_less(s, p);
    };
  if (pub.reliability == RMW_QOS_POLICY_RELIABILITY_BEST_EFFORT &&
    sub.reliability == RMW_QOS_POLICY_RELIABILITY_RELIABLE)
  {
    error(RMW_QOS_POLICY_RELIABILITY, "best effort publisher and reliable subscription");
  }
  if (pub.durability == RMW_QOS_POLICY_DURABILITY_VOLATILE &&
    sub.durability == RMW_QOS_POLICY_DURABILITY_TRANSIENT_LOCAL)
  {
    error(RMW_QOS_POLICY_DURABILITY, "volatile publisher and transient local subscription");
  }
  if (shorter(sub.deadline, pub.deadline)) {
    error(RMW_QOS_POLICY_DEADLINE, "subscription deadline is shorter than the publisher's");
  }
  if (pub.liveliness == RMW_QOS_POLICY_LIVELINESS_AUTOMATIC &&
    sub.liveliness == RMW_QOS_POLICY_LIVELINESS_MANUAL_BY_TOPIC)
  {
    error(RMW_QOS_POLICY_LIVELINESS, "automatic publisher and manual by topic subscription");
  }
  if (shorter(sub.liveliness_lease_duration, pub.liveliness_lease_duration)) {
    // Reported as liveliness, as DDS does: it has no separate lease policy.
    error(
      RMW_QOS_POLICY_LIVELINESS,
      "subscription liveliness lease duration is shorter than the publisher's");
  }
  // Warnings follow the errors in `reason`, as rmw's API describes the buffer
  // (rmw_dds_common stops at an error); they never weaken an ERROR.
  auto unresolved_rel = [](rmw_qos_reliability_policy_t p) {
      return p == RMW_QOS_POLICY_RELIABILITY_SYSTEM_DEFAULT ||
             p == RMW_QOS_POLICY_RELIABILITY_UNKNOWN ||
             p == RMW_QOS_POLICY_RELIABILITY_BEST_AVAILABLE;
    };
  auto unresolved_dur = [](rmw_qos_durability_policy_t p) {
      return p == RMW_QOS_POLICY_DURABILITY_SYSTEM_DEFAULT ||
             p == RMW_QOS_POLICY_DURABILITY_UNKNOWN ||
             p == RMW_QOS_POLICY_DURABILITY_BEST_AVAILABLE;
    };
  auto unresolved_live = [](rmw_qos_liveliness_policy_t p) {
      return p == RMW_QOS_POLICY_LIVELINESS_SYSTEM_DEFAULT ||
             p == RMW_QOS_POLICY_LIVELINESS_UNKNOWN ||
             p == RMW_QOS_POLICY_LIVELINESS_BEST_AVAILABLE;
    };
  auto warn = [&](bool cond, const char * why) {
      if (cond) {
        if (result != RMW_QOS_COMPATIBILITY_ERROR) {
          result = RMW_QOS_COMPATIBILITY_WARNING;
        }
        note(why);
      }
    };
  warn(
    (unresolved_rel(pub.reliability) && unresolved_rel(sub.reliability)) ||
    (unresolved_rel(pub.reliability) && sub.reliability == RMW_QOS_POLICY_RELIABILITY_RELIABLE) ||
    (unresolved_rel(sub.reliability) && pub.reliability == RMW_QOS_POLICY_RELIABILITY_BEST_EFFORT),
    "reliability is not resolved yet and may be incompatible");
  warn(
    (unresolved_dur(pub.durability) && unresolved_dur(sub.durability)) ||
    (unresolved_dur(pub.durability) &&
    sub.durability == RMW_QOS_POLICY_DURABILITY_TRANSIENT_LOCAL) ||
    (unresolved_dur(sub.durability) && pub.durability == RMW_QOS_POLICY_DURABILITY_VOLATILE),
    "durability is not resolved yet and may be incompatible");
  warn(
    (unresolved_live(pub.liveliness) && unresolved_live(sub.liveliness)) ||
    (unresolved_live(pub.liveliness) &&
    sub.liveliness == RMW_QOS_POLICY_LIVELINESS_MANUAL_BY_TOPIC) ||
    (unresolved_live(sub.liveliness) && pub.liveliness == RMW_QOS_POLICY_LIVELINESS_AUTOMATIC),
    "liveliness is not resolved yet and may be incompatible");
  return result;
}

// A publisher and a subscription on one topic match when their types agree and
// their QoS is compatible, as with DDS: only matched endpoints exchange data.
inline bool endpoints_match(
  const std::string & pub_type, const rmw_qos_profile_t & pub_qos,
  const std::string & sub_type, const rmw_qos_profile_t & sub_qos)
{
  return pub_type == sub_type &&
         qos_compatibility(pub_qos, sub_qos) != RMW_QOS_COMPATIBILITY_ERROR;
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
