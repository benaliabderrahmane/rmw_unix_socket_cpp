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

#ifndef RMW_UNIX_SOCKET_CPP__REGISTRY_HPP_
#define RMW_UNIX_SOCKET_CPP__REGISTRY_HPP_

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>
#include <vector>

#include <pthread.h>
#include <sys/types.h>

#include "rmw/types.h"
#include "rosidl_runtime_c/type_hash.h"

namespace rmw_uds
{

static constexpr uint32_t REGISTRY_MAX_ENTRIES = 32768;
// Layout v3: per-slot seqlock + atomic state. No global mutex on hot paths.
// Layout v4: adds a monotonic high_water_slot bound to the header so query and
// cleanup scan only the used slot prefix instead of all REGISTRY_MAX_ENTRIES.
// Layout v5: adds the doorbell_bits bitmap to the header so ring_doorbells
// visits only doorbell slots instead of every slot below high_water_slot.
// Layout v6: adds liveliness, deadline, lifespan, lease duration and the type
// hash to every slot, so graph queries report the full QoS profile and type.
static constexpr uint32_t REGISTRY_VERSION = 6;

enum RegistryEntryType : uint8_t
{
  ENTRY_EMPTY = 0,
  ENTRY_NODE,
  ENTRY_PUBLISHER,
  ENTRY_SUBSCRIPTION,
  ENTRY_SERVICE,
  ENTRY_CLIENT,
  // Per-context wakeup socket (see ring_doorbells in registry.cpp): rung with
  // one octet after every registry mutation so a blocked rmw_wait re-checks
  // the registry. Additive: no slot layout change, and type-filtered queries
  // never match it, so it is invisible to graph introspection.
  ENTRY_DOORBELL,
  // Transient claim state: someone owns the slot but its payload is not in a
  // publishable state — either an adder has not yet committed its payload, or
  // a remover has not yet finished erasing it. Readers treat it like
  // ENTRY_EMPTY, and try_add_once only ever claims from ENTRY_EMPTY, so a slot
  // parked here is neither observable nor reusable. Never stored in a
  // RegistryEntry; lives only in the slot's atomic state field, so it costs no
  // struct layout.
  ENTRY_RESERVED = 0xFF,
};

// User-facing struct, passed to registry_add. Plain data, no atomics.
struct RegistryEntry
{
  RegistryEntryType type;
  uint8_t pad[3];
  pid_t pid;
  uint8_t gid[16];
  char node_name[256];
  char node_namespace[256];
  char topic_name[256];
  char type_name[256];
  char socket_path[108];
  uint8_t qos_reliability;
  uint8_t qos_durability;
  uint8_t qos_history;
  uint8_t pad2;
  uint32_t qos_depth;
  // v6. The durations are rmw_time_t copied bytewise: a uint64_t member would
  // be misaligned in either this struct or the slot (their payloads sit 4 bytes apart).
  uint8_t qos_liveliness;
  uint8_t type_hash_version;
  uint8_t type_hash[32];
  uint8_t pad3[2];
  uint8_t qos_deadline[16];
  uint8_t qos_lifespan[16];
  uint8_t qos_lease_duration[16];
  uint8_t pad4[4];
};

// Shm-mapped layout guard (see RegistryEntrySlot below). These structs are
// copied byte-for-byte through shared memory; the offsets below depend only on
// the Linux ABI (pid_t == 4) and the fixed char-array sizes. A change here must
// bump REGISTRY_VERSION.
static_assert(sizeof(RegistryEntry) == 1252, "RegistryEntry shm layout changed");
static_assert(offsetof(RegistryEntry, type) == 0, "RegistryEntry layout changed");
static_assert(offsetof(RegistryEntry, pid) == 4, "RegistryEntry layout changed");
static_assert(offsetof(RegistryEntry, gid) == 8, "RegistryEntry layout changed");
static_assert(offsetof(RegistryEntry, node_name) == 24, "RegistryEntry layout changed");
static_assert(offsetof(RegistryEntry, qos_depth) == 1160, "RegistryEntry layout changed");

// Internal slot layout as stored in shared memory. Implements a per-slot
// seqlock + atomic state machine so readers never need a global mutex.
//
// Protocol (writer):
//   1. CAS state EMPTY -> RESERVED       (claims the slot; readers treat as EMPTY)
//   2. seq.fetch_add(1, acq_rel)         -> seq becomes odd (write in progress)
//      atomic_thread_fence(release)      -> payload stores stay after the odd seq
//   3. relaxed atomic stores of the payload fields (shm_store_relaxed)
//   4. seq.fetch_add(1, acq_rel)         -> seq becomes even (snapshot stable)
//   5. state.store(target_type, release) -> publishes the committed payload
//   6. generation.fetch_add(1, acq_rel)  -> wakes cached readers
//
// Protocol (reader):
//   1. s1 = seq.load(acquire); if (s1 & 1) skip slot (writer in progress)
//   2. st = state.load(acquire); if (st == EMPTY) skip
//   3. relaxed atomic loads of the payload into a local snapshot (shm_load_relaxed)
//      atomic_thread_fence(acquire)      -> pairs with the writer's release fence
//   4. s2 = seq.load(acquire); if (s1 != s2) retry (bounded retries, then skip)
//
// The payload accesses in steps 3 must be atomic: a plain memcpy racing a
// writer is a data race, undefined behaviour even though step 4 discards the
// torn copy. Relaxed is enough; the fences and seq give the ordering.
//
// Protocol (remove):
//   1. CAS seq <even, as read> -> odd    (claims removal, begins teardown;
//                                         loses race or slot rewritten => abort)
//   2. state.store(RESERVED)             -> readers past step 4 skip the zeroed slot
//   3. copy out socket_path; zero the payload with relaxed atomic stores
//   4. seq.fetch_add(1)                  -> end teardown
//   5. state.store(EMPTY, release)       -> only now is the slot reusable
//   6. generation.fetch_add(1)
//   7. unlink(socket_path)               -> syscall, deliberately after step 5
//
// Step 1 claims by seq, not by state: a slot removed and re-added with the same
// type since the remover read it shows the same state but a later seq.
//
// Step 5 must follow the teardown, not replace step 2: a slot published as
// EMPTY while its payload is still being erased can be claimed by a concurrent
// add, whose fresh payload the teardown then zeroes and whose live socket it
// unlinks — leaving a slot with a valid type but an empty node_name that
// cleanup_stale can never reclaim (it skips pid == 0).
//
// All atomics are lock-free + address-free (std::atomic<u8/u32>::is_always_lock_free
// is true on every Linux target we support), so they work across process
// boundaries via the shared mmap.
struct RegistryEntrySlot
{
  std::atomic<uint32_t> seq;     // even = stable, odd = mid-write
  std::atomic<uint8_t> state;    // RegistryEntryType
  uint8_t pad[3];
  pid_t pid;
  uint8_t gid[16];
  char node_name[256];
  char node_namespace[256];
  char topic_name[256];
  char type_name[256];
  char socket_path[108];
  uint8_t qos_reliability;
  uint8_t qos_durability;
  uint8_t qos_history;
  uint8_t pad2;
  uint32_t qos_depth;
  uint8_t qos_liveliness;
  uint8_t type_hash_version;
  uint8_t type_hash[32];
  uint8_t pad3[2];
  uint8_t qos_deadline[16];
  uint8_t qos_lifespan[16];
  uint8_t qos_lease_duration[16];
  uint8_t pad4[4];
};

// Shm-mapped layout guard: RegistryEntrySlot is mapped across processes; DESIGN
// pins it at 1256 bytes. The seqlock head (seq + state + pad) makes it 4 bytes
// larger than RegistryEntry. sizeof(pthread_mutex_t) is NOT asserted (libc/arch
// specific), so RegistryHeader's total size is intentionally left unguarded.
static_assert(sizeof(RegistryEntrySlot) == 1256, "RegistryEntrySlot shm layout changed");
static_assert(offsetof(RegistryEntrySlot, seq) == 0, "RegistryEntrySlot layout changed");
static_assert(offsetof(RegistryEntrySlot, state) == 4, "RegistryEntrySlot layout changed");
static_assert(offsetof(RegistryEntrySlot, pid) == 8, "RegistryEntrySlot layout changed");
static_assert(offsetof(RegistryEntrySlot, gid) == 12, "RegistryEntrySlot layout changed");
static_assert(offsetof(RegistryEntrySlot, node_name) == 28, "RegistryEntrySlot layout changed");
static_assert(offsetof(RegistryEntrySlot, qos_depth) == 1164, "RegistryEntrySlot layout changed");

struct RegistryHeader
{
  std::atomic<uint32_t> version;
  uint32_t max_entries;
  std::atomic<uint64_t> generation;
  // Reserved: nothing initializes or locks it (builds up to 0.6.0 initialized
  // it, never locked it). A flock on the shm file serializes creation
  // (registry_open); the field keeps the header layout unchanged.
  pthread_mutex_t init_mutex;
  // Monotonic upper bound on used slot indices: max(idx)+1 ever stored. Lets
  // query/cleanup scan only [0, high_water_slot) instead of all max_entries.
  // Only grows; over-scan is always safe, so reads need no strict ordering.
  std::atomic<uint32_t> high_water_slot;
  // Bit i set = slot i may hold an ENTRY_DOORBELL. Set before the adding
  // generation bump, cleared while the remover still holds the slot RESERVED,
  // so a mutation sees every doorbell registered before its own bump. A set
  // bit is only a hint: ring_doorbells re-checks the slot's type under its
  // seqlock, as it did when it scanned every slot.
  std::atomic<uint64_t> doorbell_bits[REGISTRY_MAX_ENTRIES / 64];
};

// Header layout guard: only the integer prefix is asserted. The total size
// depends on sizeof(pthread_mutex_t), which is libc/arch specific, so it is
// deliberately not pinned here (DESIGN documents 56 bytes for glibc/x86_64).
static_assert(offsetof(RegistryHeader, version) == 0, "RegistryHeader layout changed");
static_assert(offsetof(RegistryHeader, max_entries) == 4, "RegistryHeader layout changed");
static_assert(offsetof(RegistryHeader, generation) == 8, "RegistryHeader layout changed");
static_assert(offsetof(RegistryHeader, init_mutex) == 16, "RegistryHeader layout changed");

// Open or create the shared memory registry for the given domain_id.
// Returns fd >= 0 on success, sets *out_ptr and *out_size.
int registry_open(
  size_t domain_id, void ** out_ptr, size_t * out_size);

// Close the shared memory registry.
void registry_close(int fd, void * ptr, size_t size);

// Add an entry. Lock-free. Returns slot index or -1 if no slot is free (after
// attempting to reclaim stale slots) or its pages cannot be committed: a full
// /dev/shm, or MADV_POPULATE_WRITE refused in a mapping the open did not commit
// whole.
int32_t registry_add(RegistryHeader * header, const RegistryEntry & entry);

// Remove an entry by index. Lock-free. No-op if index is out of range or
// the slot is already empty.
void registry_remove(RegistryHeader * header, int32_t index);

// Remove every endpoint slot this process created from the context `context_id`
// (the GID's bytes 8-15). Only this process can remove or reuse those slots.
void registry_remove_context(RegistryHeader * header, pid_t pid, uint64_t context_id);

// Sweep the registry, removing slots whose owning PID is no longer alive
// (per /proc/<pid>). Lock-free; safe to call concurrently with add/remove.
void registry_cleanup_stale(RegistryHeader * header);

// Current generation counter. Bumped on every successful add/remove.
uint64_t registry_generation(RegistryHeader * header);

// Query helpers — return matching entries.
struct RegistryQueryResult
{
  std::string node_name;
  std::string node_namespace;
  std::string topic_name;
  std::string type_name;
  std::string socket_path;
  uint8_t gid[16];
  RegistryEntryType type;
  rmw_qos_profile_t qos;
  rosidl_type_hash_t type_hash;
};

// Fill an entry's QoS fields and type hash (type_hash may be null: zeros).
void registry_entry_set_qos(
  RegistryEntry & entry, const rmw_qos_profile_t & qos, const rosidl_type_hash_t * type_hash);

// Iterate all slots and return entries matching all non-null filters.
// type_filter == ENTRY_EMPTY matches any type. Lock-free; readers may run
// concurrently with writers without external synchronization.
std::vector<RegistryQueryResult> registry_query(
  RegistryHeader * header,
  RegistryEntryType type_filter,
  const char * topic_filter,
  const char * node_name_filter,
  const char * node_namespace_filter);

inline RegistryHeader * registry_header(void * ptr)
{
  return static_cast<RegistryHeader *>(ptr);
}

// Internal: pointer to the slot array immediately after the header in shm.
// Exposed for tests; production code should use the registry_* functions.
inline RegistryEntrySlot * registry_slots(RegistryHeader * header)
{
  return reinterpret_cast<RegistryEntrySlot *>(
    reinterpret_cast<uint8_t *>(header) + sizeof(RegistryHeader));
}

}  // namespace rmw_uds

#endif  // RMW_UNIX_SOCKET_CPP__REGISTRY_HPP_
