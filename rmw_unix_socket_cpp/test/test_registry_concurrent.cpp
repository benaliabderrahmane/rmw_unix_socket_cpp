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

// Concurrency stress tests for the lock-free registry.
//
// These tests verify that the per-slot seqlock + atomic-CAS protocol holds up
// under realistic contention: many threads adding/removing entries while many
// other threads scan for them, without external synchronization.
//
// What we're guarding against:
//   - Torn reads: a query observing a half-written entry (e.g., a node_name
//     with bytes from two different concurrent writers spliced together).
//   - Lost adds: two writers claiming the same slot.
//   - Use-after-free: a reader resolving a slot whose payload was concurrently
//     torn down.
//   - Generation counter regression: any observed generation value must
//     monotonically increase.

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include <sys/mman.h>
#include <sys/wait.h>
#include <unistd.h>

#include "rcutils/logging.h"

#include "../src/registry.hpp"

class RegistryConcurrentTest : public ::testing::Test
{
protected:
  void * registry_ptr = nullptr;
  size_t registry_size = 0;
  int registry_fd = -1;
  // Distinct domain to avoid colliding with the single-threaded test_registry.
  size_t domain_id = 197;

  void SetUp() override
  {
    char name[64];
    std::snprintf(name, sizeof(name), "/ros2_uds_%zu", domain_id);
    shm_unlink(name);

    registry_fd = rmw_uds::registry_open(domain_id, &registry_ptr, &registry_size);
    ASSERT_GE(registry_fd, 0);
    ASSERT_NE(nullptr, registry_ptr);
  }

  void TearDown() override
  {
    rmw_uds::registry_close(registry_fd, registry_ptr, registry_size);
    char name[64];
    std::snprintf(name, sizeof(name), "/ros2_uds_%zu", domain_id);
    shm_unlink(name);
  }
};

// N writer threads each add UNIQUE entries (different node names) and then
// remove them. After all threads join, the registry must be empty and the
// total number of generation bumps must be exactly 2 * N * iterations
// (each add and each remove bumps the counter once).
TEST_F(RegistryConcurrentTest, ConcurrentAddRemoveLeavesRegistryEmpty)
{
  auto * header = rmw_uds::registry_header(registry_ptr);
  const int num_threads = 16;
  const int iterations_per_thread = 200;

  uint64_t gen_before = rmw_uds::registry_generation(header);

  auto worker = [&](int tid) {
      for (int iter = 0; iter < iterations_per_thread; ++iter) {
        rmw_uds::RegistryEntry e;
        std::memset(&e, 0, sizeof(e));
        e.type = rmw_uds::ENTRY_NODE;
        e.pid = getpid();
        std::snprintf(e.node_name, sizeof(e.node_name), "t%d_i%d", tid, iter);
        std::strncpy(e.node_namespace, "/concurrent", sizeof(e.node_namespace) - 1);
        int32_t idx = rmw_uds::registry_add(header, e);
        ASSERT_GE(idx, 0) << "add failed at tid=" << tid << " iter=" << iter;
        rmw_uds::registry_remove(header, idx);
      }
    };

  std::vector<std::thread> threads;
  threads.reserve(num_threads);
  for (int i = 0; i < num_threads; ++i) {
    threads.emplace_back(worker, i);
  }
  for (auto & t : threads) {
    t.join();
  }

  // Registry should be empty.
  auto remaining = rmw_uds::registry_query(
    header, rmw_uds::ENTRY_NODE, nullptr, nullptr, "/concurrent");
  EXPECT_EQ(0u, remaining.size())
    << remaining.size() << " entries leaked under concurrent add/remove";

  // Each successful add and remove bumps generation by 1.
  uint64_t gen_after = rmw_uds::registry_generation(header);
  EXPECT_EQ(
    gen_before + 2ull * num_threads * iterations_per_thread,
    gen_after);
}

// One writer thread continuously cycles an entry (add, then remove, then
// add a *different* entry, ...). Multiple reader threads continuously query
// the registry. Every result the reader sees must be one of the entries
// the writer actually committed — never a torn / half-written entry.
TEST_F(RegistryConcurrentTest, ReadersNeverSeeTornEntries)
{
  auto * header = rmw_uds::registry_header(registry_ptr);
  std::atomic<bool> stop{false};
  std::atomic<int> torn_observations{0};
  std::atomic<int> total_observations{0};

  // The writer publishes entries whose node_name is "alpha_<N>" or
  // "beta_<N>". The topic_name encodes a discriminator: "/torn_test/A" or
  // "/torn_test/B". A reader that sees node_name starting with "alpha"
  // MUST see topic ending with "/A" — otherwise the slot was torn.
  auto writer = [&]() {
      int counter = 0;
      while (!stop.load(std::memory_order_relaxed)) {
        rmw_uds::RegistryEntry e;
        std::memset(&e, 0, sizeof(e));
        e.type = rmw_uds::ENTRY_NODE;
        e.pid = getpid();
        std::strncpy(e.node_namespace, "/torn_test", sizeof(e.node_namespace) - 1);
        if (counter % 2 == 0) {
          std::snprintf(e.node_name, sizeof(e.node_name), "alpha_%d", counter);
          std::snprintf(e.topic_name, sizeof(e.topic_name), "/torn_test/A");
        } else {
          std::snprintf(e.node_name, sizeof(e.node_name), "beta_%d", counter);
          std::snprintf(e.topic_name, sizeof(e.topic_name), "/torn_test/B");
        }
        int32_t idx = rmw_uds::registry_add(header, e);
        if (idx >= 0) {
          // Yield so the entry is visible for at least one scheduling slice;
          // otherwise on a heavily contended 2-core CI runner readers can
          // miss every single add/remove window and observation count = 0.
          std::this_thread::yield();
          rmw_uds::registry_remove(header, idx);
        }
        ++counter;
      }
    };

  auto reader = [&]() {
      while (!stop.load(std::memory_order_relaxed)) {
        auto results = rmw_uds::registry_query(
          header, rmw_uds::ENTRY_NODE, nullptr, nullptr, "/torn_test");
        for (const auto & r : results) {
          total_observations.fetch_add(1, std::memory_order_relaxed);
          bool name_alpha = r.node_name.rfind("alpha", 0) == 0;
          bool name_beta = r.node_name.rfind("beta", 0) == 0;
          bool topic_a = r.topic_name == "/torn_test/A";
          bool topic_b = r.topic_name == "/torn_test/B";
          // node_name and topic_name must agree on which "phase" we're in.
          if ((name_alpha && !topic_a) || (name_beta && !topic_b) ||
            (!name_alpha && !name_beta))
          {
            torn_observations.fetch_add(1, std::memory_order_relaxed);
          }
        }
      }
    };

  std::thread w(writer);
  std::vector<std::thread> readers;
  for (int i = 0; i < 4; ++i) {
    readers.emplace_back(reader);
  }

  std::this_thread::sleep_for(std::chrono::milliseconds(1500));
  stop.store(true, std::memory_order_relaxed);
  w.join();
  for (auto & r : readers) {
    r.join();
  }

  EXPECT_GT(total_observations.load(), 0) << "test did not exercise the path";
  EXPECT_EQ(0, torn_observations.load())
    << "observed " << torn_observations.load()
    << " torn snapshots out of " << total_observations.load();
}

// The multi-writer counterpart to ReadersNeverSeeTornEntries above. With a
// single writer a slot is only ever recycled by the very thread that released
// it, so a remover's payload teardown can never overlap another thread's fresh
// add — the interesting window is unreachable. With concurrent writers it is
// reachable: one thread frees a slot while another claims and fills it.
// Whatever the interleaving, a reader must never observe an entry that no
// writer ever committed (empty or spliced node_name).
TEST_F(RegistryConcurrentTest, ConcurrentWritersNeverCorruptEachOthersSlots)
{
  auto * header = rmw_uds::registry_header(registry_ptr);
  std::atomic<bool> stop{false};
  std::atomic<int> corrupt_observations{0};
  std::atomic<int> total_observations{0};

  // Same alpha/beta discriminator as the single-writer test: node_name and
  // topic_name must always agree on which phase the entry was written in, so
  // any mixing of two writers' payloads in one slot shows up as a mismatch.
  auto writer = [&](int tid) {
      int counter = 0;
      while (!stop.load(std::memory_order_relaxed)) {
        rmw_uds::RegistryEntry e;
        std::memset(&e, 0, sizeof(e));
        e.type = rmw_uds::ENTRY_NODE;
        e.pid = getpid();
        std::strncpy(e.node_namespace, "/multi_writer", sizeof(e.node_namespace) - 1);
        if (counter % 2 == 0) {
          std::snprintf(e.node_name, sizeof(e.node_name), "alpha_%d_%d", tid, counter);
          std::snprintf(e.topic_name, sizeof(e.topic_name), "/multi_writer/A");
        } else {
          std::snprintf(e.node_name, sizeof(e.node_name), "beta_%d_%d", tid, counter);
          std::snprintf(e.topic_name, sizeof(e.topic_name), "/multi_writer/B");
        }
        int32_t idx = rmw_uds::registry_add(header, e);
        if (idx >= 0) {
          rmw_uds::registry_remove(header, idx);
        }
        ++counter;
      }
    };

  // Query by type only. Filtering on the namespace would hide exactly the
  // corruption we are hunting: a clobbered slot has its namespace zeroed too,
  // so a namespace filter would silently drop it from the results.
  auto reader = [&]() {
      while (!stop.load(std::memory_order_relaxed)) {
        auto results = rmw_uds::registry_query(
          header, rmw_uds::ENTRY_NODE, nullptr, nullptr, nullptr);
        for (const auto & r : results) {
          total_observations.fetch_add(1, std::memory_order_relaxed);
          bool name_alpha = r.node_name.rfind("alpha_", 0) == 0;
          bool name_beta = r.node_name.rfind("beta_", 0) == 0;
          bool topic_a = r.topic_name == "/multi_writer/A";
          bool topic_b = r.topic_name == "/multi_writer/B";
          if ((name_alpha && !topic_a) || (name_beta && !topic_b) ||
            (!name_alpha && !name_beta))
          {
            corrupt_observations.fetch_add(1, std::memory_order_relaxed);
          }
        }
      }
    };

  std::vector<std::thread> threads;
  for (int i = 0; i < 4; ++i) {threads.emplace_back(writer, i);}
  for (int i = 0; i < 2; ++i) {threads.emplace_back(reader);}

  std::this_thread::sleep_for(std::chrono::milliseconds(1500));
  stop.store(true, std::memory_order_relaxed);
  for (auto & t : threads) {t.join();}

  EXPECT_GT(total_observations.load(), 0) << "test did not exercise the path";
  EXPECT_EQ(0, corrupt_observations.load())
    << "observed " << corrupt_observations.load()
    << " entries no writer ever committed, out of " << total_observations.load()
    << " — a slot's payload was torn down by one thread while another owned it";
}

// A thread that wins a slot owns it exclusively until it removes it. No other
// thread's add or remove may write to that slot in the meantime. This is the
// invariant behind the empty-node-name graph corruption: the owner itself can
// detect the violation, independent of what any reader happens to observe.
TEST_F(RegistryConcurrentTest, OwnedSlotIsNotWrittenByOtherThreads)
{
  auto * header = rmw_uds::registry_header(registry_ptr);
  auto * slots = rmw_uds::registry_slots(header);
  const int num_threads = 8;
  const int iterations_per_thread = 4000;
  std::atomic<int> foreign_writes{0};
  std::atomic<int> adds{0};

  auto worker = [&](int tid) {
      for (int n = 0; n < iterations_per_thread; ++n) {
        rmw_uds::RegistryEntry e;
        std::memset(&e, 0, sizeof(e));
        e.type = rmw_uds::ENTRY_NODE;
        e.pid = getpid();
        std::snprintf(e.node_name, sizeof(e.node_name), "owner_%d_%d", tid, n);
        std::strncpy(e.node_namespace, "/owned", sizeof(e.node_namespace) - 1);
        int32_t idx = rmw_uds::registry_add(header, e);
        if (idx < 0) {
          continue;
        }
        adds.fetch_add(1, std::memory_order_relaxed);
        // We hold this slot; the payload must still be exactly what we wrote.
        if (std::strcmp(slots[idx].node_name, e.node_name) != 0 ||
          slots[idx].pid != e.pid)
        {
          foreign_writes.fetch_add(1, std::memory_order_relaxed);
        }
        rmw_uds::registry_remove(header, idx);
      }
    };

  std::vector<std::thread> threads;
  for (int i = 0; i < num_threads; ++i) {threads.emplace_back(worker, i);}
  for (auto & t : threads) {t.join();}

  EXPECT_GT(adds.load(), 0) << "test did not exercise the path";
  EXPECT_EQ(0, foreign_writes.load())
    << foreign_writes.load() << " of " << adds.load()
    << " owned slots were written by another thread";
}

// Many threads racing on registry_add simultaneously: each must get a
// distinct slot index. No two writers may share a slot.
TEST_F(RegistryConcurrentTest, ConcurrentAllocateDistinctSlots)
{
  auto * header = rmw_uds::registry_header(registry_ptr);
  const int num_threads = 32;
  const int adds_per_thread = 50;

  std::vector<std::vector<int32_t>> per_thread_indices(num_threads);

  auto worker = [&](int tid) {
      for (int i = 0; i < adds_per_thread; ++i) {
        rmw_uds::RegistryEntry e;
        std::memset(&e, 0, sizeof(e));
        e.type = rmw_uds::ENTRY_PUBLISHER;
        e.pid = getpid();
        std::snprintf(e.topic_name, sizeof(e.topic_name), "/alloc_%d_%d", tid, i);
        int32_t idx = rmw_uds::registry_add(header, e);
        ASSERT_GE(idx, 0);
        per_thread_indices[tid].push_back(idx);
      }
    };

  std::vector<std::thread> threads;
  for (int i = 0; i < num_threads; ++i) {
    threads.emplace_back(worker, i);
  }
  for (auto & t : threads) {t.join();}

  // Verify all returned indices are unique across all threads.
  std::set<int32_t> seen;
  for (const auto & v : per_thread_indices) {
    for (int32_t idx : v) {
      EXPECT_TRUE(seen.insert(idx).second)
        << "slot index " << idx << " was handed out twice";
    }
  }
  EXPECT_EQ(static_cast<size_t>(num_threads * adds_per_thread), seen.size());

  // Each entry must be queryable by its unique topic.
  auto all = rmw_uds::registry_query(
    header, rmw_uds::ENTRY_PUBLISHER, nullptr, nullptr, nullptr);
  EXPECT_EQ(static_cast<size_t>(num_threads * adds_per_thread), all.size());

  // Clean up.
  for (const auto & v : per_thread_indices) {
    for (int32_t idx : v) {
      rmw_uds::registry_remove(header, idx);
    }
  }
}

// Two threads racing to remove the same slot: exactly one must succeed,
// generation must be bumped exactly once.
TEST_F(RegistryConcurrentTest, ConcurrentRemoveOfSameSlotIsIdempotent)
{
  auto * header = rmw_uds::registry_header(registry_ptr);

  // Run many trials because the race window is tiny.
  for (int trial = 0; trial < 100; ++trial) {
    rmw_uds::RegistryEntry e;
    std::memset(&e, 0, sizeof(e));
    e.type = rmw_uds::ENTRY_NODE;
    e.pid = getpid();
    std::snprintf(e.node_name, sizeof(e.node_name), "race_%d", trial);
    int32_t idx = rmw_uds::registry_add(header, e);
    ASSERT_GE(idx, 0);

    uint64_t gen_before = rmw_uds::registry_generation(header);

    std::atomic<int> ready{0};
    auto remover = [&]() {
        // Spin to maximize the chance both threads CAS at the same time.
        ready.fetch_add(1);
        while (ready.load() < 2) {/* spin */}
        rmw_uds::registry_remove(header, idx);
      };
    std::thread t1(remover);
    std::thread t2(remover);
    t1.join();
    t2.join();

    uint64_t gen_after = rmw_uds::registry_generation(header);
    EXPECT_EQ(gen_before + 1, gen_after)
      << "trial " << trial
      << ": generation bumped " << (gen_after - gen_before)
      << " times for a single removed slot (expected exactly 1)";

    auto leftover = rmw_uds::registry_query(
      header, rmw_uds::ENTRY_NODE, nullptr, e.node_name, nullptr);
    EXPECT_EQ(0u, leftover.size());
  }
}

// Generation must never decrease from the perspective of a single observer,
// even under chaotic concurrent mutation. Each observer tracks its own local
// "last seen" to avoid false positives from observers racing on a shared one.
TEST_F(RegistryConcurrentTest, GenerationCounterMonotonicUnderChaos)
{
  auto * header = rmw_uds::registry_header(registry_ptr);
  std::atomic<bool> stop{false};
  std::atomic<int> regressions{0};

  auto mutator = [&](int tid) {
      int n = 0;
      while (!stop.load(std::memory_order_relaxed)) {
        rmw_uds::RegistryEntry e;
        std::memset(&e, 0, sizeof(e));
        e.type = rmw_uds::ENTRY_SUBSCRIPTION;
        e.pid = getpid();
        std::snprintf(e.topic_name, sizeof(e.topic_name), "/chaos_%d_%d", tid, n++);
        int32_t idx = rmw_uds::registry_add(header, e);
        if (idx >= 0) {
          rmw_uds::registry_remove(header, idx);
        }
      }
    };

  auto observer = [&]() {
      uint64_t local_last = rmw_uds::registry_generation(header);
      while (!stop.load(std::memory_order_relaxed)) {
        uint64_t g = rmw_uds::registry_generation(header);
        if (g < local_last) {
          regressions.fetch_add(1, std::memory_order_relaxed);
        }
        local_last = g;
      }
    };

  std::vector<std::thread> threads;
  for (int i = 0; i < 8; ++i) {threads.emplace_back(mutator, i);}
  for (int i = 0; i < 4; ++i) {threads.emplace_back(observer);}

  std::this_thread::sleep_for(std::chrono::milliseconds(300));
  stop.store(true, std::memory_order_relaxed);
  for (auto & t : threads) {t.join();}

  EXPECT_EQ(0, regressions.load())
    << "generation counter regressed " << regressions.load() << " times";
}

// A stale-PID reap must never tear down an entry that a live process wrote into
// the same slot after the reaper claimed it. Before the fix the reaper freed the
// slot (state -> EMPTY) before zeroing it, so a concurrent add could take the
// slot and have its payload wiped: the live entry vanished and a nameless
// "ghost" stayed behind (seen as an empty service name in a 10-robot fleet).
TEST_F(RegistryConcurrentTest, StaleReapNeverClobbersConcurrentAdd)
{
  auto * header = rmw_uds::registry_header(registry_ptr);

  pid_t dead = fork();
  ASSERT_GE(dead, 0);
  if (dead == 0) {_exit(0);}
  ASSERT_EQ(dead, waitpid(dead, nullptr, 0));  // reaped: /proc/<dead> is gone

  std::atomic<bool> stop{false};
  std::atomic<int> lost{0}, ghosts{0};

  // Mimics a launch spawner that exits uncleanly: its entry keeps landing in
  // the lowest free slot and a sweep keeps reaping it.
  std::thread reaper([&]() {
      while (!stop.load()) {
        rmw_uds::RegistryEntry e;
        std::memset(&e, 0, sizeof(e));
        e.type = rmw_uds::ENTRY_SERVICE;
        e.pid = dead;
        std::snprintf(e.topic_name, sizeof(e.topic_name), "/dead_srv");
        std::snprintf(e.type_name, sizeof(e.type_name), "T");
        rmw_uds::registry_add(header, e);
        rmw_uds::registry_cleanup_stale(header);
      }
    });

  std::thread detector([&]() {
      while (!stop.load()) {
        for (auto & r : rmw_uds::registry_query(
            header, rmw_uds::ENTRY_SERVICE, nullptr, nullptr, nullptr))
        {
          if (r.topic_name.empty()) {ghosts.fetch_add(1);}
        }
      }
    });

  std::vector<std::thread> writers;
  for (int t = 0; t < 4; ++t) {
    writers.emplace_back([&, t]() {
        for (int k = 0; k < 5000; ++k) {
          rmw_uds::RegistryEntry e;
          std::memset(&e, 0, sizeof(e));
          e.type = rmw_uds::ENTRY_SERVICE;
          e.pid = getpid();
          std::snprintf(e.topic_name, sizeof(e.topic_name), "/live_%d_%d", t, k);
          std::snprintf(e.type_name, sizeof(e.type_name), "T");
          int32_t idx = rmw_uds::registry_add(header, e);
          ASSERT_GE(idx, 0);
          // Give an in-flight reap of this slot time to finish its teardown.
          std::this_thread::sleep_for(std::chrono::microseconds(50));
          if (rmw_uds::registry_query(
              header, rmw_uds::ENTRY_SERVICE, e.topic_name, nullptr, nullptr).size() != 1)
          {
            lost.fetch_add(1);
          }
          rmw_uds::registry_remove(header, idx);
        }
      });
  }
  for (auto & w : writers) {w.join();}
  stop.store(true);
  reaper.join();
  detector.join();

  EXPECT_EQ(0, lost.load()) << "live entries wiped by a concurrent stale reap";
  EXPECT_EQ(0, ghosts.load()) << "nameless entries observed after a reap clobbered an add";
}

// Two sweeps of the same dead entry: if B reaps the slot and a live add of the
// same type lands in it after A vetted the dead entry, A's claim must fail.
// A claim by type alone succeeded there and tore down the live entry. The race
// needs cores: against that claim this failed 4 runs in 5 on 20 cores and none
// on 2 or 4, so on a small runner it guards little.
TEST_F(RegistryConcurrentTest, ConcurrentSweepsNeverReapALiveReAdd)
{
  auto * header = rmw_uds::registry_header(registry_ptr);

  pid_t dead = fork();
  ASSERT_GE(dead, 0);
  if (dead == 0) {_exit(0);}
  ASSERT_EQ(dead, waitpid(dead, nullptr, 0));  // reaped: /proc/<dead> is gone

  // Every reap logs a WARN: about a hundred thousand lines a second here.
  ASSERT_EQ(RCUTILS_RET_OK, rcutils_logging_initialize());
  const int level = rcutils_logging_get_logger_level("rmw_unix_socket_cpp");
  ASSERT_EQ(
    RCUTILS_RET_OK,
    rcutils_logging_set_logger_level("rmw_unix_socket_cpp", RCUTILS_LOG_SEVERITY_ERROR));

  std::atomic<bool> stop{false};
  std::atomic<int> lost{0};
  auto service = [](pid_t pid, const std::string & name) {
      rmw_uds::RegistryEntry e;
      std::memset(&e, 0, sizeof(e));
      e.type = rmw_uds::ENTRY_SERVICE;
      e.pid = pid;
      std::snprintf(e.topic_name, sizeof(e.topic_name), "%s", name.c_str());
      return e;
    };

  std::vector<std::thread> threads;
  for (int t = 0; t < 16; ++t) {
    threads.emplace_back([&]() {
        const auto e = service(dead, "/dead_srv");
        while (!stop.load()) {
          rmw_uds::registry_add(header, e);
          rmw_uds::registry_cleanup_stale(header);
        }
      });
  }
  for (int t = 0; t < 8; ++t) {
    threads.emplace_back([&, t]() {
        for (int k = 0; !stop.load(); ++k) {
          const auto e = service(getpid(), "/live_" + std::to_string(t) + "_" + std::to_string(k));
          const int32_t idx = rmw_uds::registry_add(header, e);
          if (idx < 0) {continue;}
          for (int check = 0; check < 20; ++check) {
            if (rmw_uds::registry_query(
                header, rmw_uds::ENTRY_SERVICE, e.topic_name, nullptr, nullptr).size() != 1)
            {
              lost.fetch_add(1);
              break;
            }
          }
          rmw_uds::registry_remove(header, idx);
        }
      });
  }
  std::this_thread::sleep_for(std::chrono::seconds(3));
  stop.store(true);
  for (auto & th : threads) {th.join();}
  EXPECT_EQ(RCUTILS_RET_OK, rcutils_logging_set_logger_level("rmw_unix_socket_cpp", level));

  EXPECT_EQ(0, lost.load()) << "live entries torn down by a sweep that vetted a dead one";
}
