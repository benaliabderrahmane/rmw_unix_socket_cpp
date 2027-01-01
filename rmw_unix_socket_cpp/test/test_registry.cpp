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

#include <gtest/gtest.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstddef>
#include <cstring>
#include <fstream>
#include <functional>
#include <string>
#include <thread>
#include <utility>
#include <vector>
#include <dirent.h>
#include <fcntl.h>
#include <linux/filter.h>
#include <linux/seccomp.h>
#include <unistd.h>
#include <sys/file.h>
#include <sys/mman.h>
#include <sys/prctl.h>
#include <sys/syscall.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <sys/wait.h>

#include "../src/process.hpp"
#include "../src/registry.hpp"

#ifndef MADV_POPULATE_WRITE
#define MADV_POPULATE_WRITE 23  // the kernel ABI value; older libc headers lack it
#endif

// Install a seccomp filter on this process that answers MADV_POPULATE_WRITE
// with madvise_errno (EINVAL as a kernel before 5.14 does, EFAULT as on a full
// /dev/shm), and a fallocate of more than fallocate_max bytes with ENOSPC, as a
// /dev/shm without that much room does. Returns false if it cannot.
static bool refuse_populate_write(
  uint32_t fallocate_max = UINT32_MAX, uint32_t madvise_errno = EINVAL)
{
  struct sock_filter filter[] = {
    BPF_STMT(BPF_LD | BPF_W | BPF_ABS, offsetof(struct seccomp_data, nr)),
    BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, __NR_madvise, 0, 4),
    BPF_STMT(BPF_LD | BPF_W | BPF_ABS, offsetof(struct seccomp_data, args[2])),
    BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, MADV_POPULATE_WRITE, 0, 1),
    BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_ERRNO | madvise_errno),
    BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_ALLOW),
    BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, __NR_fallocate, 0, 3),
    BPF_STMT(BPF_LD | BPF_W | BPF_ABS, offsetof(struct seccomp_data, args[3])),  // len, low word
    BPF_JUMP(BPF_JMP | BPF_JGT | BPF_K, fallocate_max, 0, 1),
    BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_ERRNO | ENOSPC),
    BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_ALLOW),
  };
  struct sock_fprog prog = {static_cast<uint16_t>(sizeof(filter) / sizeof(filter[0])), filter};
  return prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) == 0 &&
         prctl(PR_SET_SECCOMP, SECCOMP_MODE_FILTER, &prog) == 0;
}

class RegistryTest : public ::testing::Test
{
protected:
  void * registry_ptr = nullptr;
  size_t registry_size = 0;
  int registry_fd = -1;
  size_t domain_id = 98;  // Unique to avoid clashing with running systems

  void SetUp() override
  {
    // Make sure no stale registry from a previous test (or older layout) is
    // lying around — registry_open would otherwise attach to it.
    char name[64];
    std::snprintf(name, sizeof(name), "/ros2_uds_%zu", domain_id);
    shm_unlink(name);

    registry_fd = rmw_uds::registry_open(domain_id, &registry_ptr, &registry_size);
    ASSERT_GE(registry_fd, 0);
    ASSERT_NE(nullptr, registry_ptr);
    ASSERT_GT(registry_size, 0u);
  }

  static size_t unpublished_size()
  {
    return sizeof(rmw_uds::RegistryHeader) +
           rmw_uds::REGISTRY_MAX_ENTRIES * sizeof(rmw_uds::RegistryEntrySlot);
  }

  // A registry object as a creator leaves it after sizing it and before
  // publishing the version: the right size, version 0.
  int create_unpublished_registry()
  {
    char name[64];
    std::snprintf(name, sizeof(name), "/ros2_uds_%zu", domain_id);
    shm_unlink(name);
    int fd = shm_open(name, O_CREAT | O_EXCL | O_RDWR, 0666);
    if (fd >= 0 && ftruncate(fd, static_cast<off_t>(unpublished_size())) != 0) {
      close(fd);
      return -1;
    }
    return fd;
  }

  void TearDown() override
  {
    rmw_uds::registry_close(registry_fd, registry_ptr, registry_size);
    char name[64];
    std::snprintf(name, sizeof(name), "/ros2_uds_%zu", domain_id);
    shm_unlink(name);
  }
};

TEST_F(RegistryTest, OpenCreatesValidHeader)
{
  auto * header = rmw_uds::registry_header(registry_ptr);
  EXPECT_EQ(rmw_uds::REGISTRY_VERSION, header->version.load());
  EXPECT_EQ(rmw_uds::REGISTRY_MAX_ENTRIES, header->max_entries);
}

TEST_F(RegistryTest, AddAndRemoveEntry)
{
  auto * header = rmw_uds::registry_header(registry_ptr);

  rmw_uds::RegistryEntry entry;
  std::memset(&entry, 0, sizeof(entry));
  entry.type = rmw_uds::ENTRY_NODE;
  entry.pid = getpid();
  std::strncpy(entry.node_name, "test_node", sizeof(entry.node_name) - 1);
  std::strncpy(entry.node_namespace, "/test", sizeof(entry.node_namespace) - 1);

  auto idx = rmw_uds::registry_add(header, entry);
  ASSERT_GE(idx, 0);

  auto results = rmw_uds::registry_query(
    header, rmw_uds::ENTRY_NODE, nullptr, "test_node", "/test");
  ASSERT_EQ(1u, results.size());
  EXPECT_EQ("test_node", results[0].node_name);
  EXPECT_EQ("/test", results[0].node_namespace);

  rmw_uds::registry_remove(header, idx);
  results = rmw_uds::registry_query(header, rmw_uds::ENTRY_NODE, nullptr, "test_node", nullptr);
  EXPECT_EQ(0u, results.size());
}

TEST_F(RegistryTest, GenerationIncrementsOnChange)
{
  auto * header = rmw_uds::registry_header(registry_ptr);
  uint64_t gen0 = rmw_uds::registry_generation(header);

  rmw_uds::RegistryEntry entry;
  std::memset(&entry, 0, sizeof(entry));
  entry.type = rmw_uds::ENTRY_PUBLISHER;
  entry.pid = getpid();
  std::strncpy(entry.topic_name, "/gen_test", sizeof(entry.topic_name) - 1);

  auto idx = rmw_uds::registry_add(header, entry);
  ASSERT_GE(idx, 0);
  uint64_t gen1 = rmw_uds::registry_generation(header);
  EXPECT_GT(gen1, gen0);

  rmw_uds::registry_remove(header, idx);
  uint64_t gen2 = rmw_uds::registry_generation(header);
  EXPECT_GT(gen2, gen1);
}

// A snapshot copies each name only up to the word that holds its terminator
// (shm_load_cstr_relaxed). Every length must still round-trip, wherever the
// terminator lands: in a field's unaligned head, on a word boundary, in its
// tail, or in the last byte the field holds.
TEST_F(RegistryTest, QueryReturnsNamesOfEveryLength)
{
  auto * header = rmw_uds::registry_header(registry_ptr);
  const size_t path_cap = sizeof(rmw_uds::RegistryEntry::socket_path) - 1;
  std::vector<rmw_uds::RegistryIndex> added;
  for (size_t len = 0; len < sizeof(rmw_uds::RegistryEntry::node_name); ++len) {
    rmw_uds::RegistryEntry e;
    std::memset(&e, 0, sizeof(e));
    e.type = rmw_uds::ENTRY_PUBLISHER;
    e.pid = getpid();
    e.gid[0] = static_cast<uint8_t>(len);
    std::memset(e.node_name, 'n', len);
    std::memset(e.node_namespace, 's', len);
    std::memset(e.topic_name, 't', len);
    std::memset(e.type_name, 'y', len);
    std::memset(e.socket_path, 'p', std::min(len, path_cap));
    const auto idx = rmw_uds::registry_add(header, e);
    ASSERT_GE(idx, 0) << "len " << len;
    added.push_back(idx);
  }

  auto results = rmw_uds::registry_query(
    header, rmw_uds::ENTRY_PUBLISHER, nullptr, nullptr, nullptr);
  ASSERT_EQ(added.size(), results.size());
  for (const auto & r : results) {
    const size_t len = r.gid[0];
    EXPECT_EQ(std::string(len, 'n'), r.node_name) << "len " << len;
    EXPECT_EQ(std::string(len, 's'), r.node_namespace) << "len " << len;
    EXPECT_EQ(std::string(len, 't'), r.topic_name) << "len " << len;
    EXPECT_EQ(std::string(len, 'y'), r.type_name) << "len " << len;
    EXPECT_EQ(std::string(std::min(len, path_cap), 'p'), r.socket_path) << "len " << len;
  }

  for (const auto idx : added) {
    rmw_uds::registry_remove(header, idx);
  }
}

TEST_F(RegistryTest, QueryFiltersByType)
{
  auto * header = rmw_uds::registry_header(registry_ptr);

  rmw_uds::RegistryEntry pub_entry;
  std::memset(&pub_entry, 0, sizeof(pub_entry));
  pub_entry.type = rmw_uds::ENTRY_PUBLISHER;
  pub_entry.pid = getpid();
  std::strncpy(pub_entry.topic_name, "/topic_a", sizeof(pub_entry.topic_name) - 1);

  rmw_uds::RegistryEntry sub_entry;
  std::memset(&sub_entry, 0, sizeof(sub_entry));
  sub_entry.type = rmw_uds::ENTRY_SUBSCRIPTION;
  sub_entry.pid = getpid();
  std::strncpy(sub_entry.topic_name, "/topic_a", sizeof(sub_entry.topic_name) - 1);

  auto idx1 = rmw_uds::registry_add(header, pub_entry);
  auto idx2 = rmw_uds::registry_add(header, sub_entry);
  ASSERT_GE(idx1, 0);
  ASSERT_GE(idx2, 0);

  auto pubs = rmw_uds::registry_query(
    header, rmw_uds::ENTRY_PUBLISHER, "/topic_a", nullptr, nullptr);
  auto subs = rmw_uds::registry_query(
    header, rmw_uds::ENTRY_SUBSCRIPTION, "/topic_a", nullptr, nullptr);
  auto all = rmw_uds::registry_query(
    header, rmw_uds::ENTRY_EMPTY, "/topic_a", nullptr, nullptr);

  rmw_uds::registry_remove(header, idx1);
  rmw_uds::registry_remove(header, idx2);

  EXPECT_EQ(1u, pubs.size());
  EXPECT_EQ(1u, subs.size());
  EXPECT_EQ(2u, all.size());
}

// Pins the invariant that the type pre-filter (which short-circuits on the
// pre-snapshot state) must still return exactly the entry whose validated
// type matches — with same-topic decoys of other types present. Guards
// against a future edit dropping the authoritative post-snapshot re-check.
TEST_F(RegistryTest, QueryTypeFilterExcludesOtherTypesSameTopic)
{
  auto * header = rmw_uds::registry_header(registry_ptr);

  rmw_uds::RegistryEntry pub_entry;
  std::memset(&pub_entry, 0, sizeof(pub_entry));
  pub_entry.type = rmw_uds::ENTRY_PUBLISHER;
  pub_entry.pid = getpid();
  std::strncpy(pub_entry.topic_name, "/shared", sizeof(pub_entry.topic_name) - 1);

  rmw_uds::RegistryEntry sub_entry;
  std::memset(&sub_entry, 0, sizeof(sub_entry));
  sub_entry.type = rmw_uds::ENTRY_SUBSCRIPTION;
  sub_entry.pid = getpid();
  std::strncpy(sub_entry.topic_name, "/shared", sizeof(sub_entry.topic_name) - 1);

  rmw_uds::RegistryEntry srv_entry;
  std::memset(&srv_entry, 0, sizeof(srv_entry));
  srv_entry.type = rmw_uds::ENTRY_SERVICE;
  srv_entry.pid = getpid();
  std::strncpy(srv_entry.topic_name, "/shared", sizeof(srv_entry.topic_name) - 1);

  auto pub_idx = rmw_uds::registry_add(header, pub_entry);
  auto sub_idx = rmw_uds::registry_add(header, sub_entry);
  auto srv_idx = rmw_uds::registry_add(header, srv_entry);
  ASSERT_GE(pub_idx, 0);
  ASSERT_GE(sub_idx, 0);
  ASSERT_GE(srv_idx, 0);

  auto pubs = rmw_uds::registry_query(
    header, rmw_uds::ENTRY_PUBLISHER, "/shared", nullptr, nullptr);
  auto subs = rmw_uds::registry_query(
    header, rmw_uds::ENTRY_SUBSCRIPTION, "/shared", nullptr, nullptr);

  rmw_uds::registry_remove(header, pub_idx);
  rmw_uds::registry_remove(header, sub_idx);
  rmw_uds::registry_remove(header, srv_idx);

  ASSERT_EQ(1u, pubs.size());
  EXPECT_EQ(rmw_uds::ENTRY_PUBLISHER, pubs[0].type);
  ASSERT_EQ(1u, subs.size());
  EXPECT_EQ(rmw_uds::ENTRY_SUBSCRIPTION, subs[0].type);
}

TEST_F(RegistryTest, MultipleEntriesSameType)
{
  auto * header = rmw_uds::registry_header(registry_ptr);
  std::vector<rmw_uds::RegistryIndex> indices;

  for (int i = 0; i < 50; ++i) {
    rmw_uds::RegistryEntry entry;
    std::memset(&entry, 0, sizeof(entry));
    entry.type = rmw_uds::ENTRY_NODE;
    entry.pid = getpid();
    std::snprintf(entry.node_name, sizeof(entry.node_name), "node_%d", i);
    std::strncpy(entry.node_namespace, "/", sizeof(entry.node_namespace) - 1);
    auto idx = rmw_uds::registry_add(header, entry);
    ASSERT_GE(idx, 0);
    indices.push_back(idx);
  }

  auto nodes = rmw_uds::registry_query(header, rmw_uds::ENTRY_NODE, nullptr, nullptr, nullptr);
  EXPECT_EQ(50u, nodes.size());

  for (const auto idx : indices) {
    rmw_uds::registry_remove(header, idx);
  }
}

// The high-water bound must shrink the scan range without dropping the
// highest-index entry. Adding sequentially from an empty (fresh SetUp)
// registry fills slots 0..4, so high_water must equal max(idx)+1 = the count.
// Fails on unmodified main (no high_water_slot member) and on a buggy fix
// that scans [0, hw) with hw==idx or [0, hw-1).
TEST_F(RegistryTest, HighWaterBoundsScanWithoutLosingTopEntry)
{
  auto * header = rmw_uds::registry_header(registry_ptr);
  std::vector<rmw_uds::RegistryIndex> idx;
  for (int i = 0; i < 5; ++i) {
    rmw_uds::RegistryEntry e;
    std::memset(&e, 0, sizeof(e));
    e.type = rmw_uds::ENTRY_NODE;
    e.pid = getpid();
    std::snprintf(e.node_name, sizeof(e.node_name), "hw_%d", i);
    auto k = rmw_uds::registry_add(header, e);
    ASSERT_GE(k, 0);
    idx.push_back(k);
  }

  // high_water is the count (slots fill 0..4), i.e. max(idx)+1.
  uint32_t hw = header->high_water_slot.load();
  EXPECT_EQ(static_cast<uint32_t>(*std::max_element(idx.begin(), idx.end())) + 1, hw);
  EXPECT_LT(hw, header->max_entries);  // bound far below 32768 -> scan is cheap

  // The top (highest-index) entry must still be found -> guards the [0, hw) vs
  // [0, hw-1) and idx vs idx+1 off-by-ones.
  auto top = rmw_uds::registry_query(header, rmw_uds::ENTRY_NODE, nullptr, "hw_4", nullptr);
  EXPECT_EQ(1u, top.size());
  auto all = rmw_uds::registry_query(header, rmw_uds::ENTRY_NODE, nullptr, nullptr, nullptr);
  EXPECT_EQ(5u, all.size());

  for (const auto k : idx) {
    rmw_uds::registry_remove(header, k);
  }
}

// A PID that is extremely unlikely to exist. /proc/<this> should be ENOENT,
// which is what cleanup_stale uses to decide an entry's owner is dead.
static constexpr pid_t DEAD_PID = 2147483000;

TEST_F(RegistryTest, CleanupStaleRemovesDeadPidEntries)
{
  auto * header = rmw_uds::registry_header(registry_ptr);

  rmw_uds::RegistryEntry dead_entry;
  std::memset(&dead_entry, 0, sizeof(dead_entry));
  dead_entry.type = rmw_uds::ENTRY_NODE;
  dead_entry.pid = DEAD_PID;
  std::strncpy(dead_entry.node_name, "ghost", sizeof(dead_entry.node_name) - 1);

  rmw_uds::RegistryEntry live_entry;
  std::memset(&live_entry, 0, sizeof(live_entry));
  live_entry.type = rmw_uds::ENTRY_NODE;
  live_entry.pid = getpid();
  std::strncpy(live_entry.node_name, "alive", sizeof(live_entry.node_name) - 1);

  auto dead_idx = rmw_uds::registry_add(header, dead_entry);
  auto live_idx = rmw_uds::registry_add(header, live_entry);
  ASSERT_GE(dead_idx, 0);
  ASSERT_GE(live_idx, 0);

  rmw_uds::registry_cleanup_stale(header);
  auto remaining = rmw_uds::registry_query(
    header, rmw_uds::ENTRY_NODE, nullptr, nullptr, nullptr);
  rmw_uds::registry_remove(header, live_idx);

  ASSERT_EQ(1u, remaining.size());
  EXPECT_EQ("alive", remaining[0].node_name);
}

// A process that has exited is dead even before its parent collects it, and one whose
// main thread has ended while another thread runs is not. /proc calls both zombies. It
// also has an entry for a number that has come back as that of a thread.
TEST_F(RegistryTest, CleanupTellsAnExitedProcessFromOneWithoutItsMainThread)
{
  const int own = static_cast<int>(syscall(SYS_pidfd_open, getpid(), 0));
  if (own < 0) {
    GTEST_SKIP() << "no pidfd_open here (" << std::strerror(errno) << "): zombies count as alive";
  }
  close(own);
  std::thread([] {
      EXPECT_FALSE(rmw_uds::process_is_alive(static_cast<pid_t>(syscall(SYS_gettid))));
    }).join();
  auto * header = rmw_uds::registry_header(registry_ptr);
  const pid_t exited = fork();
  ASSERT_GE(exited, 0);
  if (exited == 0) {_exit(0);}
  const pid_t running = fork();
  ASSERT_GE(running, 0);
  if (running == 0) {
    std::thread([] {for (;;) {pause();}}).detach();
    syscall(SYS_exit, 0);  // ends this thread only
  }
  for (const pid_t pid : {exited, running}) {
    std::string stat;
    for (int i = 0; i < 5000 && stat.find(") Z ") == std::string::npos; ++i) {
      usleep(1000);
      std::getline(std::ifstream("/proc/" + std::to_string(pid) + "/stat"), stat);
    }
    ASSERT_NE(std::string::npos, stat.find(") Z ")) << stat;
    rmw_uds::RegistryEntry e;
    std::memset(&e, 0, sizeof(e));
    e.type = rmw_uds::ENTRY_NODE;
    e.pid = pid;
    std::snprintf(e.node_name, sizeof(e.node_name), pid == exited ? "exited" : "running");
    ASSERT_GE(rmw_uds::registry_add(header, e), 0);
  }

  rmw_uds::registry_cleanup_stale(header);
  const auto left = rmw_uds::registry_query(
    header, rmw_uds::ENTRY_NODE, nullptr, nullptr, nullptr);
  kill(running, SIGKILL);
  waitpid(running, nullptr, 0);
  waitpid(exited, nullptr, 0);
  rmw_uds::registry_cleanup_stale(header);
  EXPECT_TRUE(
    rmw_uds::registry_query(header, rmw_uds::ENTRY_NODE, nullptr, nullptr, nullptr).empty());

  ASSERT_EQ(1u, left.size());
  EXPECT_EQ("running", left[0].node_name);
}

// A slot that was reaped and reused belongs to its new owner: the remove of the old
// one, which comes when that endpoint is destroyed, must not touch it.
TEST_F(RegistryTest, RemoveLeavesAReusedSlotAlone)
{
  auto * header = rmw_uds::registry_header(registry_ptr);
  rmw_uds::RegistryEntry e;
  std::memset(&e, 0, sizeof(e));
  e.type = rmw_uds::ENTRY_NODE;
  e.pid = getpid();
  std::snprintf(e.node_name, sizeof(e.node_name), "old");
  const auto old_entry = rmw_uds::registry_add(header, e);
  rmw_uds::registry_remove(header, old_entry);  // as a process that took it for dead does
  std::snprintf(e.node_name, sizeof(e.node_name), "new");
  const auto new_entry = rmw_uds::registry_add(header, e);
  ASSERT_EQ(static_cast<int32_t>(old_entry), static_cast<int32_t>(new_entry));

  rmw_uds::registry_remove(header, old_entry);
  EXPECT_EQ(
    1u, rmw_uds::registry_query(header, rmw_uds::ENTRY_NODE, nullptr, "new", nullptr).size());
  rmw_uds::registry_remove(header, new_entry);
  EXPECT_TRUE(
    rmw_uds::registry_query(header, rmw_uds::ENTRY_NODE, nullptr, nullptr, nullptr).empty());
}

// Any process of the domain can write a slot's path, so neither a reap nor a
// remove may delete what it names: a root process would delete any file for it.
TEST_F(RegistryTest, NeitherReapNorRemoveDeletesWhatASlotNames)
{
  auto * header = rmw_uds::registry_header(registry_ptr);
  char file[] = "/tmp/rmw_uds_victim_XXXXXX";
  int fd = mkstemp(file);
  ASSERT_GE(fd, 0);
  close(fd);
  const char * segment = "/ros2_uds_tl_98_victim";  // the shape of a latched cache's name
  fd = shm_open(segment, O_CREAT | O_RDWR, 0600);
  ASSERT_GE(fd, 0);
  close(fd);

  for (const char * path : {static_cast<const char *>(file), segment}) {
    rmw_uds::RegistryEntry entry;
    std::memset(&entry, 0, sizeof(entry));
    entry.type = rmw_uds::ENTRY_PUBLISHER;
    std::strncpy(entry.socket_path, path, sizeof(entry.socket_path) - 1);
    entry.pid = DEAD_PID;
    ASSERT_GE(rmw_uds::registry_add(header, entry), 0);
    rmw_uds::registry_cleanup_stale(header);
    EXPECT_TRUE(
      rmw_uds::registry_query(
        header, rmw_uds::ENTRY_PUBLISHER, nullptr, nullptr, nullptr).empty());

    entry.pid = getpid();
    const auto idx = rmw_uds::registry_add(header, entry);
    ASSERT_GE(idx, 0);
    rmw_uds::registry_remove(header, idx);
  }

  EXPECT_EQ(0, access(file, F_OK)) << "a slot's path was unlinked";
  fd = shm_open(segment, O_RDWR, 0);
  EXPECT_GE(fd, 0) << "a slot's segment name was unlinked";
  if (fd >= 0) {close(fd);}
  unlink(file);
  shm_unlink(segment);
}

// Fill the registry, then call registry_add again: the overflow path must
// reclaim stale (dead-PID) slots and succeed on the retry.
TEST_F(RegistryTest, AddReclaimsStaleSlotsOnOverflow)
{
  auto * header = rmw_uds::registry_header(registry_ptr);

  // Temporarily shrink max_entries so we can actually fill the registry.
  const uint32_t original_max = header->max_entries;
  header->max_entries = 8;

  // Fill with dead-PID entries.
  for (uint32_t i = 0; i < header->max_entries; ++i) {
    rmw_uds::RegistryEntry e;
    std::memset(&e, 0, sizeof(e));
    e.type = rmw_uds::ENTRY_NODE;
    e.pid = DEAD_PID;
    std::snprintf(e.node_name, sizeof(e.node_name), "dead_%u", i);
    ASSERT_GE(rmw_uds::registry_add(header, e), 0);
  }

  // Confirm it really is full: another dead-PID add must succeed only via
  // reclamation. First, attempt with a dead PID — also reclaims since all
  // entries are dead. Verify count is still bounded by max_entries.
  auto pre = rmw_uds::registry_query(
    header, rmw_uds::ENTRY_NODE, nullptr, nullptr, nullptr);
  EXPECT_EQ(static_cast<size_t>(header->max_entries), pre.size());

  // The new entry is live; registry_add must internally call cleanup_stale
  // and succeed on the second pass.
  rmw_uds::RegistryEntry live;
  std::memset(&live, 0, sizeof(live));
  live.type = rmw_uds::ENTRY_NODE;
  live.pid = getpid();
  std::strncpy(live.node_name, "survivor", sizeof(live.node_name) - 1);
  auto live_idx = rmw_uds::registry_add(header, live);
  EXPECT_GE(live_idx, 0);

  auto results = rmw_uds::registry_query(
    header, rmw_uds::ENTRY_NODE, nullptr, "survivor", nullptr);
  EXPECT_EQ(1u, results.size());

  rmw_uds::registry_remove(header, live_idx);
  header->max_entries = original_max;
}

// An existing shm file with a smaller size (e.g., created by a previous
// build of this RMW with a different RegistryEntrySlot layout) must be
// detected and replaced. Without this, mmap'ing the larger expected size on
// top of the smaller file would SIGBUS on first slot-array access — the
// exact failure mode seen in production when REGISTRY_VERSION was bumped
// from 2 to 3 without cleaning /dev/shm.
TEST_F(RegistryTest, OpenReplacesShmWithWrongSize)
{
  // Tear down our SetUp() registry; we want to set up a hostile starting
  // state by hand.
  rmw_uds::registry_close(registry_fd, registry_ptr, registry_size);
  registry_ptr = nullptr;
  registry_fd = -1;

  // Create a too-small shm file under the name our domain would use.
  char name[64];
  std::snprintf(name, sizeof(name), "/ros2_uds_%zu", domain_id);
  shm_unlink(name);
  int bad_fd = shm_open(name, O_CREAT | O_EXCL | O_RDWR, 0666);
  ASSERT_GE(bad_fd, 0);
  // 4 KB is much smaller than the real registry size — guaranteed mismatch.
  ASSERT_EQ(0, ftruncate(bad_fd, 4096));
  close(bad_fd);

  // Now open the registry normally. It must detect the size mismatch,
  // unlink the stale file, and create a fresh one of the right size.
  registry_fd = rmw_uds::registry_open(domain_id, &registry_ptr, &registry_size);
  ASSERT_GE(registry_fd, 0);
  ASSERT_NE(nullptr, registry_ptr);

  auto * header = rmw_uds::registry_header(registry_ptr);
  EXPECT_EQ(rmw_uds::REGISTRY_VERSION, header->version.load());

  // Round-trip an entry to confirm the new file is fully usable
  // (also implicitly exercises every slot is mapped — would SIGBUS if not).
  rmw_uds::RegistryEntry e;
  std::memset(&e, 0, sizeof(e));
  e.type = rmw_uds::ENTRY_NODE;
  e.pid = getpid();
  std::strncpy(e.node_name, "post_recovery", sizeof(e.node_name) - 1);
  auto idx = rmw_uds::registry_add(header, e);
  ASSERT_GE(idx, 0);
  rmw_uds::registry_remove(header, idx);
}

// A creator that dies after sizing the object but before publishing the
// version leaves version 0, and its flock goes with it: the next opener
// initializes the registry instead of waiting or failing.
TEST_F(RegistryTest, OpenFinishesARegistryWhoseCreatorDied)
{
  rmw_uds::registry_close(registry_fd, registry_ptr, registry_size);
  registry_ptr = nullptr;
  registry_fd = -1;
  int dead_fd = create_unpublished_registry();
  ASSERT_GE(dead_fd, 0);
  struct stat dead;
  ASSERT_EQ(0, fstat(dead_fd, &dead));
  close(dead_fd);  // right size, version still 0, no lock held

  registry_fd = rmw_uds::registry_open(domain_id, &registry_ptr, &registry_size);
  ASSERT_GE(registry_fd, 0);
  struct stat opened;
  ASSERT_EQ(0, fstat(registry_fd, &opened));
  EXPECT_EQ(dead.st_ino, opened.st_ino) << "replaced the object instead of finishing it";
  auto * header = rmw_uds::registry_header(registry_ptr);
  EXPECT_EQ(rmw_uds::REGISTRY_VERSION, header->version.load());
  EXPECT_EQ(rmw_uds::REGISTRY_MAX_ENTRIES, header->max_entries);
}

// Whether process pid has the object st describes open.
static bool holds_open(pid_t pid, const struct stat & obj)
{
  const std::string dir = "/proc/" + std::to_string(pid) + "/fd";
  DIR * d = opendir(dir.c_str());
  if (!d) {
    return false;
  }
  bool found = false;
  while (const dirent * e = readdir(d)) {
    struct stat st;
    if (stat((dir + "/" + e->d_name).c_str(), &st) == 0 &&
      st.st_dev == obj.st_dev && st.st_ino == obj.st_ino)
    {
      found = true;
      break;
    }
  }
  closedir(d);
  return found;
}

// An opener that finds another process initializing (holding the flock on a
// version-0 object) waits for it rather than initializing the registry again,
// and does not wait for that process to stop using it.
TEST_F(RegistryTest, OpenWaitsForAnInitializerHoldingTheLock)
{
  constexpr uint64_t kChildMark = 0x5eed;
  rmw_uds::registry_close(registry_fd, registry_ptr, registry_size);
  registry_ptr = nullptr;
  registry_fd = -1;
  int obj = create_unpublished_registry();
  ASSERT_GE(obj, 0);
  struct stat obj_st;
  ASSERT_EQ(0, fstat(obj, &obj_st));
  close(obj);  // the only fd this process then has on it is the one registry_open opens
  char name[64];
  std::snprintf(name, sizeof(name), "/ros2_uds_%zu", domain_id);
  const pid_t parent = getpid();
  int locked[2];
  int opened[2];
  ASSERT_EQ(0, pipe(locked));
  ASSERT_EQ(0, pipe(opened));
  pid_t child = fork();
  ASSERT_GE(child, 0);
  if (child == 0) {
    close(locked[0]);
    close(opened[1]);
    int fd = shm_open(name, O_RDWR, 0666);
    if (fd < 0 || flock(fd, LOCK_EX) != 0) {_exit(1);}
    auto _w [[maybe_unused]] = write(locked[1], "x", 1);
    // Publish only once the opener holds the object: published earlier, it
    // would find the registry initialized and never meet the lock.
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!holds_open(parent, obj_st)) {
      if (std::chrono::steady_clock::now() >= deadline) {_exit(4);}
      usleep(1000);
    }
    usleep(300 * 1000);  // a slow initializer
    void * ptr = mmap(nullptr, unpublished_size(), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
    if (ptr == MAP_FAILED) {_exit(2);}
    auto * h = rmw_uds::registry_header(ptr);
    if (h->version.load() != 0) {_exit(3);}  // the parent initialized it meanwhile
    h->max_entries = rmw_uds::REGISTRY_MAX_ENTRIES;
    h->generation.store(kChildMark);  // initialize_header leaves generation 0
    h->version.store(rmw_uds::REGISTRY_VERSION, std::memory_order_release);
    flock(fd, LOCK_SH);  // as every user of a registry does
    char c;
    auto _r [[maybe_unused]] = read(opened[0], &c, 1);
    _exit(0);
  }
  close(locked[1]);
  close(opened[0]);
  char c;
  auto _r [[maybe_unused]] = read(locked[0], &c, 1);
  close(locked[0]);

  const auto start = std::chrono::steady_clock::now();
  registry_fd = rmw_uds::registry_open(domain_id, &registry_ptr, &registry_size);
  const auto waited = std::chrono::steady_clock::now() - start;
  close(opened[1]);
  // Read before the reap: once the child has exited it has published, so a
  // read after it would also pass for an open that returned too early.
  uint64_t mark = 0;
  uint32_t version = 0;
  if (registry_fd >= 0) {
    mark = rmw_uds::registry_header(registry_ptr)->generation.load();
    version = rmw_uds::registry_header(registry_ptr)->version.load();
  }
  int status = 0;  // reaped before the ASSERT below can return
  EXPECT_EQ(child, waitpid(child, &status, 0));
  EXPECT_TRUE(WIFEXITED(status) && WEXITSTATUS(status) == 0)
    << "3: initialized meanwhile, 4: the open never held the object";
  ASSERT_GE(registry_fd, 0);
  EXPECT_EQ(kChildMark, mark) << "initialized instead of waiting";
  EXPECT_GE(waited, std::chrono::milliseconds(250)) << "initialized instead of waiting";
  EXPECT_LT(waited, std::chrono::milliseconds(1500)) << "waited for the lock, not the registry";
  EXPECT_EQ(rmw_uds::REGISTRY_VERSION, version);
}

// The wait is bounded: a lock held for good (a stuck or hostile process) makes
// the open fail instead of hanging every rmw_init in the domain.
TEST_F(RegistryTest, OpenGivesUpOnAStuckLockHolder)
{
  rmw_uds::registry_close(registry_fd, registry_ptr, registry_size);
  registry_ptr = nullptr;
  registry_fd = -1;
  int obj = create_unpublished_registry();
  ASSERT_GE(obj, 0);
  ASSERT_EQ(0, flock(obj, LOCK_EX));  // held by this test's own open file

  void * ptr = nullptr;
  size_t size = 0;
  const auto start = std::chrono::steady_clock::now();
  int fd = rmw_uds::registry_open(domain_id, &ptr, &size);
  const auto waited = std::chrono::steady_clock::now() - start;
  EXPECT_EQ(-1, fd);
  EXPECT_GE(waited, std::chrono::milliseconds(1500));
  EXPECT_LT(waited, std::chrono::seconds(10));
  if (fd >= 0) {
    rmw_uds::registry_close(fd, ptr, size);
  }
  close(obj);
}

// An open that created or initialized the registry gives up its exclusive lock
// before it returns. If a policy refuses the unlock (EPERM from seccomp or an
// LSM), a mapping of that open file would keep the lock for the life of the
// process, and every later opener would time out on it.
TEST_F(RegistryTest, OpenReleasesTheExclusiveLockWhenUnlockIsRefused)
{
  rmw_uds::registry_close(registry_fd, registry_ptr, registry_size);
  registry_ptr = nullptr;
  registry_fd = -1;
  char name[64];
  std::snprintf(name, sizeof(name), "/ros2_uds_%zu", domain_id);
  shm_unlink(name);  // the child creates it, under the lock
  pid_t child = fork();
  ASSERT_GE(child, 0);
  if (child == 0) {
    struct sock_filter filter[] = {
      BPF_STMT(BPF_LD | BPF_W | BPF_ABS, offsetof(struct seccomp_data, nr)),
      BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, __NR_flock, 0, 3),
      BPF_STMT(BPF_LD | BPF_W | BPF_ABS, offsetof(struct seccomp_data, args[1])),
      BPF_JUMP(BPF_JMP | BPF_JEQ | BPF_K, LOCK_UN, 0, 1),
      BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_ERRNO | EPERM),
      BPF_STMT(BPF_RET | BPF_K, SECCOMP_RET_ALLOW),
    };
    struct sock_fprog prog = {static_cast<uint16_t>(sizeof(filter) / sizeof(filter[0])), filter};
    if (prctl(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0 ||
      prctl(PR_SET_SECCOMP, SECCOMP_MODE_FILTER, &prog) != 0)
    {
      _exit(77);
    }
    void * ptr = nullptr;
    size_t size = 0;
    if (rmw_uds::registry_open(domain_id, &ptr, &size) < 0) {_exit(2);}
    int fd = shm_open(name, O_RDWR, 0666);
    if (fd < 0) {_exit(3);}
    _exit(flock(fd, LOCK_SH | LOCK_NB) == 0 ? 0 : 4);
  }
  int status = 0;
  ASSERT_EQ(child, waitpid(child, &status, 0));
  ASSERT_TRUE(WIFEXITED(status));
  if (WEXITSTATUS(status) == 77) {
    GTEST_SKIP() << "cannot install a seccomp filter here";
  }
  EXPECT_EQ(0, WEXITSTATUS(status))
    << "2: the open failed, 3: no registry was created, 4: the exclusive lock is still held";
}

// A process that holds the exclusive lock for good (stuck or hostile) delays those
// that join a running domain, but does not stop them.
TEST_F(RegistryTest, OpenOfAnInitializedRegistryGoesOnWithoutTheLock)
{
  char name[64];
  std::snprintf(name, sizeof(name), "/ros2_uds_%zu", domain_id);
  rmw_uds::registry_close(registry_fd, registry_ptr, registry_size);
  registry_ptr = nullptr;
  registry_fd = -1;
  int other = shm_open(name, O_RDWR, 0666);
  ASSERT_GE(other, 0);
  ASSERT_EQ(0, flock(other, LOCK_EX | LOCK_NB));

  void * ptr = nullptr;
  size_t size = 0;
  const auto start = std::chrono::steady_clock::now();
  int fd = rmw_uds::registry_open(domain_id, &ptr, &size);
  const auto waited = std::chrono::steady_clock::now() - start;
  EXPECT_GE(fd, 0);
  EXPECT_LT(waited, std::chrono::seconds(10));
  if (fd >= 0) {
    rmw_uds::registry_close(fd, ptr, size);
  }
  close(other);
}

// Every process shares the registry's flock from open to close, and an opener
// deletes a registry of another layout only under the exclusive one. So a partial
// upgrade gets an error instead of a second graph beside the first, and a registry
// that nobody has open is replaced.
TEST_F(RegistryTest, OpenNeverDeletesARegistryInUse)
{
  void * joined_ptr = nullptr;
  size_t joined_size = 0;
  const int joined = rmw_uds::registry_open(domain_id, &joined_ptr, &joined_size);
  ASSERT_GE(joined, 0);
  rmw_uds::registry_close(registry_fd, registry_ptr, registry_size);  // its creator leaves
  registry_ptr = nullptr;
  rmw_uds::registry_header(joined_ptr)->version.store(rmw_uds::REGISTRY_VERSION + 1);

  testing::internal::CaptureStderr();
  registry_fd = rmw_uds::registry_open(domain_id, &registry_ptr, &registry_size);
  const std::string log = testing::internal::GetCapturedStderr();
  struct stat st {};
  EXPECT_EQ(0, fstat(joined, &st));
  EXPECT_EQ(1u, st.st_nlink) << "deleted while a process has it open";
  EXPECT_EQ(-1, registry_fd);
  EXPECT_NE(std::string::npos, log.find("domain " + std::to_string(domain_id))) << log;
  EXPECT_NE(std::string::npos, log.find("pid " + std::to_string(getpid()))) << log;

  rmw_uds::registry_close(joined, joined_ptr, joined_size);
  if (registry_fd < 0) {
    registry_fd = rmw_uds::registry_open(domain_id, &registry_ptr, &registry_size);
  }
  ASSERT_GE(registry_fd, 0);
  EXPECT_EQ(
    rmw_uds::REGISTRY_VERSION, rmw_uds::registry_header(registry_ptr)->version.load());
}

// The registry takes tmpfs memory only for the pages in use, so it fits a
// small /dev/shm (Docker's default is 64 MB). A whole-region memset at open
// would commit all of it.
TEST_F(RegistryTest, RegistryCommitsOnlyThePagesInUse)
{
  const uintptr_t page = static_cast<uintptr_t>(sysconf(_SC_PAGESIZE));
  void * first = reinterpret_cast<void *>(reinterpret_cast<uintptr_t>(registry_ptr) & ~(page - 1));
  if (madvise(first, page, MADV_POPULATE_WRITE) != 0 && errno == EINVAL) {
    GTEST_SKIP() << "kernel before 5.14: the registry is zero-filled at creation, as before";
  }
  auto * header = rmw_uds::registry_header(registry_ptr);
  std::vector<rmw_uds::RegistryIndex> indices;
  for (int i = 0; i < 10; ++i) {
    rmw_uds::RegistryEntry e;
    std::memset(&e, 0, sizeof(e));
    e.type = rmw_uds::ENTRY_NODE;
    e.pid = getpid();
    std::snprintf(e.node_name, sizeof(e.node_name), "sparse_%d", i);
    auto idx = rmw_uds::registry_add(header, e);
    ASSERT_GE(idx, 0);
    indices.push_back(idx);
  }
  struct stat st;
  ASSERT_EQ(0, fstat(registry_fd, &st));
  EXPECT_LT(static_cast<int64_t>(st.st_blocks) * 512, 4 * 1024 * 1024);
  for (const auto idx : indices) {
    rmw_uds::registry_remove(header, idx);
  }
}

// A process that gets EINVAL for MADV_POPULATE_WRITE (a kernel before 5.14, or
// a seccomp policy that answers it so) cannot commit registry pages as it
// touches them, so it commits the whole registry when it opens it: the one
// another process created sparse, and one it creates. Otherwise a slot write
// on an uncommitted page raises SIGBUS on a full /dev/shm instead of failing.
TEST_F(RegistryTest, OpenWithoutPopulateWriteCommitsTheWholeRegistry)
{
  // Unmapped here, the registry stays sparse for the child to join, and is
  // freed once the child unlinks it: two fully committed registries would not
  // fit Docker's default 64 MB /dev/shm.
  rmw_uds::registry_close(registry_fd, registry_ptr, registry_size);
  registry_ptr = nullptr;
  registry_fd = -1;
  pid_t child = fork();
  ASSERT_GE(child, 0);
  if (child == 0) {
    if (!refuse_populate_write()) {
      _exit(77);
    }
    auto committed = [](int fd, size_t size) {
        struct stat st;
        return fstat(fd, &st) == 0 &&
               static_cast<uint64_t>(st.st_blocks) * 512 >= static_cast<uint64_t>(size);
      };
    void * ptr = nullptr;
    size_t size = 0;
    int fd = rmw_uds::registry_open(domain_id, &ptr, &size);  // joins the parent's
    if (fd < 0) {_exit(2);}
    if (!committed(fd, size)) {_exit(3);}
    rmw_uds::RegistryEntry e;
    std::memset(&e, 0, sizeof(e));
    e.type = rmw_uds::ENTRY_NODE;
    e.pid = getpid();
    if (rmw_uds::registry_add(rmw_uds::registry_header(ptr), e) < 0) {_exit(7);}
    rmw_uds::registry_close(fd, ptr, size);
    char name[64];
    std::snprintf(name, sizeof(name), "/ros2_uds_%zu", domain_id);
    shm_unlink(name);
    fd = rmw_uds::registry_open(domain_id, &ptr, &size);  // creates one
    if (fd < 0) {_exit(4);}
    if (rmw_uds::registry_header(ptr)->version.load() != rmw_uds::REGISTRY_VERSION) {_exit(5);}
    _exit(committed(fd, size) ? 0 : 6);
  }
  int status = 0;
  ASSERT_EQ(child, waitpid(child, &status, 0));
  ASSERT_TRUE(WIFEXITED(status));
  if (WEXITSTATUS(status) == 77) {
    GTEST_SKIP() << "cannot install a seccomp filter here";
  }
  EXPECT_EQ(0, WEXITSTATUS(status))
    << "2/4: open failed, 3: joined without committing, 5: no version, 6: created without "
    "committing, 7: could not add to the one it joined";
}

// A process without MADV_POPULATE_WRITE lists each mapping it commits whole, so
// that its adds take EINVAL as committed. When the list is full, the open fails
// instead of returning a mapping whose adds would then fail on EINVAL, and
// before it commits the registry, so the refusal takes no memory.
TEST_F(RegistryTest, OpenWithoutPopulateWriteFailsOnceItCannotListTheMapping)
{
  char name[64];
  std::snprintf(name, sizeof(name), "/ros2_uds_%zu", domain_id);
  pid_t child = fork();
  ASSERT_GE(child, 0);
  if (child == 0) {
    if (!refuse_populate_write()) {
      _exit(77);
    }
    void * ptr = nullptr;
    size_t size = 0;
    int opened = 0;
    while (opened < 65 && rmw_uds::registry_open(domain_id, &ptr, &size) >= 0) {
      ++opened;
    }
    // 64 fill the list, or 63 when the fixture's own mapping was listed too.
    if (opened < 63 || opened > 64) {
      _exit(2);
    }
    // A fresh registry under the same name, for the next open to create.
    shm_unlink(name);
    _exit(rmw_uds::registry_open(domain_id, &ptr, &size) < 0 ? 0 : 1);
  }
  int status = 0;
  ASSERT_EQ(child, waitpid(child, &status, 0));
  ASSERT_TRUE(WIFEXITED(status));
  if (WEXITSTATUS(status) == 77) {
    GTEST_SKIP() << "cannot install a seccomp filter here";
  }
  ASSERT_EQ(0, WEXITSTATUS(status))
    << "1: an open succeeded past the list's capacity; 2: the list did not hold 64";
  // The refused open created that registry and committed its header only.
  struct stat st;
  ASSERT_EQ(0, stat((std::string("/dev/shm") + name).c_str(), &st));
  EXPECT_LT(static_cast<int64_t>(st.st_blocks) * 512, 4 * 1024 * 1024);
}

// A seccomp filter installed after registry_open can refuse MADV_POPULATE_WRITE
// on a registry the open did not commit whole. EINVAL then says nothing about
// a new slot's page, so the add fails rather than claim a slot whose first
// access a full /dev/shm would turn into SIGBUS.
TEST_F(RegistryTest, AddFailsWhenAFilterAfterTheOpenRefusesPopulateWrite)
{
  const uintptr_t page = static_cast<uintptr_t>(sysconf(_SC_PAGESIZE));
  void * first = reinterpret_cast<void *>(reinterpret_cast<uintptr_t>(registry_ptr) & ~(page - 1));
  if (madvise(first, page, MADV_POPULATE_WRITE) != 0 && errno == EINVAL) {
    GTEST_SKIP() << "kernel before 5.14: the open committed the whole registry";
  }
  pid_t child = fork();
  ASSERT_GE(child, 0);
  if (child == 0) {
    if (!refuse_populate_write()) {
      _exit(77);
    }
    rmw_uds::RegistryEntry e;
    std::memset(&e, 0, sizeof(e));
    e.type = rmw_uds::ENTRY_NODE;
    e.pid = getpid();
    _exit(rmw_uds::registry_add(rmw_uds::registry_header(registry_ptr), e) < 0 ? 0 : 1);
  }
  int status = 0;
  ASSERT_EQ(child, waitpid(child, &status, 0));
  ASSERT_TRUE(WIFEXITED(status));
  if (WEXITSTATUS(status) == 77) {
    GTEST_SKIP() << "cannot install a seccomp filter here";
  }
  EXPECT_EQ(0, WEXITSTATUS(status)) << "added to a registry it had not committed";
  // Refused before the claim: the fresh registry's first slot is still free.
  EXPECT_EQ(
    rmw_uds::ENTRY_EMPTY,
    rmw_uds::registry_slots(rmw_uds::registry_header(registry_ptr))[0].state.load());
}

// On a /dev/shm with no room left, not even for the header's second page, an
// open still reclaims a stale object of the right size instead of failing on it
// at every open: it reads the version with pread, which takes no tmpfs memory,
// before it commits anything. Both ways a commit fails are covered: fallocate's
// ENOSPC for a process without MADV_POPULATE_WRITE, and MADV_POPULATE_WRITE's
// EFAULT.
TEST_F(RegistryTest, OpenReclaimsAStaleRegistryOnAFullDevShm)
{
  rmw_uds::registry_close(registry_fd, registry_ptr, registry_size);
  registry_ptr = nullptr;
  registry_fd = -1;
  for (const uint32_t madvise_errno : {EINVAL, EFAULT}) {
    int stale = create_unpublished_registry();
    ASSERT_GE(stale, 0);
    // Only the version's page is written: the rest of the header stays sparse.
    const uint32_t wrong = rmw_uds::REGISTRY_VERSION + 1;
    const bool staged =
      pwrite(stale, &wrong, sizeof(wrong), 0) == static_cast<ssize_t>(sizeof(wrong));
    struct stat before {};
    const bool statted_before = fstat(stale, &before) == 0;
    pid_t child = staged ? fork() : -1;
    if (child == 0) {
      if (!refuse_populate_write(0, madvise_errno)) {
        _exit(77);
      }
      void * ptr = nullptr;
      size_t size = 0;
      int fd = rmw_uds::registry_open(domain_id, &ptr, &size);
      if (fd >= 0) {
        rmw_uds::registry_close(fd, ptr, size);
      }
      _exit(0);
    }
    int status = 0;
    const bool reaped = child > 0 && waitpid(child, &status, 0) == child;
    struct stat st {};
    const bool statted = fstat(stale, &st) == 0;  // st_nlink 0 once the name is unlinked
    close(stale);
    ASSERT_TRUE(staged && statted_before && reaped && statted && WIFEXITED(status));
    if (WEXITSTATUS(status) == 77) {
      GTEST_SKIP() << "cannot install a seccomp filter here";
    }
    EXPECT_EQ(0u, st.st_nlink) << "the stale registry was not reclaimed, madvise errno "
                               << madvise_errno;
    EXPECT_EQ(before.st_blocks, st.st_blocks) << "the open took memory for a stale registry";
  }
}

// What another process does before the next flock() of this one.
static std::function<void()> before_flock;

// The one that registry_open calls, in place of the C library's.
extern "C" int flock(int fd, int operation) noexcept
{
  if (before_flock) {
    std::exchange(before_flock, nullptr)();
  }
  return static_cast<int>(syscall(SYS_flock, fd, operation));
}

// An opener has a stale (wrong-size) registry open, and before it gets the lock,
// another one deletes it and creates a fresh one. The first must join that one,
// not delete it by name and split the domain.
TEST_F(RegistryTest, OpenJoinsTheRegistryThatReplacedAStaleOne)
{
  rmw_uds::registry_close(registry_fd, registry_ptr, registry_size);
  registry_ptr = nullptr;
  registry_fd = -1;
  char name[64];
  std::snprintf(name, sizeof(name), "/ros2_uds_%zu", domain_id);
  shm_unlink(name);
  const int stale = shm_open(name, O_CREAT | O_EXCL | O_RDWR, 0666);
  ASSERT_GE(stale, 0);
  ASSERT_EQ(0, ftruncate(stale, 4096));
  close(stale);

  int other_fd = -1;
  void * other_ptr = nullptr;
  size_t other_size = 0;
  before_flock = [&]() {
      other_fd = rmw_uds::registry_open(domain_id, &other_ptr, &other_size);
    };
  registry_fd = rmw_uds::registry_open(domain_id, &registry_ptr, &registry_size);
  ASSERT_GE(other_fd, 0);
  ASSERT_GE(registry_fd, 0);
  struct stat other, own;
  ASSERT_EQ(0, fstat(other_fd, &other));
  ASSERT_EQ(0, fstat(registry_fd, &own));
  EXPECT_EQ(other.st_ino, own.st_ino) << "the openers ended up on different registries";
  rmw_uds::registry_close(other_fd, other_ptr, other_size);
}

// Processes that open a new registry at the same instant all end up on one
// registry, and every entry they add is visible.
TEST_F(RegistryTest, ConcurrentOpensKeepEveryEntry)
{
  rmw_uds::registry_close(registry_fd, registry_ptr, registry_size);
  registry_ptr = nullptr;
  registry_fd = -1;
  char name[64];
  std::snprintf(name, sizeof(name), "/ros2_uds_%zu", domain_id);
  shm_unlink(name);

  constexpr int kProcs = 16;
  int go[2], added[2], hold[2];
  ASSERT_EQ(0, pipe(go));
  ASSERT_EQ(0, pipe(added));
  ASSERT_EQ(0, pipe(hold));
  std::vector<pid_t> children;
  for (int i = 0; i < kProcs; ++i) {
    pid_t pid = fork();
    if (pid < 0) {
      ADD_FAILURE() << "fork failed";
      break;
    }
    if (pid == 0) {
      close(go[1]);
      close(added[0]);
      close(hold[1]);
      char c;
      // Returns once the parent closes go[1]: every child starts together.
      auto _g [[maybe_unused]] = read(go[0], &c, 1);
      void * ptr = nullptr;
      size_t sz = 0;
      if (rmw_uds::registry_open(domain_id, &ptr, &sz) < 0) {_exit(1);}
      rmw_uds::RegistryEntry e;
      std::memset(&e, 0, sizeof(e));
      e.type = rmw_uds::ENTRY_NODE;
      e.pid = getpid();
      std::snprintf(e.node_name, sizeof(e.node_name), "racer_%d", i);
      if (rmw_uds::registry_add(rmw_uds::registry_header(ptr), e) < 0) {_exit(2);}
      auto _a [[maybe_unused]] = write(added[1], "x", 1);
      close(added[1]);
      // Stay alive (a live pid) until the parent has counted.
      auto _h [[maybe_unused]] = read(hold[0], &c, 1);
      _exit(0);
    }
    children.push_back(pid);
  }
  close(go[0]);
  close(go[1]);
  close(added[1]);  // so the read below ends if a child dies before writing
  int got = 0;
  char c;
  while (got < kProcs && read(added[0], &c, 1) == 1) {++got;}
  EXPECT_EQ(kProcs, got) << "some child failed to open or add";

  registry_fd = rmw_uds::registry_open(domain_id, &registry_ptr, &registry_size);
  EXPECT_GE(registry_fd, 0);
  if (registry_fd >= 0) {
    auto nodes = rmw_uds::registry_query(
      rmw_uds::registry_header(registry_ptr), rmw_uds::ENTRY_NODE, nullptr, nullptr, nullptr);
    EXPECT_EQ(static_cast<size_t>(got), nodes.size());
  }

  close(hold[1]);
  for (pid_t pid : children) {
    int status = 0;
    EXPECT_EQ(pid, waitpid(pid, &status, 0));
    EXPECT_TRUE(WIFEXITED(status) && WEXITSTATUS(status) == 0);
  }
  close(added[0]);
  close(hold[0]);
}

// Live-PID entries must survive the overflow reclamation pass.
TEST_F(RegistryTest, AddOverflowKeepsLivePidEntries)
{
  auto * header = rmw_uds::registry_header(registry_ptr);
  const uint32_t original_max = header->max_entries;
  header->max_entries = 4;

  // Half live, half dead.
  for (uint32_t i = 0; i < header->max_entries; ++i) {
    rmw_uds::RegistryEntry e;
    std::memset(&e, 0, sizeof(e));
    e.type = rmw_uds::ENTRY_NODE;
    e.pid = (i % 2 == 0) ? getpid() : DEAD_PID;
    std::snprintf(e.node_name, sizeof(e.node_name), "n_%u", i);
    ASSERT_GE(rmw_uds::registry_add(header, e), 0);
  }

  rmw_uds::RegistryEntry extra;
  std::memset(&extra, 0, sizeof(extra));
  extra.type = rmw_uds::ENTRY_NODE;
  extra.pid = getpid();
  std::strncpy(extra.node_name, "extra", sizeof(extra.node_name) - 1);
  auto extra_idx = rmw_uds::registry_add(header, extra);
  EXPECT_GE(extra_idx, 0);

  auto all = rmw_uds::registry_query(
    header, rmw_uds::ENTRY_NODE, nullptr, nullptr, nullptr);
  // All remaining entries must have a live PID (ours) — no dead PIDs left.
  for (const auto & r : all) {
    EXPECT_NE(0, std::strncmp(r.node_name.c_str(), "n_1", 3))
      << "dead-PID entry '" << r.node_name << "' survived overflow cleanup";
    EXPECT_NE(0, std::strncmp(r.node_name.c_str(), "n_3", 3))
      << "dead-PID entry '" << r.node_name << "' survived overflow cleanup";
  }

  header->max_entries = original_max;
}

// Issue #53: ring_doorbells walks the header's doorbell_bits bitmap instead of
// every slot below high_water_slot, so the bitmap must name exactly the slots
// that hold a doorbell - set on add, cleared on remove and on stale reclaim.
// Fails to build on a registry without the bitmap.
static bool doorbell_bit(rmw_uds::RegistryHeader * header, int32_t idx)
{
  return (header->doorbell_bits[idx / 64].load() >> (idx % 64)) & 1u;
}

TEST_F(RegistryTest, DoorbellBitTracksDoorbellSlots)
{
  auto * header = rmw_uds::registry_header(registry_ptr);
  rmw_uds::RegistryEntry e;
  std::memset(&e, 0, sizeof(e));
  e.pid = getpid();
  std::vector<rmw_uds::RegistryIndex> nodes;
  e.type = rmw_uds::ENTRY_NODE;
  for (int i = 0; i < 70; ++i) {  // push the doorbell into the second word
    nodes.push_back(rmw_uds::registry_add(header, e));
    ASSERT_GE(nodes.back(), 0);
  }
  e.type = rmw_uds::ENTRY_DOORBELL;
  const auto bell = rmw_uds::registry_add(header, e);
  ASSERT_EQ(70, bell);
  EXPECT_TRUE(doorbell_bit(header, bell));
  for (const auto n : nodes) {
    EXPECT_FALSE(doorbell_bit(header, n)) << "node slot " << n;
  }
  rmw_uds::registry_remove(header, bell);
  EXPECT_FALSE(doorbell_bit(header, bell)) << "remove left the bit set";

  e.pid = DEAD_PID;  // a crashed process's doorbell
  const auto ghost = rmw_uds::registry_add(header, e);
  ASSERT_GE(ghost, 0);
  EXPECT_TRUE(doorbell_bit(header, ghost));
  rmw_uds::registry_cleanup_stale(header);
  EXPECT_FALSE(doorbell_bit(header, ghost)) << "stale reclaim left the bit set";

  for (const auto n : nodes) {
    rmw_uds::registry_remove(header, n);
  }
}

// A bound, non-blocking datagram socket standing in for a doorbell or a data
// endpoint; the caller closes socks and unlinks paths.
static std::string bind_test_socket(
  const char * tag, std::vector<int> & socks, std::vector<std::string> & paths)
{
  const std::string path = "/tmp/test_registry_" + std::to_string(getpid()) + "_" + tag;
  unlink(path.c_str());
  const int s = socket(AF_UNIX, SOCK_DGRAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
  sockaddr_un addr{};
  addr.sun_family = AF_UNIX;
  std::snprintf(addr.sun_path, sizeof(addr.sun_path), "%s", path.c_str());
  EXPECT_EQ(0, bind(s, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)));
  socks.push_back(s);
  paths.push_back(path);
  return path;
}

// Drains s and returns how many wake octets were queued on it.
static int pending(int s)
{
  int n = 0;
  uint8_t b;
  while (recv(s, &b, 1, MSG_DONTWAIT) == 1) {
    ++n;
  }
  return n;
}

// A mutation rings every doorbell the bitmap names, in any word, and nothing
// else: a stale bit over a slot that is not a doorbell (here forced by hand)
// must not send the wake octet to that slot's data socket.
TEST_F(RegistryTest, MutationRingsOnlyDoorbellSlots)
{
  auto * header = rmw_uds::registry_header(registry_ptr);
  std::vector<int> socks;
  std::vector<std::string> paths;
  auto bind_socket = [&](const char * tag) {return bind_test_socket(tag, socks, paths);};
  rmw_uds::RegistryEntry e;
  std::memset(&e, 0, sizeof(e));
  e.pid = getpid();
  e.type = rmw_uds::ENTRY_NODE;
  std::vector<rmw_uds::RegistryIndex> fill;
  for (int i = 0; i < 130; ++i) {
    fill.push_back(rmw_uds::registry_add(header, e));
  }
  e.type = rmw_uds::ENTRY_DOORBELL;
  std::strncpy(e.socket_path, bind_socket("high").c_str(), sizeof(e.socket_path) - 1);
  const auto high = rmw_uds::registry_add(header, e);  // word 2
  rmw_uds::registry_remove(header, fill[5]);
  std::strncpy(e.socket_path, bind_socket("low").c_str(), sizeof(e.socket_path) - 1);
  const auto low = rmw_uds::registry_add(header, e);  // reuses slot 5, word 0
  ASSERT_EQ(130, high);
  ASSERT_EQ(5, low);
  e.type = rmw_uds::ENTRY_SUBSCRIPTION;
  std::strncpy(e.socket_path, bind_socket("data").c_str(), sizeof(e.socket_path) - 1);
  const auto data = rmw_uds::registry_add(header, e);
  ASSERT_GE(data, 0);
  header->doorbell_bits[data / 64].fetch_or(uint64_t{1} << (data % 64));
  pending(socks[0]);
  pending(socks[1]);  // the remove of fill[5] and the subscription's add rang them

  e.type = rmw_uds::ENTRY_NODE;
  e.socket_path[0] = '\0';
  const auto node = rmw_uds::registry_add(header, e);
  EXPECT_EQ(1, pending(socks[0])) << "doorbell in slot " << high << " not rung";
  EXPECT_EQ(1, pending(socks[1])) << "doorbell in slot " << low << " not rung";
  EXPECT_EQ(0, pending(socks[2])) << "a stale bit sent the wake octet to a data socket";

  header->doorbell_bits[data / 64].fetch_and(~(uint64_t{1} << (data % 64)));
  for (const auto idx : {node, data, high, low}) {
    rmw_uds::registry_remove(header, idx);
  }
  for (const auto idx : fill) {
    rmw_uds::registry_remove(header, idx);
  }
  for (size_t i = 0; i < socks.size(); ++i) {
    close(socks[i]);
    unlink(paths[i].c_str());
  }
}

// The bitmap walk's word boundary: a doorbell in the last bit of word 0 (slot
// 63) and one in the first bit of word 1 (slot 64) are each rung exactly once.
// An off-by-one in the skip-to-next-word step loses or doubles one of them.
TEST_F(RegistryTest, MutationRingsDoorbellsAtWordBoundary)
{
  auto * header = rmw_uds::registry_header(registry_ptr);
  std::vector<int> socks;
  std::vector<std::string> paths;
  rmw_uds::RegistryEntry e;
  std::memset(&e, 0, sizeof(e));
  e.pid = getpid();
  e.type = rmw_uds::ENTRY_NODE;
  std::vector<rmw_uds::RegistryIndex> fill;
  for (int i = 0; i < 63; ++i) {
    fill.push_back(rmw_uds::registry_add(header, e));
  }
  e.type = rmw_uds::ENTRY_DOORBELL;
  std::strncpy(e.socket_path, bind_test_socket("b63", socks, paths).c_str(),
    sizeof(e.socket_path) - 1);
  const auto b63 = rmw_uds::registry_add(header, e);
  std::strncpy(e.socket_path, bind_test_socket("b64", socks, paths).c_str(),
    sizeof(e.socket_path) - 1);
  const auto b64 = rmw_uds::registry_add(header, e);
  ASSERT_EQ(63, b63);
  ASSERT_EQ(64, b64);

  e.type = rmw_uds::ENTRY_NODE;
  e.socket_path[0] = '\0';
  const auto node = rmw_uds::registry_add(header, e);  // slot 65: one ring
  ASSERT_EQ(65, node);
  EXPECT_EQ(1, pending(socks[0])) << "doorbell in slot 63 not rung exactly once";
  EXPECT_EQ(1, pending(socks[1])) << "doorbell in slot 64 not rung exactly once";
  rmw_uds::registry_remove(header, node);
  EXPECT_EQ(1, pending(socks[0]));
  EXPECT_EQ(1, pending(socks[1]));

  for (const auto idx : {b63, b64}) {
    rmw_uds::registry_remove(header, idx);
  }
  for (const auto idx : fill) {
    rmw_uds::registry_remove(header, idx);
  }
  for (size_t i = 0; i < socks.size(); ++i) {
    close(socks[i]);
    unlink(paths[i].c_str());
  }
}

// The header is shared memory any local process can write (0666). A corrupt
// high_water_slot or max_entries must not walk the slot array or doorbell_bits
// past their REGISTRY_MAX_ENTRIES entries: add, ring, query and cleanup clamp.
// Without the clamp, ring_doorbells reads far past the mapping and crashes.
TEST_F(RegistryTest, CorruptHeaderBoundsStayInsideTheRegistry)
{
  auto * header = rmw_uds::registry_header(registry_ptr);
  std::vector<int> socks;
  std::vector<std::string> paths;
  rmw_uds::RegistryEntry e;
  std::memset(&e, 0, sizeof(e));
  e.pid = getpid();
  e.type = rmw_uds::ENTRY_DOORBELL;
  std::strncpy(e.socket_path, bind_test_socket("corrupt", socks, paths).c_str(),
    sizeof(e.socket_path) - 1);
  const auto bell = rmw_uds::registry_add(header, e);
  ASSERT_GE(bell, 0);

  const uint32_t original_max = header->max_entries;
  const uint32_t original_hw = header->high_water_slot.load();
  header->max_entries = UINT32_MAX;
  header->high_water_slot.store(UINT32_MAX);

  e.type = rmw_uds::ENTRY_NODE;
  e.socket_path[0] = '\0';
  std::strncpy(e.node_name, "corrupt_bounds", sizeof(e.node_name) - 1);
  const auto node = rmw_uds::registry_add(header, e);
  ASSERT_GE(node, 0);
  EXPECT_EQ(1, pending(socks[0])) << "the doorbell was not rung";
  EXPECT_EQ(1u, rmw_uds::registry_query(
      header, rmw_uds::ENTRY_NODE, nullptr, "corrupt_bounds", nullptr).size());
  rmw_uds::registry_cleanup_stale(header);

  header->max_entries = original_max;
  header->high_water_slot.store(original_hw);
  rmw_uds::registry_remove(header, node);
  rmw_uds::registry_remove(header, bell);
  close(socks[0]);
  unlink(paths[0].c_str());
}
