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
#include <sys/resource.h>

#include <string>

#include "rcutils/strdup.h"
#include "rmw/error_handling.h"
#include "rmw/rmw.h"
#include "rmw/init.h"
#include "rmw/init_options.h"

TEST(RmwInitTest, GetIdentifier)
{
  const char * id = rmw_get_implementation_identifier();
  ASSERT_NE(nullptr, id);
  EXPECT_STREQ("rmw_unix_socket_cpp", id);
}

TEST(RmwInitTest, GetSerializationFormat)
{
  const char * fmt = rmw_get_serialization_format();
  ASSERT_NE(nullptr, fmt);
  EXPECT_STREQ("cdr", fmt);
}

TEST(RmwInitTest, InitOptionsLifecycle)
{
  rmw_init_options_t options = rmw_get_zero_initialized_init_options();
  rcutils_allocator_t allocator = rcutils_get_default_allocator();

  EXPECT_EQ(RMW_RET_OK, rmw_init_options_init(&options, allocator));
  EXPECT_EQ(rmw_get_implementation_identifier(), options.implementation_identifier);

  // Copy
  rmw_init_options_t copy = rmw_get_zero_initialized_init_options();
  EXPECT_EQ(RMW_RET_OK, rmw_init_options_copy(&options, &copy));
  EXPECT_EQ(rmw_get_implementation_identifier(), copy.implementation_identifier);

  EXPECT_EQ(RMW_RET_OK, rmw_init_options_fini(&copy));
  EXPECT_EQ(RMW_RET_OK, rmw_init_options_fini(&options));
}

static void * failing_allocate(size_t, void *) {return nullptr;}
static void * failing_zero_allocate(size_t, size_t, void *) {return nullptr;}

TEST(RmwInitTest, InitOptionsCopyReportsEnclaveAllocFailure)
{
  rmw_init_options_t options = rmw_get_zero_initialized_init_options();
  rcutils_allocator_t allocator = rcutils_get_default_allocator();
  ASSERT_EQ(RMW_RET_OK, rmw_init_options_init(&options, allocator));
  options.enclave = rcutils_strdup("/", allocator);
  // Only the enclave copy allocates: no security root path, no static peers.
  options.allocator.allocate = failing_allocate;

  rmw_init_options_t copy = rmw_get_zero_initialized_init_options();
  EXPECT_EQ(RMW_RET_BAD_ALLOC, rmw_init_options_copy(&options, &copy));
  EXPECT_NE(
    std::string::npos,
    std::string(rmw_get_error_string().str).find("failed to copy enclave"));
  rmw_reset_error();
  // rmw: "If copy fails, destination init options will remain zero
  // initialized", so the same dst takes a retry.
  EXPECT_EQ(nullptr, copy.implementation_identifier);
  options.allocator = allocator;
  ASSERT_EQ(RMW_RET_OK, rmw_init_options_copy(&options, &copy));
  EXPECT_EQ(RMW_RET_OK, rmw_init_options_fini(&copy));

  EXPECT_EQ(RMW_RET_OK, rmw_init_options_fini(&options));
}

// The security root path and the static peers are copied before the enclave:
// a failure there must leave dst zero-initialized too.
TEST(RmwInitTest, InitOptionsCopyLeavesDstZeroWhenSecurityOrPeersFail)
{
  rcutils_allocator_t allocator = rcutils_get_default_allocator();
  for (bool peers : {false, true}) {
    SCOPED_TRACE(peers ? "static peers" : "security root path");
    rmw_init_options_t options = rmw_get_zero_initialized_init_options();
    ASSERT_EQ(RMW_RET_OK, rmw_init_options_init(&options, allocator));
    if (peers) {
      ASSERT_EQ(RMW_RET_OK, rmw_discovery_options_init(&options.discovery_options, 1, &allocator));
    } else {
      options.security_options.security_root_path = rcutils_strdup("/keys", allocator);
    }
    options.allocator.allocate = failing_allocate;
    options.allocator.zero_allocate = failing_zero_allocate;  // static peers use it

    rmw_init_options_t copy = rmw_get_zero_initialized_init_options();
    EXPECT_NE(RMW_RET_OK, rmw_init_options_copy(&options, &copy));
    rmw_reset_error();
    EXPECT_EQ(nullptr, copy.implementation_identifier);
    options.allocator = allocator;
    ASSERT_EQ(RMW_RET_OK, rmw_init_options_copy(&options, &copy));
    EXPECT_EQ(RMW_RET_OK, rmw_init_options_fini(&copy));

    EXPECT_EQ(RMW_RET_OK, rmw_init_options_fini(&options));
  }
}

TEST(RmwInitTest, InitShutdownLifecycle)
{
  rmw_init_options_t options = rmw_get_zero_initialized_init_options();
  rcutils_allocator_t allocator = rcutils_get_default_allocator();
  ASSERT_EQ(RMW_RET_OK, rmw_init_options_init(&options, allocator));
  options.domain_id = 96;
  options.enclave = rcutils_strdup("/", allocator);

  rmw_context_t context = rmw_get_zero_initialized_context();
  ASSERT_EQ(RMW_RET_OK, rmw_init(&options, &context));
  EXPECT_EQ(rmw_get_implementation_identifier(), context.implementation_identifier);
  EXPECT_EQ(96u, context.actual_domain_id);

  EXPECT_EQ(RMW_RET_OK, rmw_shutdown(&context));
  EXPECT_EQ(RMW_RET_OK, rmw_context_fini(&context));
  EXPECT_EQ(RMW_RET_OK, rmw_init_options_fini(&options));
}

// Whoever owns /tmp/ros2_uds can turn a domain's directory into a symlink. Init
// refuses it, and leaves nothing in the directory behind it.
TEST(RmwInitTest, InitRefusesASymlinkedSocketDirectory)
{
  char victim[] = "/tmp/rmw_uds_victim_XXXXXX";
  ASSERT_NE(nullptr, mkdtemp(victim));
  mkdir("/tmp/ros2_uds", 0777);
  const char * link = "/tmp/ros2_uds/152";
  unlink(link);
  ASSERT_EQ(0, symlink(victim, link));

  rmw_init_options_t options = rmw_get_zero_initialized_init_options();
  rcutils_allocator_t allocator = rcutils_get_default_allocator();
  ASSERT_EQ(RMW_RET_OK, rmw_init_options_init(&options, allocator));
  options.domain_id = 152;
  options.enclave = rcutils_strdup("/", allocator);
  rmw_context_t context = rmw_get_zero_initialized_context();
  EXPECT_EQ(RMW_RET_ERROR, rmw_init(&options, &context));
  rmw_reset_error();
  EXPECT_EQ(nullptr, context.impl);

  unlink(link);
  EXPECT_EQ(0, rmdir(victim)) << "init created something behind the symlink";
  EXPECT_EQ(RMW_RET_OK, rmw_init_options_fini(&options));
}

// Docker's default soft limit (1024) is below what one Nav2 container uses.
TEST(RmwInitTest, InitRaisesSoftFdLimitToHard)
{
  struct rlimit lim;
  ASSERT_EQ(0, getrlimit(RLIMIT_NOFILE, &lim));
  if (lim.rlim_max <= 256) {
    GTEST_SKIP() << "hard fd limit too low to lower the soft one";
  }
  lim.rlim_cur = 256;
  ASSERT_EQ(0, setrlimit(RLIMIT_NOFILE, &lim));

  rmw_init_options_t options = rmw_get_zero_initialized_init_options();
  rcutils_allocator_t allocator = rcutils_get_default_allocator();
  ASSERT_EQ(RMW_RET_OK, rmw_init_options_init(&options, allocator));
  options.domain_id = 96;
  options.enclave = rcutils_strdup("/", allocator);
  rmw_context_t context = rmw_get_zero_initialized_context();
  ASSERT_EQ(RMW_RET_OK, rmw_init(&options, &context));

  ASSERT_EQ(0, getrlimit(RLIMIT_NOFILE, &lim));
  EXPECT_EQ(lim.rlim_max, lim.rlim_cur);

  EXPECT_EQ(RMW_RET_OK, rmw_shutdown(&context));
  EXPECT_EQ(RMW_RET_OK, rmw_context_fini(&context));
  EXPECT_EQ(RMW_RET_OK, rmw_init_options_fini(&options));
}

TEST(RmwInitTest, NullArgumentsRejected)
{
  EXPECT_EQ(RMW_RET_INVALID_ARGUMENT, rmw_init(nullptr, nullptr));
  EXPECT_EQ(RMW_RET_INVALID_ARGUMENT, rmw_shutdown(nullptr));
  EXPECT_EQ(RMW_RET_INVALID_ARGUMENT, rmw_context_fini(nullptr));
}
