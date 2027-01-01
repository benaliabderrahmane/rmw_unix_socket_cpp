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

#ifndef RMW_UNIX_SOCKET_CPP__PROCESS_HPP_
#define RMW_UNIX_SOCKET_CPP__PROCESS_HPP_

#include <cerrno>
#include <cstdio>

#include <poll.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/types.h>
#include <unistd.h>

namespace rmw_uds
{

// Whether a process with this pid runs in our PID namespace. One that has exited is
// dead even while its parent has not collected it: /proc still lists that zombie, and
// a server that crashed under a shell entrypoint would stay in the graph for good.
// /proc calls a process a zombie too when only its main thread has ended; a pidfd
// becomes readable only when the last thread has.
inline bool process_is_alive(pid_t pid)
{
  if (pid <= 0) {
    return false;
  }
  const int fd = static_cast<int>(syscall(SYS_pidfd_open, pid, 0));
  if (fd >= 0) {
    struct pollfd exited = {fd, POLLIN, 0};
    const bool alive = poll(&exited, 1, 0) != 1;
    close(fd);
    return alive;
  }
  if (errno == ESRCH || errno == EINVAL || errno == ENOENT) {
    return false;  // the last two (it depends on the kernel): the number is a thread's now
  }
  // No pidfd (Linux before 5.3, a seccomp filter, no free descriptor): a zombie or a
  // thread counts as alive here. Any error but ENOENT is no proof of death.
  char proc_path[32];
  std::snprintf(proc_path, sizeof(proc_path), "/proc/%d", pid);
  struct stat st;
  return stat(proc_path, &st) == 0 || errno != ENOENT;
}

}  // namespace rmw_uds

#endif  // RMW_UNIX_SOCKET_CPP__PROCESS_HPP_
