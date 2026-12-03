// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#ifndef IMPALA_TESTUTIL_DEATH_TEST_UTIL_H_
#define IMPALA_TESTUTIL_DEATH_TEST_UTIL_H_

#include <sys/resource.h>
#include <unistd.h>

#include <gtest/gtest.h>

#include "util/minidump.h"

namespace impala {

/// True if the current process is the child of a gtest death test. With the
/// "threadsafe" death test style the child is a re-execution of the test binary that
/// re-runs the fixture and the test body up to the death statement, then dies without
/// running any cleanup.
///
/// This does not use gtest's InDeathTestChild(), which depends on the death test style.
/// A re-executed child starts with the default style (the macro below only sets
/// "threadsafe" later, when the test body reaches it), so before that point
/// InDeathTestChild() would wrongly return false in the fixture and test body. The
/// internal flag is set from the command line gtest uses to re-execute the child.
inline bool InDeathTestChild() {
  return !GTEST_FLAG_GET(internal_run_death_test).empty();
}

/// Returns the pid of the process that owns the on-disk resources (temp files, scratch
/// directories) of the running test: the parent for a death test child, otherwise this
/// process. A child that uses paths derived from this pid works in locations the parent
/// can clean up, since the child dies before it can clean up after itself. Note that a
/// child must not use a path the parent is also using for live data.
inline pid_t DeathTestOwnerPid() { return InDeathTestChild() ? getppid() : getpid(); }

} // namespace impala

// Wrapper around gtest's ASSERT_DEBUG_DEATH that prevents coredumps and minidumps
// being generated as the result of the death test. It also selects gtest's
// "threadsafe" death test style, which re-executes the binary instead of calling fork()
// in a multithreaded process. With the in-process JVM and other threads running, a
// plain fork() can leave the child holding a lock (e.g. TCMalloc's pageheap_lock) that
// no surviving thread can release, hanging the test.
//
// Because the child is a re-execution of the test binary, it runs main(), the test
// fixture's SetUp() and the test body up to the death statement, all in a new process
// that dies without running any cleanup. Best practices for tests using this macro:
//  - Keep main() simple. Don't run the tests multiple times under different
//    configurations in a loop in main(), because the child starts at the beginning of
//    main() and would only ever run under the first configuration. Use gtest
//    parameterized tests (TEST_P and INSTANTIATE_TEST_SUITE_P) and apply the
//    configuration in SetUp(), so the child runs under the same configuration as the
//    parent.
//  - Avoid conflicts in the names of temporary files and directories. The child runs
//    the same code as the parent, so it will use the same names unless they are made
//    different. In particular, code that wipes a directory on startup (e.g. TmpFileMgr
//    for the scratch directory) would delete the parent's live files. Use
//    InDeathTestChild() to give the child its own paths, or DeathTestOwnerPid() to
//    derive them.
//  - Arrange for the parent to clean up any temporary files and directories created by
//    the child. The child dies at the death statement and never runs its cleanup (e.g.
//    TearDown() or destructors). Name the child's paths after the parent (see
//    DeathTestOwnerPid()) so that the parent can find and remove them.
#if !defined(NDEBUG) && !defined(ADDRESS_SANITIZER) && !defined(THREAD_SANITIZER)
#define IMPALA_ASSERT_DEBUG_DEATH(fn, msg)      \
  do {                                          \
    ScopedCoredumpDisabler disable_coredumps;   \
    GTEST_FLAG_SET(death_test_style, "threadsafe"); \
    ASSERT_DEBUG_DEATH((void)fn, msg); \
  } while (false);
#else
// Gtest's ASSERT_DEBUG_DEATH macro has peculiar semantics where in debug builds it
// executes the code in a forked process, so it has no visible side-effects, but in
// release builds it executes the code as normal. This makes it difficult to write
// death tests that work in both debug and release builds. To avoid this problem, update
// our wrapper macro to simply omit the death test expression in release builds, where we
// can't actually test DCHECKs anyway.
// Also disable the death tests in ASAN and TSAN builds where we suspect there is a
// higher risk of hangs because of races with other threads holding locks during fork() -
// see IMPALA-7581.
#define IMPALA_ASSERT_DEBUG_DEATH(fn, msg)
#endif

namespace impala {

/// Utility class that disables coredumps and minidumps within a given scope.
struct ScopedCoredumpDisabler {
 public:
  ScopedCoredumpDisabler() {
    getrlimit(RLIMIT_CORE, &limit_before_);
    rlimit limit;
    limit.rlim_cur = limit.rlim_max = 0;
    setrlimit(RLIMIT_CORE, &limit);

    minidumps_enabled_before_ = EnableMinidumpsForTest(false);
  }

  ~ScopedCoredumpDisabler() {
    setrlimit(RLIMIT_CORE, &limit_before_);

    EnableMinidumpsForTest(minidumps_enabled_before_);
  }

 private:
  rlimit limit_before_;
  bool minidumps_enabled_before_;
};
}

#endif
