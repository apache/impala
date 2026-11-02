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

#include <limits>

#include <gtest/gtest.h>

#include "testutil/gtest-util.h"
#include "util/cgroup-util.h"
#include "util/mem-info.h"
#include "util/process-state-info.h"

#include "common/names.h"

namespace impala {

TEST(MemInfo, Basic) {
  ASSERT_GT(MemInfo::physical_mem(), 0);
  ASSERT_LT(MemInfo::vm_overcommit(), 3);
  ASSERT_GE(MemInfo::vm_overcommit(), 0);
  ASSERT_GT(MemInfo::commit_limit(), 0);
}

TEST(CGroupInfo, Basic) {
  int64_t mem_limit;
  ASSERT_OK(CGroupUtil::FindCGroupMemLimit(&mem_limit));
  EXPECT_GT(mem_limit, 0);
}

// Test error handling when cgroup is not present.
TEST(CGroupInfo, ErrorHandling) {
  string mp, sp;
  // Initialize isV2 so we choose the else branch if an error is returned.
  bool isV2 = false;
  Status err = CGroupUtil::FindCGroupMounts("fake-cgroup", &mp, &sp, &isV2);
  if (isV2) {
    // Ignores subsystem, so should always succeed.
    EXPECT_TRUE(err.ok()) << err;
  } else {
    EXPECT_FALSE(err.ok()) << err;
  }
  string path;
  err = CGroupUtil::FindGlobalCGroup("fake-cgroup", &path);
  // Always fails; v2 lists an empty subsystem.
  EXPECT_FALSE(err.ok()) << err;
}

TEST(CGroupInfo, CpuQuotaToCores) {
  EXPECT_EQ(0, CGroupUtil::CpuQuotaToCores(-1, 100000));
  EXPECT_EQ(0, CGroupUtil::CpuQuotaToCores(0, 100000));
  EXPECT_EQ(0, CGroupUtil::CpuQuotaToCores(100000, 0));
  EXPECT_EQ(1, CGroupUtil::CpuQuotaToCores(1, 100000));
  EXPECT_EQ(1, CGroupUtil::CpuQuotaToCores(100000, 100000));
  EXPECT_EQ(2, CGroupUtil::CpuQuotaToCores(150000, 100000));
  EXPECT_EQ(4, CGroupUtil::CpuQuotaToCores(400000, 100000));
  EXPECT_EQ(std::numeric_limits<int>::max(),
      CGroupUtil::CpuQuotaToCores(std::numeric_limits<int64_t>::max(), 1));
}

TEST(CGroupInfo, CpuLimit) {
  EXPECT_NE(string::npos, CGroupUtil::DebugString().find("CPU limit (cores)="));
  int num_cores = -1;
  Status status = CGroupUtil::FindCGroupCpuLimit(&num_cores);
  // The limit file does not exist if the cpu controller is not enabled for the cgroup.
  if (!status.ok()) {
    LOG(INFO) << "No cgroup CPU limit: " << status.GetDetail();
    return;
  }
  EXPECT_GE(num_cores, 0);
}

TEST(CGroupInfo, ParseCpuMax) {
  int num_cores = -1;
  ASSERT_OK(CGroupUtil::ParseCpuMax("max 100000", &num_cores));
  EXPECT_EQ(0, num_cores);
  ASSERT_OK(CGroupUtil::ParseCpuMax("150000 100000", &num_cores));
  EXPECT_EQ(2, num_cores);
  EXPECT_FALSE(CGroupUtil::ParseCpuMax("", &num_cores).ok());
  EXPECT_FALSE(CGroupUtil::ParseCpuMax("50000", &num_cores).ok());
  EXPECT_FALSE(CGroupUtil::ParseCpuMax("abc 100000", &num_cores).ok());
  EXPECT_FALSE(CGroupUtil::ParseCpuMax("100000 abc", &num_cores).ok());
  EXPECT_FALSE(CGroupUtil::ParseCpuMax("1 2 3", &num_cores).ok());
}

TEST(ProcessStateInfo, Basic) {
  ProcessStateInfo process_state_info;
  ASSERT_GE(process_state_info.GetBytes("io/read_bytes"), 0);
  ASSERT_GE(process_state_info.GetInt("sched/prio"), 0);
  ASSERT_GE(process_state_info.GetInt("status/Threads"), 0);
  ASSERT_GT(process_state_info.GetInt("fd/count"), 0);
}

TEST(MappedMapInfo, Basic) {
  MappedMemInfo result = MemInfo::ParseSmaps();
  ASSERT_GT(result.num_maps, 0);
  ASSERT_GT(result.size_kb, 0);
  ASSERT_GT(result.rss_kb, 0);
  ASSERT_GE(result.anon_huge_pages_kb, 0);
}

}

