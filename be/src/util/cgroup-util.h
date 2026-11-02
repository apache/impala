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

#pragma once

#include <cstdint>
#include <string>

#include "common/status.h"

namespace impala {

class CGroupUtil {
 public:
  /// Determines the CGroup memory limit from the current processes' cgroup.
  /// If the limit is more than INT64_MAX, INT64_MAX is returned (since that is
  /// effectively unlimited anyway). Does not take into account memory limits
  /// set on any ancestor CGroups. If is_v2 is provided: will return true when
  /// CGroup v2 is used, false otherwise.
  static Status FindCGroupMemLimit(int64_t* bytes, bool* is_v2 = nullptr);

  /// Determines the CPU limit of the current processes' cgroup as a number of cores,
  /// rounded up like the JVM's container support, e.g. 1.5 cores is 2. Sets
  /// 'num_cores' to 0 if the cgroup has no CPU limit. Does not take into account CPU
  /// limits set on any ancestor CGroups. Returns an error if the limit file does not
  /// exist, e.g. if the cpu controller is not enabled for the cgroup on cgroup v2.
  static Status FindCGroupCpuLimit(int* num_cores);

  /// Parses 'line', the content of a CGroup v2 cpu.max file ("$MAX $PERIOD"), into a
  /// number of cores like FindCGroupCpuLimit().
  static Status ParseCpuMax(const std::string& line, int* num_cores);

  /// Returns the number of cores, rounded up, of a CPU quota of 'quota' per 'period'.
  /// Returns 0, which means no limit, if 'quota' or 'period' is not positive.
  static int CpuQuotaToCores(int64_t quota, int64_t period);

  /// Returns a human-readable string with information about CGroups.
  static std::string DebugString();

 private:
  friend class CGroupInfo_ErrorHandling_Test;
  /// Finds the path of the cgroup of 'subsystem' for the current process.
  /// E.g. FindGlobalCGroup("memory") will return the memory cgroup
  /// that this process belongs to. This is a path relative to the system-wide root
  /// cgroup for 'subsystem'. Pass subsystem="" for CGroup V2 unified entries.
  static Status FindGlobalCGroup(const std::string& subsystem, std::string* path);

  /// Figures out the mapping of the cgroup root from the container's point of view to
  /// the full path relative to the system-wide cgroups outside of the container.
  /// E.g. /sys/fs/cgroup/memory/kubepods/burstable/pod-<long unique id> may be mounted at
  /// /sys/fs/cgroup/memory inside the container. In that case this function would return
  /// ("/sys/fs/cgroup/memory", "/kubepods/burstable/pod-<long unique id>"). CGroup v2
  /// uses a unified hierarchy, so the result will be the same for any value of
  /// 'subsystem'. If Status is Ok, returns whether the mount is for cgroup v1 or v2.
  static Status FindCGroupMounts(const std::string& subsystem,
      std::string* mount_path, std::string* system_path, bool* is_v2);
};
} // namespace impala
