# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# Helpers for dividing the CPU threads of a host between Impala daemons so that each
# daemon can be pinned with taskset. Hyperthread siblings are always kept together and
# every impalad is given the same type of core. All errors are raised as ValueError
# with a message that is suitable for showing to the user.

from collections import namedtuple
import os
import shutil

SYSFS_CPU_DIR = "/sys/devices/system/cpu"

# Result of assign_cpus(). 'impalad_cpus' is a list with one cpulist string per impalad
# (index i is for impalad i). 'other_cpus' is the cpulist string for catalogd,
# statestored and admissiond.
CpuAssignment = namedtuple("CpuAssignment", ["impalad_cpus", "other_cpus"])


def parse_cpu_list(cpu_list_str):
  """Parses a Linux cpulist string (e.g. "0-3,8,10-11") into a set of ints."""
  cpus = set()
  for part in cpu_list_str.strip().split(","):
    part = part.strip()
    if part == "":
      continue
    try:
      if "-" in part:
        start, end = [int(x) for x in part.split("-")]
        if start > end:
          raise ValueError()
        cpus.update(range(start, end + 1))
      else:
        cpus.add(int(part))
    except ValueError:
      raise ValueError("Invalid CPU list '{0}': bad element '{1}'".format(
          cpu_list_str, part))
  if len(cpus) == 0:
    raise ValueError("Invalid CPU list '{0}': no CPUs specified".format(cpu_list_str))
  return cpus


def format_cpu_list(cpus):
  """Formats an iterable of ints as a compact cpulist string, e.g. "0-3,8"."""
  cpus = sorted(set(cpus))
  ranges = []
  for cpu in cpus:
    if ranges and ranges[-1][1] == cpu - 1:
      ranges[-1][1] = cpu
    else:
      ranges.append([cpu, cpu])
  return ",".join(str(s) if s == e else "{0}-{1}".format(s, e) for s, e in ranges)


def read_thread_siblings(cpu):
  """Returns the set of CPU threads sharing a physical core with 'cpu' (including
  itself), as reported by sysfs."""
  path = "{0}/cpu{1}/topology/thread_siblings_list".format(SYSFS_CPU_DIR, cpu)
  try:
    with open(path) as f:
      return parse_cpu_list(f.read())
  except IOError:
    raise ValueError("CPU {0} is not available (cannot read {1})".format(cpu, path))


def group_cpus_into_cores(cpus, sibling_reader=read_thread_siblings):
  """Groups 'cpus' by physical core. Returns a list of sorted lists of CPU ids, one per
  core, ordered by lowest CPU id. 'sibling_reader' maps a cpu to the set of its hardware
  thread siblings. Raises ValueError if a core is only partly contained in 'cpus'."""
  cpus = set(cpus)
  cores = {}
  for cpu in sorted(cpus):
    siblings = frozenset(sibling_reader(cpu))
    missing = siblings - cpus
    if missing:
      raise ValueError(
          "CPU {0} shares a core with CPU(s) {1}, which are not in the available CPU "
          "list. Hyperthreads of a core must be used together.".format(
              cpu, format_cpu_list(missing)))
    cores[siblings] = sorted(siblings)
  return sorted(cores.values(), key=lambda c: c[0])


def check_symmetric_cores(cores):
  """Verifies that all cores have the same number of threads. Returns that number."""
  by_size = {}
  for core in cores:
    by_size.setdefault(len(core), []).append(core)
  if len(by_size) > 1:
    desc = "; ".join("{0} thread(s) per core: CPUs {1}".format(
        size, format_cpu_list(c for core in by_size[size] for c in core))
        for size in sorted(by_size))
    raise ValueError("The available CPUs have different types of cores ({0}). All CPUs "
        "must come from cores with the same number of threads. Use --available_cpus to "
        "select one type.".format(desc))
  return len(cores[0])


def assign_cpus(cores, cluster_size, num_coordinators, use_exclusive_coordinators,
    threads_per_impalad):
  """Divides the CPU threads in 'cores' (as returned by group_cpus_into_cores()) between
  'cluster_size' impalads and the other daemons. Returns a CpuAssignment."""
  if len(cores) == 0:
    raise ValueError("No CPUs are available")
  threads_per_core = check_symmetric_cores(cores)
  if threads_per_impalad < 1 or threads_per_impalad % threads_per_core != 0:
    raise ValueError("--cpu_threads_per_impalad ({0}) must be a positive multiple of the "
        "number of threads per core ({1})".format(threads_per_impalad, threads_per_core))
  cores_per_impalad = threads_per_impalad // threads_per_core
  total_threads = threads_per_core * len(cores)
  if cluster_size * threads_per_impalad > total_threads:
    raise ValueError("{0} impalads with {1} CPU threads each need {2} threads, but only "
        "{3} are available".format(cluster_size, threads_per_impalad,
            cluster_size * threads_per_impalad, total_threads))

  # One flat list of CPU threads per impalad.
  impalad_threads = []
  for i in range(cluster_size):
    impalad_cores = cores[i * cores_per_impalad:(i + 1) * cores_per_impalad]
    impalad_threads.append([c for core in impalad_cores for c in core])

  if use_exclusive_coordinators and num_coordinators > 0:
    # Coordinators are the first impalads. Other daemons share their CPUs.
    other = [c for threads in impalad_threads[:num_coordinators] for c in threads]
  else:
    used = set(c for threads in impalad_threads for c in threads)
    other = [c for core in cores for c in core if c not in used]
    if len(other) == 0:
      raise ValueError("No CPU threads are left for catalogd, statestored and "
          "admissiond after assigning threads to the impalads. At least one is "
          "required.")
  return CpuAssignment([format_cpu_list(t) for t in impalad_threads],
      format_cpu_list(other))


def check_pinning_options(threads_per_impalad, available_cpus_str):
  """Validates the --cpu_threads_per_impalad and --available_cpus options. Returns True
  if CPU pinning is enabled."""
  if threads_per_impalad is None:
    if available_cpus_str is not None:
      raise ValueError("--available_cpus requires --cpu_threads_per_impalad")
    return False
  if shutil.which("taskset") is None:
    raise ValueError("CPU pinning requires 'taskset' to be on the PATH")
  return True


def compute_cpu_assignment(available_cpus_str, cluster_size, num_coordinators,
    use_exclusive_coordinators, threads_per_impalad):
  """Divides the host's CPUs between the daemons (see assign_cpus()). The CPUs are
  'available_cpus_str' (a cpulist string) if it is not None, otherwise the CPUs this
  process may run on. Returns (available_cpus, assignment), where 'available_cpus' is
  the cpulist string of the CPUs that were divided up."""
  allowed = os.sched_getaffinity(0)
  if available_cpus_str is not None:
    available = parse_cpu_list(available_cpus_str)
    disallowed = available - allowed
    if disallowed:
      raise ValueError("CPU(s) {0} in the available CPU list are not usable by this "
          "process (allowed CPUs: {1})".format(format_cpu_list(disallowed),
              format_cpu_list(allowed)))
  else:
    available = allowed
  cores = group_cpus_into_cores(available)
  assignment = assign_cpus(cores, cluster_size, num_coordinators,
      use_exclusive_coordinators, threads_per_impalad)
  return format_cpu_list(available), assignment
