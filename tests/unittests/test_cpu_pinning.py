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
#
# Unit tests for tests/util/cpu_pinning.py

from __future__ import absolute_import, division, print_function
import pytest

from tests.common.base_test_suite import BaseTestSuite
from tests.util.cpu_pinning import (assign_cpus, check_pinning_options,
    compute_cpu_assignment, format_cpu_list, group_cpus_into_cores, parse_cpu_list)

# Mimics a hybrid CPU: CPUs 0-7 are 4 two-thread cores (0,1 / 2,3 / ...) and CPUs 8-11
# are four single-thread cores.
HYBRID_SIBLINGS = {c: {c - c % 2, c - c % 2 + 1} for c in range(8)}
HYBRID_SIBLINGS.update({c: {c} for c in range(8, 12)})


def hybrid_siblings(cpu):
  return HYBRID_SIBLINGS[cpu]


class TestCpuPinning(BaseTestSuite):

  def test_parse_and_format(self):
    assert parse_cpu_list("0-3,8, 10-11") == {0, 1, 2, 3, 8, 10, 11}
    assert format_cpu_list([0, 1, 2, 3, 8, 10, 11]) == "0-3,8,10-11"
    for bad in ["", "a", "3-1", "1-"]:
      with pytest.raises(ValueError):
        parse_cpu_list(bad)

  def test_grouping(self):
    cores = group_cpus_into_cores(range(8), hybrid_siblings)
    assert cores == [[0, 1], [2, 3], [4, 5], [6, 7]]
    with pytest.raises(ValueError, match="Hyperthreads"):
      group_cpus_into_cores([0, 2, 3], hybrid_siblings)

  def test_heterogeneous_rejected(self):
    cores = group_cpus_into_cores(range(12), hybrid_siblings)
    with pytest.raises(ValueError, match="different types of cores"):
      assign_cpus(cores, 2, 1, False, 2)

  def test_threads_must_be_multiple_of_ht(self):
    cores = group_cpus_into_cores(range(8), hybrid_siblings)
    with pytest.raises(ValueError, match="multiple"):
      assign_cpus(cores, 1, 1, False, 3)

  def test_leftover_for_other_daemons(self):
    cores = group_cpus_into_cores(range(8), hybrid_siblings)
    assignment = assign_cpus(cores, 3, 1, False, 2)
    assert assignment.impalad_cpus == ["0-1", "2-3", "4-5"]
    assert assignment.other_cpus == "6-7"
    # Single-thread cores can be handed out one at a time.
    cores = group_cpus_into_cores(range(8, 12), hybrid_siblings)
    assignment = assign_cpus(cores, 3, 3, False, 1)
    assert assignment.impalad_cpus == ["8", "9", "10"]
    assert assignment.other_cpus == "11"

  def test_no_spare_cpu(self):
    cores = group_cpus_into_cores(range(8), hybrid_siblings)
    with pytest.raises(ValueError, match="No CPU threads are left"):
      assign_cpus(cores, 2, 1, False, 4)
    with pytest.raises(ValueError, match="only 8 are available"):
      assign_cpus(cores, 3, 1, False, 4)

  def test_exclusive_coordinators(self):
    cores = group_cpus_into_cores(range(8), hybrid_siblings)
    # All threads can go to impalads; other daemons share the coordinators' CPUs.
    assignment = assign_cpus(cores, 2, 1, True, 4)
    assert assignment.impalad_cpus == ["0-3", "4-7"]
    assert assignment.other_cpus == "0-3"
    assignment = assign_cpus(cores, 4, 2, True, 2)
    assert assignment.other_cpus == "0-3"

  def test_check_pinning_options(self):
    assert not check_pinning_options(None, None)
    with pytest.raises(ValueError, match="requires --cpu_threads_per_impalad"):
      check_pinning_options(None, "0-3")

  def test_disallowed_cpus_rejected(self):
    with pytest.raises(ValueError, match="not usable by this process"):
      compute_cpu_assignment("100000", 1, 1, False, 1)
