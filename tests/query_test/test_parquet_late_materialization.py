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

from copy import deepcopy
import time

from tests.common.impala_cluster import ImpalaCluster
from tests.common.impala_test_suite import ImpalaTestSuite
from tests.common.file_utils import create_table_from_parquet
from tests.common.skip import SkipIfBuildType


class TestParquetLateMaterialization(ImpalaTestSuite):
  """
  This suite tests late materialization optimization for parquet.
  """

  @classmethod
  def add_test_dimensions(cls):
    super(TestParquetLateMaterialization, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_constraint(
      lambda v: v.get_value('table_format').file_format == 'parquet')

  def test_parquet_late_materialization(self, vector):
    self.run_test_case('QueryTest/parquet-late-materialization', vector)

  def test_parquet_late_materialization_collections(self, vector):
    """IMPALA-15374: the row counter of a collection column reader must stay in sync
    when rows are skipped. The page index decides which symptom shows up, so run with it
    on and off."""
    new_vector = deepcopy(vector)
    # A small batch size makes whole scratch batches get filtered out between surviving
    # ones, which is what triggers the skip.
    new_vector.get_value('exec_option')['batch_size'] = 4
    for late_mat in [-1, 1]:
      new_vector.get_value('exec_option')['parquet_late_materialization_threshold'] = \
          late_mat
      for page_index in ['true', 'false']:
        new_vector.get_value('exec_option')['parquet_read_page_index'] = page_index
        self.run_test_case('QueryTest/parquet-late-materialization-collections',
            new_vector)

  def test_parquet_late_materialization_unique_db(self, vector, unique_database):
    create_table_from_parquet(self.client, unique_database, 'decimals_1_10')
    create_table_from_parquet(self.client, unique_database, 'nested_decimals')
    self.run_test_case('QueryTest/parquet-late-materialization-unique-db', vector,
        unique_database)

  # Late materialization filters on c_custkey and reads the c_orders collection only for
  # the surviving rows. About 2/3 of the rows survive, so with 16-row batches the second
  # scratch batch fills the output batch in the middle, and the non-filter readers then
  # materialize that whole scratch batch. The join must be an outer join: an inner join
  # adds !empty(c.c_orders) to the scan predicates, which makes c_orders a filter column.
  PARTIAL_SCRATCH_BATCH_QUERY = (
      "select count(*), count(o.o_orderkey) from tpch_nested_parquet.customer c "
      "left join c.c_orders o where c.c_custkey % 3 != 0")

  def _partial_scratch_batch_options(self, vector, mt_dop, debug_action):
    new_vector = deepcopy(vector)
    options = new_vector.get_value('exec_option')
    options['batch_size'] = 16
    options['parquet_late_materialization_threshold'] = 1
    options['num_scanner_threads'] = 1
    options['mt_dop'] = mt_dop
    if debug_action is not None:
      options['debug_action'] = debug_action
    return options

  def _impalad_pids(self):
    return sorted(impalad.get_pid()
        for impalad in ImpalaCluster.get_e2e_test_cluster().impalads)

  @SkipIfBuildType.not_dev_build
  def test_collection_stops_in_partial_scratch_batch(self, vector):
    """A collection reader among the non-filter readers can stop assembling without an
    error (cancellations did this before IMPALA-15902). If that happens after
    FilterScratchBatch() filled the output batch in the middle of a scratch batch, the
    scratch batch must not keep tuples to transfer after its memory was released."""
    impalad_pids = self._impalad_pids()
    for mt_dop in [0, 2]:
      expected = self.execute_query_expect_success(self.client,
          self.PARTIAL_SCRATCH_BATCH_QUERY,
          self._partial_scratch_batch_options(vector, mt_dop, None)).data
      result = self.execute_query_expect_success(self.client,
          self.PARTIAL_SCRATCH_BATCH_QUERY,
          self._partial_scratch_batch_options(vector, mt_dop,
              'PARQUET_COLLECTION_IN_PARTIAL_SCRATCH_BATCH:FAIL')).data
      # The debug action makes the scanner skip the rest of a row group, so fewer rows
      # are returned. That shows that the debug action fired.
      assert int(result[0].split('\t')[0]) < int(expected[0].split('\t')[0])
    assert self._impalad_pids() == impalad_pids, "an impalad crashed"

  @SkipIfBuildType.not_dev_build
  def test_cancel_in_partial_scratch_batch(self, vector):
    """Same window as above, but with a real cancellation: the scanner waits in the
    window until the execution time limit cancels the query."""
    impalad_pids = self._impalad_pids()
    options = self._partial_scratch_batch_options(vector, 0,
        'PARQUET_COLLECTION_IN_PARTIAL_SCRATCH_BATCH:SLEEP@4000')
    options['exec_time_limit_s'] = 1
    result = self.execute_query_expect_failure(self.client,
        self.PARTIAL_SCRATCH_BATCH_QUERY, options)
    assert "expired due to execution time limit" in str(result)
    # The scanner wakes up after the query failed; give it time to finish.
    time.sleep(6)
    assert self._impalad_pids() == impalad_pids, "an impalad crashed"
