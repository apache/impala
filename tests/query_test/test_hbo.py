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

from __future__ import absolute_import, division, print_function
import re
import time
import uuid

import pytest

from tests.common.environ import IS_CALCITE_PLANNER
from tests.common.hbo_test_util import HboTestMixin, QUERY_OPTIONS
from tests.common.impala_test_suite import ImpalaTestSuite
from tests.common.skip import SkipIfCalcite
from tests.common.test_dimensions import (
    create_parquet_dimension,
    create_single_exec_option_dimension,
)


class TestHBO(HboTestMixin, ImpalaTestSuite):
  """Tests for HBO (History-Based Optimization) cardinality tracking."""

  @classmethod
  def add_test_dimensions(cls):
    super(TestHBO, cls).add_test_dimensions()
    cls.ImpalaTestMatrix.add_dimension(create_single_exec_option_dimension())
    cls.ImpalaTestMatrix.add_dimension(
        create_parquet_dimension(cls.get_workload()))
    cls.ImpalaTestMatrix.add_constraint(
        lambda v: v.get_value('table_format').file_format == 'parquet'
        and v.get_value('table_format').compression_codec == 'none')

  def test_single_scan_cardinality_partitioned_with_stats(self):
    self.client.set_configuration(QUERY_OPTIONS)
    # Run query to populate HBO stats
    self.execute_query("""
        SELECT count(*) FROM functional.alltypes
        WHERE year=2009 AND int_col=1 AND string_col='1'""")
    self._run_hbo_explains('QueryTest/hbo-single-scan-partitioned-stats')

  def test_matching_provenance(self):
    self.client.set_configuration(QUERY_OPTIONS)
    # The aggressive case below relies on year=2010 having no exact history, and this
    # test records one as soon as it runs. A literal that is unique per run keeps a
    # second run against the same cluster from matching itself through EXPR_REWRITE.
    marker = 'hbo_provenance_' + uuid.uuid4().hex[:8]
    exact_query = """SELECT count(*) FROM functional.alltypes
        WHERE year=2009 AND int_col=1 AND string_col='{0}'""".format(marker)
    miss_query = exact_query.replace(marker, marker + '_miss')

    miss_plan = '\n'.join(self.execute_query('EXPLAIN ' + miss_query).data)
    assert 'from HBO' not in miss_plan, miss_plan

    self.execute_query(exact_query)
    time.sleep(1)
    # A statement that is not an EXPLAIN renders its plan at EXTENDED, so the profile
    # carries the details without being asked: it is the artifact left behind once the
    # query is gone, and it names the strategy that matched.
    exact_profile = self.execute_query(exact_query).runtime_profile
    assert re.search(
        r'HBO match: strategy=EXPR_REWRITE, hash=[0-9a-f]{32}, '
        r'original estimate=(?!unavailable)\S+, ratio=(?!N/A)\S+',
        exact_profile), exact_profile

    exact_plan = '\n'.join(self.execute_query('EXPLAIN ' + exact_query).data)
    # An exact match carries no caveat, so the default annotation is unchanged.
    assert '(from HBO)' in exact_plan, exact_plan
    # The details line needs EXTENDED, so the default EXPLAIN does not grow a line per
    # plan node.
    assert 'HBO match:' not in exact_plan, exact_plan
    detailed_plan = '\n'.join(self.execute_query(
        'EXPLAIN ' + exact_query,
        {**QUERY_OPTIONS, 'explain_level': 2}).data)
    assert re.search(
        r'HBO match: strategy=EXPR_REWRITE, hash=[0-9a-f]{32}, '
        r'original estimate=(?!unavailable)\S+, ratio=(?!N/A)\S+',
        detailed_plan), detailed_plan

    # The root aggregation is computed once before the statement LIMIT is attached and
    # again afterwards. The first pass matches the unlimited query above, while the
    # final LIMIT-specific key has no history. Verify the first pass does not leave stale
    # provenance on the final non-HBO estimate.
    limited_plan_lines = self.execute_query(
        'EXPLAIN ' + exact_query + ' LIMIT 1').data
    limit_line_idx = next(
        i for i, line in enumerate(limited_plan_lines) if 'limit: 1' in line)
    limited_cardinality = next(
        line for line in limited_plan_lines[limit_line_idx:] if 'cardinality=' in line)
    assert 'from HBO' not in limited_cardinality, '\n'.join(limited_plan_lines)

    aggressive_query = exact_query.replace('year=2009', 'year=2010')
    aggressive_profile = self.execute_query(aggressive_query).runtime_profile
    # This one matched a run recorded for another partition, and the annotation says so
    # at every explain level, since it changes how much the number can be trusted.
    assert 'from HBO, key ignores partition constants' in aggressive_profile, \
        aggressive_profile
    assert re.search(
        r'HBO match: strategy=IGNORE_PARTITION_CONSTANTS, hash=[0-9a-f]{32}, '
        r'original estimate=(?!unavailable)\S+, ratio=(?!N/A)\S+',
        aggressive_profile), aggressive_profile

  def test_single_scan_cardinality_partitioned_no_stats(self):
    self.client.set_configuration(QUERY_OPTIONS)
    # Run query to populate HBO stats
    self.execute_query("""
        SELECT count(*) FROM functional_parquet.alltypes
        WHERE year=2009 AND int_col=1 AND string_col='1'""")
    self._run_hbo_explains('QueryTest/hbo-single-scan-partitioned-no-stats')
    # Refresh the table to bump the catalog version. So we can test HBO matches the input
    # file size when HMS stats (numRows) are missing.
    self.execute_query("refresh functional_parquet.alltypes")
    self._run_hbo_explains('QueryTest/hbo-single-scan-partitioned-no-stats')

  def test_single_scan_cardinality_non_partitioned_with_stats(self):
    self.client.set_configuration(QUERY_OPTIONS)
    # Run query to populate HBO stats
    self.execute_query("""
        SELECT count(*) FROM functional.alltypes_nonpartitioned
        WHERE year=2009 AND int_col=1 AND string_col='1'""")
    self._run_hbo_explains('QueryTest/hbo-single-scan-nonpartitioned-stats')

  def test_single_scan_cardinality_non_partitioned_no_stats(self):
    self.client.set_configuration(QUERY_OPTIONS)
    # Run query to populate HBO stats
    self.execute_query("""
        SELECT count(*) FROM functional_parquet.alltypes_nonpartitioned
        WHERE year=2009 AND int_col=1 AND string_col='1'""")
    # Refresh the table to bump the catalog version. So we can test HBO matches the input
    # file size when HMS stats (numRows) are missing.
    self.execute_query("refresh functional_parquet.alltypes_nonpartitioned")
    self._run_hbo_explains('QueryTest/hbo-single-scan-nonpartitioned-no-stats')

  @pytest.mark.execute_serially
  def test_clear_hbo_cache(self):
    """The admin function drops the stored runs, so the next plan falls back to the
    regular estimate instead of the remembered cardinality. Runs serially because it
    clears the cache shared by every query on this coordinator."""
    self.client.set_configuration(QUERY_OPTIONS)
    query = """
        SELECT count(*) FROM functional.alltypes
        WHERE year=2010 AND int_col=7 AND string_col='7'"""
    self.execute_query(query)
    # Wait for 1 second to ensure the stats are written to the cache.
    time.sleep(1)

    explain = "explain " + query
    assert "(from HBO)" in "\n".join(self.execute_query(explain).data)

    # The cache is per coordinator, so clear the one this suite's client talks to.
    response = self.execute_query(": clear_hbo_stats()")
    assert response.data == ["Cleared the HBO stats cache."]
    assert "(from HBO)" not in "\n".join(self.execute_query(explain).data)

    # Clearing an empty cache succeeds too.
    response = self.execute_query(": clear_hbo_stats()")
    assert response.data == ["Cleared the HBO stats cache."]
    assert "(from HBO)" not in "\n".join(self.execute_query(explain).data)

  def test_multiple_scans_cardinality(self):
    self.client.set_configuration(QUERY_OPTIONS)
    self.execute_query("""
      select count(*) from functional.alltypes a, functional.alltypes b
      where a.id = b.id
        and a.year = 2010 and a.month = 1 and a.int_col = 0
        and b.year = 2010 and b.int_col = 0 and b.string_col = '0'
    """)
    self._run_hbo_explains('QueryTest/hbo-multiple-scans')

  def test_disjunct_selectivity(self):
    self.client.set_configuration(QUERY_OPTIONS)
    # Using disjuncts on correlated columns. The planner estimates a wrong selectivity
    # since it considers the columns are independent.
    # TODO(IMPALA-15098): canonicalize the disjuncts so their order doesn't matter.
    self.execute_query("""
        select count(*) from functional.alltypes
        where tinyint_col = 0 or smallint_col = 0 or int_col = 0 or bigint_col = 0
          or string_col = '0'
    """)
    self._run_hbo_explains('QueryTest/hbo-disjunct-selectivity')

  def test_collection_scan_cardinality(self):
    stmt = "SELECT %s FROM functional_parquet.complextypestbl.int_array"
    self.client.set_configuration(QUERY_OPTIONS)
    where_exprs_cards = {
      "": "10",
      "pos = 0": "3",
      "pos > 1": "5",
      "item > 0": "6",
      "item > 0 and pos > 1": "3",
    }
    for where_expr in where_exprs_cards:
      where = " WHERE " + where_expr if len(where_expr) > 0 else ""
      # Run query to populate HBO stats
      self.execute_query(stmt % "count(*)" + where)
    # Conjuncts on the items of a joined collection also filter the rows of the table
    # scan, so "a.item > 100" must not get the stats of "a.item > 1".
    self.execute_query("SELECT count(*) FROM functional_parquet.complextypestbl c, "
        "c.int_array a WHERE a.item > 1")
    self._run_hbo_explains('QueryTest/hbo-collection-scan')

  def test_count_star_scan_cardinality(self):
    self.client.set_configuration(QUERY_OPTIONS)
    # An optimized count(*) scan returns one row per file, so a regular scan of the same
    # table and conjuncts must not get its cardinality. Use a parquet table with stats.
    # Erasure coding can change the number of files in the test data.
    num_files = len(self.execute_query("SHOW FILES IN tpch_parquet.orders").data)
    self.execute_query("SELECT count(*) FROM tpch_parquet.orders")
    self._run_hbo_explains('QueryTest/hbo-count-star-scan',
        test_file_vars={'$NUM_FILES': str(num_files)})

  def test_partition_key_scan_cardinality(self):
    self.client.set_configuration(QUERY_OPTIONS)
    # A partition key scan returns one row per scan range, so a regular scan of the same
    # table and conjuncts must not get its cardinality.
    self.execute_query(
        "SELECT DISTINCT year, month FROM functional.alltypes WHERE month > 10")
    self._run_hbo_explains('QueryTest/hbo-partition-key-scan')

  def test_iceberg_scan_cardinality(self):
    self.client.set_configuration(QUERY_OPTIONS)
    self.execute_query(
        "select count(id) from functional_parquet.iceberg_partitioned where id > 10")
    self._run_hbo_explains('QueryTest/hbo-iceberg-scan')

  def test_failed_queries(self):
    self.client.set_configuration({
        **QUERY_OPTIONS, 'abort_on_error': True})
    query = "select * from functional.alltypeserror"
    res = self.execute_query_expect_failure(self.client, query)
    # Wait for 1 second to ensure the stats are written to the cache.
    time.sleep(1)
    # EXPLAIN the same query shouldn't see HBO stats.
    res = self.execute_query("EXPLAIN " + query)
    assert "from HBO" not in '\n'.join(res.data)

  def test_cancellation(self):
    """Test that cancelled PlanNodes don't generate HBO stats"""
    self.client.set_configuration(QUERY_OPTIONS)
    # The following query scans lineitem 3 times. Two scans in the inline view 'l' are
    # cancelled due to reaching the LIMIT 125000.
    query = """
        with l as (select * from tpch.lineitem UNION ALL select * from tpch.lineitem)
        select STRAIGHT_JOIN count(*) from
          (select * from tpch.lineitem a LIMIT 1) a
        join
          (select * from l LIMIT 125000) b
        on a.l_orderkey = -b.l_orderkey"""
    self.execute_query(query)
    # Wait for 1 second to ensure the stats are written to the cache.
    time.sleep(1)
    # No HBO stats on scan node of the lineitem table.
    res = self.execute_query("explain select * from tpch.lineitem")
    assert "from HBO" not in '\n'.join(res.data)

  def test_effective_runtime_filters(self):
    self.client.set_configuration({
        **QUERY_OPTIONS, 'runtime_filter_wait_time_ms': 10000})
    self.execute_query("""
        select STRAIGHT_JOIN count(*)
        from functional.alltypes a join [SHUFFLE] functional.alltypestiny b
          on a.month = b.month + 10000
        where a.string_col < 'hbo_rf_test' and b.string_col < 'hbo_rf_test'""")
    # Wait for 1 second to ensure the stats are written to the cache.
    time.sleep(1)
    # Scan node of the alltypes table with predicate string_col < 'hbo_rf_test' has an
    # effective runtime filter. HBO stats on this shouldn't exist.
    query = "explain select * from functional.alltypes where string_col < 'hbo_rf_test'"
    # Calcite adds an extra is not null predicate
    if IS_CALCITE_PLANNER:
      query += ' and month is not null'
    res = self.execute_query(query)
    assert "from HBO" not in '\n'.join(res.data), '\n'.join(res.data)
    # The other scan node doesn't have any runtime filters. HBO stats on this should
    # exist.
    query = """explain select * from functional.alltypestiny where
        string_col < 'hbo_rf_test'"""
    if IS_CALCITE_PLANNER:
      query += ' and month is not null'
    res = self.execute_query(query)
    assert "cardinality=8 (from HBO)" in '\n'.join(res.data), '\n'.join(res.data)

    # Test runtime filters applied on scan of aggregation node.
    agg_stmt = """select year, month, count(int_col)
        from functional.alltypes group by year, month"""
    self.execute_query("""with l as ({0})
        select l.* from l join functional.alltypestiny t
        on l.year = t.year and l.month = t.month
        where t.id < 5 and t.string_col < 'hbo_rf_test'""".format(agg_stmt))
    # Wait for 1 second to ensure the stats are written to the cache.
    time.sleep(1)
    res = self.execute_query("explain " + agg_stmt)
    assert "from HBO" not in '\n'.join(res.data), '\n'.join(res.data)

  def test_runtime_filter_annotation_with_hbo_cardinality(self):
    self.client.set_configuration(QUERY_OPTIONS)
    lineitem_preds = """l_shipdate >= '1994-01-01'
        and l_shipdate < '1995-01-01'
        and l_discount between 0.05 and 0.07
        and l_quantity < 24"""
    if IS_CALCITE_PLANNER:
      lineitem_preds += " and l_orderkey IS NOT NULL"
    self.execute_query(
        "select count(*) from tpch_parquet.lineitem where " + lineitem_preds)
    order_key_query = "select count(*) from tpch_parquet.orders where o_custkey < 1000"
    if IS_CALCITE_PLANNER:
      order_key_query += " and o_orderkey IS NOT NULL"
    self.execute_query(order_key_query)
    # Wait for 1 second to ensure the stats are written to the cache.
    time.sleep(1)
    res = self.execute_query("""
        explain select STRAIGHT_JOIN count(l_orderkey)
        from tpch_parquet.lineitem join tpch_parquet.orders
        on l_orderkey = o_orderkey
        where o_custkey < 1000 and """ + lineitem_preds)
    assert "cardinality=37.88K(filtered from 114.16K from HBO)" in '\n'.join(res.data), \
        '\n'.join(res.data)

  def test_agg_cardinality(self):
    self.client.set_configuration(QUERY_OPTIONS)
    self.execute_query("""
        select int_col, bigint_col, count(*) from functional.alltypes
        where year = 2009 and string_col != 'test_agg'
        group by 1,2""")
    self._run_hbo_explains('QueryTest/hbo-single-agg')

  @SkipIfCalcite.agg_with_alias_as_real_col_not_supported
  def test_agg_cardinality_skip_calcite(self):
    self.client.set_configuration(QUERY_OPTIONS)
    self.execute_query("""
        select int_col, bigint_col, count(*) from functional.alltypes
        where year = 2009 and string_col != 'test_agg_non_calcite'
        group by 1,2""")
    self._run_hbo_explains('QueryTest/hbo-single-agg-non-calcite')


  def test_distinct_agg_cardinality(self):
    self.client.set_configuration(QUERY_OPTIONS)
    self.execute_query("""
        select int_col, count(distinct string_col), count(distinct bigint_col)
        from functional.alltypes
        where year = 2009 and string_col != 'test_distinct_agg'
        group by int_col""")
    self._run_hbo_explains('QueryTest/hbo-distinct-agg')

  def test_grouping_set(self):
    self.client.set_configuration(QUERY_OPTIONS)
    self.execute_query("""
        select int_col, string_col, bigint_col, count(id) from functional.alltypes
        where year = 2009 and string_col != 'test_grouping_set'
        group by rollup(int_col, string_col, bigint_col)""")
    self._run_hbo_explains('QueryTest/hbo-grouping-set')

  def test_union_cardinality(self):
    self.client.set_configuration(QUERY_OPTIONS)
    self.execute_query("""
        select id from functional.alltypes
        where year = 2009 and int_col = 1 and string_col != 'test_union'
        union
        select id from functional.alltypestiny
        where int_col = 0 and string_col != 'test_union'""")
    self._run_hbo_explains('QueryTest/hbo-union')

  def test_union_same_tables(self):
    self.client.set_configuration(QUERY_OPTIONS)
    self.execute_query("""
        select id from functional.alltypes
        where year = 2009 and int_col = 1 and string_col != 'test_union_same_tables'
        union all
        select id from functional.alltypes
        where year = 2019 and int_col = -1 and string_col != 'test_union_same_tables'
        """)
    self._run_hbo_explains('QueryTest/hbo-union-same-tables')

  def test_const_only_union(self):
    """Verify that UNION with only const operands are not tracked in HBO."""
    self.client.set_configuration(QUERY_OPTIONS)
    self.execute_query("select 1 union select 2")
    self._run_hbo_explains('QueryTest/hbo-union-consts')

  def test_union_collection_scan(self):
    self.client.set_configuration(QUERY_OPTIONS)
    self.execute_query("""
        select id from functional_parquet.complextypes_arrays where id > 10
        union all
        select item from functional_parquet.complextypes_arrays.arr1 where item > 10
        """)
    self._run_hbo_explains('QueryTest/hbo-union-collection-scan')

  def test_inner_join_cardinality(self):
    self.client.set_configuration(QUERY_OPTIONS)
    self.execute_query("""
        select STRAIGHT_JOIN count(*) from functional.alltypes a
          join functional.alltypessmall b on a.id = b.id
          join functional.alltypestiny c on b.id = c.id
        where a.year = 2009 and b.year = 2009 and c.year = 2009
          and a.int_col = 0 and b.int_col = 0 and c.int_col = 0
          and a.string_col != 'test_inner_join'
          and b.string_col != 'test_inner_join'
          and c.string_col != 'test_inner_join'""")
    self._run_hbo_explains('QueryTest/hbo-inner-join')

  def test_outer_join_cardinality(self):
    self.client.set_configuration(QUERY_OPTIONS)
    self.execute_query("""
        select STRAIGHT_JOIN count(*) from functional.alltypes a
          left outer join functional.alltypestiny b on a.id = b.id
        where a.year = 2009 and a.string_col != 'test_outer_join'
          and a.int_col = 0""")
    self._run_hbo_explains('QueryTest/hbo-outer-join')

  def test_except_cardinality(self):
    self.client.set_configuration(QUERY_OPTIONS)
    self.execute_query("""
        select id from functional.alltypes where string_col != 'test_except'
        except
        select id from functional.alltypestiny where string_col != 'test_except'
        """)
    self._run_hbo_explains('QueryTest/hbo-except')

  def test_intersect_cardinality(self):
    self.client.set_configuration({
        **QUERY_OPTIONS, 'runtime_filter_mode': 'off'})
    self.execute_query("""
        select id from functional.alltypes where string_col != 'test_intersect'
        intersect
        select id from functional.alltypestiny where string_col != 'test_intersect'
        """)
    self._run_hbo_explains('QueryTest/hbo-intersect')

  def test_sort_cardinality(self):
    """Test a query of Agg on TopN where the SortNode matters in cardinality tracking."""
    self.client.set_configuration(QUERY_OPTIONS)
    self.execute_query("""
        select int_col, count(*) from (
          select id, int_col from functional.alltypes
          where string_col != 'test_sort'
          order by id limit 100 offset 1000) t
        group by int_col""")
    self._run_hbo_explains('QueryTest/hbo-agg-on-topn-sort')

  def test_offset_only_sort_cardinality(self):
    self.client.set_configuration(QUERY_OPTIONS)
    self.execute_query("""
        select id from functional.alltypes
        where string_col != 'test_offset_only_sort'
        order by id offset 7290""")
    self._run_hbo_explains('QueryTest/hbo-offset-only-sort')

  def test_analytic_topn_cardinality(self):
    self.client.set_configuration(QUERY_OPTIONS)
    self.execute_query("""
        select * from (
          select id, int_col, rank() over (
            partition by int_col, string_col order by id) rnk
          from functional.alltypes
          where string_col != 'test_analytic_topn') t
        where rnk <= 5""")
    self._run_hbo_explains('QueryTest/hbo-analytic-topn')

  def test_agg_over_analytic_cardinality(self):
    """Test an Aggregation over analytic nodes using the analytic results as grouping
    keys. AnalyticEvalNode won't use HBO stats. But its parent, the AggregationNode,
    should be able to use HBO stats."""
    self.client.set_configuration(QUERY_OPTIONS)
    self.execute_query("""
        select count(*), rnk % 10 from
          (select int_col, rank() over (order by id asc) as rnk
           from functional.alltypes
           where month=1 and string_col != 'test_agg_over_analytic') t
        group by rnk % 10""")
    self._run_hbo_explains('QueryTest/hbo-analytic-agg')

  def test_join_over_analytic_cardinality(self):
    """Test a JOIN over analytic nodes joining the analytic results. AnalyticEvalNodes
    won't use HBO stats. But its parent, the JoinNode should be able to use HBO stats."""
    self.client.set_configuration(QUERY_OPTIONS)
    self.execute_query("""
        select straight_join t1.int_col, t1.rnk from
          (select int_col, rank() over (order by id asc) as rnk
           from functional.alltypes
           where month=1 and string_col != 'test_join_over_analytic') t1,
          (select int_col, rank() over (order by id desc) as rnk
           from functional.alltypestiny
           where month=1 and string_col != 'test_join_over_analytic') t2
        where t1.int_col = t2.int_col and t1.rnk = t2.rnk""")
    self._run_hbo_explains('QueryTest/hbo-analytic-join')

  def test_select_cardinality(self):
    self.client.set_configuration(QUERY_OPTIONS)
    self.execute_query("""
        select count(*) from (
          select * from functional.alltypes
          where year = 2009 and string_col != 'test_select'
          order by id
          limit 1000) v
        where int_col = 0 and bigint_col = 0 and smallint_col = 0""")
    self._run_hbo_explains('QueryTest/hbo-select')
