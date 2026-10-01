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

package org.apache.impala.calcite.planner;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.Filter;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rel.logical.LogicalFilter;
import org.apache.calcite.rel.logical.LogicalProject;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexCall;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.util.ImmutableBitSet;
import org.apache.impala.calcite.coercenodes.CoerceNodes;
import org.apache.impala.calcite.operators.ImpalaRexBuilder;
import org.apache.impala.calcite.schema.CalciteTable;
import org.apache.impala.calcite.schema.FilterSelectivityEstimator;
import org.apache.impala.calcite.schema.ImpalaRelMetadataProvider;
import org.apache.impala.calcite.schema.ImpalaRelMdDistinctRowCount;
import org.apache.impala.calcite.service.CalciteAnalysisResult;
import org.apache.impala.calcite.service.CalciteCompilerFactory;
import org.apache.impala.calcite.service.CalciteOptimizer;
import org.apache.impala.calcite.service.CalciteRelNodeConverter;
import org.apache.impala.catalog.ColumnStats;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.planner.CanonicalizationStrategy;
import org.apache.impala.planner.HdfsScanNode;
import org.apache.impala.planner.PlanFragment;
import org.apache.impala.planner.PlanNode;
import org.apache.impala.planner.PlannerTestBase;
import org.apache.impala.service.Frontend.PlanCtx;
import org.apache.impala.service.FrontendProfile;
import org.apache.impala.service.HistoricalStats;
import org.apache.impala.testutil.TestUtils;
import org.apache.impala.thrift.TCanonicalizationStrategy;
import org.apache.impala.thrift.THboStatsType;
import org.apache.impala.thrift.TPlanNodeRun;
import org.apache.impala.thrift.TPlanNodeRunWithKeys;
import org.apache.impala.thrift.TPlannerType;
import org.apache.impala.thrift.TQueryCtx;
import org.apache.impala.thrift.TQueryOptions;
import org.apache.impala.thrift.TUnit;
import org.apache.impala.util.NoOpEventSequence;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/** Tests Calcite metadata against history collected using physical scan-node keys. */
public class TestCalciteHboStats extends PlannerTestBase {
  private static final String QUERY = "select id from functional.alltypes";
  private static final String INNER_FILTER_QUERY = QUERY + " where year = 2009";
  private static final String NESTED_FILTER_QUERY =
      INNER_FILTER_QUERY + " and bigint_col = 0";
  private static final double CATALOG_ROWS = 7300.0;

  @Before
  @After
  public void clearHistory() {
    HistoricalStats.INSTANCE.clearCache();
  }

  private static HdfsScanNode findScan(PlanNode node) {
    if (node instanceof HdfsScanNode) return (HdfsScanNode) node;
    for (PlanNode child : node.getChildren()) {
      HdfsScanNode scan = findScan(child);
      if (scan != null) return scan;
    }
    return null;
  }

  private TPlanNodeRunWithKeys history(String query, long rows)
      throws ImpalaException {
    return history(query, rows, null);
  }

  private TPlanNodeRunWithKeys history(String query, long rows, String scanMarker)
      throws ImpalaException {
    return history(query, rows, scanMarker, TPlannerType.ORIGINAL);
  }

  private TPlanNodeRunWithKeys history(String query, long rows, String scanMarker,
      TPlannerType planner) throws ImpalaException {
    TQueryOptions options = new TQueryOptions();
    // Keep the partition-key scan rather than replacing it with metadata rows.
    options.setOptimize_partition_key_scans(false);
    options.setPlanner(planner);
    options.setFallback_planner(TPlannerType.NONE);
    options.setUse_hbo_stats(false);
    options.setStore_hbo_stats(true);
    TQueryCtx queryCtx = TestUtils.createQueryContext(options);
    queryCtx.client_request.setStmt(query);
    PlanCtx planCtx = new PlanCtx(queryCtx);
    planCtx.requestPlanCapture();
    frontend_.createExecRequest(planCtx);
    HdfsScanNode scan = null;
    for (PlanFragment fragment : planCtx.getPlan()) {
      scan = findScan(fragment.getPlanRoot());
      if (scan != null) break;
    }
    assertNotNull(scan);
    if (scanMarker != null) {
      assertTrue(scan.generateHboKeyString(THboStatsType.CARDINALITY,
          CanonicalizationStrategy.EXPR_REWRITE).contains(scanMarker));
    }
    TPlanNodeRun run = new TPlanNodeRun();
    scan.appendScanInputStats(run);
    run.setNum_rows(rows);
    Map<TCanonicalizationStrategy, String> keys = new HashMap<>();
    for (Map.Entry<CanonicalizationStrategy, String> entry :
        scan.generateHboHashStrings(THboStatsType.CARDINALITY).entrySet()) {
      keys.put(entry.getKey().toThrift(), entry.getValue());
    }
    return new TPlanNodeRunWithKeys(run, keys, THboStatsType.CARDINALITY);
  }

  private TableScan tableScan(String query, boolean useHbo) throws ImpalaException {
    RelNode plan = logicalPlan(query, useHbo);
    while (!(plan instanceof TableScan)) plan = plan.getInput(0);
    return (TableScan) plan;
  }

  private RelNode logicalPlan(String query, boolean useHbo) throws ImpalaException {
    TQueryOptions options = new TQueryOptions();
    options.setUse_hbo_stats(useHbo);
    CalciteAnalysisResult result = (CalciteAnalysisResult) parseAndAnalyze(query,
        feFixture_.createAnalysisCtx(options), new CalciteCompilerFactory());
    RelNode plan = new CalciteRelNodeConverter(result).convert(result.getValidatedNode());
    // Join optimization asks for row counts after the production coercion stage.
    ((ImpalaRexBuilder) plan.getCluster().getRexBuilder()).setPostAnalysis();
    plan = CoerceNodes.coerceNodes(plan, plan.getCluster().getRexBuilder());
    plan.getCluster().setMetadataProvider(ImpalaRelMetadataProvider.DEFAULT);
    plan.getCluster().invalidateMetadataQuery();
    return plan;
  }

  private double rowCount(boolean useHbo) throws ImpalaException {
    return rowCount(QUERY, useHbo);
  }

  private double rowCount(String query, boolean useHbo) throws ImpalaException {
    RelNode plan = logicalPlan(query, useHbo);
    return plan.getCluster().getMetadataQuery().getRowCount(plan);
  }

  @Test
  public void testMissingHistory() throws ImpalaException {
    assertEquals(CATALOG_ROWS, rowCount(true), 0.0);
  }

  @Test
  public void testScanHistoryAndDisabledHbo() throws ImpalaException {
    HistoricalStats.INSTANCE.writePlanNodeStats(history(QUERY, 321));
    assertEquals(321.0, rowCount(true), 0.0);
    assertEquals(CATALOG_ROWS, rowCount(false), 0.0);
    TableScan plan = tableScan(QUERY, true);
    CalciteTable table = plan.getTable().unwrap(CalciteTable.class);
    assertEquals(321.0, table.getRowCount(), 0.0);
    // NULL selectivity must keep using the catalog's row count.
    assertEquals(CATALOG_ROWS, table.getCatalogRowCount(), 0.0);
    assertEquals(321.0, plan.getCluster().getMetadataQuery().getDistinctRowCount(
        plan, ImmutableBitSet.of(0), null), 0.0);
  }

  @Test
  public void testFilterUsesUnfilteredHboRowCount() throws ImpalaException {
    HistoricalStats.INSTANCE.writePlanNodeStats(history(QUERY, 321));
    // bigint_col has ten distinct values, so equality keeps one tenth of the rows.
    assertEquals(32.1, rowCount(QUERY + " where bigint_col = 10", true), 0.00001);
  }

  @Test
  public void testScanHistoryRespectsReadTimeLimit() throws ImpalaException {
    HistoricalStats.INSTANCE.writePlanNodeStats(history(QUERY, 321));
    CalciteTable source = tableScan(QUERY, false).getTable().unwrap(CalciteTable.class);
    TQueryOptions options = new TQueryOptions();
    options.setUse_hbo_stats(false);
    options.setHbo_max_read_time_ms(1);
    CalciteAnalysisResult result = (CalciteAnalysisResult) parseAndAnalyze(QUERY,
        feFixture_.createAnalysisCtx(options), new CalciteCompilerFactory());
    result.getAnalyzer().getQueryOptions().setUse_hbo_stats(true);
    try (FrontendProfile.Scope scope = FrontendProfile.createNewWithScope()) {
      FrontendProfile profile = FrontendProfile.getCurrentOrNull();
      profile.addToCounter(
          HistoricalStats.HBO_STATS_TOTAL_TIME, TUnit.TIME_NS, 1_000_000);
      CalciteTable table = new CalciteTable(
          source.getFeTable(), result.getCatalogReader(), result.getAnalyzer());
      assertEquals(CATALOG_ROWS, table.getRowCount(), 0.0);
      assertEquals(1L, profile.getCounterValue(HistoricalStats.HBO_STATS_SKIPPED_COUNT));
    }
  }

  @Test
  public void testScanHistoryWithoutCatalogStats() throws ImpalaException {
    String query = "select id from functional_parquet.alltypestiny";
    CalciteTable table = tableScan(query, false).getTable().unwrap(CalciteTable.class);
    assertEquals(-1, table.getFeTable().getNumRows());
    HistoricalStats.INSTANCE.writePlanNodeStats(history(query, 321));
    assertEquals(321.0, rowCount(query, true), 0.0);
  }

  @Test
  public void testMissingNdvUsesHboRowCount() throws ImpalaException {
    checkDistinctRowCount(321, -1, 321.0, CATALOG_ROWS);
  }

  @Test
  public void testKnownNdvIsCappedByHboRowCount() throws ImpalaException {
    checkDistinctRowCount(321, 1000, 321.0, 1000.0);
  }

  @Test
  public void testKnownNdvBelowHboRowCountIsPreserved() throws ImpalaException {
    checkDistinctRowCount(321, 73, 73.0, 73.0);
  }

  @Test
  public void testZeroHboRowCountCapsNdv() throws ImpalaException {
    checkDistinctRowCount(0, -1, 0.0, CATALOG_ROWS);
    checkDistinctRowCount(0, 73, 0.0, 73.0);
  }

  private void checkDistinctRowCount(long hboRows, long catalogNdv,
      double expectedHboNdv, double expectedCatalogNdv) throws ImpalaException {
    HistoricalStats.INSTANCE.writePlanNodeStats(history(QUERY, hboRows));
    TableScan scan = tableScan(QUERY, true);
    CalciteTable table = scan.getTable().unwrap(CalciteTable.class);
    assertEquals(hboRows, table.getHboRowCount(), 0.0);
    int columnIndex = scan.getRowType().getFieldNames().indexOf("id");
    ColumnStats stats = table.getColumn(columnIndex).getStats();
    long originalNdv = stats.getNumDistinctValues();
    // Calcite reads these shared catalog stats when estimating distinct row counts.
    try {
      stats.setNumDistinctValues(catalogNdv);
      assertEquals(expectedHboNdv, new ImpalaRelMdDistinctRowCount().getDistinctRowCount(
          scan, scan.getCluster().getMetadataQuery(),
          ImmutableBitSet.of(columnIndex), null), 0.0);
      // Calcite normalizes metadata cardinalities to at least one.
      assertEquals(Math.max(1.0, expectedHboNdv),
          scan.getCluster().getMetadataQuery().getDistinctRowCount(
              scan, ImmutableBitSet.of(columnIndex), null), 0.0);
      TableScan catalogScan = tableScan(QUERY, false);
      assertEquals(expectedCatalogNdv,
          catalogScan.getCluster().getMetadataQuery().getDistinctRowCount(
              catalogScan, ImmutableBitSet.of(columnIndex), null), 0.0);
    } finally {
      stats.setNumDistinctValues(originalNdv);
    }
  }

  @Test
  public void testInputRowsMismatch() throws ImpalaException {
    TPlanNodeRunWithKeys history = history(QUERY, 321);
    history.run.scan_input_stats.get(0).setInput_rows(1000000);
    HistoricalStats.INSTANCE.writePlanNodeStats(history);
    assertEquals(CATALOG_ROWS, rowCount(true), 0.0);
  }

  @Test
  public void testUnknownHistoricalInputRows() throws ImpalaException {
    TPlanNodeRunWithKeys history = history(QUERY, 321);
    history.run.scan_input_stats.get(0).setInput_rows(-1);
    HistoricalStats.INSTANCE.writePlanNodeStats(history);
    assertEquals(321.0, rowCount(true), 0.0);
  }

  @Test
  public void testChangedFilesWithUnknownHistoricalInputRows() throws ImpalaException {
    TPlanNodeRunWithKeys history = history(QUERY, 321);
    history.run.scan_input_stats.get(0).setInput_rows(-1);
    history.run.scan_input_stats.get(0).setCatalog_version(
        history.run.scan_input_stats.get(0).getCatalog_version() + 1);
    history.run.scan_input_stats.get(0).setInput_file_size(1000000000);
    HistoricalStats.INSTANCE.writePlanNodeStats(history);
    assertEquals(CATALOG_ROWS, rowCount(true), 0.0);
  }

  @Test
  public void testHistorySnapshotDuringOptimization() throws ImpalaException {
    HistoricalStats.INSTANCE.writePlanNodeStats(history(QUERY, 321));
    TableScan plan = tableScan(QUERY, true);
    CalciteTable table = plan.getTable().unwrap(CalciteTable.class);
    assertEquals(321.0, table.getHboRowCount(), 0.0);
    HistoricalStats.INSTANCE.writePlanNodeStats(history(QUERY, 654));
    assertEquals(321.0, table.getHboRowCount(), 0.0);
    assertEquals(654.0, rowCount(true), 0.0);
  }

  @Test
  public void testMissingHistorySnapshotDuringOptimization() throws ImpalaException {
    TableScan plan = tableScan(QUERY, true);
    CalciteTable table = plan.getTable().unwrap(CalciteTable.class);
    // Snapshot a miss at the first metadata request, not table construction.
    assertEquals(CATALOG_ROWS, table.getRowCount(), 0.0);
    HistoricalStats.INSTANCE.writePlanNodeStats(history(QUERY, 321));
    assertEquals(CATALOG_ROWS, table.getRowCount(), 0.0);
    assertEquals(321.0, rowCount(true), 0.0);
  }

  @Test
  public void testNullSelectivityUsesCatalogStats() throws ImpalaException {
    HistoricalStats.INSTANCE.writePlanNodeStats(history(QUERY, 321));
    TableScan scan = tableScan(QUERY, true);
    CalciteTable table = scan.getTable().unwrap(CalciteTable.class);
    assertEquals(321.0, table.getRowCount(), 0.0);
    int columnIndex = scan.getRowType().getFieldNames().indexOf("id");
    ColumnStats stats = table.getColumn(columnIndex).getStats();
    long originalNulls = stats.getNumNulls();
    // Seed the catalog NULL count read by the estimator, then restore it.
    try {
      stats.setNumNulls(73);
      RexBuilder rexBuilder = scan.getCluster().getRexBuilder();
      FilterSelectivityEstimator estimator = new FilterSelectivityEstimator(
          scan, scan.getCluster().getMetadataQuery());
      assertEquals(73.0 / CATALOG_ROWS, estimator.estimateSelectivity(
          rexBuilder.makeCall(SqlStdOperatorTable.IS_NULL,
              rexBuilder.makeInputRef(scan, columnIndex))), 0.00001);
    } finally {
      stats.setNumNulls(originalNulls);
    }
  }

  @Test
  public void testFilteredHistoryIsNotTableCardinality() throws ImpalaException {
    HistoricalStats.INSTANCE.writePlanNodeStats(history(QUERY + " where id = 1", 1));
    assertEquals(CATALOG_ROWS, rowCount(true), 0.0);
  }

  @Test
  public void testLimitedHistoryIsNotTableCardinality() throws ImpalaException {
    HistoricalStats.INSTANCE.writePlanNodeStats(history(QUERY + " limit 1", 1));
    assertEquals(CATALOG_ROWS, rowCount(true), 0.0);
  }

  @Test
  public void testCountStarHistoryIsNotTableCardinality() throws ImpalaException {
    String query = "select id from functional_parquet.alltypes";
    double catalogRows = rowCount(query, false);
    assertTrue(catalogRows > 1);
    HistoricalStats.INSTANCE.writePlanNodeStats(history(
        "select count(*) from functional_parquet.alltypes", 1, "|<COUNT_STAR>"));
    assertEquals(catalogRows, rowCount(query, true), 0.0);
  }

  @Test
  public void testSampledHistoryIsNotTableCardinality() throws ImpalaException {
    HistoricalStats.INSTANCE.writePlanNodeStats(history(
        QUERY + " tablesample system(10) repeatable(1234)", 1, "|<SAMPLE:"));
    assertEquals(CATALOG_ROWS, rowCount(true), 0.0);
  }

  @Test
  public void testPartitionKeyHistoryIsNotTableCardinality() throws ImpalaException {
    HistoricalStats.INSTANCE.writePlanNodeStats(history(
        "select distinct year, month from functional.alltypes", 24,
        "|<PARTITION_KEY_SCAN>"));
    assertEquals(CATALOG_ROWS, rowCount(true), 0.0);
  }

  @Test
  public void testUnsupportedHboFilterUsesUnfilteredEstimate() throws ImpalaException {
    HistoricalStats.INSTANCE.writePlanNodeStats(history(QUERY, 321));
    String query = QUERY + " where bigint_col = 10";
    HistoricalStats.INSTANCE.writePlanNodeStats(history(query, 123));
    assertEquals(123.0, rowCount(query, true), 0.0);
    RelNode plan = logicalPlan(query, true);
    while (!(plan instanceof Filter)) plan = plan.getInput(0);
    Filter equality = (Filter) plan;
    RexBuilder builder = equality.getCluster().getRexBuilder();
    // A dynamic parameter cannot be converted by CreateExprVisitor.
    RexNode parameter = builder.makeDynamicParam(
        builder.getTypeFactory().createSqlType(SqlTypeName.BOOLEAN), 0);
    RexNode condition = builder.makeCall(
        SqlStdOperatorTable.AND, equality.getCondition(), parameter);
    Filter filter = LogicalFilter.create(equality.getInput(), condition);
    // The dynamic parameter is neutral. The equality keeps 1/10 of the 321 rows.
    assertEquals(32.1, filter.getCluster().getMetadataQuery().getRowCount(filter),
        0.00001);
  }

  @Test
  public void testFilteredScanHistory() throws ImpalaException {
    String query = QUERY + " where id = 1";
    double catalogEstimate = rowCount(query, false);
    HistoricalStats.INSTANCE.writePlanNodeStats(history(query, 123));
    assertEquals(123.0, rowCount(query, true), 0.0);
    assertEquals(catalogEstimate, rowCount(query, false), 0.0);
    assertEquals(CATALOG_ROWS, rowCount(true), 0.0);
  }

  @Test
  public void testNestedFiltersUseCombinedHistory() throws ImpalaException {
    HistoricalStats.INSTANCE.writePlanNodeStats(history(NESTED_FILTER_QUERY, 123));
    assertEquals(123.0, nestedFilterRowCount(false), 0.0);
  }

  @Test
  public void testNestedFiltersThroughProjectUseCombinedHistory() throws ImpalaException {
    HistoricalStats.INSTANCE.writePlanNodeStats(history(NESTED_FILTER_QUERY, 123));
    assertEquals(123.0, nestedFilterRowCount(true), 0.0);
  }

  @Test
  public void testNestedFiltersUseInnerHistoryOnCombinedMiss() throws ImpalaException {
    HistoricalStats.INSTANCE.writePlanNodeStats(history(INNER_FILTER_QUERY, 321));
    assertEquals(32.1, nestedFilterRowCount(false), 0.00001);
  }

  private double nestedFilterRowCount(boolean projectBetween) throws ImpalaException {
    RelNode plan = logicalPlan(NESTED_FILTER_QUERY, true);
    while (!(plan instanceof Filter)) plan = plan.getInput(0);
    Filter merged = (Filter) plan;
    List<RexNode> conditions = RelOptUtil.conjunctions(merged.getCondition());
    assertEquals(2, conditions.size());
    RelNode input = LogicalFilter.create(merged.getInput(), conditions.get(0));
    RexNode condition = conditions.get(1);
    if (projectBetween) {
      // Move bigint_col to position zero so the outer predicate needs remapping.
      List<RexNode> operands = ((RexCall) condition).getOperands();
      input = LogicalProject.create(input, List.of(), List.of(operands.get(0)),
          List.of("bigint_col"));
      RexBuilder rexBuilder = input.getCluster().getRexBuilder();
      condition = rexBuilder.makeCall(SqlStdOperatorTable.EQUALS,
          rexBuilder.makeInputRef(input, 0), operands.get(1));
    }
    Filter outer = LogicalFilter.create(input, condition);
    return outer.getCluster().getMetadataQuery().getRowCount(outer);
  }

  @Test
  public void testFilteredHistoryDoesNotLoadUnfilteredHistory() throws ImpalaException {
    String query = QUERY + " where id = 1";
    HistoricalStats.INSTANCE.writePlanNodeStats(history(query, 123));
    String cacheStats = HistoricalStats.INSTANCE.getCacheStats();
    RelNode plan = logicalPlan(query, true);
    while (!(plan instanceof Filter)) plan = plan.getInput(0);
    // Constructing the table must not issue an unfiltered lookup.
    assertEquals(cacheStats, HistoricalStats.INSTANCE.getCacheStats());
    assertEquals(123.0, plan.getCluster().getMetadataQuery().getRowCount(plan), 0.0);
    HistoricalStats.INSTANCE.writePlanNodeStats(history(QUERY, 321));
    CalciteTable table = plan.getInput(0).getTable().unwrap(CalciteTable.class);
    // A filtered hit must leave the unfiltered lookup available on demand.
    assertEquals(321.0, table.getRowCount(), 0.0);
  }

  @Test
  public void testPartitionPrunedHistory() throws ImpalaException {
    String query = QUERY + " where year = 2009 and id > 10";
    HistoricalStats.INSTANCE.writePlanNodeStats(history(query, 123));
    assertEquals(123.0, rowCount(query, true), 0.0);
  }

  @Test
  public void testReorderedFilteredHistory() throws ImpalaException {
    HistoricalStats.INSTANCE.writePlanNodeStats(
        history(QUERY + " where year = 2009 and id = 1", 123));
    assertEquals(123.0,
        rowCount(QUERY + " where id = 1 and year = 2009", true), 0.0);
  }

  @Test
  public void testDifferentFilterHistory() throws ImpalaException {
    HistoricalStats.INSTANCE.writePlanNodeStats(history(QUERY + " where id = 1", 123));
    String query = QUERY + " where id = 2";
    assertEquals(rowCount(query, false), rowCount(query, true), 0.0);
  }

  @Test
  public void testFilteredInputRowsMismatch() throws ImpalaException {
    String query = QUERY + " where year = 2009 and id > 10";
    TPlanNodeRunWithKeys history = history(query, 123);
    history.run.scan_input_stats.get(0).setInput_rows(1000000);
    HistoricalStats.INSTANCE.writePlanNodeStats(history);
    assertEquals(rowCount(query, false), rowCount(query, true), 0.0);
  }

  @Test
  public void testLimitedFilteredHistory() throws ImpalaException {
    String query = QUERY + " where id = 1";
    HistoricalStats.INSTANCE.writePlanNodeStats(history(query + " limit 1", 123));
    assertEquals(rowCount(query, false), rowCount(query, true), 0.0);
  }

  @Test
  public void testFilteredHistorySnapshot() throws ImpalaException {
    String query = QUERY + " where year = 2009 and id = 1";
    HistoricalStats.INSTANCE.writePlanNodeStats(history(query, 123));
    RelNode plan = logicalPlan(query, true);
    while (!(plan instanceof Filter)) plan = plan.getInput(0);
    Filter filter = (Filter) plan;
    CalciteTable table = filter.getInput().getTable().unwrap(CalciteTable.class);
    assertEquals(123.0, table.getHboRowCount(
        filter.getCondition(), filter.getCluster().getRexBuilder()), 0.0);
    HistoricalStats.INSTANCE.writePlanNodeStats(history(query, 456));
    assertEquals(123.0, table.getHboRowCount(
        filter.getCondition(), filter.getCluster().getRexBuilder()), 0.0);
    RelNode reordered = logicalPlan(QUERY + " where id = 1 and year = 2009", true);
    while (!(reordered instanceof Filter)) reordered = reordered.getInput(0);
    Filter reorderedFilter = (Filter) reordered;
    assertEquals(123.0, table.getHboRowCount(reorderedFilter.getCondition(),
        reorderedFilter.getCluster().getRexBuilder()), 0.0);
    assertEquals(456.0, rowCount(query, true), 0.0);
  }

  private double optimizedRowCount(String query, boolean useHbo) throws ImpalaException {
    TQueryOptions options = new TQueryOptions();
    options.setUse_hbo_stats(useHbo);
    CalciteAnalysisResult result = (CalciteAnalysisResult) parseAndAnalyze(query,
        feFixture_.createAnalysisCtx(options), new CalciteCompilerFactory());
    RelNode plan = new CalciteRelNodeConverter(result).convert(result.getValidatedNode());
    plan = new CalciteOptimizer(result, NoOpEventSequence.INSTANCE, options)
        .optimize(plan);
    plan.getCluster().invalidateMetadataQuery();
    return plan.getCluster().getMetadataQuery().getRowCount(plan);
  }

  @Test
  public void testInPredicateHistoryAfterOptimization() throws ImpalaException {
    HistoricalStats.INSTANCE.writePlanNodeStats(
        history(QUERY + " where id in (1, 2)", 123, null, TPlannerType.CALCITE));
    assertEquals(123.0, optimizedRowCount(QUERY + " where id in (2, 1)", true), 0.0);
  }

  @Test
  public void testIntermediatePredicateHistoryMiss() throws ImpalaException {
    // Coercion temporarily lowers IN to OR before expression reduction recreates
    // SEARCH. The intermediate exact key must miss rather than reuse other history.
    HistoricalStats.INSTANCE.writePlanNodeStats(
        history(QUERY + " where id in (1, 2)", 123));
    String query = QUERY + " where id in (2, 1)";
    assertEquals(rowCount(query, false), rowCount(query, true), 0.0);
  }

  @Test
  public void testOriginalInHistoryAfterOptimization() throws ImpalaException {
    HistoricalStats.INSTANCE.writePlanNodeStats(
        history(QUERY + " where id in (1, 2)", 123));
    assertEquals(123.0, optimizedRowCount(QUERY + " where id in (2, 1)", true), 0.0);
  }

  @Test
  public void testProjectedPartitionFilterHistory() throws ImpalaException {
    String query = QUERY + " where year = 2009 and id > 10";
    HistoricalStats.INSTANCE.writePlanNodeStats(history(query, 123));
    assertEquals(123.0, optimizedRowCount(query, true), 0.0);
  }

  @Test
  public void testPartitionConstantFallbackInCalciteMetadata() throws ImpalaException {
    // The January partitions have the same number of input rows.
    HistoricalStats.INSTANCE.writePlanNodeStats(
        history(QUERY + " where year = 2009 and month = 1 and id > 10", 123));
    String query = QUERY + " where year = 2010 and month = 1 and id > 10";
    assertEquals(123.0, optimizedRowCount(query, true), 0.0);

    // Keep the older fallback entry so that the two keys yield different estimates.
    TPlanNodeRunWithKeys exactHistory = history(query, 456);
    exactHistory.hash_keys.remove(TCanonicalizationStrategy.IGNORE_PARTITION_CONSTANTS);
    HistoricalStats.INSTANCE.writePlanNodeStats(exactHistory);
    assertEquals(456.0, optimizedRowCount(query, true), 0.0);
  }

  @Test
  public void testZeroHistory() throws ImpalaException {
    HistoricalStats.INSTANCE.writePlanNodeStats(history(QUERY, 0));
    TableScan scan = tableScan(QUERY, true);
    CalciteTable table = scan.getTable().unwrap(CalciteTable.class);
    assertEquals(0.0, table.getHboRowCount(), 0.0);
  }
}
