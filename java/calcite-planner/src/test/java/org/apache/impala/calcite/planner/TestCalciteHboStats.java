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
import java.util.Map;

import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.core.TableScan;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.util.ImmutableBitSet;
import org.apache.impala.calcite.schema.CalciteTable;
import org.apache.impala.calcite.schema.FilterSelectivityEstimator;
import org.apache.impala.calcite.schema.ImpalaRelMetadataProvider;
import org.apache.impala.calcite.schema.ImpalaRelMdDistinctRowCount;
import org.apache.impala.calcite.service.CalciteAnalysisResult;
import org.apache.impala.calcite.service.CalciteCompilerFactory;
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
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/** Tests Calcite metadata against history collected using physical scan-node keys. */
public class TestCalciteHboStats extends PlannerTestBase {
  private static final String QUERY = "select id from functional.alltypes";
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
    TQueryOptions options = new TQueryOptions();
    // Keep the partition-key scan rather than replacing it with metadata rows.
    options.setOptimize_partition_key_scans(false);
    options.setPlanner(TPlannerType.ORIGINAL);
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
}
