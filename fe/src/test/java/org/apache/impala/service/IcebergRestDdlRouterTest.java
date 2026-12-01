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

package org.apache.impala.service;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.Collections;
import java.util.concurrent.Callable;

import org.apache.impala.analysis.AnalysisContext.AnalysisResult;
import org.apache.impala.analysis.Analyzer;
import org.apache.impala.analysis.DropTableOrViewStmt;
import org.apache.impala.analysis.TableName;
import org.apache.impala.analysis.TruncateStmt;
import org.apache.impala.catalog.CatalogRef;
import org.apache.impala.catalog.FeCatalog;
import org.apache.impala.catalog.FeIcebergTable;
import org.apache.impala.catalog.FeTable;
import org.apache.impala.catalog.TableLoadingException;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.thrift.TBackendGflags;
import org.apache.impala.util.CatalogBlacklistUtilsTest;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

/**
 * Unit tests for how IcebergRestDdlRouter routes DROP TABLE/VIEW and TRUNCATE TABLE. The
 * catalog that serves the target of the statement and the table that analysis loaded
 * are mocked.
 */
public class IcebergRestDdlRouterTest {
  private static final String CATALOG_NAME = "rest-1";
  private static final TableName TABLE_NAME = new TableName("db", "tbl");

  private static TBackendGflags origFlags_;

  private Analyzer analyzer_;
  private FeCatalog catalog_;

  @BeforeClass
  public static void setUpClass() {
    // The blacklist check needs a BackendConfig. Save the original one so that it can
    // be restored for other tests.
    if (BackendConfig.INSTANCE == null) BackendConfig.create(new TBackendGflags());
    origFlags_ = BackendConfig.INSTANCE.getBackendCfg();
  }

  @AfterClass
  public static void tearDownClass() {
    CatalogBlacklistUtilsTest.restoreBackendConfig(origFlags_, false);
  }

  @Before
  public void setUp() throws Exception {
    CatalogBlacklistUtilsTest.setBlacklist("", "");
    analyzer_ = mock(Analyzer.class);
    catalog_ = mock(FeCatalog.class);
    when(analyzer_.getCatalog()).thenReturn(catalog_);
    when(analyzer_.getFqTableName(any(TableName.class)))
        .thenAnswer(invocation -> invocation.getArgument(0));
  }

  @Test
  public void testTruncateTableOfCatalogD() throws Exception {
    servedBy(CatalogRef.CATALOGD);
    analyzedTable(mock(FeTable.class));
    IcebergRestDdlRouter.Route route = routeTruncate(/*ifExists=*/false);
    assertNull(route.getRestCatalogName());
    assertFalse(route.isNoOp());
  }

  @Test
  public void testTruncateRestTable() throws Exception {
    servedBy(CatalogRef.rest(CATALOG_NAME, CATALOG_NAME));
    analyzedTable(restTable(CATALOG_NAME));
    IcebergRestDdlRouter.Route route = routeTruncate(/*ifExists=*/false);
    assertEquals(CATALOG_NAME, route.getRestCatalogName());
    assertFalse(route.isNoOp());
  }

  @Test
  public void testTruncateMissingTableIfExists() throws Exception {
    // Analysis lets a missing table through with IF EXISTS only. Whatever the REST
    // catalog would find under that name, e.g. a mixed-case table that Impala cannot
    // resolve, must be left alone.
    servedBy(CatalogRef.rest(CATALOG_NAME, CATALOG_NAME));
    analyzedTable(null);
    assertNoOp(routeTruncate(/*ifExists=*/true), "Table does not exist.");
  }

  @Test
  public void testTruncateMissingTableOfCatalogDIfExists() throws Exception {
    servedBy(CatalogRef.CATALOGD);
    analyzedTable(null);
    IcebergRestDdlRouter.Route route = routeTruncate(/*ifExists=*/true);
    assertNull(route.getRestCatalogName());
    assertFalse(route.isNoOp());
  }

  @Test
  public void testTruncateTableServedByAnotherCatalog() throws Exception {
    assertServedByAnotherCatalogIsRejected(() -> routeTruncate(/*ifExists=*/false));
  }

  @Test
  public void testTruncateRestTableWithoutUniqueName() throws Exception {
    servedBy(CatalogRef.rest(null, "rest catalog"));
    analyzedTable(restTable(null));
    assertRejected(() -> routeTruncate(/*ifExists=*/false), "TRUNCATE TABLE is disabled "
        + "because the REST catalog does not have a unique name: db.tbl");
  }

  @Test
  public void testTruncateTableThatFailsToLoad() throws Exception {
    // With IF EXISTS analysis does not tell a table that fails to load from a missing
    // one. It exists, so the statement must fail instead of being a no-op, as in
    // CatalogD.
    servedBy(CatalogRef.rest(CATALOG_NAME, CATALOG_NAME));
    when(analyzer_.getTable(any(TableName.class), eq(false)))
        .thenThrow(new TableLoadingException("Failed to load db.tbl"));
    assertRejected(() -> routeTruncate(/*ifExists=*/true), "Failed to load db.tbl");
  }

  @Test
  public void testDropRestTable() throws Exception {
    servedBy(CatalogRef.rest(CATALOG_NAME, CATALOG_NAME));
    analyzedTable(restTable(CATALOG_NAME));
    assertEquals(CATALOG_NAME,
        routeDrop(/*dropTable=*/true, /*ifExists=*/false).getRestCatalogName());
  }

  @Test
  public void testDropTableOfCatalogD() throws Exception {
    servedBy(CatalogRef.CATALOGD);
    analyzedTable(mock(FeTable.class));
    IcebergRestDdlRouter.Route route = routeDrop(/*dropTable=*/true, /*ifExists=*/false);
    assertNull(route.getRestCatalogName());
    assertFalse(route.isNoOp());
  }

  @Test
  public void testDropMissingTableIfExists() throws Exception {
    servedBy(CatalogRef.rest(CATALOG_NAME, CATALOG_NAME));
    analyzedTable(null);
    assertNoOp(routeDrop(/*dropTable=*/true, /*ifExists=*/true),
        "Table does not exist.");
    assertNoOp(routeDrop(/*dropTable=*/false, /*ifExists=*/true),
        "View does not exist.");
  }

  @Test
  public void testDropBlacklistedTableIfExists() throws Exception {
    CatalogBlacklistUtilsTest.setBlacklist("", "db.tbl");
    servedBy(CatalogRef.rest(CATALOG_NAME, CATALOG_NAME));
    analyzedTable(null);
    assertNoOp(routeDrop(/*dropTable=*/true, /*ifExists=*/true),
        "Can't drop blacklisted table: db.tbl");
  }

  @Test
  public void testDropViewIfExistsOnRestTable() throws Exception {
    servedBy(CatalogRef.rest(CATALOG_NAME, CATALOG_NAME));
    analyzedTable(restTable(CATALOG_NAME));
    assertNoOp(routeDrop(/*dropTable=*/false, /*ifExists=*/true),
        "Drop view is not allowed on a table.");
  }

  @Test
  public void testDropTableThatFailsToLoad() throws Exception {
    // Unlike TRUNCATE, DROP does not need the table to be loaded.
    when(analyzer_.getTable(any(TableName.class), eq(false)))
        .thenThrow(new TableLoadingException("Failed to load db.tbl"));
    servedBy(CatalogRef.rest(CATALOG_NAME, CATALOG_NAME));
    assertEquals(CATALOG_NAME,
        routeDrop(/*dropTable=*/true, /*ifExists=*/true).getRestCatalogName());

    servedBy(CatalogRef.rest(null, "rest catalog"));
    assertRejected(() -> routeDrop(/*dropTable=*/true, /*ifExists=*/true),
        "DROP TABLE is disabled because the REST catalog does not have a unique name: "
        + "db.tbl");
  }

  @Test
  public void testDropTableServedByAnotherCatalog() throws Exception {
    assertServedByAnotherCatalogIsRejected(
        () -> routeDrop(/*dropTable=*/true, /*ifExists=*/false));
  }

  /**
   * Checks that a statement is rejected when the table was recreated in another catalog
   * since analysis loaded it.
   */
  private void assertServedByAnotherCatalogIsRejected(
      Callable<IcebergRestDdlRouter.Route> route) throws Exception {
    String expectedMessage = "not by the catalog it was analyzed from";
    servedBy(CatalogRef.rest(CATALOG_NAME, CATALOG_NAME));
    analyzedTable(restTable("rest-2"));
    assertRejected(route, expectedMessage);

    analyzedTable(mock(FeTable.class));
    assertRejected(route, expectedMessage);

    servedBy(CatalogRef.CATALOGD);
    analyzedTable(restTable(CATALOG_NAME));
    assertRejected(route, expectedMessage);
  }

  private void servedBy(CatalogRef ref) {
    when(catalog_.getCatalogRef("db", "tbl")).thenReturn(ref);
  }

  private void analyzedTable(FeTable table) throws Exception {
    when(analyzer_.getTable(TABLE_NAME, /*mustExist=*/false)).thenReturn(table);
  }

  private static FeIcebergTable restTable(String catalogName) {
    FeIcebergTable table = mock(FeIcebergTable.class);
    when(table.hasProviderDerivedCapabilities()).thenReturn(true);
    when(table.getCatalogName()).thenReturn(catalogName);
    return table;
  }

  private IcebergRestDdlRouter.Route routeTruncate(boolean ifExists) throws Exception {
    AnalysisResult analysis = mock(AnalysisResult.class);
    when(analysis.getAnalyzer()).thenReturn(analyzer_);
    when(analysis.isTruncateStmt()).thenReturn(true);
    when(analysis.getTruncateStmt())
        .thenReturn(new TruncateStmt(TABLE_NAME, ifExists));
    return IcebergRestDdlRouter.route(analysis);
  }

  private IcebergRestDdlRouter.Route routeDrop(boolean dropTable, boolean ifExists)
      throws Exception {
    DropTableOrViewStmt stmt = mock(DropTableOrViewStmt.class);
    when(stmt.getDb()).thenReturn("db");
    when(stmt.getTbl()).thenReturn("tbl");
    when(stmt.getTableName()).thenReturn(TABLE_NAME);
    when(stmt.isDropTable()).thenReturn(dropTable);
    when(stmt.isIfExists()).thenReturn(ifExists);
    AnalysisResult analysis = mock(AnalysisResult.class);
    when(analysis.getAnalyzer()).thenReturn(analyzer_);
    when(analysis.isDropTableOrViewStmt()).thenReturn(true);
    when(analysis.getDropTableOrViewStmt()).thenReturn(stmt);
    return IcebergRestDdlRouter.route(analysis);
  }

  private static void assertNoOp(IcebergRestDdlRouter.Route route, String summary) {
    assertNull(route.getRestCatalogName());
    assertTrue(route.isNoOp());
    assertEquals(Collections.singletonList(summary), route.getNoopSummary());
  }

  private static void assertRejected(Callable<IcebergRestDdlRouter.Route> route,
      String expectedMessage) throws Exception {
    try {
      route.call();
      fail("Expected the statement to be rejected: " + expectedMessage);
    } catch (AnalysisException e) {
      assertTrue(e.getMessage(), e.getMessage().contains(expectedMessage));
    }
  }
}
