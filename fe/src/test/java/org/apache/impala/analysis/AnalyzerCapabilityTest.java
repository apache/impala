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

package org.apache.impala.analysis;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.HashMap;
import java.util.UUID;

import org.apache.hadoop.hive.metastore.api.StorageDescriptor;
import org.apache.hadoop.hive.metastore.api.Table;
import org.apache.impala.authorization.Privilege;
import org.apache.impala.catalog.FeIcebergTable;
import org.apache.impala.catalog.FeTable;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.compat.MetastoreShim;
import org.apache.impala.thrift.TDdlType;
import org.junit.Test;

public class AnalyzerCapabilityTest {
  private static final String WRITE_NOT_SUPPORTED =
      "Only INSERT INTO, INSERT OVERWRITE, UPDATE, DELETE, MERGE and OPTIMIZE are "
          + "supported";

  @Test
  public void testInsertCapabilityOnlyBypassesHmsAccessType() throws Exception {
    FeIcebergTable table = mock(FeIcebergTable.class);
    Table msTable = new Table();
    StorageDescriptor storageDescriptor = new StorageDescriptor();
    storageDescriptor.setNumBuckets(0);
    msTable.setSd(storageDescriptor);
    msTable.setParameters(new java.util.HashMap<>());
    MetastoreShim.setTableAccessType(msTable, Analyzer.ACCESSTYPE_READ);
    when(table.getMetaStoreTable()).thenReturn(msTable);
    when(table.getFullName()).thenReturn("rest_db.rest_table");
    when(table.hasProviderDerivedCapabilities()).thenReturn(true);
    when(table.supportsDml()).thenReturn(true);
    org.apache.iceberg.Table apiTable = mock(org.apache.iceberg.Table.class);
    when(apiTable.uuid()).thenReturn(UUID.randomUUID());
    when(table.getIcebergApiTable()).thenReturn(apiTable);

    // INSERT INTO and INSERT OVERWRITE both take the 'isInsert' path.
    Analyzer.ensureTableWriteSupported(table, true);

    // Every other write reaches ensureTableWriteSupported() through
    // checkTableCapability(WRITE).
    assertRejectedNonInsertDml(table, WRITE_NOT_SUPPORTED);

    storageDescriptor.setNumBuckets(1);
    assertInsertRejected(table,
        "Only read operations are supported on such tables");
  }

  @Test
  public void testRestTableWithoutUniqueFinalizerIsReadOnly() throws Exception {
    FeIcebergTable table = mock(FeIcebergTable.class);
    when(table.getFullName()).thenReturn("rest_db.rest_table");
    when(table.hasProviderDerivedCapabilities()).thenReturn(true);
    when(table.supportsDml()).thenReturn(false);

    assertInsertRejected(table,
        "REST catalog does not have a unique name");
    assertRejectedNonInsertDml(table, WRITE_NOT_SUPPORTED);
  }

  @Test
  public void testRestTableWithoutUuidIsReadOnly() throws Exception {
    FeIcebergTable table = mock(FeIcebergTable.class);
    when(table.getFullName()).thenReturn("rest_db.rest_table");
    when(table.hasProviderDerivedCapabilities()).thenReturn(true);
    when(table.supportsDml()).thenReturn(true);

    assertInsertRejected(table,
        "Iceberg table UUID is unavailable");
    assertRejectedNonInsertDml(table, WRITE_NOT_SUPPORTED);
  }

  @Test
  public void testTruncateRestTableCarriesUuid() throws Exception {
    // The coordinator checks that the table it truncates is the analyzed one.
    UUID uuid = UUID.randomUUID();
    assertEquals(uuid.toString(),
        analyzeTruncate(restTable(uuid)).toThrift().getTable_uuid());

    try {
      analyzeTruncate(restTable(/*uuid=*/null));
      fail("Expected TRUNCATE on a REST table without a UUID to be rejected");
    } catch (AnalysisException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("TRUNCATE TABLE is disabled "
          + "because the Iceberg table UUID is unavailable: rest_db.rest_table"));
    }
  }

  /** Returns a table rest_db.rest_table of a uniquely named REST catalog. */
  private static FeIcebergTable restTable(UUID uuid) {
    Table msTable = new Table();
    msTable.setParameters(new HashMap<>());
    FeIcebergTable table = mock(FeIcebergTable.class);
    when(table.getMetaStoreTable()).thenReturn(msTable);
    when(table.getFullName()).thenReturn("rest_db.rest_table");
    when(table.hasProviderDerivedCapabilities()).thenReturn(true);
    when(table.hasRoutableRestCatalog()).thenReturn(true);
    org.apache.iceberg.Table apiTable = mock(org.apache.iceberg.Table.class);
    when(apiTable.uuid()).thenReturn(uuid);
    when(table.getIcebergApiTable()).thenReturn(apiTable);
    return table;
  }

  /** Analyzes TRUNCATE TABLE rest_db.rest_table, which resolves to 'table'. */
  private static TruncateStmt analyzeTruncate(FeIcebergTable table) throws Exception {
    TableName tableName = new TableName("rest_db", "rest_table");
    Analyzer analyzer = mock(Analyzer.class);
    when(analyzer.getFqTableName(tableName)).thenReturn(tableName);
    when(analyzer.getTable(tableName, Privilege.INSERT)).thenReturn(table);
    TruncateStmt stmt = new TruncateStmt(tableName, /*ifExists=*/false);
    stmt.analyze(analyzer);
    return stmt;
  }

  @Test
  public void testRestTableDdlNeedsUniqueCatalogName() throws Exception {
    FeIcebergTable table = mock(FeIcebergTable.class);
    when(table.getFullName()).thenReturn("rest_db.rest_table");
    when(table.hasProviderDerivedCapabilities()).thenReturn(true);

    when(table.hasRoutableRestCatalog()).thenReturn(true);
    Analyzer.ensureRestCatalogDdlSupported(table, TDdlType.DROP_TABLE);
    Analyzer.ensureRestCatalogDdlSupported(table, TDdlType.TRUNCATE_TABLE);

    when(table.hasRoutableRestCatalog()).thenReturn(false);
    assertRestDdlRejected(table, TDdlType.DROP_TABLE, "DROP TABLE");
    assertRestDdlRejected(table, TDdlType.TRUNCATE_TABLE, "TRUNCATE TABLE");
  }

  private static void assertRestDdlRejected(FeTable table, TDdlType ddlType,
      String ddlName) {
    try {
      Analyzer.ensureRestCatalogDdlSupported(table, ddlType);
      fail("Expected " + ddlName + " on a REST table without a unique catalog name to "
          + "be rejected");
    } catch (AnalysisException e) {
      assertTrue(e.getMessage(), e.getMessage().contains(ddlName
          + " is disabled because the REST catalog does not have a unique name"));
    }
  }

  private static void assertRejectedNonInsertDml(
      FeTable table, String expectedMessage) throws Exception {
    try {
      Analyzer.checkTableCapability(table, Analyzer.OperationType.WRITE);
      fail("Expected non-INSERT DML to be rejected");
    } catch (AnalysisException e) {
      assertTrue(e.getMessage(), e.getMessage().contains(expectedMessage));
    }
  }

  private static void assertInsertRejected(FeTable table, String expectedMessage)
      throws Exception {
    try {
      Analyzer.ensureTableWriteSupported(table, true);
      fail("Expected table operation to be rejected");
    } catch (AnalysisException e) {
      assertTrue(e.getMessage(), e.getMessage().contains(expectedMessage));
    }
  }
}
