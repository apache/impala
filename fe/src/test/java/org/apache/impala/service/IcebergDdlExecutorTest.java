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
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.util.Collections;
import java.util.UUID;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.DeleteFiles;
import org.apache.iceberg.GenericBlobMetadata;
import org.apache.iceberg.GenericStatisticsFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.ForbiddenException;
import org.apache.iceberg.exceptions.NamespaceNotEmptyException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.exceptions.NoSuchTableException;
import org.apache.iceberg.exceptions.RESTException;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.types.Types;
import org.apache.impala.catalog.DatabaseNotFoundException;
import org.apache.impala.catalog.TableNotFoundException;
import org.apache.impala.catalog.Type;
import org.apache.impala.catalog.iceberg.IcebergRESTCatalog;
import org.apache.impala.common.ImpalaRuntimeException;
import org.apache.impala.service.catalogmanager.FeCatalogManager;
import org.apache.impala.thrift.TBackendGflags;
import org.apache.impala.thrift.TColumn;
import org.apache.impala.thrift.TCreateDbParams;
import org.apache.impala.thrift.TCreateTableParams;
import org.apache.impala.thrift.TDdlExecRequest;
import org.apache.impala.thrift.TDdlExecResponse;
import org.apache.impala.thrift.TDdlQueryOptions;
import org.apache.impala.thrift.TDdlType;
import org.apache.impala.thrift.TDropDbParams;
import org.apache.impala.thrift.TDropTableOrViewParams;
import org.apache.impala.thrift.TErrorCode;
import org.apache.impala.thrift.THdfsFileFormat;
import org.apache.impala.thrift.TIcebergDdlExecRequest;
import org.apache.impala.thrift.TSortingOrder;
import org.apache.impala.thrift.TTableName;
import org.apache.impala.thrift.TTruncateParams;
import org.apache.impala.util.CatalogBlacklistUtilsTest;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.mockito.ArgumentCaptor;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Iterables;

/**
 * Unit tests for executing DDL on the coordinator through an Iceberg REST catalog,
 * without a live catalog. Routing is covered by MultiMetaProviderTest.
 */
public class IcebergDdlExecutorTest {
  private static final String CATALOG_NAME = "rest-1";
  private static final String DB_NAME = "db";
  private static final String TBL_NAME = "tbl";
  private static final String OWNER = "alice";
  private static final TableIdentifier TABLE_ID =
      TableIdentifier.of(Namespace.of(DB_NAME), TBL_NAME);
  private static final Schema SCHEMA =
      new Schema(Types.NestedField.optional(1, "i", Types.IntegerType.get()));

  private static TBackendGflags origFlags_;

  @Rule
  public TemporaryFolder tempDir_ = new TemporaryFolder();

  private FeCatalogManager catalogManager_;
  private IcebergRESTCatalog restCatalog_;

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
    catalogManager_ = mock(FeCatalogManager.class);
    restCatalog_ = mock(IcebergRESTCatalog.class);
    when(catalogManager_.getIcebergCatalog(CATALOG_NAME)).thenReturn(restCatalog_);
  }

  @Test
  public void testDropTable() throws Exception {
    when(restCatalog_.dropTable(DB_NAME, TBL_NAME, true)).thenReturn(true);

    TDdlExecResponse response = IcebergDdlExecutor.execDdl(
        catalogManager_, dropTableRequest(/*ifExists=*/false, /*purge=*/true));

    verify(restCatalog_).dropTable(DB_NAME, TBL_NAME, true);
    assertEquals("Table has been dropped.", summary(response));
    assertEquals(TErrorCode.OK, response.getResult().getStatus().getStatus_code());
    assertEquals(0, response.getResult().getVersion());
  }

  @Test
  public void testDropTableWithoutPurge() throws Exception {
    when(restCatalog_.dropTable(DB_NAME, TBL_NAME, false)).thenReturn(true);

    TDdlExecResponse response = IcebergDdlExecutor.execDdl(
        catalogManager_, dropTableRequest(/*ifExists=*/true, /*purge=*/false));

    verify(restCatalog_).dropTable(DB_NAME, TBL_NAME, false);
    assertEquals("Table has been dropped.", summary(response));
  }

  @Test
  public void testDropTableWithUpperCaseNames() throws Exception {
    // The names arrive as typed, but go to the REST catalog in lower case, as analysis
    // and routing use them.
    when(restCatalog_.dropTable(DB_NAME, TBL_NAME, false)).thenReturn(true);
    TIcebergDdlExecRequest request =
        dropTableRequest(/*ifExists=*/false, /*purge=*/false);
    request.getDdl_params().getDrop_table_or_view_params().setTable_name(
        new TTableName("Db", "TBL"));

    TDdlExecResponse response = IcebergDdlExecutor.execDdl(catalogManager_, request);

    verify(restCatalog_).dropTable(DB_NAME, TBL_NAME, false);
    assertEquals("Table has been dropped.", summary(response));
  }

  @Test
  public void testDropMissingTable() throws Exception {
    when(restCatalog_.dropTable(DB_NAME, TBL_NAME, false)).thenReturn(false);

    TDdlExecResponse response = IcebergDdlExecutor.execDdl(
        catalogManager_, dropTableRequest(/*ifExists=*/true, /*purge=*/false));
    assertEquals("Table does not exist.", summary(response));

    TableNotFoundException e = assertThrows(TableNotFoundException.class,
        () -> IcebergDdlExecutor.execDdl(
            catalogManager_, dropTableRequest(/*ifExists=*/false, /*purge=*/false)));
    assertTrue(e.getMessage(), e.getMessage().contains("Table does not exist"));
  }

  @Test
  public void testDropTableInMissingDatabase() throws Exception {
    when(restCatalog_.dropTable(DB_NAME, TBL_NAME, false))
        .thenThrow(new NoSuchNamespaceException("Namespace does not exist: " + DB_NAME));

    TDdlExecResponse response = IcebergDdlExecutor.execDdl(
        catalogManager_, dropTableRequest(/*ifExists=*/true, /*purge=*/false));
    assertEquals("Database does not exist: " + DB_NAME, summary(response));

    DatabaseNotFoundException e = assertThrows(DatabaseNotFoundException.class,
        () -> IcebergDdlExecutor.execDdl(
            catalogManager_, dropTableRequest(/*ifExists=*/false, /*purge=*/false)));
    assertTrue(e.getMessage(), e.getMessage().contains("Database does not exist"));
  }

  @Test
  public void testDropView() throws Exception {
    // REST catalogs serve tables only, so the view cannot exist there.
    TIcebergDdlExecRequest request = dropTableRequest(/*ifExists=*/true, /*purge=*/false);
    request.getDdl_params().setDdl_type(TDdlType.DROP_VIEW);
    request.getDdl_params().getDrop_table_or_view_params().setIs_table(false);
    TDdlExecResponse response = IcebergDdlExecutor.execDdl(catalogManager_, request);
    assertEquals("View does not exist.", summary(response));

    request.getDdl_params().getDrop_table_or_view_params().setIf_exists(false);
    TableNotFoundException e = assertThrows(TableNotFoundException.class,
        () -> IcebergDdlExecutor.execDdl(catalogManager_, request));
    assertTrue(e.getMessage(), e.getMessage().contains("View does not exist"));
    verify(restCatalog_, never()).dropTable(anyString(), anyString(), anyBoolean());
  }

  @Test
  public void testDropBlacklistedTable() throws Exception {
    // Like catalogd, a blacklisted table is never dropped, not even with PURGE. The
    // analyzer hides it and answers IF EXISTS on it as a no-op, so this only guards
    // against a request that bypassed analysis.
    CatalogBlacklistUtilsTest.setBlacklist("", DB_NAME + "." + TBL_NAME);
    assertDropBlacklistedIsRejected(DB_NAME, TBL_NAME);
    assertDropBlacklistedIsRejected("DB", "Tbl");
  }

  @Test
  public void testDropTableInBlacklistedDatabase() throws Exception {
    CatalogBlacklistUtilsTest.setBlacklist(DB_NAME, "");
    assertDropBlacklistedIsRejected(DB_NAME, TBL_NAME);
    assertDropBlacklistedIsRejected("DB", "Tbl");
  }

  /**
   * Checks that dropping 'dbName'.'tblName', which is db.tbl in some case, is rejected
   * as blacklisted.
   */
  private void assertDropBlacklistedIsRejected(String dbName, String tblName)
      throws Exception {
    TIcebergDdlExecRequest request = dropTableRequest(/*ifExists=*/true, /*purge=*/true);
    TDropTableOrViewParams params =
        request.getDdl_params().getDrop_table_or_view_params();
    params.setTable_name(new TTableName(dbName, tblName));
    TDdlExecResponse response = IcebergDdlExecutor.execDdl(catalogManager_, request);
    assertEquals("Can't drop blacklisted table: db.tbl", summary(response));

    params.setIf_exists(false);
    ImpalaRuntimeException e = assertThrows(ImpalaRuntimeException.class,
        () -> IcebergDdlExecutor.execDdl(catalogManager_, request));
    assertTrue(e.getMessage(),
        e.getMessage().contains("Can't drop blacklisted table: db.tbl"));
    verify(restCatalog_, never()).dropTable(anyString(), anyString(), anyBoolean());
  }

  @Test
  public void testDropDatabase() throws Exception {
    when(restCatalog_.dropNamespace(DB_NAME)).thenReturn(true);

    TDdlExecResponse response = IcebergDdlExecutor.execDdl(
        catalogManager_, dropDbRequest("DB", /*ifExists=*/false, /*cascade=*/false));

    verify(restCatalog_).dropNamespace(DB_NAME);
    assertEquals("Database has been dropped.", summary(response));
    assertEquals(0, response.getResult().getVersion());
  }

  @Test
  public void testDropMissingDatabase() throws Exception {
    when(restCatalog_.dropNamespace(DB_NAME)).thenReturn(false);

    TDdlExecResponse response = IcebergDdlExecutor.execDdl(
        catalogManager_, dropDbRequest(DB_NAME, /*ifExists=*/true, /*cascade=*/false));
    assertEquals("Database does not exist.", summary(response));

    DatabaseNotFoundException e = assertThrows(DatabaseNotFoundException.class,
        () -> IcebergDdlExecutor.execDdl(catalogManager_,
            dropDbRequest(DB_NAME, /*ifExists=*/false, /*cascade=*/false)));
    assertTrue(e.getMessage(),
        e.getMessage().contains("Database does not exist: " + DB_NAME));
  }

  @Test
  public void testDropNonEmptyDatabase() throws Exception {
    // The server answers HTTP 409, which Iceberg clients report as either exception.
    for (RuntimeException notEmpty : new RuntimeException[] {
        new NamespaceNotEmptyException("Namespace not empty: %s", DB_NAME),
        new AlreadyExistsException("Namespace not empty: %s", DB_NAME)}) {
      doThrow(notEmpty).when(restCatalog_).dropNamespace(DB_NAME);
      ImpalaRuntimeException e = assertThrows(ImpalaRuntimeException.class,
          () -> IcebergDdlExecutor.execDdl(catalogManager_,
              dropDbRequest(DB_NAME, /*ifExists=*/true, /*cascade=*/false)));
      assertTrue(e.getMessage(),
          e.getMessage().contains("Cannot drop non-empty database: " + DB_NAME));
    }
  }

  @Test
  public void testTruncateTable() throws Exception {
    Table table = createTable(PartitionSpec.unpartitioned());
    appendFile(table, "data-1.parquet", null);
    appendFile(table, "data-2.parquet", null);
    when(restCatalog_.loadTable(TABLE_ID, null, null)).thenReturn(table);

    TDdlExecResponse response = IcebergDdlExecutor.execDdl(
        catalogManager_, truncateTableRequest(DB_NAME, TBL_NAME, /*ifExists=*/false));

    assertEquals("Table has been truncated.", summary(response));
    assertEquals(TErrorCode.OK, response.getResult().getStatus().getStatus_code());
    assertEquals(0, response.getResult().getVersion());
    assertTruncated(table, /*expectedSnapshots=*/3);
  }

  @Test
  public void testTruncatePartitionedTable() throws Exception {
    PartitionSpec spec = PartitionSpec.builderFor(SCHEMA).identity("i").build();
    Table table = createTable(spec);
    appendFile(table, "data-1.parquet", "i=1");
    appendFile(table, "data-2.parquet", "i=2");
    when(restCatalog_.loadTable(TABLE_ID, null, null)).thenReturn(table);

    IcebergDdlExecutor.execDdl(
        catalogManager_, truncateTableRequest(DB_NAME, TBL_NAME, /*ifExists=*/true));

    assertTruncated(table, /*expectedSnapshots=*/3);
  }

  @Test
  public void testTruncateFormatVersion3Table() throws Exception {
    Table table = createTable(PartitionSpec.unpartitioned(), "3");
    appendFile(table, "data-1.parquet", null);
    appendFile(table, "data-2.parquet", null);
    when(restCatalog_.loadTable(TABLE_ID, null, null)).thenReturn(table);

    IcebergDdlExecutor.execDdl(
        catalogManager_, truncateTableRequest(DB_NAME, TBL_NAME, /*ifExists=*/false));

    assertTruncated(table, /*expectedSnapshots=*/3);
  }

  @Test
  public void testTruncateEmptyTable() throws Exception {
    for (String formatVersion : new String[] {"2", "3"}) {
      Table table = createTable(PartitionSpec.unpartitioned(), formatVersion);
      when(restCatalog_.loadTable(TABLE_ID, null, null)).thenReturn(table);

      TDdlExecResponse response = IcebergDdlExecutor.execDdl(
          catalogManager_, truncateTableRequest(DB_NAME, TBL_NAME, /*ifExists=*/false));

      assertEquals("Table has been truncated.", summary(response));
      table.refresh();
      assertFalse(table.newScan().planFiles().iterator().hasNext());
    }
  }

  @Test
  public void testDropDatabaseCascade() throws Exception {
    ImpalaRuntimeException e = assertThrows(ImpalaRuntimeException.class,
        () -> IcebergDdlExecutor.execDdl(catalogManager_,
            dropDbRequest(DB_NAME, /*ifExists=*/true, /*cascade=*/true)));
    assertTrue(e.getMessage(),
        e.getMessage().contains("DROP DATABASE CASCADE is not supported"));
    verify(restCatalog_, never()).dropNamespace(anyString());
  }

  @Test
  public void testDropBlacklistedDatabase() throws Exception {
    CatalogBlacklistUtilsTest.setBlacklist(DB_NAME, "");
    TDdlExecResponse response = IcebergDdlExecutor.execDdl(
        catalogManager_, dropDbRequest("DB", /*ifExists=*/true, /*cascade=*/false));
    assertEquals("Can't drop blacklisted database: " + DB_NAME, summary(response));
    ImpalaRuntimeException e = assertThrows(ImpalaRuntimeException.class,
        () -> IcebergDdlExecutor.execDdl(catalogManager_,
            dropDbRequest(DB_NAME, /*ifExists=*/false, /*cascade=*/false)));
    assertTrue(e.getMessage(),
        e.getMessage().contains("Can't drop blacklisted database"));
    verify(restCatalog_, never()).dropNamespace(anyString());
  }

  @Test
  public void testCreateDatabase() throws Exception {
    TIcebergDdlExecRequest request = createDbRequest("DB", /*ifNotExists=*/false);
    TCreateDbParams params = request.getDdl_params().getCreate_db_params();
    params.setComment("c");
    params.setLocation("/loc");
    params.setProperties(ImmutableMap.of("k", "v"));

    TDdlExecResponse response = IcebergDdlExecutor.execDdl(catalogManager_, request);

    verify(restCatalog_).createNamespace(DB_NAME,
        ImmutableMap.of("k", "v", "comment", "c", "location", "/loc"));
    assertEquals("Database has been created.", summary(response));
    assertEquals(0, response.getResult().getVersion());
  }

  @Test
  public void testCreateDatabaseWithReservedProperty() throws Exception {
    // Analysis rejects these; this guards against a request that bypassed it.
    for (String property : new String[] {"owner", "OWNER", "ownerType", "Location"}) {
      TIcebergDdlExecRequest request = createDbRequest(DB_NAME, /*ifNotExists=*/false);
      request.getDdl_params().getCreate_db_params().setProperties(
          ImmutableMap.of(property, "x"));
      ImpalaRuntimeException e = assertThrows(ImpalaRuntimeException.class,
          () -> IcebergDdlExecutor.execDdl(catalogManager_, request));
      assertTrue(e.getMessage(), e.getMessage().contains(
          "Database property '" + property + "' cannot be set"));
    }
    verify(restCatalog_, never()).createNamespace(anyString(), any());
  }

  @Test
  public void testCreateExistingDatabase() throws Exception {
    doThrow(new AlreadyExistsException("Namespace already exists: %s", DB_NAME))
        .when(restCatalog_).createNamespace(DB_NAME, ImmutableMap.of());

    TDdlExecResponse response = IcebergDdlExecutor.execDdl(
        catalogManager_, createDbRequest(DB_NAME, /*ifNotExists=*/true));
    assertEquals("Database already exists.", summary(response));

    ImpalaRuntimeException e = assertThrows(ImpalaRuntimeException.class,
        () -> IcebergDdlExecutor.execDdl(
            catalogManager_, createDbRequest(DB_NAME, /*ifNotExists=*/false)));
    assertTrue(e.getMessage(),
        e.getMessage().contains("Database already exists: " + DB_NAME));
  }

  @Test
  public void testCreateTable() throws Exception {
    TIcebergDdlExecRequest request = createTableRequest(/*ifNotExists=*/false);
    TCreateTableParams params = request.getDdl_params().getCreate_table_params();
    params.setTable_name(new TTableName("Db", "TBL"));
    params.setComment("c");
    params.setTable_properties(ImmutableMap.of("k", "v"));
    params.setSort_columns(ImmutableList.of("i"));
    params.setSorting_order(TSortingOrder.ZORDER);

    TDdlExecResponse response = IcebergDdlExecutor.execDdl(catalogManager_, request);

    ArgumentCaptor<Schema> schema = ArgumentCaptor.forClass(Schema.class);
    verify(restCatalog_).createTable(
        eq(TableIdentifier.of(Namespace.of(DB_NAME), TBL_NAME)), schema.capture(),
        eq(PartitionSpec.unpartitioned()), isNull(),
        eq(ImmutableMap.of("k", "v", "owner", OWNER, "comment", "c",
            "sort.columns", "i", "sort.order", "ZORDER")));
    assertEquals("i", schema.getValue().columns().get(0).name());
    assertEquals("Table has been created.", summary(response));
    assertEquals(0, response.getResult().getVersion());
  }

  @Test
  public void testCreateTableWithReservedProperty() throws Exception {
    // Analysis rejects these; this guards against a request that bypassed it.
    for (String property : new String[] {"owner", "OWNER"}) {
      TIcebergDdlExecRequest request = createTableRequest(/*ifNotExists=*/false);
      request.getDdl_params().getCreate_table_params().setTable_properties(
          ImmutableMap.of(property, "x"));
      ImpalaRuntimeException e = assertThrows(ImpalaRuntimeException.class,
          () -> IcebergDdlExecutor.execDdl(catalogManager_, request));
      assertTrue(e.getMessage(), e.getMessage().contains(
          "Table property '" + property + "' cannot be set"));
    }
    verify(restCatalog_, never()).createTable(any(), any(), any(), any(), any());
  }

  @Test
  public void testCreateExistingTable() throws Exception {
    when(restCatalog_.createTable(any(), any(), any(), any(), any()))
        .thenThrow(new AlreadyExistsException("Table already exists: %s", TBL_NAME));

    TDdlExecResponse response = IcebergDdlExecutor.execDdl(
        catalogManager_, createTableRequest(/*ifNotExists=*/true));
    assertEquals("Table already exists.", summary(response));

    ImpalaRuntimeException e = assertThrows(ImpalaRuntimeException.class,
        () -> IcebergDdlExecutor.execDdl(
            catalogManager_, createTableRequest(/*ifNotExists=*/false)));
    assertTrue(e.getMessage(),
        e.getMessage().contains("Table already exists: db.tbl"));
  }

  @Test
  public void testCreateTableInMissingDatabase() throws Exception {
    when(restCatalog_.createTable(any(), any(), any(), any(), any()))
        .thenThrow(new NoSuchNamespaceException("Namespace does not exist: " + DB_NAME));
    DatabaseNotFoundException e = assertThrows(DatabaseNotFoundException.class,
        () -> IcebergDdlExecutor.execDdl(
            catalogManager_, createTableRequest(/*ifNotExists=*/true)));
    assertTrue(e.getMessage(),
        e.getMessage().contains("Database does not exist: " + DB_NAME));
  }

  @Test
  public void testCreateBlacklistedTable() throws Exception {
    CatalogBlacklistUtilsTest.setBlacklist("", DB_NAME + "." + TBL_NAME);
    ImpalaRuntimeException e = assertThrows(ImpalaRuntimeException.class,
        () -> IcebergDdlExecutor.execDdl(
            catalogManager_, createTableRequest(/*ifNotExists=*/true)));
    assertTrue(e.getMessage(),
        e.getMessage().contains("Can't create blacklisted table: db.tbl"));
    verify(restCatalog_, never()).createTable(any(), any(), any(), any(), any());
  }

  @Test
  public void testTruncateTableWithUpperCaseNames() throws Exception {
    // The names arrive as typed, but go to the REST catalog in lower case, as analysis
    // and routing use them.
    Table table = createTable(PartitionSpec.unpartitioned());
    appendFile(table, "data-1.parquet", null);
    when(restCatalog_.loadTable(TABLE_ID, null, null)).thenReturn(table);

    IcebergDdlExecutor.execDdl(catalogManager_,
        truncateTableRequest("DB", "Tbl", /*ifExists=*/false));

    assertTruncated(table, /*expectedSnapshots=*/2);
  }

  @Test
  public void testTruncateMissingTable() throws Exception {
    when(restCatalog_.loadTable(TABLE_ID, null, null))
        .thenThrow(new NoSuchTableException("Table does not exist: db.tbl"));
    assertMissingTableIsReported();
  }

  @Test
  public void testTruncateTableInMissingDatabase() throws Exception {
    when(restCatalog_.loadTable(TABLE_ID, null, null))
        .thenThrow(new NoSuchNamespaceException("Namespace does not exist: db"));
    assertMissingTableIsReported();
  }

  /**
   * Checks that truncating the missing table db.tbl is a result row with IF EXISTS and
   * an error without it, as in CatalogD.
   */
  private void assertMissingTableIsReported() throws Exception {
    TDdlExecResponse response = IcebergDdlExecutor.execDdl(
        catalogManager_, truncateTableRequest(DB_NAME, TBL_NAME, /*ifExists=*/true));
    assertEquals("Table does not exist.", summary(response));

    try {
      IcebergDdlExecutor.execDdl(
          catalogManager_, truncateTableRequest(DB_NAME, TBL_NAME, /*ifExists=*/false));
      fail("Expected a missing table to be rejected without IF EXISTS");
    } catch (TableNotFoundException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("Table does not exist: db.tbl"));
    }
  }

  @Test
  public void testTruncateBlacklistedTable() throws Exception {
    // Like catalogd, the coordinator treats a blacklisted table as missing and never
    // truncates it. The analyzer hides it, so this only guards against a request that
    // bypassed analysis.
    CatalogBlacklistUtilsTest.setBlacklist("", DB_NAME + "." + TBL_NAME);
    assertTruncateBlacklistedIsRejected(DB_NAME, TBL_NAME);
    assertTruncateBlacklistedIsRejected("DB", "Tbl");
  }

  @Test
  public void testTruncateTableInBlacklistedDatabase() throws Exception {
    CatalogBlacklistUtilsTest.setBlacklist(DB_NAME, "");
    assertTruncateBlacklistedIsRejected(DB_NAME, TBL_NAME);
    assertTruncateBlacklistedIsRejected("DB", "Tbl");
  }

  /**
   * Checks that truncating 'dbName'.'tblName', which is db.tbl in some case, is
   * rejected as a missing table without loading it.
   */
  private void assertTruncateBlacklistedIsRejected(String dbName, String tblName)
      throws Exception {
    TDdlExecResponse response = IcebergDdlExecutor.execDdl(
        catalogManager_, truncateTableRequest(dbName, tblName, /*ifExists=*/true));
    assertEquals("Table does not exist.", summary(response));

    try {
      IcebergDdlExecutor.execDdl(
          catalogManager_, truncateTableRequest(dbName, tblName, /*ifExists=*/false));
      fail("Expected a blacklisted table to be rejected without IF EXISTS");
    } catch (TableNotFoundException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("Table does not exist"));
    }
    verify(restCatalog_, never()).loadTable(any(TableIdentifier.class), any(), any());
  }

  @Test
  public void testTruncateTableLoadFailure() throws Exception {
    // Errors of the REST catalog other than a missing table or namespace name the
    // table, as the errors of the commit do.
    when(restCatalog_.loadTable(TABLE_ID, null, null))
        .thenThrow(new ForbiddenException("Forbidden: not allowed"));
    try {
      IcebergDdlExecutor.execDdl(
          catalogManager_, truncateTableRequest(DB_NAME, TBL_NAME, /*ifExists=*/true));
      fail("Expected a failure to load the table to fail TRUNCATE, even with IF EXISTS");
    } catch (ImpalaRuntimeException e) {
      assertTrue(e.getMessage(), e.getMessage().contains("Failed to load table db.tbl"));
      assertTrue(e.getMessage(), e.getMessage().contains("Forbidden: not allowed"));
    }
  }

  @Test
  public void testTruncateTableKeepsStatistics() throws Exception {
    // The statistics files stay in the metadata, whatever DELETE_STATS_IN_TRUNCATE is.
    for (boolean deleteStats : new boolean[] {true, false}) {
      Table table = createTable(PartitionSpec.unpartitioned());
      appendFile(table, "data-1.parquet", null);
      addStatisticsFile(table);
      long statsSnapshotId = table.currentSnapshot().snapshotId();
      when(restCatalog_.loadTable(TABLE_ID, null, null)).thenReturn(table);
      TIcebergDdlExecRequest request =
          truncateTableRequest(DB_NAME, TBL_NAME, /*ifExists=*/false);
      request.getDdl_params().getTruncate_params().setDelete_stats(deleteStats);

      IcebergDdlExecutor.execDdl(catalogManager_, request);

      assertTruncated(table, /*expectedSnapshots=*/2);
      assertEquals(1, table.statisticsFiles().size());
      assertEquals(statsSnapshotId, table.statisticsFiles().get(0).snapshotId());
    }
  }

  @Test
  public void testTruncateTableChecksUuid() throws Exception {
    Table table = createTable(PartitionSpec.unpartitioned());
    appendFile(table, "data-1.parquet", null);
    when(restCatalog_.loadTable(TABLE_ID, null, null)).thenReturn(table);
    TIcebergDdlExecRequest request =
        truncateTableRequest(DB_NAME, TBL_NAME, /*ifExists=*/true);

    // A table that was replaced since analysis, e.g. dropped and created again, is left
    // alone, also with IF EXISTS.
    String otherUuid = UUID.randomUUID().toString();
    request.getDdl_params().getTruncate_params().setTable_uuid(otherUuid);
    try {
      IcebergDdlExecutor.execDdl(catalogManager_, request);
      fail("Expected TRUNCATE of a replaced table to fail");
    } catch (ImpalaRuntimeException e) {
      assertTrue(e.getMessage(), e.getMessage().contains(
          "Table db.tbl changed since analysis: expected UUID " + otherUuid));
    }
    table.refresh();
    assertTrue(table.newScan().planFiles().iterator().hasNext());

    request.getDdl_params().getTruncate_params().setTable_uuid(table.uuid().toString());
    IcebergDdlExecutor.execDdl(catalogManager_, request);
    assertTruncated(table, /*expectedSnapshots=*/2);
  }

  @Test
  public void testTruncateTableCommitFailure() throws Exception {
    String message = truncateWithFailingCommit(
        new CommitFailedException("simulated commit failure"));
    assertTrue(message, message.contains("Failed to truncate table db.tbl"));
    assertTrue(message, message.contains("simulated commit failure"));
  }

  @Test
  public void testTruncateTableUnknownCommitState() throws Exception {
    // The REST catalog may have applied the commit, so the error must not claim that
    // the table was not truncated.
    String message = truncateWithFailingCommit(
        new CommitStateUnknownException(new RuntimeException("simulated timeout")));
    assertTrue(message, message.contains("Table db.tbl may or may not have been "
        + "truncated"));
    assertTrue(message, message.contains("simulated timeout"));

    // A response that was lost after the commit was sent, see
    // IcebergDmlFinalizer.isLostRestResponse().
    message = truncateWithFailingCommit(new RESTException(
        new IOException("failed to respond"), "Error occurred while processing POST"));
    assertTrue(message, message.contains("Table db.tbl may or may not have been "
        + "truncated"));
    assertTrue(message, message.contains("Error occurred while processing POST"));
  }

  /**
   * Truncates db.tbl, whose commit throws 'commitError', and returns the message of the
   * error that TRUNCATE fails with. It fails even with IF EXISTS.
   */
  private String truncateWithFailingCommit(RuntimeException commitError)
      throws Exception {
    Table table = mock(Table.class);
    Transaction txn = mock(Transaction.class);
    DeleteFiles delete = mock(DeleteFiles.class);
    when(table.newTransaction()).thenReturn(txn);
    when(txn.newDelete()).thenReturn(delete);
    when(delete.deleteFromRowFilter(any())).thenReturn(delete);
    doThrow(commitError).when(txn).commitTransaction();
    when(restCatalog_.loadTable(TABLE_ID, null, null)).thenReturn(table);

    try {
      IcebergDdlExecutor.execDdl(
          catalogManager_, truncateTableRequest(DB_NAME, TBL_NAME, /*ifExists=*/true));
      fail("Expected TRUNCATE to fail when its commit throws " + commitError);
      return null;
    } catch (ImpalaRuntimeException e) {
      return e.getMessage();
    }
  }

  @Test
  public void testUnknownCatalog() throws Exception {
    when(catalogManager_.getIcebergCatalog(CATALOG_NAME))
        .thenThrow(new ImpalaRuntimeException("Unknown Iceberg REST catalog: rest-1"));
    ImpalaRuntimeException e = assertThrows(ImpalaRuntimeException.class,
        () -> IcebergDdlExecutor.execDdl(
            catalogManager_, dropTableRequest(/*ifExists=*/true, /*purge=*/false)));
    assertTrue(e.getMessage(), e.getMessage().contains("Unknown Iceberg REST catalog"));
  }

  @Test
  public void testUnsupportedDdlType() throws Exception {
    TIcebergDdlExecRequest request = dropTableRequest(false, false);
    request.getDdl_params().setDdl_type(TDdlType.ALTER_TABLE);
    ImpalaRuntimeException e = assertThrows(ImpalaRuntimeException.class,
        () -> IcebergDdlExecutor.execDdl(catalogManager_, request));
    assertTrue(e.getMessage(), e.getMessage().contains("ALTER_TABLE is not supported"));
  }

  private static TIcebergDdlExecRequest dropTableRequest(boolean ifExists,
      boolean purge) {
    TDropTableOrViewParams params = new TDropTableOrViewParams();
    params.setTable_name(new TTableName(DB_NAME, TBL_NAME));
    params.setIf_exists(ifExists);
    params.setPurge(purge);
    params.setIs_table(true);
    TDdlExecRequest ddl = new TDdlExecRequest();
    ddl.setDdl_type(TDdlType.DROP_TABLE);
    ddl.setDrop_table_or_view_params(params);
    ddl.setQuery_options(new TDdlQueryOptions(false));
    TIcebergDdlExecRequest request = new TIcebergDdlExecRequest();
    request.setRest_catalog_name(CATALOG_NAME);
    request.setDdl_params(ddl);
    return request;
  }

  private static TIcebergDdlExecRequest createDbRequest(String dbName,
      boolean ifNotExists) {
    TCreateDbParams params = new TCreateDbParams();
    params.setDb(dbName);
    params.setIf_not_exists(ifNotExists);
    TDdlExecRequest ddl = new TDdlExecRequest();
    ddl.setDdl_type(TDdlType.CREATE_DATABASE);
    ddl.setCreate_db_params(params);
    ddl.setQuery_options(new TDdlQueryOptions(false));
    TIcebergDdlExecRequest request = new TIcebergDdlExecRequest();
    request.setRest_catalog_name(CATALOG_NAME);
    request.setDdl_params(ddl);
    return request;
  }

  private static TIcebergDdlExecRequest createTableRequest(boolean ifNotExists) {
    TCreateTableParams params = new TCreateTableParams();
    params.setTable_name(new TTableName(DB_NAME, TBL_NAME));
    params.setColumns(ImmutableList.of(new TColumn("i", Type.INT.toThrift())));
    params.setFile_format(THdfsFileFormat.ICEBERG);
    params.setIf_not_exists(ifNotExists);
    params.setOwner(OWNER);
    TDdlExecRequest ddl = new TDdlExecRequest();
    ddl.setDdl_type(TDdlType.CREATE_TABLE);
    ddl.setCreate_table_params(params);
    ddl.setQuery_options(new TDdlQueryOptions(false));
    TIcebergDdlExecRequest request = new TIcebergDdlExecRequest();
    request.setRest_catalog_name(CATALOG_NAME);
    request.setDdl_params(ddl);
    return request;
  }

  private static TIcebergDdlExecRequest dropDbRequest(String dbName, boolean ifExists,
      boolean cascade) {
    TDropDbParams params = new TDropDbParams();
    params.setDb(dbName);
    params.setIf_exists(ifExists);
    params.setCascade(cascade);
    TDdlExecRequest ddl = new TDdlExecRequest();
    ddl.setDdl_type(TDdlType.DROP_DATABASE);
    ddl.setDrop_db_params(params);
    ddl.setQuery_options(new TDdlQueryOptions(false));
    TIcebergDdlExecRequest request = new TIcebergDdlExecRequest();
    request.setRest_catalog_name(CATALOG_NAME);
    request.setDdl_params(ddl);
    return request;
  }

  private static TIcebergDdlExecRequest truncateTableRequest(String dbName,
      String tblName, boolean ifExists) {
    TTruncateParams params = new TTruncateParams();
    params.setTable_name(new TTableName(dbName, tblName));
    params.setIf_exists(ifExists);
    TDdlExecRequest ddl = new TDdlExecRequest();
    ddl.setDdl_type(TDdlType.TRUNCATE_TABLE);
    ddl.setTruncate_params(params);
    ddl.setQuery_options(new TDdlQueryOptions(false));
    TIcebergDdlExecRequest request = new TIcebergDdlExecRequest();
    request.setRest_catalog_name(CATALOG_NAME);
    request.setDdl_params(ddl);
    return request;
  }

  /** Creates an Iceberg table with 'spec' in a temporary directory. */
  private Table createTable(PartitionSpec spec) throws Exception {
    return createTable(spec, "2");
  }

  private Table createTable(PartitionSpec spec, String formatVersion) throws Exception {
    // A file: URI, as a bare path would resolve against fs.defaultFS, e.g. HDFS.
    return new HadoopTables(new Configuration()).create(SCHEMA, spec,
        Collections.singletonMap("format-version", formatVersion),
        tempDir_.newFolder().toURI().toString());
  }

  /**
   * Commits a data file to 'table'. The file does not need to exist: planning a scan
   * and truncating read only the manifests.
   */
  private static void appendFile(Table table, String name, String partitionPath) {
    DataFiles.Builder builder = DataFiles.builder(table.spec())
        .withPath(table.location() + "/data/" + name)
        .withFileSizeInBytes(10)
        .withRecordCount(1);
    if (partitionPath != null) builder.withPartitionPath(partitionPath);
    DataFile file = builder.build();
    table.newAppend().appendFile(file).commit();
  }

  /**
   * Adds a statistics file with an NDV blob of column 'i' for the current snapshot of
   * 'table'. The Puffin file does not need to exist: only the metadata refers to it.
   */
  private static void addStatisticsFile(Table table) {
    long snapshotId = table.currentSnapshot().snapshotId();
    table.updateStatistics().setStatistics(new GenericStatisticsFile(snapshotId,
        table.location() + "/metadata/stats.puffin", 100, 10,
        Collections.singletonList(new GenericBlobMetadata(
            "apache-datasketches-theta-v1", snapshotId,
            table.currentSnapshot().sequenceNumber(), Collections.singletonList(1),
            Collections.emptyMap()))))
        .commit();
    assertEquals(1, table.statisticsFiles().size());
  }

  /**
   * Checks that 'table' has no data files left after the truncate, and that the
   * truncate was one commit that removed them.
   */
  private static void assertTruncated(Table table, int expectedSnapshots) {
    table.refresh();
    assertFalse(table.newScan().planFiles().iterator().hasNext());
    assertEquals(expectedSnapshots, Iterables.size(table.snapshots()));
    assertEquals(DataOperations.DELETE, table.currentSnapshot().operation());
  }

  private static String summary(TDdlExecResponse response) {
    return response.getResult_set().getRows().get(0).getColVals().get(0)
        .getString_val();
  }
}
