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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import org.apache.impala.analysis.Path.PathType;
import org.apache.impala.catalog.TableLoadingException;
import org.apache.impala.catalog.iceberg.IcebergMetadataTable;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.common.FrontendTestBase;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.util.EventSequence;
import org.junit.Before;
import org.junit.Test;

import com.google.common.base.Joiner;
import com.google.common.collect.Iterables;

/**
 * Pins the precedence rules of path resolution for two-level namespacing, i.e. names
 * of the form 'db.tbl' resolved against the session database. The tests assert which
 * interpretation of a raw path wins (root alias, root table, remaining raw path,
 * destination type) rather than only checking that a statement analyzes.
 *
 * Resolution order for two-level names:
 * 1. Single-element table refs first match WITH-clause views of the current and then
 *    the enclosing query blocks.
 * 2. TABLE_REF and ANY paths first try paths rooted at registered aliases of the
 *    current block: the unqualified alias 'a' of 'a.b...' and the implicit
 *    qualified alias 'a.b' of 'a.b.c...'. A single legal match wins over the catalog.
 * 3. Otherwise catalog tables are tried, with the candidates '<sessionDb>.a' and
 *    'a.b'. A third element naming an Iceberg metadata table makes 'a.b.c' a
 *    metadata table if 'a.b' is an Iceberg table.
 * 4. Otherwise the enclosing query block is tried. This always happens for TABLE_REF
 *    paths, but only inside subqueries for SLOT_REF paths.
 * SLOT_REF and STAR paths never consult the catalog. They consider paths rooted at
 * registered aliases and paths rooted at every visible table ref of the block
 * together, without precedence between them.
 * In each step only legal resolutions count. More than one legal resolution in a step
 * is an ambiguity, which also makes that step fail.
 *
 * Also pinned here are the statements that consult the session database rather than
 * resolving a table ref: the WITH-view candidates collected for metadata loading, DROP
 * DATABASE of the session db, and SHOW FUNCTIONS without IN.
 *
 * Cases that existing tests already pin with equally strong assertions:
 * - AnalyzeStmtsTest.TestCollectionTableRefs: an alias-rooted scalar is an illegal
 *   table ref.
 * - AnalyzeStmtsTest.TestWithClause: WITH views take precedence over the catalog,
 *   including the WITH views of an enclosing query block.
 * - AnalyzeDDLTest.TestDescribe: DESCRIBE of a plain table, a session db table and a
 *   nested type.
 * - AnalyzeStmtsTest.TestSlotRefPathAmbiguity: a bare name resolves to the column,
 *   and names are case-insensitive.
 * - AnalyzeStmtsTest.TestCatalogTableRefs: an unqualified column that exists in
 *   several tables is ambiguous.
 * - AnalyzeStmtsTest.TestSemiJoins: refs of semi-joined tables are not visible.
 * - AnalyzeStmtsTest.TestImplicitAndExplicitPaths: item/pos versus implicit struct
 *   fields, and intermediate collections.
 */
public class PathResolutionTest extends FrontendTestBase {

  /**
   * Fixture with deliberate name collisions between databases, tables, columns and
   * struct fields:
   * - db 'pr_other' and the table 'pr_session.pr_other', whose collection 'pr_tbl'
   *   collides with the table 'pr_other.pr_tbl'.
   * - 'pr_scalar_session.pr_other' has the same shape, but 'pr_tbl' is a scalar.
   * - 'pr_session.self_named' has a struct column named like the table.
   * - 'pr_session.meta_named' has a collection named like an Iceberg metadata table.
   */
  @Before
  public void setUpFixture() {
    addTestDb("pr_session", null);
    addTestDb("pr_scalar_session", null);
    addTestDb("pr_other", null);
    addTestTable("create table pr_other.pr_tbl (id int, int_col int, outer_only int)");
    addTestTable("create table pr_session.pr_other (id int, pr_tbl array<int>)");
    addTestTable("create table pr_scalar_session.pr_other (id int, pr_tbl int)");
    addTestTable("create table pr_session.complex_t (id int, int_col int, " +
        "arr array<struct<f1:int,item:int>>) stored as parquet");
    addTestTable("create table pr_session.self_named (id int, " +
        "self_named struct<id:int,f1:int>) stored as parquet");
    addTestTable("create table pr_session.meta_named (id int, snapshots array<int>)");
  }

  @Test
  public void testCandidateTables() {
    // A single element is always a table in the session db, never a db.
    assertCandidates(Arrays.asList("a"), "s", "s.a");
    // Two or more elements: the session db candidate comes first, then 'db.tbl'.
    // Elements after the second never take part in the table name.
    assertCandidates(Arrays.asList("a", "b"), "s", "s.a", "a.b");
    assertCandidates(Arrays.asList("a", "b", "c"), "s", "s.a", "a.b");
    assertCandidates(Arrays.asList("a", "b", "c", "d"), "s", "s.a", "a.b");
    // A third element naming an Iceberg metadata table is attached to both candidates.
    assertCandidates(Arrays.asList("a", "b", "snapshots"), "s",
        "s.a.snapshots", "a.b.snapshots");
    assertCandidates(Arrays.asList("a", "b", "snapshots", "d"), "s",
        "s.a.snapshots", "a.b.snapshots");
    try {
      Path.getCandidateTables(new ArrayList<>(), "s");
      fail("Expected IllegalArgumentException for an empty path");
    } catch (IllegalArgumentException e) {
      // Expected.
    }
  }

  @Test
  public void testTableRefCatalogCandidates() {
    // 'a.b' is 'db.tbl' if the session db has no table 'a'.
    assertBaseTableRef(lastTableRef("select 1 from pr_other.pr_tbl", "default"),
        "pr_other.pr_tbl");
    // 'a.b' is ambiguous if 'a' is also a session db table with a collection 'b'.
    AnalysisError("select 1 from pr_other.pr_tbl", createAnalysisCtx("pr_session"),
        "Table reference is ambiguous: 'pr_other.pr_tbl'");
    // Only legal resolutions count: a scalar 'b' in the session db table 'a' is
    // illegal for a table ref, so 'db.tbl' wins without ambiguity.
    assertBaseTableRef(
        lastTableRef("select 1 from pr_other.pr_tbl", "pr_scalar_session"),
        "pr_other.pr_tbl");
    // A single element is a session db table, even if a db with that name exists.
    assertBaseTableRef(lastTableRef("select 1 from pr_other", "pr_session"),
        "pr_session.pr_other");
    AnalysisError("select 1 from pr_other",
        "Could not resolve table reference: 'pr_other'");
    // 'db.tbl.coll' is a collection rooted at a catalog table, not at an alias.
    for (String sessionDb: new String[] {"default", "pr_session"}) {
      TableRef ref = lastTableRef("select 1 from pr_session.pr_other.pr_tbl", sessionDb);
      assertTrue(ref instanceof CollectionTableRef);
      assertFalse(ref.isRelative());
      assertEquals("pr_session.pr_other", ref.getTable().getFullName());
    }
  }

  @Test
  public void testTableRefAliasesBeforeCatalog() {
    // A registered explicit alias wins over the catalog, even where the catalog
    // lookup alone would be ambiguous.
    for (String sessionDb: new String[] {"default", "pr_session"}) {
      assertRelativeTableRef(lastTableRef(
          "select 1 from pr_session.pr_other pr_other, pr_other.pr_tbl", sessionDb),
          "pr_other", "pr_tbl");
    }
    // The unqualified implicit alias of a table shadows a db with the same name.
    assertRelativeTableRef(
        lastTableRef("select 1 from pr_session.pr_other, pr_other.pr_tbl", "default"),
        "pr_session.pr_other", "pr_tbl");
    // The qualified implicit alias makes 'db.tbl.coll' relative once 'db.tbl' is
    // registered in the FROM clause.
    assertRelativeTableRef(lastTableRef(
        "select 1 from pr_session.pr_other, pr_session.pr_other.pr_tbl", "default"),
        "pr_session.pr_other", "pr_tbl");
    // An alias whose path does not resolve falls back to the catalog.
    assertBaseTableRef(lastTableRef(
        "select 1 from functional.alltypestiny pr_other, pr_other.pr_tbl", "default"),
        "pr_other.pr_tbl");
    // An alias whose path resolves to a non-collection is illegal, which also falls
    // back to the catalog.
    assertBaseTableRef(lastTableRef(
        "select 1 from pr_scalar_session.pr_other pr_other, pr_other.pr_tbl",
        "default"), "pr_other.pr_tbl");
  }

  @Test
  public void testTableRefWithClauseViews() {
    // WITH-clause views only match single-element paths.
    assertBaseTableRef(lastTableRef(
        "with pr_other as (select 1 x) select 1 from pr_session.pr_other", "default"),
        "pr_session.pr_other");
    assertBaseTableRef(lastTableRef(
        "with pr_tbl as (select 1 x) select 1 from pr_other.pr_tbl", "default"),
        "pr_other.pr_tbl");
  }

  @Test
  public void testTableRefIcebergMetadataTables() {
    // 'db.tbl.<metadata table>' resolves to the metadata table of an Iceberg table.
    TableRef ref = lastTableRef(
        "select 1 from functional_parquet.iceberg_query_metadata.snapshots", "default");
    assertTrue(ref instanceof IcebergMetadataTableRef);
    IcebergMetadataTable metadataTable = (IcebergMetadataTable) ref.getTable();
    assertEquals("functional_parquet.iceberg_query_metadata",
        metadataTable.getBaseTable().getFullName());
    assertTrue("snapshots".equalsIgnoreCase(metadataTable.getMetadataTableName()));
    // For a non-Iceberg table the same shape is a collection column.
    ref = lastTableRef("select 1 from pr_session.meta_named.snapshots", "default");
    assertTrue(ref instanceof CollectionTableRef);
    assertFalse(ref.isRelative());
    assertEquals("pr_session.meta_named", ref.getTable().getFullName());
  }

  @Test
  public void testTableRefEnclosingBlocks() {
    // A table ref in an inline view can be rooted at an alias of the enclosing block.
    TableRef outer = lastTableRef(
        "select 1 from pr_session.pr_other o, (select 1 x from o.pr_tbl) v", "default");
    TableRef inner = innerTableRef(outer);
    assertRelativeTableRef(inner, "o", "pr_tbl");
    assertTrue(inner.isCorrelated());
    // The catalog of the current block is tried before aliases of enclosing blocks,
    // so the same path that would be relative within one block is a catalog table here.
    outer = lastTableRef("select 1 from pr_session.pr_other pr_other, " +
        "(select 1 x from pr_other.pr_tbl) v", "default");
    inner = innerTableRef(outer);
    assertBaseTableRef(inner, "pr_other.pr_tbl");
    assertFalse(inner.isCorrelated());
  }

  @Test
  public void testAnyPathsInDescribe() {
    // DESCRIBE uses PathType.ANY with the same catalog candidates as table refs, but
    // any destination type is legal.
    AnalysisError("describe pr_other.pr_tbl", createAnalysisCtx("pr_session"),
        "Path is ambiguous: 'pr_other.pr_tbl'");
    // A scalar is a legal ANY destination, so unlike a table ref this is ambiguous.
    AnalysisError("describe pr_other.pr_tbl", createAnalysisCtx("pr_scalar_session"),
        "Path is ambiguous: 'pr_other.pr_tbl'");
  }

  @Test
  public void testSlotRefAliasAndColumnRoots() {
    Analyzer analyzer = analyzerOf("select 1 from pr_session.self_named");
    // A path that does not resolve under the alias resolves as a column path.
    assertPath(resolve(analyzer, PathType.SLOT_REF, "self_named.f1"),
        "pr_session.self_named", "self_named.f1", "INT");
    // The qualified implicit alias is unique because no column is named 'pr_session'.
    assertPath(resolve(analyzer, PathType.SLOT_REF, "pr_session.self_named.id"),
        "pr_session.self_named", "id", "INT");
    assertPath(
        resolve(analyzer, PathType.SLOT_REF, "pr_session.self_named.self_named.id"),
        "pr_session.self_named", "self_named.id", "INT");
    // Struct fields are matched case-insensitively.
    assertPath(resolve(analyzer, PathType.SLOT_REF, "SELF_NAMED.F1"),
        "pr_session.self_named", "self_named.f1", "INT");
    // Implicit aliases and table columns compete without precedence.
    assertResolutionError(analyzer, PathType.SLOT_REF, "self_named.id",
        "Column/field reference is ambiguous: 'self_named.id'");
    // For star expansion the bare alias is legal too, so the same path is ambiguous.
    assertResolutionError(analyzer, PathType.STAR, "self_named",
        "Star expression is ambiguous: 'self_named.*'");
    // Slot refs never consult the catalog.
    assertResolutionError(analyzer, PathType.SLOT_REF, "pr_other.pr_tbl.id",
        "Could not resolve column/field reference: 'pr_other.pr_tbl.id'");

    // An explicit alias replaces the implicit ones, which removes the ambiguity.
    analyzer = analyzerOf("select 1 from pr_session.self_named t");
    assertPath(resolve(analyzer, PathType.SLOT_REF, "self_named.id"),
        "t", "self_named.id", "INT");
    assertPath(resolve(analyzer, PathType.SLOT_REF, "t.self_named.id"),
        "t", "self_named.id", "INT");
    assertPath(resolve(analyzer, PathType.SLOT_REF, "t.id"), "t", "id", "INT");
    assertResolutionError(analyzer, PathType.SLOT_REF, "pr_session.self_named.id",
        "Could not resolve column/field reference: 'pr_session.self_named.id'");
    assertResolutionError(analyzer, PathType.SLOT_REF, "t",
        "Could not resolve column/field reference: 't'");
    assertPath(resolve(analyzer, PathType.STAR, "t"),
        "t", "", "STRUCT<id:INT,self_named:STRUCT<id:INT,f1:INT>>");
  }

  @Test
  public void testSlotRefAcrossTableRefs() {
    // Unqualified columns are resolved against every table ref of the block.
    Analyzer analyzer =
        analyzerOf("select 1 from pr_other.pr_tbl o, pr_session.complex_t c");
    assertPath(resolve(analyzer, PathType.SLOT_REF, "outer_only"),
        "o", "outer_only", "INT");
    assertPath(resolve(analyzer, PathType.SLOT_REF, "arr"),
        "c", "arr", "ARRAY<STRUCT<f1:INT,item:INT>>");

    // Virtual columns are a per-root fallback, so they are ambiguous across tables.
    analyzer =
        analyzerOf("select 1 from functional.alltypes a, functional.alltypestiny b");
    assertResolutionError(analyzer, PathType.SLOT_REF, "input__file__name",
        "Column/field reference is ambiguous: 'input__file__name'");
    Path path = resolve(analyzer, PathType.SLOT_REF, "a.input__file__name");
    assertTrue(path.isVirtualColumn());
    assertEquals("a", path.getRootDesc().getAlias());
  }

  @Test
  public void testSlotRefEnclosingBlocks() throws ImpalaException {
    // Subqueries resolve slot refs locally first, then in the enclosing block.
    Analyzer subquery = subqueryAnalyzerOf("select 1 from pr_other.pr_tbl o " +
        "where exists (select 1 from pr_session.complex_t a, pr_session.self_named b)");
    // A local match wins over a match in the enclosing block.
    assertPath(resolve(subquery, PathType.SLOT_REF, "int_col"), "a", "int_col", "INT");
    assertPath(resolve(subquery, PathType.SLOT_REF, "outer_only"),
        "o", "outer_only", "INT");
    assertPath(resolve(subquery, PathType.SLOT_REF, "o.id"), "o", "id", "INT");
    // A local ambiguity is not reported if the enclosing block has a unique match.
    assertPath(resolve(subquery, PathType.SLOT_REF, "id"), "o", "id", "INT");

    // If the enclosing block fails too, its error is reported instead of the local
    // ambiguity.
    subquery = subqueryAnalyzerOf("select 1 from pr_other.pr_tbl o " +
        "where exists (select 1 from pr_session.complex_t a, pr_session.complex_t b)");
    assertResolutionError(subquery, PathType.SLOT_REF, "arr",
        "Could not resolve column/field reference: 'arr'");

    // Inline views do not resolve slot refs in the enclosing block.
    AnalysisError("select 1 from pr_session.complex_t o, " +
        "(select o.id from pr_session.self_named) v",
        "Could not resolve column/field reference: 'o.id'");
  }

  @Test
  public void testUnresolvedFourElementTableRef() {
    // A four-element path whose 'db.tbl' prefix is a table with no collection named
    // 'nosuch' reports the generic error with the whole path.
    AnalysisError("select 1 from pr_session.pr_other.pr_tbl.nosuch",
        "Could not resolve table reference: 'pr_session.pr_other.pr_tbl.nosuch'");
  }

  @Test
  public void testTableRefIcebergMetadataNaming() {
    // The metadata table name is the third element, so a two-element path does not
    // name a metadata table, even in the db of the Iceberg table.
    AnalysisError("select 1 from iceberg_query_metadata.snapshots",
        createAnalysisCtx("functional_parquet"),
        "Could not resolve table reference: 'iceberg_query_metadata.snapshots'");
    // Unaliased refs to one metadata table register the same alias, which is the
    // fully-qualified name of the base table without the metadata table name.
    AnalysisError("select 1 from functional_parquet.iceberg_query_metadata.snapshots, " +
        "functional_parquet.iceberg_query_metadata.history",
        "Duplicate table alias: 'functional_parquet.iceberg_query_metadata'");
  }

  @Test
  public void testImplicitAliasOfThreeElementCollection() {
    Analyzer analyzer = analyzerOf("select 1 from pr_session.complex_t.arr");
    // The three-element implicit alias is registered for 'db.tbl.coll'...
    assertNotNull(analyzer.getRegisteredTableRef("pr_session.complex_t.arr"));
    // Only one- and two-element alias prefixes are looked up, so it cannot
    // resolve a path. The unqualified alias 'arr' still does.
    assertResolutionError(analyzer, PathType.SLOT_REF, "complex_t.arr.f1",
        "Could not resolve column/field reference: 'complex_t.arr.f1'");
    assertResolutionError(analyzer, PathType.SLOT_REF, "pr_session.complex_t.arr.f1",
        "Could not resolve column/field reference: 'pr_session.complex_t.arr.f1'");
    assertPath(resolve(analyzer, PathType.SLOT_REF, "arr.f1"),
        "pr_session.complex_t.arr", "f1", "INT");
  }

  @Test
  public void testViewBodyUsesCallerSessionDb() {
    addTestView("create view pr_other.pr_view as select id from pr_other.pr_tbl");
    // The view body is analyzed in the session db of the querying statement
    // 'pr_other.pr_tbl' is ambiguous because 'pr_session.pr_other' has a collection
    // named 'pr_tbl'.
    AnalyzesOk("select id from pr_other.pr_view", createAnalysisCtx("default"));
    AnalysisError("select id from pr_other.pr_view", createAnalysisCtx("pr_session"),
        "Table reference is ambiguous: 'pr_other.pr_tbl'");
  }

  /**
   * Pins that a WITH view name is a table candidate of the statement loader, like any
   * other table ref. The candidate is never found in the catalog, so it is not loaded.
   * The other candidate sets are covered by FrontendTest and testCandidateTables.
   */
  @Test
  public void testCollectTableCandidates() throws ImpalaException {
    StmtMetadataLoader mdLoader = new StmtMetadataLoader(
        frontend_, "functional", new EventSequence("Test Timeline"));
    assertLoaderCandidates(mdLoader, "with w as (select 1) select * from w",
        "functional.w");
  }

  private void assertLoaderCandidates(StmtMetadataLoader mdLoader, String stmtStr,
      String... expected) throws ImpalaException {
    StatementBase stmt = Parser.parse(stmtStr);
    Set<String> actual = new HashSet<>();
    for (TableName name: mdLoader.collectTableCandidates(stmt)) {
      actual.add(name.toString());
    }
    assertEquals("Candidate tables of " + stmtStr,
        new HashSet<>(Arrays.asList(expected)), actual);
  }

  @Test
  public void testDropSessionDb() throws AnalysisException {
    AnalysisContext ctx = createAnalysisCtx("functional");
    // The session db cannot be dropped, with any option and any case of the name.
    for (String options: new String[] {"", " cascade", " restrict"}) {
      AnalysisError("drop database functional" + options, ctx,
          "Cannot drop current default database: functional");
      AnalysisError("drop database FUNCTIONAL" + options, ctx,
          "Cannot drop current default database: FUNCTIONAL");
    }
    // IF EXISTS does not skip the check for an existing session db.
    AnalysisError("drop database if exists functional", ctx,
        "Cannot drop current default database: functional");
    // Other databases can be dropped, and the same db if it is not the session db.
    AnalyzesOk("drop database functional_parquet", ctx);
    AnalyzesOk("drop database functional");
  }

  @Test
  public void testShowFunctionsSessionDb() throws AnalysisException {
    // Without IN, the functions of the session db are shown.
    ShowFunctionsStmt stmt = (ShowFunctionsStmt) AnalyzesOk("show functions",
        createAnalysisCtx("functional_parquet"));
    assertEquals("functional_parquet", stmt.getDb());
    stmt = (ShowFunctionsStmt) AnalyzesOk("show functions");
    assertEquals("default", stmt.getDb());
    // An explicit db wins over the session db.
    stmt = (ShowFunctionsStmt) AnalyzesOk("show functions in functional",
        createAnalysisCtx("functional_parquet"));
    assertEquals("functional", stmt.getDb());
  }

  private static void assertCandidates(List<String> path, String sessionDb,
      String... expected) {
    List<String> actual = new ArrayList<>();
    for (TableName tblName: Path.getCandidateTables(path, sessionDb)) {
      actual.add(tblName.toString());
    }
    assertEquals("Candidate tables of " + path, Arrays.asList(expected), actual);
  }

  /**
   * Analyzes 'sql' with 'sessionDb' as the session database and returns the last table
   * ref of the top-level SELECT block.
   */
  private TableRef lastTableRef(String sql, String sessionDb) {
    SelectStmt stmt = (SelectStmt) AnalyzesOk(sql, createAnalysisCtx(sessionDb));
    return Iterables.getLast(stmt.getTableRefs());
  }

  /**
   * Returns the first table ref inside the SELECT block of the inline view 'ref'.
   */
  private static TableRef innerTableRef(TableRef ref) {
    assertTrue(ref instanceof InlineViewRef);
    SelectStmt viewStmt = (SelectStmt) ((InlineViewRef) ref).getViewStmt();
    return viewStmt.getTableRefs().get(0);
  }

  private static void assertBaseTableRef(TableRef ref, String expectedTable) {
    assertTrue("Expected a BaseTableRef: " + ref.getClass().getSimpleName(),
        ref instanceof BaseTableRef);
    assertEquals(expectedTable, ref.getTable().getFullName());
  }

  private static void assertRelativeTableRef(TableRef ref, String expectedRootAlias,
      String expectedRawPath) {
    assertTrue("Expected a CollectionTableRef: " + ref.getClass().getSimpleName(),
        ref instanceof CollectionTableRef);
    assertTrue(ref.isRelative());
    assertPathRoot(ref.getResolvedPath(), expectedRootAlias, expectedRawPath);
  }

  /**
   * Analyzes 'sql' with the default session database and returns the analyzer of the
   * top-level SELECT block.
   */
  private Analyzer analyzerOf(String sql) {
    SelectStmt stmt = (SelectStmt) AnalyzesOk(sql);
    return stmt.getAnalyzer();
  }

  /**
   * Analyzes 'sql' without rewrites, which would unnest the subquery, and returns the
   * analyzer of the only subquery in the WHERE clause.
   */
  private Analyzer subqueryAnalyzerOf(String sql) throws ImpalaException {
    SelectStmt stmt = (SelectStmt) AnalyzesOkNoRewrite(ParsesOk(sql));
    List<Subquery> subqueries = new ArrayList<>();
    stmt.getWhereClause().collect(Subquery.class, subqueries);
    Analyzer analyzer = Iterables.getOnlyElement(subqueries).getAnalyzer();
    assertNotNull(analyzer);
    return analyzer;
  }

  private static List<String> rawPath(String dottedPath) {
    return Arrays.asList(dottedPath.split("\\."));
  }

  private static Path resolve(Analyzer analyzer, PathType pathType, String dottedPath) {
    try {
      return analyzer.resolvePath(rawPath(dottedPath), pathType);
    } catch (AnalysisException | TableLoadingException e) {
      throw new AssertionError(String.format("Failed to resolve %s path '%s': %s",
          pathType, dottedPath, e.getMessage()), e);
    }
  }

  private static void assertResolutionError(Analyzer analyzer, PathType pathType,
      String dottedPath, String expectedError) {
    Path path;
    try {
      path = analyzer.resolvePath(rawPath(dottedPath), pathType);
    } catch (AnalysisException e) {
      assertEquals(expectedError, e.getMessage());
      return;
    } catch (TableLoadingException e) {
      throw new AssertionError(e);
    }
    fail(String.format("Expected %s path '%s' to fail, but it resolved to %s",
        pathType, dottedPath, path.debugString()));
  }

  private static void assertPathRoot(Path path, String expectedRootAlias,
      String expectedRawPath) {
    assertTrue(path.isRootedAtTuple());
    assertEquals(expectedRootAlias, path.getRootDesc().getAlias());
    assertEquals(expectedRawPath, Joiner.on(".").join(path.getRawPath()));
  }

  private static void assertPath(Path path, String expectedRootAlias,
      String expectedRawPath, String expectedDestType) {
    assertPathRoot(path, expectedRootAlias, expectedRawPath);
    assertEquals(expectedDestType, path.destType().toSql());
  }
}
