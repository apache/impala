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

package org.apache.impala.calcite.schema;

import com.google.common.base.Preconditions;
import com.google.common.collect.Lists;
import com.google.common.hash.Hashing;

import org.apache.calcite.config.CalciteConnectionConfig;
import org.apache.calcite.plan.RelOptAbstractTable;
import org.apache.calcite.prepare.CalciteCatalogReader;
import org.apache.calcite.prepare.Prepare;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeFactory;
import org.apache.calcite.schema.Schema;
import org.apache.calcite.schema.Statistic;
import org.apache.calcite.schema.Table;
import org.apache.calcite.sql.SqlAccessType;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.validate.SqlModality;
import org.apache.calcite.sql.validate.SqlMonotonicity;
import org.apache.calcite.sql2rel.InitializerContext;
import org.apache.impala.analysis.Analyzer;
import org.apache.impala.analysis.BaseTableRef;
import org.apache.impala.analysis.Expr;
import org.apache.impala.analysis.Path;
import org.apache.impala.analysis.TableRef;
import org.apache.impala.analysis.TimeTravelSpec;
import org.apache.impala.analysis.TupleDescriptor;
import org.apache.impala.calcite.rel.util.ImpalaBaseTableRef;
import org.apache.impala.calcite.type.ImpalaTypeConverter;
import org.apache.impala.calcite.type.ImpalaTypeFactoryImpl;
import org.apache.impala.calcite.util.SimplifiedAnalyzer;
import org.apache.impala.catalog.Column;
import org.apache.impala.catalog.FeFsPartition;
import org.apache.impala.catalog.FeFsTable;
import org.apache.impala.catalog.FeIcebergTable;
import org.apache.impala.catalog.FeKuduTable;
import org.apache.impala.catalog.FeTable;
import org.apache.impala.catalog.HdfsFileFormat;
import org.apache.impala.common.ImpalaException;
import org.apache.impala.common.Pair;
import org.apache.impala.common.UnsupportedFeatureException;
import org.apache.impala.planner.CanonicalizationStrategy;
import org.apache.impala.planner.HdfsPartitionPruner;
import org.apache.impala.service.FrontendProfile;
import org.apache.impala.service.HistoricalStats;
import org.apache.impala.service.HistoricalStats.PlanNodeStatsMatch;
import org.apache.impala.thrift.THboStatsType;
import org.apache.impala.thrift.TPlanNodeRun;
import org.apache.impala.thrift.TUnit;
import org.apache.impala.util.AcidUtils;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

public class CalciteTable extends RelOptAbstractTable
    implements Table, Prepare.PreparingTable {
  private final FeTable table_;

  private final Map<Integer, Integer> impalaPositionMap_;

  private final List<String> qualifiedTableName_;

  private final List<Column> columns_;

  private final SimplifiedAnalyzer analyzer_;

  // Row count estimate when table_.getNumRows() is unknown (-1). -1 if not computed.
  private final double estimatedMissingNumRows_;

  // Snapshot the lookup, including misses, before Calcite optimization.
  private final Double hboRowCount_;

  public CalciteTable(FeTable table, CalciteCatalogReader reader,
      Analyzer analyzer) throws ImpalaException {
    super(reader, table.getName(), buildColumnsForRelDataType(table));
    this.table_ = (FeTable) table;
    this.qualifiedTableName_ = table.getTableName().toPath();
    this.columns_ = Lists.newArrayList(table.getStarColumns());
    this.impalaPositionMap_ = buildPositionMap();
    this.analyzer_ = (SimplifiedAnalyzer) analyzer;
    estimatedMissingNumRows_ = table_.getStatsNumRows(analyzer);

    checkIfTableIsSupported(table);
    hboRowCount_ = loadHboRowCount();
  }

  public static RelDataType buildColumnsForRelDataType(FeTable table)
      throws ImpalaException {
    RelDataTypeFactory typeFactory = ImpalaTypeFactoryImpl.INSTANCE;

    RelDataTypeFactory.Builder builder = new RelDataTypeFactory.Builder(typeFactory);

    // skip clustering columns, save them for the end
    for (Column column : table.getStarColumns()) {
      if (column.getType().isComplexOrVariantType() ||
          column.getType().isUuid() || column.getType().isGeometry()) {
        throw new UnsupportedFeatureException(
            "Calcite does not support complex, variant, or geometry types yet.");
      }
      RelDataType type =
          ImpalaTypeConverter.createRelDataType(typeFactory, column.getType());
      builder.add(column.getName(), type);
    }
    return builder.build();
  }

  private void checkIfTableIsSupported(FeTable table) throws ImpalaException {
    if (!(table instanceof FeFsTable) && !(table instanceof FeKuduTable)) {
      String tableType = table.getClass().getSimpleName().replace("Table", "");
      throw new UnsupportedFeatureException(tableType + " tables are not supported yet.");
    }
  }

  public BaseTableRef createBaseTableRef(SimplifiedAnalyzer analyzer,
      TimeTravelSpec timeTravelSpec) throws ImpalaException {

    TableRef tblRef = new TableRef(qualifiedTableName_, null);

    Path resolvedPath = analyzer.resolvePath(tblRef.getPath(), Path.PathType.TABLE_REF,
        timeTravelSpec);

    BaseTableRef baseTblRef = new ImpalaBaseTableRef(tblRef, resolvedPath, analyzer);
    baseTblRef.analyze(analyzer);
    return baseTblRef;
  }

  /**
   * Return the pruned partitions
   * TODO: Currently all partitions are returned since filters aren't yet supported.
   */
  public List<? extends FeFsPartition> getPrunedPartitions(Analyzer analyzer,
      TupleDescriptor tupleDesc) throws ImpalaException {
    HdfsPartitionPruner pruner = new HdfsPartitionPruner(tupleDesc);
    // TODO: pass in the conjuncts needed. An empty conjunct will return all partitions.
    List<Expr> conjuncts = new ArrayList<>();
    Pair<List<? extends FeFsPartition>, List<Expr>> impalaPair =
        pruner.prunePartitions(analyzer, conjuncts, true, false, null);
    return impalaPair.first;
  }

  public FeTable getFeTable() { return table_; }

  @Override
  public List<String> getQualifiedName() {
    return qualifiedTableName_;
  }

  @Override
  public boolean rolledUpColumnValidInsideAgg(String column,
      SqlCall call, SqlNode parent, CalciteConnectionConfig config) {
    return true;
  }

  @Override
  public Schema.TableType getJdbcTableType() {
    return Schema.TableType.TABLE;
  }

  @Override
  public boolean isRolledUp(String column) {
    return false;
  }

  @Override
  public Statistic getStatistic() {
    return null;
  }

  @Override
  public RelDataType getRowType(final RelDataTypeFactory typeFactory) {
    return getRowType();
  }

  @Override
  public <T> T unwrap(Class<T> arg0) {
    // Generic unwrap needed by the Calcite framework to process the table.
    return arg0.isInstance(this) ? arg0.cast(this) : null;
  }

  @Override
  public boolean columnHasDefaultValue(RelDataType rowType, int ordinal,
      InitializerContext initializerContext) {
    throw new UnsupportedOperationException();
  }

  @Override
  public boolean isTemporal() {
    return false;
  }

  @Override
  public boolean supportsModality(SqlModality modality) {
    return true;
  }

  @Override
  public SqlAccessType getAllowedAccess() {
    return SqlAccessType.ALL;
  }

  @Override
  public SqlMonotonicity getMonotonicity(String columnName) {
    return SqlMonotonicity.NOT_MONOTONIC;
  }

  @Override
  public double getRowCount() {
    return hboRowCount_ != null ? hboRowCount_ : getCatalogRowCount();
  }

  /** Row count associated with catalog column stats, without HBO overrides. */
  public double getCatalogRowCount() {
    if (table_.getNumRows() >= 0) {
      return (double) table_.getNumRows();
    }

    Preconditions.checkState(estimatedMissingNumRows_ >= 0,
        "Missing row count estimate for table %s", table_.getFullName());
    return estimatedMissingNumRows_;
  }

  /**
   * Reads the cardinality of an unfiltered HDFS scan before Calcite optimization.
   * Filtered scans need their own HBO keys; this only supplies the input row count
   * used by Calcite's existing filter and join estimators.
   */
  public Double getHboRowCount() {
    return hboRowCount_;
  }

  private Double loadHboRowCount() {
    if (!analyzer_.getQueryOptions().use_hbo_stats || !(table_ instanceof FeFsTable)
        || table_ instanceof FeIcebergTable) return null;
    FeFsTable fsTable = (FeFsTable) table_;
    // Full ACID plans can join insert and delete delta scans, whose row counts
    // need not match the visible table rows. Leave transactional scan matching
    // out of this plain HDFS lookup until those scan shapes are handled.
    if (fsTable.isHiveAcid()) return null;
    FrontendProfile profile = FrontendProfile.getCurrentOrNull();
    if (HistoricalStats.skipLookupAfterReadTimeLimit(
        profile, analyzer_.getQueryOptions().getHbo_max_read_time_ms())) return null;
    long startNs = System.nanoTime();
    try {
      return readHboRowCount(fsTable);
    } finally {
      if (profile != null) {
        profile.addToCounter(HistoricalStats.HBO_STATS_TOTAL_TIME, TUnit.TIME_NS,
            System.nanoTime() - startNs);
      }
    }
  }

  private Double readHboRowCount(FeFsTable fsTable) {
    // With no conjuncts or limit all canonicalization strategies produce the same
    // HdfsScanNode key, stored under EXPR_REWRITE by PlanNode.generateHboHashStrings().
    String key = THboStatsType.CARDINALITY.name() + ":ScanNode:"
        + table_.getFullName();
    String hashKey = Hashing.murmur3_128().hashUnencodedChars(key).toString();
    TPlanNodeRun currentRun = new TPlanNodeRun();
    currentRun.addToScan_input_stats(
        FeFsTable.Utils.getScanInputStats(fsTable, fsTable.loadAllPartitions()));
    PlanNodeStatsMatch match = HistoricalStats.INSTANCE.getPlanNodeStats(
        Collections.singletonMap(CanonicalizationStrategy.EXPR_REWRITE, hashKey),
        table_.getFullName(), currentRun);
    return match == null ? null : (double) match.numRows();
  }

  public List<Column> getColumns() {
    return columns_;
  }

  public Column getColumn(int i) {
    return columns_.get(i);
  }


  /**
   * Returns a position map from Impala column numbers to Calcite
   * column numbers. Calcite places the columns in "Hive Order"
   * so that a 'select *' will return the column list in the
   * right order, but this map is needed because sometimes we
   * only have the "Column.getPosition()" column number which
   * is the Impala column number.
   */
  private Map<Integer, Integer> buildPositionMap() {

    Map<Integer, Integer> impalaPositionMap = new HashMap<>();
    // skip clustering columns, save them for the end
    int i = 0;
    for (Column column : table_.getStarColumns()) {
      impalaPositionMap.put(column.getPosition(), i);
      i++;
    }

    return impalaPositionMap;
  }

  public int getCalcitePosition(int impalaPosition) {
    return impalaPositionMap_.get(impalaPosition);
  }

  public int getNumberColumnsIncludingAcid() {
    return impalaPositionMap_.keySet().size();
  }

  /**
   * Returns true if the conditions on the table meet the requirements
   * needed to apply the count star optimization.
   */
  public boolean canApplyCountStarOptimization() {
    if (!(table_ instanceof FeFsTable)) {
      return false;
    }
    Set<HdfsFileFormat> fileFormats = ((FeFsTable)table_).getFileFormats();
    if (fileFormats.size() != 1) {
      return false;
    }
    if (!fileFormats.contains(HdfsFileFormat.ORC) &&
        !fileFormats.contains(HdfsFileFormat.PARQUET) &&
        !fileFormats.contains(HdfsFileFormat.HUDI_PARQUET)) {
      return false;
    }
    if (AcidUtils.isFullAcidTable(table_.getMetaStoreTable().getParameters())) {
      return false;
    }

    return true;
  }

  public boolean isOnlyClusteredCols(Collection<String> fieldNames) {
    for (String fieldName : fieldNames) {
      Column c = table_.getColumn(fieldName);
      if (!table_.isClusteringColumn(c)) {
        return false;
      }
    }
    return true;
  }

  @Override
  public String toString() {
    return getName();
  }
}
