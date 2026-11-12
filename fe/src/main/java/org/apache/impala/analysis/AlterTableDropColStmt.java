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

import java.util.HashSet;
import java.util.Set;

import org.apache.hadoop.hive.metastore.api.FieldSchema;
import org.apache.iceberg.types.TypeUtil;
import org.apache.iceberg.types.Types;
import org.apache.impala.catalog.Column;
import org.apache.impala.catalog.FeHBaseTable;
import org.apache.impala.catalog.FeIcebergTable;
import org.apache.impala.catalog.FeTable;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.common.Pair;
import org.apache.impala.thrift.TAlterTableDropColParams;
import org.apache.impala.thrift.TAlterTableParams;
import org.apache.impala.thrift.TAlterTableType;
import org.apache.impala.util.IcebergUtil;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;

/**
 * Represents an ALTER TABLE DROP COLUMN statement.
 * Note: Hive does not support this syntax for droppping columns, but it is supported
 * by mysql.
 */
public class AlterTableDropColStmt extends AlterTableStmt {
  private final String colName_;

  public AlterTableDropColStmt(TableName tableName, String colName) {
    super(tableName);
    Preconditions.checkState(colName != null && !colName.isEmpty());
    colName_ = colName;
  }

  public String getColName() { return colName_; }

  @Override
  public TAlterTableParams toThrift() {
    TAlterTableParams params = super.toThrift();
    params.setAlter_type(TAlterTableType.DROP_COLUMN);
    TAlterTableDropColParams dropColParams = new TAlterTableDropColParams(colName_);
    params.setDrop_col_params(dropColParams);
    return params;
  }

  @Override
  public String getOperation() { return "DROP COLUMN"; }

  @Override
  public void analyze(Analyzer analyzer) throws AnalysisException {
    super.analyze(analyzer);
    FeTable t = getTargetTable();
    // TODO: Support column-level DDL on HBase tables. Requires updating the column
    // mappings along with the table columns.
    if (t instanceof FeHBaseTable) {
      throw new AnalysisException("ALTER TABLE DROP COLUMN not currently supported " +
          "on HBase tables.");
    }
    String tableName = getDb() + "." + getTbl();

    for (FieldSchema fs: t.getMetaStoreTable().getPartitionKeys()) {
      if (fs.getName().toLowerCase().equals(colName_.toLowerCase())) {
        throw new AnalysisException("Cannot drop partition column: " + fs.getName());
      }
    }

    if (t.getColumns().size() - t.getMetaStoreTable().getPartitionKeysSize() <= 1) {
      throw new AnalysisException(String.format(
          "Cannot drop column '%s' from %s. Tables must contain at least 1 column.",
          colName_, tableName));
    }
    Column column = t.getColumn(colName_);
    if (column == null) {
      throw new AnalysisException(String.format(
          "Column '%s' does not exist in table: %s", colName_, tableName));
    }
    if (column.isHidden()) {
      throw new AnalysisException(String.format(
          "Hidden column '%s' of table '%s' cannot be dropped.", colName_, t.getName()));
    }
    // A column of an Iceberg table that is the source of a partition field of any
    // partition spec, the current one or an older one, cannot be dropped (IMPALA-15793).
    // Iceberg types the partition field of an old spec whose source column was dropped
    // as unknown, and writes its value as null in the manifests it writes afterwards,
    // e.g. when an append merges manifests. The data files and the delete files of a
    // partition of that spec then no longer have the same partition value, although
    // Iceberg requires it: with format version 2, position delete files that hold the
    // deletes of a partition no longer apply, and with format version 3, Iceberg fails
    // scans whose deletion vectors do not match the partition of their data file.
    if (t instanceof FeIcebergTable iceTable) {
      Pair<IcebergPartitionSpec, IcebergPartitionField> source =
          findPartitionFieldWithSource(iceTable, colName_);
      if (source != null) {
        String spec = source.first.getSpecId() == iceTable.getDefaultPartitionSpecId()
            ? "the current partition spec"
            : "older partition spec " + source.first.getSpecId();
        throw new AnalysisException(String.format("Cannot drop column '%s' of table " +
            "%s: it is the source of partition field '%s' of %s.", colName_, tableName,
            source.second.getFieldName(), spec));
      }
    }
  }

  /**
   * Returns a partition field of any partition spec of 'table' whose source is column
   * 'colName' or a field nested in it, together with its spec, or null if there is none.
   */
  @VisibleForTesting
  static Pair<IcebergPartitionSpec, IcebergPartitionField> findPartitionFieldWithSource(
      FeIcebergTable table, String colName) {
    Types.NestedField field = table.getIcebergSchema().caseInsensitiveFindField(colName);
    if (field == null) return null;
    Set<Integer> fieldIds = new HashSet<>(TypeUtil.getProjectedIds(field.type()));
    fieldIds.add(field.fieldId());
    return IcebergUtil.findPartitionFieldWithSource(table, fieldIds);
  }
}
