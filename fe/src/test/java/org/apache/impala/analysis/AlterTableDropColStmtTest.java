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
import static org.junit.Assert.assertNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;

import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.types.Types;
import org.apache.impala.catalog.FeIcebergTable;
import org.apache.impala.common.Pair;
import org.junit.Before;
import org.junit.Test;

import com.google.common.collect.ImmutableMap;

/**
 * Tests that ALTER TABLE DROP COLUMN finds the partition fields of Iceberg tables whose
 * source is the column to drop, in any partition spec (IMPALA-15793).
 */
public class AlterTableDropColStmtTest {
  private static final Schema SCHEMA = new Schema(
      Types.NestedField.optional(1, "i", Types.IntegerType.get()),
      Types.NestedField.optional(2, "p", Types.IntegerType.get()),
      Types.NestedField.optional(3, "s", Types.StructType.of(
          Types.NestedField.optional(4, "a", Types.IntegerType.get()),
          Types.NestedField.optional(5, "b", Types.StringType.get()))));

  private InMemoryCatalog catalog_;

  @Before
  public void setUp() {
    catalog_ = new InMemoryCatalog();
    catalog_.initialize("test", ImmutableMap.of());
    catalog_.createNamespace(Namespace.of("db"));
  }

  private Table createTable(String name, PartitionSpec spec) {
    return catalog_.buildTable(TableIdentifier.of("db", name), SCHEMA)
        .withPartitionSpec(spec)
        .withProperty(TableProperties.FORMAT_VERSION, "2")
        .create();
  }

  /** Returns "<spec id>:<partition field name>" of the field found for 'colName'. */
  private static String sourceField(Table table, String colName) throws Exception {
    FeIcebergTable feTable = mock(FeIcebergTable.class);
    when(feTable.getIcebergApiTable()).thenReturn(table);
    when(feTable.getIcebergSchema()).thenReturn(table.schema());
    List<IcebergPartitionSpec> specs =
        FeIcebergTable.Utils.loadPartitionSpecByIceberg(feTable);
    when(feTable.getPartitionSpecs()).thenReturn(specs);
    Pair<IcebergPartitionSpec, IcebergPartitionField> source =
        AlterTableDropColStmt.findPartitionFieldWithSource(feTable, colName);
    return source == null
        ? null : source.first.getSpecId() + ":" + source.second.getFieldName();
  }

  @Test
  public void testCurrentSpec() throws Exception {
    Table table = createTable("current",
        PartitionSpec.builderFor(SCHEMA).bucket("p", 7).build());
    assertEquals("0:p_bucket", sourceField(table, "p"));
    // Column names are matched case-insensitively, like Impala's.
    assertEquals("0:p_bucket", sourceField(table, "P"));
    assertNull(sourceField(table, "i"));
    assertNull(sourceField(table, "s"));
  }

  @Test
  public void testOldSpec() throws Exception {
    Table table = createTable("old",
        PartitionSpec.builderFor(SCHEMA).bucket("p", 7).build());
    table.updateSpec().removeField("p_bucket").addField("i").commit();
    // 'p' is only the source of a field of the old spec 0.
    assertEquals("0:p_bucket", sourceField(table, "p"));
    assertEquals("1:i", sourceField(table, "i"));
  }

  @Test
  public void testNestedSource() throws Exception {
    Table table = createTable("nested",
        PartitionSpec.builderFor(SCHEMA).identity("s.a").build());
    // Dropping the struct would drop its partitioned member too.
    assertEquals("0:s.a", sourceField(table, "s"));
    assertNull(sourceField(table, "p"));
  }

  @Test
  public void testUnpartitionedAndUnknownColumn() throws Exception {
    Table table = createTable("unpartitioned", PartitionSpec.unpartitioned());
    assertNull(sourceField(table, "p"));
    assertNull(sourceField(table, "no_such_column"));
  }
}
