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

package org.apache.impala.catalog;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import java.io.StringWriter;
import java.util.Arrays;
import java.util.Collections;
import java.util.Map;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.BlobMetadata;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.GenericBlobMetadata;
import org.apache.iceberg.GenericStatisticsFile;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.hadoop.HadoopTables;
import org.apache.iceberg.types.Types;
import org.apache.log4j.Logger;
import org.apache.log4j.PatternLayout;
import org.apache.log4j.WriterAppender;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

public class PuffinStatsLoaderTest {
  private static final Schema SCHEMA = new Schema(
      Types.NestedField.optional(1, "i", Types.IntegerType.get()),
      Types.NestedField.optional(2, "j", Types.IntegerType.get()));

  @Rule
  public TemporaryFolder tempDir_ = new TemporaryFolder();

  @Test
  public void testInvalidNdvPropertyIsIgnored() throws Exception {
    Table table = new HadoopTables(new Configuration()).create(SCHEMA,
        PartitionSpec.unpartitioned(), tempDir_.newFolder().toURI().toString());
    table.newAppend().appendFile(DataFiles.builder(table.spec())
        .withPath(table.location() + "/data/data.parquet")
        .withFileSizeInBytes(10)
        .withRecordCount(1)
        .build()).commit();
    Snapshot snapshot = table.currentSnapshot();
    table.updateStatistics().setStatistics(new GenericStatisticsFile(
        snapshot.snapshotId(), table.location() + "/metadata/stats.puffin", 100, 10,
        Arrays.asList(ndvBlob(snapshot, 1, "abc"), ndvBlob(snapshot, 2, "5"))))
        .commit();

    StringWriter log = new StringWriter();
    WriterAppender appender = new WriterAppender(new PatternLayout("%m%n"), log);
    Logger logger = Logger.getLogger(PuffinStatsLoader.class);
    logger.addAppender(appender);
    Map<Integer, PuffinStatsLoader.PuffinStatsRecord> stats;
    try {
      stats = PuffinStatsLoader.loadPuffinStats(table, "db.tbl", Collections.emptyMap());
    } finally {
      logger.removeAppender(appender);
    }

    assertEquals(Collections.singleton(2), stats.keySet());
    assertEquals(5, stats.get(2).ndv);
    assertTrue(log.toString(), log.toString().contains(
        "Invalid NDV property in the statistics metadata for column i: 'abc'"));
  }

  private static BlobMetadata ndvBlob(Snapshot snapshot, int fieldId, String ndv) {
    return new GenericBlobMetadata("apache-datasketches-theta-v1",
        snapshot.snapshotId(), snapshot.sequenceNumber(),
        Collections.singletonList(fieldId), Collections.singletonMap("ndv", ndv));
  }
}
