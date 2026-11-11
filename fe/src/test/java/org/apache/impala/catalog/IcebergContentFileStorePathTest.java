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
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.nio.ByteBuffer;
import java.util.Collections;

import com.google.flatbuffers.FlatBufferBuilder;
import org.apache.hadoop.fs.Path;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.DataFiles;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.impala.catalog.iceberg.GroupedContentFiles;
import org.apache.impala.fb.FbFileDesc;
import org.apache.impala.fb.FbFileMetadata;
import org.apache.impala.fb.FbIcebergDataFileFormat;
import org.apache.impala.fb.FbIcebergMetadata;
import org.apache.impala.util.IcebergUtil;
import org.junit.Test;

/** Descriptor lookup must not depend on a writer qualifying the HDFS authority. */
public class IcebergContentFileStorePathTest {
  private static final String RELATIVE_FILE = "data/one.parquet";

  private static IcebergFileDescriptor descriptor() {
    FlatBufferBuilder desc = new FlatBufferBuilder();
    int relative = desc.createString(RELATIVE_FILE);
    FbFileDesc.startFbFileDesc(desc);
    FbFileDesc.addRelativePath(desc, relative);
    FbFileDesc.addLength(desc, 1);
    desc.finish(FbFileDesc.endFbFileDesc(desc));

    FlatBufferBuilder metadata = new FlatBufferBuilder();
    FbIcebergMetadata.startFbIcebergMetadata(metadata);
    FbIcebergMetadata.addFileFormat(metadata, FbIcebergDataFileFormat.PARQUET);
    int iceberg = FbIcebergMetadata.endFbIcebergMetadata(metadata);
    metadata.finish(FbFileMetadata.createFbFileMetadata(metadata, iceberg));
    return new IcebergFileDescriptor(
        FbFileDesc.getRootAsFbFileDesc(ByteBuffer.wrap(desc.sizedByteArray())),
        FbFileMetadata.getRootAsFbFileMetadata(
            ByteBuffer.wrap(metadata.sizedByteArray())));
  }

  private static void verifyLookup(String location, String contentPath,
      boolean incremental) {
    org.apache.iceberg.Table table = mock(org.apache.iceberg.Table.class);
    when(table.location()).thenReturn(location);
    when(table.properties()).thenReturn(Collections.emptyMap());
    DataFile dataFile = DataFiles.builder(PartitionSpec.unpartitioned())
        .withPath(contentPath).withFormat(FileFormat.PARQUET)
        .withRecordCount(1).withFileSizeInBytes(1).build();
    GroupedContentFiles files = new GroupedContentFiles();
    files.dataFilesWithoutDeletes.add(dataFile);
    IcebergFileDescriptor fd = descriptor();
    IcebergContentFileStore store;
    if (incremental) {
      store = new IcebergContentFileStore(table, Collections.emptyList(),
          new GroupedContentFiles(), Collections.emptyMap());
      store.mergeWithNewFiles(files, Collections.singletonList(fd),
          Collections.emptyMap(), table);
    } else {
      store = new IcebergContentFileStore(table, Collections.singletonList(fd),
          files, Collections.emptyMap());
    }
    assertFalse("An authority difference must not make a loaded file unavailable",
        store.hasMissingFile());
    assertFalse("Files under the table data directory must not be marked imported",
        store.hasImportedDataFiles());
    assertEquals(1, store.getNumFiles());
    assertTrue(store.hasParquet());
    IcebergFileDescriptor loaded =
        store.getDataFileDescriptor(IcebergUtil.getFilePathHash(dataFile));
    assertNotNull(loaded);
    assertEquals(RELATIVE_FILE, loaded.getRelativePath());
  }

  @Test
  public void fullLoadWithSchemeOnlyLocation() {
    verifyLookup(new Path("hdfs:///warehouse/demo").toString(),
        "hdfs://ns.example/warehouse/demo/" + RELATIVE_FILE, false);
  }

  @Test
  public void incrementalAppendWithSchemeOnlyLocation() {
    verifyLookup(new Path("hdfs:///warehouse/demo").toString(),
        "hdfs://ns.example/warehouse/demo/" + RELATIVE_FILE, true);
  }

  @Test
  public void fullLoadWithQualifiedLocation() {
    verifyLookup("hdfs://ns.example/warehouse/demo",
        "hdfs://ns.example/warehouse/demo/" + RELATIVE_FILE, false);
  }

  @Test
  public void fullLoadWithAbsoluteLocation() {
    verifyLookup("/warehouse/demo", "/warehouse/demo/" + RELATIVE_FILE, false);
  }
}
