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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.junit.Test;
import org.mockito.Mockito;

public class FileDescriptorTest {

  private static FileDescriptor absoluteFd(String absPath) {
    FileStatus status = Mockito.mock(FileStatus.class);
    Mockito.when(status.getPath()).thenReturn(new Path(absPath));
    return FileDescriptor.createWithNoBlocks(status, null, absPath);
  }

  @Test
  public void testByteBufferCompareToUsesAbsolutePath() {
    String a = "s3a://bucket/elsewhere/t/data/a.parquet";
    String b = "s3a://bucket/elsewhere/t/data/b.parquet";
    String c = "s3a://bucket/elsewhere/t/data/c.parquet";
    List<FileDescriptor> fds = new ArrayList<>(
        Arrays.asList(absoluteFd(c), absoluteFd(a), absoluteFd(b)));
    fds.sort(FileDescriptor::byteBufferCompareTo);
    assertEquals(Arrays.asList(a, b, c),
        fds.stream().map(FileDescriptor::getPath).collect(Collectors.toList()));
  }
}
