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

package org.apache.impala.planner;

import java.util.Collections;

import org.apache.impala.analysis.TupleId;
import org.apache.impala.planner.ExchangeNode.MemoryEstimateParams;
import org.apache.impala.service.BackendConfig;
import org.apache.impala.thrift.TBackendGflags;
import org.apache.impala.thrift.TQueryOptions;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;

/** Tests exchange memory estimates without requiring catalog or backend services. */
public class ExchangeNodeTest {
  private static final long MIB = 1024 * 1024;

  // Expected totals add the deserialized queue and one serialized batch per sender.
  private static MemoryEstimateParams parameters() {
    MemoryEstimateParams params = new MemoryEstimateParams();
    params.numSenders = 2;
    params.isMerging = true;
    params.inputBytesDivisor = 1;
    params.rowsReachingQueues = -1;
    params.rowBatchSize = 1024;
    params.maxQueueByteSize = 10 * MIB;
    // One tuple with 16 bytes of row data, plus 4 bytes serialized or 8 deserialized.
    params.avgRowSize = 16;
    params.avgSerializedRowSize = 20;
    params.avgDeserializedRowSize = 24;
    return params;
  }

  @Test
  public void testMergingRetainsBufferedBatchesAfterEos() {
    assertEquals(15 * MIB + 2 * 1024 * 20, ExchangeNode.estimateMemory(parameters()));
  }

  @Test
  public void testMergingOneBatchPerSender() {
    MemoryEstimateParams params = parameters();
    params.numSenders = 800;
    params.maxQueueByteSize = 16 * 1024;
    assertEquals(800L * 1024 * (24 + 20), ExchangeNode.estimateMemory(params));
  }

  @Test
  public void testNonMergingSharedQueue() {
    MemoryEstimateParams params = parameters();
    params.isMerging = false;
    params.numSenders = 800;
    assertEquals(10 * MIB + 800L * 1024 * 20, ExchangeNode.estimateMemory(params));
  }

  @Test
  public void testMergingRetainsBudgetShareOrOneBatch() {
    MemoryEstimateParams params = parameters();
    params.numSenders = 4;
    params.avgDeserializedRowSize = 3 * MIB / params.rowBatchSize;
    long queuedBytes = 10 * MIB + 5 * MIB + 10 * MIB / 3 + 3 * MIB;
    assertEquals(queuedBytes + 4L * 1024 * 20, ExchangeNode.estimateMemory(params));
  }

  @Test
  public void testDefaultBatchSize() {
    MemoryEstimateParams params = parameters();
    params.rowBatchSize = PlanNode.getRowBatchSize(new TQueryOptions().setBatch_size(0));
    assertEquals(15 * MIB + 2 * 1024 * 20, ExchangeNode.estimateMemory(params));
  }

  @Test
  public void testUnknownReceiverCount() {
    MemoryEstimateParams params = parameters();
    params.inputBytesDivisor = 0;
    params.rowsReachingQueues = 2000;
    assertEquals(15 * MIB + 2 * 1024 * 20, ExchangeNode.estimateMemory(params));
  }

  @Test
  public void testCardinalityCapsQueues() {
    MemoryEstimateParams params = parameters();
    params.numSenders = 8;
    params.rowsReachingQueues = 1000;
    assertEquals(1000L * 16 + 8 * 1000 * 20, ExchangeNode.estimateMemory(params));
    params.inputBytesDivisor = 2;
    assertEquals(1000L * 16 / 2 + 8 * 1000 * 20, ExchangeNode.estimateMemory(params));
    params.isMerging = false;
    params.inputBytesDivisor = 1;
    assertEquals(1000L * 16 + 8 * 1000 * 20, ExchangeNode.estimateMemory(params));
  }

  @Test
  public void testOneBatchExceedsBudget() {
    MemoryEstimateParams params = parameters();
    params.isMerging = false;
    params.numSenders = 1;
    params.maxQueueByteSize = 1024;
    assertEquals(1024L * (24 + 20), ExchangeNode.estimateMemory(params));
  }

  @Test
  public void testMinimumEstimate() {
    MemoryEstimateParams params = parameters();
    params.numSenders = 1;
    params.rowBatchSize = 1;
    params.maxQueueByteSize = 1024;
    assertEquals(16 * 1024L, ExchangeNode.estimateMemory(params));
  }

  @Test
  public void testZeroCardinality() {
    MemoryEstimateParams params = parameters();
    params.rowsReachingQueues = 0;
    assertEquals(2L * 1024 * 20, ExchangeNode.estimateMemory(params));
  }

  @Test
  public void testLargeKnownInput() {
    MemoryEstimateParams params = parameters();
    params.numSenders = 3;
    params.inputBytesDivisor = 3;
    params.rowsReachingQueues = 6001215;
    params.avgRowSize = 231;
    params.avgSerializedRowSize = 235;
    params.avgDeserializedRowSize = 239;
    long queuedBytes = 10 * MIB + 5 * MIB + 10 * MIB / 3;
    assertEquals(queuedBytes + 3L * 1024 * 235, ExchangeNode.estimateMemory(params));
  }

  @Test
  public void testBatchCapBelowDefaultQueueBudget() {
    MemoryEstimateParams params = parameters();
    params.isMerging = false;
    params.numSenders = 1;
    params.avgDeserializedRowSize = 16 * MIB;
    // The deserialized batch is capped at 8 MiB, below the default 10 MiB budget.
    assertEquals(10 * MIB + 1024 * 20, ExchangeNode.estimateMemory(params));
  }

  @Test
  public void testRowsReachingQueues() {
    // Known input cardinality takes precedence over the receiver's output and limit.
    assertRowsReachingQueues(1000, -1, 100, 1000);
    assertRowsReachingQueues(1000, -1, 1000, 1000);
    assertRowsReachingQueues(1000, 100, 900, 1000);
    assertRowsReachingQueues(0, -1, 0, 0);
    // Unknown input can be bounded by LIMIT plus OFFSET, but not OFFSET alone.
    assertRowsReachingQueues(-1, 100, 900, 1000);
    assertRowsReachingQueues(-1, 1000, 0, 1000);
    assertRowsReachingQueues(-1, -1, 100, -1);
    assertRowsReachingQueues(-1, Long.MAX_VALUE, 1, Long.MAX_VALUE);
  }

  @Test
  public void testOffsetKeepsOneInputBatchPerSender() {
    MemoryEstimateParams params = parameters();
    params.numSenders = 800;
    params.inputBytesDivisor = 0;
    params.maxQueueByteSize = 1024;
    params.rowsReachingQueues = rowsReachingQueues(1000, -1, 900);
    assertEquals(800L * 1000 * (24 + 20), ExchangeNode.estimateMemory(params));
  }

  @Test
  public void testNodeResourceProfile() {
    BackendConfig originalConfig = BackendConfig.INSTANCE;
    try {
      BackendConfig.create(new TBackendGflags()
          .setExchg_node_buffer_size_bytes(64 * 1024), false);
      ExchangeNode exchange = mock(ExchangeNode.class, CALLS_REAL_METHODS);
      PlanNode input = mock(PlanNode.class);
      doReturn(-1L).when(input).getCardinality();
      doReturn(input).when(exchange).getChild(0);
      exchange.unsetLimit();
      doReturn(false).when(exchange).isMergingExchange();
      doReturn(false).when(exchange).isBroadcastExchange();
      doReturn(false).when(exchange).isDirectedExchange();
      doReturn(3).when(exchange).getNumSenders();
      doReturn(1).when(exchange).getNumNodes();
      doReturn(2).when(exchange).getNumReceivers();
      doReturn(16.0f).when(exchange).getAvgRowSize();
      doReturn(Collections.singletonList(TupleId.createGenerator().getNextId()))
          .when(exchange).getTupleIds();

      // One deserialized batch exceeds the budget. Different queue and sender counts
      // make this sensitive to swapping the serialized and deserialized row sizes.
      exchange.computeNodeResourceProfile(new TQueryOptions().setBatch_size(4096));
      assertEquals(4096L * 24 + 3 * 4096 * 20,
          exchange.getNodeResourceProfile().getMemEstimateBytes());
      // Smaller batches fit the budget, so this also checks the configured queue size.
      exchange.computeNodeResourceProfile(new TQueryOptions().setBatch_size(128));
      assertEquals(64 * 1024L + 3 * 128 * 20,
          exchange.getNodeResourceProfile().getMemEstimateBytes());
      assertEquals(0, exchange.getNodeResourceProfile().getMinMemReservationBytes());

      // With two receivers on one host, each gets half of the shuffled input.
      doReturn(1000L).when(input).getCardinality();
      exchange.computeNodeResourceProfile(new TQueryOptions().setBatch_size(4096));
      assertEquals(1000L * 16 / 2 + 3 * 1000 * 20,
          exchange.getNodeResourceProfile().getMemEstimateBytes());

      // Broadcast sends the full input to each receiver.
      doReturn(true).when(exchange).isBroadcastExchange();
      exchange.computeNodeResourceProfile(new TQueryOptions().setBatch_size(4096));
      assertEquals(1000L * 16 + 3 * 1000 * 20,
          exchange.getNodeResourceProfile().getMemEstimateBytes());
    } finally {
      BackendConfig.INSTANCE = originalConfig;
    }
  }

  @Test
  public void testDirectedExchangeResourceProfile() {
    BackendConfig originalConfig = BackendConfig.INSTANCE;
    try {
      BackendConfig.create(new TBackendGflags()
          .setExchg_node_buffer_size_bytes((int) (10 * MIB)), false);
      ExchangeNode exchange = mock(ExchangeNode.class, CALLS_REAL_METHODS);
      PlanNode input = mock(PlanNode.class);
      // The iceberg_lineitem_multiblock plan sends position deletes from one host
      // to two receivers. Its estimate keeps the full input size for each receiver.
      doReturn(2114L).when(input).getCardinality();
      doReturn(input).when(exchange).getChild(0);
      doReturn(false).when(exchange).isMergingExchange();
      doReturn(false).when(exchange).isBroadcastExchange();
      doReturn(true).when(exchange).isDirectedExchange();
      doReturn(1).when(exchange).getNumSenders();
      doReturn(1).when(exchange).getNumNodes();
      doReturn(2).when(exchange).getNumReceivers();
      doReturn(238.0f).when(exchange).getAvgRowSize();
      doReturn(Collections.singletonList(TupleId.createGenerator().getNextId()))
          .when(exchange).getTupleIds();

      exchange.computeNodeResourceProfile(new TQueryOptions().setBatch_size(1024));
      assertEquals(2114L * 238 + 1024L * 242,
          exchange.getNodeResourceProfile().getMemEstimateBytes());
    } finally {
      BackendConfig.INSTANCE = originalConfig;
    }
  }

  private static void assertRowsReachingQueues(
      long inputCardinality, long limit, long offset, long expected) {
    assertEquals(expected, rowsReachingQueues(inputCardinality, limit, offset));
  }

  private static long rowsReachingQueues(long inputCardinality, long limit, long offset) {
    ExchangeNode exchange = mock(ExchangeNode.class, CALLS_REAL_METHODS);
    PlanNode input = mock(PlanNode.class);
    doReturn(inputCardinality).when(input).getCardinality();
    doReturn(input).when(exchange).getChild(0);
    // A filtered receiver output must not replace the input estimate.
    doReturn(0L).when(exchange).getCardinality();
    exchange.setMergeInfo(mock(SortNode.class), offset);
    exchange.unsetLimit();
    exchange.setLimit(limit);
    return exchange.getRowsReachingQueues();
  }
}
