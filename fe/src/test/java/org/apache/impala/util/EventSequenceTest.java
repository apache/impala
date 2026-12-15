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

package org.apache.impala.util;

import static org.junit.Assert.assertEquals;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.impala.thrift.TEventSequence;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.junit.Test;

public class EventSequenceTest {
  @Test
  public void testToThriftIsSnapshot() {
    EventSequence seq = new EventSequence("test");
    seq.markEvent("a");
    TEventSequence snapshot = seq.toThrift();
    seq.markEvent("b");
    assertEquals(1, snapshot.getLabels().size());
    assertEquals(1, snapshot.getTimestamps().size());
    assertEquals(2, seq.getNumEvents());
  }

  /**
   * Serializing the result of toThrift() while another thread marks events must not
   * throw ConcurrentModificationException (seen in the catalogd /operations page).
   */
  @Test
  public void testConcurrentMarkAndSerialize() throws Exception {
    final EventSequence seq = new EventSequence("test");
    final AtomicBoolean done = new AtomicBoolean(false);
    final AtomicReference<Throwable> error = new AtomicReference<>();
    Thread writer = new Thread(() -> {
      for (int i = 0; i < 200000 && error.get() == null; ++i) seq.markEvent("e" + i);
      done.set(true);
    });
    writer.start();
    TSerializer serializer = new TSerializer(new TBinaryProtocol.Factory());
    try {
      while (!done.get()) serializer.serialize(seq.toThrift());
    } catch (Throwable t) {
      error.set(t);
    }
    writer.join();
    if (error.get() != null) throw new AssertionError(error.get());
  }
}
