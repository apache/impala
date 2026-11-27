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

import org.apache.impala.analysis.FunctionName;
import org.junit.Test;

import com.google.common.collect.Lists;

public class TypeTest {
  @Test
  public void testToString() {
    // IMPALA-15901: the non-scalar types print their SQL names, like the scalar types.
    assertEquals("INT", Type.INT.toString());
    assertEquals("VARIANT", Type.VARIANT.toString());
    assertEquals("ARRAY<INT>", new ArrayType(Type.INT).toString());
    assertEquals("MAP<STRING,VARIANT>",
        new MapType(Type.STRING, Type.VARIANT).toString());
    assertEquals("STRUCT<a:INT,b:VARIANT>", new StructType(Lists.newArrayList(
        new StructField("a", Type.INT), new StructField("b", Type.VARIANT))).toString());
    // Function signatures, e.g. in SHOW FUNCTIONS, are built from toString().
    ScalarFunction fn = new ScalarFunction(new FunctionName("f"),
        Lists.newArrayList(Type.VARIANT, Type.STRING), Type.VARIANT, false);
    assertEquals("f(VARIANT, STRING)", fn.signatureString());
  }
}
