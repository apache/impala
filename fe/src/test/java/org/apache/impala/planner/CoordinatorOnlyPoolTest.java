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

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

import java.io.File;
import java.io.IOException;
import java.net.URISyntaxException;

import org.apache.impala.common.ImpalaException;
import org.apache.impala.service.Frontend.PlanCtx;
import org.apache.impala.testutil.TestUtils;
import org.apache.impala.thrift.TExecRequest;
import org.apache.impala.thrift.TQueryCtx;
import org.apache.impala.thrift.TQueryOptions;
import org.apache.impala.thrift.TRuntimeProfileNode;
import org.apache.impala.util.RequestPoolService;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import com.google.common.io.Files;

/**
 * Plans queries in the request pool 'onlycoords' of fair-scheduler-onlycoords.xml,
 * whose queries run only on coordinators.
 */
public class CoordinatorOnlyPoolTest extends PlannerTestBase {
  private static final String ALLOCATION_FILE = "fair-scheduler-onlycoords.xml";
  private static final String LLAMA_CONFIG_FILE = "llama-site-onlycoords.xml";
  private static final String STMT =
      "select id, count(*) from functional.alltypes group by id";
  private static final String COORD_ONLY_VERDICT =
      "Assign to first group because only coordinators request pool specified";

  private static TemporaryFolder tempFolder_;

  private static File copyToTempFolder(String filename)
      throws IOException, URISyntaxException {
    File copy = tempFolder_.newFile(filename);
    Files.copy(new File(CoordinatorOnlyPoolTest.class.getClassLoader()
        .getResource(filename).toURI()), copy);
    return copy;
  }

  // Not named setUp() so that PlannerTestBase.setUp() still runs first.
  @BeforeClass
  public static void startPoolService() throws Exception {
    tempFolder_ = new TemporaryFolder();
    tempFolder_.create();
    File allocationFile = copyToTempFolder(ALLOCATION_FILE);
    File llamaConfigFile = copyToTempFolder(LLAMA_CONFIG_FILE);
    // Not a test instance, so that the Frontend finds it as the singleton.
    RequestPoolService poolService = RequestPoolService.getInstance(
        allocationFile.getAbsolutePath(), llamaConfigFile.getAbsolutePath(),
        /* isTest */ false);
    poolService.start();
    assertTrue(poolService.getPoolConfig("root.onlycoords").only_coordinators);
  }

  @AfterClass
  public static void stopPoolService() {
    RequestPoolService.getInstance().stop();
    tempFolder_.delete();
  }

  // Plans STMT in the 'onlycoords' pool and checks that the Frontend took its
  // coordinator-only path.
  private TExecRequest plan(TQueryOptions options) throws ImpalaException {
    TQueryCtx queryCtx =
        TestUtils.createQueryContext("functional", System.getProperty("user.name"));
    options.setRequest_pool("onlycoords");
    queryCtx.client_request.setQuery_options(options);
    queryCtx.client_request.setStmt(STMT);
    PlanCtx planCtx = new PlanCtx(queryCtx);
    planCtx.disableDescTblSerialization();
    TExecRequest req = frontend_.createExecRequest(planCtx);
    for (TRuntimeProfileNode node : req.getProfile_children()) {
      if (node.getName().equals("Executor group 1")) {
        assertEquals(COORD_ONLY_VERDICT, node.getInfo_strings().get("Verdict"));
        return req;
      }
    }
    fail("No 'Executor group 1' node in the frontend profile");
    return req;
  }

  @Test
  public void testWithoutProcessingCost() throws ImpalaException {
    plan(defaultQueryOptions());
  }

  @Test
  public void testProcessingCost() throws ImpalaException {
    TQueryOptions options = defaultQueryOptions();
    options.setCompute_processing_cost(true);
    options.setProcessing_cost_min_threads(2);
    TExecRequest req = plan(options);
    // The pool's group set has no executors and so 0 total cores. CPC caps the
    // parallelism at PROCESSING_COST_MIN_THREADS per node.
    assertEquals(2, req.query_exec_request.getMax_parallelism_per_node());
  }
}
