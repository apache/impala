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

#include "runtime/query-state.h"

#include "common/status-serialization.h"
#include "gen-cpp/RuntimeProfile_types.h"
#include "gen-cpp/control_service.pb.h"
#include "runtime/runtime-state.h"
#include "runtime/test-env.h"
#include "testutil/gtest-util.h"
#include "util/counting-barrier.h"

#include "common/names.h"

namespace impala {

class QueryStateTest : public testing::Test {
 protected:
  void SetUp() override {
    env_.reset(new TestEnv);
    ASSERT_OK(env_->Init());
    RuntimeState* state;
    ASSERT_OK(env_->CreateQueryState(0, nullptr, &state));
    query_ = state->query_state();
    ResetExecutionBarrier(2);
    // Exercise state transitions without sending reports to a coordinator.
    query_->is_coord_active_.Store(false);
    first_.hi = second_.hi = 1;
    first_.lo = 1;
    second_.lo = 2;
  }

  void TearDown() override {
    query_ = nullptr;
    env_.reset();
  }

  void ResetExecutionBarrier(int count) {
    query_->instances_finished_barrier_.reset(new CountingBarrier(count));
  }
  void Prepare() { query_->DonePreparing(); }
  void AdvanceState() { query_->UpdateBackendExecState(); }
  void StartExecution() {
    Prepare();
    AdvanceState();
  }
  bool Finished() { return query_->WaitForFinishOrTimeout(1); }
  bool Terminal() { return query_->IsTerminalState(); }

  // The completion protocol used by FragmentInstanceState::Exec(), after Close().
  void CompleteInstance(const Status& status, const TUniqueId& id) {
    if (!status.ok() && query_->ErrorDuringExecute(status, id)) {
      query_->DoneRemainingExecuting();
    } else {
      query_->DoneExecuting();
    }
  }

  Status ReportStatus() {
    ReportExecStatusRequestPB report;
    TRuntimeProfileForest profiles;
    query_->ConstructReport(false, &report, &profiles);
    return StatusFromProto(report.overall_status());
  }

  unique_ptr<TestEnv> env_;
  QueryState* query_ = nullptr;
  TUniqueId first_;
  TUniqueId second_;
};

TEST_F(QueryStateTest, QueryCancellationWaitsForEveryInstance) {
  StartExecution();
  query_->Cancel();
  CompleteInstance(Status::CANCELLED, first_);
  // A periodic report between the two Close() calls must not tell the coordinator
  // that the backend is done. The remaining instance still owns its final profile.
  EXPECT_FALSE(Finished());
  EXPECT_TRUE(ReportStatus().ok());
  EXPECT_FALSE(Terminal());

  CompleteInstance(Status::CANCELLED, second_);
  ASSERT_TRUE(Finished());
  AdvanceState();
  EXPECT_TRUE(Terminal());
  EXPECT_TRUE(ReportStatus().IsCancelled());
}

TEST_F(QueryStateTest, CancellationBeforeOpenWaitsForExecution) {
  Prepare();
  query_->Cancel();
  AdvanceState();
  EXPECT_FALSE(Terminal());
  CompleteInstance(Status::CANCELLED, first_);
  EXPECT_FALSE(Finished());
  EXPECT_TRUE(ReportStatus().ok());
  CompleteInstance(Status::OK(), second_);
  ASSERT_TRUE(Finished());
  AdvanceState();
  EXPECT_TRUE(ReportStatus().IsCancelled());
}

TEST_F(QueryStateTest, ExecutionErrorReportsPromptly) {
  StartExecution();
  Status error = Status::Expected("execution failed");
  CompleteInstance(error, first_);
  EXPECT_TRUE(Finished());
  EXPECT_EQ(error.GetDetail(), ReportStatus().GetDetail());
  AdvanceState();
  EXPECT_TRUE(Terminal());
  EXPECT_FALSE(ReportStatus().IsCancelled());
  CompleteInstance(Status::CANCELLED, second_);
}

TEST_F(QueryStateTest, ExecutionErrorAfterCancellationReportsPromptly) {
  ResetExecutionBarrier(3);
  StartExecution();
  query_->Cancel();
  CompleteInstance(Status::CANCELLED, first_);
  EXPECT_FALSE(Finished());
  Status error = Status::Expected("execution failed during cancellation");
  CompleteInstance(error, second_);
  EXPECT_TRUE(Finished());
  EXPECT_EQ(error.GetDetail(), ReportStatus().GetDetail());
  AdvanceState();
  EXPECT_TRUE(Terminal());
  EXPECT_FALSE(ReportStatus().IsCancelled());
  // The error must unblock the backend before the third instance closes.
  query_->DoneExecuting();
}

TEST_F(QueryStateTest, UnexpectedInstanceCancellationReportsPromptly) {
  StartExecution();
  ASSERT_FALSE(query_->IsCancelled());
  CompleteInstance(Status::CANCELLED, first_);
  EXPECT_TRUE(Finished());
  EXPECT_TRUE(ReportStatus().IsCancelled());
  AdvanceState();
  EXPECT_TRUE(Terminal());
  CompleteInstance(Status::OK(), second_);
}

TEST_F(QueryStateTest, NormalCompletionWaitsForEveryInstance) {
  StartExecution();
  CompleteInstance(Status::OK(), first_);
  EXPECT_FALSE(Finished());
  EXPECT_TRUE(ReportStatus().ok());
  CompleteInstance(Status::OK(), second_);
  ASSERT_TRUE(Finished());
  AdvanceState();
  EXPECT_TRUE(Terminal());
  EXPECT_TRUE(ReportStatus().ok());
}

TEST_F(QueryStateTest, PrepareErrorReportsPromptly) {
  Status error = Status::Expected("prepare failed");
  query_->ErrorDuringPrepare(error, first_);
  AdvanceState();
  EXPECT_TRUE(Terminal());
  EXPECT_EQ(error.GetDetail(), ReportStatus().GetDetail());
}

} // namespace impala
