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

#include "common/logging.h"

#include <boost/algorithm/string/predicate.hpp>
#include <glog/logging.h>

#include "kudu/util/logging_test_util.h"
#include "testutil/gtest-util.h"

using boost::algorithm::ends_with;

namespace impala {

TEST(LoggingTest, NotSplit) {
  kudu::StringVectorSink sink;
  {
    kudu::ScopedRegisterSink registration(&sink);
    SplitLongLogMessage("Test message");
  }

  ASSERT_EQ(1, sink.logged_msgs().size());
  EXPECT_NE(std::string::npos, sink.logged_msgs().at(0).rfind("] \nTest message"))
      << "actual log message: " << sink.logged_msgs().at(0);
}

TEST(LoggingTest, Split) {
  // Asserts log lines larger than MAX_CHUNK_SIZE are split at newlines.
  const size_t MAX_CHUNK_SIZE = google::LogMessage::kMaxLogMessageLen * 0.95;
  std::string log_msg = "";

  for (size_t i = 0; i < MAX_CHUNK_SIZE * 3 + 500; ++i) {
    log_msg += (char)('a' + i % 26);
  }

  kudu::StringVectorSink sink;
  {
    kudu::ScopedRegisterSink registration(&sink);
    SplitLongLogMessage(log_msg);
  }

  ASSERT_EQ(4, sink.logged_msgs().size());
  for (int i = 0; i < 3; ++i) {
    EXPECT_NE(std::string::npos, sink.logged_msgs().at(i).rfind("] \n"
        + log_msg.substr(i * MAX_CHUNK_SIZE, MAX_CHUNK_SIZE)))
        << "failure at chunk " << i;
  }

  EXPECT_NE(std::string::npos, sink.logged_msgs().at(3).rfind("] \n"
      + log_msg.substr(3 * MAX_CHUNK_SIZE)))
      << "failure at chunk 3";
}

TEST(LoggingTest, SplitWithNewlines) {
  // Asserts log lines smaller than MAX_CHUNK_SIZE are not split across log messages even
  // if they contain newlines.
  const size_t MAX_CHUNK_SIZE = google::LogMessage::kMaxLogMessageLen * 0.95;
  std::string log_msg = "";

  for (size_t i = 0; i < MAX_CHUNK_SIZE - 3; ++i) {
    log_msg += (char)('a' + i % 26);
  }

  log_msg += "01\n23456789";

  kudu::StringVectorSink sink;
  {
    kudu::ScopedRegisterSink registration(&sink);
    SplitLongLogMessage(log_msg);
  }

  ASSERT_EQ(2, sink.logged_msgs().size());

  EXPECT_TRUE(ends_with(sink.logged_msgs().at(0), "01"))
      << "End of Actual Log Message: '"
      << sink.logged_msgs().at(0).substr(MAX_CHUNK_SIZE) << "'";
  EXPECT_TRUE(ends_with(sink.logged_msgs().at(1), "23456789"))
      << "Actual Log Message: '" << sink.logged_msgs().at(1) << "'";
}

TEST(LoggingTest, NoSplitWithNewlines) {
  std::string log_msg = "foo\nbar";

  kudu::StringVectorSink sink;
  {
    kudu::ScopedRegisterSink registration(&sink);
    SplitLongLogMessage(log_msg);
  }

  ASSERT_EQ(1, sink.logged_msgs().size());
  EXPECT_TRUE(ends_with(sink.logged_msgs().at(0), "foo\nbar"))
      << "Actual Log Message: '" << sink.logged_msgs().at(0) << "'";
}

} // namespace impala
