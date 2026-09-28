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

#include <cstring>
#include <limits>
#include <memory>
#include <vector>

#include "exec/parquet/parquet-geo-stats.h"
#include "exprs/geo/wkb-format.h"
#include "exprs/geo/wkb-serialization.h"
#include "gen-cpp/parquet_types.h"
#include "runtime/mem-pool.h"
#include "runtime/mem-tracker.h"
#include "testutil/gtest-util.h"
#include "udf/udf-test-harness.h"

#include "common/names.h"

namespace impala {

using geo::linestring2d;
using geo::multi_linestring2d;
using geo::multi_polygon2d;
using geo::multipoint2d;
using geo::point2d;
using geo::polygon2d;
using impala_udf::FunctionContext;
using impala_udf::StringVal;

namespace {

const double NaN = std::numeric_limits<double>::quiet_NaN();

} // namespace

class ParquetGeoStatsTest : public testing::Test {
 protected:
  void SetUp() override {
    FunctionContext::TypeDesc no_type;
    ctx_.reset(impala_udf::UdfTestHarness::CreateTestContext(no_type, {}, nullptr,
        &mem_pool_));
  }

  void TearDown() override {
    impala_udf::UdfTestHarness::CloseContext(ctx_.get());
    mem_pool_.FreeAll();
  }

  FunctionContext* ctx() { return ctx_.get(); }

  // Adds the WKB serialization of a geometry to 'stats_'.
  void Add(const point2d& point) { Add(geo::WriteWkbPoint(ctx(), point)); }
  void Add(const linestring2d& ls) { Add(geo::WriteWkbLineString(ctx(), ls)); }
  void Add(const polygon2d& poly) { Add(geo::WriteWkbPolygon(ctx(), poly)); }
  void Add(const multipoint2d& mp) { Add(geo::WriteWkbMultiPoint(ctx(), mp)); }
  void Add(const multi_linestring2d& mls) {
    Add(geo::WriteWkbMultiLineString(ctx(), mls));
  }
  void Add(const multi_polygon2d& mpoly) {
    Add(geo::WriteWkbMultiPolygon(ctx(), mpoly));
  }
  void Add(const StringVal& wkb) { stats_.Update(wkb.ptr, wkb.len); }

  void ExpectBBox(const parquet::GeospatialStatistics& out, double xmin, double xmax,
      double ymin, double ymax) {
    ASSERT_TRUE(out.__isset.bbox);
    EXPECT_EQ(xmin, out.bbox.xmin);
    EXPECT_EQ(xmax, out.bbox.xmax);
    EXPECT_EQ(ymin, out.bbox.ymin);
    EXPECT_EQ(ymax, out.bbox.ymax);
  }

  ParquetGeoStats stats_;

 private:
  MemTracker mem_tracker_;
  MemPool mem_pool_{&mem_tracker_};
  unique_ptr<FunctionContext> ctx_;
};

TEST_F(ParquetGeoStatsTest, NoValues) {
  parquet::GeospatialStatistics out;
  EXPECT_FALSE(stats_.ToThrift(&out));
}

TEST_F(ParquetGeoStatsTest, BBoxAndTypes) {
  Add(point2d(1, 2));
  Add(point2d(5, 8));
  Add(linestring2d{{0, 0}, {10, 10}});
  parquet::GeospatialStatistics out;
  ASSERT_TRUE(stats_.ToThrift(&out));
  ExpectBBox(out, 0, 10, 0, 10);
  EXPECT_EQ(vector<int32_t>({1, 2}), out.geospatial_types);
}

// The type codes are unique and ascending, whatever the order of the values.
TEST_F(ParquetGeoStatsTest, TypesSortedAndUnique) {
  polygon2d poly;
  poly.outer() = {{0, 0}, {0, 1}, {1, 1}, {0, 0}};
  Add(multi_polygon2d{poly});
  Add(poly);
  Add(point2d(1, 1));
  Add(multipoint2d{{1, 1}});
  Add(linestring2d{{0, 0}, {1, 1}});
  Add(point2d(2, 2));
  parquet::GeospatialStatistics out;
  ASSERT_TRUE(stats_.ToThrift(&out));
  EXPECT_EQ(vector<int32_t>({1, 2, 3, 4, 6}), out.geospatial_types);

  Add(multi_linestring2d{{{0, 0}, {1, 1}}});
  ASSERT_TRUE(stats_.ToThrift(&out));
  EXPECT_EQ(vector<int32_t>({1, 2, 3, 4, 5, 6}), out.geospatial_types);
}

// The multi geometries are bounded by all of their parts, not only by the first one.
TEST_F(ParquetGeoStatsTest, MultiGeometries) {
  parquet::GeospatialStatistics out;
  Add(multipoint2d{{1, 2}, {-3, 4}, {5, -6}});
  ASSERT_TRUE(stats_.ToThrift(&out));
  ExpectBBox(out, -3, 5, -6, 4);
  EXPECT_EQ(vector<int32_t>({4}), out.geospatial_types);

  stats_.Reset();
  Add(multi_linestring2d{{{0, 0}, {1, 1}}, {{-2, 3}, {4, -5}}});
  ASSERT_TRUE(stats_.ToThrift(&out));
  ExpectBBox(out, -2, 4, -5, 3);
  EXPECT_EQ(vector<int32_t>({5}), out.geospatial_types);

  // The second polygon has a hole, which is inside its outer ring and does not change
  // the box.
  stats_.Reset();
  polygon2d poly1;
  poly1.outer() = {{0, 0}, {0, 1}, {1, 1}, {0, 0}};
  polygon2d poly2;
  poly2.outer() = {{10, 10}, {10, 20}, {20, 20}, {20, 10}, {10, 10}};
  poly2.inners().push_back({{12, 12}, {18, 12}, {18, 18}, {12, 18}, {12, 12}});
  Add(multi_polygon2d{poly1, poly2});
  ASSERT_TRUE(stats_.ToThrift(&out));
  ExpectBBox(out, 0, 20, 0, 20);
  EXPECT_EQ(vector<int32_t>({6}), out.geospatial_types);
}

// Empty geometries have no extent, so they neither widen the box nor suppress it, but
// their type is recorded.
TEST_F(ParquetGeoStatsTest, EmptyGeometries) {
  Add(point2d(NaN, NaN));  // POINT EMPTY
  Add(linestring2d());     // LINESTRING EMPTY
  parquet::GeospatialStatistics out;
  ASSERT_TRUE(stats_.ToThrift(&out));
  EXPECT_FALSE(out.__isset.bbox);
  EXPECT_EQ(vector<int32_t>({1, 2}), out.geospatial_types);

  Add(point2d(3, 4));
  parquet::GeospatialStatistics out2;
  ASSERT_TRUE(stats_.ToThrift(&out2));
  ExpectBBox(out2, 3, 3, 4, 4);
}

// NaN is skipped per dimension: POINT (1 NaN) contributes to X but not to Y, and the box
// is only written if both X and Y got a value.
TEST_F(ParquetGeoStatsTest, HalfNaN) {
  Add(point2d(1, NaN));
  Add(point2d(5, 5));
  parquet::GeospatialStatistics out;
  ASSERT_TRUE(stats_.ToThrift(&out));
  ExpectBBox(out, 1, 5, 5, 5);

  // X and Y get their values from different geometries.
  stats_.Reset();
  Add(point2d(1, NaN));
  Add(point2d(NaN, 2));
  parquet::GeospatialStatistics out2;
  ASSERT_TRUE(stats_.ToThrift(&out2));
  ExpectBBox(out2, 1, 1, 2, 2);

  // Y has no value at all, so there is no box.
  stats_.Reset();
  Add(point2d(1, NaN));
  Add(point2d(3, NaN));
  parquet::GeospatialStatistics out3;
  ASSERT_TRUE(stats_.ToThrift(&out3));
  EXPECT_FALSE(out3.__isset.bbox);
  EXPECT_EQ(vector<int32_t>({1}), out3.geospatial_types);

  // A NaN vertex inside a geometry only skips that dimension of that vertex.
  stats_.Reset();
  Add(linestring2d{{0, 0}, {NaN, 3}, {2, 2}});
  parquet::GeospatialStatistics out4;
  ASSERT_TRUE(stats_.ToThrift(&out4));
  ExpectBBox(out4, 0, 2, 0, 3);
}

// A value that cannot be bounded suppresses all the statistics of the row group, even
// the ones that were collected before it, and it cannot be undone by later values.
TEST_F(ParquetGeoStatsTest, Unboundable) {
  // ST_PointZ() writes WKB type 1001. Only the 2D types are understood, so changing the
  // type of a 2D point is enough for a test.
  StringVal point_z = geo::WriteWkbPoint(ctx(), point2d(500, 500));
  uint32_t wkb_type_z = 1001;
  memcpy(point_z.ptr + geo::WKB_TYPE_OFFSET, &wkb_type_z, sizeof(wkb_type_z));

  Add(point2d(0, 0));
  Add(point_z);
  Add(point2d(1, 1));
  parquet::GeospatialStatistics out;
  EXPECT_FALSE(stats_.ToThrift(&out));
  EXPECT_FALSE(out.__isset.bbox);
  EXPECT_FALSE(out.__isset.geospatial_types);

  // Reset starts a new row group.
  stats_.Reset();
  Add(point2d(1, 1));
  ASSERT_TRUE(stats_.ToThrift(&out));
  ExpectBBox(out, 1, 1, 1, 1);
}

TEST_F(ParquetGeoStatsTest, Malformed) {
  parquet::GeospatialStatistics out;

  // A linestring that is one byte short of its last point.
  StringVal ls = geo::WriteWkbLineString(ctx(), linestring2d{{0, 0}, {1, 1}});
  Add(point2d(0, 0));
  stats_.Update(ls.ptr, ls.len - 1);
  EXPECT_FALSE(stats_.ToThrift(&out));

  // Too short to hold a WKB header.
  stats_.Reset();
  Add(point2d(0, 0));
  stats_.Update(ls.ptr, 3);
  EXPECT_FALSE(stats_.ToThrift(&out));
}

} // namespace impala
