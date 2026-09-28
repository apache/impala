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

#pragma once

#include <cstdint>
#include <limits>

#include "gen-cpp/parquet_types.h"

namespace impala {

/// Accumulates the geospatial statistics (parquet::GeospatialStatistics) of the GEOMETRY
/// values in one column chunk, i.e. in one row group of a Parquet file: the bounding box
/// and the geometry types. Only the six 2D WKB types are understood, see
/// geo::ParseWkbHeader().
///
/// The statistics must cover every value in the column chunk, or a reader pruning on them
/// would drop matching rows. So if a value cannot be bounded, no statistics are written
/// for the whole column chunk. That includes WKB that is malformed and values Impala can
/// store but not bound: the Z/M/ZM variants (st_pointz() writes WKB type 1001) and
/// GEOMETRYCOLLECTION.
class ParquetGeoStats {
 public:
  /// Clears the accumulated statistics, e.g. when a new row group is started.
  void Reset() { *this = ParquetGeoStats(); }

  /// Adds a non-NULL WKB value of 'len' bytes.
  void Update(const uint8_t* wkb, int len);

  /// If there are statistics to write, sets them in 'stats' and returns true.
  bool ToThrift(parquet::GeospatialStatistics* stats) const;

 private:
  /// The bounding box of the non-empty geometries. A dimension that got no value yet has
  /// min > max.
  double min_x_ = std::numeric_limits<double>::max();
  double min_y_ = std::numeric_limits<double>::max();
  double max_x_ = std::numeric_limits<double>::lowest();
  double max_y_ = std::numeric_limits<double>::lowest();

  /// Bitmask of the geometry types (bit 1 << OGCType) seen so far.
  uint8_t types_seen_ = 0;

  /// Set if a value could not be bounded, see the class comment.
  bool unboundable_ = false;
};

} // namespace impala
