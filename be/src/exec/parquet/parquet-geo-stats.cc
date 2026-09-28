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

#include "exec/parquet/parquet-geo-stats.h"

#include <algorithm>
#include <vector>

#include "exprs/geo/wkb-format.h"
#include "exprs/geo/wkb-serialization.h"

#include "common/names.h"

namespace impala {

void ParquetGeoStats::Update(const uint8_t* wkb, int len) {
  // Once a value could not be bounded there is nothing left to accumulate.
  if (unboundable_) return;
  geo::OGCType ogc_type;
  bool swap;
  if (!geo::ParseWkbHeader(wkb, len, &ogc_type, &swap)) {
    // ParseWkbHeader() accepts only the six 2D WKB types, see the class comment.
    unboundable_ = true;
    return;
  }
  geo::BBoxStatus status;
  geo::box2d bbox = geo::ComputeWkbBBox(wkb, len, ogc_type, swap, &status);
  if (status == geo::BBoxStatus::MALFORMED) {
    unboundable_ = true;
    return;
  }
  types_seen_ |= 1 << ogc_type;
  // EMPTY is merged too. NaN coordinates are skipped per dimension, so e.g.
  // POINT (1 NaN) is EMPTY but still contributes to X, as the Parquet spec requires.
  // Arrow's parquet-cpp does the same. Impala's geospatial functions never produce such
  // half-NaN values, they can only come from data written by other engines. A dimension
  // without values is left at its sentinel (min > max), which the comparisons below never
  // pick, so a fully empty geometry changes nothing.
  min_x_ = std::min(min_x_, bbox.min_corner().x());
  min_y_ = std::min(min_y_, bbox.min_corner().y());
  max_x_ = std::max(max_x_, bbox.max_corner().x());
  max_y_ = std::max(max_y_, bbox.max_corner().y());
}

bool ParquetGeoStats::ToThrift(parquet::GeospatialStatistics* stats) const {
  if (unboundable_) return false;
  // The Parquet spec omits a dimension that has only NaN values, and the whole box if X
  // or Y is omitted.
  if (min_x_ <= max_x_ && min_y_ <= max_y_) {
    parquet::BoundingBox bbox;
    bbox.__set_xmin(min_x_);
    bbox.__set_xmax(max_x_);
    bbox.__set_ymin(min_y_);
    bbox.__set_ymax(max_y_);
    stats->__set_bbox(bbox);
  }
  // The type codes must be unique and in ascending order. Empty geometries count too, so
  // e.g. a row group with only POINT EMPTY values gets [1] and no box.
  vector<int32_t> types;
  for (int t = geo::ST_POINT; t <= geo::ST_MULTIPOLYGON; ++t) {
    if (types_seen_ & (1 << t)) {
      types.push_back(geo::OgcTypeToWkbType(static_cast<geo::OGCType>(t)));
    }
  }
  if (!types.empty()) stats->__set_geospatial_types(types);
  return stats->__isset.bbox || stats->__isset.geospatial_types;
}

} // namespace impala
