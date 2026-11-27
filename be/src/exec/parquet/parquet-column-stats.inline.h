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

#ifndef IMPALA_EXEC_PARQUET_COLUMN_STATS_INLINE_H
#define IMPALA_EXEC_PARQUET_COLUMN_STATS_INLINE_H

#include "exec/parquet/parquet-common.h"
#include "gen-cpp/parquet_types.h"
#include "parquet-column-stats.h"
#include "runtime/string-value.inline.h"
#include "util/bit-util.h"

namespace impala {

inline void ColumnStatsBase::Reset() {
  has_min_max_values_ = false;
  null_count_ = 0;
  nan_count_ = 0;
  ascending_boundary_order_ = true;
  descending_boundary_order_ = true;
}

template <typename T>
inline void ColumnStats<T>::Update(const T& min_value, const T& max_value) {
  if (!has_min_max_values_) {
    has_min_max_values_ = true;
    min_value_ = min_value;
    max_value_ = max_value;
  } else {
    min_value_ = MinMaxTrait<T>::MinValue(min_value_, min_value);
    max_value_ = MinMaxTrait<T>::MaxValue(max_value_, max_value);
  }
}

template <typename T>
inline void ColumnStats<T>::Merge(const ColumnStatsBase& other) {
  DCHECK(dynamic_cast<const ColumnStats<T>*>(&other));
  const ColumnStats<T>* cs = static_cast<const ColumnStats<T>*>(&other);
  if (cs->has_min_max_values_) {
    if (has_min_max_values_) {
      if (ascending_boundary_order_) {
        if (MinMaxTrait<T>::Compare(prev_page_max_value_, cs->max_value_) > 0 ||
            MinMaxTrait<T>::Compare(prev_page_min_value_, cs->min_value_) > 0) {
          ascending_boundary_order_ = false;
        }
      }
      if (descending_boundary_order_) {
        if (MinMaxTrait<T>::Compare(prev_page_max_value_, cs->max_value_) < 0 ||
            MinMaxTrait<T>::Compare(prev_page_min_value_, cs->min_value_) < 0) {
          descending_boundary_order_ = false;
        }
      }
    }
    Update(cs->min_value_, cs->max_value_);
    prev_page_min_value_ = cs->min_value_;
    prev_page_max_value_ = cs->max_value_;
  }
  IncrementNullCount(cs->null_count_);
  nan_count_ += cs->nan_count_;
}

template <typename T>
inline int64_t ColumnStats<T>::BytesNeeded() const {
  int64_t bytes_needed = BytesNeeded(min_value_) + BytesNeeded(max_value_)
      + ParquetPlainEncoder::ByteSize(null_count_);
  if constexpr (std::is_floating_point<T>::value) {
    bytes_needed += ParquetPlainEncoder::ByteSize(nan_count_);
  }
  return bytes_needed;
}

template <typename T>
inline bool ColumnStats<T>::HasMinMaxValuesToWrite() const {
  if (!has_min_max_values_) return false;
  if constexpr (std::is_floating_point<T>::value) {
    return !std::isnan(min_value_) && !std::isnan(max_value_);
  }
  return true;
}

template <typename T>
inline void ColumnStats<T>::EncodeToThrift(parquet::Statistics* out) const {
  if (HasMinMaxValuesToWrite()) {
    T min_value = min_value_;
    T max_value = max_value_;
    if constexpr (std::is_floating_point<T>::value) {
      // The Parquet spec says that any zero minimum should be written as -0.0 and any
      // zero maximum as +0.0, because readers may order -0.0 before +0.0.
      if (min_value == 0) min_value = -0.0;
      if (max_value == 0) max_value = 0.0;
    }
    std::string min_str;
    EncodePlainValue(min_value, BytesNeeded(min_value), &min_str);
    out->__set_min_value(std::move(min_str));
    std::string max_str;
    EncodePlainValue(max_value, BytesNeeded(max_value), &max_str);
    out->__set_max_value(std::move(max_str));
  }
  out->__set_null_count(null_count_);
  if constexpr (std::is_floating_point<T>::value) out->__set_nan_count(nan_count_);
}

template <typename T>
inline void ColumnStats<T>::EncodePlainValue(
    const T& v, int64_t bytes_needed, std::string* out) {
  DCHECK_GT(bytes_needed, 0);
  out->resize(bytes_needed);
  const int64_t bytes_written = ParquetPlainEncoder::Encode(
      v, bytes_needed, reinterpret_cast<uint8_t*>(&(*out)[0]));
  DCHECK_EQ(bytes_needed, bytes_written);
}

template <typename T>
inline bool ColumnStats<T>::DecodePlainValue(const std::string& buffer, void* slot,
    parquet::Type::type parquet_type) {
  T* result = reinterpret_cast<T*>(slot);
  int size = buffer.size();
  const uint8_t* data = reinterpret_cast<const uint8_t*>(buffer.data());
  if (ParquetPlainEncoder::DecodeByParquetType<T>(data, data + size, size, result,
      parquet_type) == -1) {
    return false;
  }
  return true;
}

template <typename T>
inline int64_t ColumnStats<T>::BytesNeeded(const T& v) const {
  return plain_encoded_value_size_ < 0 ? ParquetPlainEncoder::ByteSize<T>(v) :
      plain_encoded_value_size_;
}

/// Plain encoding for Boolean values is not handled by the ParquetPlainEncoder and thus
/// needs special handling here.
template <>
inline void ColumnStats<bool>::EncodePlainValue(
    const bool& v, int64_t bytes_needed, std::string* out) {
  char c = v;
  out->assign(1, c);
}

template <>
inline bool ColumnStats<bool>::DecodePlainValue(const std::string& buffer, void* slot,
    parquet::Type::type parquet_type) {
  bool* result = reinterpret_cast<bool*>(slot);
  DCHECK(buffer.size() == 1);
  *result = (buffer[0] != 0);
  return true;
}

template <>
inline int64_t ColumnStats<bool>::BytesNeeded(const bool& v) const {
  return 1;
}

namespace {
/// Decodes the plain encoded stats value from 'buffer' and writes the result into
/// 'result'. Returns true if decoding was successful, false otherwise. Doesn't perform
/// any validation.
/// Used as a helper function for decoding values that need additional custom validation.
template <typename T, parquet::Type::type ParquetType>
inline bool DecodePlainValueNoValidation(const std::string& buffer, T* result) {
  int size = buffer.size();
  const uint8_t* data = reinterpret_cast<const uint8_t*>(buffer.data());
  return ParquetPlainEncoder::Decode<T, ParquetType>(
      data, data + size, size, result) != -1;
}

}

/// Timestamp values need validation.
template <>
inline bool ColumnStats<TimestampValue>::DecodePlainValue(
    const std::string& buffer, void* slot, parquet::Type::type parquet_type) {
  if (UNLIKELY(parquet_type != parquet::Type::INT96)) {
    DCHECK(false);
    return false;
  }

  TimestampValue* result = reinterpret_cast<TimestampValue*>(slot);
  if (!DecodePlainValueNoValidation<TimestampValue, parquet::Type::INT96>(buffer,
      result)) {
    return false;
  }

  // We don't need to convert the value here, because it is done by the caller.
  // If this function were not static, then it would be possible to store the information
  // needed for timezone conversion in the object and do the conversion here.
  return TimestampValue::IsValidDate(result->date());
}

/// Date values need validation.
template <>
inline bool ColumnStats<DateValue>::DecodePlainValue(
    const std::string& buffer, void* slot, parquet::Type::type parquet_type) {
  DateValue* result = reinterpret_cast<DateValue*>(slot);
  if (!DecodePlainValueNoValidation<DateValue, parquet::Type::INT32>(buffer, result)) {
    return false;
  }

  return result->IsValid();
}

/// parquet::Statistics stores string values directly and does not use plain encoding.
template <>
inline void ColumnStats<StringValue>::EncodePlainValue(
    const StringValue& v, int64_t bytes_needed, std::string* out) {
  out->assign(v.Ptr(), v.Len());
}

template <>
inline bool ColumnStats<StringValue>::DecodePlainValue(
    const std::string& buffer, void* slot, parquet::Type::type parquet_type) {
  StringValue* result = reinterpret_cast<StringValue*>(slot);
  result->Assign(const_cast<char*>(buffer.data()), buffer.size());
  return true;
}

template <>
inline void ColumnStats<StringValue>::Update(
    const StringValue& min_value, const StringValue& max_value) {
  if (!has_min_max_values_) {
    has_min_max_values_ = true;
    min_value_ = min_value;
    min_buffer_.Clear();
    max_value_ = max_value;
    max_buffer_.Clear();
  } else {
    if (min_value < min_value_) {
      min_value_ = min_value;
      min_buffer_.Clear();
    }
    if (max_value > max_value_) {
      max_value_ = max_value;
      max_buffer_.Clear();
    }
  }
}

template <>
inline void ColumnStats<StringValue>::Merge(const ColumnStatsBase& other) {
  DCHECK(dynamic_cast<const ColumnStats<StringValue>*>(&other));
  const ColumnStats<StringValue>* cs = static_cast<
      const ColumnStats<StringValue>*>(&other);
  if (cs->has_min_max_values_) {
    if (has_min_max_values_) {
      // Make sure that we copied the previous page's min/max values
      // to their own buffer.
      if (prev_page_min_value_.Ptr() != nullptr) {
        DCHECK_NE(prev_page_min_value_.Ptr(), cs->min_value_.Ptr());
      }
      if (prev_page_max_value_.Ptr() != nullptr) {
        DCHECK_NE(prev_page_max_value_.Ptr(), cs->max_value_.Ptr());
      }
      if (ascending_boundary_order_) {
        if (prev_page_max_value_ > cs->max_value_ ||
            prev_page_min_value_ > cs->min_value_) {
          ascending_boundary_order_ = false;
        }
      }
      if (descending_boundary_order_) {
        if (prev_page_max_value_ < cs->max_value_ ||
            prev_page_min_value_ < cs->min_value_) {
          descending_boundary_order_ = false;
        }
      }
    }
    Update(cs->min_value_, cs->max_value_);
    prev_page_min_value_ = cs->min_value_;
    prev_page_max_value_ = cs->max_value_;
    prev_page_min_buffer_.Clear();
    prev_page_max_buffer_.Clear();
  }
  IncrementNullCount(cs->null_count_);
}

// StringValues need to be copied at the end of processing a row batch, since the batch
// memory will be released.
template <>
inline Status ColumnStats<StringValue>::MaterializeStringValuesToInternalBuffers() {
  if (min_buffer_.IsEmpty()) RETURN_IF_ERROR(CopyToBuffer(&min_buffer_, &min_value_));
  if (max_buffer_.IsEmpty()) RETURN_IF_ERROR(CopyToBuffer(&max_buffer_, &max_value_));
  if (prev_page_min_buffer_.IsEmpty()) {
    RETURN_IF_ERROR(CopyToBuffer(&prev_page_min_buffer_, &prev_page_min_value_));
  }
  if (prev_page_max_buffer_.IsEmpty()) {
    RETURN_IF_ERROR(CopyToBuffer(&prev_page_max_buffer_, &prev_page_max_value_));
  }
  return Status::OK();
}

template <typename T>
inline void ColumnStats<T>::GetIcebergStats(
    int64_t column_size, int64_t value_count, IcebergColumnStats* out) const {
  DCHECK(out != nullptr);
  out->has_min_max_values = HasMinMaxValuesToWrite();
  out->nan_count = -1;
  if constexpr (std::is_floating_point<T>::value) out->nan_count = nan_count_;
  if (out->has_min_max_values) {
    SerializeIcebergSingleValue(min_value_, &out->min_binary);
    SerializeIcebergSingleValue(max_value_, &out->max_binary);
  }
  out->value_count = value_count;
  out->null_count = null_count_;
  // Column size is not traced by ColumnStats.
  out->column_size = column_size;
}

// Works for bool(TYPE_BOOLEAN), int32_t(TYPE_INT), int64_t(TYPE_BIGINT, TYPE_TIMESTAMP),
// float(TYPE_FLOAT), double(TYPE_DOUBLE), DateValue (TYPE_DATE).
// Serialize values as sizeof(T)-byte little endian.
template <typename T>
inline void ColumnStats<T>::SerializeIcebergSingleValue(const T& v, std::string* out) {
  static_assert(sizeof(T) == 1 || sizeof(T) == 2 || sizeof(T) == 4 || sizeof(T) == 8);
#if __BYTE_ORDER == __LITTLE_ENDIAN
  const char* data = reinterpret_cast<const char*>(&v);
  out->assign(data, sizeof(T));
#else
  char little_endian[sizeof(T)] = {};
  BitUtil::ByteSwap(little_endian, reinterpret_cast<const char*>(&v), sizeof(T));
  out->assign(little_endian, sizeof(T));
#endif
}

// This should never be called.
// With iceberg timestamp values are stored as int64_t with microseconds precision
// (HdfsParquetTableWriter::timestamp_type_ is set to INT64_MICROS).
template <>
inline void ColumnStats<TimestampValue>::SerializeIcebergSingleValue(
    const TimestampValue& v, std::string* out) {
  DCHECK(false);
}

// Serialize StringValue values as UTF-8 bytes (without length).
template <>
inline void ColumnStats<StringValue>::SerializeIcebergSingleValue(
    const StringValue& v, std::string* out) {
  // With iceberg 'v' is UTF-8 encoded (HdfsParquetTableWriter::string_utf8_ is always set
  // to true).
  out->assign(v.Ptr(), v.Len());
}

// Serialize Decimal4Value / Decimal8Value / Decimal16Value: values as unscaled,
// two’s-complement big-endian binary, using the minimum number of bytes for the value.
#define SERIALIZE_ICEBERG_DECIMAL_SINGLE_VALUE(DecimalValue)                            \
template <>                                                                             \
inline void ColumnStats<DecimalValue>::SerializeIcebergSingleValue(                     \
    const DecimalValue& v, std::string* out) {                                          \
  const auto big_endian_val = BitUtil::ToBigEndian(v.value());                          \
  int len;                                                                              \
  const uint8_t* first = BitUtil::TrimSignExtension(big_endian_val, &len);              \
  out->assign(reinterpret_cast<const char*>(first), len);                               \
}

SERIALIZE_ICEBERG_DECIMAL_SINGLE_VALUE(Decimal4Value)
SERIALIZE_ICEBERG_DECIMAL_SINGLE_VALUE(Decimal8Value)
SERIALIZE_ICEBERG_DECIMAL_SINGLE_VALUE(Decimal16Value)

// Serialize UUID values as their 16 raw bytes, which are already big-endian.
template <>
inline void ColumnStats<UuidValue>::SerializeIcebergSingleValue(
    const UuidValue& v, std::string* out) {
  out->assign(reinterpret_cast<const char*>(v.Ptr()), UuidValue::BYTE_SIZE);
}

} // end ns impala
#endif
