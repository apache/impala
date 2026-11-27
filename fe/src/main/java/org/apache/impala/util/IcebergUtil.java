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

import com.google.common.base.Preconditions;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Maps;
import com.google.common.primitives.Doubles;
import com.google.common.primitives.Ints;
import com.google.common.primitives.Longs;
import com.google.flatbuffers.FlatBufferBuilder;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import javax.annotation.Nullable;

import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.ContentFile;
import org.apache.iceberg.DataOperations;
import org.apache.iceberg.DeleteFile;
import org.apache.iceberg.FileContent;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.IncrementalAppendScan;
import org.apache.iceberg.ManifestFile;
import org.apache.iceberg.ManifestFiles;
import org.apache.iceberg.ManifestReader;
import org.apache.iceberg.PartitionField;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.StructLike;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.expressions.Literal;
import org.apache.iceberg.expressions.Term;
import org.apache.iceberg.hadoop.HadoopFileIO;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.metrics.MetricsReporter;
import org.apache.iceberg.transforms.PartitionSpecVisitor;
import org.apache.iceberg.transforms.Transforms;
import org.apache.iceberg.types.Conversions;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.apache.impala.analysis.Analyzer;
import org.apache.impala.analysis.ArithmeticExpr;
import org.apache.impala.analysis.Expr;
import org.apache.impala.analysis.FunctionCallExpr;
import org.apache.impala.analysis.FunctionName;
import org.apache.impala.analysis.FunctionParams;
import org.apache.impala.analysis.IcebergPartitionExpressionRewriter;
import org.apache.impala.analysis.IcebergPartitionField;
import org.apache.impala.analysis.IcebergPartitionSpec;
import org.apache.impala.analysis.IcebergPartitionTransform;
import org.apache.impala.analysis.LiteralExpr;
import org.apache.impala.analysis.NullLiteral;
import org.apache.impala.analysis.NumericLiteral;
import org.apache.impala.analysis.Path;
import org.apache.impala.analysis.SlotRef;
import org.apache.impala.analysis.StatementBase;
import org.apache.impala.analysis.StringLiteral;
import org.apache.impala.analysis.TableRef;
import org.apache.impala.analysis.TimeTravelSpec;
import org.apache.impala.analysis.TimeTravelSpec.Kind;
import org.apache.impala.catalog.BuiltinsDb;
import org.apache.impala.catalog.Catalog;
import org.apache.impala.catalog.Column;
import org.apache.impala.catalog.FeFsTable;
import org.apache.impala.catalog.FeIcebergTable;
import org.apache.impala.catalog.HdfsFileFormat;
import org.apache.impala.catalog.IcebergColumn;
import org.apache.impala.catalog.IcebergFileDescriptor;
import org.apache.impala.catalog.IcebergTable;
import org.apache.impala.catalog.IcebergTableLoadingException;
import org.apache.impala.catalog.TableLoadingException;
import org.apache.impala.catalog.iceberg.GroupedContentFiles;
import org.apache.impala.catalog.iceberg.IcebergCatalog;
import org.apache.impala.catalog.iceberg.IcebergCatalogUtil;
import org.apache.impala.catalog.iceberg.IcebergHadoopCatalog;
import org.apache.impala.catalog.iceberg.IcebergHadoopTables;
import org.apache.impala.catalog.iceberg.IcebergHiveCatalog;
import org.apache.impala.common.AnalysisException;
import org.apache.impala.common.FileSystemUtil;
import org.apache.impala.common.IcebergPartitionPredicateConverter;
import org.apache.impala.common.IcebergPredicateConverter;
import org.apache.impala.common.ImpalaRuntimeException;
import org.apache.impala.common.Pair;
import org.apache.impala.fb.FbFileMetadata;
import org.apache.impala.fb.FbSplitFileMetadata;
import org.apache.impala.fb.FbIcebergDataFile;
import org.apache.impala.fb.FbIcebergPartitionField;
import org.apache.impala.fb.FbIcebergDataFileFormat;
import org.apache.impala.fb.FbIcebergDeletionVector;
import org.apache.impala.fb.FbIcebergMetadata;
import org.apache.impala.fb.FbIcebergSplitMetadata;
import org.apache.impala.fb.FbIcebergPartition;
import org.apache.impala.fb.FbIcebergPartitionTransformValue;
import org.apache.impala.fb.FbIcebergTransformType;
import org.apache.impala.thrift.TCompressionCodec;
import org.apache.impala.thrift.THdfsCompression;
import org.apache.impala.thrift.THdfsFileFormat;
import org.apache.impala.thrift.TIcebergCatalog;
import org.apache.impala.thrift.TIcebergDeletionVector;
import org.apache.impala.thrift.TIcebergFileFormat;
import org.apache.impala.thrift.TIcebergPartitionField;
import org.apache.impala.thrift.TIcebergPartitionSpec;
import org.apache.impala.thrift.TIcebergPartitionTransformType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@SuppressWarnings("UnstableApiUsage")
public class IcebergUtil {
  public static final int FORMAT_VERSION_3 = 3;

  public static final int ICEBERG_EPOCH_YEAR = 1970;
  private static final int ICEBERG_EPOCH_MONTH = 1;
  @SuppressWarnings("unused")
  private static final int ICEBERG_EPOCH_DAY = 1;
  @SuppressWarnings("unused")
  private static final int ICEBERG_EPOCH_HOUR = 0;
  public static final String HIVE_CATALOG = "hive.catalog";

  private static final Logger LOG = LoggerFactory.getLogger(IcebergUtil.class);

  public static final String ICEBERG_REST_URI = "iceberg_rest_uri";
  public static final String ICEBERG_REST_USER_ID = "iceberg_rest_user_id";
  public static final String ICEBERG_REST_USER_SECRET = "iceberg_rest_user_secret";
  public static final String ICEBERG_REST_WAREHOUSE_LOCATION =
      "iceberg_rest_warehouse_location";

  // Lower case. Namespace properties that users cannot set on Iceberg REST catalogs:
  // the owner comes from the session (IMPALA-15508), and the location is authorized
  // only as a LOCATION clause.
  public static final Set<String> REST_RESERVED_DB_PROPERTIES =
      ImmutableSet.of("owner", "ownertype", "location");

  // Lower case. Table properties that users cannot set on Iceberg REST catalogs: the
  // owner comes from the session (IMPALA-15508).
  public static final Set<String> REST_RESERVED_TABLE_PROPERTIES =
      ImmutableSet.of("owner");

  /**
   * Returns the first of 'keys' that is in 'reserved', compared case-insensitively, or
   * null. 'reserved' holds lower-case keys.
   */
  @Nullable
  public static String findReservedProperty(Collection<String> keys,
      Set<String> reserved) {
    for (String key : keys) {
      if (reserved.contains(key.toLowerCase())) return key;
    }
    return null;
  }

  /**
   * For BINARY type, we use ISO-8859-1 to preserve the byte values.
   */
  private static final Charset CHARSET_FOR_BINARY = StandardCharsets.ISO_8859_1;

  /**
   * Returns the corresponding catalog implementation for 'feTable'.
   */
  public static IcebergCatalog getIcebergCatalog(FeIcebergTable feTable)
      throws ImpalaRuntimeException {
    return getIcebergCatalog(feTable.getIcebergCatalog(),
        feTable.getIcebergCatalogLocation());
  }

  /**
   * Returns the corresponding catalog implementation.
   */
  public static IcebergCatalog getIcebergCatalog(TIcebergCatalog catalog, String location) {
    return switch (catalog) {
      case HADOOP_TABLES -> IcebergHadoopTables.getInstance();
      case HIVE_CATALOG -> IcebergHiveCatalog.getInstance();
      case HADOOP_CATALOG -> IcebergHadoopCatalog.getInstance(location);
      case CATALOGS -> IcebergCatalogUtil.getInstance();
    };
  }

  /**
   * Helper method to load native Iceberg table for 'feTable'.
   */
  public static Table loadTable(FeIcebergTable feTable)
      throws IcebergTableLoadingException {
    return loadTable(feTable.getIcebergCatalog(), getIcebergTableIdentifier(feTable),
        feTable.getIcebergCatalogLocation(), feTable.getMetaStoreTable().getParameters());
  }

  /**
   * Helper method to load native Iceberg table.
   */
  public static Table loadTable(TIcebergCatalog catalog, TableIdentifier tableId,
      String location, Map<String, String> tableProps)
      throws IcebergTableLoadingException {
    IcebergCatalog cat = getIcebergCatalog(catalog, location);
    return cat.loadTable(tableId, location, tableProps);
  }

  /**
   * Get Iceberg table identifier by table property
   */
  public static TableIdentifier getIcebergTableIdentifier(FeIcebergTable table) {
    return getIcebergTableIdentifier(table.getMetaStoreTable());
  }

  public static TableIdentifier getIcebergTableIdentifier(
      org.apache.hadoop.hive.metastore.api.Table msTable) {
    String name = msTable.getParameters().get(IcebergTable.ICEBERG_TABLE_IDENTIFIER);
    if (name == null || name.isEmpty()) {
      // Iceberg's Catalogs API uses table property 'name' for the table id.
      name = msTable.getParameters().get(IcebergCatalogUtil.CATALOGS_NAME_PROPERTY);
    }
    if (name == null || name.isEmpty()) {
      return getIcebergTableIdentifier(msTable.getDbName(), msTable.getTableName());
    }

    // If database not been specified in property, use default
    if (!name.contains(".")) {
      return TableIdentifier.of(Catalog.DEFAULT_DB, name);
    }
    return TableIdentifier.parse(name);
  }

  public static TableIdentifier getIcebergTableIdentifier(String dbName,
      String tableName) {
    return TableIdentifier.of(dbName, tableName);
  }

  /**
   * Get Iceberg Transaction for 'feTable', usually use Transaction to update Iceberg
   * table schema.
   */
  public static Transaction getIcebergTransaction(FeIcebergTable feTable) {
    return feTable.getIcebergApiTable().newTransaction();
  }

  /**
   * Build iceberg PartitionSpec from TIcebergPartitionSpec.
   * partition columns are all from source columns, this is different from hdfs table.
   */
  public static PartitionSpec createIcebergPartition(Schema schema,
      TIcebergPartitionSpec partSpec) throws ImpalaRuntimeException {
    if (partSpec == null) return PartitionSpec.unpartitioned();

    List<TIcebergPartitionField> partitionFields = partSpec.getPartition_fields();
    if (partitionFields == null || partitionFields.isEmpty()) {
      return PartitionSpec.unpartitioned();
    }

    PartitionSpec.Builder builder = PartitionSpec.builderFor(schema);
    for (TIcebergPartitionField partitionField : partitionFields) {
      TIcebergPartitionTransformType transformType =
          partitionField.getTransform().getTransform_type();
      if (transformType == TIcebergPartitionTransformType.IDENTITY) {
        builder.identity(partitionField.getOrig_field_name());
      } else if (transformType == TIcebergPartitionTransformType.HOUR) {
        builder.hour(partitionField.getOrig_field_name());
      } else if (transformType == TIcebergPartitionTransformType.DAY) {
        builder.day(partitionField.getOrig_field_name());
      } else if (transformType == TIcebergPartitionTransformType.MONTH) {
        builder.month(partitionField.getOrig_field_name());
      } else if (transformType == TIcebergPartitionTransformType.YEAR) {
        builder.year(partitionField.getOrig_field_name());
      } else if (transformType == TIcebergPartitionTransformType.BUCKET) {
        builder.bucket(partitionField.getOrig_field_name(),
            partitionField.getTransform().getTransform_param());
      } else if (transformType == TIcebergPartitionTransformType.TRUNCATE) {
        builder.truncate(partitionField.getOrig_field_name(),
            partitionField.getTransform().getTransform_param());
      } else if (transformType == TIcebergPartitionTransformType.VOID) {
        builder.alwaysNull(partitionField.getOrig_field_name());
      } else {
        throw new ImpalaRuntimeException(
            String.format("Unknown partition transform '%s' for field '%s",
                transformType, partitionField.getOrig_field_name()));
      }
    }
    return builder.build();
  }

  /**
   * Transforms TIcebergPartitionSpec to a list of Iceberg terms.
   * @param partSpec The partition spec Thrift object
   * @return List of Iceberg terms.
   * @throws ImpalaRuntimeException When the transform type is not supported
   */
  public static List<Term> getPartitioningTerms(TIcebergPartitionSpec partSpec)
      throws ImpalaRuntimeException {
    List<Term> result = new ArrayList<>();
    for (TIcebergPartitionField field : partSpec.getPartition_fields()) {
      result.add(getPartitioningTerm(field));
    }
    return result;
  }

  /**
   * Retrieves the Iceberg partitioning term for a given partition field.
   * @param field partition field for which the partitioning term is generated.
   * @return The Iceberg partitioning term as a Term.
   * @throws ImpalaRuntimeException When the transform type is not supported
   * @see TIcebergPartitionField
   * @see Expressions
   * @see Transforms
   */
  private static Term getPartitioningTerm(TIcebergPartitionField field)
      throws ImpalaRuntimeException {
    TIcebergPartitionTransformType transformType = field.getTransform()
        .getTransform_type();
      String fieldName = field.getOrig_field_name();
    int transformParam = field.getTransform().getTransform_param();
    switch (transformType) {
      case IDENTITY: return Expressions.transform(fieldName, Transforms.identity());
      case HOUR: return Expressions.hour(fieldName);
      case DAY: return Expressions.day(fieldName);
      case MONTH: return Expressions.month(fieldName);
      case YEAR: return Expressions.year(fieldName);
      case BUCKET: return Expressions.bucket(fieldName, transformParam);
      case TRUNCATE: return Expressions.truncate(fieldName, transformParam);
      case VOID: return Expressions.transform(fieldName, Transforms.alwaysNull());
      default:
        throw new ImpalaRuntimeException(
            String.format("Unknown partition transform '%s' for field '%s",
                transformType, fieldName));
      }
  }

  /**
   * Returns true if 'msTable' uses HiveCatalog.
   */
  public static boolean isHiveCatalog(
      org.apache.hadoop.hive.metastore.api.Table msTable) {
    return isHiveCatalog(msTable.getParameters());
  }

  public static boolean isHiveCatalog(Map<String, String> props) {
    TIcebergCatalog tCat = getTIcebergCatalog(props);
    if (tCat == TIcebergCatalog.HIVE_CATALOG) return true;
    if (tCat == TIcebergCatalog.CATALOGS) {
      String catName = props.get(IcebergTable.ICEBERG_CATALOG);
      tCat = IcebergCatalogUtil.getInstance().getUnderlyingCatalogType(catName);
      return tCat == TIcebergCatalog.HIVE_CATALOG;
    }
    return false;
  }

  /**
   * Get iceberg table catalog type from hms table properties
   * use HiveCatalog as default
   */
  public static TIcebergCatalog getTIcebergCatalog(
      org.apache.hadoop.hive.metastore.api.Table msTable) {
    return getTIcebergCatalog(msTable.getParameters());
  }

  public static TIcebergCatalog getTIcebergCatalog(Map<String, String> props) {
    return getTIcebergCatalog(props.get(IcebergTable.ICEBERG_CATALOG));
  }

  /**
   * Get TIcebergCatalog from a string, usually from table properties
   */
  public static TIcebergCatalog getTIcebergCatalog(String catalog){
    if ("hadoop.tables".equalsIgnoreCase(catalog)) {
      return TIcebergCatalog.HADOOP_TABLES;
    } else if ("hadoop.catalog".equalsIgnoreCase(catalog)) {
      return TIcebergCatalog.HADOOP_CATALOG;
    } else if (HIVE_CATALOG.equalsIgnoreCase(catalog) ||
               catalog == null) {
      return TIcebergCatalog.HIVE_CATALOG;
    }
    return TIcebergCatalog.CATALOGS;
  }

  /**
   * Return the underlying Iceberg catalog when Iceberg Catalogs is being used, simply
   * return the Iceberg catalog otherwise.
   */
  public static TIcebergCatalog getUnderlyingCatalog(
      org.apache.hadoop.hive.metastore.api.Table msTable) {
    return getUnderlyingCatalog(
        msTable.getParameters().get(IcebergTable.ICEBERG_CATALOG));
  }

  /**
   * Return the underlying Iceberg catalog when Iceberg Catalogs is being used, simply
   * return the Iceberg catalog otherwise.
   */
  public static TIcebergCatalog getUnderlyingCatalog(String catalog) {
    TIcebergCatalog tCat = getTIcebergCatalog(catalog);
    if (tCat == TIcebergCatalog.CATALOGS) {
      return IcebergCatalogUtil.getInstance().getUnderlyingCatalogType(catalog);
    }
    return tCat;
  }

  /**
   * Get Iceberg table catalog location with 'iceberg.catalog_location' when using
   * 'hadoop.catalog'
   */
  public static String getIcebergCatalogLocation(
      org.apache.hadoop.hive.metastore.api.Table msTable) {
    return msTable.getParameters().get(IcebergTable.ICEBERG_CATALOG_LOCATION);
  }

  /**
   * Get iceberg table file format from hms table properties
   */
  public static TIcebergFileFormat getIcebergFileFormat(
      org.apache.hadoop.hive.metastore.api.Table msTable) {
    TIcebergFileFormat fileFormat;
    Map<String, String> params = msTable.getParameters();
    if (params.containsKey(IcebergTable.ICEBERG_FILE_FORMAT)) {
      fileFormat = IcebergUtil.getIcebergFileFormat(
          params.get(IcebergTable.ICEBERG_FILE_FORMAT));
    } else {
      // Accept "iceberg.file_format" for backward compatibility.
      fileFormat = IcebergUtil.getIcebergFileFormat(params.get("iceberg.file_format"));
    }
    return fileFormat == null ? TIcebergFileFormat.PARQUET : fileFormat;
  }

  /**
   * Get TIcebergFileFormat from a string, usually from table properties.
   * Returns PARQUET when 'format' is null. Returns null for invalid formats.
   */
  public static TIcebergFileFormat getIcebergFileFormat(String format) {
    if ("PARQUET".equalsIgnoreCase(format) || format == null) {
      return TIcebergFileFormat.PARQUET;
    } else if ("ORC".equalsIgnoreCase(format)) {
      return TIcebergFileFormat.ORC;
    } else if ("AVRO".equalsIgnoreCase(format)) {
      return TIcebergFileFormat.AVRO;
    }
    return null;
  }

  /**
   * Map from parquet compression codec names to a compression type.
   * The list of parquet supported compression codecs was taken from
   * hdfs-parquet-table-writer.cc.
   */
  public static final ImmutableMap<String, THdfsCompression> PARQUET_CODEC_MAP =
      ImmutableMap.<String, THdfsCompression>builder().
          put("none", THdfsCompression.NONE).
          put("gzip", THdfsCompression.GZIP).
          put("snappy", THdfsCompression.SNAPPY).
          put("lz4", THdfsCompression.LZ4).
          put("zstd", THdfsCompression.ZSTD).
          build();

  public static THdfsCompression getIcebergParquetCompressionCodec(String codec) {
    if (codec == null) return IcebergTable.DEFAULT_PARQUET_COMPRESSION_CODEC;
    return PARQUET_CODEC_MAP.get(codec.toLowerCase());
  }

  public static long getIcebergParquetRowGroupSize(String rowGroupSize) {
    if (rowGroupSize == null) return IcebergTable.UNSET_PARQUET_ROW_GROUP_SIZE;

    Long rgSize = Longs.tryParse(rowGroupSize);
    if (rgSize == null || rgSize < IcebergTable.MIN_PARQUET_ROW_GROUP_SIZE ||
        rgSize > IcebergTable.MAX_PARQUET_ROW_GROUP_SIZE) {
      return IcebergTable.UNSET_PARQUET_ROW_GROUP_SIZE;
    }
    return rgSize;
  }

  public static long getIcebergParquetPageSize(String pageSize) {
    if (pageSize == null) return IcebergTable.UNSET_PARQUET_PAGE_SIZE;

    Long pSize = Longs.tryParse(pageSize);
    if (pSize == null || pSize < IcebergTable.MIN_PARQUET_PAGE_SIZE ||
        pSize > IcebergTable.MAX_PARQUET_PAGE_SIZE) {
      return IcebergTable.UNSET_PARQUET_PAGE_SIZE;
    }
    return pSize;
  }

  public static IcebergPartitionTransform getPartitionTransform(PartitionField field,
      Map<String, Integer> transformParams) throws ImpalaRuntimeException {
    String type = field.transform().toString();
    String transformMappingKey = getPartitionTransformMappingKey(field.sourceId(),
        getPartitionTransformType(type));
    return getPartitionTransform(type, transformParams.get(transformMappingKey));
  }

  public static IcebergPartitionTransform getPartitionTransform(
      String transformType, Integer transformParam) throws ImpalaRuntimeException {
    return new IcebergPartitionTransform(getPartitionTransformType(transformType),
        transformParam);
  }

  public static IcebergPartitionTransform getPartitionTransform(String transformType)
      throws ImpalaRuntimeException {
    return getPartitionTransform(transformType, null);
  }

  public static TIcebergPartitionTransformType getPartitionTransformType(
      String transformType) throws ImpalaRuntimeException {
    Preconditions.checkNotNull(transformType);
    transformType = transformType.toUpperCase();
    if ("IDENTITY".equals(transformType)) {
      return TIcebergPartitionTransformType.IDENTITY;
    } else if (transformType.startsWith("BUCKET")) {
      return TIcebergPartitionTransformType.BUCKET;
    } else if (transformType.startsWith("TRUNCATE")) {
      return TIcebergPartitionTransformType.TRUNCATE;
    }
    switch (transformType) {
      case "HOUR":  case "HOURS":  return TIcebergPartitionTransformType.HOUR;
      case "DAY":   case "DAYS":   return TIcebergPartitionTransformType.DAY;
      case "MONTH": case "MONTHS": return TIcebergPartitionTransformType.MONTH;
      case "YEAR":  case "YEARS":  return TIcebergPartitionTransformType.YEAR;
      case "VOID": return TIcebergPartitionTransformType.VOID;
      default:
        throw new ImpalaRuntimeException(
            "Unsupported Iceberg partition type: " + transformType);
    }
  }

  private static String getPartitionTransformMappingKey(
      int sourceId, TIcebergPartitionTransformType transformType) {
    return sourceId + "_" + transformType.toString();
  }

  /**
   * Gets a PartitionSpec object and returns a mapping between a field in the
   * PartitionSpec and its transform's parameter. Only Bucket and Truncate transforms
   * have a parameter, for other transforms this mapping will have a null.
   * source ID and the transform type are needed together to uniquely identify a specific
   * field in the PartitionSpec. (Unfortunately, fieldId is not available in the Visitor
   * class below.)
   * The reason for implementing the PartitionSpecVisitor below was that Iceberg doesn't
   * expose the interface of the transform types outside their package and the only
   * way to get the transform's parameter is implementing this visitor class.
   */
  public static Map<String, Integer> getPartitionTransformParams(PartitionSpec spec) {
    List<Pair<String, Integer>> transformParams = PartitionSpecVisitor.visit(
        spec, new PartitionSpecVisitor<Pair<String, Integer>>() {
          @Override
          public Pair<String, Integer> identity(String sourceName, int sourceId) {
            String mappingKey = getPartitionTransformMappingKey(sourceId,
                TIcebergPartitionTransformType.IDENTITY);
            return new Pair<>(mappingKey, null);
          }

          @Override
          public Pair<String, Integer> bucket(String sourceName, int sourceId,
              int numBuckets) {
            String mappingKey = getPartitionTransformMappingKey(sourceId,
                TIcebergPartitionTransformType.BUCKET);
            return new Pair<>(mappingKey, numBuckets);
          }

          @Override
          public Pair<String, Integer> truncate(String sourceName, int sourceId,
              int width) {
            String mappingKey = getPartitionTransformMappingKey(sourceId,
                TIcebergPartitionTransformType.TRUNCATE);
            return new Pair<>(mappingKey, width);
          }

          @Override
          public Pair<String, Integer> year(String sourceName, int sourceId) {
            String mappingKey = getPartitionTransformMappingKey(sourceId,
                TIcebergPartitionTransformType.YEAR);
            return new Pair<>(mappingKey, null);
          }

          @Override
          public Pair<String, Integer> month(String sourceName, int sourceId) {
            String mappingKey = getPartitionTransformMappingKey(sourceId,
                TIcebergPartitionTransformType.MONTH);
            return new Pair<>(mappingKey, null);
          }

          @Override
          public Pair<String, Integer> day(String sourceName, int sourceId) {
            String mappingKey = getPartitionTransformMappingKey(sourceId,
                TIcebergPartitionTransformType.DAY);
            return new Pair<>(mappingKey, null);
          }

          @Override
          public Pair<String, Integer> hour(String sourceName, int sourceId) {
            String mappingKey = getPartitionTransformMappingKey(sourceId,
                TIcebergPartitionTransformType.HOUR);
            return new Pair<>(mappingKey, null);
          }

          @Override
          public Pair<String, Integer> alwaysNull(int fieldId, String sourceName,
              int sourceId) {
            String mappingKey = getPartitionTransformMappingKey(sourceId,
                TIcebergPartitionTransformType.VOID);
            return new Pair<>(mappingKey, null);
          }
        });
    // Move the content of the List into a HashMap for faster querying in the future.
    HashMap<String, Integer> result = Maps.newHashMap();
    for (Pair<String, Integer> transformParam : transformParams) {
      result.put(transformParam.first, transformParam.second);
    }
    return result;
  }

  /**
   * Transform TIcebergFileFormat to THdfsFileFormat
   */
  public static THdfsFileFormat toTHdfsFileFormat(TIcebergFileFormat format) {
    switch (format) {
      case ORC:
        return THdfsFileFormat.ORC;
      case AVRO:
        return THdfsFileFormat.AVRO;
      case PARQUET:
      default:
        return THdfsFileFormat.PARQUET;
    }
  }

  /**
   * Transform TIcebergFileFormat to HdfsFileFormat
   */
  public static HdfsFileFormat toHdfsFileFormat(TIcebergFileFormat format) {
    return HdfsFileFormat.fromThrift(toTHdfsFileFormat(format));
  }

  /**
   * Transform TIcebergFileFormat to HdfsFileFormat
   */
  @SuppressWarnings("unused")
  public static HdfsFileFormat toHdfsFileFormat(String format) {
    TIcebergFileFormat icebergFileFormat = getIcebergFileFormat(format);
    if (icebergFileFormat == null) {
      // Can't pass null to toTHdfsFileFormat(), so throw.
      throw new IllegalArgumentException("unknown table format " + format);
    }
    return HdfsFileFormat.fromThrift(toTHdfsFileFormat(icebergFileFormat));
  }

  /**
   * Returns a list of Iceberg FileScanTask objects. These objects contain a data file
   * to be scanned and the associated delete files need to be applied.
   */
  public static CloseableIterable<FileScanTask> planFiles(
      FeIcebergTable table,
      List<Expression> predicates,
      TimeTravelSpec timeTravelSpec,
      MetricsReporter metricsReporter) throws TableLoadingException {
    if (table.snapshotId() == -1) return CloseableIterable.empty();

    TableScan scan = createScanAsOf(table, timeTravelSpec);
    for (Expression predicate : predicates) {
      scan = scan.filter(predicate);
    }

    if (metricsReporter != null) {
      scan = scan.metricsReporter(metricsReporter);
    }

    return scan.planFiles();
  }

  /**
   * Result of resolving a set of partition predicate expressions into concrete Iceberg
   * files. 'fileScanTasks' holds the scan tasks of the files that fully belong to the
   * selected partition(s) (i.e. the Iceberg scan residual is 'alwaysTrue'), and
   * 'numPartitions' is the number of distinct partitions those files belong to. Each
   * caller derives what it needs from the tasks, e.g. the content files to rewrite or the
   * paths of the files to drop.
   */
  public static class PartitionFilesResult {
    public final List<FileScanTask> fileScanTasks;
    public final int numPartitions;

    public PartitionFilesResult(List<FileScanTask> fileScanTasks, int numPartitions) {
      this.fileScanTasks = fileScanTasks;
      this.numPartitions = numPartitions;
    }
  }

  /**
   * Resolves the given partition predicate expressions into the scan tasks of the
   * Iceberg files that fully belong to the selected partition(s). The expressions are
   * rewritten to Iceberg partition transforms, converted to Iceberg expressions, and used
   * to plan files. Only files whose scan residual is 'alwaysTrue' are returned,
   * guaranteeing that the predicate aligns to whole partitions (no row-level residual).
   * Predicates that cannot be fully converted to an Iceberg expression are rejected,
   * since a partial conversion could match more partitions than intended.
   * Used by ALTER TABLE ... DROP PARTITION and OPTIMIZE TABLE ... PARTITION, which select
   * partitions the same way.
   */
  public static PartitionFilesResult planPartitionFiles(FeIcebergTable table,
      List<Expr> partitionExprs, Analyzer analyzer) throws AnalysisException {
    // Rewrites transforms and column references.
    IcebergPartitionExpressionRewriter rewriter = new IcebergPartitionExpressionRewriter(
        analyzer, table.getIcebergApiTable().spec());
    // Converts Impala expressions to Iceberg expressions.
    IcebergPredicateConverter converter =
        new IcebergPartitionPredicateConverter(table, analyzer);

    List<Expression> icebergPredicates = new ArrayList<>();
    for (Expr expr : partitionExprs) {
      expr = rewriter.rewrite(expr);
      expr.analyze(analyzer);
      analyzer.getConstantFolder().rewrite(expr, analyzer);

      IcebergPredicateConverter.ConverterResult result = converter.convert(expr);

      if (result.isFailed()) {
        throw new AnalysisException(String.format(
            "Invalid partition filtering expression: %s. %s",
            expr.toSql(), result.getErrorMessage()));
      }

      if (result.isPartiallyConverted()) {
        throw new AnalysisException(String.format(
            "Predicate '%s' can only be partially converted to Iceberg expression: " +
            "'%s'. Partially converted predicates are not allowed as they could match " +
            "more partitions than intended. Use a fully convertible predicate instead.",
            expr.toSql(), result.getIcebergExpression()));
      }

      icebergPredicates.add(result.getIcebergExpression());
    }

    List<FileScanTask> matchedTasks = new ArrayList<>();
    Set<String> partitionSummary = new HashSet<>();
    try (CloseableIterable<FileScanTask> fileScanTasks =
        planFiles(table, icebergPredicates, null, null)) {
      for (FileScanTask fileScanTask : fileScanTasks) {
        if (fileScanTask.residual().isEquivalentTo(Expressions.alwaysTrue())) {
          partitionSummary.add(fileScanTask.file().partition().toString());
          matchedTasks.add(fileScanTask);
        }
      }
    } catch (IOException | TableLoadingException e) {
      throw new AnalysisException("Error loading metadata for Iceberg table", e);
    }
    return new PartitionFilesResult(matchedTasks, partitionSummary.size());
  }

  /**
   * Returns a delete file in 'files' that Iceberg can also apply to data files outside
   * the partitions 'files' covers, or null if there is none. 'specsById' must be the
   * table's partition specs by spec id, i.e. Table.specs().
   *
   * An operation that rewrites whole partitions may only remove a delete file if every
   * data file the delete file applies to is rewritten with it. Iceberg's DeleteFileIndex
   * decides that scope:
   * - an equality delete file written with an unpartitioned spec is a global delete: it
   *   applies to every data file with a lower sequence number, in any partition, so
   *   removing it along with one partition would drop deletes that still apply elsewhere.
   *   This is the case reported here;
   * - all other equality delete files are looked up by (spec id, partition) and so only
   *   apply within their own partition;
   * - position delete files are looked up by referenced data file if they name one, and
   *   by the data file's own (spec id, partition) otherwise, so they never reach beyond a
   *   single partition either;
   * - a deletion vector belongs to exactly one data file, which a selection that contains
   *   the vector also contains.
   * A delete file whose spec id is unknown is reported too, since its scope cannot be
   * established.
   */
  public static DeleteFile findGlobalDeleteFile(
      Map<Integer, PartitionSpec> specsById, GroupedContentFiles files) {
    for (DeleteFile file : files.equalityDeleteFiles) {
      PartitionSpec spec = specsById.get(file.specId());
      if (spec == null || spec.isUnpartitioned()) return file;
    }
    return null;
  }

  /**
   * Returns lists of data and delete files in the Iceberg table.
   */
  public static GroupedContentFiles getIcebergFiles(
      FeIcebergTable table, List<Expression> predicates, TimeTravelSpec timeTravelSpec)
        throws TableLoadingException {
    try (CloseableIterable<FileScanTask> fileScanTasks = planFiles(
        table, predicates, timeTravelSpec, null)) {
      return new GroupedContentFiles(fileScanTasks);
    } catch (IOException e) {
      throw new TableLoadingException("Error during reading Iceberg manifest files.", e);
    }
  }

  public static long getSnapshotId(FeIcebergTable table, TimeTravelSpec timeTravelSpec) {
    if (timeTravelSpec == null) return table.snapshotId();
    TableScan scan = createScanAsOf(table, timeTravelSpec);
    return scan.snapshot().snapshotId();
  }

  private static TableScan createScanAsOf(FeIcebergTable table,
      TimeTravelSpec timeTravelSpec) {
    TableScan scan = newScan(table);
    if (timeTravelSpec == null) {
      scan = scan.useSnapshot(table.snapshotId());
    } else {
      if (timeTravelSpec.getKind() == Kind.TIME_AS_OF) {
        scan = createScanAsOfTime(timeTravelSpec, scan);
      } else {
        Preconditions.checkState(timeTravelSpec.getKind() == Kind.VERSION_AS_OF);
        scan = scan.useSnapshot(timeTravelSpec.getAsOfVersion());
      }
    }
    return scan;
  }

  private static TableScan createScanAsOfTime(TimeTravelSpec timeTravelSpec,
      TableScan scan) {
    Preconditions.checkState(timeTravelSpec.getKind() == Kind.TIME_AS_OF);
    try {
      scan = scan.asOfTime(timeTravelSpec.getAsOfMillis());
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(
          "Cannot find a snapshot older than " + timeTravelSpec.toTimeString());
    }
    return scan;
  }

  public static GroupedContentFiles getIcebergFilesFromSnapshot(
      FeIcebergTable table, List<Expression> predicates, long snapshotId)
      throws TableLoadingException {
    if (table.snapshotId() == -1) {
      return new GroupedContentFiles(CloseableIterable.empty());
    }
    TableScan scan = newScan(table);
    scan = scan.useSnapshot(snapshotId);
    for (Expression predicate : predicates) {
      scan = scan.filter(predicate);
    }
    try (CloseableIterable<FileScanTask> fileScanTasks = scan.planFiles()) {
      return new GroupedContentFiles(fileScanTasks);
    } catch (IOException e) {
      throw new TableLoadingException("Error during reading Iceberg manifest files.", e);
    }
  }

  private static TableScan newScan(FeIcebergTable table) {
    TableScan scan = table.getIcebergApiTable().newScan();
    return scan.caseSensitive(false);
  }

  /**
   * Returns true if every snapshot in the range (fromSnapshotId, toSnapshotId] is an
   * append-only operation. Returns false if any snapshot in the range is not an append,
   * or if the snapshot chain is broken before reaching 'fromSnapshotId'.
   */
  public static boolean onlyAppendsBetweenSnapshots(Table icebergApiTable,
      long fromSnapshotId, long toSnapshotId) {
    Snapshot current = icebergApiTable.snapshot(toSnapshotId);
    while (current != null && current.snapshotId() != fromSnapshotId) {
      if (!DataOperations.APPEND.equals(current.operation())) return false;
      Long parentId = current.parentId();
      if (parentId == null) return false;
      current = icebergApiTable.snapshot(parentId);
    }
    return current != null && current.snapshotId() == fromSnapshotId;
  }

  /**
   * Returns a GroupedContentFiles containing only the data files added in the snapshot
   * range (fromSnapshotId, toSnapshotId]. The caller must ensure that all operations in
   * that range are append-only.
   */
  public static GroupedContentFiles getNewIcebergFilesBetweenSnapshots(
      Table icebergApiTable, long fromSnapshotId, long toSnapshotId)
      throws TableLoadingException {
    IncrementalAppendScan scan = icebergApiTable.newIncrementalAppendScan()
        .fromSnapshotExclusive(fromSnapshotId)
        .toSnapshot(toSnapshotId);
    GroupedContentFiles result = new GroupedContentFiles();
    try (CloseableIterable<FileScanTask> tasks = scan.planFiles()) {
      for (FileScanTask task : tasks) {
        result.dataFilesWithoutDeletes.add(task.file());
      }
    } catch (IOException e) {
      throw new TableLoadingException(
          "Error during reading incremental Iceberg manifest files.", e);
    }
    return result;
  }

  /**
   * Use ContentFile path to generate 128-bit XXH128 hash as map key, cached in memory
   */
  public static Hash128 getFilePathHash(ContentFile contentFile) {
    return getFilePathHash(contentFile.location());
  }

  public static Hash128 getFilePathHash(String path) {
    net.openhft.hashing.LongTupleHashFunction hasher =
        net.openhft.hashing.LongTupleHashFunction.xx128();
    ByteBuffer pathBuf = ByteBuffer.wrap(path.getBytes(StandardCharsets.UTF_8));
    long[] result = hasher.hashBytes(pathBuf);
    return new Hash128(result[1], result[0]);

  }

  /**
   * Converts Flat Buffer file format to Iceberg file format.
   */
  public static org.apache.iceberg.FileFormat fbFileFormatToIcebergFileFormat(
      byte fbFileFormat) throws ImpalaRuntimeException {
    switch (fbFileFormat){
      case org.apache.impala.fb.FbIcebergDataFileFormat.PARQUET:
          return org.apache.iceberg.FileFormat.PARQUET;
      case FbIcebergDataFileFormat.PUFFIN:
        return FileFormat.PUFFIN;
      default:
          throw new ImpalaRuntimeException(String.format("Unexpected file format: %s",
              org.apache.impala.fb.FbIcebergDataFileFormat.name(fbFileFormat)));
    }
  }

  /**
   * Iceberg's PartitionData class is hidden, so we implement it on our own.
   */
  public static class PartitionData implements StructLike {
    private final Object[] values;

    private PartitionData(int size) {
      this.values = new Object[size];
    }

    @Override
    public int size() {
      return values.length;
    }

    /**
     * Copied from
     * https://github.com/apache/iceberg/blob/ccb8bc43/core/src/main/java/org/apache/iceberg/PartitionData.java#L119
     */
    @Override
    public <T> T get(int pos, Class<T> javaClass) {
      Object value = get(pos);
      if (value == null || javaClass.isInstance(value)) {
        return javaClass.cast(value);
      }

      throw new IllegalArgumentException(
          String.format(
              "Wrong class, expected %s, but was %s, for object: %s",
              javaClass.getName(), value.getClass().getName(), value));
    }

    /**
     * Copied from
     * https://github.com/apache/iceberg/blob/ccb8bc43/core/src/main/java/org/apache/iceberg/PartitionData.java#L132
     */
    public Object get(int pos) {
      if (pos >= values.length) {
        return null;
      }

      if (values[pos] instanceof byte[]) {
        return ByteBuffer.wrap((byte[]) values[pos]);
      }

      return values[pos];
    }

    @Override
    public <T> void set(int pos, T value) {
      if (value instanceof ByteBuffer) {
        // ByteBuffer is not Serializable
        ByteBuffer buffer = (ByteBuffer) value;
        byte[] bytes = new byte[buffer.remaining()];
        buffer.duplicate().get(bytes);
        values[pos] = bytes;
      } else {
        values[pos] = value;
      }
    }

    @Override
    public boolean equals(Object other) {
      if (this == other) {
        return true;
      }
      if (other == null || getClass() != other.getClass()) {
        return false;
      }

      PartitionData that = (PartitionData) other;
      return Arrays.equals(values, that.values);
    }

    @Override
    public int hashCode() {
      return Arrays.hashCode(values);
    }
  }

  /**
   * Create a PartitionData object using partition information from FbIcebergDataFile.
   */
  public static PartitionData partitionDataFromDataFile(Types.StructType partitionType,
      IcebergPartitionSpec spec, FbIcebergDataFile dataFile)
      throws ImpalaRuntimeException {
    if (dataFile == null) return null;
    return partitionDataFromRawFields(partitionType, spec,
        dataFile.rawPartitionFieldsLength(), dataFile::rawPartitionFields);
  }

  /**
   * Create a PartitionData object using partition information from
   * FbIcebergDeletionVector.
   */
  public static PartitionData partitionDataFromDeletionVector(
      Types.StructType partitionType, IcebergPartitionSpec spec,
      FbIcebergDeletionVector dv) throws ImpalaRuntimeException {
    if (dv == null) return null;
    return partitionDataFromRawFields(partitionType, spec,
        dv.rawPartitionFieldsLength(), dv::rawPartitionFields);
  }

  private static PartitionData partitionDataFromRawFields(
      Types.StructType partitionType, IcebergPartitionSpec spec,
      int rawFieldsLength, IntFunction<FbIcebergPartitionField> rawFieldAccessor)
      throws ImpalaRuntimeException {
    if (rawFieldsLength == 0) return null;

    PartitionData data = new PartitionData(spec.getIcebergPartitionFieldsSize());
    int path_i = 0;
    for (int i = 0; i < spec.getIcebergPartitionFieldsSize(); ++i) {
      IcebergPartitionField field = spec.getIcebergPartitionFields().get(i);
      TIcebergPartitionTransformType transformType = field.getTransformType();
      if (transformType == TIcebergPartitionTransformType.VOID) continue;

      Preconditions.checkState(path_i < rawFieldsLength);
      ByteBuffer fieldByteBuffer =
          rawFieldAccessor.apply(path_i).fieldValueAsByteBuffer();

      Charset charset = StandardCharsets.UTF_8;
      if (field.getType() == org.apache.impala.catalog.Type.BINARY) {
        charset = CHARSET_FOR_BINARY;
      }
      String partValueString = StringUtils.fromByteBuffer(fieldByteBuffer, charset);
      String[] parts = partValueString.split("=", 2);
      Preconditions.checkArgument(parts.length == 2 && parts[0] != null &&
          field.getFieldName().equals(parts[0]), "Invalid partition: %s",
          partValueString);
      data.set(i, getPartitionValue(
          partitionType.fields().get(i).type(), transformType, parts[1]));
      ++path_i;
    }
    return data;
  }

  /**
   * Read a value from a partition path with respect to its type and partition
   * transformation.
   */
  public static Object getPartitionValue(Type type,
      TIcebergPartitionTransformType transformType, String stringValue)
      throws ImpalaRuntimeException {
    // This needs to be consistent with createPartitionTransformValue().
    String HIVE_NULL = MetaStoreUtil.DEFAULT_NULL_PARTITION_KEY_VALUE;
    if (stringValue == null || stringValue.equals(HIVE_NULL)) return null;

    if (transformType == TIcebergPartitionTransformType.IDENTITY ||
        transformType == TIcebergPartitionTransformType.TRUNCATE ||
        transformType == TIcebergPartitionTransformType.BUCKET ||
        transformType == TIcebergPartitionTransformType.DAY) {
      // These partition transforms are handled successfully by Iceberg's API.
      if (type.typeId() == Type.TypeID.BINARY) {
        return stringValue.getBytes(CHARSET_FOR_BINARY);
      } else {
        return Conversions.fromPartitionString(type, stringValue);
      }
    }
    switch (transformType) {
      case YEAR: return parseYearToTransformYear(stringValue);
      case MONTH: return parseMonthToTransformMonth(stringValue);
      case HOUR: return parseHourToTransformHour(stringValue);
      case VOID: return null;
    }
    throw new ImpalaRuntimeException("Unexpected partition transform: " + transformType);
  }

  /**
   * Returns the integer representation of date transforms
   * @param transformType type of the transform
   * @param stringValue date value as a string
   * @return Integer representation of a transform value, or an empty optional if the
   * parse failed, or the supplied transform is not supported.
   */
  public static Integer getDateTimeTransformValue(
      TIcebergPartitionTransformType transformType, String stringValue)
      throws ImpalaRuntimeException {
    try {
      switch (transformType) {
        case YEAR: return parseYearToTransformYear(stringValue);
        case MONTH: return parseMonthToTransformMonth(stringValue);
        case DAY: return parseDayToTransformMonth(stringValue);
        case HOUR: return parseHourToTransformHour(stringValue);
      }
    } catch (NumberFormatException | DateTimeException | IllegalStateException e) {
      throw new ImpalaRuntimeException(
          String.format("Unable to parse value '%s' as '%s' transform value", stringValue,
              transformType));
    }
    throw new ImpalaRuntimeException("Unexpected partition transform: " + transformType);
  }

  public static boolean isDateTimeTransformType(
      TIcebergPartitionTransformType transformType) {
    return transformType.equals(TIcebergPartitionTransformType.YEAR)
        || transformType.equals(TIcebergPartitionTransformType.MONTH)
        || transformType.equals(TIcebergPartitionTransformType.DAY)
        || transformType.equals(TIcebergPartitionTransformType.HOUR);
  }

  /**
   * In the partition path years are represented naturally, e.g. 1984. However, we need
   * to convert it to an integer which represents the years from 1970. So, for 1984 the
   * return value should be 14.
   */
  private static Integer parseYearToTransformYear(String yearStr) {
    int year = Integer.parseInt(yearStr);
    return year - ICEBERG_EPOCH_YEAR;
  }

  /**
   * In the partition path months are represented as <year>-<month>, e.g. 2021-01. We
   * need to convert it to a single integer which represents the months from '1970-01'.
   */
  private static Integer parseMonthToTransformMonth(String monthStr) {
    String[] parts = monthStr.split("-", -1);
    Preconditions.checkState(parts.length == 2);
    int year = Integer.parseInt(parts[0]);
    int month = Integer.parseInt(parts[1]);
    int years = year - ICEBERG_EPOCH_YEAR;
    int months = month - ICEBERG_EPOCH_MONTH;
    return years * 12 + months;
  }

  /**
   * In the partition path days are represented as <year>-<month>-<day>, e.g. 2023-12-12.
   * This functions converts this string to an integer which represents the days from
   * '1970-01-01' with the help of Iceberg's type converter.
   */
  private static Integer parseDayToTransformMonth(String monthStr) {
    Literal<Integer> days = Literal.of(monthStr).to(Types.DateType.get());
    return days.value();
  }

  /**
   * In the partition path hours are represented as <year>-<month>-<day>-<hour>, e.g.
   * 1970-01-01-01. We need to convert it to a single integer which represents the hours
   * from '1970-01-01 00:00:00'.
   */
  private static Integer parseHourToTransformHour(String hourStr) {
    final OffsetDateTime epoch = Instant.ofEpochSecond(0).atOffset(ZoneOffset.UTC);
    String[] parts = hourStr.split("-", -1);
    Preconditions.checkState(parts.length == 4);
    int year = Integer.parseInt(parts[0]);
    int month = Integer.parseInt(parts[1]);
    int day = Integer.parseInt(parts[2]);
    int hour = Integer.parseInt(parts[3]);
    OffsetDateTime datetime = OffsetDateTime.of(
        LocalDateTime.of(year, month, day, hour, /*minute=*/0),
        ZoneOffset.UTC);
    return (int) ChronoUnit.HOURS.between(epoch, datetime);
  }

  public static TCompressionCodec parseParquetCompressionCodec(
      boolean onCreateTbl, Map<String, String> tblProperties, StringBuilder errMsg) {
    String codecTblProp = tblProperties.get(IcebergTable.PARQUET_COMPRESSION_CODEC);
    THdfsCompression codec = getIcebergParquetCompressionCodec(codecTblProp);
    if (codec == null) {
      errMsg.append("Invalid parquet compression codec for Iceberg table: ")
          .append(codecTblProp);
      return null;
    }

    TCompressionCodec compressionCodec = new TCompressionCodec();
    if (tblProperties.containsKey(IcebergTable.PARQUET_COMPRESSION_CODEC)) {
      compressionCodec.setCodec(codec);
    }

    if (onCreateTbl && codec != THdfsCompression.ZSTD) {
      if (tblProperties.containsKey(IcebergTable.PARQUET_COMPRESSION_LEVEL)) {
        errMsg.append("Parquet compression level cannot be set for codec ")
          .append(codec)
          .append(". Only ZSTD codec supports compression level table property.");
        return null;
      }
    } else if (tblProperties.containsKey(IcebergTable.PARQUET_COMPRESSION_LEVEL)) {
      String clevelTblProp = tblProperties.get(IcebergTable.PARQUET_COMPRESSION_LEVEL);
      Integer clevel = Ints.tryParse(clevelTblProp);
      if (clevel == null) {
        errMsg.append("Invalid parquet compression level for Iceberg table: ")
            .append(clevelTblProp);
        return null;
      } else if (clevel < IcebergTable.MIN_PARQUET_COMPRESSION_LEVEL ||
          clevel > IcebergTable.MAX_PARQUET_COMPRESSION_LEVEL) {
        errMsg.append("Parquet compression level for Iceberg table should fall in " +
            "the range of [")
            .append(IcebergTable.MIN_PARQUET_COMPRESSION_LEVEL)
            .append("..")
            .append(IcebergTable.MAX_PARQUET_COMPRESSION_LEVEL)
            .append("]");
        return null;
      }
      compressionCodec.setCompression_level(clevel);
    }
    return compressionCodec;
  }

  public static Long parseParquetRowGroupSize(Map<String, String> tblProperties,
      StringBuilder errMsg) {
    if (tblProperties.containsKey(IcebergTable.PARQUET_ROW_GROUP_SIZE)) {
      String propVal = tblProperties.get(IcebergTable.PARQUET_ROW_GROUP_SIZE);
      Long rowGroupSize = Longs.tryParse(propVal);
      if (rowGroupSize == null) {
        errMsg.append("Invalid parquet row group size for Iceberg table: ")
            .append(propVal);
        return null;
      } else if (rowGroupSize < IcebergTable.MIN_PARQUET_ROW_GROUP_SIZE ||
          rowGroupSize > IcebergTable.MAX_PARQUET_ROW_GROUP_SIZE) {
        errMsg.append("Parquet row group size for Iceberg table should ")
            .append("fall in the range of [")
            .append(IcebergTable.MIN_PARQUET_ROW_GROUP_SIZE)
            .append("..")
            .append(IcebergTable.MAX_PARQUET_ROW_GROUP_SIZE)
            .append("]");
        return null;
      }
      return rowGroupSize;
    }
    return IcebergTable.UNSET_PARQUET_ROW_GROUP_SIZE;
  }

  /**
   * @return true if any of the write modes is being set in 'tblProperties'.
   */
  public static boolean isAnyWriteModeSet(Map<String, String> tblProperties) {
    return
        tblProperties.get(TableProperties.DELETE_MODE) != null ||
        tblProperties.get(TableProperties.UPDATE_MODE) != null ||
        tblProperties.get(TableProperties.MERGE_MODE) != null;
  }

  public static Long parseParquetPageSize(Map<String, String> tblProperties,
      String property, String descr, StringBuilder errMsg) {
    if (tblProperties.containsKey(property)) {
      String propVal = tblProperties.get(property);
      Long pageSize = Longs.tryParse(propVal);
      if (pageSize == null) {
        errMsg.append("Invalid parquet ")
            .append(descr)
            .append(" for Iceberg table: ")
            .append(propVal);
        return null;
      } else if (pageSize < IcebergTable.MIN_PARQUET_PAGE_SIZE ||
          pageSize > IcebergTable.MAX_PARQUET_PAGE_SIZE) {
        errMsg.append("Parquet ")
            .append(descr)
            .append(" for Iceberg table should fall in the range of [")
            .append(IcebergTable.MIN_PARQUET_PAGE_SIZE)
            .append("..")
            .append(IcebergTable.MAX_PARQUET_PAGE_SIZE)
            .append("]");
        return null;
      }
      return pageSize;
    }
    return IcebergTable.UNSET_PARQUET_PAGE_SIZE;
  }

  /**
   * Computes the optimal Parquet Bloom filter bitset size in bytes for the given
   * expected number of distinct values ('ndv') and false positive probability
   * ('fpp'). This mirrors the sizing used by parquet-java
   * (BlockSplitBloomFilter.optimalNumOfBits) and Impala's own
   * ParquetBloomFilter::OptimalByteSize (be/src/util/parquet-bloom-filter.cc), so
   * that Bloom filters written by Impala are sized consistently with other Iceberg
   * writers. The result is a power of two clamped to
   * [PARQUET_BLOOM_FILTER_MIN_BYTES, PARQUET_BLOOM_FILTER_MAX_BYTES].
   * 'ndv' must be > 0 and 'fpp' must be in the open interval (0, 1).
   */
  public static long optimalParquetBloomFilterByteSize(long ndv, double fpp) {
    Preconditions.checkArgument(ndv > 0, "ndv must be > 0");
    Preconditions.checkArgument(fpp > 0.0 && fpp < 1.0,
        "fpp must be in the range (0, 1)");
    // A Bloom filter bucket holds 8 32-bit words; see be/src/util/parquet-bloom-filter.h.
    final double wordsInBucket = 8.0;
    // Number of bits, following Putze et al. as used by parquet-java.
    double numBits =
        -wordsInBucket * ndv / Math.log(1 - Math.pow(fpp, 1.0 / wordsInBucket));
    // Convert to bytes, then round up to a power of two (in log space).
    long logBytes =
        (long) Math.max(0, Math.ceil(Math.log(numBits / 8) / Math.log(2)));
    return clampAndRoundBloomFilterBytes(1L << logBytes);
  }

  /**
   * Clamps 'bytes' to the valid Parquet Bloom filter size range and rounds up to the
   * nearest power of two. Keep in sync with be/src/util/parquet-bloom-filter.h.
   */
  private static long clampAndRoundBloomFilterBytes(long bytes) {
    bytes = Math.max(FeFsTable.PARQUET_BLOOM_FILTER_MIN_BYTES, bytes);
    bytes = Math.min(FeFsTable.PARQUET_BLOOM_FILTER_MAX_BYTES, bytes);
    return BitUtil.roundUpToPowerOf2(bytes);
  }

  /**
   * Returns true if 'tblProperties' contains any Iceberg-native Parquet Bloom filter
   * property.
   */
  public static boolean hasParquetBloomFilterProperties(
      Map<String, String> tblProperties) {
    for (String key : tblProperties.keySet()) {
      if (key.equals(IcebergTable.PARQUET_BLOOM_FILTER_MAX_BYTES)
          || key.startsWith(IcebergTable.PARQUET_BLOOM_FILTER_ENABLED_PREFIX)
          || key.startsWith(IcebergTable.PARQUET_BLOOM_FILTER_NDV_PREFIX)
          || key.startsWith(IcebergTable.PARQUET_BLOOM_FILTER_FPP_PREFIX)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Validates the Iceberg-native Parquet Bloom filter table properties:
   *  - 'write.parquet.bloom-filter-max-bytes' must be a positive 32-bit integer;
   *  - every 'write.parquet.bloom-filter-ndv.column.<col>' must be a positive long;
   *  - every 'write.parquet.bloom-filter-fpp.column.<col>' must be a floating point
   *    number in the open interval (0, 1).
   * Returns true if all present properties are valid; otherwise appends an error
   * message to 'errMsg' and returns false.
   */
  public static boolean validateParquetBloomFilterProperties(
      Map<String, String> tblProperties, StringBuilder errMsg) {
    String maxBytesProp = tblProperties.get(IcebergTable.PARQUET_BLOOM_FILTER_MAX_BYTES);
    if (maxBytesProp != null) {
      Integer maxBytes = Ints.tryParse(maxBytesProp.trim());
      if (maxBytes == null || maxBytes <= 0) {
        errMsg.append("Invalid value for ")
            .append(IcebergTable.PARQUET_BLOOM_FILTER_MAX_BYTES)
            .append(": '").append(maxBytesProp)
            .append("'. It must be a positive 32-bit integer.");
        return false;
      }
    }
    for (Map.Entry<String, String> entry : tblProperties.entrySet()) {
      String key = entry.getKey();
      if (key.startsWith(IcebergTable.PARQUET_BLOOM_FILTER_NDV_PREFIX)) {
        Long ndv = Longs.tryParse(entry.getValue().trim());
        if (ndv == null || ndv <= 0) {
          errMsg.append("Invalid value for ").append(key).append(": '")
              .append(entry.getValue()).append("'. It must be a positive integer.");
          return false;
        }
      } else if (key.startsWith(IcebergTable.PARQUET_BLOOM_FILTER_FPP_PREFIX)) {
        Double fpp = Doubles.tryParse(entry.getValue().trim());
        if (fpp == null || fpp <= 0.0 || fpp >= 1.0) {
          errMsg.append("Invalid value for ").append(key).append(": '")
              .append(entry.getValue())
              .append("'. It must be a floating point number in the range (0, 1).");
          return false;
        }
      }
    }
    return true;
  }

  /**
   * Adds an analysis warning to 'analyzer' if 'table' carries invalid Iceberg-native
   * Parquet Bloom filter properties. Such properties may have been set by another
   * engine without going through Impala's CREATE/ALTER validation; Impala ignores them
   * (rather than fixing them up) on write, so this surfaces a warning instead of
   * silently dropping them in the write path (see FeIcebergTable). Meant to be called
   * during analysis of statements that write Iceberg data files (INSERT, UPDATE,
   * MERGE, OPTIMIZE). IMPALA-12700.
   */
  public static void warnIfInvalidParquetBloomFilterProperties(
      FeIcebergTable table, Analyzer analyzer) {
    Map<String, String> tblProperties = table.getMetaStoreTable().getParameters();
    StringBuilder errMsg = new StringBuilder();
    if (hasParquetBloomFilterProperties(tblProperties)
        && !validateParquetBloomFilterProperties(tblProperties, errMsg)) {
      analyzer.addWarning(
          "Ignoring invalid Iceberg Parquet Bloom filter properties: " + errMsg);
    }
  }

  /**
   * Builds the map of column name -> Parquet Bloom filter bitset size (in bytes) for
   * an Iceberg table, based on the Iceberg-native Bloom filter table properties. Only
   * columns with 'write.parquet.bloom-filter-enabled.column.<col>'='true' are
   * included. The bitset size is derived from the expected number of distinct values
   * (NDV) and the false positive probability (FPP), capped by
   * 'write.parquet.bloom-filter-max-bytes' (default 1 MiB):
   *  - The NDV is taken from 'write.parquet.bloom-filter-ndv.column.<col>' if set,
   *    otherwise from 'ndvStatsResolver' (typically the column's computed stats), if
   *    available.
   *  - If the NDV is known, the size is min(optimalByteSize(ndv, fpp), maxBytes);
   *    otherwise the size is maxBytes (matching parquet-java, which allocates the
   *    maximum size when the NDV is unknown).
   * Column names are lowercased to match Impala's column descriptors. Returns an
   * empty map if no columns are enabled, or null (appending a message to 'errMsg') if
   * any property value is invalid. 'ndvStatsResolver' may be null and, when provided,
   * is queried with the lowercased column name; it should return the column's NDV
   * statistic or null/<=0 if unknown.
   */
  public static Map<String, Long> getIcebergParquetBloomFilterColumns(
      Map<String, String> tblProperties, Function<String, Long> ndvStatsResolver,
      StringBuilder errMsg) {
    if (!validateParquetBloomFilterProperties(tblProperties, errMsg)) return null;

    long maxBytes = IcebergTable.DEFAULT_PARQUET_BLOOM_FILTER_MAX_BYTES;
    String maxBytesProp = tblProperties.get(IcebergTable.PARQUET_BLOOM_FILTER_MAX_BYTES);
    if (maxBytesProp != null) {
      // Validated above to be a positive 32-bit integer.
      maxBytes = Ints.tryParse(maxBytesProp.trim());
    }
    maxBytes = clampAndRoundBloomFilterBytes(maxBytes);

    Map<String, Long> result = new HashMap<>();
    for (Map.Entry<String, String> entry : tblProperties.entrySet()) {
      String key = entry.getKey();
      if (!key.startsWith(IcebergTable.PARQUET_BLOOM_FILTER_ENABLED_PREFIX)) continue;
      if (!Boolean.parseBoolean(entry.getValue().trim())) continue;
      // The column name as written in the property, used to look up the matching
      // ndv/fpp properties (Iceberg matches these case-sensitively).
      String rawCol =
          key.substring(IcebergTable.PARQUET_BLOOM_FILTER_ENABLED_PREFIX.length());
      // The key used in the result map must match the BE column writer's column name,
      // which is the lowercased Impala column name.
      String colName = rawCol.trim().toLowerCase();
      if (colName.isEmpty()) continue;

      long size = maxBytes;
      long ndv = resolveBloomFilterNdv(tblProperties, rawCol, colName, ndvStatsResolver);
      if (ndv > 0) {
        double fpp = getColumnBloomFilterFpp(tblProperties, rawCol);
        size = Math.min(optimalParquetBloomFilterByteSize(ndv, fpp), maxBytes);
      }
      result.put(colName, clampAndRoundBloomFilterBytes(size));
    }
    return result;
  }

  /**
   * Resolves the expected number of distinct values for a Bloom filter column: the
   * explicit 'write.parquet.bloom-filter-ndv.column.<rawCol>' property if present,
   * else the value returned by 'ndvStatsResolver' for 'lowerCol'. Returns -1 if the
   * NDV is unknown.
   */
  private static long resolveBloomFilterNdv(Map<String, String> tblProperties,
      String rawCol, String lowerCol, Function<String, Long> ndvStatsResolver) {
    String ndvProp =
        tblProperties.get(IcebergTable.PARQUET_BLOOM_FILTER_NDV_PREFIX + rawCol);
    if (ndvProp != null) {
      Long ndv = Longs.tryParse(ndvProp.trim());
      if (ndv != null && ndv > 0) return ndv;
    }
    if (ndvStatsResolver != null) {
      Long statsNdv = ndvStatsResolver.apply(lowerCol);
      if (statsNdv != null && statsNdv > 0) return statsNdv;
    }
    return -1;
  }

  /**
   * Returns the false positive probability for a Bloom filter column: the explicit
   * 'write.parquet.bloom-filter-fpp.column.<rawCol>' property if valid, else the
   * Iceberg default (0.01).
   */
  private static double getColumnBloomFilterFpp(Map<String, String> tblProperties,
      String rawCol) {
    String fppProp =
        tblProperties.get(IcebergTable.PARQUET_BLOOM_FILTER_FPP_PREFIX + rawCol);
    if (fppProp != null) {
      Double fpp = Doubles.tryParse(fppProp.trim());
      if (fpp != null && fpp > 0.0 && fpp < 1.0) return fpp;
    }
    return IcebergTable.DEFAULT_PARQUET_BLOOM_FILTER_FPP;
  }

  public static Set<Long> currentAncestorIds(Table table) {
    Set<Long> ret = new HashSet<>();
    Snapshot snapshot = table.currentSnapshot();
    while (snapshot != null) {
      ret.add(snapshot.snapshotId());
      Long parentId = snapshot.parentId();
      if (parentId == null) break;
      snapshot = table.snapshot(parentId);
    }
    return ret;
  }

  public static ByteBuffer createFbIcebergPartition(
      Table iceApiTbl, ContentFile cf) {
    FlatBufferBuilder fbb = new FlatBufferBuilder();
    PartitionSpec spec = iceApiTbl.specs().get(cf.specId());
    int partKeysOffset = -1;
    if (spec != null && !spec.fields().isEmpty()) {
      partKeysOffset = createPartitionKeys(fbb, spec, cf);
    }
    FbIcebergPartition.startFbIcebergPartition(fbb);
    FbIcebergPartition.addSpecId(fbb, cf.specId());
    if (partKeysOffset != -1) {
      FbIcebergPartition.addPartitionKeys(fbb, partKeysOffset);
    }
    int iceOffset = FbIcebergPartition.endFbIcebergPartition(fbb);
    fbb.finish(iceOffset);
    ByteBuffer bb = fbb.dataBuffer().slice();
    ByteBuffer compressedBb = ByteBuffer.allocate(bb.capacity());
    compressedBb.put(bb);
    return (ByteBuffer)compressedBb.flip();
  }

  /**
   * Creates a FbSplitFileMetadata object that contains Iceberg file metadata in a
   * denormalized way: it includes the partition metadata as well in the file descriptor.
   */
  public static FbSplitFileMetadata transformFileMetadata(IcebergFileDescriptor fileDesc,
        ByteBuffer partitionBuf) {
    FbIcebergPartition partition =
        FbIcebergPartition.getRootAsFbIcebergPartition(partitionBuf.duplicate());
    FbIcebergMetadata iceMetadata = fileDesc.getFbFileMetadata().icebergMetadata();
    FlatBufferBuilder fbb = new FlatBufferBuilder();
    int partitionKeysOffset = copyPartitionKeys(fbb, partition);

    FbIcebergSplitMetadata.startFbIcebergSplitMetadata(fbb);
    FbIcebergSplitMetadata.addFileFormat(fbb, iceMetadata.fileFormat());
    FbIcebergSplitMetadata.addDataSequenceNumber(fbb, iceMetadata.dataSequenceNumber());
    FbIcebergSplitMetadata.addFirstRowId(fbb, iceMetadata.firstRowId());
    FbIcebergSplitMetadata.addSpecId(fbb, partition.specId());
    if (partitionKeysOffset != -1) {
      FbIcebergSplitMetadata.addPartitionKeys(fbb, partitionKeysOffset);
    }
    int iceOffset = FbIcebergSplitMetadata.endFbIcebergSplitMetadata(fbb);
    fbb.finish(FbSplitFileMetadata.createFbSplitFileMetadata(fbb, iceOffset));
    ByteBuffer bb = fbb.dataBuffer().slice();
    ByteBuffer resultBb = ByteBuffer.allocate(bb.capacity());
    resultBb.put(bb);
    return FbSplitFileMetadata.getRootAsFbSplitFileMetadata((ByteBuffer)resultBb.flip());
  }

  private static int copyPartitionKeys(FlatBufferBuilder fbb,
      FbIcebergPartition partition) {
    if (partition.partitionKeysLength() == 0) {
      return -1;
    }
    int[] partitionKeyOffsets = new int[partition.partitionKeysLength()];
    for (int i = 0; i < partition.partitionKeysLength(); i++) {
      FbIcebergPartitionTransformValue origKey = partition.partitionKeys(i);

      int transformValueOffset = -1;
      ByteBuffer buf = origKey.transformValueAsByteBuffer();
      if (buf != null) {
        byte[] bytes = new byte[buf.remaining()];
        buf.get(bytes);
        transformValueOffset = FbIcebergPartitionTransformValue
            .createTransformValueVector(fbb, bytes);
      }

      partitionKeyOffsets[i] =
          FbIcebergPartitionTransformValue.createFbIcebergPartitionTransformValue(
              fbb,
              origKey.transformType(),
              origKey.transformParam(),
              transformValueOffset,
              origKey.sourceId());
    }
    return FbIcebergSplitMetadata.createPartitionKeysVector(fbb, partitionKeyOffsets);
  }

  /**
   * Extracts metadata from Iceberg data file object 'cf'. Such metadata is the file
   * format of the data file, also the partition information the data file belongs.
   * It creates a flatbuffer so it can be passed between machines and processes without
   * further de/serialization.
   */
  public static FbFileMetadata createIcebergMetadata(
      Table iceApiTbl, ContentFile cf, int partId) {
    FlatBufferBuilder fbb = new FlatBufferBuilder();
    int iceOffset = createIcebergMetadata(iceApiTbl, fbb, cf, partId);
    fbb.finish(FbFileMetadata.createFbFileMetadata(fbb, iceOffset));
    ByteBuffer bb = fbb.dataBuffer().slice();
    ByteBuffer compressedBb = ByteBuffer.allocate(bb.capacity());
    compressedBb.put(bb);
    return FbFileMetadata.getRootAsFbFileMetadata((ByteBuffer)compressedBb.flip());
  }

  private static int createIcebergMetadata(Table iceApiTbl, FlatBufferBuilder fbb,
      ContentFile cf, int partId) {
    int eqFieldIdsOffset = -1;
    List<Integer> eqFieldIds = cf.equalityFieldIds();
    if (eqFieldIds != null && !eqFieldIds.isEmpty()) {
      eqFieldIdsOffset = FbIcebergMetadata.createEqualityFieldIdsVector(fbb,
          eqFieldIds.stream().mapToInt(i -> i).sorted().toArray());
    }
    FbIcebergMetadata.startFbIcebergMetadata(fbb);
    byte fileFormat = -1;
    if (cf.format() == FileFormat.PARQUET) fileFormat = FbIcebergDataFileFormat.PARQUET;
    else if (cf.format() == FileFormat.ORC) fileFormat = FbIcebergDataFileFormat.ORC;
    else if (cf.format() == FileFormat.AVRO) fileFormat = FbIcebergDataFileFormat.AVRO;
    else if (cf.format() == FileFormat.PUFFIN) fileFormat =
        FbIcebergDataFileFormat.PUFFIN;
    if (fileFormat != -1) {
      FbIcebergMetadata.addFileFormat(fbb, fileFormat);
    }
    FbIcebergMetadata.addRecordCount(fbb, cf.recordCount());
    if (cf.dataSequenceNumber() != null) {
      FbIcebergMetadata.addDataSequenceNumber(fbb, cf.dataSequenceNumber());
    } else {
      // According to comments from the Iceberg code, data sequence numbers could be null
      // when files were written with "older" Iceberg versions. Quote from the code
      // comments of Iceberg's ContentFile.dataSequenceNumber():
      // "This method can return null if the data sequence number is unknown. This may
      // happen while reading a v2 manifest that did not persist the data sequence number
      // for manifest entries with status DELETED (older Iceberg versions)."
      FbIcebergMetadata.addDataSequenceNumber(fbb, -1l);
    }
    if (eqFieldIdsOffset != -1) {
      FbIcebergMetadata.addEqualityFieldIds(fbb, eqFieldIdsOffset);
    }
    FbIcebergMetadata.addPartId(fbb, partId);
    FbIcebergMetadata.addFirstRowId(fbb,
        cf.firstRowId() != null ? cf.firstRowId() : -1L);
    return FbIcebergMetadata.endFbIcebergMetadata(fbb);
  }

  private static int createPartitionKeys(FlatBufferBuilder fbb,
      PartitionSpec spec, ContentFile cf) {
    Preconditions.checkState(spec.fields().size() == cf.partition().size());
    int[] partitionKeyOffsets = new int[spec.fields().size()];
    for (int i = 0; i < spec.fields().size(); ++i) {
      partitionKeyOffsets[i] =
          createPartitionTransformValue(fbb, spec, cf, i);
    }
    return FbIcebergPartition.createPartitionKeysVector(fbb, partitionKeyOffsets);
  }

  private static int createPartitionTransformValue(
      FlatBufferBuilder fbb, PartitionSpec spec, ContentFile cf, int fieldIndex) {
    PartitionField field = spec.fields().get(fieldIndex);
    Pair<Byte, Integer> transform = getFbTransform(spec.schema(), field);
    int valueOffset = -1;
    if (transform.first != FbIcebergTransformType.VOID) {
      Object partValue = cf.partition().get(fieldIndex, Object.class);
      String partValueString;
      if (partValue != null) {
        if (partValue instanceof ByteBuffer) {
          // For BINARY type, we need to encode the byte buffer to base64 string, so
          // TextConverter::WriteSlot in be/src/exec/text-converter.inline.h can decode
          // it back correctly.
          ByteBuffer buffer = (ByteBuffer) partValue;
          byte[] bytes = new byte[buffer.remaining()];
          buffer.duplicate().get(bytes);
          partValueString = Base64.getEncoder().encodeToString(bytes);
        } else {
          partValueString = partValue.toString();
        }
      } else {
        // This needs to be consistent with getPartitionValue().
        partValueString = MetaStoreUtil.DEFAULT_NULL_PARTITION_KEY_VALUE;
      }
      valueOffset = fbb.createString(partValueString);
    }
    FbIcebergPartitionTransformValue.startFbIcebergPartitionTransformValue(fbb);
    FbIcebergPartitionTransformValue.addTransformType(fbb, transform.first);
    if (transform.second != null) {
      FbIcebergPartitionTransformValue.addTransformParam(fbb, transform.second);
    }
    if (valueOffset != -1) {
      FbIcebergPartitionTransformValue.addTransformValue(fbb, valueOffset);
    }
    FbIcebergPartitionTransformValue.addSourceId(fbb, field.sourceId());
    return FbIcebergPartitionTransformValue.endFbIcebergPartitionTransformValue(fbb);
  }

  private static Pair<Byte, Integer> getFbTransform(Schema schema,
      PartitionField field) {
    return PartitionSpecVisitor.visit(
      schema, field, new PartitionSpecVisitor<Pair<Byte, Integer>>() {
      @Override
      public Pair<Byte, Integer> identity(String sourceName, int sourceId) {
        return new Pair<>(FbIcebergTransformType.IDENTITY, null);
      }

      @Override
      public Pair<Byte, Integer> bucket(String sourceName, int sourceId,
          int numBuckets) {
        return new Pair<>(FbIcebergTransformType.BUCKET, numBuckets);
      }

      @Override
      public Pair<Byte, Integer> truncate(String sourceName, int sourceId,
          int width) {
        return new Pair<>(FbIcebergTransformType.TRUNCATE, width);
      }

      @Override
      public Pair<Byte, Integer> year(String sourceName, int sourceId) {
        return new Pair<>(FbIcebergTransformType.YEAR, null);
      }

      @Override
      public Pair<Byte, Integer> month(String sourceName, int sourceId) {
        return new Pair<>(FbIcebergTransformType.MONTH, null);
      }

      @Override
      public Pair<Byte, Integer> day(String sourceName, int sourceId) {
        return new Pair<>(FbIcebergTransformType.DAY, null);
      }

      @Override
      public Pair<Byte, Integer> hour(String sourceName, int sourceId) {
        return new Pair<>(FbIcebergTransformType.HOUR, null);
      }

      @Override
      public Pair<Byte, Integer> alwaysNull(int fieldId, String sourceName,
          int sourceId) {
        return new Pair<>(FbIcebergTransformType.VOID, null);
      }
    });
  }

  /**
   * Returns the partition transform type used for this column in the given spec.
   * Returns TIcebergPartitionTransformType.VOID if the column is not used as a
   * partitioning column.
   */
  public static TIcebergPartitionTransformType getPartitionTransformType(
      IcebergColumn column,
      IcebergPartitionSpec spec) {
    if (!spec.hasPartitionFields()) return TIcebergPartitionTransformType.VOID;
    for (IcebergPartitionField partField : spec.getIcebergPartitionFields()) {
      if (partField.getTransformType() == TIcebergPartitionTransformType.VOID) continue;
      if (column.getFieldId() == partField.getSourceId()) {
        return partField.getTransformType();
      }
    }
    return TIcebergPartitionTransformType.VOID;
  }

  /**
   * Returns the ids of the fields that are the sources of partition fields in any
   * partition spec of 'table'.
   */
  public static Set<Integer> getPartitionSourceIds(FeIcebergTable table) {
    Set<Integer> ret = new HashSet<>();
    for (IcebergPartitionSpec spec : table.getPartitionSpecs()) {
      if (!spec.hasPartitionFields()) continue;
      for (IcebergPartitionField field : spec.getIcebergPartitionFields()) {
        if (field.getTransformType() != TIcebergPartitionTransformType.VOID) {
          ret.add(field.getSourceId());
        }
      }
    }
    return ret;
  }

  public static boolean isPartitionColumn(IcebergColumn column,
      IcebergPartitionSpec spec) {
    return getPartitionTransformType(column, spec) != TIcebergPartitionTransformType.VOID;
  }

  /**
   * Compose Iceberg catalog properties from Hadoop Configuration.
   */
  public static Map<String, String> composeCatalogProperties() {
    Configuration conf = FileSystemUtil.getConfiguration();
    Map<String, String> props = new HashMap<>();
    List<String> configKeys = new ArrayList<>(Arrays.asList(
        CatalogProperties.FILE_IO_IMPL, CatalogProperties.IO_MANIFEST_CACHE_ENABLED,
        CatalogProperties.IO_MANIFEST_CACHE_EXPIRATION_INTERVAL_MS,
        CatalogProperties.IO_MANIFEST_CACHE_MAX_TOTAL_BYTES,
        CatalogProperties.IO_MANIFEST_CACHE_MAX_CONTENT_LENGTH,
        ICEBERG_REST_URI, ICEBERG_REST_USER_ID, ICEBERG_REST_USER_SECRET,
        ICEBERG_REST_WAREHOUSE_LOCATION));

    for (String key : configKeys) {
      String val = conf.get("iceberg." + key);
      if (val != null) {
        props.put(key, val);
      }
    }

    if (!props.containsKey(CatalogProperties.FILE_IO_IMPL)) {
      // Manifest caching only enabled if "io-impl" is specified. Default to HadoopFileIO
      // if non-existent.
      props.put(CatalogProperties.FILE_IO_IMPL, HadoopFileIO.class.getName());
    }

    return props;
  }

  public static FbIcebergDeletionVector createFbIcebergDeletionVector(
      String path, long contentOffset, long contentSizeInBytes,
      long referencedDataFileHashHigh, long referencedDataFileHashLow,
      long recordCount) {
    FlatBufferBuilder fbb = new FlatBufferBuilder();
    int pathOffset = fbb.createString(path);

    fbb.finish(
        FbIcebergDeletionVector.createFbIcebergDeletionVector(fbb, pathOffset,
            contentOffset, contentSizeInBytes, referencedDataFileHashHigh,
            referencedDataFileHashLow, recordCount, 0, 0, 0));
    ByteBuffer bb = fbb.dataBuffer().slice();
    ByteBuffer compressedBb = ByteBuffer.allocate(bb.capacity());
    compressedBb.put(bb);
    return FbIcebergDeletionVector.getRootAsFbIcebergDeletionVector(
        compressedBb.flip());
  }

  /**
   * Checks the table before insert for unsupported types and file formats.
   */
  public static void validateIcebergTableForInsert(FeIcebergTable iceTable)
      throws AnalysisException {
    for (Types.NestedField field : iceTable.getIcebergSchema().columns()) {
      org.apache.iceberg.types.Type iceType = field.type();
      if (iceType.isPrimitiveType() && iceType instanceof Types.TimestampType) {
        Types.TimestampType tsType = (Types.TimestampType)iceType;
        if (tsType.shouldAdjustToUTC()) {
          throw new AnalysisException("The Iceberg table has a TIMESTAMPTZ " +
              "column that Impala cannot write.");
        }
      }
    }
    for (Column c : iceTable.getColumns()) {
      if (c.getType().isComplexOrVariantType()) {
        throw new AnalysisException(String.format("Impala does not support writing " +
                "tables with complex types. Table '%s' has column '%s' " +
                "with type: %s", iceTable.getFullName(), c.getName(),
            c.getType().toSql()));
      }
    }
    if (iceTable.getIcebergFileFormat() != TIcebergFileFormat.PARQUET) {
      throw new AnalysisException(String.format("Impala can only write Parquet data " +
              "files, while table '%s' expects '%s' data files.",
          iceTable.getFullName(), iceTable.getIcebergFileFormat().toString()));
    }
    validateNoUuidPartitionSources(iceTable);
  }

  /**
   * Rejects a write to an Iceberg table with a UUID source column in a non-void
   * partition field of the default partition spec. A void transform writes no
   * partition value, so it is allowed.
   */
  private static void validateNoUuidPartitionSources(FeIcebergTable iceTable)
      throws AnalysisException {
    IcebergPartitionSpec spec = iceTable.getDefaultPartitionSpec();
    if (spec == null) return;
    Schema schema = iceTable.getIcebergSchema();
    for (IcebergPartitionField field : spec.getIcebergPartitionFields()) {
      if (field.getTransformType() == TIcebergPartitionTransformType.VOID) continue;
      Types.NestedField sourceField = schema.findField(field.getSourceId());
      if (sourceField == null
          || sourceField.type().typeId() != Type.TypeID.UUID) {
        continue;
      }
      throw new AnalysisException(String.format("Impala does not support writing to " +
          "table '%s' with a partition on UUID column '%s'.",
          iceTable.getFullName(), sourceField.name()));
    }
  }

  /**
   * Rejects statements that rewrite data files of an Iceberg table (UPDATE, MERGE,
   * OPTIMIZE) when a column is UUID. INSERT and CTAS are allowed by
   * {@link #validateIcebergTableForInsert}.
   */
  public static void validateNoUuidColumnsForRewrite(FeIcebergTable iceTable)
      throws AnalysisException {
    for (Column c : iceTable.getColumns()) {
      if (c.getType().containsUuid()) {
        throw new AnalysisException(String.format("Impala does not support writing " +
                "UUID columns. Table '%s' has column '%s' with type: %s",
            iceTable.getFullName(), c.getName(), c.getType().toSql()));
      }
    }
  }

  /**
   * Returns the default expression for an unmentioned Iceberg column during DML.
   * If a write-default is defined in the Iceberg schema metadata, parses and returns it
   * as a LiteralExpr. Falls back to a typed NullLiteral if no write-default is available.
   */
  public static Expr resolveWriteDefault(Column column) throws AnalysisException {
    if (!(column instanceof IcebergColumn)) {
      return NullLiteral.create(column.getType());
    }
    IcebergColumn iceCol = (IcebergColumn) column;
    String writeDefault = iceCol.getWriteDefault();

    if (writeDefault != null) {
      org.apache.impala.catalog.Type colType = column.getType();
      // Reject TIMESTAMP - LiteralExpr doesn't support it
      if (colType.isTimestamp()) {
        throw new AnalysisException(
            "Iceberg write-default values for TIMESTAMP type are not supported. " +
            "Please specify value for column '" + column.getName() + "' explicitly.");
      }
      // Reject BINARY
      if (colType.isBinary()) {
        throw new AnalysisException(
            "Iceberg write-default values for BINARY/FIXED types are not supported. " +
            "Please specify value for column '" + column.getName() + "' explicitly.");
      }
      // Reject UUID
      if (colType.isUuid()) {
        throw new AnalysisException(
            "Iceberg write-default values for UUID types are not supported. " +
            "Please specify value for column '" + column.getName() + "' explicitly.");
      }
      // Reject GEOMETRY
      if (colType.isGeometry()) {
        throw new AnalysisException(
            "Iceberg write-default values for GEOMETRY types are not supported. " +
            "Please specify value for column '" + column.getName() + "' explicitly.");
      }

      try {
        return LiteralExpr.createFromUnescapedStr(writeDefault, colType);
      } catch (AnalysisException e) {
        throw new AnalysisException("Failed to parse write-default value '" +
            writeDefault + "' for column '" + column.getName() + "': " +
            e.getMessage() + ". Please specify value explicitly.");
      }
    }
    return NullLiteral.create(column.getType());
  }

  /**
   * Creates partition key expressions in the order of Iceberg partition spec fields.
   */
  public static void populatePartitionExprs(Analyzer analyzer,
      List<Expr> widestTypeExprList, List<Column> selectExprTargetColumns,
      List<Expr> selectListExprs, FeIcebergTable targetTable,
      List<Expr> outPartitionExprs, List<Integer> outPartitionColPos)
      throws AnalysisException {
    Preconditions.checkNotNull(outPartitionExprs);
    Preconditions.checkState(outPartitionExprs.isEmpty());
    Preconditions.checkState(outPartitionColPos == null || outPartitionColPos.isEmpty());
    IcebergPartitionSpec icebergPartSpec = targetTable.getDefaultPartitionSpec();
    if (!icebergPartSpec.hasPartitionFields()) return;
    String tableName = targetTable.getFullName();
    for (IcebergPartitionField partField : icebergPartSpec.getIcebergPartitionFields()) {
      if (partField.getTransformType() == TIcebergPartitionTransformType.VOID) continue;
      for (int i = 0; i < selectListExprs.size(); ++i) {
        IcebergColumn targetColumn = (IcebergColumn)selectExprTargetColumns.get(i);
        if (targetColumn.getFieldId() != partField.getSourceId()) continue;
        // widestTypeExpr is the widest type expression for column i
        Expr widestTypeExpr =
            (widestTypeExprList != null) ? widestTypeExprList.get(i) : null;
        Expr icebergPartitionTransformExpr = getIcebergPartitionTransformExpr(analyzer,
            tableName, partField, targetColumn, selectListExprs.get(i), widestTypeExpr);
        outPartitionExprs.add(icebergPartitionTransformExpr);
        if (outPartitionColPos != null) {
          outPartitionColPos.add(targetColumn.getPosition());
        }
        break;
      }
    }
  }

  private static Expr getIcebergPartitionTransformExpr(Analyzer analyzer,
      String targetTableName, IcebergPartitionField partField, IcebergColumn targetColumn,
      Expr sourceExpr, Expr widestTypeExpr) throws AnalysisException {
    Preconditions.checkState(targetColumn.getFieldId() == partField.getSourceId());
    Expr compatibleExpr = StatementBase.checkTypeCompatibility(targetTableName,
        targetColumn, sourceExpr, analyzer, widestTypeExpr);
    Expr ret = IcebergUtil.getIcebergPartitionTransformExpr(partField, compatibleExpr);
    ret.analyze(analyzer);
    return ret;
  }

  /**
   * Returns the partition transform expression. E.g. if the partition transform is DAY,
   * it returns 'to_date(compatibleExpr)'. If the partition transform is BUCKET,
   * it returns 'iceberg_bucket_transform(compatibleExpr, transformParam)'.
   */
  private static Expr getIcebergPartitionTransformExpr(IcebergPartitionField partField,
                                                Expr compatibleExpr) {
    String funcNameStr = transformTypeToFunctionName(partField.getTransformType());
    if (funcNameStr == null || funcNameStr.equals("")) return compatibleExpr;
    FunctionName fnName = new FunctionName(BuiltinsDb.NAME, funcNameStr);
    List<Expr> paramList = new ArrayList<>();
    paramList.add(compatibleExpr);
    Integer transformParam = partField.getTransformParam();
    if (transformParam != null) {
      paramList.add(NumericLiteral.create(transformParam));
    }
    if (partField.getTransformType() == TIcebergPartitionTransformType.MONTH) {
      paramList.add(new StringLiteral("yyyy-MM"));
    }
    else if (partField.getTransformType() == TIcebergPartitionTransformType.HOUR) {
      paramList.add(new StringLiteral("yyyy-MM-dd-HH"));
    }
    FunctionCallExpr fnCall = new FunctionCallExpr(fnName, new FunctionParams(paramList));
    fnCall.setIsInternalFnCall(true);
    return fnCall;
  }

  /**
   * Returns the builtin function to use for the given partition transform.
   */
  private static String transformTypeToFunctionName(
      TIcebergPartitionTransformType transformType) {
    switch (transformType) {
      case IDENTITY: return "";
      case HOUR:
      case MONTH: return "from_timestamp";
      case DAY: return "to_date";
      case YEAR: return "year";
      case BUCKET: return "iceberg_bucket_transform";
      case TRUNCATE: return "iceberg_truncate_transform";
    }
    return "";
  }

  public static TIcebergDeletionVector createTIcebergDeletionVector(
      DeleteFile delFile) {
    Preconditions.checkState(delFile.content() == FileContent.POSITION_DELETES);
    Preconditions.checkState(delFile.format() == FileFormat.PUFFIN);
    TIcebergDeletionVector dv = new TIcebergDeletionVector(
        delFile.location(),
        delFile.contentOffset(), delFile.contentSizeInBytes());
    dv.setRecord_count(delFile.recordCount());
    return dv;
  }

  /**
   * This is a helper class for converting the value of the
   * 'impala.computeStatsSnapshotIds' table property to a Map representation and back.
   *
   * In the case of Iceberg tables, for each column with HMS stats, this property stores
   * the snapshot id for which stats have been computed. It is a comma-separated list of
   * values of the form "fieldIdRangeStart[-fieldIdRangeEndIncl]:snapshotId". The fieldId
   * part may be a single value or a contiguous, inclusive range.
   */
  public static class ComputeStatsSnapshotPropertyConverter {
    public static TreeMap<Integer, Long> stringToMap(String snapshotIds) {
      TreeMap<Integer, Long> res = new TreeMap<Integer, Long>();
      if (snapshotIds == null) return res;

      String[] columns = snapshotIds.split(",");

      for (String column : columns) {
        String[] colIdAndSnapshotId = column.split(":");
        if (colIdAndSnapshotId.length != 2) {
          return logAndReturnEmptyMap(snapshotIds);
        }

        try {
          String colStr = colIdAndSnapshotId[0];
          Long snapshotId = Long.parseLong(colIdAndSnapshotId[1]);

          String[] colRange = colStr.split("-");
          if (colRange.length == 1) {
            res.put(Integer.parseInt(colRange[0]), snapshotId);
          } else if (colRange.length == 2) {
            int rangeStart = Integer.parseInt(colRange[0]);
            int rangeEnd = Integer.parseInt(colRange[1]);
            for (int colId = rangeStart; colId <= rangeEnd; ++colId) {
              res.put(colId, snapshotId);
            }
          } else {
            return logAndReturnEmptyMap(snapshotIds);
          }
        } catch (NumberFormatException e) {
          return logAndReturnEmptyMap(snapshotIds);
        }
      }

      return res;
    }

    public static String mapToString(TreeMap<Integer, Long> colAndSnapshotIds) {
      ConversionState state = new ConversionState();

      for (Map.Entry<Integer, Long> entry : colAndSnapshotIds.entrySet()) {
        int col = entry.getKey();
        long snapshotId = entry.getValue();

        if (state.canContinueRange(col, snapshotId)) {
          state.extendRange();
        } else {
          state.flushRange();
          state.initNewRange(col, snapshotId);
        }
      }
      state.flushRange();

      return state.getResult();
    }

    private static TreeMap<Integer, Long> logAndReturnEmptyMap(String snapshotIdsStr) {
      LOG.warn(String.format(
          "Invalid value for table property '%s': \"%s\". Ignoring it.",
          IcebergTable.COMPUTE_STATS_SNAPSHOT_IDS, snapshotIdsStr));
      return new TreeMap<>();
    }

    private static class ConversionState {
      // Intentionally not using -1 as that is the snapshot ID of empty tables.
      private static final int INVALID = -10;
      private int colRangeStart_ = INVALID;
      private int lastCol_ = INVALID;
      private long lastSnapshotId_ = INVALID;
      private final StringBuilder sb_ = new StringBuilder();

      private boolean canContinueRange(int col, long snapshotId) {
        return lastCol_ != INVALID && lastSnapshotId_ != INVALID
            && lastSnapshotId_ == snapshotId && (lastCol_ + 1 == col);
      }

      private void extendRange() {
        ++lastCol_;
      }

      private void flushRange() {
        if (colRangeStart_ != INVALID) {
          sb_.append(colRangeStart_);
          if (lastCol_ != colRangeStart_) sb_.append("-").append(lastCol_);
          sb_.append(":").append(lastSnapshotId_);
        }
      }

      private void initNewRange(int col, long snapshotId) {
        if (colRangeStart_ != INVALID) sb_.append(",");
        colRangeStart_ = col;
        lastCol_ = col;
        lastSnapshotId_ = snapshotId;
      }

      private String getResult() {
        return sb_.toString();
      }
    }
  }

  public static void addRowLineageExprs(Analyzer analyzer, TableRef tableRef,
      List<Expr> resultExprs) throws AnalysisException {
    FeIcebergTable table = (FeIcebergTable) tableRef.getTable();
    if (table.getFormatVersion() < FORMAT_VERSION_3) return;
    resultExprs.add(getAnalyzedRowIdExpr(analyzer, tableRef));
    resultExprs.add(getAnalyzedLastUpdatedSeqNoExpr(analyzer, tableRef));
    Preconditions.checkState(resultExprs.size() == table.getColumns().size());
  }

  /**
   * Builds an unanalyzed expression equivalent to:
   *   COALESCE(_file_row_id, ICEBERG__FIRST__ROW__ID + FILE__POSITION)
   */
  public static Expr buildRowIdExpr(String tableAlias) {
    SlotRef fileRowId = new SlotRef(
        Path.createRawPath(tableAlias, "_file_row_id"));
    SlotRef firstRowId = new SlotRef(
        Path.createRawPath(tableAlias, "ICEBERG__FIRST__ROW__ID"));
    SlotRef filePosition = new SlotRef(
        Path.createRawPath(tableAlias, "FILE__POSITION"));
    Expr addExpr = new ArithmeticExpr(
        ArithmeticExpr.Operator.ADD, firstRowId, filePosition);
    FunctionCallExpr fnCall = new FunctionCallExpr(
        "coalesce", Arrays.asList(fileRowId, addExpr));
    fnCall.setIsInternalFnCall(true);
    return fnCall;
  }

  /**
   * Builds an unanalyzed expression equivalent to:
   *   COALESCE(_file_last_updated_sequence_number, ICEBERG__DATA__SEQUENCE__NUMBER)
   */
  public static Expr buildLastUpdatedSeqNoExpr(String tableAlias) {
    SlotRef fileLastUpdatedSeqNo = new SlotRef(
        Path.createRawPath(tableAlias, "_file_last_updated_sequence_number"));
    SlotRef dataSeqNo = new SlotRef(
        Path.createRawPath(tableAlias, "ICEBERG__DATA__SEQUENCE__NUMBER"));
    FunctionCallExpr fnCall = new FunctionCallExpr(
        "coalesce", Arrays.asList(fileLastUpdatedSeqNo, dataSeqNo));
    fnCall.setIsInternalFnCall(true);
    return fnCall;
  }

  /**
   * Returns COALESCE(_file_row_id, ICEBERG__FIRST__ROW__ID + FILE__POSITION).
   */
  public static Expr getAnalyzedRowIdExpr(Analyzer analyzer, TableRef tableRef)
      throws AnalysisException {
    Expr expr = buildRowIdExpr(tableRef.getUniqueAlias());
    expr.analyze(analyzer);
    analyzer.materializeSlots(expr);
    return expr;
  }

  /**
   * Returns
   * COALESCE(_file_last_updated_sequence_number, ICEBERG__DATA__SEQUENCE__NUMBER).
   */
  public static Expr getAnalyzedLastUpdatedSeqNoExpr(Analyzer analyzer, TableRef tableRef)
      throws AnalysisException {
    Expr expr = buildLastUpdatedSeqNoExpr(tableRef.getUniqueAlias());
    expr.analyze(analyzer);
    analyzer.materializeSlots(expr);
    return expr;
  }

  /**
   * Creates a COALESCE function call with the given expressions as parameters.
   */
  private static Expr createCoalesceFn(Analyzer analyzer, Expr... exprs)
      throws AnalysisException {
    FunctionName fnName = new FunctionName(BuiltinsDb.NAME, "coalesce");
    List<Expr> paramList = new ArrayList<>();
    for (Expr expr : exprs) {
      paramList.add(expr);
    }
    FunctionCallExpr fnCall = new FunctionCallExpr(fnName, new FunctionParams(paramList));
    fnCall.setIsInternalFnCall(true);
    fnCall.analyze(analyzer);
    analyzer.materializeSlots(fnCall);
    return fnCall;
  }

  public static SlotRef createSlotRef(Analyzer analyzer, TableRef tableRef,
      String colName) throws AnalysisException {
    List<String> path = Path.createRawPath(tableRef.getUniqueAlias(), colName);
    SlotRef ref = new SlotRef(path);
    ref.analyze(analyzer);
    return ref;
  }

  /**
   * Scans all delete manifests in the given base snapshot and returns a map from
   * referenced data file path to its corresponding live DeleteFile entry.
   *
   * The live manifest entries must be used when calling RowDelta.removeDeletes() so
   * that the correct partition(), manifestLocation(), and other manifest-sourced
   * fields are present for Iceberg's ManifestFilterManager to match the entry.
   */
  public static Map<String, DeleteFile> lookupDeletionVectors(
      FeIcebergTable icebergTable, long baseSnapshotId) throws ImpalaRuntimeException {
    Table table = icebergTable.getIcebergApiTable();
    Snapshot baseSnapshot = table.snapshot(baseSnapshotId);
    if (baseSnapshot == null) {
      throw new ImpalaRuntimeException(String.format(
          "Base snapshot %d is no longer available; cannot look up deletion vectors. "
              + "The snapshot may have been expired.", baseSnapshotId));
    }
    Map<String, DeleteFile> result = new HashMap<>();
    for (ManifestFile deleteManifest : baseSnapshot.deleteManifests(table.io())) {
      try (ManifestReader<DeleteFile> manifestReader = ManifestFiles.readDeleteManifest(
          deleteManifest, table.io(), table.specs())) {
        for (DeleteFile deleteFile : manifestReader) {
          if (deleteFile.referencedDataFile() != null) {
            result.put(deleteFile.referencedDataFile(), deleteFile);
          }
        }
      } catch (IOException e) {
        throw new ImpalaRuntimeException(
            "Unable to read delete manifest while looking up deletion vectors", e);
      }
    }
    return result;
  }

  public static boolean canUsePartitionKeyScan(FeIcebergTable table,
      IcebergColumn column) {
    // We check all partition specs here. We are a bit stricter than necessary,
    // because old partition specs might no longer have any data.
    // TODO: later we could group data files (without deletes) into categories:
    // - files eligible for partition key scan
    // - files non-eligible for partition key scans
    // Then we could do the following plan:
    //              UNION  ALL
    //           /       |      \
    //         /         |        \
    //       /           |          \
    //  PARTITION     SCAN         ICEBERG
    //  KEY          WITHOUT       DELETE
    //  SCAN         DELETES        NODE
    //                              /  \
    //                             /    \
    //                           SCAN   SCAN
    //                           data   delete
    //                           files  files
    // Later PARTITION KEY SCAN could be a UNION NODE that produces the partition keys,
    // see SingleNodePlanner.createOptimizedPartitionUnionNode().
    return isIdentityPartitionedInAllSpecs(table, column);
  }

  /**
   * Returns true if 'column' is identity partitioned in every partition spec of 'table'.
   */
  public static boolean isIdentityPartitionedInAllSpecs(FeIcebergTable table,
      IcebergColumn column) {
    for (IcebergPartitionSpec spec : table.getPartitionSpecs()) {
      if (IcebergUtil.getPartitionTransformType(column, spec) !=
          TIcebergPartitionTransformType.IDENTITY) {
        return false;
      }
    }
    return true;
  }
}
