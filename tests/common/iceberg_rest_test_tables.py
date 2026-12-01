# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Definitions of the Iceberg REST catalog tables used by the REST DML tests. CREATE
TABLE is not supported for REST catalog tables, so IcebergRestCatalogTests creates the
tables declared in RestServerProperties through the REST API.

A definition is a dict with 'fields', and optionally 'partition' (partition spec
fields) and 'properties' (table properties, including 'format-version')."""


def _rest_col(field_id, name, col_type):
  return {'id': field_id, 'name': name, 'required': False, 'type': col_type}


def _rest_part(source_id, field_id, name, transform):
  return {'source-id': source_id, 'field-id': field_id, 'name': name,
          'transform': transform}


def _cols(*cols):
  return [_rest_col(i + 1, name, col_type) for i, (name, col_type) in enumerate(cols)]


def _v2(tables):
  return dict((name, dict(table, properties=dict(
      table.get('properties', {}), **{'format-version': '2'})))
      for name, table in tables.items())


def _v3(tables):
  return dict((name, dict(table, properties=dict(
      table.get('properties', {}), **{'format-version': '3'})))
      for name, table in tables.items())


def create_table_request(table_name, table):
  """Returns the REST API request that creates 'table_name' from its definition."""
  request = {
      'name': table_name,
      'schema': {'type': 'struct', 'schema-id': 0, 'fields': table['fields']},
      'properties': table.get('properties', {}),
  }
  if 'partition' in table:
    request['partition-spec'] = {'spec-id': 0, 'fields': table['partition']}
  return request


# The 'test_table' and 'partitioned_test_table' of RestServerProperties.
INSERT_TEST_TABLE = {
    'fields': [_rest_col(1, 'i', 'int')],
    'properties': {'format-version': '2'}}
PARTITIONED_INSERT_TEST_TABLE = {
    'fields': [_rest_col(1, 'i', 'int'), _rest_col(2, 'p', 'int')],
    'partition': [_rest_part(2, 1000, 'p', 'identity')],
    'properties': {'format-version': '2'}}


# Tables of iceberg-rest-update.test, adapted from iceberg-v3-update.test.
UPDATE_TEST_TABLES = _v3({
    'update_basic': {'fields': [_rest_col(1, 'i', 'int'), _rest_col(2, 's', 'string')]},
    'update_multi': {'fields': [_rest_col(1, 'i', 'int'), _rest_col(2, 's', 'string')]},
    'single_col': {'fields': [_rest_col(1, 'i', 'int')]},
    'ice_alltypes': {'fields': [
        _rest_col(1, 'bool_col', 'boolean'), _rest_col(2, 'int_col', 'int'),
        _rest_col(3, 'bigint_col', 'long'), _rest_col(4, 'float_col', 'float'),
        _rest_col(5, 'double_col', 'double'),
        _rest_col(6, 'dec_10_0_col', 'decimal(10, 0)'),
        _rest_col(7, 'dec_8_2_col', 'decimal(8, 2)'),
        _rest_col(8, 'date_col', 'date'), _rest_col(9, 'timestamp_col', 'timestamp'),
        _rest_col(10, 'string_col', 'string'), _rest_col(11, 'binary_col', 'binary')]},
    'ref_table': {'fields': [
        _rest_col(1, 'i', 'int'), _rest_col(2, 'bi', 'long'),
        _rest_col(3, 's', 'string'), _rest_col(4, 'd', 'date')]},
})


def _int_and(name, col_type):
  return [_rest_col(1, 'i', 'int'), _rest_col(2, name, col_type)]


# Mirrors the CREATE TABLE statements of iceberg-v3-update-partitions.test.
UPDATE_PARTITIONS_TEST_TABLES = _v3({
    'id_part': {
        'fields': [_rest_col(1, 'i', 'int'), _rest_col(2, 's', 'string')],
        'partition': [_rest_part(1, 1000, 'i', 'identity')]},
    'trunc_part': {
        'fields': [_rest_col(1, 'i', 'int'), _rest_col(2, 's', 'string')],
        'partition': [_rest_part(2, 1000, 's_trunc', 'truncate[1]')]},
    'multi_part': {
        'fields': [_rest_col(1, 'i', 'int'), _rest_col(2, 's', 'string'),
                   _rest_col(3, 'f', 'double')],
        'partition': [_rest_part(1, 1000, 'i_bucket', 'bucket[7]'),
                      _rest_part(2, 1001, 's_trunc', 'truncate[1]')],
        'properties': {'sort.columns': 'f,i', 'sort.order': 'LEXICAL'}},
    'date_year_part': {
        'fields': _int_and('d', 'date'),
        'partition': [_rest_part(2, 1000, 'd_year', 'year')]},
    'date_month_part': {
        'fields': _int_and('d', 'date'),
        'partition': [_rest_part(2, 1000, 'd_month', 'month')]},
    'date_day_part': {
        'fields': _int_and('d', 'date'),
        'partition': [_rest_part(2, 1000, 'd_day', 'day')]},
    'ts_year_part': {
        'fields': _int_and('ts', 'timestamp'),
        'partition': [_rest_part(2, 1000, 'ts_year', 'year')]},
    'ts_month_part': {
        'fields': _int_and('ts', 'timestamp'),
        'partition': [_rest_part(2, 1000, 'ts_month', 'month')]},
    'ts_day_part': {
        'fields': _int_and('ts', 'timestamp'),
        'partition': [_rest_part(2, 1000, 'ts_day', 'day')]},
    'ts_hour_part': {
        'fields': _int_and('ts', 'timestamp'),
        'partition': [_rest_part(2, 1000, 'ts_hour', 'hour')]},
    'numeric_truncate': {
        'fields': [_rest_col(1, 'id', 'int'), _rest_col(2, 'int_col', 'int'),
                   _rest_col(3, 'bigint_col', 'long'),
                   _rest_col(4, 'dec_8_0', 'decimal(8, 0)'),
                   _rest_col(5, 'dec_10_2', 'decimal(10, 2)')],
        'partition': [_rest_part(2, 1000, 'int_col_trunc', 'truncate[10]'),
                      _rest_part(3, 1001, 'bigint_col_trunc', 'truncate[1000]'),
                      _rest_part(1, 1002, 'id_null', 'void'),
                      _rest_part(4, 1003, 'dec_8_0_trunc', 'truncate[20]'),
                      _rest_part(5, 1004, 'dec_10_2_trunc', 'truncate[50]')]},
})


# Mirrors the CREATE TABLE statements of iceberg-v3-delete.test.
DELETE_TEST_TABLES = _v3({
    'ice_v3_dv': {'fields': _cols(('i', 'int'), ('s', 'string'))},
    'ice_v3_dv_where': {'fields': _cols(('id', 'int'), ('cat', 'string'),
                                        ('val', 'int'))},
    'ice_v3_dv_sub': {'fields': _cols(('id', 'int'), ('value', 'int'))},
    'ice_v3_dv_join1': {'fields': _cols(('id', 'int'), ('name', 'string'))},
    'ice_v3_dv_join2': {'fields': _cols(('id', 'int'), ('detail', 'string'))},
    'ice_v3_dv_agg': {'fields': _cols(('cat', 'string'), ('val', 'int'))},
    'ice_v3_dv_pos': {'fields': _cols(('id', 'int'), ('string_data', 'string'))},
    'ice_v3_dv_merge': {'fields': _cols(('id', 'int'))},
    'ice_v3_dv_null': {'fields': _cols(('id', 'int'), ('nullable', 'string'))},
    'ice_v3_dv_like': {'fields': _cols(('id', 'int'), ('text', 'string'))},
    'ice_v3_dv_noop': {'fields': _cols(('id', 'int'))},
    'ice_v3_dv_empty': {'fields': _cols(('id', 'int'))},
    'ice_v3_dv_order': {'fields': _cols(('id', 'int'), ('score', 'int'))},
    'ice_v3_dv_distinct': {'fields': _cols(('cat', 'string'), ('val', 'int'))},
    'ice_v3_dv_seq': {'fields': _cols(('id', 'int'), ('batch', 'int'))},
    'ice_v3_dv_large': {'fields': _cols(('id', 'long'))},
    'ice_delete': {'fields': _cols(('i', 'int'), ('s', 'string'))},
    'delete_all': {'fields': _cols(('s', 'string'))},
})


# Mirrors the CREATE TABLE statements of iceberg-v3-delete-partitioned.test.
DELETE_PARTITIONED_TEST_TABLES = dict(
    (name, UPDATE_PARTITIONS_TEST_TABLES[name]) for name in (
        'id_part', 'trunc_part', 'date_year_part', 'date_month_part', 'date_day_part',
        'ts_year_part', 'ts_month_part', 'ts_day_part', 'ts_hour_part',
        'numeric_truncate'))
DELETE_PARTITIONED_TEST_TABLES.update(_v3({
    'multi_part': {
        'fields': _cols(('i', 'int'), ('s', 'string'), ('f', 'double')),
        'partition': [_rest_part(1, 1000, 'i_bucket', 'bucket[3]'),
                      _rest_part(2, 1001, 's_trunc', 'truncate[1]')]},
    'ice_invalid_deletes': {
        'fields': _cols(('bi', 'long'), ('year', 'int')),
        'partition': [_rest_part(2, 1000, 'year', 'identity')]},
}))


_MERGE_ALLTYPES = _cols(
    ('id', 'int'), ('bool_col', 'boolean'), ('int_col', 'int'), ('float_col', 'float'),
    ('decimal_col', 'decimal(20, 0)'), ('date_col', 'date'), ('string_col', 'string'))

# Mirrors the CREATE TABLE statements of iceberg-v3-merge.test.
MERGE_TEST_TABLES = _v3(dict(
    (name, {'fields': _cols(('id', 'int'), ('val', 'string'))}) for name in (
        's1_target', 's1_source', 's2_target', 's2_source', 's4_target', 's4_source',
        's5_target', 's5_source', 's8_target', 's8_source', 's9_target', 's9_source',
        's10_target', 's10_source', 's11_target', 's11_source', 's13_target',
        's14_target', 's14_source', 's15_target', 's15_source', 's20_target',
        's20_source')))
MERGE_TEST_TABLES.update(_v3(dict(
    (name, {'fields': _cols(('id', 'int'), ('cat', 'string'), ('val', 'int')),
            'partition': [_rest_part(2, 1000, 'cat', 'identity')]})
    for name in ('s3_target', 's6_target', 's21_target'))))
MERGE_TEST_TABLES.update(_v3(dict(
    (name, {'fields': _cols(('id', 'int'), ('cat', 'string'), ('val', 'int'))})
    for name in ('s3_source', 's6_source', 's12_source', 's21_source'))))
MERGE_TEST_TABLES.update(_v3({
    's7_target': {'fields': _cols(('id', 'int'), ('val', 'string'), ('score', 'int'))},
    's7_source': {'fields': _cols(('id', 'int'), ('val', 'string'), ('score', 'int'))},
    's12_target': {
        'fields': _cols(('id', 'int'), ('cat', 'string'), ('val', 'int')),
        'partition': [_rest_part(2, 1000, 'cat', 'identity'),
                      _rest_part(1, 1001, 'id_bucket', 'bucket[4]')]},
    's17_target': {
        'fields': _cols(('i', 'int'), ('s', 'string')),
        'partition': [_rest_part(1, 1000, 'i', 'identity')]},
    's17_source': {'fields': _cols(('i', 'int'), ('s', 'string'))},
    's18_target': {
        'fields': _cols(('i', 'int'), ('s', 'string')),
        'partition': [_rest_part(2, 1000, 's_trunc', 'truncate[1]')]},
    's18_source': {'fields': _cols(('i', 'int'), ('s', 'string'))},
    's23': {'fields': _cols(('s', 'string'))},
    'source': {'fields': _MERGE_ALLTYPES},
    'target_part': {
        'fields': _MERGE_ALLTYPES,
        'partition': [_rest_part(2, 1000, 'bool_col', 'identity')]},
}))


# Mirrors the CREATE TABLE statements of iceberg-merge-partition-sort.test.
MERGE_PARTITION_SORT_TEST_TABLES = {
    'source': {'fields': _MERGE_ALLTYPES, 'properties': {'format-version': '2'}},
    'target_part_sort': {
        'fields': _MERGE_ALLTYPES,
        'partition': [_rest_part(3, 1000, 'int_col_bucket', 'bucket[5]'),
                      _rest_part(5, 1001, 'decimal_col_trunc', 'truncate[3]'),
                      _rest_part(6, 1002, 'date_col_year', 'year'),
                      _rest_part(7, 1003, 'string_col_trunc', 'truncate[3]')],
        'properties': {'format-version': '2', 'sort.columns': 'int_col',
                       'sort.order': 'LEXICAL'}},
}


# Tables of iceberg-rest-optimize.test, adapted from iceberg-optimize.test and
# iceberg-v3-optimize.test, and of the commit and conflict checks of
# test_rest_catalog_optimize.
OPTIMIZE_TEST_TABLES = _v2({
    'ice_optimize': {
        'fields': _cols(('int_col', 'int'), ('string_col', 'string'),
                        ('bool_col', 'boolean'))},
    'ice_optimize_part': {
        'fields': _cols(('int_col', 'int'), ('string_col', 'string'),
                        ('bool_col', 'boolean')),
        'partition': [_rest_part(1, 1000, 'int_col', 'identity')]},
    'ice_optimize_sorted': {
        'fields': _cols(('i', 'int'), ('s', 'string')),
        'properties': {'sort.columns': 'i', 'sort.order': 'LEXICAL'}},
    'ice_optimize_conflict': {'fields': _cols(('i', 'int'))},
})
OPTIMIZE_TEST_TABLES.update(_v3({
    'optimize_nopart': {'fields': _cols(('i', 'int'))},
    'optimize_nopart_multi_rows': {'fields': _cols(('i', 'int'))},
    'optimize_part': {
        'fields': _cols(('i', 'int'), ('s', 'string')),
        'partition': [_rest_part(2, 1000, 's_trunc', 'truncate[1]')]},
    'optimize_dv': {'fields': _cols(('i', 'int'), ('s', 'string'))},
}))


# Tables of iceberg-rest-truncate.test, adapted from iceberg-truncate.test. The tables
# with deletes check that rows written after a TRUNCATE are not affected by the delete
# files of the rows it removed.
TRUNCATE_TEST_TABLES = _v2({
    'ice_nopart': {'fields': _cols(('i', 'int'))},
    'ice_part': {
        'fields': _cols(('i', 'int'), ('s', 'string'), ('t', 'timestamp')),
        'partition': [_rest_part(3, 1000, 't_year', 'year'),
                      _rest_part(1, 1001, 'i_bucket', 'bucket[10]')]},
    'ice_deletes': {'fields': _cols(('i', 'int'), ('s', 'string'))},
})
TRUNCATE_TEST_TABLES.update(_v3({
    'ice_dv': {'fields': _cols(('i', 'int'), ('s', 'string'))},
}))
