#!/bin/bash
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
#
# Runner script for the perf-ab-test job. This builds Impala and runs
# bin/single_node_perf_run.py, which uses taskset to pin each impalad to its own CPU
# threads (see IMPALA-13329). The calling job provides these variables:
#   ITERATIONS, SCALE, TABLE_FORMATS, WORKLOAD, NUM_IMPALADS, QUERY_NAMES,
#   HASH_A, CPUS_PER_IMPALAD
# and optionally:
#   HASH_B, IMPALAD_ARGS, START_IMPALA_CLUSTER_ARGS, CUSTOM_DATALOAD_SCRIPT

set -euo pipefail
. "$IMPALA_HOME"/bin/report_build_error.sh
setup_report_build_error

# Start time of run.
START_TIME=$(date +"%Y-%m-%d %H:%M:%S")

# Always shutdown the minicluster and run finalize.sh on exit, including on errors
# and signals. The original exit code is preserved if it is non-zero; otherwise a
# finalize.sh failure determines the exit code. Failure to kill the minicluster is
# tolerated.
function cleanup {
  local exit_code=$?
  trap - EXIT
  cd "${IMPALA_HOME}"
  testdata/bin/kill-all.sh || true
  local finalize_code=0
  bin/jenkins/finalize.sh "${START_TIME}" || finalize_code=$?
  if [[ $exit_code == 0 ]]; then
    exit_code=$finalize_code
  fi
  exit "$exit_code"
}
trap cleanup EXIT
# Convert termination signals into a normal exit so that the EXIT trap runs.
trap 'exit 143' TERM
trap 'exit 130' INT

cd "${IMPALA_HOME}"

RET_CODE=0
if ! bin/bootstrap_system.sh; then
  RET_CODE=1
fi

source bin/impala-config.sh

if [[ $RET_CODE == 0 ]]; then
  if ! ./buildall.sh -notests -release -format ; then
    RET_CODE=1
  fi
fi

# Define optional variables
: ${HASH_B:=}
: ${IMPALAD_ARGS:=}
: ${START_IMPALA_CLUSTER_ARGS:=}
: ${CUSTOM_DATALOAD_SCRIPT:=}

PERF_RUN_ARGS=(--iterations "${ITERATIONS}" --scale "${SCALE}"
  --table_formats "${TABLE_FORMATS}" --workloads "${WORKLOAD}"
  --num_impalads "${NUM_IMPALADS}" --query_names "${QUERY_NAMES}"
  --start_minicluster --impalad_args "${IMPALAD_ARGS}"
  --cpu_threads_per_impalad "${CPUS_PER_IMPALAD}"
  --use_exclusive_coordinators --drop_caches_level=1 --compact_memory)

if [[ -n "${CUSTOM_DATALOAD_SCRIPT}" ]]; then
  PERF_RUN_ARGS+=(--custom_dataload_script "${CUSTOM_DATALOAD_SCRIPT}")
else
  PERF_RUN_ARGS+=(--load)
fi

if [[ -n "${START_IMPALA_CLUSTER_ARGS}" ]]; then
  PERF_RUN_ARGS+=("--start_impala_cluster_args=${START_IMPALA_CLUSTER_ARGS}")
fi

PERF_RUN_ARGS+=("${HASH_A}")
if [[ -n "${HASH_B}" ]]; then
  PERF_RUN_ARGS+=("${HASH_B}")
fi

# Skip running the perf test if the build failed
if [[ $RET_CODE == 0 ]]; then
  if ! bin/single_node_perf_run.py "${PERF_RUN_ARGS[@]}"; then
    RET_CODE=1
  fi
fi

exit "$RET_CODE"
