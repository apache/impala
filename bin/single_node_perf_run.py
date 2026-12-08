#!/usr/bin/env impala-python3
#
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

# Usage:
# single_node_perf_run.py [options] git_hash_A [git_hash_B]
#
# When one hash is given, measures the performance on the specified workloads.
# When two hashes are given, compares their performance. Output is in
# $IMPALA_HOME/perf_results/latest. In the performance_result_*.txt files,
# git_hash_A is referred to as the "Base" result. For example, if you run with
# git_hash_A = aBad1dea... and git_hash_B = 8675309... the
# performance_result_*.txt will say at the top:
#
#   Run Description: "aBad1dea... vs 8675309..."
#
# The different queries will have their run time statistics in columns
# "Avg(s)", "StdDev(%)", "BaseAvg(s)", "Base StdDev(%)". The first two refer
# to git_hash_B, the second two refer to git_hash_A. The column "Delta(Avg)"
# is negative if git_hash_B is faster and is positive if git_hash_A is faster.
#
# To run this script against data stored in Kudu, set '--table_formats=kudu/none/none'.
#
# For a given workload, the target database used will be:
# '[workload-name][scale-factor]_[table_format]'. Typically, on the first run of this
# script the target database will not exist. The --load option will be needed to load
# the database.
#
# WARNING: This script will run git checkout. You should not touch the tree
# while the script is running. You should start the script from a clean git
# tree.
#
# WARNING: This script uses utility scripts like bin/run-workload.py from the A and B
# commit hashes. Using an older commit hash can fail due to an incompatible version
# of one of these scripts (e.g. missing support for a particular argument).
#
# WARNING: When --load is used, this script calls load_data.py which can
# overwrite your TPC-H and TPC-DS data.
#
# WARNING: This script does not respect any existing environment variables. Environment
# variables should be placed into bin/impala-config-local.sh to have an effect.
#
# Each combination of workload and table format is run and reported separately. The
# filenames use a workload name based on the workload and table_format to keep the
# files separate.
#
# Options:
#   -h, --help            show this help message and exit
#   --workloads=WORKLOADS
#                         comma-separated list of workloads. Choices: tpch,
#                         targeted-perf, tpcds. Default: targeted-perf
#   --scale=SCALE         scale factor for the workloads [required]
#   --iterations=ITERATIONS
#                         number of times to run each query
#   --table_formats=TABLE_FORMATS
#                         comma-separated list of table formats. Default:
#                         parquet/none
#   --num_impalads=NUM_IMPALADS
#                         number of executor impalads. Default: 1
#   --num_coordinators=NUM_COORDINATORS
#                         number of coordinators. Without
#                         --use_exclusive_coordinators, the coordinators are
#                         also executors and must not exceed --num_impalads.
#                         Default: 1
#   --use_exclusive_coordinators
#                         coordinators do not execute fragments. They are
#                         started in addition to --num_impalads executors.
#   --query_names=QUERY_NAMES
#                         comma-separated list of regular expressions. A query
#                         is executed if it matches any regular expression in
#                         this list
#   --load                load databases for the chosen workloads
#   --start_minicluster   start a new Hadoop minicluster
#   --ninja               use ninja, rather than Make, as the build tool
#   --exec_options        query exec option string to run workload
#                         (formatted as 'opt1:val1;opt2:val2')
#   --drop_caches_level   drop OS caches at the specified level (requires sudo)
#                         before starting the impalads for each run. Levels:
#                         1 => drop page cache, 2 => drop inodes & dentries, 3 => both
#                         Level 0 doesn't drop the caches.
#   --compact_memory      trigger kernel memory compaction (requires sudo)
#                         before starting the impalads for each run
#   --max_profiles=MAX_PROFILES
#                         maximum number of runtime profiles to keep per query
#                         (the first N iterations). Default: no limit
#   --cpu_threads_per_impalad=N
#                         pin each impalad to its own N CPU threads. The
#                         minicluster (if started with --start_minicluster),
#                         catalogd, statestored and admissiond are pinned to
#                         the remaining CPU threads. Both git hashes must
#                         include IMPALA-13329, because the checked-out
#                         start-impala-cluster.py does the pinning.
#   --available_cpus=CPUS
#                         CPUs usable for pinning, in taskset format (e.g.
#                         '0-7,16'). Requires --cpu_threads_per_impalad.

from tempfile import mkdtemp

import argparse
import os
import pipes
import shlex
import shutil
import subprocess
import textwrap

from tests.common.test_dimensions import TableFormatInfo
from tests.util.cpu_pinning import check_pinning_options, compute_cpu_assignment

IMPALA_HOME = os.environ["IMPALA_HOME"]
IMPALA_PERF_RESULTS = os.path.join(IMPALA_HOME, "perf_results")


def configured_call(cmd):
  """Call a command in a shell with config-impala.sh."""
  if type(cmd) is list:
    cmd = " ".join([pipes.quote(arg) for arg in cmd])
  cmd = "source {0}/bin/impala-config.sh && {1}".format(IMPALA_HOME, cmd)
  # Set env={} to use a clean environment. Existing environment variables can cause
  # complicated interactions. For example, this script runs with impala-python3,
  # which sets LD_LIBRARY_PATH to use the toolchain libstdc++. On newer OSes, this
  # can cause issues for system binaries that need to use a newer libstdc++.
  # PATH is still passed through. With an empty environment, bash on Ubuntu falls back
  # to a default PATH, but bash on RedHat does not. Without a PATH, bin/impala-config.sh
  # can't find javac, and the subsequent commands fail.
  pathonlyenv = {}
  pathonlyenv["PATH"] = os.environ["PATH"]
  return subprocess.check_call(["bash", "-c", cmd], env=pathonlyenv)


def run_git(args):
  """Runs git without capturing output (stdout passes through to stdout)"""
  subprocess.check_call(["git"] + args, text=True, env={})


def get_git_output(args):
  """Runs git, capturing the output and returning it"""
  return subprocess.check_output(["git"] + args, text=True, env={})


def load_data(workload, table_formats, scale, options):
  """Loads a database with a particular scale factor."""
  if options.custom_dataload_script:
    dataload_script = options.custom_dataload_script
    # This doesn't add text/none to the list when using the custom dataload
    # script, because it may not be necessary and the custom dataload script
    # needs to handle any dependencies itself. Arguably, bin/load-data.py
    # should do the same.
    all_formats = table_formats
  else:
    dataload_script = "{0}/bin/load-data.py".format(IMPALA_HOME)
    all_formats = ("text/none," + table_formats if "text/none" not in table_formats
                   else table_formats)

  configured_call([dataload_script, "--workloads", workload,
                   "--scale_factor", str(scale), "--table_formats", all_formats])
  # We could require the custom dataload script to do this itself, but for now
  # it seems basically fine to compute stats.
  for table_format in table_formats.split(","):
    suffix = TableFormatInfo.create_from_string(None, table_format).db_suffix()
    db_name = workload + scale + suffix
    configured_call(["{0}/tests/util/compute_table_stats.py".format(IMPALA_HOME),
                     "--stop_on_error", "--db_names", db_name,
                     "--parallelism", "1"])


def get_git_hash_for_name(name):
  return get_git_output(["rev-parse", name]).strip()


def build(git_hash, options):
  """Builds Impala in release mode; doesn't build tests."""
  run_git(["checkout", git_hash])
  buildall = ["{0}/buildall.sh".format(IMPALA_HOME), "-notests", "-release", "-noclean"]
  if options.ninja:
    buildall += ["-ninja"]
  configured_call(buildall)


def compute_cpu_pinning(options):
  """Returns (available_cpus, other_cpus) as cpulist strings. 'available_cpus' is the
  resolved set of CPUs usable for pinning and 'other_cpus' is the set that
  start-impala-cluster.py gives to catalogd, statestored and admissiond. The minicluster
  is pinned to 'other_cpus' as well. Raises ValueError if the CPUs can't be divided."""
  available_cpus, assignment = compute_cpu_assignment(options.available_cpus,
      get_cluster_size(options), options.num_coordinators,
      options.use_exclusive_coordinators, options.cpu_threads_per_impalad)
  return available_cpus, assignment.other_cpus


def start_minicluster(options):
  configured_call(["{0}/bin/create-test-configuration.sh".format(IMPALA_HOME)])
  run_all = ["{0}/testdata/bin/run-all.sh".format(IMPALA_HOME)]
  if options.cpu_pinning is not None:
    # CPU affinity is inherited, so this pins every service run-all.sh starts.
    _, other_cpus = options.cpu_pinning
    run_all = ["taskset", "-c", other_cpus] + run_all
  configured_call(run_all)


def get_cluster_size(options):
  """Returns the total number of impalads to start. Exclusive coordinators are in
  addition to the --num_impalads executors."""
  if options.use_exclusive_coordinators:
    return options.num_impalads + options.num_coordinators
  return options.num_impalads


def stop_impala():
  configured_call(["{0}/bin/start-impala-cluster.py".format(IMPALA_HOME),
                   "--kill_only"])


def drop_caches(level):
  """
  Drops the OS caches with the specified level
    1 => Drop page cache only
    2 => Drop dentries and inodes only
    3 => Drop both
  """
  print("Dropping OS caches with level={0}".format(level))
  subprocess.check_call(["sync"], env={})
  subprocess.check_call(["sudo", "sh", "-c",
      "echo {0} > /proc/sys/vm/drop_caches".format(level)], env={})


def compact_memory():
  """Asks the kernel to compact memory (defragment physical memory)."""
  print("Compacting memory")
  subprocess.check_call(["sudo", "sh", "-c", "echo 1 > /proc/sys/vm/compact_memory"],
                        env={})


def reset_os_state(options):
  """Applies the requested OS state resets (dropping the OS buffer cache and/or
  compacting memory)."""
  # Clearing the OS buffer cache should come first, as it may make memory available
  # for compaction.
  if options.drop_caches_level:
    drop_caches(options.drop_caches_level)
  if options.compact_memory:
    compact_memory()


def start_impala(options):
  cmd = ["{0}/bin/start-impala-cluster.py".format(IMPALA_HOME), "-s",
         str(get_cluster_size(options)), "-c", str(options.num_coordinators)]
  if options.use_exclusive_coordinators:
    cmd += ["--use_exclusive_coordinators"]
  if options.cpu_pinning is not None:
    # Pass the resolved CPU list so start-impala-cluster.py computes the same
    # assignment as compute_cpu_pinning(). This requires the checked-out
    # start-impala-cluster.py to support CPU pinning (IMPALA-13329).
    available_cpus, _ = options.cpu_pinning
    cmd += ["--cpu_threads_per_impalad={0}".format(options.cpu_threads_per_impalad),
            "--available_cpus={0}".format(available_cpus)]
  for arg in options.start_impala_cluster_args:
    cmd.extend(shlex.split(arg))
  configured_call(
      cmd + ["--impalad_args={0}".format(arg) for arg in options.impalad_args])


def get_combinations(options):
  """Returns a list of (workload, table_format, workload_name) for each combination of
  the requested workloads and table formats. 'workload_name' is suitable for use in file
  names."""
  return [(workload, table_format,
           "{0}_{1}".format(workload, table_format.replace("/", "_")))
          for workload in options.workloads.split(",")
          for table_format in options.table_formats.split(",")]


def get_workload_run_id(phase, git_hash, workload_name):
  # For filenames, the full git hash is noisy, so shorten it to 10 chars
  short_git_hash = git_hash[:10]
  return "_".join([phase, short_git_hash, workload_name])


def run_workload(base_dir, phase, git_hash, workload, table_format, workload_name,
                 options):
  """Runs a single combination of workload and table format with the given options.

  The 'workload_name' identifies the combination and is incorporated into the
  output filenames and directories for JSON/CSV/profile output
  (e.g. "${base_dir}/[phase]_[git_hash]_[workload_name]*")
  """
  impalads = ",".join(["localhost:{0}".format(21050 + i)
                       for i in range(0, options.num_coordinators)])

  workload_run_id = get_workload_run_id(phase, git_hash, workload_name)
  cmd = ["{0}/bin/run-workload.py".format(IMPALA_HOME)]
  cmd += ["--workload={0}:{1}".format(workload, options.scale),
          "--impalads={0}".format(impalads),
          "--results_json_file={0}/{1}.json".format(base_dir, workload_run_id),
          "--results_csv_file={0}/{1}.csv".format(base_dir, workload_run_id),
          "--profile_dir={0}/{1}_profiles".format(base_dir, workload_run_id),
          "--query_iterations={0}".format(options.iterations),
          "--table_format={0}".format(table_format),
          "--plan_first"]

  if options.exec_options:
    cmd += ["--exec_options={0}".format(options.exec_options)]

  if options.query_names:
    cmd += ["--query_names={0}".format(options.query_names)]

  if options.max_profiles is not None:
    cmd += ["--max_profiles={0}".format(options.max_profiles)]

  configured_call(cmd)


def run_workloads(base_dir, phase, options):
  """Runs each combination of workload and table format with the given options.

  Each run writes its results to '[base_dir]/[phase]_[git hash]_[workload_name].json'.
  Phase is 'a' or 'b'.
  """
  git_hash = get_git_hash_for_name("HEAD")
  for workload, table_format, workload_name in get_combinations(options):
    run_workload(base_dir, phase, git_hash, workload, table_format, workload_name,
                 options)


def report_benchmark_results(file_a, file_b, description, workload_name):
  """Wrapper around report_benchmark_result.py."""
  # This is using impala-python3, so it can tolerate inheriting the environment.
  performance_result = subprocess.check_output(
    ["{0}/tests/benchmark/report_benchmark_results.py".format(IMPALA_HOME),
     "--reference_result_file={0}".format(file_a),
     "--input_result_file={0}".format(file_b),
     '--report_description="{0}"'.format(description)],
    text=True)

  # Output the performance result to stdout for convenience
  print(performance_result)

  # Dump the performance result to a file to preserve
  result = os.path.join(IMPALA_PERF_RESULTS, "latest",
                        "performance_result_{0}.txt".format(workload_name))
  with open(result, "w") as f:
    f.write(performance_result)


def compare(base_dir, hash_a, hash_b, workload_name):
  """Take the results of two performance runs for one combination of workload and table
  format (identified by 'workload_name') and compare them."""
  a_workload_run_id = get_workload_run_id("a", hash_a, workload_name)
  b_workload_run_id = get_workload_run_id("b", hash_b, workload_name)
  file_a = os.path.join(base_dir, a_workload_run_id + ".json")
  file_b = os.path.join(base_dir, b_workload_run_id + ".json")
  description = "{0} vs {1}".format(hash_a, hash_b)
  report_benchmark_results(file_a, file_b, description, workload_name)

  # Diff the runtime profiles written by run-workload.py
  diff_file = os.path.join(IMPALA_PERF_RESULTS, "latest",
      "performance_result_profile_diff_{0}.txt".format(workload_name))
  with open(diff_file, "w") as f:
    a_profile_dir = os.path.join(base_dir, a_workload_run_id + "_profiles")
    b_profile_dir = os.path.join(base_dir, b_workload_run_id + "_profiles")
    result = subprocess.run(["diff", "-u", a_profile_dir, b_profile_dir],
      stdout=f, stderr=subprocess.PIPE, text=True, env={})
    # diff returns 1 when the profiles differ, which is the expected case. Anything
    # else (0 or 2+) is unexpected.
    if result.returncode != 1:
      print("WARNING: diff of runtime profiles for {0} returned exit code {1} "
          "(expected 1). stderr: {2}".format(
              workload_name, result.returncode, result.stderr.strip()))


def compare_all(base_dir, hash_a, hash_b, options):
  """Take the results of two performance runs and compare them.

  Each combination of workload and table format is compared and reported separately.
  """
  for _, _, workload_name in get_combinations(options):
    compare(base_dir, hash_a, hash_b, workload_name)


def backup_workloads():
  """Copy the workload folder to a temporary directory and returns its name.

  Used to keep workloads from being clobbered by git checkout.
  """
  temp_dir = mkdtemp()
  shutil.copytree(os.path.join(IMPALA_HOME, "testdata", "workloads"),
                  os.path.join(temp_dir, "workloads"))
  print("Backed up workloads to {0}".format(temp_dir))
  return temp_dir


def restore_workloads(source):
  """Restores the workload directory from source into the Impala tree."""
  # dirs_exist_ok=True allows this to overwrite the existing files
  shutil.copytree(os.path.join(source, "workloads"),
                  os.path.join(IMPALA_HOME, "testdata", "workloads"), dirs_exist_ok=True)


def perf_ab_test(options, args):
  """Does the main work: build, run tests, compare."""
  hash_a = get_git_hash_for_name(args[0])

  # Create the base directory to store the results in
  results_path = IMPALA_PERF_RESULTS
  if not os.access(results_path, os.W_OK):
    os.makedirs(results_path)

  temp_dir = mkdtemp(dir=results_path, prefix="perf_run_")
  latest = os.path.join(results_path, "latest")
  if os.path.islink(latest):
    os.remove(latest)
  os.symlink(os.path.basename(temp_dir), latest)
  workload_dir = backup_workloads()

  build(hash_a, options)
  restore_workloads(workload_dir)

  if options.start_minicluster:
    start_minicluster(options)

  if options.load or options.custom_dataload_script:
    start_impala(options)
    workloads = options.workloads.split(",")
    WORKLOAD_TO_DATASET = {
      "tpch": "tpch",
      "tpcds": "tpcds",
      "targeted-perf": "tpch",
      "tpcds-unmodified": "tpcds-unmodified",
      "tpcds_partitioned": "tpcds_partitioned"
    }
    datasets = [WORKLOAD_TO_DATASET[workload] for workload in workloads]
    if "tpcds_partitioned" in datasets and "tpcds" not in datasets and \
       not options.custom_dataload_script:
      # "tpcds_partitioned" require the text "tpcds" database.
      load_data("tpcds", "text/none", options.scale, options)
    for dataset in datasets:
      load_data(dataset, options.table_formats, options.scale, options)

  # Restart the Impala cluster before the first workload run (and optionally drop
  # caches, etc)
  stop_impala()
  reset_os_state(options)
  start_impala(options)

  run_workloads(temp_dir, "a", options)

  if len(args) > 1 and args[1]:
    hash_b = get_git_hash_for_name(args[1])
    # discard any changes created by the previous restore_workloads()
    shutil.rmtree("testdata/workloads")
    run_git(["checkout", "--", "testdata/workloads"])
    stop_impala()
    build(hash_b, options)
    restore_workloads(workload_dir)
    reset_os_state(options)
    start_impala(options)
    run_workloads(temp_dir, "b", options)
    compare_all(temp_dir, hash_a, hash_b, options)


def parse_options():
  """Parse and return the options and positional arguments."""
  parser = argparse.ArgumentParser(
      usage="%(prog)s [options] git_hash_A [git_hash_B]",
      formatter_class=argparse.RawDescriptionHelpFormatter,
      description=textwrap.dedent("""\
        When one hash is given, measures the performance on the specified workloads.
        When two hashes are given, compares their performance. Output is in
        $IMPALA_HOME/perf_results/latest. In the performance_result_*.txt files,
        git_hash_A is referred to as the "Base" result. For example, if you run with
        git_hash_A = aBad1dea... and git_hash_B = 8675309... the
        performance_result_*.txt will say at the top:

          Run Description: "aBad1dea... vs 8675309..."

        The different queries will have their run time statistics in columns
        "Avg(s)", "StdDev(%)", "BaseAvg(s)", "Base StdDev(%)". The first two refer
        to git_hash_B, the second two refer to git_hash_A. The column "Delta(Avg)"
        is negative if git_hash_B is faster and is positive if git_hash_A is faster.

        WARNING: This script will run git checkout. You should not touch the tree
        while the script is running. You should start the script from a clean git
        tree.

        WARNING: This script uses utility scripts like bin/run-workload.py from the
        A and B commit hashes. Using an older commit hash can fail due to an
        incompatible version of one of these scripts (e.g. missing support for a
        particular argument).

        WARNING: When --load is used, this script calls load_data.py which can
        overwrite your TPC-H and TPC-DS data."""))
  parser.add_argument("git_hash_A", metavar="git_hash_A",
                      help="git hash (or ref) to measure; the \"Base\" in comparisons")
  parser.add_argument("git_hash_B", metavar="git_hash_B", nargs="?",
                      help="optional second git hash (or ref) to compare against")
  parser.add_argument("--workloads", default="targeted-perf",
                      help="comma-separated list of workloads. Choices: tpch, "
                      "targeted-perf, tpcds. Default: targeted-perf")
  parser.add_argument("--scale", required=True,
                      help="scale factor for the workloads [required]")
  parser.add_argument("--iterations", type=int, default=30,
                      help="number of times to run each query. Default: 30")
  parser.add_argument("--table_formats", default="parquet/none", help="comma-separated "
                      "list of table formats. Default: parquet/none")
  parser.add_argument("--num_impalads", type=int, default=1,
                      help="number of executor impalads. Default: 1")
  parser.add_argument("--num_coordinators", type=int, default=1,
                      help="number of coordinators. Queries are sent only to the "
                      "coordinators. Default: 1")
  parser.add_argument("--use_exclusive_coordinators", action="store_true",
                      help="coordinators do not execute fragments and are started in "
                      "addition to --num_impalads executors")
  # Less commonly-used options:
  parser.add_argument("--query_names",
                      help="comma-separated list of regular expressions. A query is "
                      "executed if it matches any regular expression in this list")
  parser.add_argument("--load", action="store_true",
                      help="load databases for the chosen workloads")
  parser.add_argument("--start_minicluster", action="store_true",
                      help="start a new Hadoop minicluster")
  parser.add_argument("--drop_caches_level", default=None, type=int, choices=[0, 1, 2, 3],
                      help="If specified, drop Linux caches at this level (writing to "
                      "/proc/sys/vm/drop_caches) before starting the Impala cluster. If "
                      "not set or set to 0, don't drop the caches. Requires passwordless "
                      "sudo access.")
  parser.add_argument("--compact_memory", default=False, action="store_true",
                      help="Compact Linux memory by writing 1 to "
                      "/proc/sys/vm/compact_memory before starting the Impala cluster. "
                      "Requires passwordless sudo access.")
  parser.add_argument("--ninja", action="store_true",
                      help="use ninja, rather than Make, as the build tool")
  parser.add_argument("--impalad_args", action="append", default=[],
                      help="Additional arguments to pass to each Impalad during startup")
  parser.add_argument("--exec_options",
                      help=("Query exec option string to run workload (formatted as "
                        "'opt1:val1;opt2:val2')"))
  parser.add_argument("--max_profiles", type=int,
                      help="maximum number of runtime profiles to keep per query (the "
                      "first N iterations). Default: no limit")

  parser.add_argument("--cpu_threads_per_impalad", type=int, default=None,
                      help="If set, pin each impalad to its own set of this many CPU "
                      "threads using taskset. The minicluster (when started with "
                      "--start_minicluster), catalogd, statestored and admissiond are "
                      "pinned to the CPU threads not used by any impalad. See "
                      "start-impala-cluster.py for restrictions. Both git hashes must "
                      "include IMPALA-13329, since the checked-out "
                      "start-impala-cluster.py does the pinning.")
  parser.add_argument("--available_cpus", default=None,
                      help="Only used with --cpu_threads_per_impalad. List of CPUs that "
                      "may be used, in the format used by taskset (e.g. '0-7,16'). "
                      "Defaults to the CPUs this process is allowed to run on.")
  parser.add_argument("--start_impala_cluster_args", default=[], action="append",
                      help="Additional arguments to pass to bin/start-impala-cluster.py. "
                      "--impalad_args takes precedence and can override this.")
  parser.add_argument("--custom_dataload_script",
                      help="Custom dataload script to use rather than bin/load-data.py. "
                      "Called with the same arguments as bin/load-data.py "
                      "(workloads,scale_factor,table_formats specified as "
                      "--key value commandline arguments).")

  options = parser.parse_args()

  if options.num_coordinators < 1:
    parser.error("--num_coordinators must be at least 1")
  if (not options.use_exclusive_coordinators
      and options.num_coordinators > options.num_impalads):
    parser.error("--num_coordinators cannot exceed --num_impalads unless "
                 "--use_exclusive_coordinators is set")

  args = [options.git_hash_A]
  if options.git_hash_B:
    args.append(options.git_hash_B)

  # (available_cpus, other_cpus) from compute_cpu_pinning(), or None if CPU pinning is
  # disabled. Computed once here so every use sees the same assignment.
  options.cpu_pinning = None
  try:
    pinning_enabled = check_pinning_options(options.cpu_threads_per_impalad,
        options.available_cpus)
  except ValueError as e:
    raise Exception(str(e))
  if pinning_enabled:
    # Fail now, before any builds or checkouts, if the CPUs can't be divided.
    try:
      options.cpu_pinning = compute_cpu_pinning(options)
    except ValueError as e:
      raise Exception("Unable to assign CPUs: {0}".format(e))
    available_cpus, other_cpus = options.cpu_pinning
    print("CPU pinning: available CPUs {0}; minicluster, catalogd, statestored and "
          "admissiond use CPUs {1}".format(available_cpus, other_cpus))
    if not options.start_minicluster:
      print("NOTE: --start_minicluster is not set, so the existing minicluster will "
            "not be pinned.")

  return options, args


def main():
  """A thin wrapper around perf_ab_test that restores git state after."""
  options, args = parse_options()

  os.chdir(IMPALA_HOME)

  if get_git_output(["status", "--porcelain", "--untracked-files=no"]).strip():
    run_git(["status", "--porcelain", "--untracked-files=no"])
    # Something went wrong, let's dump the actual diff to make it easier to
    # track down
    print("#### Working copy is dirty, dumping the diff #####")
    run_git(["--no-pager", "diff"])
    print("#### End of diff #####")
    raise Exception("Working copy is dirty. Consider 'git stash' and try again.")

  # Save the current hash to be able to return to this place in the tree when done
  current_hash = get_git_output(["rev-parse", "--abbrev-ref", "HEAD"]).strip()
  if current_hash == "HEAD":
    current_hash = get_git_hash_for_name("HEAD")

  try:
    workloads = backup_workloads()
    perf_ab_test(options, args)
  finally:
    # discard any changes created by the previous restore_workloads()
    shutil.rmtree("testdata/workloads")
    run_git(["checkout", "--", "testdata/workloads"])
    run_git(["checkout", current_hash])
    restore_workloads(workloads)


if __name__ == "__main__":
  main()
