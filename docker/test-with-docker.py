#!/usr/bin/python3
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
#

# We do not use Impala's python environment here, nor do we depend on
# non-standard python libraries to avoid needing extra build steps before
# triggering this.
import argparse
import datetime
import itertools
import json
import logging
import multiprocessing
import multiprocessing.pool
import os
import re
import subprocess
import sys
import tempfile
import threading
import time

CLI_HELP = """\
Runs tests inside of docker containers, parallelizing different types of
tests. This script first creates a docker container, checks out this repo
into it, bootstraps the container with Impala dependencies, and builds Impala
and its test data.  Then, it saves the resulting container, and launches new
containers to run tests in parallel.  An HTML, visual timeline is generated
as part of the build, in logs/docker/*/timeline.html.
"""

# To execute run:
#   docker/test-with-docker.py
# After waiting for that to finish, inspect results in logs/docker.
#
# Visually, the timeline of the default suites looks as follows, produced on a
# 32-vCPU, 128GB RAM machine (m6i.8xlarge), running 5 suites at a time:
# ....                           40m Checkout, setup machine, build (with a warm
#                                    ccache), generate testdata
#     .                           4m Commit the Docker container
#      ...                       38m BE (C++) tests
#      .........               1h40m FE tests
#      ...........       1h51m-2h05m cluster tests (3 shards)
#         ......               1h02m parallel EE tests
#                ...          32-34m serial EE tests (2 shards)
#                ..               4m JDBC tests
# Total time: about 3h.
#
# CPU usage is sustained high for the parallel EE tests and for
# the C++ compile (when it's not ccache'd), but is otherwise low.
# Because every parallel track consumes memory (a cluster),
# increasing parallelism and memory must be balanced.
#
# Memory usage is thorny. The minicluster memory can
# be tweaked somewhat by how much memory to give to the JVM
# and what to set --mem_limit too. Furthermore, parallel
# cluster tests use more memory when more parallelism happens.
#
# The code that runs inside of the containers is in entrypoint.sh,
# whereas the code that invokes docker is here.
#
# We avoid using Dockerfile and "docker build": they make it hard or impossible
# to cross-mount host directories into containers or use --privileged, and using
# them would require generating them dynamically. They're more trouble than
# they're worth for this use case.
#
# In practice, the committed image is about 60GB on disk (about 23GB compressed
# in a registry). The three replicas of each HDFS block are hard links to one
# file (see hardlink_duplicate_hdfs_data() in entrypoint.sh).
#
# Requirements:
#  * Docker. The containers use ubuntu:24.04 by default (see --base-image).
#  * About 150GB of disk space available to Docker. The peak is while the build
#    container is committed, when the container and the new image both exist.
#    Each running test container needs about another 15-20GB.
#  * 64GB of RAM or more. The number of suites run at a time depends on the
#    memory (see _compute_defaults()): 2 with 64GB, 5 with 128GB.
#
# This script tries to clean up images and containers created by this process, though
# this can be disabled for debugging.
#
# To clean up containers and images manually, you can use:
#   for x in $(docker ps -aq --filter label=pwd=$IMPALA_HOME); do
#       docker stop $x; docker rm $x; done
#   for x in $(docker images -q --filter label=pwd=$IMPALA_HOME); do docker rmi $x; done
#
# Core dumps:
# On an Ubuntu host, core dumps and Docker don't mix by default, because apport is not
# running inside of the container. See https://github.com/moby/moby/issues/11740
# To enable core dumps, run the following command on the host:
#   $echo 'core.%e.%p' | sudo tee /proc/sys/kernel/core_pattern
#
# TODOs:
#  - Support for executing other flavors, like exhaustive, or file systems,
#    like S3.
#
# Suggested speed improvement TODOs:
#   - Speed up testdata generation
#   - Skip generating test data for variants not being run
#   - Make container image smaller
#   - Analyze .xml junit files to find slow tests; eradicate
#     or move to different suite.
#   - Run BE tests earlier (during data load)

if __name__ == '__main__' and __package__ is None:
  sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
  import monitor

base = os.path.dirname(os.path.abspath(__file__))

LOG_FORMAT="%(asctime)s %(threadName)s: %(message)s"

# ============================================================================
# CONFIGURATION SETTINGS
# ============================================================================
# Centralized configuration for test execution behavior.
# These values can be overridden by command-line parameters where applicable.

# Suite timeout settings (in minutes)
DEFAULT_SUITE_TIMEOUT = 120      # Default timeout for most suites
CLUSTER_TEST_TIMEOUT = 180       # 3 hours for cluster tests (longer due to complexity)
EXHAUSTIVE_TEST_TIMEOUT = 300    # 5 hours for exhaustive test runs

# Sharding configuration
DEFAULT_NUM_SHARDS = 2                # Default number of shards for shardable suites
EE_SERIAL_NUM_SHARDS = 2              # EE_TEST_SERIAL uses 2 shards
CLUSTER_TEST_NUM_SHARDS = 3           # CLUSTER_TEST uses 3 shards for better parallelism

# Sharding thresholds (minimum suite_concurrency to enable sharding)
EE_SERIAL_SHARD_AT_CONCURRENCY = 4  # EE_TEST_SERIAL shards at 4+
CLUSTER_TEST_SHARD_AT_CONCURRENCY = 3  # CLUSTER_TEST shards at 3+

# Base OS configuration
DEFAULT_BASE_IMAGE = "ubuntu:24.04"  # Default base image for containers

# Repository name of the built image in the Docker registry (--push-to-registry)
REGISTRY_IMAGE_REPO = "impala-testcontainer"

# ============================================================================


def main():
  logging.basicConfig(level=logging.INFO, format=LOG_FORMAT)

  default_parallel_test_concurrency, default_suite_concurrency, default_memlimit_gb = \
      _compute_defaults()
  parser = argparse.ArgumentParser(
      description=CLI_HELP, formatter_class=argparse.ArgumentDefaultsHelpFormatter)
  group = parser.add_mutually_exclusive_group()
  group.add_argument('--cleanup-containers', dest="cleanup_containers",
                     action='store_true', default=True,
                     help='Removes containers when finished.')
  group.add_argument('--no-cleanup-containers',
                     dest="cleanup_containers", action='store_false')
  group = parser.add_mutually_exclusive_group()
  parser.add_argument(
      '--ee-parallel-test-concurrency', type=int,
      default=default_parallel_test_concurrency,
      dest='parallel_test_concurrency',
      help='For the ee-test-parallel suite, how many tests to run concurrently.')
  parser.add_argument(
      '--suite-concurrency', type=int, default=default_suite_concurrency,
      help='Number of concurrent suites to run in parallel.')
  parser.add_argument(
      '--impalad-mem-limit-bytes', type=int, default=default_memlimit_gb,
      help='Memlimit to pass to impalad for miniclusters.')
  group.add_argument(
      '--cleanup-image', dest="cleanup_image",
      action='store_true', default=True,
      help="Whether to remove image when done.")
  group.add_argument('--no-cleanup-image', dest="cleanup_image", action='store_false')
  # TODO: only ubuntu:24.04 and 22.04 have been tested recently; recheck the others
  # listed in the help text below.
  parser.add_argument('--base-image', dest="base_image", default=DEFAULT_BASE_IMAGE,
      help="Base OS image to use. ubuntu:24.04, ubuntu:22.04, ubuntu:20.04, "
           "ubuntu:18.04 and centos:6 are known to work.")
  parser.add_argument(
      '--build-image', metavar='IMAGE',
      help='Skip building, and run tests on pre-existing image.')
  parser.add_argument(
      '--push-to-registry', action='store_true', default=False,
      help='Push built image to Docker registry after build.')
  parser.add_argument(
      '--pull-from-registry', action='store_true', default=False,
      help='Pull image from Docker registry instead of building.')

  suite_group = parser.add_mutually_exclusive_group()
  suite_group.add_argument(
      '--suite', metavar='VARIANT', action='append',
      help="""
        Run specific test suites; can be specified multiple times.
        Test-with-docker may shard some suites to improve parallelism.
        If not specified, default tests are run.
        Default: %s, All Choices: %s
        """ % (",".join([ s.name for s in DEFAULT_SUITES]),
          ",".join([ s.name for s in ALL_SUITES ])))
  suite_group.add_argument('--all-suites', action='store_true', default=False,
      help="If set, run all available suites.")
  suite_group.add_argument('--all-exhaustive', action='store_true', default=False,
      help="""If set, run the default suites, using the exhaustive variant where
      one exists: %s""" % ",".join([s.name for s in EXHAUSTIVE_SUITES]))
  parser.add_argument(
      '--name', metavar='NAME',
      help="Use a specific name for the test run. The name is used " +
      "as a prefix for the container and image names, and " +
      "as part of the log directory naming. Defaults to include a timestamp.",
      default=datetime.datetime.now().strftime("i-%Y%m%d-%H%M%S"))
  parser.add_argument('--ccache-dir', metavar='DIR',
                      help="CCache directory to use",
                      default=os.path.expanduser("~/.ccache"))
  parser.add_argument('--tail', action="store_true",
      help="Run tail on all container log files.")
  parser.add_argument('--env', metavar='K=V', default=[], action='append',
      help="""Passes given environment variables (expressed as KEY=VALUE)
           through containers.
           """)
  parser.add_argument('--skip-tests-file', metavar='FILE',
      help="""Path to file containing test names to skip (one per
      line). Tests should be in pytest format (e.g.,
      module/file.py::TestClass::test_method). Lines starting with #
      are treated as comments.""")
  parser.add_argument('--skip-tests', metavar='TEST', action='append',
      help="""Skip specific tests (can be specified multiple times).
      Tests should be in pytest format (e.g.,
      module/file.py::TestClass::test_method).""")
  parser.add_argument('--test', action="store_true")
  args = parser.parse_args()

  if not args.suite:
    if args.all_suites:
      # Ignore "NOOP" tasks, as they are just for testing.
      args.suite = [ s.name for s in ALL_SUITES if not s.name.startswith("NOOP") ]
    elif args.all_exhaustive:
      args.suite = [s.name for s in EXHAUSTIVE_SUITES]
    else:
      args.suite = [ s.name for s in DEFAULT_SUITES ]
  t = TestWithDocker(
      build_image=args.build_image, suite_names=args.suite,
      name=args.name, cleanup_containers=args.cleanup_containers,
      cleanup_image=args.cleanup_image, ccache_dir=args.ccache_dir, test_mode=args.test,
      parallel_test_concurrency=args.parallel_test_concurrency,
      suite_concurrency=args.suite_concurrency,
      impalad_mem_limit_bytes=args.impalad_mem_limit_bytes,
      tail=args.tail,
      env=args.env, base_image=args.base_image,
      push_to_registry=args.push_to_registry,
      pull_from_registry=args.pull_from_registry,
      skip_tests_file=args.skip_tests_file,
      skip_tests=args.skip_tests)

  fh = logging.FileHandler(os.path.join(_make_dir_if_not_exist(t.log_dir), "log.txt"))
  fh.setFormatter(logging.Formatter(LOG_FORMAT))
  logging.getLogger('').addHandler(fh)

  logging.info("Arguments: %s", args)

  try:
    ret = t.run()
  finally:
    # Always create timeline and log summary, even if run() failed
    try:
      t.create_timeline()
    except Exception as e:
      logging.warning("Failed to create timeline: %s", e)
    try:
      t.log_summary()
    except Exception as e:
      logging.warning("Failed to log summary: %s", e)

  if not ret:
    sys.exit(1)


def _compute_defaults():
  """Compute default config options based on memory.

  The goal is to work reasonably on machines with
  about 64GB of memory or more, like Amazon's m6i.4xlarge (16 vCPUs, 64GB)
  or m6i.8xlarge (32 vCPUs, 128GB).

  Based on some experiments, we set up defaults for different
  machine sizes based on memory, with an eye towards
  having reasonable runtimes as well.

  Experiments on memory usage:

  suite               parallelism usage
                    Xmx    memlimit
  ee-test-parallel  4GB  8  5GB   33GB
  ee-test-parallel  4GB 16  7GB   37GB
  ee-test-serial    4GB  -  5GB   18GB
  cluster-test      4GB  -    -   13GB
  be-test           4GB  - 10GB   19GB
  fe-test           4GB  - 10GB    9GB
  """
  total_memory_gb = monitor.total_memory()
  cpus = multiprocessing.cpu_count()
  logging.info("CPUs: %s Memory (GB): %s", cpus, total_memory_gb)

  parallel_test_concurrency = min(cpus, 8)
  memlimit_gb = 8

  if total_memory_gb >= 140:
    suite_concurrency = 6
    memlimit_gb = 11
    parallel_test_concurrency = min(cpus, 12)
  elif total_memory_gb >= 95:
    suite_concurrency = 5
    memlimit_gb = 11
    parallel_test_concurrency = min(cpus, 12)
  elif total_memory_gb >= 65:
    suite_concurrency = 3
  elif total_memory_gb >= 35:
    suite_concurrency = 2
  else:
    logging.warning("This tool should be run on a machine with more memory.")
    suite_concurrency = 1

  return parallel_test_concurrency, suite_concurrency, memlimit_gb * 1024 * 1024 * 1024

class Suite(object):
  """Encapsulates a test suite.

  A test suite is a named thing that the user can select to run,
  and it runs in its own container, in parallel with other suites.
  The actual running happens from entrypoint.sh and is controlled
  mostly by environment variables. When complexity is easier
  to handle in Python (with its richer data types), we prefer
  it here.
  """
  def __init__(self, name, **envs):
    """Create suite with given name and environment."""
    self.name = name
    self.envs = dict(
        FE_TEST="false",
        BE_TEST="false",
        EE_TEST="false",
        JDBC_TEST="false",
        CLUSTER_TEST="false")
    # If set, this suite is sharded past a certain suite concurrency threshold.
    self.shard_at_concurrency = None
    # Variable to which to append --shard_tests
    self.sharding_variable = None
    self.envs[name] = "true"
    self.envs.update(envs)
    self.timeout_minutes = DEFAULT_SUITE_TIMEOUT

  def copy(self, name, **envs):
    """Duplicates current suite allowing for environment updates."""
    v = dict()
    v.update(self.envs)
    v.update(envs)
    ret = Suite(name, **v)
    ret.shard_at_concurrency = self.shard_at_concurrency
    ret.sharding_variable = self.sharding_variable
    ret.timeout_minutes = self.timeout_minutes
    return ret

  def exhaustive(self):
    """Returns an "exhaustive" copy of the suite."""
    r = self.copy(self.name + "_EXHAUSTIVE", EXPLORATION_STRATEGY="exhaustive")
    r.timeout_minutes = EXHAUSTIVE_TEST_TIMEOUT
    return r

  def asan(self):
    """Returns an ASAN copy of this suite."""
    r = self.copy(self.name + "_ASAN", REBUILD_ASAN="true")
    r.timeout_minutes = self.timeout_minutes * 2.0 + 10
    return r

  def sharded(self, num_shards=None):
    """Returns a list of sharded copies of the list.

    key is the name of the variable which needs to be appended with "--shard-tests=..."
    num_shards: number of shards to create (default: DEFAULT_NUM_SHARDS)
    """
    if num_shards is None:
      num_shards = DEFAULT_NUM_SHARDS
    # RUN_TESTS_ARGS
    ret = []
    for i in range(1, num_shards + 1):
      s = self.copy("%s_%d_of_%d" % (self.name, i, num_shards))
      s.envs[self.sharding_variable] = self.envs.get(self.sharding_variable, "") \
          + " --shard_tests=%s/%s" % (i, num_shards)
      ret.append(s)
    return ret

# Definitions of all known suites:
be_test = Suite("BE_TEST")
ee_test_serial = Suite("EE_TEST_SERIAL", EE_TEST="true",
    RUN_TESTS_ARGS="--skip-parallel --skip-stress")
ee_test_serial.shard_at_concurrency = EE_SERIAL_SHARD_AT_CONCURRENCY
ee_test_serial.sharding_variable = "RUN_TESTS_ARGS"
ee_test_serial_exhaustive = ee_test_serial.exhaustive()
ee_test_parallel = Suite("EE_TEST_PARALLEL", EE_TEST="true",
    RUN_TESTS_ARGS="--skip-serial")
ee_test_parallel_exhaustive = ee_test_parallel.exhaustive()
cluster_test = Suite("CLUSTER_TEST")
cluster_test.shard_at_concurrency = CLUSTER_TEST_SHARD_AT_CONCURRENCY
cluster_test.sharding_variable = "RUN_CUSTOM_CLUSTER_TESTS_ARGS"
cluster_test.timeout_minutes = CLUSTER_TEST_TIMEOUT
cluster_test_exhaustive = cluster_test.exhaustive()
fe_test = Suite("FE_TEST")
jdbc_test = Suite("JDBC_TEST")

# Default supported suites. These are organized slowest-to-fastest, so that,
# when parallelism is limited, the total time is least impacted.
DEFAULT_SUITES = [
    cluster_test,      # ~150m per shard
    be_test,           # ~120m
    fe_test,           # ~85m
    ee_test_parallel,  # ~60m
    ee_test_serial,    # ~45m per shard
    jdbc_test          # ~10m
]

# DEFAULT_SUITES with the exhaustive variant where one exists (--all-exhaustive),
# also slowest-to-fastest.
EXHAUSTIVE_SUITES = [
    cluster_test_exhaustive,      # ~185m per shard
    ee_test_parallel_exhaustive,  # ~150m
    fe_test,
    ee_test_serial_exhaustive,    # ~90m per shard
    be_test,
    jdbc_test
]

OTHER_SUITES = [
    ee_test_parallel_exhaustive,
    ee_test_serial_exhaustive,
    cluster_test_exhaustive,

    # ASAN
    be_test.asan(),
    cluster_test.asan(),
    ee_test_parallel.asan(),
    ee_test_serial.asan(),

    Suite("RAT_CHECK"),
    # These are used for testing this script
    Suite("NOOP"),
    Suite("NOOP_FAIL"),
    Suite("NOOP_SLEEP_FOREVER")
]
ALL_SUITES = DEFAULT_SUITES + OTHER_SUITES

def _call(args, check=True):
  """Wrapper for calling a subprocess.

  args is the first argument of subprocess.Popen, typically
  an array, e.g., ["echo", "hi"].

  If check is set, raise an exception on failure.
  """
  logging.info("Calling: %s", args)
  if check:
    subprocess.check_call(args, stdin=None)
  else:
    return subprocess.call(args, stdin=None)


def _check_output(*args, **kwargs):
  """Wrapper for subprocess.check_output, with logging."""
  logging.info("Running: %s, %s; cmdline: %s.", args, kwargs, " ".join(*args))
  return subprocess.check_output(*args, universal_newlines=True, **kwargs)


def _make_dir_if_not_exist(*parts):
  d = os.path.join(*parts)
  if not os.path.exists(d):
    os.makedirs(d)
  return d


def _load_registry_config():
  """Load registry config from file or fall back to environment variables.

  If loading from config file, performs docker login immediately.
  If loading from environment variables (Jenkins mode), assumes login was
  already done externally and only returns registry_path.

  Returns None if no configuration is available. The caller should check
  for None and provide an appropriate error message if registry features
  are being used.
  """
  config_file = os.path.join(os.path.dirname(__file__),
                             "registry-config.json")
  if os.path.exists(config_file):
    with open(config_file, 'r') as f:
      config = json.load(f)
    # Perform docker login immediately when using config file
    username = config.get("username", "")
    password = config.get("password", "")
    registry_path = config.get("registry_path", "")

    if not (username and password and registry_path):
      raise Exception(
          "registry-config.json must contain username, password, and "
          "registry_path")

    _docker_login(registry_path, username, password)

    return {"registry_path": registry_path}

  # Fall back to environment variables (Jenkins mode)
  registry_path = os.environ.get("DOCKER_REGISTRY_PATH", "")

  # Only return config if we have the registry path
  if registry_path:
    logging.info(
        "Using registry path from environment: %s (assuming "
        "pre-authenticated)", registry_path)
    return {"registry_path": registry_path}

  # No configuration available
  return None


def _docker_login(registry_path, username, password):
  """Perform docker login using provided credentials."""
  if not (username and password and registry_path):
    raise Exception("Docker registry credentials incomplete")

  registry_host = registry_path.split('/')[0]
  logging.info("Logging in to Docker registry: %s", registry_host)
  login_proc = subprocess.Popen(
      ["docker", "login", "--username", username, "--password-stdin",
       registry_host],
      stdin=subprocess.PIPE)
  login_proc.communicate(input=password.encode())
  if login_proc.returncode != 0:
    raise Exception("Docker login failed")


class Container(object):
  """Encapsulates a container, with some metadata."""

  def __init__(self, id_, name, logfile, exitcode=None, running=None):
    self.id = id_
    self.name = name
    self.logfile = logfile
    self.exitcode = exitcode
    self.running = running
    self.start = None
    self.end = None
    self.removed = False

    # Protects multiple calls to "docker rm <self.id>"
    self.lock = threading.Lock()

    # Updated by Timeline class
    self.total_user_cpu = -1
    self.total_system_cpu = -1
    self.peak_total_rss = -1

  def runtime_seconds(self):
    if self.start and self.end:
      return self.end - self.start

  def __str__(self):
    return "Container<" + \
        ",".join(["%s=%s" % (k, v) for k, v in self.__dict__.items()]) \
        + ">"


class TestWithDocker(object):
  """Tests Impala using Docker containers for parallelism."""

  def __init__(self, build_image, suite_names, name, cleanup_containers,
               cleanup_image, ccache_dir, test_mode,
               suite_concurrency, parallel_test_concurrency,
               impalad_mem_limit_bytes, tail,
               env, base_image, push_to_registry=False, pull_from_registry=False,
               skip_tests_file=None, skip_tests=None):
    self.build_image = build_image
    self.push_to_registry = push_to_registry
    self.pull_from_registry = pull_from_registry
    self.name = name
    self.containers = []
    self.git_root = _check_output(["git", "rev-parse", "--show-toplevel"]).strip()
    self.skip_tests_file = skip_tests_file
    self.skip_tests = skip_tests or []
    # Protects multiple concurrent calls to "docker create"
    self.docker_lock = threading.Lock()

    # If using worktrees, we need to find $GIT_COMMON_DIR; rev-parse
    # supports finding it as of vesion 2.5.0; for older versions, we
    # use $GIT_DIR.
    git_common_dir = _check_output(["git", "rev-parse", "--git-common-dir"]).strip()
    if git_common_dir == "--git-common-dir":
      git_common_dir = _check_output(["git", "rev-parse", "--git-dir"]).strip()
    self.git_common_dir = os.path.realpath(git_common_dir)
    assert os.path.exists(self.git_common_dir)

    # Pass the commit hash rather than a branch name: in a worktree with a detached
    # HEAD, "HEAD" would resolve to the main checkout's HEAD in git_common_dir.
    self.git_head_rev = _check_output(["git", "rev-parse", "HEAD"]).strip()
    assert self.git_head_rev, "Could not resolve HEAD using git rev-parse HEAD."
    logging.info("Testing commit %s", self.git_head_rev)
    self.cleanup_containers = cleanup_containers
    self.cleanup_image = cleanup_image
    self.image = None
    if build_image and cleanup_image:
      # Refuse to clean up external image.
      raise Exception("cleanup_image and build_image cannot be both specified")
    self.ccache_dir = ccache_dir
    self.log_dir = os.path.join(self.git_root, "logs", "docker", self.name)
    self.monitoring_output_file = os.path.join(self.log_dir, "metrics.txt")
    self.monitor = monitor.ContainerMonitor(self.monitoring_output_file)
    self.test_mode = test_mode
    self.suite_concurrency = suite_concurrency
    self.parallel_test_concurrency = parallel_test_concurrency
    self.impalad_mem_limit_bytes = impalad_mem_limit_bytes
    self.tail = tail
    self.env = env
    self.base_image = base_image

    # Map suites back into objects; we ignore case for this mapping.
    suites = []
    suites_by_name = {}
    for suite in ALL_SUITES:
      suites_by_name[suite.name.lower()] = suite
    for suite_name in suite_names:
      suites.append(suites_by_name[suite_name.lower()])

    # If we have enough concurrency, shard some suites into multiple parts.
    suites2 = []
    for suite in suites:
      if suite.shard_at_concurrency is not None and \
          suite_concurrency >= suite.shard_at_concurrency:
        # CLUSTER_TEST and its variants (e.g. CLUSTER_TEST_EXHAUSTIVE) shard into
        # CLUSTER_TEST_NUM_SHARDS parts, others use default
        num_shards = (CLUSTER_TEST_NUM_SHARDS if suite.name.startswith("CLUSTER_TEST")
                      else DEFAULT_NUM_SHARDS)
        suites2.extend(suite.sharded(num_shards))
      else:
        # Double the timeout if not sharding
        suite_copy = suite.copy(suite.name)
        suite_copy.timeout_minutes = suite.timeout_minutes * 2
        suites2.append(suite_copy)
    suites = suites2

    self.suite_runners = [TestSuiteRunner(self, suite) for suite in suites]

    # Load skip tests from file and command line
    self._load_skip_tests()
    # Apply skip tests to all suite runners
    self._apply_skip_tests()

    # Load registry configuration if registry features are being used
    if self.push_to_registry or self.pull_from_registry:
      self.registry_config = _load_registry_config()
      if self.registry_config is None:
        raise Exception(
            "Registry features (--push-to-registry or "
            "--pull-from-registry) require Docker registry configuration. "
            "Please either:\n"
            "  1. Create docker/registry-config.json with registry_path, "
            "username, and password (will auto-login)\n"
            "  2. Set DOCKER_REGISTRY_PATH environment variable and ensure "
            "docker login was done externally (e.g., in Jenkins)")
    else:
      self.registry_config = None

  def _load_skip_tests(self):
    """Load skip tests from file and merge with command-line skip tests."""
    all_skip_tests = list(self.skip_tests)  # Start with command-line tests

    if self.skip_tests_file:
      skip_file_path = os.path.abspath(self.skip_tests_file)
      if not os.path.exists(skip_file_path):
        raise Exception("Skip tests file not found: %s" % skip_file_path)

      logging.info("Loading skip tests from: %s", skip_file_path)
      with open(skip_file_path, 'r') as f:
        for line in f:
          line = line.strip()
          # Skip empty lines and comments
          if line and not line.startswith('#'):
            all_skip_tests.append(line)

      logging.info("Loaded %d tests to skip from file",
                   len(all_skip_tests) - len(self.skip_tests))

    self.all_skip_tests = all_skip_tests
    if self.all_skip_tests:
      logging.info("Total tests to skip: %d", len(self.all_skip_tests))

  def _apply_skip_tests(self):
    """Apply skip tests to all suite runners by setting environment variables.

    For pytest-based tests (EE_TEST, CLUSTER_TEST):
      Sets IMPALA_SKIP_TESTS with comma-separated test patterns.
      Processed by conftest.py's pytest_collection_modifyitems hook.

    For Maven-based tests (FE_TEST):
      Sets IMPALA_MAVEN_TEST_EXCLUDES with Maven exclusion pattern.
      Applied via -Dtest parameter in run-all-tests.sh.

    For C++ tests (BE_TEST):
      Sets IMPALA_BE_TEST_EXCLUDES with ctest exclusion pattern.
      Applied via SKIP_BE_TEST_PATTERN in run-backend-tests.sh.
    """
    if not self.all_skip_tests:
      return

    for suite_runner in self.suite_runners:
      suite = suite_runner.suite

      # Handle FE_TEST (Maven/Java tests)
      if suite.envs.get("FE_TEST") == "true":
        # Filter for Java tests: no .py and contains '#'
        java_tests = [t for t in self.all_skip_tests
                      if '.py' not in t and '#' in t]

        if java_tests:
          # Maven Surefire exclusion format: !Class1#method1,!Class2#method2
          # Tests already in fully.qualified.Class#method format
          exclusions = ','.join(["!{0}".format(test)
                                 for test in java_tests])
          suite.envs["IMPALA_MAVEN_TEST_EXCLUDES"] = exclusions

          logging.info("Applied %d Java test exclusions to FE_TEST",
                       len(java_tests))

      # Handle BE_TEST (C++ gtest tests)
      elif suite.envs.get("BE_TEST") == "true":
        # Filter for C++ tests: no .py, no '#', contains '/' or '.'
        # Examples: DataCacheTestTypes/DataCacheTest.SetReadOnly/2
        be_tests = [t for t in self.all_skip_tests
                    if '.py' not in t and '#' not in t
                    and ('/' in t or '.' in t)]

        if be_tests:
          # A single '-' makes all the following ':'-separated patterns negative.
          exclusion_pattern = '-' + ':'.join(be_tests)
          suite.envs["IMPALA_BE_TEST_EXCLUDES"] = exclusion_pattern

          logging.info("Applied %d C++ test exclusions to BE_TEST",
                       len(be_tests))

      # Handle pytest-based suites (EE_TEST and CLUSTER_TEST)
      elif (suite.envs.get("EE_TEST") == "true"
            or suite.envs.get("CLUSTER_TEST") == "true"):
        # Filter tests for pytest: only include tests with .py in path
        pytest_tests = [t for t in self.all_skip_tests if '.py' in t]

        if pytest_tests:
          # Set IMPALA_SKIP_TESTS with comma-separated test patterns
          # Read by conftest.py's pytest_collection_modifyitems hook
          skip_tests_str = ",".join(pytest_tests)
          suite.envs["IMPALA_SKIP_TESTS"] = skip_tests_str

          logging.info("Applied %d pytest patterns to %s (%d filtered)",
                       len(pytest_tests), suite.name,
                       len(self.all_skip_tests) - len(pytest_tests))

  def _get_registry_image_name(self):
    """Returns the registry name for the built image, e.g.
    REGISTRY_PATH/impala-testcontainer:<short commit hash>-YYYYMMDD-HHMMSS."""
    timestamp = datetime.datetime.now().strftime("%Y%m%d-%H%M%S")
    tag = "%s-%s" % (self.git_head_rev[:10], timestamp)
    registry_path = self.registry_config.get("registry_path", "")
    return "%s/%s:%s" % (registry_path, REGISTRY_IMAGE_REPO, tag)

  def _push_image_to_registry(self, local_image):
    """Push image to Docker registry."""
    registry_image = self._get_registry_image_name()

    # Tag the local image with the registry name before pushing
    logging.info("Tagging local image %s as %s", local_image, registry_image)
    _call(["docker", "tag", local_image, registry_image])

    logging.info("Pushing image to registry: %s", registry_image)
    _call(["docker", "push", registry_image])
    logging.info("Successfully pushed image: %s", registry_image)
    return registry_image

  def _pull_image_from_registry(self, image_name):
    """Pull image from Docker registry."""
    # If image_name doesn't include registry host, prepend registry_path
    if '/' not in image_name or not image_name.split('/')[0].count('.'):
      # Short form: prepend registry_path
      registry_path = self.registry_config.get("registry_path", "")
      registry_image = "%s/%s" % (registry_path, image_name)
      logging.info("Expanded short image name '%s' to '%s'",
                   image_name, registry_image)
    else:
      # Full form already includes registry host
      registry_image = image_name

    # Handle different image reference formats
    if '@sha256:' in registry_image:
      # Digest format: repo@sha256:digest
      local_name = 'test-image:latest'
    elif ':' in registry_image.split('/')[-1]:
      # Tag format: repo:tag -> use the tag part as local name
      local_name = registry_image.split('/')[-1]  # Get "repo:tag" part
    else:
      # No tag specified, assume latest
      local_name = registry_image.split('/')[-1] + ':latest'

    logging.info("Pulling image from registry: %s", registry_image)
    _call(["docker", "pull", registry_image])

    # Tag it with the local name for consistency
    logging.info("Tagging registry image %s as %s", registry_image, local_name)
    _call(["docker", "tag", registry_image, local_name])
    logging.info("Successfully pulled and tagged image: %s", local_name)
    return local_name

  def _create_container(self, image, name, logdir, logname, entrypoint, extras=None):
    """Returns a new container.

    logdir - subdirectory to create under self.log_dir,
      which will get mounted to /logs
    logname - name of file in logdir that will be created
    extras - extra arguments to pass to docker
    entrypoint - entrypoint arguments, as a list.
    """
    if extras is None:
      extras = []
    if self.test_mode:
      extras = ["-e", "TEST_TEST_WITH_DOCKER=true"] + extras

    # According to localtime(5), /etc/localtime is supposed
    # to be a symlink to somewhere inside /usr/share/zoneinfo.
    # Note that sometimes the symlink tree may be
    # complicated, e.g.:
    #  /etc/localtime ->
    #    /usr/share/zoneinfo/America/Los_Angeles ->  (readlink)
    #      ../US/Pacific-New                         (realpath)
    # Using both readlink and realpath should work, but we've
    # encountered one scenario (centos:6) where the Java tzdata
    # database doesn't have US/Pacific-New, but has America/Los_Angeles.
    # This is deemed sufficient to tip the scales to using readlink.
    assert os.path.islink("/etc/localtime")
    localtime_link_target = os.readlink("/etc/localtime")
    assert localtime_link_target.startswith("/usr/share/zoneinfo")

    # Workaround for what appears to be https://github.com/moby/moby/issues/13885
    # Namely, if we run too many "docker create" at the same time, one
    # of them hangs forever. To avoid the issue, we serialize the invocations
    # of "docker create".
    with self.docker_lock:
      container_id = _check_output([
          "docker", "create",
          # Required for some of the ntp handling in bootstrap and Kudu;
          # requirement may be lifted in newer Docker versions.
          "--privileged",
          "--name", name,
          # Whereas the container names vary across containers, we use the same
          # hostname repeatedly, so that the build container and the test
          # containers have the same hostnames. Kudu errors out with "Remote
          # error: Service unavailable: Timed out: could not wait for desired
          # snapshot timestamp to be consistent: Tablet is lagging too much to be
          # able to serve snapshot scan." if reading with READ_AT_SNAPSHOT
          # if the hostnames change underneath it.
          "--hostname", self.name,
          # Docker writes /etc/hosts afresh in every container, so the test
          # hostnames bin/bootstrap_system.sh adds in the build container would
          # be missing from the test containers. The SSL and IPv6 tests use them.
          "--add-host", "ip4.impala.test:127.0.0.1",
          "--add-host", "ip46.impala.test:127.0.0.1",
          "--add-host", "ip6.impala.test:::1",
          "--add-host", "ip46.impala.test:::1",
          "--sysctl", "net.ipv6.conf.all.disable_ipv6=0",
          # Label with the git root directory for easier cleanup
          "--label=pwd=" + self.git_root,
          # Consistent locales
          "-e", "LC_ALL=C.UTF-8",
          "-e", "IMPALAD_MEM_LIMIT_BYTES=" +
          str(self.impalad_mem_limit_bytes),
          # Mount the git directory so that clones can be local. We use
          # /git_common_dir, the shared .git, so that this works even
          # when "git worktree" is being used.
          "-v", self.git_common_dir + ":/git_common_dir:ro",
          "-e", "GIT_HEAD_REV=" + self.git_head_rev,
          # Share timezone between host and container
          "-e", "LOCALTIME_LINK_TARGET=" + localtime_link_target,
          "-v", self.ccache_dir + ":/ccache",
          "-e", "CCACHE_TEMPDIR=" + "/ccache/" + name,
          "-v", _make_dir_if_not_exist(self.log_dir,
                                       logdir) + ":/logs",
          "-v", base + ":/mnt/base:ro"]
          + list(itertools.chain(*[["-e", env] for env in self.env]))
          + extras
          + [image]
          + entrypoint).strip()
      ctr = Container(name=name, id_=container_id,
                       logfile=os.path.join(self.log_dir, logdir, logname))
      logging.info("Created container %s", ctr)
      return ctr

  def _run_container(self, container):
    """Runs container, and returns True if the container had a successful exit value.

    This blocks while the container is running. The container output is
    run through annotate.py to add timestamps and saved into the container's log file.
    """
    container.running = True
    tailer = None

    with open(container.logfile, "a") as log_output:
      if self.tail:
        # Create a tail that prefixes each line with the container name for identification
        tailer = subprocess.Popen(
            "tail -f --pid {} '{}' | sed 's/^/[{}] /'".format(
                os.getpid(), container.logfile, container.name),
            shell=True)

      container.start = time.time()
      # Sets up a "docker start ... | annotate.py > logfile" pipeline using
      # subprocess.
      annotate = subprocess.Popen(
          [os.path.join(self.git_root, "docker", "annotate.py")],
          stdin=subprocess.PIPE,
          stdout=log_output,
          stderr=log_output)

      logging.info("Starting container %s; logging to %s", container.name,
                   container.logfile)
      docker = subprocess.Popen(["docker", "start", "--attach", container.id],
                                stdin=None, stdout=annotate.stdin, stderr=annotate.stdin)

      ret = docker.wait()
      annotate.stdin.close()
      annotate.wait()

      logging.info("Container %s returned %s", container, ret)
      container.exitcode = ret
      container.running = False
      container.end = time.time()
      if tailer:
        tailer.kill()
      return ret == 0

  @staticmethod
  def _stop_container(container):
    """Stops container. Ignores errors (e.g., if it's already exited)."""
    if container.running:
      _call(["docker", "stop", container.id], check=False)
      container.end = time.time()
      container.running = False

  @staticmethod
  def _rm_container(container):
    """Removes container."""
    # We can have multiple threads trying to call "docker rm" on a container.
    # Docker will fail one of those with "already running", but we actually
    # want to block until it's removed. Using a lock to serialize the "docker # rm"
    # calls handles that.
    with container.lock:
      if not container.removed:
        _call(["docker", "rm", container.id], check=False)
      container.removed = True

  def _create_build_image(self):
    """Creates the "build image", with Impala compiled and data loaded."""
    container = self._create_container(
        image=self.base_image, name=self.name + "-build",
        logdir="build",
        logname="log-build.txt",
        # entrypoint.sh will create a user with our uid; this
        # allows the shared file systems to work seamlessly
        entrypoint=["/mnt/base/entrypoint.sh", "build", str(os.getuid())])
    self.containers.append(container)
    self.monitor.add(container)
    try:
      logging.info("Docker container for build: %s", container)
      _check_output(["docker", "start", container.id])
      if not self._run_container(container):
        raise Exception("Build container failed.")
      logging.info("Committing docker container.")
      self.image = _check_output(
          ["docker", "commit",
           "-c", "LABEL pwd=" + self.git_root,
           "-c", "USER impdev",
           "-c", "WORKDIR /home/impdev/Impala",
           "-c", 'CMD ["/home/impdev/Impala/docker/entrypoint.sh", "shell"]',
           container.id, "impala:built-" + self.name]).strip()
      logging.info("Committed docker image: %s", self.image)
    finally:
      if self.cleanup_containers:
        self._stop_container(container)
        self._rm_container(container)

  def _run_tests(self):
    pool = multiprocessing.pool.ThreadPool(processes=self.suite_concurrency)
    outstanding_suites = []
    for suite in self.suite_runners:
      suite.task = pool.apply_async(suite.run)
      outstanding_suites.append(suite)

    ret = True
    try:
      while len(outstanding_suites) > 0:
        for suite in list(outstanding_suites):
          if suite.timed_out():
            msg = "Task %s not finished within timeout %s" % (suite.name,
                suite.suite.timeout_minutes,)
            logging.error(msg)
            raise Exception(msg)
          task = suite.task
          if task.ready():
            this_task_ret = task.get()
            outstanding_suites.remove(suite)
            if this_task_ret:
              logging.info("Suite %s succeeded.", suite.name)
            else:
              logging.info("Suite %s failed.", suite.name)
              ret = False
        time.sleep(5)
    except KeyboardInterrupt:
      logging.info("\n\nDetected KeyboardInterrupt; shutting down!\n\n")
      raise
    finally:
      pool.terminate()
    return ret

  def run(self):
    # Create logs directories and ccache dir.
    _make_dir_if_not_exist(self.ccache_dir)
    _make_dir_if_not_exist(self.log_dir)

    self.monitor.start()
    try:
      if self.pull_from_registry:
        # Pull pre-built image from registry
        logging.info("Pulling image from registry instead of building")
        if self.build_image:
          # Use the provided build_image (could be a registry URL)
          image_name = self.build_image
        else:
          # Generate default registry image name
          image_name = "impala:built-%s" % self.name
        self.image = self._pull_image_from_registry(image_name)
      elif not self.build_image:
        # Build image locally
        self._create_build_image()
        if self.push_to_registry:
          # Push the built image to registry
          logging.info("Pushing built image to registry")
          registry_image = self._push_image_to_registry(self.image)
          logging.info("=" * 60)
          logging.info("SUCCESS! Image pushed to registry with the tag:")
          logging.info("  %s", registry_image)
          logging.info("To pull this image in another job, use:")
          logging.info("  --build-image %s", registry_image)
          logging.info("=" * 60)
      else:
        self.image = self.build_image
      ret = self._run_tests()
      return ret
    finally:
      self.monitor.stop()
      if self.cleanup_containers:
        for c in self.containers:
          self._stop_container(c)
          self._rm_container(c)
      if self.cleanup_image and self.image:
        _call(["docker", "rmi", self.image], check=False)
      logging.info("Memory usage: %s GB min, %s GB max",
                   self.monitor.min_memory_usage_gb,
                   self.monitor.max_memory_usage_gb)

  # Strings (really, regular expressions) pulled out into to the visual timeline.
  _INTERESTING_STRINGS = [
      ">>> ",
  ]
  _INTERESTING_RE = re.compile("|".join("(%s)" % (s,) for s in _INTERESTING_STRINGS))

  def create_timeline(self):
    """Creates timeline into log directory."""
    timeline = monitor.Timeline(
        monitor_file=self.monitoring_output_file,
        containers=self.containers,
        interesting_re=self._INTERESTING_RE,
        buildname=self.name)
    timeline.create(os.path.join(self.log_dir, "timeline.html"))

    # Copy test report files to log directory so they appear as Jenkins artifacts
    self._copy_test_reports_to_artifacts()

  def _copy_test_reports_to_artifacts(self):
    """Copies test report HTML files to the log directory as Jenkins artifacts."""
    import glob

    # Look for test-report-*.html files in the log directory
    report_pattern = os.path.join(self.log_dir, "test-report-*.html")
    test_reports = glob.glob(report_pattern)

    for report_path in test_reports:
      report_filename = os.path.basename(report_path)
      # The report is already in the log_dir, so it should be picked up as an artifact
      # But we'll log that we found it
      logging.info("Test report generated: %s", report_filename)

  def log_summary(self):
    logging.info("Containers:")
    def to_success_string(exitcode):
      if exitcode == 0:
        return "SUCCESS"
      return "FAILURE"

    for c in self.containers:
      logging.info("%s %s %s %0.1fm wall, %0.1fm user, %0.1fm system, " +
            "%0.1fx parallelism, %0.1f GB peak RSS",
          to_success_string(c.exitcode), c.name, c.logfile,
          c.runtime_seconds() / 60.0,
          c.total_user_cpu / 60.0,
          c.total_system_cpu / 60.0,
          (c.total_user_cpu + c.total_system_cpu) / max(c.runtime_seconds(), 0.0001),
          c.peak_total_rss / 1024.0 / 1024.0 / 1024.0)


class TestSuiteRunner(object):
  """Runs a single test suite."""

  def __init__(self, test_with_docker, suite):
    self.test_with_docker = test_with_docker
    self.suite = suite
    self.task = None
    self.name = suite.name.lower()
    # Set at the beginning of run and facilitates enforcing timeouts
    # for individual suites.
    self.deadline = None

  def timed_out(self):
    return self.deadline is not None and time.time() > self.deadline

  def run(self):
    """Runs given test. Returns true on success, based on exit code."""
    self.deadline = time.time() + self.suite.timeout_minutes * 60
    test_with_docker = self.test_with_docker
    suite = self.suite
    envs = ["-e", "NUM_CONCURRENT_TESTS=" + str(test_with_docker.parallel_test_concurrency)]
    for k, v in sorted(suite.envs.items()):
      envs.append("-e")
      envs.append("%s=%s" % (k, v))

    self.start = time.time()

    # io-file-mgr-test expects a real-ish file system at /tmp;
    # we mount a temporary directory into the container to appease it.
    tmpdir = tempfile.mkdtemp(prefix=test_with_docker.name + "-" + self.name)
    os.chmod(tmpdir, 0o1777)
    # Container names are sometimes used as hostnames, and DNS names shouldn't
    # have underscores.
    container_name = test_with_docker.name + "-" + self.name.replace("_", "-")

    container = test_with_docker._create_container(
        image=test_with_docker.image,
        name=container_name,
        extras=[
            "-v", tmpdir + ":/tmp",
            "-u", str(os.getuid())
        ] + envs,
        logdir=self.name,
        logname="log-test-" + self.suite.name + ".txt",
        entrypoint=["/mnt/base/entrypoint.sh", "test_suite", suite.name])

    test_with_docker.containers.append(container)
    test_with_docker.monitor.add(container)
    try:
      return test_with_docker._run_container(container)
    except:
      return False
    finally:
      logging.info("Cleaning up containers for %s" % (suite.name,))
      test_with_docker._stop_container(container)
      if test_with_docker.cleanup_containers:
        test_with_docker._rm_container(container)


if __name__ == "__main__":
  main()
