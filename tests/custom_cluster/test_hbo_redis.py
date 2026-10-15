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

# End-to-end tests for the distributed (Redis/Valkey) HBO cache backend, selected with
# --hbo_cache_backend=redis. A Valkey container backs the cache (started/stopped by
# CustomClusterTestSuite via run_valkey=True; see tests/common/valkey_cluster.py). The
# suites here verify the properties that distinguish the distributed backend from the
# default in-memory one:
#   - parity: it yields the same HBO cardinalities as the in-memory backend;
#   - persistence: HBO stats outlive a coordinator restart (the in-memory cache would be
#     lost);
#   - sharing: a coordinator sees HBO stats written by a *different* coordinator;
#   - graceful degradation: when the backend is unreachable, queries still succeed with
#     no HBO stats (HBO is an optimization, never a correctness dependency).
#
# Like the Trino interop tests, the container is started per-test-class and an
# unavailable Valkey/Docker fails the test rather than skipping silently.

from __future__ import absolute_import, division, print_function

import os
import subprocess
import tempfile
import time
import uuid
import pytest

from tests.common.custom_cluster_test_suite import CustomClusterTestSuite
from tests.common.hbo_test_util import HboTestMixin, QUERY_OPTIONS
# Aliased to a non-"Test" name so pytest does not re-collect its cases here
from tests.query_test.test_hbo import TestHBO as _InMemoryHboSuite

ABORT_ERROR_LOG = r"Aborting Impala Server startup: HBO cache is unreachable or " \
                  r"misconfigured"

# impalad flags selecting the Redis/Valkey backend against the container that run_valkey
# brings up on localhost:6379 (the container uses --network=host; see run-valkey.sh).
REDIS_IMPALAD_ARGS = (
    "--hbo_cache_backend=redis "
    "--hbo_cache_redis_host=localhost "
    "--hbo_cache_redis_port=6379 "
    "--hbo_cache_redis_timeout_ms=2000")

# A scan+agg query template whose scan node records HBO stats. The string literal is made
# unique per test run so that a rerun against a still-populated cache does not match stats
# an earlier run recorded (mirrors the marker trick in tests/query_test/test_hbo.py).
_COUNT_QUERY = ("select count(*) from functional.alltypes "
                "where year=2009 and int_col=1 and string_col='{0}'")

# TLS test material. The Valkey server presents be/src/testutil/localhost.pem (SAN
# DNS:localhost,IP:127.0.0.1), signed by be/src/testutil/wildcardCA.pem. impalad trusts
# the CA through a PEM file, passed with --hbo_cache_redis_ssl_trusted_certificate_file or
# --trusted_certificate_file.
_TESTUTIL_DIR = os.path.join(os.environ['IMPALA_HOME'], 'be', 'src', 'testutil')
_TLS_SERVER_CERT = os.path.join(_TESTUTIL_DIR, 'localhost.pem')
_TLS_SERVER_KEY = os.path.join(_TESTUTIL_DIR, 'localhost.key')
_TLS_CA_CERT = os.path.join(_TESTUTIL_DIR, 'wildcardCA.pem')
# Only the JVM-default-truststore test needs a Java truststore, since the JVM can only be
# pointed at one via -Djavax.net.ssl.trustStore. It is a PKCS12 store built from
# _TLS_CA_CERT at class setup (see _build_jvm_default_truststore).
_TLS_TRUSTSTORE_PW = 'changeit'
_TLS_TRUSTSTORE = os.path.join(tempfile.gettempdir(), 'impala-hbo-valkey-truststore.p12')
# Dedicated container/port for the TLS instance, isolated from the passwordless (6379)
# and auth (6380) instances used by the sibling classes.
_TLS_PORT = 6381
_TLS_CONTAINER = 'impala-minicluster-valkey-tls'

# Dedicated container/port for a TLS instance that ALSO requires a password, so the HBO
# client must both complete the TLS handshake and authenticate before any op. Isolated
# from the plain-TLS (6381) and mismatch (6382) instances. It reuses the same happy-path
# localhost.pem server cert and CA as the plain-TLS instance.
_TLS_AUTH_PORT = 6383
_TLS_AUTH_CONTAINER = 'impala-minicluster-valkey-tls-auth'
_TLS_AUTH_PASSWORD = 'hbo-tls-secret-pw'

# Material for the TLS-misconfiguration startup-failure tests. The failures are induced on
# the *client* (impalad) side: the Valkey server stays valid (the harness readiness probe
# in valkey_cluster.py itself verifies the server cert against the CA and the hostname
# 'localhost', so a bad server cert would fail test setup rather than impalad startup).
#
# (a) Wrong CA: wildcardCA-ecdsa.pem is an independent ECDSA root CA that did NOT sign
# localhost.pem, so a PEM file holding it loads cleanly but cannot validate the server
# certificate (PKIX path building fails).
_TLS_WRONG_CA_CERT = os.path.join(_TESTUTIL_DIR, 'wildcardCA-ecdsa.pem')

# (b) Hostname mismatch: server-cert.pem is a self-signed cert (CN=localhost) whose SAN is
# DNS:localhost,IP:192.168.1.1 -- notably WITHOUT 127.0.0.1. Trusting the cert itself
# (self-signed = its own anchor) makes the chain validate, so when impalad connects by the
# literal IP 127.0.0.1 the only thing that fails is hostname verification. A dedicated
# container/port keeps this isolated from the localhost.pem instance above.
_TLS_MISMATCH_SERVER_CERT = os.path.join(_TESTUTIL_DIR, 'server-cert.pem')
_TLS_MISMATCH_SERVER_KEY = os.path.join(_TESTUTIL_DIR, 'server-key.pem')
_MISMATCH_PORT = 6382
_MISMATCH_CONTAINER = 'impala-minicluster-valkey-tls-mismatch'


def _build_jvm_default_truststore():
  """Build (idempotently) a PKCS12 truststore at _TLS_TRUSTSTORE trusting _TLS_CA_CERT.
  It is installed as the JVM default truststore via -Djavax.net.ssl.trustStore."""
  keytool = os.path.join(os.environ['JAVA_HOME'], 'bin', 'keytool')
  if os.path.exists(_TLS_TRUSTSTORE):
    os.remove(_TLS_TRUSTSTORE)
  subprocess.check_call([keytool, '-importcert', '-noprompt', '-alias', 'hbo-valkey-ca',
      '-file', _TLS_CA_CERT, '-keystore', _TLS_TRUSTSTORE,
      '-storepass', _TLS_TRUSTSTORE_PW, '-storetype', 'PKCS12'])


def _assert_hbo_round_trip(suite, unique_name):
  """Record HBO stats for a scan+agg query in Valkey, then check that EXPLAIN of the
  same query reads them back."""
  suite.valkey.flush_all()
  suite.client.set_configuration(QUERY_OPTIONS)
  query = _COUNT_QUERY.format(unique_name + uuid.uuid4().hex[:8])
  suite.execute_query(query)
  time.sleep(1)
  result = suite.execute_query("explain " + query)
  assert "from HBO" in '\n'.join(result.data), '\n'.join(result.data)


class TestHboRedis(HboTestMixin, CustomClusterTestSuite):
  """Parity and cross-coordinator sharing for the Redis/Valkey HBO backend. Two
  coordinators share one Valkey container, so neither test restarts the cluster."""

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(impalad_args=REDIS_IMPALAD_ARGS, run_valkey=True)
  def test_parity_with_in_memory_backend(self):
    """Replay the entire in-memory HBO suite against the Redis backend."""
    self.valkey.flush_all()
    # Iterate the test_* methods declared directly on TestHBO, sorted for a stable order.
    for name in sorted(_InMemoryHboSuite.__dict__):
      method = getattr(_InMemoryHboSuite, name)
      if name.startswith('test_') and callable(method):
        if "skip_calcite" in name:
          continue
        # The methods are bound to this Redis-backed instance, so self.client and
        # self.execute_query talk to the Redis cache.
        method(self)

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(
      cluster_size=2, impalad_args=REDIS_IMPALAD_ARGS, run_valkey=True)
  def test_stats_shared_across_coordinators(self):
    """Stats written by one coordinator are visible to another via the shared cache: run
    a query on coordinator 0, then EXPLAIN it on coordinator 1 (which never executed it)
    and see HBO-derived cardinalities."""
    self.valkey.flush_all()
    query = _COUNT_QUERY.format('redis_shared_' + uuid.uuid4().hex[:8])

    producer = self.cluster.impalads[0].service.create_hs2_client()
    try:
      self.execute_query_expect_success(producer, query, QUERY_OPTIONS)
    finally:
      producer.close()
    # Give the write time to land in the cache before the other coordinator reads it.
    time.sleep(1)

    consumer = self.cluster.impalads[1].service.create_hs2_client()
    try:
      result = self.execute_query_expect_success(
          consumer, "explain " + query, QUERY_OPTIONS)
      assert "from HBO" in '\n'.join(result.data), '\n'.join(result.data)
    finally:
      consumer.close()


class TestHboRedisPersistence(CustomClusterTestSuite):
  """HBO stats survive a coordinator restart when stored in Redis/Valkey. Isolated in its
  own class because restarting the coordinator invalidates the shared class-level client
  used by sibling tests."""

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(
      cluster_size=1, impalad_args=REDIS_IMPALAD_ARGS, run_valkey=True)
  def test_stats_persist_across_coordinator_restart(self):
    self.valkey.flush_all()
    query = _COUNT_QUERY.format('redis_persist_' + uuid.uuid4().hex[:8])

    client = self.cluster.impalads[0].service.create_hs2_client()
    try:
      self.execute_query_expect_success(client, query, QUERY_OPTIONS)
    finally:
      client.close()
    # Ensure the stats are written to the cache before we drop the in-memory copy.
    time.sleep(1)

    # Restart the coordinator, discarding its in-memory HBO cache. Only Valkey retains the
    # stats now.
    impalad = self.cluster.impalads[0]
    impalad.kill_and_wait_for_exit()
    impalad.start()
    impalad.service.wait_for_num_known_live_backends(len(self.cluster.impalads))

    client = self.cluster.impalads[0].service.create_hs2_client()
    try:
      result = self.execute_query_expect_success(
          client, "explain " + query, QUERY_OPTIONS)
      assert "from HBO" in '\n'.join(result.data), '\n'.join(result.data)
    finally:
      client.close()


class TestHboRedisGracefulDegradation(CustomClusterTestSuite):
  """Behavior when the Redis/Valkey backend is unreachable. By default, the coordinator
  fails fast at startup. With --abort_on_config_error=false the daemon starts anyway and
  HBO fails soft at runtime: queries still succeed, just without HBO-derived
  cardinalities. No Valkey container is started: the coordinator points at a port where
  nothing listens."""

  # A port where nothing is expected to be listening, so every Redis operation (and the
  # startup PING) fails fast with connection-refused. The short timeout keeps failing
  # operations from slowing queries.
  _BASE_UNREACHABLE_ARGS = (
      "--hbo_cache_backend=redis "
      "--hbo_cache_redis_host=localhost "
      "--hbo_cache_redis_port=6399 "
      "--hbo_cache_redis_timeout_ms=500")
  # The startup connectivity check aborts the daemon by default. Disable the abort so this
  # variant can exercise *runtime* fail-soft instead.
  DEGRADE_IMPALAD_ARGS = _BASE_UNREACHABLE_ARGS + " --abort_on_config_error=false"

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(
      cluster_size=1, impalad_args=DEGRADE_IMPALAD_ARGS)
  def test_queries_succeed_when_backend_unreachable(self):
    self.client.set_configuration(QUERY_OPTIONS)
    query = _COUNT_QUERY.format('redis_degraded_' + uuid.uuid4().hex[:8])
    # The query must succeed even though every HBO put fails against the dead backend.
    self.execute_query(query)
    time.sleep(1)
    # And nothing was cached, so EXPLAIN shows no HBO-derived cardinalities.
    result = self.execute_query("explain " + query)
    assert "from HBO" not in '\n'.join(result.data), '\n'.join(result.data)

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(
      cluster_size=1, impalad_args=_BASE_UNREACHABLE_ARGS, expect_startup_fail=True,
      disable_log_buffering=True, log_symlinks=True)
  def test_startup_fails_when_backend_unreachable(self):
    """With the default --abort_on_config_error=true, a coordinator configured for Redis
    that cannot reach the server must refuse to start rather than silently disable HBO."""
    self.wait_for_log_exists("impalad", "ERROR")
    self.assert_impalad_log_contains("ERROR", ABORT_ERROR_LOG)


class TestHboRedisAuth(CustomClusterTestSuite):
  """The Redis/Valkey backend authenticates with a password obtained from
  --hbo_cache_redis_password_cmd (a Unix command whose stdout is the password, mirroring
  --ldap_bind_password_cmd). Uses a dedicated password-protected Valkey instance on its
  own container name and port so it never clashes with the default passwordless one used
  by the sibling classes. The connection is plaintext, so the tests set
  --hbo_cache_redis_password_in_clear_ok=true."""

  # Credentials for the password-protected instance: the container requires _PASSWORD
  # (--requirepass) and impalad obtains the same password by running the command flag.
  _PASSWORD = "hbo-secret-pw"
  _PORT = 6380
  _CONTAINER = "impala-minicluster-valkey-auth"

  # impalad points at the auth instance and gets the password from a command.
  AUTH_IMPALAD_ARGS = (
      "--hbo_cache_backend=redis "
      "--hbo_cache_redis_host=localhost "
      "--hbo_cache_redis_port=%d "
      "--hbo_cache_redis_password_cmd='echo -n %s' "
      "--hbo_cache_redis_password_in_clear_ok=true "
      "--hbo_cache_redis_timeout_ms=2000" % (_PORT, _PASSWORD))

  # Same instance, but impalad is handed the wrong password, so every authenticated Redis
  # op (and the startup PING) is rejected.
  _WRONG_PASSWORD_BASE_ARGS = (
      "--hbo_cache_backend=redis "
      "--hbo_cache_redis_host=localhost "
      "--hbo_cache_redis_port=%d "
      "--hbo_cache_redis_password_cmd='echo -n wrong-%s' "
      "--hbo_cache_redis_password_in_clear_ok=true "
      "--hbo_cache_redis_timeout_ms=2000" % (_PORT, _PASSWORD))
  # Disable the startup abort so the runtime fail-soft path can be exercised.
  WRONG_PASSWORD_IMPALAD_ARGS = \
      _WRONG_PASSWORD_BASE_ARGS + " --abort_on_config_error=false"

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(
      cluster_size=1, impalad_args=AUTH_IMPALAD_ARGS, run_valkey=True,
      valkey_container=_CONTAINER, valkey_port=_PORT, valkey_password=_PASSWORD)
  def test_password_cmd_auth(self, unique_name):
    _assert_hbo_round_trip(self, unique_name)

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(
      cluster_size=1, impalad_args=WRONG_PASSWORD_IMPALAD_ARGS, run_valkey=True,
      valkey_container=_CONTAINER, valkey_port=_PORT, valkey_password=_PASSWORD)
  def test_wrong_password_degrades_gracefully(self):
    """A wrong password makes every Redis op fail authentication. With the startup abort
    disabled, HBO must fail soft: the query still succeeds and EXPLAIN shows no
    HBO-derived cardinalities."""
    self.valkey.flush_all()
    self.client.set_configuration(QUERY_OPTIONS)
    query = _COUNT_QUERY.format('redis_badauth_' + uuid.uuid4().hex[:8])
    self.execute_query(query)
    time.sleep(1)
    result = self.execute_query("explain " + query)
    assert "from HBO" not in '\n'.join(result.data), '\n'.join(result.data)

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(
      cluster_size=1, impalad_args=_WRONG_PASSWORD_BASE_ARGS, run_valkey=True,
      valkey_container=_CONTAINER, valkey_port=_PORT, valkey_password=_PASSWORD,
      expect_startup_fail=True, disable_log_buffering=True, log_symlinks=True)
  def test_wrong_password_fails_startup(self):
    """With the default --abort_on_config_error=true, a wrong Redis password makes the
    startup PING fail authentication, so the coordinator must refuse to start."""
    self.wait_for_log_exists("impalad", "ERROR")
    self.assert_impalad_log_contains("ERROR", ABORT_ERROR_LOG)


class TestHboRedisPasswordInClear(CustomClusterTestSuite):
  """A coordinator must not send the Redis/Valkey password (obtained from
  --hbo_cache_redis_password_cmd) over the network in the clear. Without TLS, startup
  fails unless --hbo_cache_redis_password_in_clear_ok is set, in which case it only logs
  a warning. A plaintext connection without a password just logs a warning.

  No Valkey container is started. The coordinator points at a port where nothing
  listens. The transport check runs before any connection attempt; the cases that do
  start the daemon disable the startup abort so the failed connectivity check is not
  fatal."""

  _HOST = "localhost"
  _PORT = 6399
  _BASE_ARGS = (
      "--hbo_cache_backend=redis "
      "--hbo_cache_redis_host=%s "
      "--hbo_cache_redis_port=%d "
      "--hbo_cache_redis_timeout_ms=500" % (_HOST, _PORT))
  _PASSWORD_ARGS = _BASE_ARGS + " --hbo_cache_redis_password_cmd='echo -n secret'"

  _CLEAR_ERROR_LOG = (
      r"HBO Redis/Valkey cache password \(obtained from --hbo_cache_redis_password_cmd\) "
      r"would be sent over the network in the clear to localhost:6399")
  _CLEAR_ABORT_LOG = (
      r"Aborting Impala Server startup: HBO cache Redis/Valkey password would be sent "
      r"in the clear")
  _CLEAR_WARNING_LOG = (
      r"without TLS to localhost:6399\. THE PASSWORD WILL GO OVER THE NETWORK IN THE "
      r"CLEAR")
  _UNENCRYPTED_WARNING_LOG = (
      r"HBO Redis/Valkey cache backend at localhost:6399 is used with TLS disabled "
      r"\(--hbo_cache_redis_enable_ssl=false\)\. HBO data will be sent over the "
      r"network unencrypted\.")

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(
      cluster_size=1, impalad_args=_PASSWORD_ARGS, expect_startup_fail=True,
      disable_log_buffering=True, log_symlinks=True)
  def test_password_without_tls_fails_startup(self):
    """A password without TLS makes the coordinator refuse to start."""
    self.wait_for_log_exists("impalad", "ERROR")
    self.assert_impalad_log_contains("ERROR", self._CLEAR_ERROR_LOG)
    self.assert_impalad_log_contains("ERROR", self._CLEAR_ABORT_LOG)

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(
      cluster_size=1, expect_startup_fail=True,
      impalad_args=_PASSWORD_ARGS + " --abort_on_config_error=false",
      disable_log_buffering=True, log_symlinks=True)
  def test_password_without_tls_fails_startup_ignores_abort_flag(self):
    """The startup failure is a security policy, so --abort_on_config_error=false does
    not bypass it."""
    self.wait_for_log_exists("impalad", "ERROR")
    self.assert_impalad_log_contains("ERROR", self._CLEAR_ERROR_LOG)
    self.assert_impalad_log_contains("ERROR", self._CLEAR_ABORT_LOG)

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(
      cluster_size=1, disable_log_buffering=True, log_symlinks=True,
      impalad_args=(_PASSWORD_ARGS + " --hbo_cache_redis_password_in_clear_ok=true "
                    "--abort_on_config_error=false"))
  def test_password_in_clear_ok_warns(self):
    """--hbo_cache_redis_password_in_clear_ok=true lets the coordinator start, with a
    warning that the password goes over the network in the clear."""
    self.assert_impalad_log_contains("WARNING", self._CLEAR_WARNING_LOG)

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(
      cluster_size=1, impalad_args=_BASE_ARGS + " --abort_on_config_error=false",
      disable_log_buffering=True, log_symlinks=True)
  def test_no_password_without_tls_warns(self):
    """Without a password there is nothing to refuse, but a plaintext connection still
    logs a warning that HBO data is sent unencrypted."""
    self.assert_impalad_log_contains("WARNING", self._UNENCRYPTED_WARNING_LOG)


class TestHboRedisTls(CustomClusterTestSuite):
  """HBO works end-to-end over a TLS connection to Valkey, and a TLS misconfiguration
  fails the coordinator fast at startup. The Valkey server presents a localhost
  certificate signed by a test CA. impalad trusts a PEM file holding that CA, passed via
  --hbo_cache_redis_ssl_trusted_certificate_file (or --trusted_certificate_file, or the
  JVM default truststore if neither is set). A dedicated container/port keeps it isolated
  from the passwordless (6379) and auth (6380) instances used by the sibling classes.

  The startup-failure cases cover the TLS misconfigurations a coordinator must refuse to
  start on: TLS pointed at a plaintext server, a CA file that loads but lacks the CA that
  signed the server cert, and a server certificate whose hostname does not match."""

  TLS_IMPALAD_ARGS = (
      "--hbo_cache_backend=redis "
      "--hbo_cache_redis_host=localhost "
      "--hbo_cache_redis_port=%d "
      "--hbo_cache_redis_enable_ssl=true "
      "--hbo_cache_redis_ssl_trusted_certificate_file=%s "
      "--hbo_cache_redis_timeout_ms=2000" % (_TLS_PORT, _TLS_CA_CERT))

  # TLS enabled AND a server password required. Combines the TLS CA file flag of
  # TLS_IMPALAD_ARGS with the password-command flag of TestHboRedisAuth.AUTH_IMPALAD_ARGS.
  TLS_AUTH_IMPALAD_ARGS = (
      "--hbo_cache_backend=redis "
      "--hbo_cache_redis_host=localhost "
      "--hbo_cache_redis_port=%d "
      "--hbo_cache_redis_password_cmd='echo -n %s' "
      "--hbo_cache_redis_enable_ssl=true "
      "--hbo_cache_redis_ssl_trusted_certificate_file=%s "
      "--hbo_cache_redis_timeout_ms=2000" % (
          _TLS_AUTH_PORT, _TLS_AUTH_PASSWORD, _TLS_CA_CERT))

  # TLS on, and the CA is given only through the global --trusted_certificate_file. The
  # HBO-specific flag is unset, so it must fall back to this one.
  TLS_GLOBAL_TRUSTED_CERT_IMPALAD_ARGS = (
      "--hbo_cache_backend=redis "
      "--hbo_cache_redis_host=localhost "
      "--hbo_cache_redis_port=%d "
      "--hbo_cache_redis_enable_ssl=true "
      "--trusted_certificate_file=%s "
      "--hbo_cache_redis_timeout_ms=2000" % (_TLS_PORT, _TLS_CA_CERT))

  # Both flags are set. The global --trusted_certificate_file points at the WRONG CA (the
  # ECDSA root that did not sign the server cert), but the HBO-specific flag points at
  # the right one. HBO must work, i.e. the HBO-specific flag takes precedence.
  TLS_OVERRIDE_PRECEDENCE_IMPALAD_ARGS = (
      "--hbo_cache_backend=redis "
      "--hbo_cache_redis_host=localhost "
      "--hbo_cache_redis_port=%d "
      "--hbo_cache_redis_enable_ssl=true "
      "--trusted_certificate_file=%s "
      "--hbo_cache_redis_ssl_trusted_certificate_file=%s "
      "--hbo_cache_redis_timeout_ms=2000" % (
          _TLS_PORT, _TLS_WRONG_CA_CERT, _TLS_CA_CERT))

  # TLS on, but neither --hbo_cache_redis_ssl_trusted_certificate_file nor
  # --trusted_certificate_file is set, so falls back to the JVM default truststore.
  TLS_DEFAULT_TRUSTSTORE_IMPALAD_ARGS = (
      "--hbo_cache_backend=redis "
      "--hbo_cache_redis_host=localhost "
      "--hbo_cache_redis_port=%d "
      "--hbo_cache_redis_enable_ssl=true "
      "--hbo_cache_redis_timeout_ms=2000" % _TLS_PORT)

  # Install the test CA (the PKCS12 truststore built at class setup) as the JVM default
  # truststore via -Djavax.net.ssl.*.
  TLS_JVM_DEFAULT_TRUSTSTORE_ARGS = (
      "-Djavax.net.ssl.trustStore=%s "
      "-Djavax.net.ssl.trustStorePassword=%s "
      "-Djavax.net.ssl.trustStoreType=PKCS12" % (_TLS_TRUSTSTORE, _TLS_TRUSTSTORE_PW))

  # TLS enabled on the client, but pointed at the default *plaintext* Valkey (port 6379):
  # the TLS handshake cannot complete, so startup must fail.
  TLS_AGAINST_PLAINTEXT_ARGS = (
      "--hbo_cache_backend=redis "
      "--hbo_cache_redis_host=localhost "
      "--hbo_cache_redis_port=6379 "
      "--hbo_cache_redis_enable_ssl=true "
      "--hbo_cache_redis_ssl_trusted_certificate_file=%s "
      "--hbo_cache_redis_timeout_ms=2000" % _TLS_CA_CERT)

  # TLS pointed at the valid localhost.pem server, but the CA file holds a different CA
  # (the ECDSA root) that never signed that cert: the handshake's certificate path
  # validation fails, so startup must abort.
  TLS_WRONG_CA_IMPALAD_ARGS = (
      "--hbo_cache_backend=redis "
      "--hbo_cache_redis_host=localhost "
      "--hbo_cache_redis_port=%d "
      "--hbo_cache_redis_enable_ssl=true "
      "--hbo_cache_redis_ssl_trusted_certificate_file=%s "
      "--hbo_cache_redis_timeout_ms=2000" % (_TLS_PORT, _TLS_WRONG_CA_CERT))

  # TLS whose CA file DOES trust the server's (self-signed) cert, so the chain validates,
  # but connecting by the literal IP 127.0.0.1 -- which the cert's SAN
  # (DNS:localhost,IP:192.168.1.1) does not cover -- fails hostname verification, so
  # startup must abort.
  TLS_HOSTNAME_MISMATCH_IMPALAD_ARGS = (
      "--hbo_cache_backend=redis "
      "--hbo_cache_redis_host=127.0.0.1 "
      "--hbo_cache_redis_port=%d "
      "--hbo_cache_redis_enable_ssl=true "
      "--hbo_cache_redis_ssl_trusted_certificate_file=%s "
      "--hbo_cache_redis_timeout_ms=2000" % (_MISMATCH_PORT, _TLS_MISMATCH_SERVER_CERT))

  @classmethod
  def setup_class(cls):
    # Build the PKCS12 truststore used as the JVM default truststore before any
    # coordinator starts and reads it.
    _build_jvm_default_truststore()
    super(TestHboRedisTls, cls).setup_class()

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(
      cluster_size=1, impalad_args=TLS_IMPALAD_ARGS, run_valkey=True,
      valkey_container=_TLS_CONTAINER, valkey_port=_TLS_PORT, valkey_tls=True,
      valkey_tls_cert_file=_TLS_SERVER_CERT, valkey_tls_key_file=_TLS_SERVER_KEY,
      valkey_tls_ca_file=_TLS_CA_CERT)
  def test_hbo_works_over_tls(self, unique_name):
    """A scan+agg query records HBO stats in Valkey over TLS and reads them back."""
    _assert_hbo_round_trip(self, unique_name)

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(
      cluster_size=1, impalad_args=TLS_AUTH_IMPALAD_ARGS, run_valkey=True,
      valkey_container=_TLS_AUTH_CONTAINER, valkey_port=_TLS_AUTH_PORT,
      valkey_password=_TLS_AUTH_PASSWORD, valkey_tls=True,
      valkey_tls_cert_file=_TLS_SERVER_CERT, valkey_tls_key_file=_TLS_SERVER_KEY,
      valkey_tls_ca_file=_TLS_CA_CERT)
  def test_hbo_works_over_tls_with_password(self, unique_name):
    """HBO works over TLS with password enabled in Valkey."""
    _assert_hbo_round_trip(self, unique_name)

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(
      cluster_size=1, impalad_args=TLS_GLOBAL_TRUSTED_CERT_IMPALAD_ARGS, run_valkey=True,
      valkey_container=_TLS_CONTAINER, valkey_port=_TLS_PORT, valkey_tls=True,
      valkey_tls_cert_file=_TLS_SERVER_CERT, valkey_tls_key_file=_TLS_SERVER_KEY,
      valkey_tls_ca_file=_TLS_CA_CERT)
  def test_hbo_works_over_tls_with_global_trusted_certificate_file(self, unique_name):
    """With --hbo_cache_redis_ssl_trusted_certificate_file unset, the CA is taken from
    the global --trusted_certificate_file."""
    _assert_hbo_round_trip(self, unique_name)

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(
      cluster_size=1, impalad_args=TLS_OVERRIDE_PRECEDENCE_IMPALAD_ARGS, run_valkey=True,
      valkey_container=_TLS_CONTAINER, valkey_port=_TLS_PORT, valkey_tls=True,
      valkey_tls_cert_file=_TLS_SERVER_CERT, valkey_tls_key_file=_TLS_SERVER_KEY,
      valkey_tls_ca_file=_TLS_CA_CERT)
  def test_hbo_trusted_certificate_file_overrides_global(self, unique_name):
    """--hbo_cache_redis_ssl_trusted_certificate_file takes precedence over
    --trusted_certificate_file: the global flag names a CA that did not sign the server
    cert, yet HBO works because the HBO-specific flag names the right CA."""
    _assert_hbo_round_trip(self, unique_name)

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(
      cluster_size=1, impalad_args=TLS_DEFAULT_TRUSTSTORE_IMPALAD_ARGS,
      jvm_args=TLS_JVM_DEFAULT_TRUSTSTORE_ARGS, run_valkey=True,
      valkey_container=_TLS_CONTAINER, valkey_port=_TLS_PORT, valkey_tls=True,
      valkey_tls_cert_file=_TLS_SERVER_CERT, valkey_tls_key_file=_TLS_SERVER_KEY,
      valkey_tls_ca_file=_TLS_CA_CERT)
  def test_hbo_works_over_tls_with_jvm_default_truststore(self, unique_name):
    """HBO works over TLS with no CA file configured: with both
    --hbo_cache_redis_ssl_trusted_certificate_file and --trusted_certificate_file empty,
    it falls back to the JVM default truststore."""
    _assert_hbo_round_trip(self, unique_name)

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(
      cluster_size=1, impalad_args=TLS_AGAINST_PLAINTEXT_ARGS, run_valkey=True,
      expect_startup_fail=True, disable_log_buffering=True, log_symlinks=True)
  def test_startup_fails_when_tls_against_plaintext_server(self):
    self.wait_for_log_exists("impalad", "ERROR")
    self.assert_impalad_log_contains("ERROR", ABORT_ERROR_LOG)

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(
      cluster_size=1, impalad_args=TLS_WRONG_CA_IMPALAD_ARGS, run_valkey=True,
      valkey_container=_TLS_CONTAINER, valkey_port=_TLS_PORT, valkey_tls=True,
      valkey_tls_cert_file=_TLS_SERVER_CERT, valkey_tls_key_file=_TLS_SERVER_KEY,
      valkey_tls_ca_file=_TLS_CA_CERT, expect_startup_fail=True,
      disable_log_buffering=True, log_symlinks=True)
  def test_startup_fails_when_ca_file_missing_server_ca(self):
    """The server presents its valid localhost cert, but impalad's CA file holds a
    different CA (the ECDSA root) that did not sign it. The file loads fine, yet
    certificate-path validation fails during the startup TLS handshake, so the
    coordinator must refuse to start."""
    self.wait_for_log_exists("impalad", "ERROR")
    self.assert_impalad_log_contains("ERROR", ABORT_ERROR_LOG)
    # The Java stack trace of the failure must be included in the ERROR log.
    self.assert_log_contains_multiline("impalad", "ERROR",
        r"HBO Redis cache is unreachable or misconfigured:.*"
        r"at org\.apache\.impala\.service\.RedisCacheBackend\.verifyConnectivity")

  @pytest.mark.execute_serially
  @CustomClusterTestSuite.with_args(
      cluster_size=1, impalad_args=TLS_HOSTNAME_MISMATCH_IMPALAD_ARGS, run_valkey=True,
      valkey_container=_MISMATCH_CONTAINER, valkey_port=_MISMATCH_PORT, valkey_tls=True,
      valkey_tls_cert_file=_TLS_MISMATCH_SERVER_CERT,
      valkey_tls_key_file=_TLS_MISMATCH_SERVER_KEY,
      valkey_tls_ca_file=_TLS_MISMATCH_SERVER_CERT, expect_startup_fail=True,
      disable_log_buffering=True, log_symlinks=True)
  def test_startup_fails_when_hostname_mismatch(self):
    """The server certificate is trusted (its self-signed cert is the CA file), but its
    SAN is DNS:localhost,IP:192.168.1.1; impalad connects by the literal IP 127.0.0.1,
    which the cert does not cover, so hostname verification fails during the startup TLS
    handshake and the coordinator must refuse to start."""
    self.wait_for_log_exists("impalad", "ERROR")
    self.assert_impalad_log_contains("ERROR", ABORT_ERROR_LOG)
