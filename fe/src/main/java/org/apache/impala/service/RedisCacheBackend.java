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

package org.apache.impala.service;

import java.io.FileInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.impala.thrift.THboStatsType;
import org.apache.impala.thrift.THistoricalStatsValue;
import org.apache.impala.thrift.TPlanNodeRun;
import org.apache.thrift.TDeserializer;
import org.apache.thrift.TException;
import org.apache.thrift.TSerializer;
import org.apache.thrift.protocol.TBinaryProtocol;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Strings;

import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPool;
import redis.clients.jedis.JedisPoolConfig;
import redis.clients.jedis.exceptions.JedisException;

import javax.annotation.Nonnull;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocketFactory;
import javax.net.ssl.TrustManagerFactory;

/**
 * Distributed HBO cache backend backed by a Redis/Valkey server.
 *
 * <p>Values are the same {@link HistoricalStatsValue}&lt;{@link TPlanNodeRun}&gt; objects
 * the in-memory backend stores, serialized to Thrift binary via the
 * {@link THistoricalStatsValue} wrapper struct. Thrift's field-id-based schema evolution
 * keeps entries compatible as TPlanNodeRun / TScanInputStats gain fields; an entry that
 * cannot be decoded is treated as a cache miss rather than an error.
 *
 * <p>Connections may be plaintext or TLS (see {@link TlsConfig}); when TLS is enabled the
 * server certificate is validated and its hostname verified against the CA certificate(s)
 * in the configured PEM file (or the JVM default truststore if none is given).
 *
 * <p>All runtime Redis interactions are fail-soft: any client or serialization error is
 * counted, logged at WARN, and swallowed so that HBO degrades to the planner's default
 * estimates instead of failing the query. Construction is likewise non-throwing: a TLS
 * setup failure is captured in {@link #initError_} rather than propagated (the
 * CacheBackend is built from a static initializer, so a throw would poison the class).
 * The startup connectivity check calls {@link #verifyConnectivity()} to surface such
 * errors.
 */
public class RedisCacheBackend implements CacheBackend {
  private final static Logger LOG = LoggerFactory.getLogger(RedisCacheBackend.class);

  // Prefix for every HBO key written by this backend. Namespacing by stats type keeps
  // future stats types (e.g. PEAK_MEMORY) from colliding in a shared Redis keyspace and
  // makes the HBO entries easy to spot/scan/flush independently of other Redis users.
  private static final String KEY_PREFIX = "hbo";

  // The connection pool, or null if it could not be constructed (see initError_). Jedis
  // opens no socket until the first getResource(). Connectivity is probed lazily by the
  // cache ops and eagerly by verifyConnectivity().
  private final JedisPool jedisPool_;
  // Non-null when the pool could not be built (e.g. an unreadable TLS CA file). Ops treat
  // this as a CacheBackend that is present but unusable. verifyConnectivity() rethrows it
  // so coordinator startup can fail fast.
  private final CacheBackendInitException initError_;
  // Sliding TTL in seconds applied on every write. 0 means entries never expire.
  private final int ttlSeconds_;
  private final AtomicLong hits_ = new AtomicLong(0);
  private final AtomicLong misses_ = new AtomicLong(0);
  private final AtomicLong errors_ = new AtomicLong(0);

  /**
   * TLS settings for the Redis/Valkey connection.
   */
  public static final class TlsConfig {
    public static final TlsConfig DISABLED = new TlsConfig(false, "");

    final boolean enabled;
    // The path of a PEM file holding one or more CA certificates to trust.
    // "" means the JVM default truststore is used.
    final String caCertFile;

    public TlsConfig(boolean enabled, String caCertFile) {
      this.enabled = enabled;
      this.caCertFile = Strings.nullToEmpty(caCertFile);
    }
  }

  /**
   * Create a plaintext (no TLS) Redis/Valkey cache backend.
   */
  public RedisCacheBackend(String host, int port, String password, int database,
      int timeoutMs, int maxConnections, int ttlSeconds) {
    this(host, port, password, database, timeoutMs, maxConnections, ttlSeconds,
        TlsConfig.DISABLED);
  }

  /**
   * Create a Redis/Valkey cache backend.
   * @param host Redis server hostname
   * @param port Redis server port
   * @param password Redis server password (null or empty if no auth required)
   * @param database Redis logical database index
   * @param timeoutMs Connection and socket timeout in milliseconds
   * @param maxConnections Maximum number of connections in the pool (JedisPool maxTotal)
   * @param ttlSeconds Sliding TTL in seconds applied on every write
   * @param tls TLS settings. {@link TlsConfig#DISABLED} for a plaintext connection
   */
  public RedisCacheBackend(String host, int port, String password, int database,
      int timeoutMs, int maxConnections, int ttlSeconds, TlsConfig tls) {
    ttlSeconds_ = ttlSeconds;
    JedisPool pool = null;
    CacheBackendInitException initError = null;
    try {
      JedisPoolConfig poolConfig = new JedisPoolConfig();
      poolConfig.setMaxTotal(maxConnections);
      poolConfig.setMaxWait(Duration.ofMillis(timeoutMs));
      poolConfig.setMaxIdle(8);
      poolConfig.setMinIdle(2);
      poolConfig.setTestOnBorrow(true);
      poolConfig.setTestOnReturn(false);
      poolConfig.setTestWhileIdle(true);

      DefaultJedisClientConfig.Builder clientConfig = DefaultJedisClientConfig.builder()
          .connectionTimeoutMillis(timeoutMs)
          .socketTimeoutMillis(timeoutMs)
          .database(database);
      if (!Strings.isNullOrEmpty(password)) clientConfig.password(password);
      if (tls.enabled) {
        clientConfig.ssl(true);
        // Have JSSE verify the server hostname against its certificate during the TLS
        // handshake (HTTPS-style endpoint identification).
        SSLParameters sslParameters = new SSLParameters();
        sslParameters.setEndpointIdentificationAlgorithm("HTTPS");
        clientConfig.sslParameters(sslParameters);
        if (!Strings.isNullOrEmpty(tls.caCertFile)) {
          clientConfig.sslSocketFactory(buildSslSocketFactory(tls.caCertFile));
        }
        // Otherwise the default SSLSocketFactory validates the server certificate
        // against the JVM default truststore.
      }
      pool = new JedisPool(
          poolConfig, new HostAndPort(host, port), clientConfig.build());
      LOG.info("Initialized Redis/Valkey HBO cache backend: {}:{} db={} ttlSeconds={} "
          + "ssl={}", host, port, database, ttlSeconds, tls.enabled);
    } catch (Exception e) {
      // Never throw from the constructor: HistoricalStats builds the backend from a
      // static initializer, so a throw would turn into an ExceptionInInitializerError and
      // break every later HBO access when startup abort is disabled. Capture the error
      // instead.
      initError = new CacheBackendInitException(
          "Failed to initialize Redis/Valkey HBO cache backend " + host + ":" + port
          + ": " + e, e);
      LOG.error(initError.getMessage(), initError);
    }
    jedisPool_ = pool;
    initError_ = initError;
  }

  /**
   * Build an SSLSocketFactory that validates the server certificate against the CA
   * certificate(s) in the given PEM file (one or more concatenated certificates).
   * @throws Exception if the file is missing/unreadable or contains no certificate
   */
  private static SSLSocketFactory buildSslSocketFactory(String caCertFile)
      throws Exception {
    Collection<? extends Certificate> certs;
    try (InputStream in = new FileInputStream(caCertFile)) {
      certs = CertificateFactory.getInstance("X.509").generateCertificates(in);
    }
    if (certs.isEmpty()) {
      throw new IllegalArgumentException(
          "No PEM certificates found in CA certificate file " + caCertFile);
    }
    KeyStore trustStore = KeyStore.getInstance(KeyStore.getDefaultType());
    trustStore.load(null, null);
    int i = 0;
    for (Certificate cert : certs) trustStore.setCertificateEntry("ca-" + i++, cert);
    TrustManagerFactory tmf =
        TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
    tmf.init(trustStore);
    SSLContext sslContext = SSLContext.getInstance("TLS");
    sslContext.init(null, tmf.getTrustManagers(), null);
    return sslContext.getSocketFactory();
  }

  @Override
  public void put(THboStatsType statsType, String key, Object value) {
    if (!(value instanceof HistoricalStatsValue)) {
      // Should not happen: HistoricalStats only stores HistoricalStatsValue. Guard
      // defensively so an unexpected value type can never crash a write.
      errors_.incrementAndGet();
      LOG.warn("Unexpected HBO cache value type {} for key {}; skipping Redis put",
          value == null ? "null" : value.getClass().getName(), key);
      return;
    }
    if (jedisPool_ == null) {
      errors_.incrementAndGet();
      return;
    }
    @SuppressWarnings("unchecked")
    HistoricalStatsValue<TPlanNodeRun> statsValue =
        (HistoricalStatsValue<TPlanNodeRun>) value;
    try (Jedis jedis = jedisPool_.getResource()) {
      byte[] redisKey = buildKey(statsType, key);
      byte[] payload = serialize(statsValue);
      if (ttlSeconds_ > 0) {
        jedis.setex(redisKey, ttlSeconds_, payload);
      } else {
        jedis.set(redisKey, payload);
      }
    } catch (JedisException | TException e) {
      errors_.incrementAndGet();
      LOG.warn("Failed to put HBO key {} (stats type {}) to Redis: {}", key, statsType,
          e.getMessage());
    }
  }

  @Override
  public Object getIfPresent(THboStatsType statsType, String key) {
    if (jedisPool_ == null) {
      errors_.incrementAndGet();
      return null;
    }
    try (Jedis jedis = jedisPool_.getResource()) {
      byte[] serialized = jedis.get(buildKey(statsType, key));
      if (serialized == null) {
        misses_.incrementAndGet();
        return null;
      }
      hits_.incrementAndGet();
      return deserialize(serialized);
    } catch (JedisException | TException e) {
      errors_.incrementAndGet();
      LOG.warn("Failed to get HBO key {} (stats type {}) from Redis: {}", key, statsType,
          e.getMessage());
      return null;
    }
  }

  @Override
  public @Nonnull String clear() {
    if (jedisPool_ == null) {
      errors_.incrementAndGet();
      return "Failed to clear HBO Redis database: " + initError_.getMessage();
    }
    // Flush the entire configured Redis/Valkey logical database.
    try (Jedis jedis = jedisPool_.getResource()) {
      jedis.flushDB();
      return "";
    } catch (JedisException e) {
      errors_.incrementAndGet();
      LOG.warn("Failed to clear HBO Redis database: {}", e.getMessage());
      return "Failed to clear HBO Redis database: " + e.getMessage();
    }
  }

  @Override
  public String getStats() {
    return String.format("Redis cache stats - hits: %d, misses: %d, errors: %d",
        hits_.get(), misses_.get(), errors_.get());
  }

  @Override
  public void verifyConnectivity() throws CacheBackendInitException {
    // If the pool could not even be built (e.g. an unreadable TLS CA file), surface
    // that root cause directly.
    if (initError_ != null) throw initError_;
    // jedisPool_ is created with testOnBorrow=true which already pings the connection.
    // Use explicit ping() here to make the intent clear. Either throws JedisException on
    // a failed connect, auth, or TLS handshake.
    try (Jedis jedis = jedisPool_.getResource()) {
      String reply = jedis.ping();
      // A healthy server replies "PONG"; anything else means we are not talking to a
      // usable Redis/Valkey endpoint (e.g. a misdirected port), so fail the check.
      if (!"PONG".equals(reply)) {
        throw new IllegalStateException("Unexpected reply to Redis PING: " + reply);
      }
    }
  }

  /**
   * Build the Redis key for an HBO entry, namespaced by stats type. The format is
   * {@code hbo:<STATS_TYPE>:<hashKey>} encoded as UTF-8 bytes.
   */
  @VisibleForTesting
  static byte[] buildKey(THboStatsType statsType, String key) {
    return (KEY_PREFIX + ":" + statsType.name() + ":" + key)
        .getBytes(StandardCharsets.UTF_8);
  }

  /**
   * Serialize a cached HBO value to Thrift binary via the THistoricalStatsValue wrapper.
   */
  @VisibleForTesting
  static byte[] serialize(HistoricalStatsValue<TPlanNodeRun> value) throws TException {
    THistoricalStatsValue wrapper = new THistoricalStatsValue();
    // Copy into a fresh list so the wrapper never aliases the live cached list.
    wrapper.setRuns(new ArrayList<>(value.getRuns()));
    TSerializer serializer = new TSerializer(new TBinaryProtocol.Factory());
    return serializer.serialize(wrapper);
  }

  /**
   * Deserialize a Thrift-binary HBO value produced by {@link #serialize}. Returns a
   * HistoricalStatsValue holding the decoded runs (possibly empty).
   */
  @VisibleForTesting
  static HistoricalStatsValue<TPlanNodeRun> deserialize(byte[] bytes) throws TException {
    THistoricalStatsValue wrapper = new THistoricalStatsValue();
    TDeserializer deserializer = new TDeserializer(new TBinaryProtocol.Factory());
    deserializer.deserialize(wrapper, bytes);
    List<TPlanNodeRun> runs =
        wrapper.isSetRuns() ? wrapper.getRuns() : new ArrayList<>();
    return new HistoricalStatsValue<>(runs);
  }

  /**
   * Close the Redis connection pool.
   */
  public void close() {
    if (jedisPool_ != null && !jedisPool_.isClosed()) {
      jedisPool_.close();
      LOG.info("Redis/Valkey HBO cache connection pool closed");
    }
  }
}
