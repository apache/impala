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

import java.util.List;
import java.util.Map;

import org.apache.impala.common.PrintUtils;
import org.apache.impala.planner.CanonicalizationStrategy;
import org.apache.impala.thrift.TCanonicalizationStrategy;
import org.apache.impala.thrift.THboStatsType;
import org.apache.impala.thrift.THistoricalStatsUpdate;
import org.apache.impala.thrift.TPlanNodeRun;
import org.apache.impala.thrift.TPlanNodeRunWithKeys;
import org.apache.impala.thrift.TScanInputStats;
import org.apache.impala.thrift.TUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.google.common.base.Preconditions;

import javax.annotation.Nonnull;

public class HistoricalStats {
  private final static Logger LOG = LoggerFactory.getLogger(HistoricalStats.class);
  public static HistoricalStats INSTANCE = new HistoricalStats();

  // Frontend profile counter names for HBO stats lookups during planning. Emitted under
  // the query profile's "Frontend" node.
  public static final String HBO_STATS_PREFIX = "HBOStats";
  // Total time spent looking up HBO stats, including hash-key generation.
  public static final String HBO_STATS_TOTAL_TIME = HBO_STATS_PREFIX + ".TotalTime";
  // Time spent reading stats from the cache backend (subset of TotalTime).
  public static final String HBO_STATS_READ_TIME = HBO_STATS_PREFIX + ".ReadTime";
  // Number of cache-backend lookups performed.
  public static final String HBO_STATS_READ_COUNT = HBO_STATS_PREFIX + ".ReadCount";
  // Number of those reads that found the key in the cache (subset of ReadCount).
  public static final String HBO_STATS_HIT_COUNT = HBO_STATS_PREFIX + ".HitCount";
  // Number of HBO lookups skipped because HBOStats.TotalTime reached
  // hbo_max_read_time_ms.
  public static final String HBO_STATS_SKIPPED_COUNT =
      HBO_STATS_PREFIX + ".SkippedCount";

  /**
   * Stops HBO lookups after the query has spent its read budget. The lookup that
   * crosses the threshold still finishes. Warn once and count each subsequent skip.
   */
  public static boolean skipLookupAfterReadTimeLimit(
      FrontendProfile profile, int limitMs) {
    if (limitMs <= 0 || profile == null) return false;
    long totalNs = profile.getCounterValue(HBO_STATS_TOTAL_TIME);
    if (totalNs < limitMs * 1_000_000L) return false;
    if (profile.getCounterValue(HBO_STATS_SKIPPED_COUNT) == 0) {
      LOG.warn("HBO is turned off for the rest of this query since the time limit "
          + "is reached: HBOStats.TotalTime={}, hbo_max_read_time_ms={}",
          PrintUtils.printTimeNs(totalNs), PrintUtils.printTimeMs(limitMs));
    }
    profile.addToCounter(HBO_STATS_SKIPPED_COUNT, TUnit.NONE, 1);
    return true;
  }

  /** A matched HBO cardinality and the lookup provenance used to select it. */
  public record PlanNodeStatsMatch(
      long numRows, CanonicalizationStrategy strategy, String hashKey) {}

  private final CacheBackend cacheBackend_;
  private final double similarityThreshold_;
  private final int maxRunsPerKey_;

  private HistoricalStats() {
    if (BackendConfig.INSTANCE != null) {
      similarityThreshold_ = BackendConfig.INSTANCE.getHboSimilarityThreshold();
      maxRunsPerKey_ = BackendConfig.INSTANCE.getHboMaxRunsPerKey();
    } else {
      // BackendConfig.INSTANCE could be null in tests.
      similarityThreshold_ = 0.1;
      maxRunsPerKey_ = 100;
    }
    cacheBackend_ = CacheBackendFactory.create();
  }

  /**
   * Actively verify that the configured cache backend is reachable and usable.
   * @throws Exception if the backend is unreachable or misconfigured.
   */
  public void verifyCacheBackendConnectivity() throws Exception {
    cacheBackend_.verifyConnectivity();
  }

  private boolean exceedsThreshold(long curr, long hist) {
    return curr < hist * (1 - similarityThreshold_)
        || curr > hist * (1 + similarityThreshold_);
  }

  /**
   * Returns true if {@code currRun} and {@code histRun} are similar enough to share HBO
   * stats. Each scan-node input is compared independently:
   *   - If both inputs have valid input_rows (>= 0), compare row counts.
   *   - Otherwise (either input_rows is missing):
   *       - For EXPR_REWRITE, an exact catalog version match makes the pair similar;
   *         if catalog versions differ, compare input file sizes.
   *       - For other strategies, catalog version is not a reliable signal, so compare
   *         input file sizes only.
   * A run matches only if every scan-node pair matches. Note that the hash key matching
   * already ensures table names and conjuncts are matched.
   */
  private boolean scanInputStatsMatch(TPlanNodeRun currRun, TPlanNodeRun histRun,
      CanonicalizationStrategy strategy) {
    List<TScanInputStats> currStats = currRun.getScan_input_stats();
    List<TScanInputStats> histStats = histRun.getScan_input_stats();
    // UnionNode with only constant operands and its ancestor nodes have no scans.
    if (!currRun.isSetScan_input_stats() || currStats.isEmpty()) {
      return !histRun.isSetScan_input_stats() || histStats.isEmpty();
    }
    if (currStats.size() != histStats.size()) return false;
    for (int i = 0; i < currStats.size(); i++) {
      TScanInputStats sc = currStats.get(i);
      TScanInputStats sh = histStats.get(i);
      long currRows = sc.getInput_rows();
      long histRows = sh.getInput_rows();
      if (currRows >= 0 && histRows >= 0) {
        if (exceedsThreshold(currRows, histRows)) return false;
      } else {
        // At least one side is missing input_rows. For EXPR_REWRITE, compare the catalog
        // versions first. Note that for other more aggressive strategies it's unsafe to
        // depend on catalog versions. E.g. IGNORE_PARTITION_CONSTANTS maps "year=2009"
        // and "year=2019" to the same partition predicate "year=<CONST>". But "year=2019"
        // picks no files in the functional.alltypes table. We should depend on the total
        // input file size for such cases.
        if (strategy == CanonicalizationStrategy.EXPR_REWRITE
            && sc.isSetCatalog_version() && sh.isSetCatalog_version()
            && sc.getCatalog_version() == sh.getCatalog_version()) {
          continue;
        }
        // In the future input_file_size could be unset, e.g. for KuduScanNode.
        // Currently we just support HdfsScanNode so these should be set.
        Preconditions.checkState(sc.isSetInput_file_size());
        Preconditions.checkState(sh.isSetInput_file_size());
        if (exceedsThreshold(sc.getInput_file_size(), sh.getInput_file_size())) {
          return false;
        }
      }
    }
    return true;
  }

  private int getSimilarRunIndex(List<TPlanNodeRun> runs, TPlanNodeRun currRun,
      CanonicalizationStrategy strategy) {
    for (int i = 0; i < runs.size(); i++) {
      if (scanInputStatsMatch(currRun, runs.get(i), strategy)) return i;
    }
    return -1;
  }

  public void writeStats(THistoricalStatsUpdate stats) {
    for (TPlanNodeRunWithKeys runWithKeys : stats.plan_node_runs) {
      writePlanNodeStats(runWithKeys);
    }
  }

  public void writePlanNodeStats(TPlanNodeRunWithKeys runWithKeys) {
    TPlanNodeRun currRun = runWithKeys.run;
    THboStatsType statsType = runWithKeys.stats_type;
    // TODO: handle races from concurrent writers.
    for (Map.Entry<TCanonicalizationStrategy, String> entry :
        runWithKeys.hash_keys.entrySet()) {
      CanonicalizationStrategy strategy =
          CanonicalizationStrategy.fromThrift(entry.getKey());
      String hashKey = entry.getValue();
      @SuppressWarnings("unchecked")
      HistoricalStatsValue<TPlanNodeRun> statsValue =
          (HistoricalStatsValue<TPlanNodeRun>) getIfPresentTimed(statsType, hashKey);
      if (statsValue == null) {
        cacheBackend_.put(statsType, hashKey, new HistoricalStatsValue<>(currRun));
      } else {
        List<TPlanNodeRun> runs = statsValue.getRuns();
        int similarRunIndex = getSimilarRunIndex(runs, currRun, strategy);
        if (similarRunIndex >= 0) {
          // Remove the similar one since we are adding a newer run.
          runs.remove(similarRunIndex);
        }
        if (runs.size() >= maxRunsPerKey_) {
          // Remove the oldest run since we are at the limit.
          runs.remove(0);
        }
        runs.add(currRun);
        cacheBackend_.put(statsType, hashKey, statsValue);
      }
      LOG.debug("Wrote HBO key: {}, stats type: {}, stats: {}",
          hashKey, statsType, currRun);
    }
  }

  /**
   * Reads one entry from the cache backend, recording read latency and hit/miss into the
   * current frontend profile (if any).
   */
  private Object getIfPresentTimed(THboStatsType statsType, String hashKey) {
    long startNs = System.nanoTime();
    Object value = null;
    try {
      value = cacheBackend_.getIfPresent(statsType, hashKey);
      return value;
    } finally {
      FrontendProfile profile = FrontendProfile.getCurrentOrNull();
      if (profile != null) {
        profile.addToCounter(
            HBO_STATS_READ_TIME, TUnit.TIME_NS, System.nanoTime() - startNs);
        profile.addToCounter(HBO_STATS_READ_COUNT, TUnit.NONE, 1);
        // Always emit HitCount (0 on a miss) so the counter is present even when no read
        // hits the cache.
        profile.addToCounter(HBO_STATS_HIT_COUNT, TUnit.NONE, value != null ? 1 : 0);
      }
    }
  }

  /**
   * Retrieves a matching historical run, trying multiple hash keys in order from most
   * accurate to most aggressive canonicalization strategy. Returns the first match found
   * together with the strategy and hash key that selected it, or null if no match
   * exists.
   *
   * @param hashKeys HBO hash strings keyed by canonicalization strategy.
   * @param node display string for the PlanNode. Only used in logging.
   * @param currRun scan input stats for the current run.
   * @return Matched row count and lookup provenance, or null if no match.
   */
  public PlanNodeStatsMatch getPlanNodeStats(
      Map<CanonicalizationStrategy, String> hashKeys,
      String node, TPlanNodeRun currRun) {
    for (CanonicalizationStrategy strategy : CanonicalizationStrategy.values()) {
      String hashKey = hashKeys.get(strategy);
      if (hashKey == null) continue;
      @SuppressWarnings("unchecked")
      HistoricalStatsValue<TPlanNodeRun> statsValue =
          (HistoricalStatsValue<TPlanNodeRun>) getIfPresentTimed(
              THboStatsType.CARDINALITY, hashKey);
      if (statsValue != null) {
        List<TPlanNodeRun> runs = statsValue.getRuns();
        int similarRunIndex = getSimilarRunIndex(runs, currRun, strategy);
        if (similarRunIndex >= 0) {
          LOG.debug("HBO cache hit for {} using strategy {} (key: {}, currRun: {}):"
                  + "cardinality={}",
              node, strategy, hashKey, currRun,
              runs.get(similarRunIndex).getNum_rows());
          return new PlanNodeStatsMatch(runs.get(similarRunIndex).getNum_rows(),
              strategy, hashKey);
        } else {
          LOG.debug("HBO cache miss for {} using strategy {} (key: {}, "
                  + "scanInputRows: {}). No similar run",
              node, strategy, hashKey, currRun);
        }
      } else {
        LOG.debug("HBO cache miss for {} using strategy {} (key: {}, scanInputRows:"
                + " {}). Hash key not found",
            node, strategy, hashKey, currRun);
      }
    }
    return null;
  }

  /**
   * Drops all stored runs in the configured cache backend. With the in-memory backend,
   * this only affects the coordinator that handles the request.
   *
   * <p>Note on concurrency: this method only clears entries currently in the cache.
   * Since {@link #writePlanNodeStats(TPlanNodeRunWithKeys)} modifies cache entries
   * without holding any locks, a query unregistering concurrently can store a run
   * after this method returns. This race should be handled in the writer implementation.
   *
   * @return the error message if the backend failed to clear. Empty if the cache was
   * cleared successfully
   */
  public @Nonnull String clearCache() {
    LOG.info("Clearing HBO stats cache. Stats before clearing: {}",
        cacheBackend_.getStats());
    return cacheBackend_.clear();
  }

  public String getCacheStats() {
    return cacheBackend_.getStats();
  }
}
