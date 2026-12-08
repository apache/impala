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
import com.google.common.base.Splitter;
import com.google.common.base.Strings;
import java.util.List;
import java.util.Random;

import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.exceptions.CommitStateUnknownException;
import org.apache.iceberg.exceptions.ValidationException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * This class is the DebugAction equivalent from the backend (see DebugActionImpl in
 * debug-util.cc). This is useful to execute certain debug actions (like Sleep, Jitter)
 * which can be executed from the code. The debug actions are passed to the CatalogService
 * using a query option (debug_action).
 */
public class DebugUtils {

  private static final Logger LOG = LoggerFactory.getLogger(DebugUtils.class);
  private static final Random random = new Random();

  // debug action label for introducing HDFS listing delay during listFiles or statuses.
  public static final String REFRESH_HDFS_LISTING_DELAY
      = "catalogd_refresh_hdfs_listing_delay";

  // debug action label for introducing pauses after creating HDFS RemoteIterators.
  public static final String REFRESH_PAUSE_AFTER_HDFS_REMOTE_ITERATOR_CREATION
      = "catalogd_pause_after_hdfs_remote_iterator_creation";

  // debug action label for introducing delay in alter table recover partitions command.
  public static final String RECOVER_PARTITIONS_DELAY = "catalogd_table_recover_delay";

  // debug action label for introducing delay in update stats command.
  public static final String UPDATE_STATS_DELAY = "catalogd_update_stats_delay";

  // debug action label for introducing delay when the catalog operation of INSERT, i.e.
  // CatalogOpExecutor#updateCatalog() finishes.
  public static final String INSERT_FINISH_DELAY = "catalogd_insert_finish_delay";

  // debug action label for Iceberg transaction commit.
  public static final String ICEBERG_COMMIT = "iceberg_commit";

  // debug action label for Iceberg validation check failure.
  public static final String ICEBERG_CONFLICT = "catalogd_iceberg_conflict";

  // debug action label for Iceberg create table.
  public static final String ICEBERG_CREATE = "catalogd_iceberg_create";

  // debug action label for Paimon create table.
  public static final String PAIMON_CREATE = "catalogd_paimon_create";

  // debug action label for throwing an exception during loadFileMetadataForPartitions.
  public static final String LOAD_FILE_METADATA_THROW_EXCEPTION =
      "catalogd_load_file_metadata_throw_exception";

  // debug action label to abort the transaction in updateCatalog.
  public static final String UPDATE_CATALOG_ABORT_INSERT_TXN =
      "catalogd_update_catalog_abort_txn";

  // debug action label to delay event processing.
  public static final String GET_FILTERED_EVENTS_DELAY =
      "catalogd_get_filtered_events_delay";

  // debug action label to inject a delay in processing each HMS event
  public static final String EVENT_PROCESSING_DELAY = "catalogd_event_processing_delay";

  // debug action label to inject a delay in addDbIfNotRemovedLater after the delete-log
  // check and before adding the db to catalog.
  public static final String ADD_DB_AFTER_CHECK_DELAY =
      "catalogd_add_db_after_check_delay";

  // debug action label to inject a delay before getting the db from catalog.
  // Currently only used in addTableIfNotRemovedLater.
  public static final String GET_DB_DELAY = "catalogd_get_db_delay";

  // debug action label for introducing delay in table metadata loading by catalogd.
  public static final String LOAD_METADATA_DELAY = "catalogd_load_metadata_delay";

  // debug action label for introducing delay in loading table metadata.
  public static final String LOAD_TABLES_DELAY = "impalad_load_tables_delay";

  // debug action label for introducing delay in loading file checksums.
  public static final String LOAD_FILE_CHECKSUMS_DELAY =
      "catalogd_load_file_checksums_delay";

  // debug action label for introducing delay in HMS alter_table rename RPC.
  public static final String TABLE_RENAME_DELAY = "catalogd_table_rename_delay";

  // debug action label to inject a delay in removeTableIfNotAddedLater() between the
  // table lookup and the removal.
  public static final String REMOVE_TABLE_IF_NOT_ADDED_LATER_DELAY =
      "catalogd_remove_table_if_not_added_later_delay";

  // debug action to enable eventProcessor
  public static final String ENABLE_EVENT_PROCESSOR = "enable_event_processor";

  // debug action label to inject a delay when waiting SYNC DDL version
  public static final String WAIT_SYNC_DDL_VER_DELAY =
      "catalogd_wait_sync_ddl_version_delay";

  // debug action label for mock that metastore returns partitions with empty values
  // This action is required for repro in the unit test for IMPALA-12856 to mimic the
  // behavior of metastore returning partitions with empty values
  public static final String MOCK_EMPTY_PARTITION_VALUES = "mock_empty_partition_values";

  // debug action label to mock catalogD to mimick that there was failure while
  // obtaining write lock while reloading partitions. This action is required for repro
  // test failure for IMPALA-13126.
  public static final String MOCK_WRITE_LOCK_FAILURE = "mock_write_lock_failure";

  // debug action label inside CatalogServiceCatalog.reset() Db loop section that hold
  // the write lock.
  public static final String RESET_METADATA_LOOP_LOCKED = "reset_metadata_loop_locked";

  // debug action label for introducing delay before collecting catalog results for
  // TWaitForHmsEventResponse.
  public static final String COLLECT_CATALOG_RESULTS_DELAY =
      "collect_catalog_results_delay";

  // debug action label for plan creation.
  public static final String PLAN_CREATE = "plan_create";

  // debug action label inside CatalogServiceCatalog.reset() Db loop section that release
  // the write lock.
  public static final String RESET_METADATA_LOOP_UNLOCKED =
      "reset_metadata_loop_unlocked";

  // debug action label to inject a delay when firing reload events
  public static final String FIRE_RELOAD_EVENT_DELAY = "fire_reload_event_delay";

  // debug action label to inject a delay when checking for older event
  public static final String IS_OLDER_EVENT_CHECK_DELAY = "older_event_check_delay";

  /**
   * Returns true if the label of action is set in the debugActions
   */
  public static boolean hasDebugAction(String debugActions, String label) {
    if (Strings.isNullOrEmpty(debugActions)) {
      return false;
    }
    List<String> actions = Splitter.on('|').splitToList(debugActions);
    for (String action : actions) {
      List<String> components = Splitter.on(':').splitToList(action);
      if (components.isEmpty()) continue;
      if (components.get(0).equalsIgnoreCase(label)) return true;
    }
    return false;
  }

  /**
   * Given list of debug actions, execute the debug action pertaining to the given label.
   * The debugActions string is of the format specified for the query_option/configuration
   * debug_actions. It is generally of the format
   * LABEL:ACTION@ACTION_PARAMS|LABEL:ACTION@ACTION_PARAMS.
   * For example, if the debug action configuration is:
   * CATALOGD_HDFS_LISTING_DELAY:SLEEP@100|CATALOGD_HMS_RPC_DELAY:JITTER@100@0.2
   * Then a when a label "CATALOGD_HDFS_LISTING_DELAY" is provided, this method will sleep
   * for 100 milliseconds. If the label CATALOGD_HMS_RPC_DELAY is provided, this method
   * will sleep for a random value between 1-100 milliseconds with a probability of 0.2.
   *
   * @param debugActions the debug actions with the format given in the description
   *                     above.
   * @param label        the label of action which needs to be executed.
   */
  public static void executeDebugAction(String debugActions, String label) {
    if (Strings.isNullOrEmpty(debugActions)) {
      return;
    }
    List<String> actions = Splitter.on('|').splitToList(debugActions);
    for (String action : actions) {
      List<String> components = Splitter.on(':').splitToList(action);
      if (components.isEmpty()) continue;
      if (!components.get(0).equalsIgnoreCase(label)) continue;
      // found the debug action for the given label
      // get the debug action params
      Preconditions.checkState(components.size() > 1,
          "Invalid debug action " + action);
      List<String> actionParams = Splitter.on('@').splitToList(components.get(1));
      Preconditions.checkState(actionParams.size() > 1,
          "Illegal debug action format found in " + debugActions + " for label "
              + label);
      switch (actionParams.get(0)) {
        case "SLEEP":
          // the debug action params should be of the format SLEEP@<millis>
          Preconditions.checkState(actionParams.size() == 2);
          try {
            int timeToSleepMs = Integer.parseInt(actionParams.get(1).trim());
            LOG.debug("Sleeping for {} msec to execute debug action {}",
                timeToSleepMs, label);
            Thread.sleep(timeToSleepMs);
          } catch (NumberFormatException ex) {
            LOG.error("Invalid number format in debug action {}", action);
          } catch (InterruptedException e) {
            LOG.warn("Sleep interrupted for the debug action {}", label);
          }
          break;
        case "JITTER":
          // the JITTER debug action is of format JITTER@<millis>[@<probability>}
          Preconditions.checkState(actionParams.size() <= 3);
          try {
            int maxTimeToSleepMs = Integer.parseInt(actionParams.get(1).trim());
            boolean shouldExecute = true;
            if (actionParams.size() == 3) {
              shouldExecute = parseProbability(actionParams.get(2));
            }
            if (!shouldExecute) {
              continue;
            }
            long timeToSleepMs = random.nextInt(maxTimeToSleepMs);
            LOG.debug("Sleeping for {} msec to execute debug action {}",
                timeToSleepMs, action);
            Thread.sleep(timeToSleepMs);
          } catch (NumberFormatException ex) {
            LOG.error("Invalid number format in debug action {}", action);
          } catch (InterruptedException ex) {
            LOG.warn("Sleep interrupted for the debug action {}", label);
          }
          break;
        case "EXCEPTION":
          // the EXCEPTION debug action is of format EXCEPTION@<exception_type>@parameter
          Preconditions.checkState(actionParams.size() == 3,
              "EXCEPTION debug action needs 3 action params");
          String exceptionClazz = actionParams.get(1);
          String param = actionParams.get(2);
          RuntimeException exceptionToThrow = null;
          switch (exceptionClazz.toLowerCase()) {
            case "commitfailedexception":
              exceptionToThrow = new CommitFailedException(param);
              break;
            case "commitstateunknownexception":
              exceptionToThrow =
                  new CommitStateUnknownException(new RuntimeException(param));
              break;
            case "validationexception":
              exceptionToThrow = new ValidationException(param);
              break;
            case "icebergalreadyexistsexception":
              exceptionToThrow = new org.apache.iceberg.exceptions.
                  AlreadyExistsException("Table already exists");
              break;
            default:
              LOG.error("Debug action exception class {} is not implemented",
                  exceptionClazz);
              break;
          }
          if (exceptionToThrow != null) {
            LOG.info("Throwing DebugAction exception of class {}", exceptionClazz);
            throw exceptionToThrow;
          }
          break;
        default:
          LOG.error("Debug action {} is not implemented", actionParams.get(0));
      }
    }
  }


  /**
   * Parses the probability action parameter of a debug action.
   *
   * @return true if the action should be executed, else false.
   */
  private static boolean parseProbability(String probability) {
    double p = Double.parseDouble(probability.trim());
    if (p <= 0 || p > 1.0) {
      return false;
    }
    return random.nextDouble() < p;
  }
}
