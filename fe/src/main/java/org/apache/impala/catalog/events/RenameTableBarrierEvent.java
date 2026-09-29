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

package org.apache.impala.catalog.events;

import com.codahale.metrics.Timer;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;

import org.apache.impala.catalog.CatalogException;
import org.apache.impala.catalog.Db;
import org.apache.impala.catalog.IncompleteTable;
import org.apache.impala.catalog.Table;
import org.apache.impala.catalog.events.MetastoreEvents.DerivedMetastoreEventContext;
import org.apache.impala.catalog.events.MetastoreEvents.DerivedMetastoreTableEvent;
import org.apache.impala.catalog.events.MetastoreEvents.MetastoreEventType;
import org.apache.impala.catalog.events.MetastoreEvents.MetastoreTableEvent;
import org.apache.impala.common.Reference;
import org.apache.impala.service.BackendConfig;
import org.apache.impala.util.DebugUtils;

import static org.apache.impala.catalog.Table.TBL_EVENTS_PROCESS_DURATION;

/**
 * An instance of this class is used to synchronize the source and target TableProcessors
 * to process rename table event. It holds the reference to alter table event through
 * context, pseudo-event(either drop or create table) and the combined processing state
 * of the pseudo-events.
 * <p>
 * When alter table event for rename is seen at the event dispatcher, two instances of
 * this class are created. One instance is with a drop table pseudo-event and the other
 * is with a create table pseudo-event. Both instances have the same reference to
 * processing state i.e., {@link RenameEventState} and
 * context i.e., {@link DerivedMetastoreEventContext}. These events are dispatched to
 * appropriate DbEventExecutor.
 * <p>
 * When a TableProcessor's event processing encounter an instance of
 * {@link RenameTableBarrierEvent}, it determines whether the event can be processed at
 * the moment with {@link RenameTableBarrierEvent#canProcess()}. Event can be processed
 * only iff it is drop table pseudo-event, or it is create table pseudo-event and drop
 * table pseudo-event is already processed.
 * <p>
 * This ensures that table is removed from the source TableProcessor prior to creation
 * on the target TableProcessor.
 *
 * @see org.apache.impala.catalog.events.TableEventExecutor.TableProcessor
 */
public class RenameTableBarrierEvent extends DerivedMetastoreTableEvent {
  // Drop table or Create table event
  private final MetastoreTableEvent pseudoEvent_;

  // Combined event processing state of both the pseudo-events
  private final RenameEventState state_;

  /**
   * Rename event processing state of alter table rename event. It is combined state of
   * both pseudo-events.
   */
  static class RenameEventState {
    // Whether pseudo drop table event is skipped upon the event process.
    private boolean dropSkipped_ = false;

    // Whether pseudo drop table event is processed.
    private boolean dropProcessed_ = false;

    // Whether pseudo create table event is skipped upon the event process.
    private boolean createSkipped_ = false;

    // Whether pseudo create table event is processed.
    private boolean createProcessed_ = false;

    // Executor of the TableProcessor that has the pseudo create table event queued. It is
    // signalled when the pseudo drop table event is processed.
    private TableEventExecutor createEventExecutor_;

    /**
     * Sets the executor of the TableProcessor that has the pseudo create table event
     * queued.
     * @param executor Executor to wake up once the pseudo drop table event is processed
     */
    synchronized void setCreateEventExecutor(TableEventExecutor executor) {
      createEventExecutor_ = executor;
    }

    /**
     * Gets the executor of the TableProcessor that has the pseudo create table event
     * queued.
     * @return TableEventExecutor if the pseudo create table event is already enqueued.
     *         Null otherwise
     */
    synchronized TableEventExecutor getCreateEventExecutor() {
      return createEventExecutor_;
    }

    /**
     * Determines whether pseudo drop table event is processed.
     * @return True if the pseudo drop table event is processed. False otherwise
     */
    synchronized boolean isDropProcessed() {
      return dropProcessed_;
    }

    /**
     * Determines whether pseudo create table event is processed.
     * @return True if the pseudo create table event is processed. False otherwise
     */
    synchronized boolean isCreateProcessed() {
      return createProcessed_;
    }

    /**
     * Sets the pseudo-event process result
     * @param eventType Metastore event type. It can be either drop or create table event.
     * @param skipped Indicates whether the pseudo-event processing is skipped
     */
    synchronized void setProcessed(MetastoreEventType eventType, boolean skipped) {
      if (eventType == MetastoreEventType.DROP_TABLE) {
        Preconditions.checkState(!dropProcessed_);
        dropSkipped_ = skipped;
        dropProcessed_ = true;
      } else {
        Preconditions.checkState(eventType == MetastoreEventType.CREATE_TABLE);
        Preconditions.checkState(!createProcessed_);
        createSkipped_ = skipped;
        createProcessed_ = true;
      }
    }

    /**
     * Determines whether both pseudo drop and create table events are skipped. This
     * method returns true only when both pseudo drop and create table events are
     * processed and skipped. Otherwise, false.
     * @return True or False
     */
    private synchronized boolean isSkipped() {
      return dropSkipped_ && createSkipped_;
    }
  }

  RenameTableBarrierEvent(DerivedMetastoreEventContext context,
      MetastoreTableEvent pseudoEvent, RenameEventState state) {
    super(context, pseudoEvent.event_);
    Preconditions.checkArgument(state != null);
    Preconditions.checkArgument(
        pseudoEvent.getEventType() == MetastoreEventType.DROP_TABLE ||
        pseudoEvent.getEventType() == MetastoreEventType.CREATE_TABLE);
    pseudoEvent_ = pseudoEvent;
    state_ = state;
  }

  /**
   * Determines whether this event can be processed. TableProcessor uses this method to
   * check if the event can be processed before processing it.
   * @return True if the event can be processed. False otherwise
   */
  boolean canProcess() {
    if (getEventType() == MetastoreEventType.DROP_TABLE) return !state_.isDropProcessed();
    return state_.isDropProcessed() && !state_.isCreateProcessed();
  }

  private void updateStatus(boolean skip) {
    state_.setProcessed(getEventType(), skip);
    if (getEventType() == MetastoreEventType.DROP_TABLE) {
      // The pseudo create table event can be processed now. Wake up its executor. If the
      // pseudo create table event is not enqueued yet, its enqueue wakes up the executor.
      TableEventExecutor createEventExecutor = state_.getCreateEventExecutor();
      if (createEventExecutor != null) createEventExecutor.signal();
      return;
    }
    // The pseudo create table event is always processed after the pseudo drop table
    // event. So it updates the skipped metric and delete event log once both
    // pseudo-events are processed.
    Preconditions.checkState(state_.isDropProcessed(),
        "Pseudo drop table event should have been processed");
    if (state_.isSkipped()) {
      // Update the skipped metric if both events are skipped
      metrics_.getCounter(MetastoreEventsProcessor.EVENTS_SKIPPED_METRIC).inc();
      getActualEvent().debugLog("Incremented skipped metric to {}",
          metrics_.getCounter(MetastoreEventsProcessor.EVENTS_SKIPPED_METRIC).getCount());
    }
    catalog_.getMetastoreEventProcessor().getDeleteEventLog().removeEvent(getEventId());
  }

  @VisibleForTesting
  RenameEventState getState() {
    return state_;
  }

  /**
   * Sets the executor of the TableProcessor that has this pseudo create table event
   * queued, so that it can be signalled when the pseudo drop table event is processed.
   * It is invoked when this event is enqueued to a TableProcessor.
   * @param executor Executor to wake up once the pseudo drop table event is processed
   */
  void setCreateEventExecutor(TableEventExecutor executor) {
    Preconditions.checkState(getEventType() == MetastoreEventType.CREATE_TABLE,
        "Executor can be set only for pseudo create table event");
    state_.setCreateEventExecutor(executor);
  }

  @Override
  public void processIfEnabled() throws CatalogException {
    Preconditions.checkState(canProcess());
    if (getActualEvent().isEventProcessingDisabled()) {
      updateStatus(true);
      return;
    }
    if (getEventType() == MetastoreEventType.DROP_TABLE) {
      // Execute debug action before processing first pseudo-event i.e., before the pseudo
      // drop table event
      DebugUtils.executeDebugAction(BackendConfig.INSTANCE.debugActions(),
          DebugUtils.EVENT_PROCESSING_DELAY);
    }
    process();
    if (getEventType() == MetastoreEventType.CREATE_TABLE) {
      // Inject error once both pseudo-events are processed i.e., after the pseudo create
      // table event
      getActualEvent().injectErrorIfNeeded();
    }
  }

  @Override
  protected void process() throws CatalogException {
    Timer.Context context = null;
    Db db = catalog_.getDb(getDbName());
    Table table = null;
    if (db != null) table = db.getTable(getTableName());
    if (table != null && !(table instanceof IncompleteTable)) {
      context = table.getMetrics().getTimer(TBL_EVENTS_PROCESS_DURATION).time();
    }
    String fqTableName = getFullyQualifiedTblName();
    boolean skipped = true;
    try {
      if (getEventType() == MetastoreEventType.DROP_TABLE) {
        if (table != null && catalogOpExecutor_.removeTableIfNotAddedLater(getEventId(),
            getDbName(), getTableName(), new Reference<>())) {
          skipped = false;
          getActualEvent().infoLog("Successfully removed table {}", fqTableName);
          metrics_.getCounter(MetastoreEventsProcessor.NUMBER_OF_TABLES_REMOVED).inc();
        }
      } else {
        Preconditions.checkState(getEventType() == MetastoreEventType.CREATE_TABLE);
        if (db != null && catalogOpExecutor_.addTableIfNotRemovedLater(getEventId(),
            pseudoEvent_.getTable())) {
          skipped = false;
          getActualEvent().infoLog("Successfully added table {}", fqTableName);
          metrics_.getCounter(MetastoreEventsProcessor.NUMBER_OF_TABLES_ADDED).inc();
        }
      }
    } finally {
      if (context != null) context.stop();
    }
    updateStatus(skipped);
  }

  @Override
  protected boolean onFailure(Exception e) {
    return false;
  }

  @Override
  protected boolean shouldSkipWhenSyncingToLatestEventId() {
    throw new UnsupportedOperationException(
        "Not supported for rename table barrier event");
  }

  @Override
  protected boolean isEventProcessingDisabled() {
    throw new UnsupportedOperationException(
        "Not supported for rename table barrier event");
  }

  @Override
  protected void processTableEvent() {
    throw new UnsupportedOperationException(
        "Not supported for rename table barrier event");
  }

  @Override
  protected SelfEventContext getSelfEventContext() {
    throw new UnsupportedOperationException(
        "Not supported for rename table barrier event");
  }

  @Override
  public String getEventDesc() {
    return getActualEvent().getEventDesc() + " pseudo-event " + getEventType();
  }
}
