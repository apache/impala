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

import com.codahale.metrics.Counter;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;
import com.google.common.util.concurrent.ThreadFactoryBuilder;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.impala.catalog.events.MetastoreEvents.DropTableEvent;
import org.apache.impala.catalog.events.MetastoreEvents.MetastoreDatabaseEvent;
import org.apache.impala.catalog.events.MetastoreEvents.MetastoreEvent;
import org.apache.impala.catalog.events.MetastoreEvents.MetastoreEventType;
import org.apache.impala.catalog.events.TableEventExecutor.TableProcessor;
import org.apache.impala.common.PrintUtils;
import org.apache.impala.service.BackendConfig;
import org.apache.impala.util.ClassUtil;
import org.apache.impala.util.ThreadNameAnnotator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * An instance of this class has an execution thread, manage events of multiple
 * databases(i.e., with {@link DbProcessor}). An instance of DbProcessor is maintained
 * for each database within the DbEventExecutor. On each pass of the executor's process
 * loop, {@link DbProcessor#process()} is invoked for each DbProcessor it manages.
 * Once a DbEventExecutor is assigned to a database, all the subsequent events of the
 * database and its tables are dispatched to the same DbEventExecutor.
 * <p>
 * DbEventExecutor has a fixed list of {@link TableEventExecutor}. An instance of
 * TableEventExecutor has an execution thread. They are assigned to the tables of
 * databases managed by the instance of DbEventExecutor. Henceforth, all its subsequent
 * table events are dispatched to the same TableEventExecutor. DbEventExecutor is
 * responsible for assigning and un-assigning DbEventExecutors and TableEventExecutors
 * to dbs and tables respectively, dispatching events to appropriate DbProcessor
 * and TableProcessor, processing database events in DbProcessors.
 *
 * <p> This class is instantiated by {@link EventExecutorService}, which invokes the
 * following methods of this class in a synchronized manner:
 * {@link DbEventExecutor#start()}, {@link DbEventExecutor#stop()},
 * {@link DbEventExecutor#cleanup()}, {@link DbEventExecutor#clear()} and
 * {@link DbEventExecutor#enqueue(MetastoreEvent)}
 *
 * @see org.apache.impala.catalog.events.DbEventExecutor.DbProcessor
 * @see org.apache.impala.catalog.events.TableEventExecutor
 * @see org.apache.impala.catalog.events.TableEventExecutor.TableProcessor
 */
public class DbEventExecutor {
  private static final Logger LOG = LoggerFactory.getLogger(DbEventExecutor.class);

  // Interval at which an executor having DbProcessors wakes up to remove the eligible
  // idle TableProcessors
  private static final long CLEANUP_CHECK_INTERVAL_MS = 1000;

  // Database name to DbEventExecutor assignment
  private final Map<String, DbEventExecutor> dbNameToEventExecutor_;

  // Executor name, like "DbEventExecutor-0"
  private final String name_;
  private final MetastoreEventsProcessor eventProcessor_;

  // Executor service for the executor
  private final ExecutorService service_;

  // Waiter for the executor thread to wake up when it has work and to wait when no work
  private final EventExecutorWaiter waiter_ = new EventExecutorWaiter();

  // Database name to DbProcessor map. DbProcessors managed by the DbEventExecutor
  private final Map<String, DbProcessor> dbProcessors_ = new ConcurrentHashMap<>();

  // List of TableEventExecutor that can be assigned to the tables of databases
  // managed by the DbEventExecutor
  private final List<TableEventExecutor> tableEventExecutors_;

  // Fully qualified table name to TableEventExecutor assignment
  private final Map<String, TableEventExecutor> tableToEventExecutor_ =
      new ConcurrentHashMap<>();

  // Outstanding events to process count
  private AtomicLong outstandingEventCount_ = new AtomicLong();

  /**
   * A DbProcessor contains information about database. It maintains input event
   * queue(to receive db events and table events from the dispatcher). Upon
   * {@link DbProcessor#process()} invocation by DbEventExecutor thread, events are
   * segregated from the input event queue as database events and table events. Table
   * events are dispatched to the appropriate {@link TableProcessor} for processing.
   * Database events are wrapped in {@link DbBarrierEvent}, enqueued to barrier events
   * queue for processing and are also dispatched to all the available TableProcessors
   * of the database(i.e., in the DbProcessor). Once the TableProcessors reach the
   * DbBarrierEvent and indicate that to DbProcessor, event is processed and marked
   * as processed.
   *
   * @see org.apache.impala.catalog.events.DbBarrierEvent
   * @see org.apache.impala.catalog.events.TableEventExecutor.TableProcessor
   */
  public static class DbProcessor {
    // DB name
    private final String dbName_;

    // last event queued time
    private long lastEventQueuedTime_;

    // Used to skip all events prior to this event id
    private final AtomicLong skipEventId_ = new AtomicLong(-1);
    private final DbEventExecutor dbEventExecutor_;

    // Input event queue to receive db events and table events from the dispatcher
    private final Queue<MetastoreEvent> inEvents_ = new ConcurrentLinkedQueue<>();
    private final Queue<DbBarrierEvent> barrierEvents_ = new ConcurrentLinkedQueue<>();

    // TableProcessors for the database
    private final Map<String, TableProcessor> tableProcessors_ =
        new ConcurrentHashMap<>();

    /**
     * Indicates whether DbProcessor is terminating. Events are dispatched and processed
     * only when isTerminating_ is false.
     * <p>
     * DbProcessor event queueing {@link DbProcessor#enqueue(MetastoreEvent)},
     * event dispatching and processing (i.e., {@link DbProcessor#process()}) and clearing
     * (i.e., {@link DbProcessor#clear()}) are invoked from  different threads.
     * <p>
     * {@link DbProcessor#enqueue(MetastoreEvent)} acquires processorLock_ to atomically
     * update the event queue, increment outstanding event count, so that
     * {@link DbProcessor#process()} gets the consistent view of them together.
     * <p>
     * {@link DbProcessor#clear()} acquires processorLock_ to immediately set
     * isTerminating_ to true, thereby preventing any further event dispatching or
     * processing.
     * <p>
     * {@link DbProcessor#process()} acquires processorLock_ in following cases:
     * <ul>
     * <li> To protect event dispatching in
     * {@link DbProcessor#dispatchDbEvent(MetastoreDatabaseEvent)} and
     * {@link DbProcessor#dispatchTableEvent(MetastoreEvent)}. Event can be dispatched to
     * the appropriate TableProcessors only if the DbProcessor is not terminating.</li>
     * <li> To check if DbProcessor is not terminating before processing an event in
     * {@link DbProcessor#processDbEvents()}, using {@link DbProcessor#isTerminating()}.
     * </li>
     * <li> To safely poll dispatched and processed events from inEvents_ and
     * barrierEvents_, and to decrement the outstanding event count in
     * {@link DbProcessor#process()} and {@link DbProcessor#processDbEvents()}
     * respectively, if the DbProcessor is not terminating.</li>
     * </ul>
     * <p>
     * Normally, a DbProcessor is removed after an idle timeout, determined by
     * {@link DbProcessor#canBeRemoved()}. However, when {@link DbEventExecutor#clear()}
     * or {@link DbEventExecutor#stop()} is invoked, all associated DbProcessors are
     * forcibly cleared and removed.
     * <p>
     * There is no lock contention between the {@link DbEventExecutor#stop()} and
     * {@link DbEventExecutor#process()} flows, since the process loop is stopped
     * by stop(). Also, there is no lock contention between the
     * {@link DbEventExecutor#enqueue(MetastoreEvent)}, {@link DbEventExecutor#cleanup()},
     * {@link DbEventExecutor#clear()} and {@link DbEventExecutor#stop()} because
     * {@link EventExecutorService} invokes these methods in a synchronized manner.
     */
    private final Object processorLock_ = new Object();
    private boolean isTerminating_ = false;

    private DbProcessor(DbEventExecutor executor, String dbName) {
      dbEventExecutor_ = executor;
      dbName_ = dbName;
    }

    /**
     * Gets Metastore event processor
     * @return
     */
    private MetastoreEventsProcessor getEventProcessor() {
      return dbEventExecutor_.eventProcessor_;
    }

    /**
     * Queue event to the DbProcessor for processing.
     * @param event Metastore event
     */
    private void enqueue(MetastoreEvent event) {
      lastEventQueuedTime_ = System.currentTimeMillis();
      if (event.getEventType() == MetastoreEventType.DROP_DATABASE) {
        skipEventId_.set(event.getEventId());
      }
      synchronized (processorLock_) {
        Preconditions.checkState(!isTerminating());
        inEvents_.offer(event);
        dbEventExecutor_.incrOutstandingEventCount();
      }
      event.debugLog("Enqueued for db: {} on executor: {}", dbName_,
          dbEventExecutor_.name_);
    }

    /**
     * Determines whether the DbProcessor can be removed.
     * @return True if DbProcessor can be removed from the DbEventExecutor. False
     *         otherwise
     */
    private boolean canBeRemoved() {
      return inEvents_.isEmpty() && barrierEvents_.isEmpty() &&
          tableProcessors_.isEmpty() &&
          (System.currentTimeMillis() - lastEventQueuedTime_) >
              BackendConfig.INSTANCE.getMinEventProcessorIdleMs();
    }

    /**
     * Dispatch the event to appropriate TableProcessor for processing
     * @param event Metastore event
     */
    private void dispatchTableEvent(MetastoreEvent event) {
      String tableName = event.getTableName().toLowerCase();
      String fqTableName = dbEventExecutor_.getFqTableName(event.getDbName(), tableName);
      synchronized (processorLock_) {
        if (isTerminating()) return;
        TableEventExecutor tableEventExecutor =
            dbEventExecutor_.getOrAssignTableEventExecutor(fqTableName);
        TableProcessor tableProcessor =
            tableEventExecutor.getOrCreateTableProcessor(fqTableName);
        tableProcessors_.put(tableName, tableProcessor);
        // Prepend all the outstanding db barrier events to TableProcessor so that they
        // do not process the table events received before these db barrier events are
        // processed
        if (tableProcessor.isEmpty()) barrierEvents_.forEach(tableProcessor::enqueue);
        tableProcessor.enqueue(event);
      }
    }

    /**
     * Dispatch the database event to all its TableProcessors and queue it for local
     * processing as well.
     * @param event Metastore database event
     */
    private void dispatchDbEvent(MetastoreDatabaseEvent event) {
      DbBarrierEvent barrierEvent;
      synchronized (processorLock_) {
        if (isTerminating()) return;
        barrierEvent = new DbBarrierEvent(event, dbEventExecutor_);
        tableProcessors_.values().forEach(tableProcessor -> {
          if (!tableProcessor.isEmpty()) tableProcessor.enqueue(barrierEvent);
        });
        barrierEvents_.offer(barrierEvent);
        dbEventExecutor_.incrOutstandingEventCount();
      }
    }

    /**
     * Method invoked after processing the event.
     * @param event Db barrier event
     */
    private void postProcessEvent(DbBarrierEvent event) {
      MetastoreEventsProcessor eventProcessor = getEventProcessor();
      event.markProcessed();
      eventProcessor.getEventExecutorService()
          .removeFromInProgressLog(event.getEventId());
      if (event.getEventType() == MetastoreEventType.DROP_DATABASE) {
        eventProcessor.getDeleteEventLog().removeEvent(event.getEventId());
      }
      // Wake up the executors of the TableProcessors that are waiting on this barrier
      // event. Only the ones having events queued can be waiting on it.
      tableProcessors_.values().forEach(tableProcessor -> {
        if (!tableProcessor.isEmpty()) tableProcessor.getTableEventExecutor().signal();
      });
    }

    /**
     * Process the database event
     * @param barrierEvent Db Barrier event
     * @return True if event is processed. False otherwise
     * @throws Exception
     */
    private boolean processDbEvent(DbBarrierEvent barrierEvent) throws Exception {
      if (isTerminating()) return false;
      if (barrierEvent.getExpectedProceedCount() != 0) return false;
      try (ThreadNameAnnotator tna = new ThreadNameAnnotator(
          String.format("Processing %s for db: %s", barrierEvent.getEventDesc(),
              dbName_))) {
        long processingStartTime = System.currentTimeMillis();
        barrierEvent.processIfEnabled();
        barrierEvent.infoLog("Scheduling delay: {}, Process time: {}",
            PrintUtils.printTimeMs(processingStartTime - barrierEvent.getDispatchTime()),
            PrintUtils.printTimeMs(System.currentTimeMillis() - processingStartTime));
      } catch (Exception processingEx) {
        try {
          if (!barrierEvent.onFailure(processingEx)) {
            throw processingEx;
          }
        } catch (Exception onFailureEx) {
          barrierEvent.errorLog("Failed to handle event processing failure for db: {}",
              dbName_, onFailureEx);
          throw processingEx;
        }
      }
      return true;
    }

    /**
     * Process the database events
     * @throws EventProcessException
     */
    private void processDbEvents() throws EventProcessException {
      DbBarrierEvent barrierEvent;
      while ((barrierEvent = barrierEvents_.peek()) != null) {
        try {
          boolean isProcessed = processDbEvent(barrierEvent);
          if (!isProcessed) return;
          postProcessEvent(barrierEvent);
          synchronized (processorLock_) {
            if (isTerminating()) return;
            Preconditions.checkState(barrierEvents_.poll() == barrierEvent);
            dbEventExecutor_.decrOutstandingEventCount(1);
          }
        } catch (Exception e) {
          throw new EventProcessException(barrierEvent.getEvent(), e);
        }
      }
    }

    /**
     * Clears the DbProcessor and all its TableProcessor forcefully.
     */
    private void clear() {
      // Set isTerminating_ to true before clearing the events from queues.
      // ConcurrentLinkedQueue.clear() is not atomic
      synchronized (processorLock_) {
        isTerminating_ = true;
      }
      // size() is O(n) operation for ConcurrentLinkedQueue. These queues are not updated
      // from other places if isTerminating_ becomes true.
      dbEventExecutor_.decrOutstandingEventCount(inEvents_.size());
      dbEventExecutor_.decrOutstandingEventCount(barrierEvents_.size());
      inEvents_.clear();
      barrierEvents_.clear();
      lastEventQueuedTime_ = 0;
      cleanIfNecessary(true);
      Preconditions.checkState(tableProcessors_.isEmpty());
    }

    /**
     * Removes all TableProcessor forcefully or just the idle TableProcessors if any.
     * <p>
     * Note: This method can be called from multiple threads. It is thread safe and
     * reentrant. Methods invoked from it are safe and reentrant too.
     * @param force Passed with true to indicate the removal of all the TableProcessors.
     *              And false to indicate the removal of idle TableProcessor if any.
     */
    private void cleanIfNecessary(boolean force) {
      Iterator<TableProcessor> it = tableProcessors_.values().iterator();
      while (it.hasNext()) {
        TableProcessor tableProcessor = it.next();
        if (force || tableProcessor.canBeRemoved()) {
          TableEventExecutor tableEventExecutor = tableProcessor.getTableEventExecutor();
          tableEventExecutor.deleteTableProcessor(tableProcessor.getTableName());
          dbEventExecutor_.unAssignTableEventExecutor(tableProcessor.getTableName());
          it.remove();
        }
      }
    }

    /**
     * Determines whether DbProcessor is terminating.
     * @return True if terminating. False otherwise
     */
    private boolean isTerminating() {
      synchronized (processorLock_) {
        if (isTerminating_ && LOG.isDebugEnabled()) {
          LOG.debug("Processor is terminating for db: {}. Caller stacktrace: {}", dbName_,
              ClassUtil.getStackTraceForThread());
        }
        return isTerminating_;
      }
    }

    /**
     * Skip the metastore event from processing if possible.
     * @param event Metastore event
     * @return True if event is skipped. Else false.
     */
    private boolean skipEventIfPossible(MetastoreEvent event) {
      if (event.getEventId() >= skipEventId_.get() || event instanceof DropTableEvent ||
          event instanceof RenameTableBarrierEvent) {
        return false;
      }
      Counter eventSkipCounter = event.getMetrics()
          .getCounter(MetastoreEventsProcessor.EVENTS_SKIPPED_METRIC);
      eventSkipCounter.inc();
      event.debugLog("Incremented skipped metric to {}", eventSkipCounter.getCount());
      MetastoreEventsProcessor eventProcessor = getEventProcessor();
      eventProcessor.getEventExecutorService()
          .removeFromInProgressLog(event.getEventId());
      if (event.isDropEvent()) {
        eventProcessor.getDeleteEventLog().removeEvent(event.getEventId());
      }
      return true;
    }

    /**
     * Dispatches the table events and database events to the TableProcessors that needs
     * to process them.
     * @param event Metastore event
     * @return True if event is dispatched. False otherwise
     */
    private boolean dispatchEvent(MetastoreEvent event) {
      if (isTerminating()) return false;
      MetastoreEventsProcessor eventProcessor = getEventProcessor();
      if (!eventProcessor.canProcessEventInCurrentStatus()) {
        LOG.warn("Event processing is skipped for executor: {} since status is {}",
            dbEventExecutor_.name_, eventProcessor.getStatus());
        return false;
      }
      if (!skipEventIfPossible(event)) {
        if (event.isDatabaseEvent()) {
          dispatchDbEvent((MetastoreDatabaseEvent) event);
        } else {
          dispatchTableEvent(event);
        }
      }
      return true;
    }

    /**
     * Process the events on the DbProcessor. It is invoked from DbEventExecutor's thread
     * on each pass of its process loop. It dispatches table events and database events to
     * the TableProcessors that need to process them and also processes the database
     * events that are eligible for processing.
     * @throws EventProcessException
     */
    private void process() throws EventProcessException {
      MetastoreEvent event;
      while ((event = inEvents_.peek()) != null) {
        try {
          boolean isDispatched = dispatchEvent(event);
          if (!isDispatched) return;
          synchronized (processorLock_) {
            if (isTerminating()) return;
            Preconditions.checkState(inEvents_.poll() == event);
            dbEventExecutor_.decrOutstandingEventCount(1);
          }
        } catch (Exception e) {
          throw new EventProcessException(event.getEvent(), e);
        }
      }
      processDbEvents();
      cleanIfNecessary(false);
    }

    /**
     * Determines whether all events with event ids less than or equal to the given event
     * id have been processed for this database.
     * @param eventId Event id up to which events are expected to be processed
     * @return True if all events up to the given event id are processed. False otherwise
     */
    private boolean isProcessed(long eventId) {
      synchronized (processorLock_) {
        // Return false if the DbProcessor is being terminated. May happen when event
        // processor is being paused or stopped concurrently.
        if (isTerminating()) return false;
        if (!inEvents_.isEmpty() &&
            inEvents_.peek().getEventId() <= eventId) return false;
        return barrierEvents_.isEmpty() || barrierEvents_.peek().getEventId() > eventId;
      }
    }
  }

  DbEventExecutor(MetastoreEventsProcessor eventProcessor, String name,
      int numTableEventExecutor, Map<String, DbEventExecutor> dbNameToEventExecutor) {
    Preconditions.checkArgument(eventProcessor != null);
    Preconditions.checkArgument(dbNameToEventExecutor != null);
    Preconditions.checkArgument(numTableEventExecutor > 0);
    eventProcessor_ = eventProcessor;
    name_ = "DbEventExecutor-" + name;
    service_ = Executors.newSingleThreadExecutor(
        new ThreadFactoryBuilder().setDaemon(true).setNameFormat(name_).build());
    tableEventExecutors_ = new ArrayList<>(numTableEventExecutor);
    for (int i = 0; i < numTableEventExecutor; i++) {
      tableEventExecutors_.add(
          new TableEventExecutor(eventProcessor, name_, String.valueOf(i)));
    }
    dbNameToEventExecutor_ = dbNameToEventExecutor;
  }

  @VisibleForTesting
  List<TableEventExecutor> getTableEventExecutors() {
    return tableEventExecutors_;
  }

  /**
   * Gets the DbProcessor count within the DbEventExecutor.
   * @return Count of DbProcessor
   */
  long getDbCount() {
    return dbProcessors_.size();
  }

  /**
   * Increments the outstanding event count for the DbEventExecutor.
   * <p>
   * This method is invoked in the following cases:
   * <ul>
   * <li> When a metastore event is added to the inEvents_ queue on the
   * DbProcessor via {@link DbProcessor#enqueue(MetastoreEvent)}.</li>
   * <li> When a DbBarrierEvent is added to the barrierEvents_ queue on the DbProcessor
   * via {@link DbProcessor#dispatchDbEvent(MetastoreDatabaseEvent)}.</li>
   * </ul>
   */
  private void incrOutstandingEventCount() {
    outstandingEventCount_.incrementAndGet();
  }

  /**
   * Decrements the outstanding event count by the given value for the DbEventExecutor.
   * <p>
   * This method is invoked in the following cases:
   * <ul>
   * <li> When a metastore event is processed by the DbProcessor and removed from the
   * inEvents_ queue in {@link DbProcessor#process()}.</li>
   * <li> When a DbBarrierEvent is processed by the DbProcessor and removed from the
   * barrierEvents_ queue in {@link DbProcessor#processDbEvents()}.</li>
   * <li> When a DbProcessor is cleared in {@link DbProcessor#clear()}.</li>
   * </ul>
   * @param delta Value to decrement
   */
  private void decrOutstandingEventCount(long delta) {
    Preconditions.checkState(outstandingEventCount_.addAndGet(-delta) >= 0,
        "outstandingEventCount is negative after decrement.");
  }

  /**
   * Gets the aggregated outstanding event count of the DbEventExecutor and all its
   * TableEventExecutors.
   * @return Outstanding event count
   */
  long getOutstandingEventCount() {
    long outstandingEventCount = outstandingEventCount_.get();
    return outstandingEventCount + tableEventExecutors_.stream()
        .mapToLong(TableEventExecutor::getOutstandingEventCount).sum();
  }

  /**
   * Wakes up the DbEventExecutor thread.
   */
  void signal() {
    waiter_.signal();
  }

  /**
   * Starts the DbEventExecutor.
   */
  void start() {
    Preconditions.checkNotNull(service_);
    service_.submit(this::processLoop);
    tableEventExecutors_.forEach(TableEventExecutor::start);
    LOG.debug("Started executor: {}", name_);
  }

  /**
   * Process loop of the executor thread.
   */
  private void processLoop() {
    while (!waiter_.isStopped()) {
      try {
        process();
      } catch (Throwable e) {
        // process() handles the event processing failures by itself. Catch anything else
        // so that the executor thread does not die silently, leaving its DbProcessors
        // unserviced for the lifetime of the process.
        LOG.error("Unexpected error in process of executor: {}", name_, e);
      }
      // When there are DbProcessors, wake up on an interval to remove the eligible idle
      // TableProcessors; otherwise wait indefinitely to be signalled.
      long timeoutMs = dbProcessors_.isEmpty() ? 0 : CLEANUP_CHECK_INTERVAL_MS;
      if (!waiter_.await(timeoutMs)) break;
    }
    LOG.debug("Process loop exited for executor: {}", name_);
  }

  /**
   * Removes all DbProcessors forcefully or just the idle DbProcessors if any
   * <p>
   * Note: This method can be called from multiple threads. It is thread safe and
   * reentrant. Methods invoked from it are safe and reentrant too.
   * @param force Passed with true to indicate the removal of all the DbProcessors. And
   *              false to indicate the removal of idle DbProcessor if any.
   */
  private void cleanIfNecessary(boolean force) {
    Iterator<DbProcessor> it = dbProcessors_.values().iterator();
    while (it.hasNext()) {
      DbProcessor dbProcessor = it.next();
      if (force) dbProcessor.clear();
      if (dbProcessor.canBeRemoved()) {
        unAssignEventExecutor(dbProcessor.dbName_);
        it.remove();
      }
    }
  }

  /**
   * Cleanup the DbEventExecutor to remove idle DbProcessors if any.
   */
  void cleanup() {
    cleanIfNecessary(false);
  }

  /**
   * Internal method used to clear the DbEventExecutor. It is invoked from
   * {@link DbEventExecutor#clear()} and {@link DbEventExecutor#stop()}.
   */
  private void clearInternal() {
    cleanIfNecessary(true);
    tableEventExecutors_.forEach(TableEventExecutor::clear);
    Preconditions.checkState(outstandingEventCount_.get() == 0,
        "outstandingEventCount is non-zero after clear.");
  }

  /**
   * Clears the DbEventExecutor.
   */
  void clear() {
    clearInternal();
    LOG.debug("Cleared executor: {}", name_);
  }

  /**
   * Stops the DbEventExecutor.
   */
  void stop() {
    waiter_.stop();
    MetastoreEventsProcessor.shutdownAndAwaitTermination(service_);
    tableEventExecutors_.parallelStream().forEach(TableEventExecutor::stop);
    clearInternal();
    LOG.debug("Stopped executor: {}", name_);
  }

  /**
   * Queue the event to appropriate DbProcessor for processing.
   * @param event Metastore event
   */
  void enqueue(MetastoreEvent event) {
    if (!eventProcessor_.canProcessEventInCurrentStatus()) {
      event.warnLog("Event is not queued to executor: {} since status is {}", name_,
          eventProcessor_.getStatus());
      return;
    }
    String dbName = event.getDbName().toLowerCase();
    DbProcessor dbProcessor = dbProcessors_.get(dbName);
    if (dbProcessor == null) {
      dbProcessor = new DbProcessor(this, dbName);
      dbProcessors_.put(dbName, dbProcessor);
      assignEventExecutor(dbName, this);
    }
    dbProcessor.enqueue(event);
    waiter_.signal();
  }

  /**
   * Gets the fully qualified table name.
   * @param dbName Database name
   * @param tableName Table name
   * @return Fully qualified table name
   */
  String getFqTableName(String dbName, String tableName) {
    return dbName.toLowerCase() + '.' + tableName.toLowerCase();
  }

  /**
   * Determines whether all events with event ids less than or equal to the given event id
   * have been processed for the given database.
   * @param dbName Database name
   * @param eventId Event id up to which events are expected to be processed
   * @return True if all events up to the given event id are processed. False otherwise
   */
  boolean isProcessed(String dbName, long eventId) {
    DbProcessor dbProcessor = dbProcessors_.get(dbName.toLowerCase());
    if (dbProcessor == null) return true;
    return dbProcessor.isProcessed(eventId);
  }

  /**
   * Determines whether all events with event ids less than or equal to the given event id
   * have been processed for the given table.
   * @param dbName Database name
   * @param tableName Table name
   * @param eventId Event id up to which events are expected to be processed
   * @return True if all events up to the given event id are processed. False otherwise
   */
  boolean isProcessed(String dbName, String tableName, long eventId) {
    if (!isProcessed(dbName, eventId)) {
      return false;
    }
    TableEventExecutor eventExecutor =
        getTableEventExecutor(getFqTableName(dbName,  tableName));
    if (eventExecutor == null) return true;
    return eventExecutor.isProcessed(getFqTableName(dbName, tableName), eventId);
  }

  /**
   * Gets all table names mapped to executors for the given database.
   * @param dbName Database name
   * @return List of table names
   */
  List<String> getTableNames(String dbName) {
    DbProcessor dbProcessor = dbProcessors_.get(dbName.toLowerCase());
    if (dbProcessor == null) return Collections.emptyList();
    return new ArrayList<>(dbProcessor.tableProcessors_.keySet());
  }

  /**
   * Gets the table event executor for the given table.
   * @param fqTableName Fully qualified table name
   * @return TableEventExecutor
   */
  TableEventExecutor getTableEventExecutor(String fqTableName) {
    Preconditions.checkNotNull(fqTableName);
    return tableToEventExecutor_.get(fqTableName);
  }

  /**
   * Assigns a TableEventExecutor to the table if not already assigned. Otherwise, gets
   * the assigned TableEventExecutor. Assignment is done when a metastore event need
   * to be queued for a table that do not have a TableProcessor yet.
   * @param fqTableName Fully qualified table name
   * @return TableEventExecutor
   */
  private TableEventExecutor getOrAssignTableEventExecutor(String fqTableName) {
    Preconditions.checkNotNull(fqTableName);
    TableEventExecutor executor = tableToEventExecutor_.get(fqTableName);
    if (executor != null) return executor;
    long minOutStandingEvents = Long.MAX_VALUE;
    long minTableCount = Long.MAX_VALUE;
    for (TableEventExecutor tee : tableEventExecutors_) {
      long tableCount = tee.getTableCount();
      if (tableCount < minTableCount) {
        minTableCount = tableCount;
        minOutStandingEvents = tee.getOutstandingEventCount();
        executor = tee;
      } else if (tableCount == minTableCount) {
        long outstandingEventCount = tee.getOutstandingEventCount();
        if (outstandingEventCount < minOutStandingEvents) {
          minOutStandingEvents = outstandingEventCount;
          executor = tee;
        }
      }
    }
    Preconditions.checkNotNull(executor);
    tableToEventExecutor_.put(fqTableName, executor);
    LOG.info("Assigned executor: {} for table: {}", executor.getName(), fqTableName);
    return executor;
  }

  /**
   * UnAssigns the TableEventExecutor for the table. This happens when TableProcessor is
   * removed for the table.
   * @param fqTableName Fully qualified table name
   * @return
   */
  private void unAssignTableEventExecutor(String fqTableName) {
    Preconditions.checkNotNull(fqTableName);
    TableEventExecutor executor = tableToEventExecutor_.remove(fqTableName);
    String executorName = executor != null ? executor.getName() : "";
    LOG.info("Unassigned executor: {} for table: {}", executorName, fqTableName);
  }

  /**
   * Process the events of DbProcessors. It is one pass of the DbEventExecutor thread's
   * process loop, i.e. {@link DbEventExecutor#processLoop()}.
   */
  void process() {
    try {
      for (DbProcessor dbProcessor : dbProcessors_.values()) {
        if (!eventProcessor_.canProcessEventInCurrentStatus()) break;
        dbProcessor.process();
      }
    } catch (EventProcessException e) {
      LOG.error("Exception occurred for executor: {}", name_);
      eventProcessor_.handleEventProcessException(e.getException(), e.getEvent());
    }
  }

  /**
   * Assigns the given DbEventExecutor to the database if not already assigned. Assignment
   * is done when a metastore event need to be queued for a db that do not have
   * DbProcessor yet.
   * @param dbName Database name
   * @param executor DbEventExecutor to assign
   */
  private void assignEventExecutor(String dbName, DbEventExecutor executor) {
    Preconditions.checkNotNull(dbName);
    Preconditions.checkNotNull(executor);
    Preconditions.checkState(dbNameToEventExecutor_.get(dbName) == null);
    dbNameToEventExecutor_.put(dbName, executor);
    LOG.info("Assigned executor: {} for db: {}", executor.name_, dbName);
  }

  /**
   * UnAssigns the DbEventExecutor for the database. This happens when DbProcessor is
   * removed for the db.
   * @param dbName Database name
   */
  private void unAssignEventExecutor(String dbName) {
    Preconditions.checkNotNull(dbName);
    DbEventExecutor executor = dbNameToEventExecutor_.remove(dbName);
    String executorName = executor != null ? executor.name_ : "";
    LOG.info("Unassigned executor: {} for db: {}", executorName, dbName);
  }
}
