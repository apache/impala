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

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Wakeup signal shared between an event executor thread and the threads that queue work
 * for it.
 * <p>
 * An event executor thread blocks in {@link EventExecutorWaiter#await(long)} when it has
 * nothing to do, instead of polling on a fixed interval. It is woken up with
 * {@link EventExecutorWaiter#signal()} once work is queued for it or queued work
 * becomes processable. This keeps an idle catalogd from consuming CPU without adding
 * latency to event processing.
 * <p>
 * A signal raised before {@link EventExecutorWaiter#await(long)} is not lost. It is
 * recorded in isSignalled_ and is consumed by the next await(), which returns without
 * waiting.
 *
 * @see org.apache.impala.catalog.events.DbEventExecutor
 * @see org.apache.impala.catalog.events.TableEventExecutor
 */
class EventExecutorWaiter {
  private static final Logger LOG = LoggerFactory.getLogger(EventExecutorWaiter.class);

  // Whether a signal is raised but not yet consumed by await()
  private boolean isSignalled_ = false;

  // Whether the executor is stopped. Once stopped, await() does not block anymore
  private boolean isStopped_ = false;

  /**
   * Wakes up the executor thread. It is safe to invoke this method from any thread and
   * also when no thread is waiting.
   */
  synchronized void signal() {
    isSignalled_ = true;
    notifyAll();
  }

  /**
   * Permanently wakes up the executor thread so that it can exit its process loop. All
   * the subsequent {@link EventExecutorWaiter#await(long)} invocations return
   * immediately.
   */
  synchronized void stop() {
    isStopped_ = true;
    notifyAll();
  }

  /**
   * Determines whether the executor is stopped.
   * @return True if stopped. False otherwise
   */
  synchronized boolean isStopped() {
    return isStopped_;
  }

  /**
   * Blocks until the executor is signalled or stopped, or the given timeout elapses.
   * <p>
   * A positive timeout is a best-effort upper bound on the wait. This method may return
   * before the timeout elapses even when the executor is neither signalled nor stopped,
   * e.g. on a spurious wakeup of {@link Object#wait(long)}. Callers must tolerate such
   * early returns.
   * @param timeoutMs Maximum time to wait in milliseconds. Pass 0 to wait indefinitely
   *                  until signalled or stopped.
   * @return False if the executor is stopped or the waiting thread is interrupted, i.e.
   *         the thread must exit its process loop. True otherwise
   */
  synchronized boolean await(long timeoutMs) {
    while (!isSignalled_ && !isStopped_) {
      try {
        wait(timeoutMs);
      } catch (InterruptedException e) {
        LOG.warn("Executor thread: {} is interrupted. Exiting its process loop.",
            Thread.currentThread().getName());
        // Restore the interrupt status and let the executor thread exit its process loop.
        Thread.currentThread().interrupt();
        return false;
      }
      // A zero timeout waits indefinitely; only a signal or a stop ends it, and spurious
      // wakeups are guarded by re-checking the condition. With a positive timeout, the
      // wait ends on any wakeup, i.e. timeout, signal, stop or spurious wakeup, and the
      // executor makes another pass of its process loop.
      if (timeoutMs > 0) break;
    }
    isSignalled_ = false;
    return !isStopped_;
  }
}
