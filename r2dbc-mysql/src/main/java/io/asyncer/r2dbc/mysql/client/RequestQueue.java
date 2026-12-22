/*
 * Copyright 2023 asyncer.io projects
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.asyncer.r2dbc.mysql.client;

import org.jetbrains.annotations.Nullable;
import reactor.core.scheduler.Schedulers;
import reactor.util.concurrent.Queues;

import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Queue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Consumer;

abstract class LeftPadding {

    long p0, p1, p2, p3, p4, p5, p6, p7;
}

abstract class ActiveStatus extends LeftPadding {

    static final int DISPOSE = -1;

    static final int IDLE = 0;

    static final int ACTIVE = 1;

    static final AtomicIntegerFieldUpdater<ActiveStatus> STATUS_UPDATER =
        AtomicIntegerFieldUpdater.newUpdater(ActiveStatus.class, "status");

    protected volatile int status = IDLE; // p8 first part

    int p8; // p8 second part

    long p9, pa, pb, pc, pd, pe, pf;
}

/**
 * Request queue to collect incoming exchange requests.
 * <p>
 * Submission conditionally queues requests if an ongoing exchange was active by the time of subscription.
 * Drains queued commands on exchange completion if there are queued commands or disable active flag.
 * <p>
 * It should discard all tasks when it is discarded by connection.
 * <p>
 * Tasks are submitted by any thread, but {@link #queue} supports a single producer and a single consumer. Every change
 * of {@link #status} and every access to {@link #queue} is therefore guarded by {@link #lock}. Tasks run and are
 * cancelled outside the lock, because both call subscriber code.
 */
final class RequestQueue extends ActiveStatus implements Runnable {

    /**
     * Tasks that wait for the current exchange, at most {@link Queues#SMALL_BUFFER_SIZE}. Guarded by {@link #lock}.
     */
    private final Queue<RequestTask<?>> queue = new ArrayDeque<>();

    private final ReentrantLock lock = new ReentrantLock();

    /**
     * What to do when a task starts to wait for the current exchange. Guarded by {@link #lock}.
     */
    private final List<Consumer<RequestTask<?>>> waitingActions = new ArrayList<>();

    @Nullable
    private volatile RuntimeException disposed;

    /**
     * Current exchange completed, refresh to next exchange or set to inactive.
     */
    @Override
    public void run() {
        for (;;) {
            RequestTask<?> task;

            lock.lock();
            try {
                if (status == DISPOSE) {
                    // All waiting tasks are cancelled by dispose().
                    return;
                }

                waitingActions.clear();
                task = queue.poll();

                if (task == null) {
                    status = IDLE;
                    return;
                }
            } finally {
                lock.unlock();
            }

            task.run();
            // The execution of a canceled task would result in a stall of the request queue.
            // refer: https://github.com/asyncer-io/r2dbc-mysql/issues/114
            if (!task.isCancelled()) {
                return;
            }
        }
    }

    /**
     * Submit an exchange task. If the queue is inactive, it will execute directly instead of queuing.
     * Otherwise it will be queuing.
     *
     * @param task the exchange task includes request messages sending and response messages processor.
     * @param <T> the type argument of {@link RequestTask}.
     */
    <T> void submit(RequestTask<T> task) {
        RuntimeException rejected = null;
        // Not null if the task has to wait.
        List<Consumer<RequestTask<?>>> actions = null;

        lock.lock();
        try {
            if (status == DISPOSE) {
                rejected = requireDisposed();
            } else if (status != ACTIVE) {
                // The queue is always empty when it is idle, so the task can run directly.
                status = ACTIVE;
            } else if (queue.size() < Queues.SMALL_BUFFER_SIZE) {
                queue.add(task);
                actions = new ArrayList<>(waitingActions);
                waitingActions.clear();
            } else {
                rejected = new IllegalStateException("Request queue is full");
            }
        } finally {
            lock.unlock();
        }

        if (rejected != null) {
            task.cancel(rejected);
            return;
        }

        if (actions != null) {
            actions.forEach(action -> action.accept(task));
            return;
        }

        task.run();

        if (task.isCancelled()) {
            // The task did not start an exchange, so nothing else would continue the queue.
            run();
        }
    }

    /**
     * Runs an action once a task has waited for the current exchange for the given time. Abandoned tasks don't count.
     * Does nothing if the current exchange ends before a task waits. It may have ended when the action runs.
     *
     * @param time   how long the task has to wait
     * @param action the action, must not block
     */
    void whenTaskWaits(Duration time, Runnable action) {
        RequestTask<?> waiting = null;

        lock.lock();
        try {
            if (status != ACTIVE) {
                return;
            }

            for (RequestTask<?> task : queue) {
                if (!task.isAbandoned()) {
                    waiting = task;
                    break;
                }
            }

            if (waiting == null) {
                waitingActions.add(task -> runAfterWaiting(task, time, action));
                return;
            }
        } finally {
            lock.unlock();
        }

        runAfterWaiting(waiting, time, action);
    }

    private void runAfterWaiting(RequestTask<?> task, Duration time, Runnable action) {
        Schedulers.parallel().schedule(() -> {
            if (task.isAbandoned()) {
                whenTaskWaits(time, action);
            } else {
                action.run();
            }
        }, time.toMillis(), TimeUnit.MILLISECONDS);
    }

    /**
     * Keep padding, maybe useful, maybe useless, whatever we should make sure padding would not be reduced by
     * compiler.
     *
     * @param v any value, because it is not matter
     * @return {@code v} self which type is {@code long}
     */
    long keeping(int v) {
        return p0 = p1 = p2 = p3 = p4 = p5 = p6 = p7 = p9 = pa = pb = pc = pd = pe = pf = p8 = v;
    }

    void dispose() {
        List<RequestTask<?>> waiting = new ArrayList<>();
        RuntimeException e;

        lock.lock();
        try {
            status = DISPOSE;
            e = requireDisposed();
            waitingActions.clear();

            RequestTask<?> task;

            while ((task = queue.poll()) != null) {
                waiting.add(task);
            }
        } finally {
            lock.unlock();
        }

        for (RequestTask<?> task : waiting) {
            // A task that its subscriber cancelled has already released its resources.
            if (!task.isCancelled()) {
                task.cancel(e);
            }
        }
    }

    private RuntimeException requireDisposed() {
        RuntimeException disposed = this.disposed;

        if (disposed == null) {
            lock.lock();
            try {
                disposed = this.disposed;

                if (disposed == null) {
                    this.disposed = disposed = new IllegalStateException("Request queue was disposed");
                }

                return disposed;
            } finally {
                lock.unlock();
            }
        }

        return disposed;
    }
}
