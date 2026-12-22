/*
 * Copyright 2026 asyncer.io projects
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

import io.asyncer.r2dbc.mysql.ConnectionContext;
import io.asyncer.r2dbc.mysql.message.client.ClientMessage;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Concurrency tests for {@link RequestQueue}.
 * <p>
 * {@link RequestQueue#submit} runs on whichever thread subscribes to an exchange, while {@link RequestQueue#run()} and
 * {@link RequestQueue#dispose()} run when an exchange completes or the connection fails. These tests model one
 * connection: a task that runs "starts an exchange", which completes on a single event loop thread. No server is
 * needed.
 * <p>
 * Use {@code -Dr2dbc.test.requestQueue.iterations} for a longer run.
 */
class RequestQueueConcurrencyTest {

    private static final int ITERATIONS = Integer.getInteger("r2dbc.test.requestQueue.iterations", 2_000);

    private ExecutorService eventLoop;

    private ExecutorService callers;

    @BeforeEach
    void setUp() {
        eventLoop = Executors.newSingleThreadExecutor(r -> new Thread(r, "event-loop"));
        callers = Executors.newFixedThreadPool(3, r -> new Thread(r, "caller"));
    }

    @AfterEach
    void tearDown() {
        eventLoop.shutdownNow();
        callers.shutdownNow();
    }

    /**
     * Two threads that submit at once must not overwrite each other's task, or one exchange never starts.
     */
    @Test
    void concurrentSubmitsRunEveryTask() throws Exception {
        submitAndComplete(2, 4);
    }

    /**
     * A submission that arrives while the queue becomes idle must not start a second exchange on the connection.
     */
    @Test
    void submitWhileDrainingRunsOneExchangeAtATime() throws Exception {
        submitAndComplete(1, 64);
    }

    /**
     * The inbound and the outbound pipeline can both dispose the queue. Every waiting task must fail exactly once, and
     * its message must be released exactly once.
     */
    @Test
    void concurrentDisposeCancelsEachTaskOnce() throws Exception {
        for (int i = 1; i <= ITERATIONS; i++) {
            RequestQueue queue = new RequestQueue();
            AtomicInteger errors = new AtomicInteger();
            List<CountingMessage> waiting = new ArrayList<>();
            List<CountingMessage> late = new ArrayList<>();

            // This exchange never completes, so everything submitted after it has to wait.
            Mono.<Integer>create(sink -> queue.submit(RequestTask.wrap(sink, 0))).subscribe();

            for (int t = 0; t < 64; t++) {
                waiting.add(new CountingMessage());
                late.add(new CountingMessage());
            }
            waiting.forEach(message -> submit(queue, message, errors));

            runTogether(queue::dispose, queue::dispose, () -> late.forEach(message -> submit(queue, message, errors)));

            assertThat(waiting).as("waiting tasks, iteration %d", i).allMatch(it -> it.released.get() == 1);
            assertThat(late).as("late tasks, iteration %d", i).allMatch(it -> it.released.get() == 1);
            assertThat(errors).as("failed tasks, iteration %d", i).hasValue(128);
        }
    }

    private void submitAndComplete(int submitters, int tasksPerSubmitter) throws Exception {
        for (int i = 1; i <= ITERATIONS; i++) {
            RequestQueue queue = new RequestQueue();
            AtomicInteger active = new AtomicInteger();
            AtomicInteger overlaps = new AtomicInteger();
            CountDownLatch completed = new CountDownLatch(submitters * tasksPerSubmitter);

            Runnable submitter = () -> {
                for (int t = 0; t < tasksPerSubmitter; t++) {
                    Mono.<Integer>create(sink -> queue.submit(RequestTask.wrap(sink, 0))).subscribe(ignored -> {
                        if (active.incrementAndGet() > 1) {
                            overlaps.incrementAndGet();
                        }
                        eventLoop.execute(() -> {
                            active.decrementAndGet();
                            queue.run();
                            completed.countDown();
                        });
                    });
                }
            };
            Runnable[] actions = new Runnable[submitters];
            Arrays.fill(actions, submitter);
            runTogether(actions);

            boolean all = completed.await(2, TimeUnit.SECONDS);

            assertThat(overlaps).as("overlapping exchanges, iteration %d", i).hasValue(0);
            assertThat(all).as("iteration %d: %d tasks never ran", i, completed.getCount()).isTrue();
        }
    }

    /**
     * Starts all actions at the same moment and waits for them. Rethrows an exception that escapes from any of them.
     */
    private void runTogether(Runnable... actions) throws Exception {
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>();

        for (Runnable action : actions) {
            futures.add(callers.submit(() -> {
                start.await();
                action.run();
                return null;
            }));
        }
        start.countDown();
        for (Future<?> future : futures) {
            future.get(10, TimeUnit.SECONDS);
        }
    }

    private static void submit(RequestQueue queue, CountingMessage message, AtomicInteger errors) {
        Mono.<Integer>create(sink -> queue.submit(RequestTask.wrap(message, sink, 0)))
            .subscribe(ignored -> { }, e -> errors.incrementAndGet());
    }

    private static final class CountingMessage implements ClientMessage, Disposable {

        private final AtomicInteger released = new AtomicInteger();

        @Override
        public Mono<ByteBuf> encode(ByteBufAllocator allocator, ConnectionContext context) {
            return Mono.error(new IllegalStateException("Not sent in this test"));
        }

        @Override
        public void dispose() {
            released.incrementAndGet();
        }
    }
}
