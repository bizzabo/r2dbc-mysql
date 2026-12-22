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

import io.asyncer.r2dbc.mysql.ConnectionContext;
import io.asyncer.r2dbc.mysql.message.client.ClientMessage;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.util.IllegalReferenceCountException;
import org.junit.jupiter.api.Test;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import reactor.test.scheduler.VirtualTimeScheduler;
import reactor.util.concurrent.Queues;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link RequestQueue}.
 */
class RequestQueueTest {

    @Test
    void submit() {
        RequestQueue queue = new RequestQueue();
        List<Integer> arr = new AddEventList(queue);

        Mono<Boolean> third = Mono.<Mono<Boolean>>create(sink ->
            queue.submit(RequestTask.wrap(sink, Mono.fromSupplier(() -> arr.add(3)))))
            .flatMap(Function.identity());
        Mono<Boolean> second = Mono.<Mono<Boolean>>create(sink ->
            queue.submit(RequestTask.wrap(sink, Mono.fromSupplier(() -> arr.add(2)))))
            .flatMap(Function.identity());
        Mono<Boolean> first = Mono.<Mono<Boolean>>create(sink ->
            queue.submit(RequestTask.wrap(sink, Mono.fromSupplier(() -> arr.add(1)))))
            .flatMap(Function.identity());

        Flux.concat(first, second, third)
            .as(StepVerifier::create)
            .expectNext(true, true, true)
            .verifyComplete();

        assertThat(arr).isEqualTo(Arrays.asList(1, 2, 3));
    }

    @Test
    void dispose() {
        RequestQueue queue = new RequestQueue();
        List<Integer> arr = new AddEventList(queue);

        Mono.<Mono<Boolean>>create(sink ->
            queue.submit(RequestTask.wrap(sink, Mono.fromSupplier(() -> arr.add(5)))))
            .flatMap(Function.identity())
            .as(StepVerifier::create)
            .expectNext(true)
            .verifyComplete();
        Mono.<Mono<Boolean>>create(sink ->
            queue.submit(RequestTask.wrap(sink, Mono.fromSupplier(() -> arr.add(4)))))
            .flatMap(Function.identity())
            .as(StepVerifier::create)
            .expectNext(true)
            .verifyComplete();
        queue.dispose();
        Mono.<Mono<Boolean>>create(sink ->
            queue.submit(RequestTask.wrap(sink, Mono.fromSupplier(() -> arr.add(3)))))
            .flatMap(Function.identity())
            .as(StepVerifier::create)
            .verifyError(IllegalStateException.class);
        Mono.<Mono<Boolean>>create(sink ->
            queue.submit(RequestTask.wrap(sink, Mono.fromSupplier(() -> arr.add(2)))))
            .flatMap(Function.identity())
            .as(StepVerifier::create)
            .verifyError(IllegalStateException.class);

        assertThat(arr).isEqualTo(Arrays.asList(5, 4));
    }

    @Test
    void disposeWithRelease() {
        RequestQueue queue = new RequestQueue();
        IntegerData[] sources = new IntegerData[] { new IntegerData(1), new IntegerData(2),
            new IntegerData(3), new IntegerData(4) };
        List<Integer> arr = new AddEventList(queue);

        Mono.<Mono<Boolean>>create(sink ->
            queue.submit(RequestTask.wrap(sources[0], sink, Mono.fromSupplier(() ->
                arr.add(sources[0].consumeData())))))
            .flatMap(Function.identity())
            .as(StepVerifier::create)
            .expectNext(true)
            .verifyComplete();
        Mono.<Mono<Boolean>>create(sink ->
            queue.submit(RequestTask.wrap(sources[1], sink, Mono.fromSupplier(() ->
                arr.add(sources[1].consumeData())))))
            .flatMap(Function.identity())
            .as(StepVerifier::create)
            .expectNext(true)
            .verifyComplete();
        queue.dispose();
        Mono.<Mono<Boolean>>create(sink ->
            queue.submit(RequestTask.wrap(sources[2], sink, Mono.fromSupplier(() -> true))))
            .flatMap(Function.identity())
            .as(StepVerifier::create)
            .verifyError(IllegalStateException.class);
        Mono.<Mono<Boolean>>create(sink ->
            queue.submit(RequestTask.wrap(sources[3], sink, Mono.fromSupplier(() -> true))))
            .flatMap(Function.identity())
            .as(StepVerifier::create)
            .verifyError(IllegalStateException.class);

        assertThat(arr).isEqualTo(Arrays.asList(1, 2));
        assertThat(sources).extracting(Disposable::isDisposed).containsOnly(true);
    }

    /**
     * The caller already released the message of the task it cancelled, and releasing it again throws. That must not
     * keep the other tasks from failing.
     */
    @Test
    void disposeAfterCallerCancelledWaitingTask() {
        RequestQueue queue = new RequestQueue();
        IntegerData cancelled = new IntegerData(1);
        IntegerData waiting = new IntegerData(2);
        AtomicInteger errors = new AtomicInteger();

        // This exchange never completes, so the next two have to wait.
        Mono.<Integer>create(sink -> queue.submit(RequestTask.wrap(sink, 0))).subscribe();
        Disposable caller = Mono.<Integer>create(sink -> queue.submit(RequestTask.wrap(cancelled, sink, 0)))
            .subscribe();
        Mono.<Integer>create(sink -> queue.submit(RequestTask.wrap(waiting, sink, 0)))
            .subscribe(ignored -> { }, e -> errors.incrementAndGet());
        caller.dispose();

        queue.dispose();

        assertThat(cancelled).hasValue(0);
        assertThat(waiting).hasValue(0);
        assertThat(errors).hasValue(1);
    }

    @Test
    void whenTaskWaits() {
        Duration time = Duration.ofSeconds(1);
        VirtualTimeScheduler clock = VirtualTimeScheduler.getOrSet();

        try {
            RequestQueue queue = new RequestQueue();
            AtomicInteger actions = new AtomicInteger();

            queue.whenTaskWaits(time, actions::incrementAndGet);
            submit(queue, false);
            submit(queue, false);
            clock.advanceTimeBy(time);
            assertThat(actions).as("an idle queue has no exchange to wait for").hasValue(0);

            queue.whenTaskWaits(time, actions::incrementAndGet);
            clock.advanceTimeBy(time.minusMillis(1));
            assertThat(actions).as("the waiting task has not waited long enough").hasValue(0);
            clock.advanceTimeBy(Duration.ofMillis(1));
            assertThat(actions).hasValue(1);

            queue.run();
            queue.whenTaskWaits(time, actions::incrementAndGet);
            submit(queue, true);
            clock.advanceTimeBy(time.multipliedBy(2));
            assertThat(actions).as("an abandoned task does not count").hasValue(1);
            submit(queue, false);
            submit(queue, false);
            clock.advanceTimeBy(time.multipliedBy(2));
            assertThat(actions).as("runs once").hasValue(2);

            queue.run();
            queue.run();
            queue.run();
            queue.whenTaskWaits(time, actions::incrementAndGet);
            queue.run();
            submit(queue, false);
            submit(queue, false);
            clock.advanceTimeBy(time);
            assertThat(actions).as("the exchange ended before another task waited").hasValue(2);
        } finally {
            VirtualTimeScheduler.reset();
        }
    }

    @Test
    void rejectsTaskWhenFull() {
        RequestQueue queue = new RequestQueue();
        AtomicReference<Throwable> error = new AtomicReference<>();

        for (int i = 0; i <= Queues.SMALL_BUFFER_SIZE; i++) {
            submit(queue, false);
        }
        Mono.<Integer>create(sink -> queue.submit(RequestTask.wrap(sink, 1))).subscribe(it -> { }, error::set);

        assertThat(error.get()).isInstanceOf(IllegalStateException.class).hasMessage("Request queue is full");
    }

    private static void submit(RequestQueue queue, boolean abandoned) {
        Mono.<Integer>create(sink -> queue.submit(RequestTask.wrap(sink, 1, () -> abandoned))).subscribe();
    }

    @Test
    void keeping() {
        RequestQueue queue = new RequestQueue();
        assertThat(queue.keeping(1)).isEqualTo(1L);
        assertThat(queue.keeping(-1)).isEqualTo(-1L);
    }

    private static final class IntegerData extends AtomicInteger implements ClientMessage, Disposable {

        private final int data;

        IntegerData(int data) {
            super(1);
            this.data = data;
        }

        @Override
        public Mono<ByteBuf> encode(ByteBufAllocator allocator, ConnectionContext context) {
            return Mono.error(IllegalStateException::new);
        }

        int consumeData() {
            dispose();
            return data;
        }

        @Override
        public void dispose() {
            int last = getAndDecrement();
            if (last <= 0) {
                throw new IllegalReferenceCountException(last);
            }
        }

        @Override
        public boolean isDisposed() {
            return get() <= 0;
        }
    }

    private static final class AddEventList extends ArrayList<Integer> {

        private final RequestQueue queue;

        private AddEventList(RequestQueue queue) {
            this.queue = queue;
        }

        @Override
        public boolean add(Integer o) {
            boolean result = super.add(o);
            // Mock request completed.
            queue.run();
            return result;
        }
    }
}
