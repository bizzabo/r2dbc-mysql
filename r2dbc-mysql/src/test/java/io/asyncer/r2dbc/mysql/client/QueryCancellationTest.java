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
import io.asyncer.r2dbc.mysql.ExchangeableTestSupport;
import io.asyncer.r2dbc.mysql.MySqlConnectionConfigurationTest;
import io.asyncer.r2dbc.mysql.QueryCancellationTestSupport;
import io.asyncer.r2dbc.mysql.cache.PrepareCache;
import io.asyncer.r2dbc.mysql.constant.SslMode;
import io.asyncer.r2dbc.mysql.message.client.ClientMessage;
import io.asyncer.r2dbc.mysql.message.client.PrepareQueryMessage;
import io.asyncer.r2dbc.mysql.message.client.PreparedCloseMessage;
import io.asyncer.r2dbc.mysql.message.client.PreparedExecuteMessage;
import io.asyncer.r2dbc.mysql.message.client.TextQueryMessage;
import io.asyncer.r2dbc.mysql.message.server.CompleteMessage;
import io.asyncer.r2dbc.mysql.message.server.DecodeContext;
import io.asyncer.r2dbc.mysql.message.server.ErrorMessage;
import io.asyncer.r2dbc.mysql.message.server.ServerMessage;
import io.asyncer.r2dbc.mysql.message.server.ServerMessageDecoder;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.util.AbstractReferenceCounted;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.ReferenceCounted;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.reactivestreams.Subscriber;
import org.reactivestreams.Subscription;
import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.core.publisher.BaseSubscriber;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.netty.Connection;
import reactor.netty.NettyInbound;
import reactor.netty.NettyOutbound;
import reactor.test.StepVerifier;
import reactor.test.scheduler.VirtualTimeScheduler;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.IntConsumer;

import static io.asyncer.r2dbc.mysql.QueryCancellationTestSupport.UNREAD_RESULT_TIMEOUT;
import static java.nio.charset.StandardCharsets.US_ASCII;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Cancels client-prepared and server-prepared queries at fixed points, and checks that the next query on the same
 * connection still runs. Messages are sent and received on the test thread: the test plays the server.
 */
@Timeout(30)
class QueryCancellationTest {

    private static final CompleteMessage DONE = () -> true;

    private static final String SQL = "SELECT 2";

    private static final int STATEMENT_ID = 7;

    /**
     * More messages than {@code windowUntil} reads ahead (256), fewer than the client buffers (512).
     */
    private static final int LARGE = 300;

    private static final int SUBSCRIBE_RACES = 5000;

    private static final int START_RACES = 20_000;

    private final Sinks.Many<Object> inbound = Sinks.many().unicast().onBackpressureBuffer();

    private final List<ClientMessage> sent = new ArrayList<>();

    private final Disposable.Swap query = Disposables.swap();

    private final HookedPrepareCache prepareCache = new HookedPrepareCache();

    private final List<ServerMessage> nextResults = new ArrayList<>();

    private boolean nextCompleted;

    private ConnectionContext context;

    private EmbeddedChannel channel;

    private VirtualTimeScheduler time;

    private ReactorNettyClient client;

    @BeforeEach
    void connect() {
        time = VirtualTimeScheduler.getOrSet();
        channel = new EmbeddedChannel();
        context = QueryCancellationTestSupport.context(prepareCache);

        Connection connection = mock(Connection.class);
        NettyInbound nettyInbound = mock(NettyInbound.class);
        NettyOutbound nettyOutbound = mock(NettyOutbound.class);

        when(connection.channel()).thenReturn(channel);
        when(connection.addHandlerLast(any(String.class), any())).thenReturn(connection);
        when(connection.inbound()).thenReturn(nettyInbound);
        doReturn(inbound.asFlux()).when(nettyInbound).receiveObject();
        when(connection.outbound()).thenReturn(nettyOutbound);
        when(nettyOutbound.sendObject(any(ClientMessage.class))).thenAnswer(invocation -> {
            sent.add(invocation.getArgument(0));
            return nettyOutbound;
        });
        doAnswer(invocation -> {
            Mono.<Void>empty().subscribe(invocation.<Subscriber<Void>>getArgument(0));
            return null;
        }).when(nettyOutbound).subscribe(any());

        client = new ReactorNettyClient(connection, MySqlConnectionConfigurationTest.newSsl(SslMode.DISABLED), context);
    }

    @AfterEach
    void disconnect() {
        channel.finishAndReleaseAll();
        VirtualTimeScheduler.reset();
    }

    @Test
    void textQueryCancelledBeforeFirstRequest() {
        client.exchange(QueryCancellationTestSupport.textQuery(SQL, query::dispose))
            .doOnSubscribe(s -> query.update(s::cancel))
            .subscribe();

        assertThat(sent).isEmpty();
        assertNextQueryRuns();
    }

    @Test
    void preparedQueryCancelledBeforePrepare() {
        prepareCache.onGet = query::dispose;
        subscribePreparedQuery();

        assertThat(sent).isEmpty();
        assertNextQueryRuns();
    }

    @Test
    void preparedQueryCancelledWhilePreparing() {
        subscribePreparedQuery();
        assertSent(PrepareQueryMessage.class);

        query.dispose();
        assertNextQueryWaits();

        serverSends(preparedOk());
        assertNextQueryRan();
    }

    @Test
    void preparedQueryCancelledBetweenPrepareAndExecute() {
        prepareCache.onPut = query::dispose;
        subscribePreparedQuery();

        serverSends(preparedOk());

        assertThat(sent).noneMatch(it -> it instanceof PreparedExecuteMessage);
        assertNextQueryRuns();
    }

    @Test
    void preparedQueryCancelledWhileExecuting() {
        subscribePreparedQuery();
        serverSends(preparedOk());
        assertSent(PrepareQueryMessage.class, PreparedExecuteMessage.class);

        query.dispose();
        assertSent(PrepareQueryMessage.class, PreparedExecuteMessage.class, PreparedCloseMessage.class);
        assertNextQueryWaits();

        serverSends(DONE);
        assertNextQueryRan();
    }

    /**
     * An operator that is cancelled while it receives a result drops it. The driver reads ahead by 256 messages only,
     * so nobody would read the rest.
     */
    @Test
    void unreadResultIsDiscardedWhenNextQueryWaits() {
        takeFirstResult();
        List<Row> rows = serverSendsRows(LARGE);
        assertNextQueryWaits();
        serverSends(DONE);

        time.advanceTimeBy(UNREAD_RESULT_TIMEOUT);

        assertNextQueryRan();
        assertThat(rows).allMatch(row -> row.refCnt() == 0);
    }

    @Test
    void nextQueryDiscardsResultThatWasUnreadForLong() {
        takeFirstResult();
        serverSendsRows(LARGE);
        serverSends(DONE);
        time.advanceTimeBy(Duration.ofMinutes(1));

        assertNextQueryWaits();
        time.advanceTimeBy(UNREAD_RESULT_TIMEOUT);

        assertNextQueryRan();
    }

    @Test
    void discardedResultFailsLateReader() {
        Flux<ServerMessage> result = takeFirstResult();
        serverSendsRows(LARGE);
        assertNextQueryWaits();
        serverSends(DONE);
        time.advanceTimeBy(UNREAD_RESULT_TIMEOUT);

        AtomicReference<Throwable> error = new AtomicReference<>();
        result.subscribe(message -> { }, error::set);
        assertThat(error.get()).isInstanceOf(IllegalStateException.class);
    }

    @Test
    void unreadResultIsKeptWhileNoQueryWaits() {
        Flux<ServerMessage> result = takeFirstResult();
        serverSendsRows(LARGE);
        serverSends(DONE);
        time.advanceTimeBy(Duration.ofMinutes(1));

        StepVerifier.create(result.doOnNext(ReferenceCountUtil::release))
            .expectNextCount(LARGE + 2)
            .verifyComplete();
        assertNextQueryRuns();
    }

    @Test
    void unreadResultIsKeptWhenWaitingQueryWasCancelled() {
        Flux<ServerMessage> result = takeFirstResult();
        serverSendsRows(LARGE);
        client.exchange(ExchangeableTestSupport.simpleQuery("SELECT 3")).subscribe().dispose();
        serverSends(DONE);
        time.advanceTimeBy(Duration.ofMinutes(1));

        StepVerifier.create(result.doOnNext(ReferenceCountUtil::release))
            .expectNextCount(LARGE + 2)
            .verifyComplete();
        assertNextQueryRuns();
    }

    @Test
    void timeoutStartsAgainWhenWaitingQueryWasCancelled() {
        takeFirstResult();
        serverSendsRows(LARGE);
        Disposable cancelled = client.exchange(ExchangeableTestSupport.simpleQuery("SELECT 3")).subscribe();
        time.advanceTimeBy(UNREAD_RESULT_TIMEOUT.minusMillis(1));
        cancelled.dispose();
        assertNextQueryWaits();
        serverSends(DONE);
        int before = sent.size();

        time.advanceTimeBy(UNREAD_RESULT_TIMEOUT.minusMillis(1));
        assertThat(sent).as("the next query has not waited long enough").hasSize(before);

        time.advanceTimeBy(UNREAD_RESULT_TIMEOUT);
        assertNextQueryRan();
    }

    @Test
    void resultReadInTimeIsNotDiscarded() {
        Flux<ServerMessage> result = takeFirstResult();
        serverSendsRows(LARGE);
        assertNextQueryWaits();
        time.advanceTimeBy(UNREAD_RESULT_TIMEOUT.minusMillis(1));

        List<ServerMessage> received = new ArrayList<>();
        result.doOnNext(ReferenceCountUtil::release).subscribe(received::add);
        time.advanceTimeBy(Duration.ofMinutes(1));
        serverSends(DONE);

        assertThat(received).hasSize(LARGE + 2);
        assertNextQueryRan();
    }

    @Test
    void smallUnreadResultDoesNotHoldBackNextQuery() {
        Flux<ServerMessage> result = takeFirstResult();
        serverSendsRows(2);
        assertNextQueryWaits();
        serverSends(DONE);
        assertNextQueryRan();
        time.advanceTimeBy(Duration.ofMinutes(1));

        StepVerifier.create(result.doOnNext(ReferenceCountUtil::release)).expectNextCount(4).verifyComplete();
    }

    @Test
    void unreadErrorIsKept() {
        AtomicReference<Flux<ServerMessage>> result = new AtomicReference<>();
        QueryCancellationTestSupport.results(client, SQL).next().subscribe(result::set);
        assertNextQueryWaits();

        serverSends(new ServerMessageDecoder().decode(
            Unpooled.buffer().writeByte(0xFF).writeShortLE(1064).writeBytes("#42000Oops".getBytes(US_ASCII)),
            context, DecodeContext.command()));
        time.advanceTimeBy(Duration.ofMinutes(1));

        StepVerifier.create(result.get())
            .assertNext(message -> assertThat(message).isInstanceOf(ErrorMessage.class))
            .verifyComplete();
        assertNextQueryRan();
    }

    @Test
    void remainingResultsAreDiscardedAfterTheFirstIsRead() {
        List<ServerMessage> received = new ArrayList<>();
        takeFirstResult().doOnNext(ReferenceCountUtil::release).subscribe(received::add);
        serverSendsRows(LARGE);
        assertNextQueryWaits();

        serverSends((CompleteMessage) () -> false);
        List<Row> rows = serverSendsRows(LARGE);
        serverSends(DONE);

        assertThat(received).hasSize(LARGE + 2);
        assertThat(rows).allMatch(row -> row.refCnt() == 0);
        assertNextQueryRan();
    }

    @Test
    void queryCancelledBeforeItsFirstRow() {
        QueryCancellationTestSupport.results(client, SQL).subscribe().dispose();
        List<Row> rows = serverSendsRows(LARGE);
        assertNextQueryWaits();

        serverSends(DONE);

        assertNextQueryRan();
        assertThat(rows).allMatch(row -> row.refCnt() == 0);
    }

    /**
     * Reactor's {@code windowUntil} can lose a cancellation that arrives while it subscribes, so this one is a race.
     */
    @Test
    void queryCancelledWhileSubscribing() throws Exception {
        ExecutorService canceller = Executors.newSingleThreadExecutor(r -> new Thread(r, "canceller"));

        try {
            for (int i = 0; i < SUBSCRIBE_RACES; i++) {
                AtomicReference<Subscription> subscription = new AtomicReference<>();
                long spins = i % 200;
                Future<?> cancelled = canceller.submit(() -> {
                    Subscription s;

                    while ((s = subscription.get()) == null) {
                        Thread.yield();
                    }
                    for (long j = 0; j < spins; j++) {
                        Thread.yield();
                    }
                    s.cancel();
                });

                QueryCancellationTestSupport.results(client, SQL).doOnSubscribe(subscription::set).subscribe();
                cancelled.get(5, TimeUnit.SECONDS);

                if (!sent.isEmpty()) {
                    serverSends(DONE);
                }
                assertNextQueryRuns();
                sent.clear();
                nextResults.clear();
                nextCompleted = false;
            }
        } finally {
            canceller.shutdownNow();
        }
    }

    /**
     * A cancellation asks for the rest of the response, and Reactor's {@code thenMany} can lose demand that arrives while
     * the query takes its turn in the queue. This one is a race, so the reader asks for messages all the time.
     */
    @Test
    void demandWhileTakingItsTurn() throws Exception {
        ExecutorService reader = Executors.newSingleThreadExecutor(r -> new Thread(r, "reader"));

        try {
            for (int i = 0; i < START_RACES; i++) {
                AtomicReference<Subscription> subscription = new AtomicReference<>();
                AtomicBoolean started = new AtomicBoolean();
                AtomicBoolean completed = new AtomicBoolean();
                Future<Integer> demand = reader.submit(() -> {
                    Subscription s;
                    int requested = 0;

                    while ((s = subscription.get()) == null) {
                        Thread.yield();
                    }
                    do {
                        s.request(1);
                        requested++;
                    } while (!started.get() && requested < LARGE);

                    return requested;
                });

                client.exchange(ExchangeableTestSupport.simpleQuery(SQL)).subscribe(new BaseSubscriber<ServerMessage>() {

                    @Override
                    protected void hookOnSubscribe(Subscription s) {
                        subscription.set(s);
                    }

                    @Override
                    protected void hookOnNext(ServerMessage message) {
                        ReferenceCountUtil.release(message);
                    }

                    @Override
                    protected void hookOnComplete() {
                        completed.set(true);
                    }
                });
                started.set(true);

                serverSendsRows(demand.get(5, TimeUnit.SECONDS) - 1);
                serverSends(DONE);
                assertThat(completed).as("the query has asked for every message, attempt %d", i).isTrue();
            }
        } finally {
            reader.shutdownNow();
        }
    }

    /**
     * Takes the first result and cancels the rest, like {@code Mono.from(statement.execute())}, but does not read it.
     */
    private Flux<ServerMessage> takeFirstResult() {
        AtomicReference<Flux<ServerMessage>> result = new AtomicReference<>();

        QueryCancellationTestSupport.results(client, SQL).next().subscribe(result::set);
        serverSendsRows(1).forEach(row -> assertThat(row.refCnt()).isEqualTo(1));
        assertThat(result.get()).isNotNull();

        return result.get();
    }

    private List<Row> serverSendsRows(int count) {
        List<Row> rows = new ArrayList<>(count);

        for (int i = 0; i < count; i++) {
            Row row = new Row();
            rows.add(row);
            serverSends(row);
            // Like Netty, which releases its own reference after the client has retained the message.
            row.release();
        }

        return rows;
    }

    private void subscribePreparedQuery() {
        client.exchange(QueryCancellationTestSupport.preparedQuery(client, SQL))
            .doOnSubscribe(s -> query.update(s::cancel))
            .subscribe();
    }

    private void serverSends(ServerMessage message) {
        inbound.emitNext(message, Sinks.EmitFailureHandler.FAIL_FAST);
    }

    private ServerMessage preparedOk() {
        // Header, statement ID, no columns, no parameters, filler, no warnings.
        return new ServerMessageDecoder().decode(
            Unpooled.buffer().writeByte(0).writeIntLE(STATEMENT_ID).writeZero(7),
            context, DecodeContext.prepareQuery());
    }

    @SafeVarargs
    private final void assertSent(Class<? extends ClientMessage>... types) {
        assertThat(sent).extracting(it -> (Object) it.getClass()).containsExactly((Object[]) types);
    }

    private void assertNextQueryRuns() {
        subscribeNextQuery();
        assertNextQueryRan();
    }

    private void assertNextQueryWaits() {
        int before = sent.size();
        subscribeNextQuery();
        assertThat(sent).as("the next query must wait for the response to the cancelled one").hasSize(before);
    }

    private void subscribeNextQuery() {
        client.exchange(ExchangeableTestSupport.simpleQuery("SELECT 1"))
            .subscribe(nextResults::add, e -> { }, () -> nextCompleted = true);
    }

    private void assertNextQueryRan() {
        assertThat(sent).as("the next query must be sent").last().isInstanceOf(TextQueryMessage.class);
        serverSends(DONE);
        assertThat(nextResults).containsExactly(DONE);
        assertThat(nextCompleted).isTrue();
    }

    private static final class Row extends AbstractReferenceCounted implements ServerMessage {

        @Override
        public ReferenceCounted touch(Object hint) {
            return this;
        }

        @Override
        protected void deallocate() {
        }
    }

    private static final class HookedPrepareCache implements PrepareCache {

        private Runnable onGet = () -> { };

        private Runnable onPut = () -> { };

        @Override
        public Integer getIfPresent(String key) {
            onGet.run();
            return null;
        }

        @Override
        public boolean putIfAbsent(String key, int value, IntConsumer evict) {
            onPut.run();
            return false;
        }
    }
}
