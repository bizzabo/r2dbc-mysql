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
import io.asyncer.r2dbc.mysql.message.server.ServerMessage;
import io.asyncer.r2dbc.mysql.message.server.ServerMessageDecoder;
import io.netty.buffer.Unpooled;
import io.netty.channel.embedded.EmbeddedChannel;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Subscriber;
import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.netty.Connection;
import reactor.netty.NettyInbound;
import reactor.netty.NettyOutbound;

import java.util.ArrayList;
import java.util.List;
import java.util.function.IntConsumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * Cancels client-prepared and server-prepared queries at fixed points, and checks that the next query on the same
 * connection still runs. Everything happens on the test thread: the test plays the server.
 */
class QueryCancellationTest {

    private static final CompleteMessage DONE = () -> true;

    private static final String SQL = "SELECT 2";

    private static final int STATEMENT_ID = 7;

    private final Sinks.Many<Object> inbound = Sinks.many().unicast().onBackpressureBuffer();

    private final List<ClientMessage> sent = new ArrayList<>();

    private final Disposable.Swap query = Disposables.swap();

    private final HookedPrepareCache prepareCache = new HookedPrepareCache();

    private final List<ServerMessage> nextResults = new ArrayList<>();

    private boolean nextCompleted;

    private ConnectionContext context;

    private EmbeddedChannel channel;

    private ReactorNettyClient client;

    @BeforeEach
    void connect() {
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
