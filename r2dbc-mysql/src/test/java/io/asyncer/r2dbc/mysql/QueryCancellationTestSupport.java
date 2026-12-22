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

package io.asyncer.r2dbc.mysql;

import io.asyncer.r2dbc.mysql.cache.PrepareCache;
import io.asyncer.r2dbc.mysql.client.Client;
import io.asyncer.r2dbc.mysql.client.FluxExchangeable;
import io.asyncer.r2dbc.mysql.message.server.ServerMessage;
import io.r2dbc.spi.IsolationLevel;
import reactor.core.publisher.Flux;

import java.time.Duration;
import java.util.Collections;
import java.util.Iterator;

/**
 * Exposes package-private query flows to the cancellation tests in the client package.
 */
public final class QueryCancellationTestSupport {

    public static final Duration UNREAD_RESULT_TIMEOUT = Duration.ofSeconds(1);

    /**
     * A context that looks up prepared statements in the given cache.
     */
    public static ConnectionContext context(PrepareCache prepareCache) {
        ConnectionContext context = ConnectionContextTest.mock();
        context.initSession(prepareCache, IsolationLevel.REPEATABLE_READ, false, Duration.ZERO, null, null);
        return context;
    }

    /**
     * A server-prepared query without parameters.
     */
    public static FluxExchangeable<ServerMessage> preparedQuery(Client client, String sql) {
        return new PrepareExchangeable(client, sql, Collections.singletonList(new Binding(0)).iterator(), 0);
    }

    /**
     * A client-prepared query that calls {@code beforeFirstRequest} right before it builds its first request.
     */
    public static FluxExchangeable<ServerMessage> textQuery(String sql, Runnable beforeFirstRequest) {
        Iterator<Binding> bindings = Collections.singletonList(new Binding(0)).iterator();

        return new TextQueryExchangeable(Query.parse(sql), "", new Iterator<Binding>() {

            private boolean called;

            @Override
            public boolean hasNext() {
                if (!called) {
                    called = true;
                    beforeFirstRequest.run();
                }
                return bindings.hasNext();
            }

            @Override
            public Binding next() {
                return bindings.next();
            }
        });
    }

    /**
     * Runs a query the way statements do: one window of messages per result.
     */
    public static Flux<Flux<ServerMessage>> results(Client client, String sql) {
        return QueryFlow.execute(client, sql);
    }

    private QueryCancellationTestSupport() {
    }
}
