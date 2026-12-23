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

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import ch.qos.logback.core.read.ListAppender;
import io.asyncer.r2dbc.mysql.message.client.ClientMessage;
import io.asyncer.r2dbc.mysql.message.server.CompleteMessage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.reactivestreams.Subscription;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.BaseSubscriber;
import reactor.core.publisher.Flux;

import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.stream.Collectors;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for the log of a request that {@link BaseFluxExchangeable} could not send.
 */
class EmitFailureLogTest {

    private final Logger queryLogger = (Logger) LoggerFactory.getLogger("io.asyncer.r2dbc.mysql.QUERY");

    private final Logger flowLogger = (Logger) LoggerFactory.getLogger(QueryFlow.class);

    private final ListAppender<ILoggingEvent> flowLog = new ListAppender<>();

    private final RequestCollector requests = new RequestCollector(Long.MAX_VALUE);

    @BeforeEach
    void captureLog() {
        flowLogger.setLevel(Level.DEBUG);
        flowLogger.addAppender(flowLog);
        flowLog.start();
    }

    @AfterEach
    void restoreLog() {
        flowLogger.detachAppender(flowLog);
        flowLogger.setLevel(null);
        queryLogger.setLevel(null);
        queryLogger.detachAndStopAllAppenders();
    }

    @Test
    void simpleQueryCancelledWhileItStartsIsNotAnError() {
        SimpleQueryExchangeable exchangeable = new SimpleQueryExchangeable("SELECT 1");
        // The query is logged between the check for a cancellation and the emission of the request.
        AppenderBase<ILoggingEvent> cancel = new AppenderBase<ILoggingEvent>() {

            @Override
            protected void append(ILoggingEvent event) {
                exchangeable.dispose();
            }
        };
        cancel.start();
        queryLogger.setLevel(Level.DEBUG);
        queryLogger.addAppender(cancel);

        exchangeable.subscribe(requests);

        assertCancelledQuietly();
    }

    @Test
    void textQueryCancelledWhileItStartsIsNotAnError() {
        BaseFluxExchangeable[] exchangeable = new BaseFluxExchangeable[1];
        exchangeable[0] = new TextQueryExchangeable(Query.parse("SELECT 1"), "",
            cancelOnNext(() -> exchangeable[0].dispose(), new Binding(0)));

        exchangeable[0].subscribe(requests);

        assertCancelledQuietly();
    }

    @Test
    void multiQueryCancelledWhileItStartsIsNotAnError() {
        BaseFluxExchangeable[] exchangeable = new BaseFluxExchangeable[1];
        exchangeable[0] = new MultiQueryExchangeable(cancelOnNext(() -> exchangeable[0].dispose(), "SELECT 1"));

        exchangeable[0].subscribe(requests);

        assertCancelledQuietly();
    }

    @Test
    void requestThatCannotBeSentIsAnError() {
        MultiQueryExchangeable exchangeable =
            new MultiQueryExchangeable(Arrays.asList("SELECT 1", "SELECT 2").iterator());
        CompleteMessage done = () -> true;

        // Nobody requests the first message, so there is no room for the second one.
        exchangeable.subscribe(new RequestCollector(0));
        Flux.just(done).handle(exchangeable).blockLast();

        assertThat(logged(Level.ERROR)).containsExactly("Emit request failed due to FAIL_OVERFLOW");
    }

    private void assertCancelledQuietly() {
        assertThat(requests.messages).isZero();
        assertThat(logged(Level.ERROR)).isEmpty();
        assertThat(logged(Level.DEBUG)).containsExactly("Request not sent, its query was cancelled: FAIL_TERMINATED");
    }

    private List<String> logged(Level level) {
        return flowLog.list.stream()
            .filter(event -> event.getLevel() == level)
            .map(ILoggingEvent::getFormattedMessage)
            .collect(Collectors.toList());
    }

    private static <T> Iterator<T> cancelOnNext(Runnable cancel, T value) {
        return new Iterator<T>() {

            private boolean hasNext = true;

            @Override
            public boolean hasNext() {
                return hasNext;
            }

            @Override
            public T next() {
                hasNext = false;
                cancel.run();
                return value;
            }
        };
    }

    private static final class RequestCollector extends BaseSubscriber<ClientMessage> {

        private final long demand;

        private int messages;

        private RequestCollector(long demand) {
            this.demand = demand;
        }

        @Override
        protected void hookOnSubscribe(Subscription subscription) {
            if (demand > 0) {
                subscription.request(demand);
            }
        }

        @Override
        protected void hookOnNext(ClientMessage message) {
            messages++;
        }
    }
}
