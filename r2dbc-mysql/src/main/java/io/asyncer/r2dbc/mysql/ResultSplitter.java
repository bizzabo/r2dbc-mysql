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

import io.asyncer.r2dbc.mysql.client.Client;
import io.asyncer.r2dbc.mysql.message.server.CompleteMessage;
import io.asyncer.r2dbc.mysql.message.server.ErrorMessage;
import io.asyncer.r2dbc.mysql.message.server.ServerMessage;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.internal.logging.InternalLogger;
import io.netty.util.internal.logging.InternalLoggerFactory;
import org.reactivestreams.Subscription;
import reactor.core.publisher.Flux;
import reactor.core.publisher.SynchronousSink;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

/**
 * Splits the messages of one exchange into results with {@link Flux#windowUntil}, and makes sure that the exchange
 * ends after a cancellation.
 * <p>
 * {@code windowUntil} reads ahead by 256 messages, then only as fast as the current result is read. After a
 * cancellation it still waits for that result to be read. Nobody does if an operator dropped the result because it was
 * cancelled while it received it, and then the connection stays busy forever.
 * <p>
 * Such a result can't be told from one that is read later: {@code Mono.from(statement.execute())} also cancels before
 * it hands over the result. So an unread result is discarded only after another exchange has waited for it for
 * {@link #UNREAD_RESULT_TIMEOUT}.
 */
final class ResultSplitter {

    static final Duration UNREAD_RESULT_TIMEOUT = Duration.ofSeconds(1);

    private static final InternalLogger logger = InternalLoggerFactory.getInstance(ResultSplitter.class);

    private final Client client;

    private volatile Subscription exchange;

    // All fields below are guarded by this.

    private Flux<ServerMessage> lastEmitted;

    private int emitted;

    /**
     * How many results have been received to the end. A result of a single message ends before it is emitted.
     */
    private int ended;

    private boolean cancelled;

    private ResultSplitter(Client client) {
        this.client = client;
    }

    static Flux<Flux<ServerMessage>> split(Client client, Flux<ServerMessage> messages) {
        return Flux.defer(() -> {
            ResultSplitter splitter = new ResultSplitter(client);

            return messages.doOnSubscribe(s -> splitter.exchange = s)
                .windowUntil(splitter::endsResult)
                .handle(splitter::emit)
                .doOnCancel(splitter::cancel);
        });
    }

    private boolean endsResult(ServerMessage message) {
        // The EOF message after the metadata does not arrive here, and nothing follows an error.
        if (!(message instanceof CompleteMessage) && !(message instanceof ErrorMessage)) {
            return false;
        }

        boolean unused;

        synchronized (this) {
            ended++;
            unused = cancelled && !isReceiving();
        }

        if (unused) {
            exchange.cancel();
        }

        return true;
    }

    private void emit(Flux<ServerMessage> result, SynchronousSink<Flux<ServerMessage>> sink) {
        synchronized (this) {
            if (!cancelled) {
                emitted++;
                lastEmitted = result;
                sink.next(result);
                return;
            }
        }

        discard(result);
    }

    private void cancel() {
        boolean receiving;

        synchronized (this) {
            cancelled = true;
            receiving = isReceiving();
        }

        if (receiving) {
            client.whenExchangeWaits(() -> Schedulers.parallel()
                .schedule(this::discardUnread, UNREAD_RESULT_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS));
        } else {
            // windowUntil can miss a cancellation that arrives while it is requesting or emitting.
            exchange.cancel();
        }
    }

    private void discardUnread() {
        Flux<ServerMessage> result;

        synchronized (this) {
            if (!isReceiving()) {
                // The exchange doesn't wait for this result, so it can still be read.
                return;
            }
            result = lastEmitted;
        }

        // A result accepts one subscriber only, so this has no effect if somebody is reading it.
        discard(result.doOnSubscribe(s -> logger.warn("Discarding the result of a cancelled query: nobody read it, " +
            "and another query has been waiting for the connection for {}", UNREAD_RESULT_TIMEOUT)));
    }

    private boolean isReceiving() {
        return emitted > ended;
    }

    private static void discard(Flux<ServerMessage> result) {
        result.subscribe(ReferenceCountUtil::safeRelease, e -> { });
    }
}
