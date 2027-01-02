package com.orisunlabs.orisun.client;

import com.orisun.eventstore.EventStoreGrpc;
import com.orisun.eventstore.Eventstore;
import io.grpc.stub.StreamObserver;

import java.util.concurrent.TimeUnit;

public class EventSubscription implements AutoCloseable {
    private final StreamObserver<Eventstore.Event> observer;
    private volatile boolean closed = false;
    private final Logger logger;

    public interface EventHandler {
        void onEvent(Eventstore.Event event);

        void onError(Throwable error);

        void onCompleted();
    }

    EventSubscription(EventStoreGrpc.EventStoreStub stub,
                      Eventstore.CatchUpSubscribeToEventStoreRequest request,
                      EventHandler handler,
                      int timeoutSeconds,
                      Logger logger) {
        this.logger = logger != null ? logger : new DefaultLogger(DefaultLogger.LogLevel.WARN);

        this.observer = new StreamObserver<>() {
            @Override
            public void onNext(Eventstore.Event event) {
                if (!closed) {
                    logger.debug("Received event: {}", event.getEventType());
                    handler.onEvent(event);
                }
            }

            @Override
            public void onError(Throwable t) {
                if (!closed) {
                    logger.error("Subscription error: {}", t.getMessage(), t);
                    handler.onError(t);
                }
            }

            @Override
            public void onCompleted() {
                if (!closed) {
                    logger.debug("Subscription completed");
                    handler.onCompleted();
                }
            }
        };

        stub
                .withDeadlineAfter(timeoutSeconds, TimeUnit.SECONDS)
                .catchUpSubscribeToEvents(request, observer);
    }

    @Override
    public void close() {
        if (!closed) {
            closed = true;
            logger.debug("Closing subscription");
            observer.onCompleted();
        }
    }
}
