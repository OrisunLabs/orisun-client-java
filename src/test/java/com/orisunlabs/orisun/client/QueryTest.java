package com.orisunlabs.orisun.client;

import com.orisun.eventstore.EventStoreGrpc;
import com.orisun.eventstore.Eventstore;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class QueryTest {
    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private final Service service = new Service();
    private Server server;
    private OrisunClient client;

    @BeforeEach
    void setUp() throws Exception {
        server = ServerBuilder.forPort(0).addService(service).build().start();
        client = OrisunClient.newBuilder().withServer("localhost", server.getPort()).build();
    }

    @AfterEach
    void tearDown() throws Exception {
        client.close();
        server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    }

    private static Eventstore.QueryRequest.Builder query(String boundary) {
        return Eventstore.QueryRequest.newBuilder().setBoundary(boundary);
    }

    @Test
    void readsEveryResponse() {
        var responses = new ArrayList<Eventstore.QueryResponse>();
        try (var stream = client.query(query("orders")
                .setView(Eventstore.ViewRead.newBuilder().setName("open")).build(), TIMEOUT)) {
            stream.forEach(responses::add);
            assertFalse(stream.hasNext());
        }
        assertEquals(2, responses.size());
        assertEquals("Ping", responses.get(0).getEvent().getEventType());
        assertEquals(2, responses.get(1).getContextPosition().getCommitPosition());
        assertEquals("open", service.request.getView().getName());
    }

    @Test
    void closingEndsTheQueryOnTheServer() throws Exception {
        var stream = client.query(query("orders").setFollow(true).build());
        assertTrue(stream.hasNext());
        stream.next();
        assertTrue(stream.hasNext());
        stream.next();
        var waiting = CompletableFuture.supplyAsync(stream::hasNext);
        Thread.sleep(50);
        assertFalse(waiting.isDone());
        stream.close();
        assertFalse(waiting.get(10, TimeUnit.SECONDS));
        assertTrue(service.ended.await(10, TimeUnit.SECONDS));
    }

    @Test
    void reportsFailures() {
        try (var stream = client.query(query("missing").build())) {
            var error = assertThrows(OrisunException.class, stream::hasNext);
            assertEquals("NOT_FOUND", error.getContext("statusCode"));
        }
        try (var stream = client.query(query("orders").setFollow(true).build(), Duration.ofMillis(300))) {
            var error = assertThrows(OrisunException.class, () -> stream.forEach(response -> { }));
            assertEquals("DEADLINE_EXCEEDED", error.getContext("statusCode"));
        }
    }

    @Test
    void triesDefinitions() {
        assertEquals(1, client.dryRunRule(Eventstore.DryRunRuleRequest.newBuilder()
                .setBoundary("orders").setDefinition("{}").build(), TIMEOUT).getRejected());
        assertEquals(3, client.previewView(Eventstore.PreviewViewRequest.newBuilder()
                .setBoundary("orders").setDefinition("{}").build(), TIMEOUT).getCount());
        assertEquals(4, client.previewReaction(Eventstore.PreviewReactionRequest.newBuilder()
                .setBoundary("orders").setDefinition("{}").build(), TIMEOUT).getDue());
        var error = assertThrows(OrisunException.class, () -> client.dryRunRule(Eventstore.DryRunRuleRequest.newBuilder()
                .setBoundary("orders").setDefinition("{").build(), TIMEOUT));
        assertEquals("INVALID_ARGUMENT", error.getContext("statusCode"));
    }

    @Test
    void validatesRequests() {
        assertThrows(OrisunException.class, () -> client.query(null));
        assertThrows(OrisunException.class, () -> client.query(query("").build()));
        assertThrows(OrisunException.class, () -> client.previewView(null, TIMEOUT));
        assertThrows(OrisunException.class, () -> client.previewReaction(
                Eventstore.PreviewReactionRequest.newBuilder().setBoundary("orders").build(), TIMEOUT));
    }

    @Test
    void savesReportConflicts() throws Exception {
        var request = Eventstore.SaveEventsV2Request.newBuilder().setBoundary("orders")
                .addEvents(Eventstore.EventToSave.newBuilder().setEventType("Pay").setData("{}").setNeedsRule(true)).build();

        service.saveError = Status.ALREADY_EXISTS.withDescription("OptimisticConcurrencyException:StreamVersionConflict: "
                + "Expected (-1, -1), Actual (9007199254740993, 7)");
        var conflict = assertThrows(OptimisticConcurrencyException.class, () -> client.saveEventsV2(request));
        assertTrue(service.saved.getEvents(0).getNeedsRule());
        assertEquals(-1, conflict.getExpectedVersion());
        assertEquals(9007199254740993L, conflict.getActualVersion());
        assertEquals(Status.Code.ALREADY_EXISTS, Status.fromThrowable(conflict).getCode());

        for (var description : new String[]{"Expected (1, 1), Actual (2, 2)", "in other words", null}) {
            service.saveError = Status.ALREADY_EXISTS.withDescription(description);
            var error = assertThrows(ExecutionException.class,
                    () -> client.saveEventsV2Async(request).get(10, TimeUnit.SECONDS));
            assertInstanceOf(OptimisticConcurrencyException.class, error.getCause());
        }

        service.saveError = Status.FAILED_PRECONDITION.withDescription("a rule refuses it");
        assertThrows(OrisunException.class, () -> client.saveEventsV2(request));
    }

    private static final class Service extends EventStoreGrpc.EventStoreImplBase {
        private final CountDownLatch ended = new CountDownLatch(1);
        private volatile Eventstore.QueryRequest request;
        private volatile Eventstore.SaveEventsV2Request saved;
        private volatile Status saveError;

        @Override
        public void query(Eventstore.QueryRequest request, StreamObserver<Eventstore.QueryResponse> observer) {
            this.request = request;
            if (request.getBoundary().equals("missing")) {
                observer.onError(Status.NOT_FOUND.asRuntimeException());
                return;
            }
            ((ServerCallStreamObserver<?>) observer).setOnCancelHandler(ended::countDown);
            observer.onNext(Eventstore.QueryResponse.newBuilder()
                    .setEvent(Eventstore.Event.newBuilder().setEventType("Ping")).build());
            observer.onNext(Eventstore.QueryResponse.newBuilder()
                    .setContextPosition(Eventstore.Position.newBuilder().setCommitPosition(2).setPreparePosition(2)).build());
            if (!request.getFollow()) {
                observer.onCompleted();
            }
        }

        @Override
        public void dryRunRule(Eventstore.DryRunRuleRequest request, StreamObserver<Eventstore.DryRunRuleResponse> observer) {
            if (request.getDefinition().equals("{")) {
                observer.onError(Status.INVALID_ARGUMENT.asRuntimeException());
                return;
            }
            observer.onNext(Eventstore.DryRunRuleResponse.newBuilder().setRejected(1).build());
            observer.onCompleted();
        }

        @Override
        public void previewView(Eventstore.PreviewViewRequest request, StreamObserver<Eventstore.PreviewViewResponse> observer) {
            observer.onNext(Eventstore.PreviewViewResponse.newBuilder().setCount(3).build());
            observer.onCompleted();
        }

        @Override
        public void previewReaction(Eventstore.PreviewReactionRequest request,
                                    StreamObserver<Eventstore.PreviewReactionResponse> observer) {
            observer.onNext(Eventstore.PreviewReactionResponse.newBuilder().setDue(4).build());
            observer.onCompleted();
        }

        @Override
        public void saveEventsV2(Eventstore.SaveEventsV2Request request, StreamObserver<Eventstore.WriteResult> observer) {
            saved = request;
            observer.onError(saveError.asRuntimeException());
        }
    }
}
