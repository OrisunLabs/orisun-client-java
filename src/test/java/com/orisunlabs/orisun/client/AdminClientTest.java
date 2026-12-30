package com.orisunlabs.orisun.client;

import com.google.protobuf.Timestamp;
import com.orisun.admin.AdminGrpc;
import com.orisun.admin.AdminOuterClass.*;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.net.ServerSocket;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

class AdminClientTest {
    private MockAdminService mockService;
    private AdminClient client;
    private Server server;
    private int port;

    @BeforeEach
    void setUp() throws Exception {
        // Choose a free ephemeral port
        try (ServerSocket socket = new ServerSocket(0)) {
            port = socket.getLocalPort();
        }

        mockService = new MockAdminService();

        // Create and start the server on the chosen port
        server = ServerBuilder.forPort(port)
                .addService(mockService)
                .build()
                .start();

        // Create the client using the port
        client = AdminClient
                .newBuilder()
                .withServer("localhost", port)
                .build();
    }

    @Test
    void testTransportTuningOptions() throws Exception {
        try (AdminClient tunedClient = AdminClient
                .newBuilder()
                .withServer("localhost", port)
                .withMaxInboundMessageSize(100 * 1024 * 1024)
                .withFlowControlWindow(1024 * 1024)
                .build()) {
            assertNotNull(tunedClient);
        }
    }

    @AfterEach
    void tearDown() throws Exception {
        if (client != null) {
            client.close();
        }
        if (server != null) {
            server.shutdownNow();
            server.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS);
        }
    }

    @Test
    void testBoundaryManagement() {
        BoundaryPlacementInput placement = BoundaryPlacementInput.newBuilder()
                .setBackend("postgres")
                .setNamespace("orders")
                .build();
        BoundaryInfo created = BoundaryInfo.newBuilder()
                .setName("orders")
                .setPlacement(placement)
                .setStatus(BoundaryLifecycleStatus.BOUNDARY_LIFECYCLE_STATUS_PROVISIONING)
                .build();
        BoundaryInfo existing = created.toBuilder()
                .setName("legacy_orders")
                .build();

        mockService.setNextCreateBoundaryResponse(CreateBoundaryResponse.newBuilder().setBoundary(created).build());
        mockService.setNextListBoundariesResponse(ListBoundariesResponse.newBuilder()
                .addBoundaries(created)
                .addBoundaries(existing)
                .build());
        mockService.setNextGetBoundaryResponse(GetBoundaryResponse.newBuilder().setBoundary(created).build());

        BoundaryInfo createResult = client.createBoundary(CreateBoundaryRequest.newBuilder()
                .setName("orders")
                .setPlacement(placement)
                .build());
        mockService.setNextCreateBoundaryResponse(CreateBoundaryResponse.newBuilder().setBoundary(existing).build());
        BoundaryInfo existingResult = client.createBoundary(CreateBoundaryRequest.newBuilder()
                .setName("legacy_orders")
                .setPlacement(placement)
                .build());
        List<BoundaryInfo> listResult = client.listBoundaries();
        BoundaryInfo getResult = client.getBoundary("orders");

        assertEquals(2, listResult.size());
        assertEquals("orders", getResult.getName());
        assertEquals("legacy_orders", mockService.getLastCreateBoundaryRequest().getName());
        assertEquals("orders", mockService.getLastGetBoundaryRequest().getName());
    }

    @Test
    void testBoundaryManagementValidation() {
        OrisunException createError = assertThrows(OrisunException.class, () ->
                client.createBoundary(CreateBoundaryRequest.newBuilder().setName("orders").build()));
        assertTrue(createError.getMessage().contains("Boundary placement is required"));
        assertEquals("createBoundary", createError.getContext("operation"));

        OrisunException existingStorageError = assertThrows(OrisunException.class, () ->
                client.createBoundary(CreateBoundaryRequest.newBuilder()
                        .setName("orders")
                        .setPlacement(BoundaryPlacementInput.newBuilder().setBackend("postgres"))
                        .build()));
        assertTrue(existingStorageError.getMessage().contains("namespace is required"));

        OrisunException getError = assertThrows(OrisunException.class, () -> client.getBoundary(""));
        assertTrue(getError.getMessage().contains("Boundary name is required"));

        OrisunException nullNameError = assertThrows(OrisunException.class, () -> client.getBoundary((String) null));
        assertTrue(nullNameError.getMessage().contains("Boundary name is required"));
    }

    @Test
    void testGetEventCount() throws Exception {
        // Prepare test data
        String boundary = "test-boundary";
        GetEventCountRequest request = GetEventCountRequest.newBuilder()
                .setBoundary(boundary)
                .build();

        // Configure mock response
        mockService.setNextGetEventCountResponse(GetEventCountResponse.newBuilder().setCount(1234).build());

        // Execute test
        long result = client.getEventCount(request);

        // Verify results
        assertEquals(1234, result);
        assertEquals(request, mockService.getLastGetEventCountRequest());
    }

    @Test
    void testGetEventCountConvenience() throws Exception {
        // Configure mock response
        mockService.setNextGetEventCountResponse(GetEventCountResponse.newBuilder().setCount(5678).build());

        // Execute test using convenience method
        long result = client.getEventCount("test-boundary");

        // Verify results
        assertEquals(5678, result);
    }

    @Test
    void testGetEventCountWithValidation() {
        // Test validation with invalid request
        GetEventCountRequest invalidRequest = GetEventCountRequest.newBuilder()
                .setBoundary("") // Invalid: empty boundary
                .build();

        // Execute and verify exception
        OrisunException exception = assertThrows(OrisunException.class, () -> {
            client.getEventCount(invalidRequest);
        });

        assertTrue(exception.getMessage().contains("Boundary is required"));
        assertEquals("getEventCount", exception.getContext("operation"));
    }

    // Mock service implementation
    private static class MockAdminService extends AdminGrpc.AdminImplBase {
        private CreateBoundaryRequest lastCreateBoundaryRequest;
        private GetBoundaryRequest lastGetBoundaryRequest;
        private GetEventCountRequest lastGetEventCountRequest;

        private CreateBoundaryResponse nextCreateBoundaryResponse;
        private ListBoundariesResponse nextListBoundariesResponse;
        private GetBoundaryResponse nextGetBoundaryResponse;
        private GetEventCountResponse nextGetEventCountResponse;

        void setNextCreateBoundaryResponse(CreateBoundaryResponse response) {
            this.nextCreateBoundaryResponse = response;
        }

        void setNextListBoundariesResponse(ListBoundariesResponse response) {
            this.nextListBoundariesResponse = response;
        }

        void setNextGetBoundaryResponse(GetBoundaryResponse response) {
            this.nextGetBoundaryResponse = response;
        }

        void setNextGetEventCountResponse(GetEventCountResponse response) {
            this.nextGetEventCountResponse = response;
        }

        CreateBoundaryRequest getLastCreateBoundaryRequest() {
            return lastCreateBoundaryRequest;
        }

        GetBoundaryRequest getLastGetBoundaryRequest() {
            return lastGetBoundaryRequest;
        }

        GetEventCountRequest getLastGetEventCountRequest() {
            return lastGetEventCountRequest;
        }

        @Override
        public void createBoundary(CreateBoundaryRequest request, StreamObserver<CreateBoundaryResponse> responseObserver) {
            lastCreateBoundaryRequest = request;
            responseObserver.onNext(nextCreateBoundaryResponse);
            responseObserver.onCompleted();
        }

        @Override
        public void listBoundaries(ListBoundariesRequest request, StreamObserver<ListBoundariesResponse> responseObserver) {
            responseObserver.onNext(nextListBoundariesResponse);
            responseObserver.onCompleted();
        }

        @Override
        public void getBoundary(GetBoundaryRequest request, StreamObserver<GetBoundaryResponse> responseObserver) {
            lastGetBoundaryRequest = request;
            responseObserver.onNext(nextGetBoundaryResponse);
            responseObserver.onCompleted();
        }

        @Override
        public void getEventCount(GetEventCountRequest request, StreamObserver<GetEventCountResponse> responseObserver) {
            lastGetEventCountRequest = request;
            responseObserver.onNext(nextGetEventCountResponse);
            responseObserver.onCompleted();
        }
    }
}
