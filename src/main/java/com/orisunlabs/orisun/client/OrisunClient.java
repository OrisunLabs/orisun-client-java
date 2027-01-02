package com.orisunlabs.orisun.client;

import io.grpc.*;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.stub.StreamObserver;
import com.orisun.eventstore.*;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.CompletableFuture;

public class OrisunClient implements AutoCloseable {
    private final ManagedChannel channel;
    private final EventStoreGrpc.EventStoreBlockingStub blockingStub;
    private final EventStoreGrpc.EventStoreStub asyncStub;
    private final int defaultTimeoutSeconds;
    private final Logger logger;
    private final boolean disposed = false;

    public static class Builder {
        private static final int DEFAULT_MAX_INBOUND_MESSAGE_SIZE = 100 * 1024 * 1024;
        private static final int DEFAULT_FLOW_CONTROL_WINDOW = 1024 * 1024;

        private List<ServerAddress> servers = new ArrayList<>();
        private int timeoutSeconds = 30;
        private boolean useTls = false;
        private ManagedChannel channel;
        private String loadBalancingPolicy = "round_robin";
        private Logger logger;
        private boolean enableLogging = false;
        private DefaultLogger.LogLevel logLevel = DefaultLogger.LogLevel.INFO;
        private boolean useDnsResolver = true;

        // Keep-alive settings
        private long keepAliveTimeMs = 30000;
        private long keepAliveTimeoutMs = 10000;
        private boolean keepAlivePermitWithoutCalls = true;
        private int maxInboundMessageSize = DEFAULT_MAX_INBOUND_MESSAGE_SIZE;
        private int flowControlWindow = DEFAULT_FLOW_CONTROL_WINDOW;

        // DNS and static target settings
        private String dnsTarget;
        private String staticTarget;





        // Configure server endpoints
        public Builder withServer(String host, int port) {
            servers.add(new ServerAddress(host, port));
            return this;
        }

        public Builder withServers(List<ServerAddress> servers) {
            this.servers.addAll(servers);
            return this;
        }

        public Builder withLoadBalancingPolicy(String policy) {
            this.loadBalancingPolicy = policy;
            return this;
        }

        // DNS-based load balancing
        public Builder withDnsTarget(String dnsTarget) {
            this.dnsTarget = dnsTarget;
            return this;
        }

        public Builder withStaticTarget(String staticTarget) {
            this.staticTarget = staticTarget;
            return this;
        }

        public Builder withDnsResolver(boolean useDns) {
            this.useDnsResolver = useDns;
            return this;
        }

        public Builder withTimeout(int seconds) {
            this.timeoutSeconds = seconds;
            return this;
        }

        public Builder withTls(boolean useTls) {
            this.useTls = useTls;
            return this;
        }

        public Builder withChannel(ManagedChannel channel) {
            this.channel = channel;
            return this;
        }

        // Add logging methods
        public Builder withLogger(Logger logger) {
            this.logger = logger;
            return this;
        }

        public Builder withLogging(boolean enableLogging) {
            this.enableLogging = enableLogging;
            return this;
        }

        public Builder withLogLevel(DefaultLogger.LogLevel level) {
            this.logLevel = level;
            return this;
        }

        // Add keep-alive methods
        public Builder withKeepAliveTime(long keepAliveTimeMs) {
            this.keepAliveTimeMs = keepAliveTimeMs;
            return this;
        }

        public Builder withKeepAliveTimeout(long keepAliveTimeoutMs) {
            this.keepAliveTimeoutMs = keepAliveTimeoutMs;
            return this;
        }

        public Builder withKeepAlivePermitWithoutCalls(boolean permitWithoutCalls) {
            this.keepAlivePermitWithoutCalls = permitWithoutCalls;
            return this;
        }

        public Builder withMaxInboundMessageSize(int bytes) {
            if (bytes <= 0) {
                throw new IllegalArgumentException("max inbound message size must be positive");
            }
            this.maxInboundMessageSize = bytes;
            return this;
        }

        public Builder withFlowControlWindow(int bytes) {
            if (bytes <= 0) {
                throw new IllegalArgumentException("flow control window must be positive");
            }
            this.flowControlWindow = bytes;
            return this;
        }

        public OrisunClient build() {
            // Initialize logger
            Logger clientLogger;
            // Minimal logging by default
            if (enableLogging && logger == null) {
                clientLogger = new DefaultLogger(logLevel);
            } else
                clientLogger = Objects.requireNonNullElseGet(logger,
                        () -> new DefaultLogger(DefaultLogger.LogLevel.WARN));

            if (this.channel == null) {
                ManagedChannelBuilder<?> channelBuilder;

                // Check for DNS or static targets first
                if (dnsTarget != null && !dnsTarget.trim().isEmpty()) {
                    // DNS-based load balancing
                    String target = dnsTarget.startsWith("dns:///") ? dnsTarget : "dns:///" + dnsTarget;
                    channelBuilder = ManagedChannelBuilder.forTarget(target)
                            .defaultLoadBalancingPolicy(loadBalancingPolicy)
                            .maxInboundMessageSize(maxInboundMessageSize)
                            .keepAliveTime(keepAliveTimeMs, TimeUnit.MILLISECONDS)
                            .keepAliveTimeout(keepAliveTimeoutMs, TimeUnit.MILLISECONDS)
                            .keepAliveWithoutCalls(keepAlivePermitWithoutCalls);
                    applyNettyTransportDefaults(channelBuilder);

                    if (!useTls) {
                        channelBuilder.usePlaintext();
                    }

                    this.channel = channelBuilder.build();
                } else if (staticTarget != null && !staticTarget.trim().isEmpty()) {
                    // Static-based load balancing
                    String target = staticTarget.startsWith("static:///") ? staticTarget : "static:///" + staticTarget;
                    channelBuilder = ManagedChannelBuilder.forTarget(target)
                            .defaultLoadBalancingPolicy(loadBalancingPolicy)
                            .maxInboundMessageSize(maxInboundMessageSize)
                            .keepAliveTime(keepAliveTimeMs, TimeUnit.MILLISECONDS)
                            .keepAliveTimeout(keepAliveTimeoutMs, TimeUnit.MILLISECONDS)
                            .keepAliveWithoutCalls(keepAlivePermitWithoutCalls);
                    applyNettyTransportDefaults(channelBuilder);

                    if (!useTls) {
                        channelBuilder.usePlaintext();
                    }

                    this.channel = channelBuilder.build();
                } else {
                    // Traditional server-based load balancing
                    if (servers.isEmpty()) {
                        // Default to localhost if no servers specified
                        servers.add(new ServerAddress("localhost", 5005));
                    }

                    // Create channel with load balancing
                    if (servers.size() == 1) {
                        // Single server case
                        ServerAddress server = servers.getFirst();
                        channelBuilder = ManagedChannelBuilder.forAddress(server.host, server.port);
                    } else {
                        // Multiple servers case - check for comma-separated hosts and use name resolver and load balancing
                        String target;

                        // Check if any host contains commas for manual load balancing
                        boolean hasCommaSeparatedHosts = false;
                        for (ServerAddress server : servers) {
                            if (server.host.contains(",")) {
                                hasCommaSeparatedHosts = true;
                                break;
                            }
                        }

                        if (hasCommaSeparatedHosts) {
                            // Handle comma-separated list of hosts for manual load balancing
                            StringBuilder hostsBuilder = new StringBuilder();
                            for (ServerAddress server : servers) {
                                if (!hostsBuilder.isEmpty()) {
                                    hostsBuilder.append(",");
                                }
                                hostsBuilder.append(server.host).append(":").append(server.port);
                            }
                            target = hostsBuilder.toString();
                        } else {
                            // Use DNS or static resolver
                            target = createTargetString(servers);
                        }

                        channelBuilder = ManagedChannelBuilder.forTarget(target)
                                .defaultLoadBalancingPolicy(loadBalancingPolicy);
                    }

                    if (!useTls) {
                        channelBuilder.usePlaintext();
                    }

                    // Apply keep-alive settings
                    channelBuilder.keepAliveTime(keepAliveTimeMs, TimeUnit.MILLISECONDS)
                            .keepAliveTimeout(keepAliveTimeoutMs, TimeUnit.MILLISECONDS)
                            .keepAliveWithoutCalls(keepAlivePermitWithoutCalls)
                            .maxInboundMessageSize(maxInboundMessageSize);
                    applyNettyTransportDefaults(channelBuilder);

                    this.channel = channelBuilder.build();
                }
            }

            return new OrisunClient(this.channel, timeoutSeconds, clientLogger);
        }

        private String createTargetString(List<ServerAddress> servers) {
            // Choose between DNS and static resolution based on configuration
            StringBuilder sb = new StringBuilder(useDnsResolver ? "dns:///" : "static:///");
            boolean first = true;
            for (ServerAddress server : servers) {
                if (!first) {
                    sb.append(",");
                }
                sb.append(server.host).append(":").append(server.port);
                first = false;
            }
            return sb.toString();
        }

        private void applyNettyTransportDefaults(ManagedChannelBuilder<?> channelBuilder) {
            if (channelBuilder instanceof NettyChannelBuilder) {
                ((NettyChannelBuilder) channelBuilder).flowControlWindow(flowControlWindow);
            }
        }
    }

    public static class ServerAddress {
        private final String host;
        private final int port;

        public ServerAddress(String host, int port) {
            this.host = host;
            this.port = port;
        }

        public String getHost() {
            return host;
        }

        public int getPort() {
            return port;
        }
    }

    public static Builder newBuilder() {
        return new Builder();
    }

    private OrisunClient(ManagedChannel channel, int timeoutSeconds, Logger logger) {
        this.channel = channel;
        this.defaultTimeoutSeconds = timeoutSeconds;
        this.logger = logger;
        this.blockingStub = EventStoreGrpc.newBlockingStub(channel);
        this.asyncStub = EventStoreGrpc.newStub(channel);

        this.logger.info("OrisunClient initialized with timeout: {} seconds", timeoutSeconds);
    }

    // Synchronous methods


    /** Saves events with one optional complete query observation. */
    public Eventstore.WriteResult saveEvents(Eventstore.SaveEventsRequest request) throws Exception {
        RequestValidator.validateSaveEventsRequest(request);
        return saveEventsV2(singleQuerySave(request));
    }

    /** Asynchronously saves events through the single-query client API. */
    public CompletableFuture<Eventstore.WriteResult> saveEventsAsync(Eventstore.SaveEventsRequest request) {
        try {
            RequestValidator.validateSaveEventsRequest(request);
            return saveEventsV2Async(singleQuerySave(request));
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    private Eventstore.SaveEventsV2Request singleQuerySave(Eventstore.SaveEventsRequest request) {
        var save = Eventstore.SaveEventsV2Request.newBuilder()
                .setBoundary(request.getBoundary()).addAllEvents(request.getEventsList());
        if (request.hasQuery() && request.getQuery().hasSubsetQuery()
                && request.getQuery().getSubsetQuery().getCriteriaCount() > 0) {
            var position = request.getQuery().hasExpectedPosition() ? request.getQuery().getExpectedPosition()
                    : Eventstore.Position.newBuilder().setCommitPosition(-1).setPreparePosition(-1).build();
            save.addConsistency(Eventstore.ConsistencyObservation.newBuilder()
                    .setQuery(request.getQuery().getSubsetQuery()).setPosition(position));
        }
        return save.build();
    }

    /** Atomically saves events after validating every query-level observation. */
    public Eventstore.WriteResult saveEventsV2(final Eventstore.SaveEventsV2Request request) throws Exception {
        RequestValidator.validateSaveEventsV2Request(request);

        logger.debug("Saving {} events in boundary '{}' with {} consistency observations",
                request.getEventsCount(), request.getBoundary(), request.getConsistencyCount());

        try {
            Eventstore.WriteResult result = blockingStub
                    .saveEventsV2(request);
            logger.info("Successfully saved {} events", request.getEventsCount());
            return result;
        } catch (StatusRuntimeException e) {
            throw handleSaveException(e, "saveEventsV2");
        }
    }

    private Exception handleSaveException(StatusRuntimeException e, String operation) {
        Map<String, Object> context = new HashMap<>();
        context.put("operation", operation);
        context.put("statusCode", e.getStatus().getCode().name());
        context.put("statusDescription", e.getStatus().getDescription());

        if (e.getStatus().getCode() == Status.Code.ALREADY_EXISTS) {
            // The status alone makes it a conflict. The positions are only details.
            long[] versions = {-1, -1};
            try {
                versions = Utils.extractVersionNumbers(String.valueOf(e.getStatus().getDescription()));
            } catch (IllegalArgumentException ignored) {
                // The message does not name them.
            }
            final var conflict = new OptimisticConcurrencyException(
                    e.getStatus().getDescription(), versions[0], versions[1]);
            conflict.initCause(e);
            return conflict;
        }

        return new OrisunException("Failed to save events", e, context);
    }

    /** Retrieve the observations checked atomically with a boundary-scoped write. */
    public Eventstore.WriteContext getWriteContext(Eventstore.GetWriteContextRequest request) {
        RequestValidator.validateGetWriteContextRequest(request);
        try {
            return blockingStub.withDeadlineAfter(defaultTimeoutSeconds, TimeUnit.SECONDS)
                    .getWriteContext(request);
        } catch (StatusRuntimeException e) {
            throw writeContextException(e, request);
        }
    }

    public CompletableFuture<Eventstore.WriteContext> getWriteContextAsync(
            Eventstore.GetWriteContextRequest request) {
        CompletableFuture<Eventstore.WriteContext> future = new CompletableFuture<>();
        try {
            RequestValidator.validateGetWriteContextRequest(request);
            asyncStub.withDeadlineAfter(defaultTimeoutSeconds, TimeUnit.SECONDS)
                    .getWriteContext(request, new StreamObserver<>() {
                        @Override
                        public void onNext(Eventstore.WriteContext result) {
                            future.complete(result);
                        }

                        @Override
                        public void onError(Throwable error) {
                            future.completeExceptionally(writeContextException(error, request));
                        }

                        @Override
                        public void onCompleted() {}
                    });
        } catch (RuntimeException e) {
            future.completeExceptionally(e);
        }
        return future;
    }

    private OrisunException writeContextException(Throwable error, Eventstore.GetWriteContextRequest request) {
        Map<String, Object> context = new HashMap<>();
        context.put("operation", "getWriteContext");
        context.put("boundary", request.getBoundary());
        context.put("writeId", request.getWriteId());
        context.put("statusCode", Status.fromThrowable(error).getCode().name());
        return new OrisunException("Failed to get write context", error, context);
    }

    public Eventstore.GetEventsResponse getEvents(Eventstore.GetEventsRequest request) throws OrisunException {
        // Validate request
        RequestValidator.validateGetEventsRequest(request);

        logger.debug("Getting events from boundary: {}", request.getBoundary());

        try {
            final var response = blockingStub
                    .withDeadlineAfter(defaultTimeoutSeconds, TimeUnit.SECONDS)
                    .getEvents(request);

            logger.debug("Successfully retrieved {} events", response.getEventsCount());
            return response;

        } catch (StatusRuntimeException e) {
            Map<String, Object> context = new HashMap<>();
            context.put("operation", "getEvents");
            context.put("boundary", request.getBoundary());
            context.put("statusCode", e.getStatus().getCode().name());

            throw new OrisunException("Failed to get events", e, context);
        }
    }

    public Eventstore.GetLatestByCriteriaResponse getLatestByCriteria(Eventstore.GetLatestByCriteriaRequest request)
            throws OrisunException {
        RequestValidator.validateGetLatestByCriteriaRequest(request);

        logger.debug("Getting latest events by criteria from boundary: {}", request.getBoundary());

        try {
            final var response = blockingStub
                    .withDeadlineAfter(defaultTimeoutSeconds, TimeUnit.SECONDS)
                    .getLatestByCriteria(request);

            logger.debug("Successfully retrieved {} latest criteria results", response.getResultsCount());
            return response;

        } catch (StatusRuntimeException e) {
            Map<String, Object> context = new HashMap<>();
            context.put("operation", "getLatestByCriteria");
            context.put("boundary", request.getBoundary());
            context.put("statusCode", e.getStatus().getCode().name());

            throw new OrisunException("Failed to get latest events by criteria", e, context);
        }
    }

    // Asynchronous methods


    /** Asynchronously saves events after validating every query-level observation. */
    public CompletableFuture<Eventstore.WriteResult> saveEventsV2Async(Eventstore.SaveEventsV2Request request) {
        CompletableFuture<Eventstore.WriteResult> future = new CompletableFuture<>();
        try {
            RequestValidator.validateSaveEventsV2Request(request);
        } catch (RuntimeException e) {
            future.completeExceptionally(e);
            return future;
        }

        asyncStub
                .withDeadlineAfter(defaultTimeoutSeconds, TimeUnit.SECONDS)
                .saveEventsV2(request, new StreamObserver<>() {
                    @Override
                    public void onNext(Eventstore.WriteResult result) {
                        future.complete(result);
                    }

                    @Override
                    public void onError(Throwable t) {
                        if (t instanceof StatusRuntimeException e) {
                            future.completeExceptionally(handleSaveException(e, "saveEventsV2"));
                        } else {
                            future.completeExceptionally(new OrisunException("Failed to save events", t));
                        }
                    }

                    @Override
                    public void onCompleted() {
                        // Already completed in onNext.
                    }
                });

        return future;
    }

    public CompletableFuture<Eventstore.GetLatestByCriteriaResponse> getLatestByCriteriaAsync(
            Eventstore.GetLatestByCriteriaRequest request) {
        CompletableFuture<Eventstore.GetLatestByCriteriaResponse> future = new CompletableFuture<>();

        try {
            RequestValidator.validateGetLatestByCriteriaRequest(request);
        } catch (RuntimeException e) {
            future.completeExceptionally(e);
            return future;
        }

        asyncStub
                .withDeadlineAfter(defaultTimeoutSeconds, TimeUnit.SECONDS)
                .getLatestByCriteria(request, new StreamObserver<>() {
                    @Override
                    public void onNext(Eventstore.GetLatestByCriteriaResponse result) {
                        future.complete(result);
                    }

                    @Override
                    public void onError(Throwable t) {
                        if (t instanceof StatusRuntimeException e) {
                            Map<String, Object> context = new HashMap<>();
                            context.put("operation", "getLatestByCriteria");
                            context.put("boundary", request.getBoundary());
                            context.put("statusCode", e.getStatus().getCode().name());
                            future.completeExceptionally(
                                    new OrisunException("Failed to get latest events by criteria", e, context));
                        } else {
                            future.completeExceptionally(
                                    new OrisunException("Failed to get latest events by criteria", t));
                        }
                    }

                    @Override
                    public void onCompleted() {
                        // Already completed in onNext
                    }
                });

        return future;
    }

    // Streaming methods
    public EventSubscription subscribeToEvents(Eventstore.CatchUpSubscribeToEventStoreRequest request,
                                               EventSubscription.EventHandler handler) {
        // Validate request
        RequestValidator.validateSubscribeRequest(request);

        logger.debug("Subscribing to events in boundary '{}' with subscriber '{}'",
                request.getBoundary(), request.getSubscriberName());

        return new EventSubscription(asyncStub, request, handler, defaultTimeoutSeconds, logger);
    }

    /**
     * Reads matching events once, the latest match of each criterion, the rows of a
     * view, or, with follow, every new event until the stream is closed. There is no
     * time limit.
     *
     * <p>Delivery is at least once across calls: store the position of the last event
     * you handled, and continue from it with after_position.
     *
     * @return the responses; close it when you stop reading early
     */
    public QueryStream query(Eventstore.QueryRequest request) {
        return query(request, null);
    }

    /** As {@link #query(Eventstore.QueryRequest)}, but fails if the whole query takes longer than the timeout. */
    public QueryStream query(Eventstore.QueryRequest request, Duration timeout) {
        RequestValidator.validateQueryRequest(request);
        final var stub = timeout == null ? blockingStub : withTimeout(timeout);
        return new QueryStream(request.getBoundary(), () -> stub.query(request));
    }

    /**
     * Judges the events already in a boundary by a proposed rule. Saves nothing. It
     * can read the whole log, so allow enough time.
     */
    public Eventstore.DryRunRuleResponse dryRunRule(Eventstore.DryRunRuleRequest request, Duration timeout) {
        RequestValidator.validateDefinitionRequest(request, "dryRunRule",
                Eventstore.DryRunRuleRequest::getBoundary, Eventstore.DryRunRuleRequest::getDefinition);
        try {
            return withTimeout(timeout).dryRunRule(request);
        } catch (StatusRuntimeException e) {
            throw requestException(e, "dryRunRule", request.getBoundary());
        }
    }

    /**
     * Builds a proposed view from the whole log and returns its first rows. Saves
     * nothing. To adopt exactly what was previewed, save the view with the returned
     * definitions as an observation.
     */
    public Eventstore.PreviewViewResponse previewView(Eventstore.PreviewViewRequest request, Duration timeout) {
        RequestValidator.validateDefinitionRequest(request, "previewView",
                Eventstore.PreviewViewRequest::getBoundary, Eventstore.PreviewViewRequest::getDefinition);
        try {
            return withTimeout(timeout).previewView(request);
        } catch (StatusRuntimeException e) {
            throw requestException(e, "previewView", request.getBoundary());
        }
    }

    /**
     * Returns the first requests that a proposed reaction would save now. Saves
     * nothing. To adopt exactly what was previewed, save the reaction with the
     * returned definitions as an observation.
     */
    public Eventstore.PreviewReactionResponse previewReaction(
            Eventstore.PreviewReactionRequest request, Duration timeout) {
        RequestValidator.validateDefinitionRequest(request, "previewReaction",
                Eventstore.PreviewReactionRequest::getBoundary, Eventstore.PreviewReactionRequest::getDefinition);
        try {
            return withTimeout(timeout).previewReaction(request);
        } catch (StatusRuntimeException e) {
            throw requestException(e, "previewReaction", request.getBoundary());
        }
    }

    private EventStoreGrpc.EventStoreBlockingStub withTimeout(Duration timeout) {
        return blockingStub.withDeadlineAfter(timeout.toNanos(), TimeUnit.NANOSECONDS);
    }

    static OrisunException requestException(StatusRuntimeException e, String operation, String boundary) {
        Map<String, Object> context = new HashMap<>();
        context.put("operation", operation);
        context.put("boundary", boundary);
        context.put("statusCode", e.getStatus().getCode().name());
        context.put("statusDescription", e.getStatus().getDescription());
        return new OrisunException("Failed to " + operation, e, context);
    }

    /**
     * Ping the server to check connectivity
     *
     * @throws OrisunException if the ping fails
     */
    public void ping() throws OrisunException {
        logger.debug("Pinging server");

        try {
            final var request = Eventstore.PingRequest.newBuilder().build();

            blockingStub.ping(request);

            logger.debug("Ping successful");

        } catch (StatusRuntimeException e) {
            Map<String, Object> context = new HashMap<>();
            context.put("operation", "ping");
            context.put("statusCode", e.getStatus().getCode().name());

            throw new OrisunException("Ping failed", e, context);
        }
    }

    /**
     * Return build, backend, node identity, and capability information for the
     * server that handles this call.
     */
    public Eventstore.GetServerInfoResponse getServerInfo() throws OrisunException {
        logger.debug("Getting server information");

        try {
            final var request = Eventstore.GetServerInfoRequest.newBuilder().build();
            return blockingStub
                    .withDeadlineAfter(defaultTimeoutSeconds, TimeUnit.SECONDS)
                    .getServerInfo(request);
        } catch (StatusRuntimeException e) {
            Map<String, Object> context = new HashMap<>();
            context.put("operation", "getServerInfo");
            context.put("statusCode", e.getStatus().getCode().name());
            throw new OrisunException("Failed to get server info", e, context);
        }
    }

    /**
     * Create a new index on a boundary.
     */
    public void createIndex(Eventstore.CreateIndexRequest request) throws OrisunException {
        RequestValidator.validateCreateIndexRequest(request);

        logger.debug("Creating index '{}' on boundary '{}'", request.getName(), request.getBoundary());

        try {
            blockingStub
                    .withDeadlineAfter(defaultTimeoutSeconds, TimeUnit.SECONDS)
                    .createIndex(request);

            logger.info("Successfully created index '{}' on boundary '{}'", request.getName(), request.getBoundary());
        } catch (StatusRuntimeException e) {
            Map<String, Object> context = new HashMap<>();
            context.put("operation", "createIndex");
            context.put("boundary", request.getBoundary());
            context.put("indexName", request.getName());
            context.put("statusCode", e.getStatus().getCode().name());

            throw new OrisunException("Failed to create index", e, context);
        }
    }

    /**
     * Drop an index from a boundary.
     */
    public void dropIndex(Eventstore.DropIndexRequest request) throws OrisunException {
        RequestValidator.validateDropIndexRequest(request);

        logger.debug("Dropping index '{}' from boundary '{}'", request.getName(), request.getBoundary());

        try {
            blockingStub
                    .withDeadlineAfter(defaultTimeoutSeconds, TimeUnit.SECONDS)
                    .dropIndex(request);

            logger.info("Successfully dropped index '{}' from boundary '{}'", request.getName(), request.getBoundary());
        } catch (StatusRuntimeException e) {
            Map<String, Object> context = new HashMap<>();
            context.put("operation", "dropIndex");
            context.put("boundary", request.getBoundary());
            context.put("indexName", request.getName());
            context.put("statusCode", e.getStatus().getCode().name());

            throw new OrisunException("Failed to drop index", e, context);
        }
    }

    /**
     * List Orisun-managed indexes for a boundary.
     */
    public Eventstore.ListIndexesResponse listIndexes(String boundary) throws OrisunException {
        if (boundary == null || boundary.trim().isEmpty()) {
            throw new OrisunException("Boundary is required").addContext("operation", "listIndexes");
        }
        try {
            return blockingStub
                    .withDeadlineAfter(defaultTimeoutSeconds, TimeUnit.SECONDS)
                    .listIndexes(Eventstore.ListIndexesRequest.newBuilder().setBoundary(boundary).build());
        } catch (StatusRuntimeException e) {
            Map<String, Object> context = new HashMap<>();
            context.put("operation", "listIndexes");
            context.put("boundary", boundary);
            context.put("statusCode", e.getStatus().getCode().name());
            throw new OrisunException("Failed to list indexes", e, context);
        }
    }

    /**
     * Get one Orisun-managed index definition.
     */
    public Eventstore.GetIndexResponse getIndex(String boundary, String name) throws OrisunException {
        if (boundary == null || boundary.trim().isEmpty()) {
            throw new OrisunException("Boundary is required").addContext("operation", "getIndex");
        }
        if (name == null || name.trim().isEmpty()) {
            throw new OrisunException("Index name is required")
                    .addContext("operation", "getIndex")
                    .addContext("boundary", boundary);
        }
        try {
            return blockingStub
                    .withDeadlineAfter(defaultTimeoutSeconds, TimeUnit.SECONDS)
                    .getIndex(Eventstore.GetIndexRequest.newBuilder()
                            .setBoundary(boundary)
                            .setName(name)
                            .build());
        } catch (StatusRuntimeException e) {
            Map<String, Object> context = new HashMap<>();
            context.put("operation", "getIndex");
            context.put("boundary", boundary);
            context.put("indexName", name);
            context.put("statusCode", e.getStatus().getCode().name());
            throw new OrisunException("Failed to get index", e, context);
        }
    }

    /**
     * Check if the client is connected to the server
     *
     * @return true if connected, false otherwise
     */
    public boolean healthCheck(final String boundary) throws OrisunException {
        logger.debug("Performing health check");

        // Try to ping the server
        ping();

        // Try to make a simple call to test connectivity
        getEvents(Eventstore.GetEventsRequest.newBuilder()
                .setBoundary(boundary)
                .setCount(1)
                .build());

        logger.debug("Health check successful");
        return true;
    }

    @Override
    public void close() {
        if (disposed) {
            logger.debug("OrisunClient already disposed");
            return;
        }

        logger.debug("Closing OrisunClient connection");

        if (channel != null && !channel.isShutdown()) {
            try {
                channel.shutdown().awaitTermination(5, TimeUnit.SECONDS);
                logger.info("OrisunClient connection closed successfully");
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                logger.error("Interrupted while closing OrisunClient connection", e);
            }
        }
    }
}
