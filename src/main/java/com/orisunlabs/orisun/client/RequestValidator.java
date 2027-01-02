package com.orisunlabs.orisun.client;

import com.orisun.eventstore.Eventstore;

import java.util.List;
import java.util.function.Function;

/**
 * Utility class for validating requests before sending to the server
 */
public class RequestValidator {

    public static void validateGetWriteContextRequest(Eventstore.GetWriteContextRequest request) {
        if (request == null || request.getBoundary().isEmpty() || request.getWriteId().isEmpty()) {
            throw new OrisunException("Boundary and write ID are required")
                    .addContext("operation", "getWriteContext");
        }
    }




    /** Validates a single-query client convenience request. */
    public static void validateSaveEventsRequest(Eventstore.SaveEventsRequest request) {
        if (request == null) throw new OrisunException("SaveEventsRequest cannot be null");
        validateSaveRequest(request.getBoundary(), request.getEventsList(), "saveEvents", "SaveEventsRequest");
    }

    /**
     * Validate a SaveEventsV2Request.
     *
     * @param request The request to validate
     * @throws OrisunException if validation fails
     */
    public static void validateSaveEventsV2Request(Eventstore.SaveEventsV2Request request) {
        if (request == null) {
            throw new OrisunException("SaveEventsV2Request cannot be null")
                    .addContext("operation", "saveEventsV2");
        }
        validateSaveRequest(
                request.getBoundary(), request.getEventsList(), "saveEventsV2", "SaveEventsV2Request");
        for (int observationIndex = 0; observationIndex < request.getConsistencyCount(); observationIndex++) {
            Eventstore.ConsistencyObservation observation = request.getConsistency(observationIndex);
            if (!observation.hasQuery() || !observation.hasPosition()) {
                throw new OrisunException("Consistency observation at index " + observationIndex
                        + " must include query and position")
                        .addContext("operation", "saveEventsV2")
                        .addContext("observationIndex", observationIndex)
                        .addContext("boundary", request.getBoundary());
            }
            if (observation.getQuery().getCriteriaCount() == 0) {
                throw new OrisunException("Consistency observation at index " + observationIndex
                        + " must include at least one criterion")
                        .addContext("operation", "saveEventsV2")
                        .addContext("observationIndex", observationIndex)
                        .addContext("boundary", request.getBoundary());
            }
            for (int criterionIndex = 0;
                 criterionIndex < observation.getQuery().getCriteriaCount();
                 criterionIndex++) {
                if (observation.getQuery().getCriteria(criterionIndex).getTagsCount() == 0) {
                    throw new OrisunException("Criterion at index " + criterionIndex
                            + " in consistency observation " + observationIndex
                            + " must include at least one tag")
                            .addContext("operation", "saveEventsV2")
                            .addContext("observationIndex", observationIndex)
                            .addContext("criterionIndex", criterionIndex)
                            .addContext("boundary", request.getBoundary());
                }
            }
        }
    }

    private static void validateSaveRequest(
            String boundary,
            List<Eventstore.EventToSave> events,
            String operation,
            String requestName) {
        if (boundary.trim().isEmpty()) {
            throw new OrisunException("Boundary is required")
                    .addContext("operation", operation)
                    .addContext("request", requestName);
        }
        if (events.isEmpty()) {
            throw new OrisunException("At least one event is required")
                    .addContext("operation", operation)
                    .addContext("boundary", boundary);
        }
        for (int i = 0; i < events.size(); i++) {
            validateEventToSave(events.get(i), i, boundary, operation);
        }
    }

    /**
     * Validate an EventToSave
     *
     * @param event    The event to validate
     * @param index    The event index for error context
     * @param boundary The boundary for error context
     * @throws OrisunException if validation fails
     */
    private static void validateEventToSave(
            Eventstore.EventToSave event,
            int index,
            String boundary,
            String operation) {
        if (event.getEventType() == null || event.getEventType().trim().isEmpty()) {
            throw new OrisunException("Event at index " + index + " is missing eventType")
                    .addContext("operation", operation)
                    .addContext("eventIndex", index)
                    .addContext("boundary", boundary);
        }

        if (event.getData() == null || event.getData().trim().isEmpty()) {
            throw new OrisunException("Event at index " + index + " is missing data")
                    .addContext("operation", operation)
                    .addContext("eventIndex", index)
                    .addContext("boundary", boundary);
        }
    }

    /**
     * Validate a GetEventsRequest
     *
     * @param request The request to validate
     * @throws OrisunException if validation fails
     */
    public static void validateGetEventsRequest(Eventstore.GetEventsRequest request) {
        if (request == null) {
            throw new OrisunException("GetEventsRequest cannot be null")
                    .addContext("operation", "getEvents");
        }

        // Validate boundary
        if (request.getBoundary() == null || request.getBoundary().trim().isEmpty()) {
            throw new OrisunException("Boundary is required")
                    .addContext("operation", "getEvents")
                    .addContext("request", "GetEventsRequest");
        }

        // Validate count if provided
        if (request.getCount() <= 0) {
            throw new OrisunException("Count must be greater than 0")
                    .addContext("operation", "getEvents")
                    .addContext("count", request.getCount())
                    .addContext("boundary", request.getBoundary());
        }
    }

    /**
     * Validate a GetLatestByCriteriaRequest
     *
     * @param request The request to validate
     * @throws OrisunException if validation fails
     */
    public static void validateGetLatestByCriteriaRequest(Eventstore.GetLatestByCriteriaRequest request) {
        if (request == null) {
            throw new OrisunException("GetLatestByCriteriaRequest cannot be null")
                    .addContext("operation", "getLatestByCriteria");
        }

        if (request.getBoundary() == null || request.getBoundary().trim().isEmpty()) {
            throw new OrisunException("Boundary is required")
                    .addContext("operation", "getLatestByCriteria")
                    .addContext("request", "GetLatestByCriteriaRequest");
        }

        if (request.getCriteriaCount() == 0) {
            throw new OrisunException("At least one criterion is required")
                    .addContext("operation", "getLatestByCriteria")
                    .addContext("boundary", request.getBoundary());
        }

        for (int i = 0; i < request.getCriteriaCount(); i++) {
            if (request.getCriteria(i).getTagsCount() == 0) {
                throw new OrisunException("Criterion at index " + i + " must include at least one tag")
                        .addContext("operation", "getLatestByCriteria")
                        .addContext("criterionIndex", i)
                        .addContext("boundary", request.getBoundary());
            }
        }
    }

    /**
     * Validate a CatchUpSubscribeToEventStoreRequest
     *
     * @param request The request to validate
     * @throws OrisunException if validation fails
     */
    public static void validateSubscribeRequest(Eventstore.CatchUpSubscribeToEventStoreRequest request) {
        if (request == null) {
            throw new OrisunException("SubscribeRequest cannot be null")
                    .addContext("operation", "subscribeToEvents");
        }

        // Validate boundary
        if (request.getBoundary() == null || request.getBoundary().trim().isEmpty()) {
            throw new OrisunException("Boundary is required")
                    .addContext("operation", "subscribeToEvents")
                    .addContext("request", "CatchUpSubscribeToEventStoreRequest");
        }

        // Validate subscriber name
        if (request.getSubscriberName() == null || request.getSubscriberName().trim().isEmpty()) {
            throw new OrisunException("Subscriber name is required")
                    .addContext("operation", "subscribeToEvents")
                    .addContext("boundary", request.getBoundary());
        }
    }

    public static void validateQueryRequest(Eventstore.QueryRequest request) {
        requireBoundary(request, "query", Eventstore.QueryRequest::getBoundary);
    }

    static <T> void validateDefinitionRequest(
            T request, String operation, Function<T, String> boundary, Function<T, String> definition) {
        requireBoundary(request, operation, boundary);
        if (definition.apply(request).trim().isEmpty()) {
            throw new OrisunException("Definition is required")
                    .addContext("operation", operation)
                    .addContext("boundary", boundary.apply(request));
        }
    }

    private static <T> void requireBoundary(T request, String operation, Function<T, String> boundary) {
        if (request == null) {
            throw new OrisunException("Request cannot be null").addContext("operation", operation);
        }
        if (boundary.apply(request).trim().isEmpty()) {
            throw new OrisunException("Boundary is required").addContext("operation", operation);
        }
    }

    /**
     * Validate a CreateIndexRequest
     */
    public static void validateCreateIndexRequest(Eventstore.CreateIndexRequest request) {
        if (request == null) {
            throw new OrisunException("CreateIndexRequest cannot be null")
                    .addContext("operation", "createIndex");
        }

        if (request.getBoundary() == null || request.getBoundary().trim().isEmpty()) {
            throw new OrisunException("Boundary is required")
                    .addContext("operation", "createIndex");
        }

        if (request.getName() == null || request.getName().trim().isEmpty()) {
            throw new OrisunException("Index name is required")
                    .addContext("operation", "createIndex")
                    .addContext("boundary", request.getBoundary());
        }

        if (request.getFieldsCount() == 0) {
            throw new OrisunException("At least one field is required")
                    .addContext("operation", "createIndex")
                    .addContext("boundary", request.getBoundary())
                    .addContext("indexName", request.getName());
        }
    }

    /**
     * Validate a DropIndexRequest
     */
    public static void validateDropIndexRequest(Eventstore.DropIndexRequest request) {
        if (request == null) {
            throw new OrisunException("DropIndexRequest cannot be null")
                    .addContext("operation", "dropIndex");
        }

        if (request.getBoundary() == null || request.getBoundary().trim().isEmpty()) {
            throw new OrisunException("Boundary is required")
                    .addContext("operation", "dropIndex");
        }

        if (request.getName() == null || request.getName().trim().isEmpty()) {
            throw new OrisunException("Index name is required")
                    .addContext("operation", "dropIndex")
                    .addContext("boundary", request.getBoundary());
        }
    }
}
