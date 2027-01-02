package com.orisunlabs.orisun.client;

import com.orisun.admin.AdminOuterClass.*;

/**
 * Utility class for validating admin requests before sending to the server
 */
public class AdminRequestValidator {

    /**
     * Validate a CreateBoundaryRequest.
     */
    public static void validateCreateBoundaryRequest(CreateBoundaryRequest request) {
        if (request == null) {
            throw new OrisunException("CreateBoundaryRequest cannot be null")
                    .addContext("operation", "createBoundary");
        }
        validateBoundaryDefinition(request.getName(), request.hasPlacement(), request.getPlacement(), "createBoundary");
    }

    private static void validateBoundaryDefinition(
            String name,
            boolean hasPlacement,
            BoundaryPlacementInput placement,
            String operation) {
        if (name == null || name.trim().isEmpty()) {
            throw new OrisunException("Boundary name is required")
                    .addContext("operation", operation);
        }
        if (!hasPlacement) {
            throw new OrisunException("Boundary placement is required")
                    .addContext("operation", operation)
                    .addContext("boundary", name);
        }
        if (placement.getBackend().trim().isEmpty()) {
            throw new OrisunException("Boundary placement backend is required")
                    .addContext("operation", operation)
                    .addContext("boundary", name);
        }
        if (placement.getNamespace().trim().isEmpty()) {
            throw new OrisunException("Boundary placement namespace is required")
                    .addContext("operation", operation)
                    .addContext("boundary", name);
        }
    }

    /**
     * Validate a ListBoundariesRequest.
     */
    public static void validateListBoundariesRequest(ListBoundariesRequest request) {
        if (request == null) {
            throw new OrisunException("ListBoundariesRequest cannot be null")
                    .addContext("operation", "listBoundaries");
        }
    }

    /**
     * Validate a GetBoundaryRequest.
     */
    public static void validateGetBoundaryRequest(GetBoundaryRequest request) {
        if (request == null) {
            throw new OrisunException("GetBoundaryRequest cannot be null")
                    .addContext("operation", "getBoundary");
        }
        if (request.getName().trim().isEmpty()) {
            throw new OrisunException("Boundary name is required")
                    .addContext("operation", "getBoundary");
        }
    }

    /**
     * Validate a GetEventCountRequest
     */
    public static void validateGetEventCountRequest(GetEventCountRequest request) {
        if (request == null) {
            throw new OrisunException("GetEventCountRequest cannot be null")
                    .addContext("operation", "getEventCount");
        }

        if (request.getBoundary() == null || request.getBoundary().trim().isEmpty()) {
            throw new OrisunException("Boundary is required")
                    .addContext("operation", "getEventCount");
        }
    }

}
