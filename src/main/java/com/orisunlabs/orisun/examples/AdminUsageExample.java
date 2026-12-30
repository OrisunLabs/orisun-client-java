package com.orisunlabs.orisun.examples;

import com.orisun.admin.AdminOuterClass.BoundaryInfo;
import com.orisunlabs.orisun.client.AdminClient;
import com.orisunlabs.orisun.client.DefaultLogger;
import com.orisunlabs.orisun.client.OrisunException;

/**
 * Usage example for Orisun Admin Client
 */
public class AdminUsageExample {

    public static void main(String[] args) {
        try (final var adminClient = AdminClient.newBuilder()
                .withServer("localhost", 5005)
                .withLogging(true)
                .withLogLevel(DefaultLogger.LogLevel.INFO)
                .withTimeout(30)
                .build()) {

            System.out.println("Boundaries:");
            for (BoundaryInfo boundary : adminClient.listBoundaries()) {
                System.out.println("  " + boundary.getName() + " (" + boundary.getStatus() + "): "
                        + adminClient.getEventCount(boundary.getName()) + " events");
            }
        } catch (OrisunException e) {
            System.err.println("Admin operation failed: " + e.getMessage());
        }
    }
}
