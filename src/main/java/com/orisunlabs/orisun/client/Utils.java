package com.orisunlabs.orisun.client;

import java.util.regex.Pattern;

public class Utils {
    /**
     * Extracts the expected and actual commit positions from the message of a conflict, such as
     * "Expected (5, 5), Actual (7, 7)".
     *
     * @param errorMsg The error message containing version information
     * @return An array where index 0 is the expected version and index 1 is the actual version
     * @throws IllegalArgumentException If the version numbers cannot be extracted
     */
    public static long[] extractVersionNumbers(String errorMsg) {
        final var pattern = Pattern.compile(
                "Expected\\s+\\(?(-?\\d+)(?:,\\s*-?\\d+\\))?,\\s+Actual\\s+\\(?(-?\\d+)");

        // Create a matcher with the input string
        final var matcher = pattern.matcher(errorMsg);

        // Check if the pattern matches
        if (matcher.find()) {
            try {
                final var expected = Long.parseLong(matcher.group(1));
                final var actual = Long.parseLong(matcher.group(2));

                return new long[]{expected, actual};
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("Failed to parse version numbers", e);
            }
        }

        throw new IllegalArgumentException("Could not extract version numbers from error message: " + errorMsg);
    }
}
