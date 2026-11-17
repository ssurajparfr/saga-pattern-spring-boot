package io.github.ufukhalis.inventoryservice;

import java.util.UUID;

/** Restricts identifiers used in logs and dead letters to canonical UUIDs. */
public final class CorrelationId {
    private CorrelationId() { }

    public static boolean isSafe(String value) {
        if (value == null || value.length() != 36) return false;
        try {
            return UUID.fromString(value).toString().equals(value);
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    public static String recoverOrGenerate(String value) {
        return isSafe(value) ? value : UUID.randomUUID().toString();
    }
}
