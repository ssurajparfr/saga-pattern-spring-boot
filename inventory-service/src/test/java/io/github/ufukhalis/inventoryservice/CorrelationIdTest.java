package io.github.ufukhalis.inventoryservice;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class CorrelationIdTest {
    @Test
    void retainsCanonicalUuidAndReplacesUnsafeValues() {
        String id = "123e4567-e89b-12d3-a456-426614174000";
        assertTrue(CorrelationId.isSafe(id));
        assertEquals(id, CorrelationId.recoverOrGenerate(id));
        for (String unsafe : new String[] {null, "", "1-1-1-1-1", id.toUpperCase(), id + "\nforged log"}) {
            assertFalse(CorrelationId.isSafe(unsafe));
            assertTrue(CorrelationId.isSafe(CorrelationId.recoverOrGenerate(unsafe)));
        }
    }
}
