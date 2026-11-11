package io.github.ufukhalis.inventoryservice.model;

import java.math.BigDecimal;

public final class PriceRules {
    private static final BigDecimal MIN = new BigDecimal("0.01");
    private static final BigDecimal MAX = new BigDecimal("9999999999.99");

    private PriceRules() { }

    public static boolean valid(BigDecimal value) {
        if (value == null || value.signum() <= 0 || value.scale() > 2) return false;
        long integerDigits = (long) value.precision() - value.scale();
        if (integerDigits > 10 || integerDigits < -1) return false;
        return value.compareTo(MIN) >= 0 && value.compareTo(MAX) <= 0;
    }
}
