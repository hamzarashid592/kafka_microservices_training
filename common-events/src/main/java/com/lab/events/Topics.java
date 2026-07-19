package com.lab.events;

public final class Topics {
    public static final String ORDER_CREATED = "order.created";
    public static final String INVENTORY_RESERVED = "inventory.reserved";
    public static final String INVENTORY_FAILED = "inventory.failed";

    // Dead Letter Topic — messages that fail after all retries land here
    public static final String ORDER_CREATED_DLT = "order.created.DLT";

    private Topics() {}
}
