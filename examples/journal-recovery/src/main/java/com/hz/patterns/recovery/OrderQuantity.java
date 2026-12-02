package com.hz.patterns.recovery;

import java.io.Serializable;

record OrderQuantity(int revision, int quantity, long updatedAtMillis) implements Serializable {
    OrderQuantity(int revision, int quantity) {
        this(revision, quantity, System.currentTimeMillis());
    }

    static OrderQuantity latest(OrderQuantity current, OrderQuantity incoming) {
        return incoming.revision() > current.revision() ? incoming : current;
    }
}
