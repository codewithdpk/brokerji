package com.deepak.brokerji.brokercore;

import java.io.Serializable;
import java.util.UUID;

public class Message implements Serializable {
    private final String id;
    private final String routingKey;
    private final byte[] payload;
    private final boolean persistent;
    private final long timestamp;

    public Message(String routingKey, byte[] payload, boolean persistent) {
        this.id = UUID.randomUUID().toString();
        this.routingKey = routingKey;
        this.payload = payload;
        this.persistent = persistent;
        this.timestamp = System.currentTimeMillis();
    }

    public String getId() {
        return id;
    }

    public String getRoutingKey() {
        return routingKey;
    }

    public byte[] getPayload() {
        return payload;
    }

    public boolean isPersistent() {
        return persistent;
    }

    public long getTimestamp() {
        return timestamp;
    }
}
