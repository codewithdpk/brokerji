package com.deepak.brokerji.brokercore.amqp;

import java.util.HashMap;
import java.util.Map;

public class AMQPMethod {
    private final int classId;
    private final int methodId;
    private final Map<String, Object> arguments;

    // AMQP Class IDs
    public static final int CONNECTION_CLASS = 10;
    public static final int CHANNEL_CLASS = 20;
    public static final int EXCHANGE_CLASS = 40;
    public static final int QUEUE_CLASS = 50;
    public static final int BASIC_CLASS = 60;

    // Connection Method IDs
    public static final int CONNECTION_START = 10;
    public static final int CONNECTION_START_OK = 11;
    public static final int CONNECTION_TUNE = 30;
    public static final int CONNECTION_TUNE_OK = 31;
    public static final int CONNECTION_OPEN = 40;
    public static final int CONNECTION_OPEN_OK = 41;
    public static final int CONNECTION_CLOSE = 50;
    public static final int CONNECTION_CLOSE_OK = 51;

    // Channel Method IDs
    public static final int CHANNEL_OPEN = 10;
    public static final int CHANNEL_OPEN_OK = 11;
    public static final int CHANNEL_CLOSE = 40;
    public static final int CHANNEL_CLOSE_OK = 41;

    // Exchange Method IDs
    public static final int EXCHANGE_DECLARE = 10;
    public static final int EXCHANGE_DECLARE_OK = 11;

    // Queue Method IDs
    public static final int QUEUE_DECLARE = 10;
    public static final int QUEUE_DECLARE_OK = 11;
    public static final int QUEUE_BIND = 20;
    public static final int QUEUE_BIND_OK = 21;

    // Basic Method IDs
    public static final int BASIC_PUBLISH = 40;
    public static final int BASIC_CONSUME = 20;
    public static final int BASIC_CONSUME_OK = 21;
    public static final int BASIC_DELIVER = 60;
    public static final int BASIC_ACK = 80;

    public AMQPMethod(int classId, int methodId) {
        this.classId = classId;
        this.methodId = methodId;
        this.arguments = new HashMap<>();
    }

    public int getClassId() {
        return classId;
    }

    public int getMethodId() {
        return methodId;
    }

    public Map<String, Object> getArguments() {
        return arguments;
    }

    public void setArgument(String key, Object value) {
        arguments.put(key, value);
    }

    public Object getArgument(String key) {
        return arguments.get(key);
    }
}