package com.deepak.brokerji.brokercore;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class Exchange {
    public enum Type {
        DIRECT, TOPIC, FANOUT
    }

    private final String name;
    private final Type type;
    private final Map<String, Queue> bindings = new ConcurrentHashMap<>();

    public Exchange(Type type, String name) {
        this.name = name;
        this.type = type;
    }

    public void bind (String routingKey, Queue queue) {
        bindings.put(routingKey, queue);
    }

    public List<Queue> route(Message msg) {
        List<Queue> result = new ArrayList<>();
        switch (type) {
            case DIRECT -> {
                Queue q = bindings.get(msg.getRoutingKey());
                if (q != null) result.add(q);
            }
            case FANOUT -> result.addAll(bindings.values());
            case TOPIC -> {
                for (var entry : bindings.entrySet()) {
                    if (matchesTopic(entry.getKey(), msg.getRoutingKey())) {
                        result.add(entry.getValue());
                    }
                }
            }
        }
        return result;
    }

    private boolean matchesTopic(String pattern, String key) {
        String regex = pattern.replace(".", "\\.")
                .replace("*", "[^.]+")
                .replace("#", ".*");
        return key.matches(regex);
    }
}
