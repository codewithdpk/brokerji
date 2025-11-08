package com.deepak.brokerji.brokercore;

import java.io.IOException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class BrokerEngine {
    private final Map<String, Exchange> exchanges = new ConcurrentHashMap<>();
    private final Map<String, Queue> queues = new ConcurrentHashMap<>();
    private final Storage storage;

    public BrokerEngine(Storage storage) {
        this.storage = storage;
    }

    public void createExchange(String name, Exchange.Type type) {
        exchanges.put(name, new Exchange(type, name));
    }

    public void createQueue(String name, boolean durable) {
        queues.put(name, new Queue(name, durable, storage));
    }

    public void bind(String exchange, String routingKey, String queue) {
        exchanges.get(exchange).bind(routingKey, queues.get(queue));
    }

    public void publish(String exchange, Message msg) throws IOException {
        Exchange ex = exchanges.get(exchange);
        if (ex == null) throw new IllegalArgumentException("No such exchange");
        for (Queue q : ex.route(msg)) q.enqueue(msg);
    }

    public Message consume(String queue) {
        Queue q = queues.get(queue);
        return q == null ? null : q.dequeue();
    }

    public void bindQueue(String exchangeName, String queueName, String routingKey) throws Exception {
        Exchange exchange = exchanges.get(exchangeName);
        Queue queue = queues.get(queueName);

        if (exchange == null) {
            throw new IllegalArgumentException("Exchange not found: " + exchangeName);
        }
        if (queue == null) {
            throw new IllegalArgumentException("Queue not found: " + queueName);
        }

        exchange.bind(routingKey, queue);
    }

    public void publishMessage(String exchangeName, String routingKey, Message message) throws Exception {
        Exchange exchange = exchanges.get(exchangeName);
        if (exchange == null) {
            throw new IllegalArgumentException("Exchange not found: " + exchangeName);
        }

        exchange.route(message);
    }

    public Message consumeMessage(String queueName) {
        Queue queue = queues.get(queueName);
        if (queue == null) {
            return null;
        }

        return queue.dequeue();
    }
}

