package com.deepak.brokerji.brokercore;

import java.io.IOException;
import java.nio.file.Path;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;

public class Queue {

    private final String name;
    private final BlockingQueue<Message> messages = new LinkedBlockingQueue<>();
    private final boolean durable;
    private final Path storagePath;
    private final Storage storage;


    public Queue(String name, boolean durable, Storage storage) {
        this.name = name;
        this.durable = durable;
        this.storage = storage;
        this.storagePath = storage.initQueue(name);
    }

    public void enqueue(Message msg) throws IOException {
        if (durable) storage.persist(name, msg);
        messages.offer(msg);
    }

    public Message dequeue() {
        return messages.poll();
    }
}
