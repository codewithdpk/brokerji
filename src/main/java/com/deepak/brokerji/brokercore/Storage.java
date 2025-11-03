package com.deepak.brokerji.brokercore;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;

public class Storage {

    private final Path basePath;

    public Storage(String baseDir) {
        this.basePath = Paths.get(baseDir);
        try {
            Files.createDirectories(this.basePath);
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }
    public Path initQueue(String queueName) {
        Path path = basePath.resolve(queueName + ".log");
        if (!Files.exists(path)) try { Files.createFile(path); } catch (IOException ignored) {}
        return path;
    }


    public synchronized void persist(String queueName, Message message) throws IOException {
        Path path = basePath.resolve(queueName + ".log");
        try (FileOutputStream fos = new FileOutputStream(path.toFile(), true);
             ObjectOutputStream oos = new ObjectOutputStream(fos);
        ) {
            oos.writeObject(message);
        }
    }

    public List<Message> load(String queueName) {
        Path path = basePath.resolve(queueName + ".log");
        if (!Files.exists(path)) return List.of();
        List<Message> messages = new ArrayList<>();
        try (FileInputStream fis = new FileInputStream(path.toFile());
             ObjectInputStream ois = new ObjectInputStream(fis)) {
            Message message;
            while ((message = readMessage(ois)) != null) {
                messages.add(message);
            }

        } catch (Exception e) {
            e.printStackTrace();
        }
        return messages;
    }

    private Message readMessage(ObjectInputStream ois) {
        try {
            return (Message) ois.readObject();
        } catch (EOFException e) {
            return null;
        } catch (IOException | ClassNotFoundException e) {
            throw new RuntimeException("Error reading message", e);
        }
    }

}
