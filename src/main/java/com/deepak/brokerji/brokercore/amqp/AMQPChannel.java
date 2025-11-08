package com.deepak.brokerji.brokercore.amqp;

import com.deepak.brokerji.brokercore.BrokerEngine;
import com.deepak.brokerji.brokercore.Exchange;
import com.deepak.brokerji.brokercore.Message;
import io.netty.channel.ChannelHandlerContext;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

public class AMQPChannel {
    private static final Logger logger = LoggerFactory.getLogger(AMQPChannel.class);

    private final int channelId;
    private final BrokerEngine brokerEngine;
    private final Map<String, Consumer> consumers = new HashMap<>();
    private final AtomicLong deliveryTagCounter = new AtomicLong(0);

    private byte[] currentHeader;
    private String currentExchange;
    private String currentRoutingKey;

    public AMQPChannel(int channelId, BrokerEngine brokerEngine) {
        this.channelId = channelId;
        this.brokerEngine = brokerEngine;
    }

    public void declareExchange(String name, String type, boolean durable) throws Exception {
        brokerEngine.createExchange(name, Exchange.Type.valueOf(type));
        logger.info("Exchange declared: {} (type: {}, durable: {})", name, type, durable);
    }

    public void declareQueue(String name, boolean durable) throws Exception {
        brokerEngine.createQueue(name, durable);
        logger.info("Queue declared: {} (durable: {})", name, durable);
    }

    public void bindQueue(String queueName, String exchangeName, String routingKey) throws Exception {
        brokerEngine.bindQueue(exchangeName, queueName, routingKey);
        logger.info("Queue bound: {} to exchange {} with routing key {}", queueName, exchangeName, routingKey);
    }

    public void setCurrentHeader(byte[] header) {
        this.currentHeader = header;
        // Parse header to get exchange and routing key
        ByteBuffer buffer = ByteBuffer.wrap(header);
        int classId = buffer.getShort() & 0xFFFF;
        buffer.getShort(); // weight
        long bodySize = buffer.getLong();

        // Parse properties (simplified - in real implementation would parse all properties)
        // For now, we'll get exchange and routing key from the publish method
    }

    public void handleBody(byte[] body) throws Exception {
        Message message = new Message(currentRoutingKey, body, false);
        brokerEngine.publishMessage(currentExchange, currentRoutingKey, message);
        logger.info("Message published to exchange: {}, routing key: {}", currentExchange, currentRoutingKey);
    }

    public void startConsumer(ChannelHandlerContext ctx, String queueName, String consumerTag) {
        Consumer consumer = new Consumer(consumerTag, queueName, ctx, this);
        consumers.put(consumerTag, consumer);
        consumer.start();
        logger.info("Consumer started: {} on queue {}", consumerTag, queueName);
    }

    public void ackMessage(long deliveryTag) {
        logger.debug("Message acknowledged: {}", deliveryTag);
    }

    public long getNextDeliveryTag() {
        return deliveryTagCounter.incrementAndGet();
    }

    public BrokerEngine getBrokerEngine() {
        return brokerEngine;
    }

    public int getChannelId() {
        return channelId;
    }

    public void setCurrentPublishInfo(String exchange, String routingKey) {
        this.currentExchange = exchange;
        this.currentRoutingKey = routingKey;
    }

    static class Consumer {
        private final String consumerTag;
        private final String queueName;
        private final ChannelHandlerContext ctx;
        private final AMQPChannel channel;
        private volatile boolean running = true;

        public Consumer(String consumerTag, String queueName, ChannelHandlerContext ctx, AMQPChannel channel) {
            this.consumerTag = consumerTag;
            this.queueName = queueName;
            this.ctx = ctx;
            this.channel = channel;
        }

        public void start() {
            new Thread(() -> {
                while (running) {
                    try {
                        Message msg = channel.getBrokerEngine().consumeMessage(queueName);
                        if (msg != null) {
                            deliverMessage(msg);
                        } else {
                            Thread.sleep(100);
                        }
                    } catch (Exception e) {
                        logger.error("Error consuming message", e);
                    }
                }
            }).start();
        }

        private void deliverMessage(Message msg) {
            long deliveryTag = channel.getNextDeliveryTag();

            // Send Basic.Deliver method
            ByteBuffer methodBuffer = ByteBuffer.allocate(256);
            methodBuffer.putShort((short) AMQPMethod.BASIC_CLASS);
            methodBuffer.putShort((short) AMQPMethod.BASIC_DELIVER);
            writeShortString(methodBuffer, consumerTag);
            methodBuffer.putLong(deliveryTag);
            methodBuffer.put((byte) 0); // redelivered
            writeShortString(methodBuffer, ""); // exchange
            writeShortString(methodBuffer, msg.getRoutingKey());

            byte[] methodPayload = new byte[methodBuffer.position()];
            methodBuffer.flip();
            methodBuffer.get(methodPayload);

            ctx.writeAndFlush(new AMQPFrame(AMQPFrame.FrameType.METHOD, channel.getChannelId(), methodPayload));

            // Send content header
            ByteBuffer headerBuffer = ByteBuffer.allocate(256);
            headerBuffer.putShort((short) AMQPMethod.BASIC_CLASS);
            headerBuffer.putShort((short) 0); // weight
            headerBuffer.putLong(msg.getPayload().length);
            headerBuffer.putShort((short) 0); // property flags

            byte[] headerPayload = new byte[headerBuffer.position()];
            headerBuffer.flip();
            headerBuffer.get(headerPayload);

            ctx.writeAndFlush(new AMQPFrame(AMQPFrame.FrameType.HEADER, channel.getChannelId(), headerPayload));

            // Send body
            byte[] bodyPayload = msg.getPayload();
            ctx.writeAndFlush(new AMQPFrame(AMQPFrame.FrameType.BODY, channel.getChannelId(), bodyPayload));
        }

        private void writeShortString(ByteBuffer buffer, String str) {
            byte[] bytes = str.getBytes();
            buffer.put((byte) bytes.length);
            buffer.put(bytes);
        }

        public void stop() {
            running = false;
        }
    }
}
