package com.deepak.brokerji.brokercore.amqp;

import com.deepak.brokerji.brokercore.BrokerEngine;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.SimpleChannelInboundHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.Map;

public class AMQPConnectionHandler extends SimpleChannelInboundHandler<Object> {
    private static final Logger logger = LoggerFactory.getLogger(AMQPConnectionHandler.class);

    private final BrokerEngine brokerEngine;
    private final Map<Integer, AMQPChannel> channels = new HashMap<>();
    private boolean connectionEstablished = false;

    public AMQPConnectionHandler(BrokerEngine brokerEngine) {
        this.brokerEngine = brokerEngine;
    }

    @Override
    public void channelActive(ChannelHandlerContext ctx) {
        logger.info("Client connected: {}", ctx.channel().remoteAddress());
    }

    @Override
    protected void channelRead0(ChannelHandlerContext ctx, Object msg) throws Exception {
        if (msg instanceof AMQPFrameDecoder.ProtocolHeader) {
            handleProtocolHeader(ctx, (AMQPFrameDecoder.ProtocolHeader) msg);
        } else if (msg instanceof AMQPFrame) {
            handleFrame(ctx, (AMQPFrame) msg);
        }
    }

    private void handleProtocolHeader(ChannelHandlerContext ctx, AMQPFrameDecoder.ProtocolHeader header) {
        logger.info("Received protocol header: {}.{}.{}", header.getMajor(), header.getMinor(), header.getRevision());

        // Send Connection.Start
        sendConnectionStart(ctx);
    }

    private void handleFrame(ChannelHandlerContext ctx, AMQPFrame frame) throws Exception {
        if (frame.getType() == AMQPFrame.FrameType.METHOD) {
            handleMethodFrame(ctx, frame);
        } else if (frame.getType() == AMQPFrame.FrameType.HEADER) {
            handleHeaderFrame(ctx, frame);
        } else if (frame.getType() == AMQPFrame.FrameType.BODY) {
            handleBodyFrame(ctx, frame);
        } else if (frame.getType() == AMQPFrame.FrameType.HEARTBEAT) {
            handleHeartbeat(ctx, frame);
        }
    }

    private void handleMethodFrame(ChannelHandlerContext ctx, AMQPFrame frame) throws Exception {
        ByteBuffer buffer = ByteBuffer.wrap(frame.getPayload());
        int classId = buffer.getShort() & 0xFFFF;
        int methodId = buffer.getShort() & 0xFFFF;

        AMQPMethod method = new AMQPMethod(classId, methodId);

        if (classId == AMQPMethod.CONNECTION_CLASS) {
            handleConnectionMethod(ctx, methodId, buffer, frame.getChannel());
        } else if (classId == AMQPMethod.CHANNEL_CLASS) {
            handleChannelMethod(ctx, methodId, buffer, frame.getChannel());
        } else if (classId == AMQPMethod.EXCHANGE_CLASS) {
            handleExchangeMethod(ctx, methodId, buffer, frame.getChannel());
        } else if (classId == AMQPMethod.QUEUE_CLASS) {
            handleQueueMethod(ctx, methodId, buffer, frame.getChannel());
        } else if (classId == AMQPMethod.BASIC_CLASS) {
            handleBasicMethod(ctx, methodId, buffer, frame.getChannel());
        }
    }

    private void handleConnectionMethod(ChannelHandlerContext ctx, int methodId, ByteBuffer buffer, int channelId) {
        switch (methodId) {
            case AMQPMethod.CONNECTION_START_OK:
                sendConnectionTune(ctx);
                break;
            case AMQPMethod.CONNECTION_TUNE_OK:
                // Client accepted tune parameters
                break;
            case AMQPMethod.CONNECTION_OPEN:
                sendConnectionOpenOk(ctx);
                connectionEstablished = true;
                break;
            case AMQPMethod.CONNECTION_CLOSE:
                sendConnectionCloseOk(ctx);
                ctx.close();
                break;
        }
    }

    private void handleChannelMethod(ChannelHandlerContext ctx, int methodId, ByteBuffer buffer, int channelId) {
        switch (methodId) {
            case AMQPMethod.CHANNEL_OPEN:
                AMQPChannel channel = new AMQPChannel(channelId, brokerEngine);
                channels.put(channelId, channel);
                sendChannelOpenOk(ctx, channelId);
                break;
            case AMQPMethod.CHANNEL_CLOSE:
                channels.remove(channelId);
                sendChannelCloseOk(ctx, channelId);
                break;
        }
    }

    private void handleExchangeMethod(ChannelHandlerContext ctx, int methodId, ByteBuffer buffer, int channelId) throws Exception {
        AMQPChannel channel = channels.get(channelId);
        if (channel == null) return;

        if (methodId == AMQPMethod.EXCHANGE_DECLARE) {
            String exchangeName = readShortString(buffer);
            String type = readShortString(buffer);
            boolean passive = readBit(buffer);
            boolean durable = readBit(buffer);

            channel.declareExchange(exchangeName, type, durable);
            sendExchangeDeclareOk(ctx, channelId);
        }
    }

    private void handleQueueMethod(ChannelHandlerContext ctx, int methodId, ByteBuffer buffer, int channelId) throws Exception {
        AMQPChannel channel = channels.get(channelId);
        if (channel == null) return;

        if (methodId == AMQPMethod.QUEUE_DECLARE) {
            String queueName = readShortString(buffer);
            boolean passive = readBit(buffer);
            boolean durable = readBit(buffer);

            channel.declareQueue(queueName, durable);
            sendQueueDeclareOk(ctx, channelId, queueName);
        } else if (methodId == AMQPMethod.QUEUE_BIND) {
            String queueName = readShortString(buffer);
            String exchangeName = readShortString(buffer);
            String routingKey = readShortString(buffer);

            channel.bindQueue(queueName, exchangeName, routingKey);
            sendQueueBindOk(ctx, channelId);
        }
    }

    private void handleBasicMethod(ChannelHandlerContext ctx, int methodId, ByteBuffer buffer, int channelId) throws Exception {
        AMQPChannel channel = channels.get(channelId);
        if (channel == null) return;

        if (methodId == AMQPMethod.BASIC_CONSUME) {
            String queueName = readShortString(buffer);
            String consumerTag = readShortString(buffer);

            channel.startConsumer(ctx, queueName, consumerTag);
            sendBasicConsumeOk(ctx, channelId, consumerTag);
        } else if (methodId == AMQPMethod.BASIC_ACK) {
            long deliveryTag = buffer.getLong();
            boolean multiple = readBit(buffer);

            channel.ackMessage(deliveryTag);
        }
    }

    private void handleHeaderFrame(ChannelHandlerContext ctx, AMQPFrame frame) {
        AMQPChannel channel = channels.get(frame.getChannel());
        if (channel != null) {
            channel.setCurrentHeader(frame.getPayload());
        }
    }

    private void handleBodyFrame(ChannelHandlerContext ctx, AMQPFrame frame) throws Exception {
        AMQPChannel channel = channels.get(frame.getChannel());
        if (channel != null) {
            channel.handleBody(frame.getPayload());
        }
    }

    private void handleHeartbeat(ChannelHandlerContext ctx, AMQPFrame frame) {
        // Echo heartbeat back
        ctx.writeAndFlush(new AMQPFrame(AMQPFrame.FrameType.HEARTBEAT, 0, new byte[0]));
    }

    // Helper methods to send responses
    private void sendConnectionStart(ChannelHandlerContext ctx) {
        ByteBuffer buffer = ByteBuffer.allocate(1024);
        buffer.putShort((short) AMQPMethod.CONNECTION_CLASS);
        buffer.putShort((short) AMQPMethod.CONNECTION_START);
        buffer.put((byte) 0); // version-major
        buffer.put((byte) 9); // version-minor
        writeShortString(buffer, "PLAIN");
        writeShortString(buffer, "en_US");

        byte[] payload = new byte[buffer.position()];
        buffer.flip();
        buffer.get(payload);

        ctx.writeAndFlush(new AMQPFrame(AMQPFrame.FrameType.METHOD, 0, payload));
    }

    private void sendConnectionTune(ChannelHandlerContext ctx) {
        ByteBuffer buffer = ByteBuffer.allocate(12);
        buffer.putShort((short) AMQPMethod.CONNECTION_CLASS);
        buffer.putShort((short) AMQPMethod.CONNECTION_TUNE);
        buffer.putShort((short) 2047); // channel-max
        buffer.putInt(131072); // frame-max
        buffer.putShort((short) 60); // heartbeat

        byte[] payload = new byte[buffer.position()];
        buffer.flip();
        buffer.get(payload);

        ctx.writeAndFlush(new AMQPFrame(AMQPFrame.FrameType.METHOD, 0, payload));
    }

    private void sendConnectionOpenOk(ChannelHandlerContext ctx) {
        ByteBuffer buffer = ByteBuffer.allocate(8);
        buffer.putShort((short) AMQPMethod.CONNECTION_CLASS);
        buffer.putShort((short) AMQPMethod.CONNECTION_OPEN_OK);
        writeShortString(buffer, "");

        byte[] payload = new byte[buffer.position()];
        buffer.flip();
        buffer.get(payload);

        ctx.writeAndFlush(new AMQPFrame(AMQPFrame.FrameType.METHOD, 0, payload));
    }

    private void sendConnectionCloseOk(ChannelHandlerContext ctx) {
        ByteBuffer buffer = ByteBuffer.allocate(4);
        buffer.putShort((short) AMQPMethod.CONNECTION_CLASS);
        buffer.putShort((short) AMQPMethod.CONNECTION_CLOSE_OK);

        byte[] payload = new byte[buffer.position()];
        buffer.flip();
        buffer.get(payload);

        ctx.writeAndFlush(new AMQPFrame(AMQPFrame.FrameType.METHOD, 0, payload));
    }

    private void sendChannelOpenOk(ChannelHandlerContext ctx, int channelId) {
        ByteBuffer buffer = ByteBuffer.allocate(8);
        buffer.putShort((short) AMQPMethod.CHANNEL_CLASS);
        buffer.putShort((short) AMQPMethod.CHANNEL_OPEN_OK);
        buffer.putInt(0); // reserved

        byte[] payload = new byte[buffer.position()];
        buffer.flip();
        buffer.get(payload);

        ctx.writeAndFlush(new AMQPFrame(AMQPFrame.FrameType.METHOD, channelId, payload));
    }

    private void sendChannelCloseOk(ChannelHandlerContext ctx, int channelId) {
        ByteBuffer buffer = ByteBuffer.allocate(4);
        buffer.putShort((short) AMQPMethod.CHANNEL_CLASS);
        buffer.putShort((short) AMQPMethod.CHANNEL_CLOSE_OK);

        byte[] payload = new byte[buffer.position()];
        buffer.flip();
        buffer.get(payload);

        ctx.writeAndFlush(new AMQPFrame(AMQPFrame.FrameType.METHOD, channelId, payload));
    }

    private void sendExchangeDeclareOk(ChannelHandlerContext ctx, int channelId) {
        ByteBuffer buffer = ByteBuffer.allocate(4);
        buffer.putShort((short) AMQPMethod.EXCHANGE_CLASS);
        buffer.putShort((short) AMQPMethod.EXCHANGE_DECLARE_OK);

        byte[] payload = new byte[buffer.position()];
        buffer.flip();
        buffer.get(payload);

        ctx.writeAndFlush(new AMQPFrame(AMQPFrame.FrameType.METHOD, channelId, payload));
    }

    private void sendQueueDeclareOk(ChannelHandlerContext ctx, int channelId, String queueName) {
        ByteBuffer buffer = ByteBuffer.allocate(256);
        buffer.putShort((short) AMQPMethod.QUEUE_CLASS);
        buffer.putShort((short) AMQPMethod.QUEUE_DECLARE_OK);
        writeShortString(buffer, queueName);
        buffer.putInt(0); // message-count
        buffer.putInt(0); // consumer-count

        byte[] payload = new byte[buffer.position()];
        buffer.flip();
        buffer.get(payload);

        ctx.writeAndFlush(new AMQPFrame(AMQPFrame.FrameType.METHOD, channelId, payload));
    }

    private void sendQueueBindOk(ChannelHandlerContext ctx, int channelId) {
        ByteBuffer buffer = ByteBuffer.allocate(4);
        buffer.putShort((short) AMQPMethod.QUEUE_CLASS);
        buffer.putShort((short) AMQPMethod.QUEUE_BIND_OK);

        byte[] payload = new byte[buffer.position()];
        buffer.flip();
        buffer.get(payload);

        ctx.writeAndFlush(new AMQPFrame(AMQPFrame.FrameType.METHOD, channelId, payload));
    }

    private void sendBasicConsumeOk(ChannelHandlerContext ctx, int channelId, String consumerTag) {
        ByteBuffer buffer = ByteBuffer.allocate(256);
        buffer.putShort((short) AMQPMethod.BASIC_CLASS);
        buffer.putShort((short) AMQPMethod.BASIC_CONSUME_OK);
        writeShortString(buffer, consumerTag);

        byte[] payload = new byte[buffer.position()];
        buffer.flip();
        buffer.get(payload);

        ctx.writeAndFlush(new AMQPFrame(AMQPFrame.FrameType.METHOD, channelId, payload));
    }

    // Utility methods
    private String readShortString(ByteBuffer buffer) {
        int length = buffer.get() & 0xFF;
        byte[] bytes = new byte[length];
        buffer.get(bytes);
        return new String(bytes);
    }

    private void writeShortString(ByteBuffer buffer, String str) {
        byte[] bytes = str.getBytes();
        buffer.put((byte) bytes.length);
        buffer.put(bytes);
    }

    private boolean readBit(ByteBuffer buffer) {
        return buffer.get() != 0;
    }

    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        logger.error("Exception in AMQP handler", cause);
        ctx.close();
    }

    @Override
    public void channelInactive(ChannelHandlerContext ctx) {
        logger.info("Client disconnected: {}", ctx.channel().remoteAddress());
        channels.clear();
    }
}
