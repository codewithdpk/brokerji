package com.deepak.brokerji.brokercore.amqp;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.MessageToByteEncoder;

public class AMQPFrameEncoder extends MessageToByteEncoder<AMQPFrame> {
    private static final byte FRAME_END = (byte) 0xCE;

    @Override
    protected void encode(ChannelHandlerContext ctx, AMQPFrame frame, ByteBuf out) {
        // Write frame type
        out.writeByte(frame.getType().getValue());

        // Write channel
        out.writeShort(frame.getChannel());

        // Write payload size
        out.writeInt(frame.getPayload().length);

        // Write payload
        out.writeBytes(frame.getPayload());

        // Write frame end marker
        out.writeByte(FRAME_END);
    }
}
