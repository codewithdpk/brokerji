package com.deepak.brokerji.brokercore.amqp;

import io.netty.buffer.ByteBuf;
import io.netty.channel.ChannelHandlerContext;
import io.netty.handler.codec.ByteToMessageDecoder;

import java.util.List;

public class AMQPFrameDecoder extends ByteToMessageDecoder {
    private static final byte[] AMQP_PROTOCOL_HEADER = new byte[]{'A', 'M', 'Q', 'P', 0, 0, 9, 1};
    private static final int FRAME_MIN_SIZE = 8; // type(1) + channel(2) + size(4) + end(1)

    @Override
    protected void decode(ChannelHandlerContext ctx, ByteBuf in, List<Object> out) {
        if (in.readableBytes() >= 8) {
            in.markReaderIndex();
            byte[] header = new byte[8];
            in.readBytes(header);

            if (header[0] == 'A' && header[1] == 'M' && header[2] == 'Q' && header[3] == 'P') {
                // Protocol header received
                out.add(new ProtocolHeader(header[4], header[5], header[6], header[7]));
                return;
            }
            in.resetReaderIndex();
        }

        // Check if we have enough bytes for frame header
        if (in.readableBytes() < FRAME_MIN_SIZE) {
            return;
        }

        in.markReaderIndex();

        // Read frame header
        int type = in.readUnsignedByte();
        int channel = in.readUnsignedShort();
        long size = in.readUnsignedInt();

        // Check if we have the complete frame
        if (in.readableBytes() < size + 1) { // +1 for frame end marker
            in.resetReaderIndex();
            return;
        }

        // Read payload
        byte[] payload = new byte[(int) size];
        in.readBytes(payload);

        // Read and verify frame end marker
        byte frameEnd = in.readByte();
        if (frameEnd != (byte) 0xCE) {
            throw new IllegalStateException("Invalid frame end marker");
        }

        AMQPFrame frame = new AMQPFrame(AMQPFrame.FrameType.fromValue(type), channel, payload);
        out.add(frame);
    }

    public static class ProtocolHeader {
        private final int major;
        private final int minor;
        private final int revision;
        private final int type;

        public ProtocolHeader(int major, int minor, int revision, int type) {
            this.major = major;
            this.minor = minor;
            this.revision = revision;
            this.type = type;
        }

        public int getMajor() { return major; }
        public int getMinor() { return minor; }
        public int getRevision() { return revision; }
        public int getType() { return type; }
    }
}