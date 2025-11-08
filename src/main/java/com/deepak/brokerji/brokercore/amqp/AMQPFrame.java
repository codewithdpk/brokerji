package com.deepak.brokerji.brokercore.amqp;

public class AMQPFrame {
    private final FrameType type;
    private final int channel;
    private final byte[] payload;

    public enum FrameType {
        METHOD(1),
        HEADER(2),
        BODY(3),
        HEARTBEAT(8);

        private final int value;

        FrameType(int value) {
            this.value = value;
        }

        public int getValue() {
            return value;
        }

        public static FrameType fromValue(int value) {
            for (FrameType type : values()) {
                if (type.value == value) {
                    return type;
                }
            }
            throw new IllegalArgumentException("Unknown frame type: " + value);
        }
    }

    public AMQPFrame(FrameType type, int channel, byte[] payload) {
        this.type = type;
        this.channel = channel;
        this.payload = payload;
    }

    public FrameType getType() {
        return type;
    }

    public int getChannel() {
        return channel;
    }

    public byte[] getPayload() {
        return payload;
    }
}
