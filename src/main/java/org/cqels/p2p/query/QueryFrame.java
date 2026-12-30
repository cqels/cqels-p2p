package org.cqels.p2p.query;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;

import java.nio.charset.StandardCharsets;

/**
 * One frame of {@code /cqels/query/1.0}: {@code [4-byte big-endian length][1-byte type][payload]}, the length
 * counting the type byte and the payload. Types: {@code Q} request, {@code H} header ({@code OK <kind>}), {@code B}
 * body chunk, {@code E} end ({@code END <rows> <bytes>}), {@code X} error ({@code ERR <code> <reason>}).
 */
public record QueryFrame(byte type, byte[] payload) {

    public static final byte REQUEST = 'Q';
    public static final byte HEADER = 'H';
    public static final byte BODY = 'B';
    public static final byte END = 'E';
    public static final byte ERROR = 'X';

    public static ByteBuf encode(byte type, byte[] payload, int offset, int length) {
        return Unpooled.buffer(5 + length).writeInt(1 + length).writeByte(type).writeBytes(payload, offset, length);
    }

    public static ByteBuf encode(byte type, String text) {
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        return encode(type, bytes, 0, bytes.length);
    }

    public String text() {
        return new String(payload, StandardCharsets.UTF_8);
    }

    /**
     * The next whole frame in {@code cumulation}, or {@code null} while it is incomplete. The length is checked as
     * soon as its four bytes are in {@code cumulation}, before the rest of the frame is awaited; the caller has by then
     * copied into {@code cumulation} at most the one read that carried the prefix, so a too-long frame costs one read,
     * not its declared length.
     *
     * @param maxLength the largest length (type byte included) admitted
     * @throws PeerQueryException {@code invalid} for an empty frame, {@code too-large} for one longer than
     *                            {@code maxLength}
     */
    public static QueryFrame next(ByteBuf cumulation, int maxLength) throws PeerQueryException {
        if (cumulation.readableBytes() < 4) {
            return null;
        }
        long length = cumulation.getUnsignedInt(cumulation.readerIndex());
        if (length == 0) {
            throw new PeerQueryException("invalid", "empty frame");
        }
        if (length > maxLength) {
            throw new PeerQueryException("too-large", "frame of " + length + " bytes exceeds " + maxLength);
        }
        if (cumulation.readableBytes() < 4 + length) {
            return null;
        }
        cumulation.skipBytes(4);
        byte type = cumulation.readByte();
        byte[] payload = new byte[(int) length - 1];
        cumulation.readBytes(payload);
        cumulation.discardSomeReadBytes();
        return new QueryFrame(type, payload);
    }
}
