package org.cqels.p2p;

import io.libp2p.etc.util.netty.AbstractChildChannel;
import io.netty.channel.Channel;

/** Whether a libp2p stream can take a write now, for every protocol of this plugin that writes in bulk. */
public final class Writability {

    private Writability() {
    }

    /**
     * {@code ch} and the channels carrying it are writable: each parent while it is a mux child channel (on an end
     * node of a relayed connection the connection is itself a stream of the hub connection), plus the first parent
     * that is not, the connection's socket. Never further, to a listener.
     */
    public static boolean writable(Channel ch) {
        if (!ch.isWritable()) {
            return false;
        }
        for (Channel p = ch.parent(); p != null; p = p.parent()) {
            if (!p.isWritable()) {
                return false;
            }
            if (!(p instanceof AbstractChildChannel)) {
                break;
            }
        }
        return true;
    }
}
