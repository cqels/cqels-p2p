package org.cqels.p2p.cli;

import io.libp2p.core.Host;
import io.libp2p.core.crypto.KeyType;
import io.libp2p.core.dsl.HostBuilder;
import org.cqels.p2p.liveview.LiveView;
import org.cqels.p2p.liveview.LiveView.SourceRef;
import org.cqels.p2p.liveview.LiveViewLimits;
import org.cqels.p2p.liveview.LiveViewProtocol;
import org.cqels.p2p.liveview.LiveViewSubscriber;
import org.cqels.stream.codec.RdfMessageCodec;

import java.io.PrintStream;
import java.time.Duration;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Prints one live view from the command line: its own libp2p host, one subscription, and — on
 * every change — a {@code #}-comment status line per source followed by the current records as one RDF
 * Message document (one message per record). Bounds come from the {@code CQELS_P2P_LV_*} environment.
 *
 * <pre>java … org.cqels.p2p.cli.LiveViewCli /ip4/127.0.0.1/tcp/4001/p2p/12D3… urn:source:a urn:source:a/hw</pre>
 */
public final class LiveViewCli {

    private static final long POLL_MS = 200;

    private LiveViewCli() {
    }

    public static void main(String[] args) throws Exception {
        System.exit(run(args, System.out, Duration.ofNanos(Long.MAX_VALUE)));
    }

    /**
     * @param maxRun how long to watch before closing (the process otherwise runs until killed)
     * @return the exit code: 0 after {@code maxRun}, 2 on a usage error (a relayed provider address included)
     */
    static int run(String[] args, PrintStream out, Duration maxRun) throws Exception {
        if (args.length != 3) {
            out.println("usage: LiveViewCli <providerMultiaddr/p2p/PeerID> <sourceIri> <streamIri>");
            return 2;
        }
        if (args[0].contains("/p2p-circuit")) {   // this host has no relay transport: the dial would retry forever
            out.println("LiveViewCli cannot dial a relayed (/p2p-circuit) address: subscribe through a cqels-p2p node "
                    + "with CQELS_P2P_RELAY_VIA instead");
            return 2;
        }
        LiveViewLimits limits = LiveViewLimits.fromEnv(System::getenv);
        SourceRef src = new SourceRef(args[1], args[2]);
        LiveViewProtocol binding = new LiveViewProtocol(null, limits);
        Host host = new HostBuilder()
                .keyType(KeyType.ED25519)
                .protocol(binding)
                .listen("/ip4/127.0.0.1/tcp/0")
                .build();
        try {
            host.start().get(30, TimeUnit.SECONDS);   // inside the try: a start timeout still stops the host
            LiveView view = new LiveView(limits, null);
            try (LiveViewSubscriber subscriber = new LiveViewSubscriber(host, binding, view, limits)) {
                subscriber.subscribe(args[0], src);
                long start = System.nanoTime();
                String last = null;
                while (System.nanoTime() - start < maxRun.toNanos()) {
                    LiveView.State state = view.state();
                    String printed = render(state);
                    if (!printed.equals(last)) {
                        out.print(printed);
                        out.flush();
                        last = printed;
                    }
                    Thread.sleep(POLL_MS);
                }
            }
        } finally {
            host.stop().get(10, TimeUnit.SECONDS);
        }
        return 0;
    }

    private static String render(LiveView.State state) {
        StringBuilder sb = new StringBuilder();
        state.sources().forEach((src, s) -> sb.append("# ").append(src.source()).append(' ').append(src.stream())
                .append(" connection=").append(s.connection()).append(" coverage=").append(s.coverage())
                .append(" gen=").append(s.cursor() == null ? "-" : s.cursor().gen())
                .append(" rev=").append(s.cursor() == null ? "-" : s.cursor().rev())
                .append(" counters=").append(s.counters()).append('\n'));
        List<LiveView.Record> records = state.records().values().stream()
                .sorted(Comparator.comparing((LiveView.Record r) -> r.key().obs())).toList();
        for (LiveView.Record r : records) {
            sb.append("# record ").append(r.key().obs()).append(" rev=").append(r.rev()).append(" t=")
                    .append(r.eventTime()).append(r.late() ? " late" : "").append('\n');
        }
        sb.append("# viewFrontier=").append(state.viewFrontier()).append(" records=").append(records.size()).append('\n');
        sb.append(RdfMessageCodec.writeNQuads(records.stream().map(LiveView.Record::statements).toList()));
        return sb.toString();
    }
}
