package org.cqels.examples.fleet;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

/**
 * Runs the nodes of an example, each as a Java process of its own with its {@code CQELS_P2P_*} settings, because the
 * plugin reads its settings from the environment of its process. Each node's output goes to {@code run/<name>.log}.
 */
final class Nodes implements AutoCloseable {

    private final Path dir;
    private final List<Node> nodes = new ArrayList<>();

    Nodes(Path dir) throws IOException {
        this.dir = Files.createDirectories(dir);
        Runtime.getRuntime().addShutdownHook(new Thread(this::close));
    }

    /**
     * The PeerID of each named node. A PeerID comes from the node's key file, which its first start writes, so each
     * node is started once with nothing but its key file, and stopped again.
     */
    Map<String, String> identities(String... names) throws Exception {
        List<Node> once = new ArrayList<>();
        for (String name : names) {
            once.add(start(name, Hub.class, Map.of()));
        }
        Map<String, String> ids = new LinkedHashMap<>();
        for (Node node : once) {
            ids.put(node.name, node.peerId());
            node.stop();
        }
        return ids;
    }

    /** Starts a node and waits until its plugin runs. */
    Node start(String name, Class<?> main, Map<String, String> settings, String... args) throws Exception {
        Node node = new Node(name, main, settings, args);
        node.launch();
        nodes.add(node);
        return node;
    }

    @Override
    public void close() {
        synchronized (nodes) {
            nodes.forEach(Node::stop);
        }
    }

    final class Node {
        private final String name;
        private final Class<?> main;
        private final Map<String, String> settings;
        private final String[] args;
        private final List<String> lines = new ArrayList<>();
        private int mark;          // expect looks at the lines from this one on
        private Process process;
        private Thread reader;
        private boolean restarted;
        private String peerId;

        private Node(String name, Class<?> main, Map<String, String> settings, String[] args) {
            this.name = name;
            this.main = main;
            this.settings = settings;
            this.args = args;
        }

        private void launch() throws Exception {
            List<String> command = new ArrayList<>(List.of(
                    Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                    "--add-opens", "java.base/java.lang=ALL-UNNAMED",
                    "--add-opens", "java.base/java.nio=ALL-UNNAMED",
                    "--add-opens", "java.base/sun.nio.ch=ALL-UNNAMED",
                    "-cp", System.getProperty("java.class.path"), main.getName()));
            command.addAll(List.of(args));
            ProcessBuilder builder = new ProcessBuilder(command).redirectErrorStream(true);
            builder.environment().keySet().removeIf(key -> key.startsWith("CQELS_P2P_"));
            builder.environment().put("CQELS_P2P_ENABLED", "true");
            builder.environment().put("CQELS_P2P_KEY_FILE", dir.resolve(name + ".key").toString());
            builder.environment().putAll(settings);
            synchronized (lines) {
                lines.clear();
                mark = 0;
            }
            process = builder.start();
            Process started = process;
            boolean append = restarted;
            reader = new Thread(() -> copyOutput(started, append), name + "-output");
            reader.setDaemon(true);
            reader.start();
            peerId = expect(30, "READY ").substring("READY ".length()).trim();
        }

        /** Copies the node's output to its log; a restarted node goes on in the same log. */
        private void copyOutput(Process from, boolean append) {
            try (BufferedReader in = from.inputReader(StandardCharsets.UTF_8);
                 PrintWriter log = new PrintWriter(Files.newBufferedWriter(dir.resolve(name + ".log"),
                         StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.WRITE,
                         append ? StandardOpenOption.APPEND : StandardOpenOption.TRUNCATE_EXISTING), true)) {
                for (String line; (line = in.readLine()) != null; ) {
                    log.println(line);
                    synchronized (lines) {
                        lines.add(line);
                        lines.notifyAll();
                    }
                }
            } catch (IOException e) {
                // the process has ended
            }
        }

        String peerId() {
            return peerId;
        }

        /** From now on, {@link #expect} looks only at lines this node prints after this call. */
        void mark() {
            synchronized (lines) {
                mark = lines.size();
            }
        }

        /**
         * Waits for a line of this node's output that contains every given text, and returns it. It looks at the
         * lines since the node started, or since the last {@link #mark}.
         */
        String expect(int seconds, String... texts) throws InterruptedException {
            return expect(seconds, "with " + List.of(texts), line -> List.of(texts).stream().allMatch(line::contains));
        }

        /** As {@link #expect(int, String...)}, for a line that passes {@code test}; {@code what} names it. */
        String expect(int seconds, String what, Predicate<String> test) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(seconds);
            synchronized (lines) {
                for (int next = mark; ; ) {
                    boolean ended = !reader.isAlive();   // read before the scan: then the scan saw every line
                    for (; next < lines.size(); next++) {
                        String line = lines.get(next);
                        if (test.test(line)) {
                            return line;
                        }
                    }
                    long left = deadline - System.nanoTime();
                    if (left <= 0 || ended) {
                        throw new IllegalStateException(name + ": no line " + what + " within " + seconds + " s"
                                + (ended ? " (the node has ended)" : "") + "; see " + dir.resolve(name + ".log"));
                    }
                    TimeUnit.NANOSECONDS.timedWait(lines, Math.min(left, TimeUnit.MILLISECONDS.toNanos(200)));
                }
            }
        }

        /** Sends this node one line on its standard input. */
        void say(String line) throws IOException {
            process.outputWriter(StandardCharsets.UTF_8).append(line).append('\n').flush();
        }

        void stop() {
            if (process != null && process.isAlive()) {
                process.destroy();
                try {
                    if (!process.waitFor(10, TimeUnit.SECONDS)) {
                        process.destroyForcibly();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }

        /** Stops the node and starts it again with the same key and settings. */
        void restart() throws Exception {
            stop();
            restarted = true;
            launch();
        }
    }
}
