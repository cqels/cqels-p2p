package org.cqels.p2p;

import io.libp2p.core.crypto.KeyKt;
import io.libp2p.core.crypto.KeyType;
import io.libp2p.core.crypto.PrivKey;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.DirectoryStream;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileSystemException;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Collections;
import java.util.Set;

/**
 * The node identity under {@code CQELS_P2P_KEY_FILE}: the libp2p-marshalled ed25519 private key
 * ({@code KeyKt.marshalPrivateKey}), loaded if the file exists, otherwise generated and written owner-only
 * (0600 where the file system is POSIX). Without the variable the host keeps generating a key per start.
 */
final class P2pKeys {

    /** @param loaded {@code true} if read from an existing file, {@code false} if generated and written */
    record Loaded(PrivKey key, boolean loaded) {
    }

    private static final Logger logger = LoggerFactory.getLogger(P2pKeys.class);
    /** A marshalled ed25519 key is 68 bytes; anything far larger is not one (read bound). */
    private static final long MAX_KEY_FILE_BYTES = 4_096;
    private static final boolean POSIX = FileSystems.getDefault().supportedFileAttributeViews().contains("posix");
    static final String TEMP_PREFIX = ".cqels-p2p-key";
    static final String TEMP_SUFFIX = ".tmp";
    /** A temporary key file older than this is a crash's leftover, not a concurrent start's write in flight. */
    static final long STALE_TEMP_MS = 60_000;

    private P2pKeys() {
    }

    /**
     * @throws IOException              if the file cannot be read or created (a start without the configured
     *                                  identity is refused rather than silently ephemeral)
     * @throws IllegalArgumentException if the file does not hold an ed25519 key
     */
    static Loaded loadOrCreate(Path file) throws IOException {
        return loadOrCreate(file, (ch, bytes) -> {
            ByteBuffer buf = ByteBuffer.wrap(bytes);
            while (buf.hasRemaining()) {
                ch.write(buf);
            }
        });
    }

    /** Writes the marshalled key into the (temporary) file's channel; a test seam for a failing write. */
    interface KeyWriter {
        void write(FileChannel ch, byte[] bytes) throws IOException;
    }

    static Loaded loadOrCreate(Path file, KeyWriter writer) throws IOException {
        Path dir = file.toAbsolutePath().getParent();
        if (Files.isDirectory(dir)) {
            removeStaleTemps(dir);
        }
        if (Files.exists(file)) {
            return new Loaded(load(file), true);
        }
        PrivKey key = KeyKt.generateKeyPair(KeyType.ED25519).getFirst();
        byte[] bytes = KeyKt.marshalPrivateKey(key);
        Files.createDirectories(dir);
        // written whole and synced under a temporary name, then published: an interrupted first write never leaves
        // an empty or truncated key file that every later start would refuse
        Path tmp = POSIX
                ? Files.createTempFile(dir, TEMP_PREFIX, TEMP_SUFFIX,
                        PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")))
                : Files.createTempFile(dir, TEMP_PREFIX, TEMP_SUFFIX);
        boolean lost;
        try {
            try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.WRITE)) {
                writer.write(ch, bytes);
                ch.force(true);
            }
            lost = !publish(tmp, file);
        } catch (IOException | RuntimeException e) {
            try {
                Files.deleteIfExists(tmp);
            } catch (IOException cleanup) {
                e.addSuppressed(cleanup);
            }
            throw e;
        }
        try {
            Files.deleteIfExists(tmp);   // the published name is a second link to it (or it was renamed)
        } catch (IOException e) {
            logger.warn("cqels-p2p could not remove temporary key file {}", tmp, e);
        }
        if (lost) {
            return new Loaded(load(file), true);   // another process created it first: run with the key on disk
        }
        try (FileChannel d = FileChannel.open(dir, StandardOpenOption.READ)) {
            d.force(true);   // the new name itself survives a crash
        } catch (IOException e) {
            // a directory cannot be opened for sync on every platform (Windows): the key is written either way
        }
        return new Loaded(key, false);
    }

    /**
     * Publish {@code tmp} as {@code file} unless {@code file} exists: a hard link fails on an existing name, so two
     * processes creating the key at once never replace each other's (a rename would). Only where the file system
     * has no hard links does it fall back to an atomic rename, which may replace a key created concurrently.
     *
     * @return {@code false} if {@code file} already existed (nothing published)
     */
    private static boolean publish(Path tmp, Path file) throws IOException {
        try {
            Files.createLink(file, tmp);
            return true;
        } catch (FileAlreadyExistsException e) {
            return false;
        } catch (UnsupportedOperationException | FileSystemException e) {
            if (Files.exists(file)) {
                return false;
            }
            Files.move(tmp, file, StandardCopyOption.ATOMIC_MOVE);
            return true;
        }
    }

    /**
     * Best effort: delete temporary key files a crashed start left behind (owner-only, but they may hold partial
     * key bytes). Only those older than {@link #STALE_TEMP_MS}, so a concurrent start's file in flight is kept.
     */
    private static void removeStaleTemps(Path dir) {
        long cutoff = System.currentTimeMillis() - STALE_TEMP_MS;
        try (DirectoryStream<Path> temps = Files.newDirectoryStream(dir, TEMP_PREFIX + "*" + TEMP_SUFFIX)) {
            for (Path t : temps) {
                try {
                    if (Files.getLastModifiedTime(t).toMillis() < cutoff) {
                        Files.deleteIfExists(t);
                    }
                } catch (IOException e) {
                    logger.warn("cqels-p2p could not remove stale temporary key file {}", t, e);
                }
            }
        } catch (IOException e) {
            logger.warn("cqels-p2p could not list {} for stale temporary key files", dir, e);
        }
    }

    private static PrivKey load(Path file) throws IOException {
        if (Files.size(file) > MAX_KEY_FILE_BYTES) {
            throw new IllegalArgumentException(P2pConfig.ENV_KEY_FILE + " is larger than " + MAX_KEY_FILE_BYTES
                    + " bytes, not a key: " + file);
        }
        if (POSIX && !Collections.disjoint(Files.getPosixFilePermissions(file), Set.of(PosixFilePermission.GROUP_READ,
                PosixFilePermission.OTHERS_READ))) {
            logger.warn("cqels-p2p key file {} is readable by group or others — restrict it to 0600", file);
        }
        PrivKey key;
        try {
            key = KeyKt.unmarshalPrivateKey(Files.readAllBytes(file));
        } catch (Exception e) {   // protobuf's InvalidProtocolBufferException escapes the Kotlin signature
            throw new IllegalArgumentException(P2pConfig.ENV_KEY_FILE + " does not hold a libp2p private key: "
                    + file, e);
        }
        if (key.getKeyType() != crypto.pb.Crypto.KeyType.Ed25519) {
            throw new IllegalArgumentException(P2pConfig.ENV_KEY_FILE + " holds a " + key.getKeyType()
                    + " key, not ed25519: " + file);
        }
        return key;
    }
}
