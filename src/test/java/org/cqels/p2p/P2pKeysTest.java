package org.cqels.p2p;

import io.libp2p.core.crypto.KeyKt;
import io.libp2p.core.crypto.KeyType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The generated key file appears whole or not at all — a write that fails part-way leaves neither
 * the key file nor its temporary file, so the next start generates the key again instead of refusing a truncated one.
 */
class P2pKeysTest {

    @TempDir
    Path dir;

    @Test
    void aFailedFirstWriteLeavesNoKeyFileAndARetryWritesAWholeOne() throws Exception {
        Path file = dir.resolve("node.key");
        IOException ex = assertThrows(IOException.class, () -> P2pKeys.loadOrCreate(file, (ch, bytes) -> {
            ch.write(ByteBuffer.wrap(bytes, 0, bytes.length / 2));
            throw new IOException("disk full");
        }));
        assertEquals("disk full", ex.getMessage());
        assertFalse(Files.exists(file), "no truncated key file");
        try (Stream<Path> left = Files.list(dir)) {
            assertEquals(0, left.count(), "no temporary file left behind");
        }

        P2pKeys.Loaded created = P2pKeys.loadOrCreate(file);
        assertFalse(created.loaded());
        if (FileSystems.getDefault().supportedFileAttributeViews().contains("posix")) {
            assertEquals("rw-------", PosixFilePermissions.toString(Files.getPosixFilePermissions(file)));
        }
        try (Stream<Path> left = Files.list(dir)) {
            assertEquals(1, left.count(), "only the key file");
        }
        P2pKeys.Loaded again = P2pKeys.loadOrCreate(file);
        assertTrue(again.loaded());
        assertArrayEquals(KeyKt.marshalPrivateKey(created.key()), KeyKt.marshalPrivateKey(again.key()));
    }

    @Test
    void aKeyFileCreatedConcurrentlyIsKeptAndLoadedNotReplaced() throws Exception {
        Path file = dir.resolve("node.key");
        byte[] theirs = KeyKt.marshalPrivateKey(KeyKt.generateKeyPair(KeyType.ED25519).getFirst());
        // another process publishes its key between our existence check and our publish
        P2pKeys.Loaded ours = P2pKeys.loadOrCreate(file, (ch, bytes) -> {
            Files.write(file, theirs);
            ch.write(ByteBuffer.wrap(bytes));
        });
        assertTrue(ours.loaded(), "the key on disk is loaded, not the one generated");
        assertArrayEquals(theirs, KeyKt.marshalPrivateKey(ours.key()));
        assertArrayEquals(theirs, Files.readAllBytes(file), "the other process's key is not replaced");
        try (Stream<Path> left = Files.list(dir)) {
            assertEquals(1, left.count(), "only the key file");
        }
    }

    @Test
    void staleTemporaryKeyFilesAreRemovedAndOneInFlightIsKept() throws Exception {
        Path stale = Files.write(dir.resolve(P2pKeys.TEMP_PREFIX + "1" + P2pKeys.TEMP_SUFFIX), new byte[] {1, 2});
        Files.setLastModifiedTime(stale, FileTime.fromMillis(System.currentTimeMillis() - 2 * P2pKeys.STALE_TEMP_MS));
        Path inFlight = Files.write(dir.resolve(P2pKeys.TEMP_PREFIX + "2" + P2pKeys.TEMP_SUFFIX), new byte[] {3});
        P2pKeys.loadOrCreate(dir.resolve("node.key"));
        assertFalse(Files.exists(stale), "a crash's leftover is removed");
        assertTrue(Files.exists(inFlight), "a concurrent start's temporary file is left alone");
        Files.delete(inFlight);
        Files.write(stale, new byte[] {1});   // also when the key file already exists
        Files.setLastModifiedTime(stale, FileTime.fromMillis(System.currentTimeMillis() - 2 * P2pKeys.STALE_TEMP_MS));
        assertTrue(P2pKeys.loadOrCreate(dir.resolve("node.key")).loaded());
        assertFalse(Files.exists(stale));
    }
}
