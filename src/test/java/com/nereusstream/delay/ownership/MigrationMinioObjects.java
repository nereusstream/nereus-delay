package com.nereusstream.delay.ownership;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CheckpointResource;
import com.nereusstream.delay.protocol.TargetMigrationPlan;
import com.nereusstream.delay.store.CheckpointManifest;
import com.nereusstream.delay.store.LegacyMigrationBundle;
import com.nereusstream.delay.store.S3CompatibleCheckpointObjectStoreAdapter;
import com.nereusstream.delay.store.TargetCheckpointRootVerifier;
import java.nio.charset.StandardCharsets;

/** Real conditional PUT and separate versioned GET, with a local accounting hold for the isolated bucket. */
public final class MigrationMinioObjects
        implements LegacyMigrationBundle.ImmutableObjects, TargetMigrationCheckpointArtifacts.Protection {
    private final byte[] migrationId;
    private final CheckpointManifest legacy;
    private final LegacyMigrationBundle.Limits limits;
    private final S3CompatibleCheckpointObjectStoreAdapter writer;
    private final S3CompatibleCheckpointObjectStoreAdapter reader;
    private final Runnable hold;
    private long bytesLeft;
    private int objectsLeft;
    private String protectedName;
    private byte[] protectedDigest;

    public MigrationMinioObjects(
            byte[] migrationId,
            CheckpointManifest legacy,
            LegacyMigrationBundle.Limits limits,
            S3CompatibleCheckpointObjectStoreAdapter writer,
            S3CompatibleCheckpointObjectStoreAdapter reader,
            Runnable hold) {
        this.migrationId = migrationId;
        this.legacy = legacy;
        this.limits = limits;
        this.writer = writer;
        this.reader = reader;
        this.hold = hold;
    }

    @Override
    public void requireLocalCurrent() {
        hold.run();
    }

    @Override
    public void requireReserved(long bytes, int count) {
        reserveBundle(bytes, count);
    }

    @Override
    public void reserveBundle(long bytes, int count) {
        requireLocalCurrent();
        assertTrue(count > 0 && count <= limits.maxChunks());
        assertTrue(bytes > 0 && bytes <= limits.maxRetainedBytes());
        objectsLeft = count;
        bytesLeft = bytes;
    }

    @Override
    public void requireWrite(byte[] lineage, byte[] checkpoint, String name, long bytes, byte[] digest) {
        requireLocalCurrent();
        assertArrayEquals(legacy.recoveryLineageId(), lineage);
        assertArrayEquals(legacy.checkpointId(), checkpoint);
        assertTrue(objectsLeft > 0 && bytes > 0 && bytes <= bytesLeft && bytes <= limits.maxChunkBytes());
        objectsLeft--;
        bytesLeft -= bytes;
        protectedName = name;
        protectedDigest = digest;
    }

    @Override
    public CheckpointResource put(LegacyMigrationBundle.Section section, int chunk, boolean manifest, byte[] bytes) {
        return publish(section, null, chunk, manifest, bytes);
    }

    @Override
    public CheckpointResource putPrefix(
            LegacyMigrationBundle.Prefix prefix, int chunk, boolean manifest, byte[] bytes) {
        return publish(LegacyMigrationBundle.Section.CUSTODY, prefix, chunk, manifest, bytes);
    }

    private CheckpointResource publish(
            LegacyMigrationBundle.Section section,
            LegacyMigrationBundle.Prefix prefix,
            int chunk,
            boolean manifest,
            byte[] bytes) {
        return TargetMigrationCheckpointArtifacts.putCompanion(
                migrationId,
                legacy,
                limits.maxChunkBytes(),
                this,
                (lineage, checkpoint, name, contents, maximum) -> {
                    assertEquals(protectedName, name);
                    assertArrayEquals(protectedDigest, Bytes.sha256(contents));
                    final var object = writer.putMigrationObject(lineage, checkpoint, name, contents, maximum);
                    assertTrue(new String(object.objectKey(), StandardCharsets.UTF_8).endsWith("/migration/" + name));
                    if (prefix == null) {
                        assertEquals(
                                Bytes.hex(migrationId) + "/bundle/"
                                        + section.name().toLowerCase(java.util.Locale.ROOT)
                                        + (manifest ? "/manifest-" : "/chunk-") + chunk + ".pb",
                                name);
                    }
                    final String version = new String(object.immutableVersion(), StandardCharsets.UTF_8);
                    assertFalse(version.startsWith("sha256-"));
                    System.out.println("MinIO immutable migration PUT " + name + " version=" + version);
                    protectedName = null;
                    return object;
                },
                section,
                prefix,
                chunk,
                manifest,
                bytes);
    }

    @Override
    public void requireRead(CheckpointResource exact, long maximumBytes) {
        requireLocalCurrent();
        assertTrue(exact.manifestLength() <= maximumBytes && maximumBytes <= limits.maxChunkBytes());
        assertArrayEquals(legacy.recoveryLineageId(), exact.recoveryLineageId());
        assertArrayEquals(legacy.checkpointId(), exact.checkpointId());
    }

    @Override
    public byte[] readExact(CheckpointResource object, int maximumBytes) {
        requireRead(object, maximumBytes);
        return reader.readMigrationObject(object, maximumBytes);
    }

    @Override
    public void reservePrepared(TargetMigrationPlan plan, long bytes, int count) {
        throw new AssertionError("prepared image is local");
    }

    @Override
    public void requirePreparedImage(TargetMigrationPlan plan, TargetCheckpointRootVerifier.LedgerProof proof) {
        throw new AssertionError("prepared image is local");
    }
}
