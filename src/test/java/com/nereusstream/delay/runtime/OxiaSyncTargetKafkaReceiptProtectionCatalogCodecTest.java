package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.bytes;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CanonicalProtobuf;
import com.nereusstream.delay.protocol.TargetRecoveryProofRef;
import org.junit.jupiter.api.Test;

class OxiaSyncTargetKafkaReceiptProtectionCatalogCodecTest {
    @Test
    void boundsRepeatedRootFieldsBeforeDecodingEntries() {
        final var limits = new OxiaSyncTargetKafkaReceiptProtectionCatalog.Limits(
                4 << 20, 8, 2, 1, 1, Bytes.sha256(Bytes.utf8("receipt capacity fixture")));
        final var entriesAtLimit = CanonicalProtobuf.message(out -> {
            for (int header = 1; header <= 7; header++) {
                CanonicalProtobuf.uint32(out, header, 1);
            }
            CanonicalProtobuf.bytes(out, 8, new byte[0]);
            for (int i = 0; i < 2; i++) {
                CanonicalProtobuf.bytes(out, 9, new byte[0]);
            }
            for (int i = 0; i < 2; i++) {
                CanonicalProtobuf.bytes(out, 11, new byte[0]);
            }
            CanonicalProtobuf.uint32(out, 12, 2);
            for (int i = 0; i < 2; i++) {
                CanonicalProtobuf.bytes(out, 13, new byte[0]);
            }
            CanonicalProtobuf.bytes(out, 14, new byte[0]);
        });
        assertEquals(
                16,
                OxiaSyncTargetKafkaReceiptProtectionCatalog.readRootFields(entriesAtLimit, limits)
                        .size());
        final var overLimit = Bytes.concat(
                entriesAtLimit, CanonicalProtobuf.message(out -> CanonicalProtobuf.bytes(out, 14, new byte[0])));
        final var denied = assertThrows(
                IllegalArgumentException.class,
                () -> OxiaSyncTargetKafkaReceiptProtectionCatalog.readRootFields(overLimit, limits));
        assertEquals("receipt capacity root exceeds its field bound", denied.getMessage());
    }

    @Test
    void recoveryIntentReadsCanonicalPreparedUsesWithinThePersistedBound() throws Exception {
        final var owner = new TargetProtocolStoreTestFixture().template.allocation();
        final var reference = new TargetRecoveryProofRef(
                "test/recovery-proof", bytes(32, 1), bytes(32, 2), 123, bytes(32, 3), bytes(32, 4), bytes(32, 5));
        final byte[] id = Bytes.sha256(
                Bytes.utf8("nereus-delay-target-recovery-publication\0"),
                reference.mappingId(),
                reference.evidenceId());
        final byte[] first = preparedUse(1, 17, 100);
        final byte[] second = preparedUse(2, 18, 200);
        final byte[] header = CanonicalProtobuf.message(out -> {
            CanonicalProtobuf.uint32(out, 1, 1);
            CanonicalProtobuf.bytes(out, 2, id);
            CanonicalProtobuf.bytes(out, 3, reference.canonicalBytes());
            CanonicalProtobuf.bytes(out, 4, owner.canonicalBytes());
            CanonicalProtobuf.uint32(out, 5, 3); // POSSIBLY_SOURCE
        });
        final byte[] both = recoveryIntent(header, first, second);
        assertArrayEquals(
                both,
                OxiaSyncTargetKafkaReceiptProtectionCatalog.RecoveryIntent.decode(both, 2)
                        .encode());
        final var denied = assertThrows(
                IllegalArgumentException.class,
                () -> OxiaSyncTargetKafkaReceiptProtectionCatalog.RecoveryIntent.decode(both, 1));
        assertEquals("recovery proof intent exceeds its field bound", denied.getMessage());
        assertThrows(
                IllegalArgumentException.class,
                () -> OxiaSyncTargetKafkaReceiptProtectionCatalog.RecoveryIntent.decode(
                        recoveryIntent(header, first, first), 2));
        assertThrows(
                IllegalArgumentException.class,
                () -> OxiaSyncTargetKafkaReceiptProtectionCatalog.RecoveryIntent.decode(
                        recoveryIntent(header, second, first), 2));
        final byte[] singularRepeated = Bytes.concat(
                recoveryIntent(header, first),
                CanonicalProtobuf.message(out -> CanonicalProtobuf.bytes(out, 7, new byte[0])));
        assertThrows(
                IllegalArgumentException.class,
                () -> OxiaSyncTargetKafkaReceiptProtectionCatalog.RecoveryIntent.decode(singularRepeated, 2));
    }

    private static byte[] preparedUse(int id, int hash, long retryUntil) {
        return CanonicalProtobuf.message(out -> {
            CanonicalProtobuf.bytes(out, 1, bytes(32, id));
            CanonicalProtobuf.bytes(out, 2, bytes(32, hash));
            CanonicalProtobuf.int64(out, 3, retryUntil);
        });
    }

    private static byte[] recoveryIntent(byte[] header, byte[]... uses) {
        return Bytes.concat(header, CanonicalProtobuf.message(out -> {
            for (byte[] use : uses) {
                CanonicalProtobuf.bytes(out, 6, use);
            }
            CanonicalProtobuf.bytes(out, 7, new byte[0]);
        }));
    }
}
