package com.nereusstream.delay.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CanonicalProtobuf;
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
}
