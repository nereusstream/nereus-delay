package com.nereusstream.delay.transport;

import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.PulsarSourcePosition;
import com.nereusstream.delay.protocol.SourcePosition;

/** Constant-space comparison of two guarded deliveries. A digest alone grants no replay or ACK authority. */
final class PulsarRecoveryPrefix {
    private final PulsarSourcePosition through;
    private final long count;
    private final byte[] digest;

    private PulsarRecoveryPrefix(PulsarSourcePosition through, long count, byte[] digest) {
        this.through = through;
        this.count = count;
        this.digest = digest;
    }

    static PulsarRecoveryPrefix start(PulsarSourcePosition positioned) {
        return new PulsarRecoveryPrefix(
                positioned, 0, Bytes.sha256(Bytes.utf8("P1-Recovery-Prefix-v1"), positioned.canonicalBytes()));
    }

    PulsarRecoveryPrefix append(PulsarSourcePosition position, int wireLength, byte[] frameHash) {
        Bytes.requireLength(frameHash, 32, "complete Source frame digest");
        if (wireLength < 1 || !through.sameSourceIdentity(position) || position.compareTo(through) <= 0) {
            throw new IllegalStateException("P1 recovery prefix changed Source or delivery order");
        }
        if (through.ledgerId() == position.ledgerId() && through.entryId() == position.entryId()) {
            if (through.batchSize() != position.batchSize()
                    || through.entryKind() != position.entryKind()
                    || through.brokerEntryTimestampEpochMs() != position.brokerEntryTimestampEpochMs()
                    || through.normalizedBatchIndex() + 1 != position.normalizedBatchIndex()) {
                throw new IllegalStateException("P1 recovery prefix skipped or changed a batch member");
            }
        } else if (through.normalizedBatchIndex() != through.batchSize() - 1 || position.normalizedBatchIndex() != 0) {
            throw new IllegalStateException("P1 recovery prefix crossed an incomplete physical entry");
        }
        return new PulsarRecoveryPrefix(
                position,
                Math.incrementExact(count),
                Bytes.sha256(digest, position.canonicalBytes(), Bytes.u32be(wireLength), frameHash));
    }

    void requireComplete(SourcePosition applied) {
        if (!Bytes.constantTimeEquals(through.canonicalBytes(), applied.canonicalBytes())
                || count > 0 && through.normalizedBatchIndex() != through.batchSize() - 1) {
            throw new IllegalStateException("P1 recovered prefix is not the complete durable Source cut");
        }
    }

    boolean matchesThrough(PulsarRecoveryPrefix actual) {
        if (through.sameSourceIdentity(actual.through)) {
            final int order = actual.through.compareTo(through);
            if (order < 0 && actual.count < count) {
                return false;
            }
            if (order == 0 && actual.count == count && Bytes.constantTimeEquals(actual.digest, digest)) {
                return true;
            }
        }
        throw new IllegalStateException("P1 delivery differs from the consumed guarded recovery prefix");
    }
}
