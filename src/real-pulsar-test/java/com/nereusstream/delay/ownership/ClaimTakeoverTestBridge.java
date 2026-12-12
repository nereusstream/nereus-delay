package com.nereusstream.delay.ownership;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.adapter.PulsarAttemptJournal;
import com.nereusstream.delay.protocol.OwnerIdentity;
import com.nereusstream.delay.runtime.TargetStoreBootstrap;
import com.nereusstream.delay.store.BoundedReadBudget;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.TargetCheckpointRootVerifier;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/** The real takeover turns under an already active successor. No Worker or Source writer is constructed. */
public final class ClaimTakeoverTestBridge {
    private ClaimTakeoverTestBridge() {}

    public static TargetStoreBootstrap.Reopened revoke(
            ShardStore store,
            TargetStoreBootstrap.Reopened audited,
            SourceAssignment assignment,
            OwnerIdentity identity,
            OwnerLease lease,
            OxiaOwnerLeaseStore leases,
            PulsarAttemptJournal journal,
            Runnable protection,
            Runnable localProtection,
            Runnable journalProtection,
            Supplier<BoundedReadBudget> reads,
            TargetCheckpointRootVerifier.LedgerAuditLimits ledger) {
        final long sequence = store.latestSequenceNumber();
        final long writes = store.operationStatistics().nativeWriteCalls();
        final var limits = new TargetSourceApplyRuntime.Limits(8192, 32L << 20, 60_000_000_000L, 16, 1);
        final var unprotected = new TargetClaimTakeoverCoordinator(
                store,
                audited,
                assignment,
                identity,
                lease,
                leases,
                protection,
                null,
                journal,
                journalProtection,
                null,
                reads,
                ledger,
                limits,
                System::currentTimeMillis);
        assertEquals(
                "takeover revoke lacks the original local Source protection",
                assertThrows(IllegalStateException.class, unprotected::runTurn).getMessage());
        assertThrows(IllegalStateException.class, unprotected::completedRoot);
        assertEquals(sequence, store.latestSequenceNumber());
        final var limited = new AtomicBoolean();
        final var shortRead = new BoundedReadBudget(6, 32L << 20, 60_000_000_000L, System::nanoTime);
        final var checkedUnderLock = new AtomicBoolean();
        final var takeover = new TargetClaimTakeoverCoordinator(
                store,
                audited,
                assignment,
                identity,
                lease,
                leases,
                protection,
                () -> {
                    localProtection.run();
                    if (Thread.holdsLock(store)) {
                        checkedUnderLock.set(true);
                    }
                },
                journal,
                journalProtection,
                null,
                () -> limited.get() ? shortRead : reads.get(),
                ledger,
                limits,
                System::currentTimeMillis);
        limited.set(true);
        assertFalse(takeover.runTurn());
        assertEquals(BoundedReadBudget.Exhaustion.RECORDS, shortRead.exhaustion());
        assertThrows(IllegalStateException.class, takeover::completedRoot);
        assertEquals(sequence, store.latestSequenceNumber());
        assertEquals(writes, store.operationStatistics().nativeWriteCalls());
        limited.set(false);
        checkedUnderLock.set(false);
        assertFalse(takeover.runTurn());
        assertTrue(checkedUnderLock.get());
        assertThrows(IllegalStateException.class, takeover::completedRoot);
        assertEquals(writes + 1, store.operationStatistics().nativeWriteCalls());
        final long revoked = store.latestSequenceNumber();
        assertTrue(revoked > sequence);
        assertTrue(takeover.runTurn());
        final var completed = takeover.completedRoot();
        assertTrue(takeover.runTurn());
        assertSame(completed, takeover.completedRoot());
        assertEquals(revoked, store.latestSequenceNumber());
        assertEquals(writes + 1, store.operationStatistics().nativeWriteCalls());
        return completed;
    }
}
