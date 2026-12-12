package com.nereusstream.delay.ownership;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.protocol.ShardId;
import com.nereusstream.delay.protocol.TargetHeadRef;
import com.nereusstream.delay.protocol.TargetPartitionId;
import com.nereusstream.delay.runtime.TargetClaimRecord;
import com.nereusstream.delay.runtime.TargetHeadCostProbe;
import com.nereusstream.delay.runtime.TargetQueueSnapshotReader;
import com.nereusstream.delay.scheduler.SchedulerBudget;
import com.nereusstream.delay.store.BoundedReadBudget;
import com.nereusstream.delay.store.TargetStoreBackend;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;

/** Binds the package-local DRR selection entry to one real Store without constructing a Host. */
public final class TargetWorkerOrdinaryDrrTestBridge {
    private TargetWorkerOrdinaryDrrTestBridge() {}

    public static Supplier<TargetWorkerOrdinaryDrr.Turn<TargetClaimRecord>> claimTurns(
            final ShardId shard,
            final TargetQueueSnapshotReader queues,
            final TargetHeadCostProbe costs,
            final TargetStoreBackend.ReadAuthority authority,
            final Supplier<BoundedReadBudget> budgets,
            final long now,
            final TargetWorkerOrdinaryDrr.Limits limits,
            final SchedulerBudget turnBudget,
            final Function<TargetHeadCostProbe.Cost, Supplier<TargetClaimRecord>> select) {
        return eligibleClaimTurns(
                shard,
                queues,
                costs,
                authority,
                budgets,
                now,
                limits,
                turnBudget,
                cost -> Optional.of(select.apply(cost)));
    }

    public static Supplier<TargetWorkerOrdinaryDrr.Turn<TargetClaimRecord>> eligibleClaimTurns(
            final ShardId shard,
            final TargetQueueSnapshotReader queues,
            final TargetHeadCostProbe costs,
            final TargetStoreBackend.ReadAuthority authority,
            final Supplier<BoundedReadBudget> budgets,
            final long now,
            final TargetWorkerOrdinaryDrr.Limits limits,
            final SchedulerBudget turnBudget,
            final Function<TargetHeadCostProbe.Cost, Optional<Supplier<TargetClaimRecord>>> select) {
        final var page = queues.scan(budgets.get(), null, 2, authority);
        assertTrue(page.complete());
        assertEquals(1, page.entries().size());
        final var entry = page.entries().getFirst();
        final var view = new TargetWorkerTargetInventory.Snapshot(
                List.of(new TargetWorkerTargetInventory.Target(
                        entry.physical(), List.of(new TargetWorkerTargetInventory.Source(shard, entry)))),
                Map.of(shard, page.cut()));
        final var reads = new TargetWorkerOrdinaryDrr.Reads() {
            @Override
            public boolean membershipCurrent() {
                return true; // The single Store is owned by the test for both turns.
            }

            @Override
            public boolean cutsCurrent(final Map<ShardId, TargetQueueSnapshotReader.Cut> expected) {
                return expected.equals(Map.of(shard, queues.readCut(budgets.get(), authority)));
            }

            @Override
            public Optional<TargetQueueSnapshotReader.Entry> refresh(
                    final ShardId source, final TargetPartitionId target) {
                assertEquals(shard, source);
                return queues.readTarget(budgets.get(), target, authority);
            }

            @Override
            public TargetHeadCostProbe.Cost probe(final ShardId source, final TargetHeadRef head) {
                assertEquals(shard, source);
                return costs.probe(budgets.get(), head, authority);
            }
        };
        final var drr = new TargetWorkerOrdinaryDrr(view, limits, reads, System::nanoTime, true);
        final TargetWorkerOrdinaryDrr.Selector<TargetClaimRecord> selector = (source, cost) -> {
            assertEquals(shard, source);
            return select.apply(cost).map(action -> action::get);
        };
        final var frozen = drr.freezeFirstPass(now, turnBudget, selector);
        assertEquals(TargetWorkerOrdinaryDrr.FreezeStop.READY, frozen.stop());
        assertEquals(1, frozen.eligibleTargets());
        return () -> drr.runOrdinary(now, turnBudget, selector);
    }
}
