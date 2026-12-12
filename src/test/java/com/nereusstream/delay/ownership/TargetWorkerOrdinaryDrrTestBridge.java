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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;

/** Binds the package-local DRR selection entry to one real Store without constructing a Host. */
public final class TargetWorkerOrdinaryDrrTestBridge {
    private TargetWorkerOrdinaryDrrTestBridge() {}

    /** Reads both actual Store cuts, including the cut of a Shard with no registered queue yet. */
    public static TargetWorkerTargetInventory.Target sharedTarget(
            Map<ShardId, TargetQueueSnapshotReader> queues,
            TargetStoreBackend.ReadAuthority authority,
            Supplier<BoundedReadBudget> budgets) {
        final var sources = new ArrayList<TargetWorkerTargetInventory.ShardSource>();
        queues.forEach((shard, reader) -> sources.add(new TargetWorkerTargetInventory.ShardSource() {
            @Override
            public ShardId shardId() {
                return shard;
            }

            @Override
            public TargetQueueSnapshotReader.Page scan(BoundedReadBudget budget, TargetPartitionId after, int count) {
                return reader.scan(budget, after, count, authority);
            }

            @Override
            public TargetQueueSnapshotReader.Cut readCut(BoundedReadBudget budget) {
                return reader.readCut(budget, authority);
            }
        }));
        final var result = TargetWorkerTargetInventory.rebuild(
                sources,
                new TargetWorkerTargetInventory.Limits(2, 1, 1, 2, 16, 1 << 20, 30_000_000_000L),
                budgets,
                () -> true);
        assertEquals(TargetWorkerTargetInventory.Stop.COMPLETE, result.stop());
        assertEquals(queues.keySet(), result.snapshot().cuts().keySet());
        assertEquals(1, result.snapshot().targets().size());
        return result.snapshot().targets().getFirst();
    }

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
