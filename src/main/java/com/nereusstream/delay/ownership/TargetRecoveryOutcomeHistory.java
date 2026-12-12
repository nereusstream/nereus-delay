package com.nereusstream.delay.ownership;

import com.nereusstream.delay.ownership.TargetSourceRecoveryInputs.OriginalAdmission;
import com.nereusstream.delay.ownership.TargetSourceRecoveryInputs.OriginalOutcome;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.OwnerIdentity;
import com.nereusstream.delay.protocol.SourcePosition;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.runtime.TargetResultRecord;
import com.nereusstream.delay.runtime.TargetStoreBootstrap;
import com.nereusstream.delay.store.BoundedReadBudget;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.TargetCheckpointOutcomeAuthority;
import com.nereusstream.delay.store.TargetCheckpointSemanticSnapshot;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.TreeMap;

/** Bounded acquisitions on the original startup flights. No live history reader enters an audit. */
final class TargetRecoveryOutcomeHistory {
    private final ShardStore store;
    private final SourceAssignment assignment;
    private final OwnerLease owner;
    private final byte[] lineage;
    private final TargetSourceRecoveryInputs.OutcomeHistory history;
    private final long reservation;
    private final TargetCheckpointAdmissionInputs.Limits admissions;
    private final TargetCheckpointOutcomeInputs.Limits outcomes;
    private final TargetCheckpointSemanticSnapshot.Limits semantics;
    private final int maximumFrameBytes;
    private final Runnable current;
    private long retained;
    private volatile TargetStoreBootstrap.RecoveryHistory loaded;

    TargetRecoveryOutcomeHistory(
            ShardStore store,
            SourceAssignment assignment,
            OwnerLease owner,
            OwnerIdentity identity,
            byte[] lineage,
            TargetSourceRecoveryInputs.OutcomeHistory history,
            long heldBytes,
            int maximumFrameBytes,
            TargetCheckpointAdmissionInputs.Limits admissions,
            TargetCheckpointOutcomeInputs.Limits outcomes,
            TargetCheckpointSemanticSnapshot.Limits semantics,
            Runnable current) {
        this.store = store;
        this.assignment = assignment;
        this.owner = owner;
        this.lineage = lineage.clone();
        this.history = history;
        this.reservation = history.reservedBytes();
        this.maximumFrameBytes = maximumFrameBytes;
        this.admissions = admissions;
        this.outcomes = outcomes;
        this.semantics = semantics;
        this.current = () -> {
            requireHeld(history);
            current.run();
        };
        if (!store.shardId().equals(assignment.shardId())
                || !store.shardId().equals(owner.shardId())
                || !owner.matchesTargetPublishOwner(identity)
                || owner.sourceAssignmentEpoch() != assignment.assignmentEpoch()
                || !Arrays.equals(owner.sourceAssignmentId(), assignment.assignmentId())
                || reservation <= 0
                || reservation == Long.MAX_VALUE
                || reservation > heldBytes) {
            throw new IllegalArgumentException("recovery history lacks its assigned Owner or reserved input bytes");
        }
    }

    void requireHeld(TargetSourceRecoveryInputs.OutcomeHistory actual) {
        if (actual != history || history.reservedBytes() != reservation) {
            throw new IllegalStateException("recovery history changed its original hold or reservation");
        }
    }

    /** Called only before exposing the opening and while replay is paused, never from a Native planner. */
    void load(SourcePosition source, long sequence, BoundedReadBudget budget, Runnable guard) {
        final var previous = loaded;
        final Runnable protectedRead = () -> {
            guard.run();
            current.run();
            if (!budget.beforeTimedWork()) {
                throw budget.incomplete();
            }
        };
        protectedRead.run();
        assignment.activationBarrier().validatePosition(source);
        if (previous != null) {
            if (sequence == previous.sequence()
                    && Arrays.equals(previous.source().canonicalBytes(), source.canonicalBytes())) {
                return;
            }
            if (!source.sameSourceIdentity(previous.source())
                    || source.compareTo(previous.source()) <= 0
                    || Long.compareUnsigned(sequence, previous.sequence()) <= 0) {
                throw new IllegalStateException("recovery history crossed its original Source cut");
            }
        }
        final long remaining = reservation - retained;
        if (remaining <= 0) {
            throw new IllegalStateException("no retained history bytes remain for the replayed cut");
        }
        if (!budget.beforeRead()) {
            throw budget.incomplete();
        }
        final var request = new TargetSourceRecoveryInputs.HistoryRequest(
                source,
                sequence,
                remaining,
                budget.maxRecords() - budget.actualRecords(),
                budget.maxBytes() - budget.chargedBytes(),
                maximumFrameBytes,
                admissions,
                outcomes,
                semantics);
        final var cut =
                Objects.requireNonNull(history.load(request, protectedRead), "missing protected recovery history");
        protectedRead.run();
        if (!Arrays.equals(cut.source().canonicalBytes(), source.canonicalBytes())
                || cut.sequence() != sequence
                || cut.retainedBytes() < 0
                || cut.retainedBytes() > remaining) {
            throw new IllegalStateException("recovery history differs from its requested cut or remaining reservation");
        }
        final var frozen = freeze(cut, budget);
        protectedRead.run();
        retained = Math.addExact(retained, cut.retainedBytes());
        loaded = new TargetStoreBootstrap.RecoveryHistory(source, sequence, lineage, frozen, current);
    }

    private TargetCheckpointOutcomeAuthority.Originals freeze(
            TargetSourceRecoveryInputs.OutcomeCut cut, BoundedReadBudget budget) {
        requireCounts(cut.admissions(), cut.outcomes());
        final var admitted = List.copyOf(cut.admissions());
        final var results = List.copyOf(cut.outcomes());
        requireCounts(admitted, results);
        final var byAdmission = new TreeMap<String, OriginalAdmission>();
        final var byOutcome = new TreeMap<String, OriginalOutcome>();
        long bytes = 0;
        long admissionBytes = 0;
        long outcomeBytes = 0;
        for (final var held : admitted) {
            final var input = held.original();
            final var size = charge(input.image(), input.source(), budget);
            admissionBytes = Math.addExact(admissionBytes, size);
            bytes = Math.addExact(bytes, input.canonicalBytes().length);
            if (admissionBytes > admissions.maximumFrameBytes()
                    || admissionBytes > semantics.maximumAdmissionFrameBytes()
                    || held.authority() == null
                    || byAdmission.put(id(input.image()), held) != null) {
                throw new IllegalStateException("incomplete, duplicate or oversized recovery Admission");
            }
        }
        for (final var held : results) {
            final var input = held.original();
            final var size = charge(input.image(), input.source(), budget);
            outcomeBytes = Math.addExact(outcomeBytes, size);
            bytes = Math.addExact(bytes, input.canonicalBytes().length);
            if (outcomeBytes > outcomes.maximumFrameBytes() || byOutcome.put(id(input.image()), held) != null) {
                throw new IllegalStateException("duplicate or oversized recovery Outcome");
            }
        }
        if (bytes > cut.retainedBytes()) {
            throw new IllegalStateException("recovery originals exceed their retained input charge");
        }
        // Correlation rechecks the exact first and POS. Only the already resolved local verifier snapshots
        // survive, including the original UNKNOWN and the SERVICE decision's physical evidence context.
        return new TargetCheckpointOutcomeAuthority.Originals(
                admitted.stream().map(OriginalAdmission::original).toList(),
                results.stream().map(OriginalOutcome::original).toList(),
                semantics.maximumRecords(),
                semantics.maximumBytes(),
                (input, first) -> requireOriginal(
                        byAdmission.get(id(input.image())).original().canonicalBytes(),
                        input.canonicalBytes(),
                        input.source(),
                        first),
                (scope, writer, image, at) -> byAdmission.get(id(image)).authority(),
                (input, first) -> requireOriginal(
                        byOutcome.get(id(input.image())).original().canonicalBytes(),
                        input.canonicalBytes(),
                        input.source(),
                        first),
                (scope, writer, image, at) -> byOutcome.get(id(image)).authority());
    }

    private void requireCounts(List<OriginalAdmission> admitted, List<OriginalOutcome> results) {
        if (admitted.size() > admissions.maximumInputs()
                || results.size() > outcomes.maximumInputs()
                || (long) admitted.size() + results.size() > semantics.maximumRecords()) {
            throw new IllegalStateException("recovery history exceeds checkpoint input counts");
        }
    }

    private int charge(SystemMutation image, SourcePosition source, BoundedReadBudget budget) {
        if (!budget.beforeRead()) {
            throw budget.incomplete();
        }
        final int length = image.encodeFrame().length;
        if (length > maximumFrameBytes) {
            throw new IllegalStateException("recovery history exceeds the held Source frame size");
        }
        if (!budget.tryCharge(source.canonicalBytes().length, length)) {
            throw budget.incomplete();
        }
        return length;
    }

    private static String id(SystemMutation image) {
        return Bytes.hex(image.systemMutationId());
    }

    private static void requireOriginal(byte[] held, byte[] actual, SourcePosition source, TargetResultRecord first) {
        if (!Arrays.equals(held, actual)
                || !Arrays.equals(
                        source.canonicalBytes(), first.mutation().source().canonicalBytes())) {
            throw new IllegalStateException("recovery first differs from the held Source original");
        }
    }

    static TargetStoreBootstrap.RecoveryHistory forAudit(
            TargetRecoveryOutcomeHistory bound, ShardStore store, SourceAssignment assignment, OwnerLease owner) {
        if (bound == null) {
            return null;
        }
        if (bound.store != store || !bound.assignment.sameIdentity(assignment) || !bound.owner.sameIdentity(owner)) {
            throw new IllegalStateException("recovery history changed its Store, assignment or Owner");
        }
        bound.current.run();
        return Objects.requireNonNull(bound.loaded, "missing original recovery cut");
    }
}
