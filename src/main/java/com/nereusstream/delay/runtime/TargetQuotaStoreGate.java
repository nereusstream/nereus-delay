package com.nereusstream.delay.runtime;

import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.TargetQuotaAccounting;
import com.nereusstream.delay.protocol.TargetQuotaGrantActivation;
import com.nereusstream.delay.protocol.TargetQuotaIdentity;
import com.nereusstream.delay.protocol.TargetQuotaIncarnation;
import com.nereusstream.delay.protocol.TargetQuotaMutation;
import com.nereusstream.delay.protocol.TargetQuotaScope;
import com.nereusstream.delay.store.ColumnFamily;
import com.nereusstream.delay.store.TargetKeyCodec;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.store.TargetValueEnvelope;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;

/** Applies logical grant policy to actual activations and all-incarnation totals in the bounded mutation view. */
public final class TargetQuotaStoreGate {
    /** A deterministic capacity rejection, distinct from corruption, missing authority or an incomplete read. */
    public static final class Rejected extends RuntimeException {
        private static final long serialVersionUID = 1L;
        private final byte[] scope;
        private final TargetQuotaGrantGate.Decision decision;

        private Rejected(final TargetQuotaScope scope, final TargetQuotaGrantGate.Decision decision) {
            super("Target logical grant rejected growth: " + decision);
            this.scope = scope.canonicalBytes();
            this.decision = decision;
        }

        public TargetQuotaScope scope() {
            return TargetQuotaScope.decode(scope);
        }

        public TargetQuotaGrantGate.Decision decision() {
            return decision;
        }
    }

    public record Evaluation(TargetQuotaScope scope, TargetQuotaGrantGate.Decision decision) {}

    /**
     * Minted only by a Store's private, successful business decision for one imported entity. The same
     * read view must still own every billed incarnation when the final (including SLO) edits are assembled.
     */
    abstract static sealed class ImportedWork
            permits TargetCommandStore.ImportedCancellation,
                    TargetCommandStore.ImportedCommit,
                    TargetCommandStore.ImportedReservationCancel,
                    TargetClaimStore.ImportedClaim,
                    TargetExpireGenerationStore.ImportedExpiry,
                    TargetPublishAdmissionStore.ImportedAdmission,
                    TargetPublishOutcomeStore.ImportedOutcome {
        private final TargetStoreBackend.Reader original;
        private final TargetQuotaIncarnation root;
        private final TargetQuotaIncarnation payer;
        private final TargetQuotaMutation stamp;
        private final TargetQuotaGrantGate.Operation operation;

        ImportedWork(
                TargetStoreBackend.Reader reader,
                TargetQuotaIncarnation root,
                TargetQuotaIncarnation payer,
                TargetQuotaMutation stamp,
                TargetQuotaGrantGate.Operation operation) {
            this.original = reader;
            this.root = root;
            this.payer = payer;
            this.stamp = stamp;
            this.operation = operation;
        }

        private void require(
                TargetStoreBackend.Reader reader,
                TargetQuotaIncarnation actual,
                TargetQuotaGrantGate.Operation requested,
                TargetQuotaTotalsDelta charges) {
            if (reader != original
                    || operation != requested
                    || isIngress(operation)
                    || !Arrays.equals(root.canonicalBytes(), actual.canonicalBytes())
                    || !stamp.equals(charges.counters().mutation())
                    || charges.changes().size() != 1) {
                throw new IllegalStateException("imported work changed its Store, operation, root or billing scope");
            }
            final var prior = charges.counters().priorAggregate();
            if (stamp.isLocalClaim()) {
                stamp.requireStoreSuccessorOf(prior.mutation());
                // The exact Claim and Delta stamps already agree on the ordinal. A Source-only
                // advance may leave the aggregate behind and restart the local ordinal at one.
                if (stamp.sequence() != reader.sourceSequence()
                        || !stamp.source().equals(reader.source())) {
                    throw new IllegalStateException("imported Claim changed its Source frontier");
                }
            } else {
                stamp.requireAfter(prior.mutation());
            }
            final var total = charges.changes().getFirst();
            if (total.prior() == null || !payer.scope().equals(total.next().scope())) {
                throw new IllegalStateException("imported work lacks the original Target total");
            }
            total.prior().requireAggregate(prior);
            total.next().requireAggregate(charges.counters().nextAggregate());
            final var expected =
                    Set.of(root.identity(), root.tenantIdentity(), payer.identity(), payer.tenantIdentity());
            for (var change : charges.counters().changes()) {
                if (change.prior() == null || !expected.contains(change.next().identity())) {
                    throw new IllegalStateException("imported work borrowed a different quota incarnation");
                }
            }
        }
    }

    private final TargetQuotaScope scope;
    private final byte[] lineage;
    private final int maximumTargets;

    public TargetQuotaStoreGate(final TargetQuotaScope scope, final byte[] lineage, final int maximumTargets) {
        this.scope = Objects.requireNonNull(scope, "scope");
        Bytes.requireLength(lineage, 16, "lineage");
        if (scope.target() != null || maximumTargets <= 0 || Arrays.equals(lineage, new byte[16])) {
            throw new IllegalArgumentException("logical Store gate requires a bounded Shard/lineage scope");
        }
        this.lineage = Bytes.copy(lineage);
        this.maximumTargets = maximumTargets;
    }

    /**
     * Run after the real record accounting assembler and before prepare captures its ReadView. Operation and
     * ingress measurement must come from the authenticated business decision; this is not a source classifier.
     * Bootstrap/grant control uses its distinct authenticated activation path, never an ordinary work label.
     */
    public List<Evaluation> check(
            final TargetStoreBackend.Reader reader,
            final TargetStoreBackend.Mutation mutation,
            final TargetQuotaGrantGate.Operation operation,
            final TargetQuotaAccounting ingressAccounting) {
        return check(reader, mutation, operation, ingressAccounting, null);
    }

    List<Evaluation> check(
            final TargetStoreBackend.Reader reader,
            final TargetStoreBackend.Mutation mutation,
            final TargetQuotaGrantGate.Operation operation,
            final TargetQuotaAccounting ingressAccounting,
            final ImportedWork imported) {
        Objects.requireNonNull(reader, "reader");
        Objects.requireNonNull(mutation, "mutation");
        Objects.requireNonNull(operation, "operation");
        if (isIngress(operation) && ingressAccounting == null) {
            throw new IllegalArgumentException("new ingress requires its actual pinned measurement artifact");
        }
        final var quota = mutation.quota();
        if (!scope.equals(quota.shardScope())
                || !scope.shard().equals(reader.shardId())
                || mutation.business().size() > reader.maximumWriteRecords()
                || (quota.changes().isEmpty()
                        && operation != TargetQuotaGrantGate.Operation.CANCEL
                        && operation != TargetQuotaGrantGate.Operation.RESCHEDULE
                        && operation != TargetQuotaGrantGate.Operation.ADMISSION
                        && operation != TargetQuotaGrantGate.Operation.OUTCOME)
                || quota.changes().size() > maximumTargets) {
            throw new IllegalArgumentException("logical Store gate requires its bounded affected Target set");
        }
        if (quota.counters().mutation().reservationExpiry()
                || quota.counters().mutation().reservationClosure()
                || quota.counters().mutation().reservationCloseCursor()) {
            throw new IllegalStateException(
                    "reservation terminalization requires its dedicated local maintenance authority");
        }
        final boolean local = quota.counters().mutation().isLocalClaim();
        final boolean claim = operation == TargetQuotaGrantGate.Operation.CLAIM
                || operation == TargetQuotaGrantGate.Operation.CLAIM_REVOKE;
        if (local != claim) {
            throw new IllegalStateException("logical grant operation disagrees with source/local mutation kind");
        }
        for (var edit : mutation.business()) {
            if (edit.family() == ColumnFamily.META && edit.key()[0] == TargetKeyCodec.QUOTA_GRANT_ACTIVATION_TAG) {
                throw new IllegalStateException("ordinary business cannot replace the grants that authorize it");
            }
        }
        quota.requireCurrent(
                reader.aggregate(), reader.sourceSequence(), reader.source(), reader::counter, reader::total);
        final var rootIdentity = new TargetQuotaIdentity(
                TargetQuotaIdentity.Kind.SHARD,
                scope.shard(),
                quota.counters().priorAggregate().accountingIncarnation(),
                null,
                null);
        final byte[] rootKey = rootIdentity.key();
        rootKey[0] = TargetKeyCodec.QUOTA_INCARNATION_TAG;
        final byte[] rootRaw = reader.get(ColumnFamily.META, rootKey);
        if (rootRaw == null) {
            throw new IllegalStateException("logical gate lacks its actual root descriptor");
        }
        final var root = TargetQuotaIncarnation.decodeForStore(
                rootKey,
                TargetValueEnvelope.decode(rootRaw, TargetQuotaIncarnation.VALUE_TYPE)
                        .payload(),
                scope.shard(),
                scope.tenantScope());
        if (!Arrays.equals(root.recoveryLineage(), lineage)) {
            throw new IllegalStateException("logical gate root belongs to another lineage");
        }
        final var frontier = quota.counters().priorAggregate().mutation();
        if (frontier == null) {
            throw new IllegalStateException("logical gate has no applied mutation frontier");
        }
        root.latestMutation().requireAtOrBefore(frontier);
        if (imported != null) {
            if (ingressAccounting != null) {
                throw new IllegalStateException("imported work cannot authorize ingress");
            }
            imported.require(reader, root, operation, quota);
        }
        final var shardGrant = activation(reader, scope, imported);
        final var evaluations = new ArrayList<Evaluation>();
        for (var change : quota.changes()) {
            final var targetScope = change.next().scope();
            final var targetGrant = activation(reader, targetScope, imported);
            if (targetGrant != null && change.prior() != null && targetGrant.allocation() == null) {
                throw new IllegalStateException("existing Target total lacks its first grant allocation");
            }
            if (shardGrant == null || targetGrant == null) {
                // A sealed migration pays for its existing allocation independently of ordinary ingress grants.
                evaluations.add(new Evaluation(targetScope, TargetQuotaGrantGate.Decision.EXISTING_WORK_DRAIN));
                continue;
            }
            final var decision = TargetQuotaGrantGate.evaluate(
                    operation,
                    shardGrant.grant(),
                    targetGrant.grant(),
                    ingressAccounting == null ? shardGrant.grant().accounting() : ingressAccounting,
                    quota.counters().priorAggregate(),
                    quota.counters().nextAggregate(),
                    change.prior(),
                    change.next());
            if (decision == TargetQuotaGrantGate.Decision.SHARD_LIMIT) {
                throw new Rejected(scope, decision);
            }
            if (decision == TargetQuotaGrantGate.Decision.TARGET_LIMIT) {
                throw new Rejected(targetScope, decision);
            }
            evaluations.add(new Evaluation(targetScope, decision));
        }
        return List.copyOf(evaluations);
    }

    public TargetMessageStore.AccountingAssembler wrap(
            final TargetMessageStore.AccountingAssembler accounting,
            final TargetQuotaGrantGate.Operation operation,
            final TargetQuotaAccounting ingressAccounting) {
        return wrap(accounting, operation, ingressAccounting, () -> null);
    }

    TargetMessageStore.AccountingAssembler wrap(
            final TargetMessageStore.AccountingAssembler accounting,
            final TargetQuotaGrantGate.Operation operation,
            final TargetQuotaAccounting ingressAccounting,
            final Supplier<? extends ImportedWork> imported) {
        Objects.requireNonNull(accounting, "accounting");
        Objects.requireNonNull(operation, "operation");
        if (isIngress(operation) && ingressAccounting == null) {
            throw new IllegalArgumentException("new ingress requires its actual pinned measurement artifact");
        }
        return (reader, business) -> {
            final var mutation = accounting.assemble(reader, business);
            check(reader, mutation, operation, ingressAccounting, imported.get());
            return mutation;
        };
    }

    private static boolean isIngress(final TargetQuotaGrantGate.Operation operation) {
        return operation == TargetQuotaGrantGate.Operation.FIRST_SCHEDULE
                || operation == TargetQuotaGrantGate.Operation.PREPARE
                || operation == TargetQuotaGrantGate.Operation.DLQ_REPLAY;
    }

    private TargetQuotaGrantActivation activation(
            final TargetStoreBackend.Reader reader, final TargetQuotaScope expected, final ImportedWork imported) {
        final byte[] key = Bytes.concat(
                new byte[] {TargetKeyCodec.QUOTA_GRANT_ACTIVATION_TAG, TargetKeyCodec.KEY_FORMAT},
                expected.keySuffix());
        final byte[] raw = reader.get(ColumnFamily.META, key);
        if (raw == null) {
            if (imported != null) {
                return null;
            }
            throw new IllegalStateException("logical grant activation is absent");
        }
        final var activation = TargetQuotaGrantActivation.decodeForStore(
                key,
                TargetValueEnvelope.decode(raw, TargetQuotaGrantActivation.VALUE_TYPE)
                        .payload(),
                scope.shard(),
                scope.tenantScope());
        if (!activation.grant().scope().equals(expected)) {
            throw new IllegalStateException("actual grant activation has another scope");
        }
        final var current = reader.aggregate().mutation();
        if (current == null) {
            throw new IllegalStateException("logical grant has no applied mutation frontier");
        }
        activation.mutation().requireAtOrBefore(current);
        final var origin = activation.allocation();
        if (origin != null) {
            final byte[] descriptorRaw = reader.get(ColumnFamily.META, origin.key());
            if (descriptorRaw == null) {
                throw new IllegalStateException("grant first allocation descriptor is absent");
            }
            final var actual = TargetQuotaIncarnation.decodeForStore(
                    origin.key(),
                    TargetValueEnvelope.decode(descriptorRaw, TargetQuotaIncarnation.VALUE_TYPE)
                            .payload(),
                    scope.shard(),
                    scope.tenantScope());
            if (!Arrays.equals(actual.recoveryLineage(), lineage)
                    || !actual.identity().equals(origin.identity())
                    || !actual.allocation().equals(origin.allocation())
                    || !actual.accounting().equals(origin.accounting())
                    || !Arrays.equals(actual.tenantScope(), origin.tenantScope())
                    || !Arrays.equals(origin.recoveryLineage(), lineage)) {
                throw new IllegalStateException("grant first allocation differs from its actual frozen descriptor");
            }
            actual.latestMutation().requireAtOrBefore(current);
        }
        return activation;
    }
}
