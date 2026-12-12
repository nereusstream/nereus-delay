package com.nereusstream.delay.runtime;

import com.nereusstream.delay.protocol.AdapterKind;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.OrderingMode;
import com.nereusstream.delay.protocol.OwnerIdentity;
import com.nereusstream.delay.protocol.TargetDomainState;
import com.nereusstream.delay.protocol.TargetHeadRef;
import com.nereusstream.delay.protocol.TargetQueueState;
import com.nereusstream.delay.protocol.TargetQuotaClaimCharge;
import com.nereusstream.delay.protocol.TargetQuotaIdentity;
import com.nereusstream.delay.protocol.TargetQuotaIncarnation;
import com.nereusstream.delay.protocol.TargetQuotaMutation;
import com.nereusstream.delay.protocol.TargetQuotaScope;
import com.nereusstream.delay.protocol.TargetScheduleBinding;
import com.nereusstream.delay.store.BoundedReadBudget;
import com.nereusstream.delay.store.ColumnFamily;
import com.nereusstream.delay.store.TargetKeyCodec;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.store.TargetValueEnvelope;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/** Atomic reversible Target Claim/revoke, using actual Message, heads, Claim and frozen accounting records. */
public final class TargetClaimStore {
    public static final class Prepared {
        private final TargetClaimStore owner;
        private final TargetStoreBackend.Prepared batch;
        private final TargetClaimRecord claim;
        private final byte[] commitStore;

        private Prepared(
                final TargetClaimStore owner, final TargetStoreBackend.Prepared batch, final TargetClaimRecord claim) {
            this(owner, batch, claim, claim.storeIncarnation());
        }

        private Prepared(
                final TargetClaimStore owner,
                final TargetStoreBackend.Prepared batch,
                final TargetClaimRecord claim,
                final byte[] commitStore) {
            this.owner = owner;
            this.batch = batch;
            this.claim = claim;
            this.commitStore = Bytes.copy(commitStore);
        }

        /** Inspection only; preparation does not create durable ownership or Producer permission. */
        public TargetClaimRecord claim() {
            return claim;
        }
    }

    static final class ImportedClaim extends TargetQuotaStoreGate.ImportedWork {
        private ImportedClaim(
                TargetStoreBackend.Reader reader,
                TargetQuotaIncarnation root,
                TargetQuotaIncarnation payer,
                TargetQuotaMutation stamp,
                TargetQuotaGrantGate.Operation operation) {
            super(reader, root, payer, stamp, operation);
        }
    }

    private final TargetStoreBackend backend;
    private final TargetMessageStore messages;
    private final TargetQuotaScope scope;
    private final byte[] lineage;
    private final int maximumDomains;
    private final TargetQuotaDelta.LocalClaimAuthority quotaAuthority;
    private final TargetQuotaStoreGate grants;

    public TargetClaimStore(
            final TargetStoreBackend backend,
            final TargetQuotaScope scope,
            final byte[] lineage,
            final int maximumDomains,
            final TargetQuotaDelta.LocalClaimAuthority quotaAuthority) {
        this.backend = Objects.requireNonNull(backend, "backend");
        this.scope = Objects.requireNonNull(scope, "scope");
        Bytes.requireLength(lineage, 16, "lineage");
        this.lineage = Bytes.copy(lineage);
        this.maximumDomains = maximumDomains;
        this.quotaAuthority = Objects.requireNonNull(quotaAuthority, "quotaAuthority");
        messages = new TargetMessageStore(backend, 1, 1, maximumDomains);
        grants = new TargetQuotaStoreGate(scope, lineage, 1);
    }

    /** Live native policy, clock safety, Owner lease and physical permits remain mandatory commit-guard inputs. */
    public Prepared prepareClaim(
            final BoundedReadBudget budget,
            final TargetHeadRef selected,
            final OwnerIdentity owner,
            final long nowEpochMs,
            final long deadlineEpochMs,
            final long executionBytes,
            final byte[] operationDigest) {
        return prepareClaim(
                budget, selected, owner, nowEpochMs, deadlineEpochMs, executionBytes, operationDigest, null);
    }

    public Prepared prepareClaim(
            final BoundedReadBudget budget,
            final TargetHeadRef selected,
            final OwnerIdentity owner,
            final long nowEpochMs,
            final long deadlineEpochMs,
            final long executionBytes,
            final byte[] operationDigest,
            final com.nereusstream.delay.protocol.HandoffPolicyHeadRef policyHead) {
        Objects.requireNonNull(selected, "selected");
        if (selected.nativeCandidate() != (policyHead != null)) {
            throw new IllegalArgumentException("new Native Claim requires its exact frozen policy head");
        }
        Objects.requireNonNull(owner, "owner");
        if (nowEpochMs < 0
                || (!selected.nativeCandidate() && selected.timeEpochMs() > nowEpochMs)
                || deadlineEpochMs <= nowEpochMs) {
            throw new IllegalArgumentException("Target Claim is not eligible or has an expired deadline");
        }
        final byte[] exactDigest = policyHead == null
                ? operationDigest
                : Bytes.sha256(
                        Bytes.utf8("nereus-delay-target-native-claim-operation\0"),
                        operationDigest,
                        policyHead.canonicalBytes());
        final var result = new TargetClaimRecord[1];
        final var imported = new ImportedClaim[1];
        final var prepared = messages.prepareAccounted(
                budget,
                reader -> {
                    final var message = message(reader, selected);
                    TargetMigrationStore.requireSendAllowed(
                            reader,
                            message.locator().messageId(),
                            message.locator().generation());
                    if (message.runtime().currentWorkKind() != CurrentSendWorkKind.TIMELINE
                            || nowEpochMs >= message.expireAtEpochMs()
                            || (selected.nativeCandidate() && nowEpochMs >= message.deliverAtEpochMs())) {
                        throw new IllegalStateException("Target Claim lacks eligible current work");
                    }
                    final var queue = queue(reader, message);
                    final var binding = binding(reader, message);
                    binding.requireQueueProjection(queue);
                    if (selected.nativeCandidate()
                            && nowEpochMs < Math.max(0, message.deliverAtEpochMs() - queue.nativeIndexLeadCapMs())) {
                        throw new IllegalStateException("Target native Claim precedes its pinned maximum lead");
                    }
                    final var domain =
                            queue.domains().get(message.locator().domain().slot());
                    if (queue.admissionState() != TargetQueueState.AdmissionState.OPEN
                            || domain.lifecycle() != TargetDomainState.Lifecycle.ACTIVE
                            || !selected.equals(
                                    selected.nativeCandidate() ? domain.nativeHead() : domain.ordinaryHead())) {
                        throw new IllegalStateException("Target Claim selected head/control/domain changed");
                    }
                    if (policyHead != null
                            && !Arrays.equals(policyHead.scopeDigest(), binding.nativePolicyScopeRef())) {
                        throw new IllegalStateException("Native Claim head changes its applied Target scope/domain");
                    }
                    final var operation = localOperation(reader, exactDigest);
                    final var claim = new TargetClaimRecord(
                            message.runtime(),
                            message.stateVersion(),
                            message.digest(),
                            selected,
                            owner,
                            reader.metadata().storeIncarnation(),
                            TargetQuotaMutation.increment(reader.aggregate().revision()),
                            deadlineEpochMs,
                            executionBytes,
                            queue.controlVersion(),
                            operation,
                            policyHead);
                    final var locator = message.locator();
                    final var identity = new TargetQuotaIdentity(
                            TargetQuotaIdentity.Kind.TARGET,
                            scope.shard(),
                            locator.accountingIncarnation(),
                            locator.target(),
                            null);
                    final var descriptor = descriptor(reader, identity);
                    final var metadata = binding.intent().adapterMetadata();
                    final var adapter =
                            switch (metadata.kind()) {
                                case KAFKA -> AdapterKind.KAFKA;
                                case PULSAR -> AdapterKind.PULSAR;
                            };
                    final long accountedBytes = descriptor
                            .accounting()
                            .accountedPublishBytes(adapter, message.payloadLength(), metadata.canonicalBytes().length);
                    if (executionBytes != accountedBytes) {
                        throw new IllegalArgumentException("Target Claim execution bytes differ from frozen Schedule");
                    }
                    final var charge = new TargetQuotaClaimCharge(
                            claim.claimId(),
                            claim.work(),
                            identity,
                            scope.tenantScope(),
                            descriptor.accounting(),
                            owner,
                            claim.storeIncarnation(),
                            claim.sequence(),
                            deadlineEpochMs,
                            executionBytes,
                            Bytes.sha256(claim.canonicalBytes()),
                            operation,
                            lineage);
                    charge.requireDescriptor(descriptor);
                    claim.requireCharge(charge);
                    if (reader.get(ColumnFamily.INFLIGHT, claim.key()) != null
                            || reader.get(ColumnFamily.META, charge.key()) != null) {
                        throw new IllegalStateException("Target Claim identity has already been used");
                    }
                    final var next = claim.claimed(message);
                    if (binding.imported() && !selected.nativeCandidate()) {
                        final var migration = TargetMembershipStoreAuthority.requireImportedBinding(
                                reader, scope, lineage, binding, descriptor);
                        imported[0] = new ImportedClaim(
                                reader, migration.owner(), descriptor, operation, TargetQuotaGrantGate.Operation.CLAIM);
                    } else {
                        TargetMembershipStoreAuthority.requireImportedBinding(reader, scope, lineage, binding);
                    }
                    result[0] = claim;
                    return new TargetMessageStore.Input(
                            List.of(new TargetMessageStore.Transition(message, next)),
                            order(reader, message, next, true),
                            List.of(
                                    reader.replace(
                                            ColumnFamily.INFLIGHT,
                                            claim.key(),
                                            TargetClaimRecord.VALUE_TYPE,
                                            claim.canonicalBytes()),
                                    reader.replace(
                                            ColumnFamily.META,
                                            charge.key(),
                                            TargetQuotaClaimCharge.VALUE_TYPE,
                                            charge.canonicalBytes())));
                },
                accounting(exactDigest, TargetQuotaDelta.LocalClaimKind.CLAIM, imported));
        return new Prepared(this, prepared, result[0]);
    }

    /** Direct current-Claim lookup from the Message reference; no prior Owner epoch scan is required. */
    public static TargetClaimRecord current(final TargetStoreBackend.Reader reader, final TargetMessageRecord message) {
        if (message.runtime().currentWorkKind() != CurrentSendWorkKind.CLAIMED) {
            throw new IllegalStateException("Message has no current Claim");
        }
        final byte[] actual = payload(reader, ColumnFamily.ID, message.encodedKey(), TargetMessageRecord.VALUE_TYPE);
        if (!Arrays.equals(actual, message.canonicalBytes())) {
            throw new IllegalStateException("current Claim lookup used a stale Message");
        }
        final byte[] key = TargetClaimRecord.key(message.runtime().claimId());
        final var claim =
                TargetClaimRecord.decode(payload(reader, ColumnFamily.INFLIGHT, key, TargetClaimRecord.VALUE_TYPE));
        claim.requireStored(key);
        claim.requireCurrent(message);
        final var charge = TargetQuotaClaimCharge.decode(
                payload(reader, ColumnFamily.META, claim.chargeKey(), TargetQuotaClaimCharge.VALUE_TYPE));
        claim.requireCharge(charge);
        return claim;
    }

    public boolean isCurrent(
            final BoundedReadBudget budget,
            final TargetClaimRecord expected,
            final TargetStoreBackend.ReadAuthority authority) {
        return backend.guardedRead(
                budget,
                reader -> {
                    final byte[] raw = reader.get(ColumnFamily.INFLIGHT, expected.key());
                    if (raw == null) {
                        if (reader.get(ColumnFamily.META, expected.chargeKey()) != null) {
                            throw new IllegalStateException("removed Claim retains its execution charge");
                        }
                        final byte[] messageKey =
                                TargetKeyCodec.message(expected.work().locator().messageId());
                        final byte[] messageRaw = reader.get(ColumnFamily.ID, messageKey);
                        if (messageRaw != null) {
                            final var message = TargetMessageRecord.decodeForStore(
                                    messageKey,
                                    TargetValueEnvelope.decode(messageRaw, TargetMessageRecord.VALUE_TYPE)
                                            .payload(),
                                    scope.shard());
                            if (message.runtime().currentWorkKind() == CurrentSendWorkKind.CLAIMED
                                    && Arrays.equals(message.runtime().claimId(), expected.claimId())) {
                                throw new IllegalStateException("current Message references a missing Claim");
                            }
                        }
                        reader.requireWithinElapsedBudget();
                        return Boolean.FALSE;
                    }
                    final var stored =
                            TargetClaimRecord.decode(TargetValueEnvelope.decode(raw, TargetClaimRecord.VALUE_TYPE)
                                    .payload());
                    if (!Arrays.equals(stored.canonicalBytes(), expected.canonicalBytes())) {
                        throw new IllegalStateException("Claim identity has conflicting stored bytes");
                    }
                    final var message = message(reader, expected.selected());
                    expected.requireCurrent(message);
                    current(reader, message);
                    reader.requireWithinElapsedBudget();
                    return Boolean.TRUE;
                },
                authority);
    }

    /** Revoke restores only the same semantic work and increments its instance revision; no Admission is spent. */
    public Prepared prepareRevoke(
            final BoundedReadBudget budget,
            final TargetClaimRecord expected,
            final OwnerIdentity currentOwner,
            final byte[] operationDigest) {
        Objects.requireNonNull(expected, "expected");
        final var imported = new ImportedClaim[1];
        final var prepared = messages.prepareAccounted(
                budget,
                reader -> {
                    final var claim = TargetClaimRecord.decode(
                            payload(reader, ColumnFamily.INFLIGHT, expected.key(), TargetClaimRecord.VALUE_TYPE));
                    claim.requireStored(expected.key());
                    if (!Arrays.equals(claim.canonicalBytes(), expected.canonicalBytes())
                            || !claim.owner().equals(currentOwner)
                            || !Arrays.equals(
                                    claim.storeIncarnation(), reader.metadata().storeIncarnation())) {
                        throw new IllegalStateException("local Target revoke changed exact Claim/Owner/Store");
                    }
                    final var charge = TargetQuotaClaimCharge.decode(
                            payload(reader, ColumnFamily.META, claim.chargeKey(), TargetQuotaClaimCharge.VALUE_TYPE));
                    claim.requireCharge(charge);
                    final var operation = localOperation(reader, operationDigest);
                    operation.requireStoreSuccessorOf(claim.creation());
                    final var message = message(reader, claim.selected());
                    final var next = claim.revoked(message);
                    imported[0] = importedRevoke(reader, message, claim, charge, operation);
                    return new TargetMessageStore.Input(
                            List.of(new TargetMessageStore.Transition(message, next)),
                            order(reader, message, next, false),
                            List.of(
                                    reader.replace(
                                            ColumnFamily.INFLIGHT, claim.key(), TargetClaimRecord.VALUE_TYPE, null),
                                    reader.replace(
                                            ColumnFamily.META,
                                            claim.chargeKey(),
                                            TargetQuotaClaimCharge.VALUE_TYPE,
                                            null)));
                },
                accounting(operationDigest, TargetQuotaDelta.LocalClaimKind.REVOKE, imported));
        return new Prepared(this, prepared, expected);
    }

    /** Supplied only by the protected startup recovery flow; callback must recheck held rights without external I/O. */
    @FunctionalInterface
    public interface TakeoverAuthority {
        void requireAuthorized(
                TargetStoreBackend.Reader reader,
                TargetClaimRecord claim,
                TargetQuotaClaimCharge charge,
                TargetMessageRecord message,
                TargetQuotaMutation operation);
    }

    /** Independent takeover path. Ordinary same-Owner/Store revoke retains its original checks. */
    public Prepared prepareTakeoverRevoke(
            final BoundedReadBudget budget,
            final TargetClaimRecord expected,
            final OwnerIdentity recoveryOwner,
            final byte[] operationDigest,
            final TakeoverAuthority authority) {
        Objects.requireNonNull(expected, "expected");
        Objects.requireNonNull(recoveryOwner, "recoveryOwner");
        Objects.requireNonNull(authority, "recoveryAuthority");
        final byte[][] currentStore = new byte[1][];
        final var imported = new ImportedClaim[1];
        final var prepared = messages.prepareAccounted(
                budget,
                reader -> {
                    final var claim = TargetClaimRecord.decode(
                            payload(reader, ColumnFamily.INFLIGHT, expected.key(), TargetClaimRecord.VALUE_TYPE));
                    claim.requireStored(expected.key());
                    if (!Arrays.equals(claim.canonicalBytes(), expected.canonicalBytes())
                            || Long.compareUnsigned(
                                            recoveryOwner.ownerEpoch(),
                                            claim.owner().ownerEpoch())
                                    <= 0) {
                        throw new IllegalStateException(
                                "takeover revoke requires exact older Claim bytes and a newer Owner");
                    }
                    final var charge = TargetQuotaClaimCharge.decode(
                            payload(reader, ColumnFamily.META, claim.chargeKey(), TargetQuotaClaimCharge.VALUE_TYPE));
                    claim.requireCharge(charge);
                    if (!Arrays.equals(charge.recoveryLineage(), lineage)) {
                        throw new IllegalStateException(
                                "takeover Claim charge belongs to another authenticated recovery lineage");
                    }
                    final var message = message(reader, claim.selected());
                    claim.requireCurrent(message);
                    current(reader, message);
                    final byte[] attempt =
                            com.nereusstream.delay.protocol.SystemMutation.computePublishAttemptLogicalIdentity(
                                    claim.claimId(),
                                    message.locator().messageId(),
                                    Integer.toUnsignedLong(message.locator().generation()),
                                    Integer.toUnsignedLong(claim.work().candidateAttemptNo()));
                    final byte[] budgetKey = Bytes.concat(
                            new byte[] {TargetKeyCodec.QUOTA_ATTEMPT_BUDGET_TAG, TargetKeyCodec.KEY_FORMAT}, attempt);
                    if (reader.get(ColumnFamily.META, budgetKey) != null
                            || message.runtime().attemptObligations().stream()
                                    .anyMatch(ref -> Arrays.equals(ref.publishAttemptId(), attempt))) {
                        throw new IllegalStateException(
                                "takeover Claim contradicts a retained Admission/Attempt obligation");
                    }
                    final var operation = localOperation(reader, operationDigest);
                    operation.requireStoreSuccessorOf(claim.creation());
                    authority.requireAuthorized(reader, claim, charge, message, operation);
                    final var next = claim.revoked(message);
                    imported[0] = importedRevoke(reader, message, claim, charge, operation);
                    currentStore[0] = reader.metadata().storeIncarnation();
                    return new TargetMessageStore.Input(
                            List.of(new TargetMessageStore.Transition(message, next)),
                            order(reader, message, next, false),
                            List.of(
                                    reader.replace(
                                            ColumnFamily.INFLIGHT, claim.key(), TargetClaimRecord.VALUE_TYPE, null),
                                    reader.replace(
                                            ColumnFamily.META,
                                            claim.chargeKey(),
                                            TargetQuotaClaimCharge.VALUE_TYPE,
                                            null)));
                },
                accounting(operationDigest, TargetQuotaDelta.LocalClaimKind.REVOKE, imported));
        return new Prepared(this, prepared, expected, Objects.requireNonNull(currentStore[0], "recovery Store"));
    }

    public record TakeoverCandidate(
            TargetClaimRecord claim,
            TargetQuotaClaimCharge charge,
            TargetMessageRecord message,
            com.nereusstream.delay.protocol.CanonicalTargetPartition physical,
            byte[] storeIncarnation,
            long nativeSequence) {
        public TakeoverCandidate {
            storeIncarnation = Bytes.copy(storeIncarnation);
        }

        @Override
        public byte[] storeIncarnation() {
            return Bytes.copy(storeIncarnation);
        }

        public byte[] recoveryDigest(OwnerIdentity owner, byte[] lineage, byte[] context) {
            return Bytes.sha256(
                    Bytes.utf8("nereus-delay-target-claim-takeover-revoke\0"),
                    claim.canonicalBytes(),
                    charge.canonicalBytes(),
                    message.canonicalBytes(),
                    claim.revoked(message).canonicalBytes(),
                    physical.canonicalBytes(),
                    storeIncarnation,
                    Bytes.u64beBits(nativeSequence),
                    owner.canonicalBytes(),
                    lineage,
                    context);
        }
    }

    public java.util.Optional<TakeoverCandidate> nextTakeoverCandidate(
            final BoundedReadBudget budget, final byte[] after, final TargetStoreBackend.ReadAuthority authority) {
        return backend.guardedRead(
                budget,
                reader -> {
                    final byte[] lower = after == null
                            ? new byte[] {TargetKeyCodec.CLAIM_TAG, TargetKeyCodec.KEY_FORMAT}
                            : Bytes.concat(after, new byte[] {0});
                    final var row = reader.first(
                            ColumnFamily.INFLIGHT, lower, new byte[] {TargetKeyCodec.CLAIM_TAG + 1}, List.of());
                    if (row == null) {
                        reader.requireWithinElapsedBudget();
                        return java.util.Optional.empty();
                    }
                    final var claim = TargetClaimRecord.decode(
                            TargetValueEnvelope.decode(row.value(), TargetClaimRecord.VALUE_TYPE)
                                    .payload());
                    claim.requireStored(row.key());
                    final var message = message(reader, claim.selected());
                    current(reader, message);
                    final var charge = TargetQuotaClaimCharge.decode(
                            payload(reader, ColumnFamily.META, claim.chargeKey(), TargetQuotaClaimCharge.VALUE_TYPE));
                    claim.requireCharge(charge);
                    final byte[] physicalKey =
                            TargetKeyCodec.identity(message.locator().target());
                    final var physical = com.nereusstream.delay.protocol.CanonicalTargetPartition.decodeForStore(
                            physicalKey,
                            payload(
                                    reader,
                                    ColumnFamily.META,
                                    physicalKey,
                                    com.nereusstream.delay.protocol.CanonicalTargetPartition.VALUE_TYPE));
                    reader.requireWithinElapsedBudget();
                    return java.util.Optional.of(new TakeoverCandidate(
                            claim,
                            charge,
                            message,
                            physical,
                            reader.metadata().storeIncarnation(),
                            reader.nativeSequence()));
                },
                authority);
    }

    /** The supplied guard must retain actual Owner/lease/clock/policy/permit/grant authority through native commit. */
    public void commit(final Prepared prepared, final TargetStoreBackend.CommitAuthority authority) {
        Objects.requireNonNull(prepared, "prepared");
        Objects.requireNonNull(authority, "authority");
        if (prepared.owner != this) {
            throw new IllegalArgumentException("Claim plan belongs to another Store wrapper");
        }
        backend.commit(prepared.batch, (metadata, targetScope, mutation) -> {
            if (!Arrays.equals(metadata.storeIncarnation(), prepared.commitStore)) {
                throw new IllegalStateException("Target Claim Store identity changed");
            }
            return authority.acquire(metadata, targetScope, mutation);
        });
    }

    private ImportedClaim importedRevoke(
            TargetStoreBackend.Reader reader,
            TargetMessageRecord message,
            TargetClaimRecord claim,
            TargetQuotaClaimCharge charge,
            TargetQuotaMutation operation) {
        if (claim.selected().nativeCandidate()) {
            return null;
        }
        final var binding = binding(reader, message);
        if (!binding.imported()) {
            return null;
        }
        final var payer = descriptor(reader, charge.primaryIdentity());
        charge.requireDescriptor(payer);
        final var migration =
                TargetMembershipStoreAuthority.requireImportedBinding(reader, scope, lineage, binding, payer);
        claim.creation().requireStoreSuccessorOf(migration.activatedAt());
        return new ImportedClaim(
                reader, migration.owner(), payer, operation, TargetQuotaGrantGate.Operation.CLAIM_REVOKE);
    }

    private static TargetScheduleBinding binding(TargetStoreBackend.Reader reader, TargetMessageRecord message) {
        final byte[] key = TargetKeyCodec.scheduleBinding(message.locator().scheduleBindingDigest());
        final var binding = TargetScheduleBinding.decodeForStore(
                key, payload(reader, ColumnFamily.ID, key, TargetScheduleBinding.VALUE_TYPE), reader.shardId());
        binding.requireLocator(message.locator());
        binding.requireMessageSource(message.scheduleSource());
        return binding;
    }

    private TargetQuotaIncarnation descriptor(TargetStoreBackend.Reader reader, TargetQuotaIdentity identity) {
        final byte[] key = identity.key();
        key[0] = TargetKeyCodec.QUOTA_INCARNATION_TAG;
        return TargetQuotaIncarnation.decodeForStore(
                key,
                payload(reader, ColumnFamily.META, key, TargetQuotaIncarnation.VALUE_TYPE),
                scope.shard(),
                scope.tenantScope());
    }

    private TargetMessageStore.AccountingAssembler accounting(
            final byte[] digest, final TargetQuotaDelta.LocalClaimKind kind, final ImportedClaim[] imported) {
        return grants.wrap(
                new TargetLocalClaimAccounting(scope, lineage, digest, kind, quotaAuthority, maximumDomains),
                kind == TargetQuotaDelta.LocalClaimKind.CLAIM
                        ? TargetQuotaGrantGate.Operation.CLAIM
                        : TargetQuotaGrantGate.Operation.CLAIM_REVOKE,
                null,
                () -> imported[0]);
    }

    private static TargetQuotaMutation localOperation(final TargetStoreBackend.Reader reader, final byte[] digest) {
        if (reader.source() == null || reader.sourceSequence() == 0) {
            throw new IllegalStateException("Target Claim requires applied source");
        }
        final var prior = reader.aggregate().mutation();
        final long ordinal = prior != null && prior.sequence() == reader.sourceSequence()
                ? TargetQuotaMutation.increment(prior.localOrdinal())
                : 1;
        return new TargetQuotaMutation(reader.sourceSequence(), reader.source(), digest, ordinal);
    }

    private static TargetMessageRecord message(final TargetStoreBackend.Reader reader, final TargetHeadRef selected) {
        final byte[] key = TargetKeyCodec.message(selected.messageId());
        return TargetMessageRecord.decodeForStore(
                key, payload(reader, ColumnFamily.ID, key, TargetMessageRecord.VALUE_TYPE), reader.shardId());
    }

    private static TargetQueueState queue(final TargetStoreBackend.Reader reader, final TargetMessageRecord message) {
        final byte[] key = TargetKeyCodec.state(message.locator().target());
        final var queue = TargetQueueState.decode(payload(reader, ColumnFamily.META, key, TargetQueueState.VALUE_TYPE));
        message.locator().requireQueueProjection(queue);
        return queue;
    }

    private static List<TargetMessageStore.OrderTransition> order(
            final TargetStoreBackend.Reader reader,
            final TargetMessageRecord before,
            final TargetMessageRecord after,
            final boolean claim) {
        if (before.locator().orderingMode() != OrderingMode.DELIVERY_TIME_FIFO) {
            return List.of();
        }
        final byte[] key = TargetKeyCodec.orderState(
                before.locator().target(), before.locator().orderingDomain());
        final var old = TargetOrderState.decode(payload(reader, ColumnFamily.META, key, TargetOrderState.VALUE_TYPE));
        if (claim) {
            if (old.gate() != TargetOrderState.Gate.OPEN || old.barrier() != null) {
                throw new IllegalStateException("strict Target Claim is blocked");
            }
        } else {
            old.requireBarrierProjection(before);
        }
        final var next = new TargetOrderState(
                old.target(),
                old.orderingDomain(),
                old.sourceShard(),
                old.executionDomain(),
                old.accountingIncarnation(),
                old.orderingContract(),
                TargetQueueState.nextRevision(old.stateRevision()),
                old.controlVersion(),
                old.gate(),
                old.lastAdmittedOrder() == null ? null : old.lastAdmittedOrder().encodedKey(),
                null,
                claim ? TargetOrderBarrier.fromMessage(after) : null);
        return List.of(new TargetMessageStore.OrderTransition(old, next));
    }

    private static byte[] payload(
            final TargetStoreBackend.Reader reader, final ColumnFamily family, final byte[] key, final int type) {
        final byte[] raw = reader.get(family, key);
        if (raw == null) {
            throw new IllegalStateException("Target Claim dependency is absent");
        }
        return TargetValueEnvelope.decode(raw, type).payload();
    }
}
