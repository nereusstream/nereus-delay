package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.assertSystemResult;
import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.clock;
import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.vector;
import static com.nereusstream.delay.runtime.TargetBaselinePublicationRealKafkaTest.required;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.budget;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.bytes;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.ownership.OwnerLease;
import com.nereusstream.delay.ownership.OxiaOwnerLeaseStore;
import com.nereusstream.delay.ownership.OxiaSyncOwnerLeaseBackend;
import com.nereusstream.delay.ownership.ShardLifecycleState;
import com.nereusstream.delay.ownership.SourceAssignment;
import com.nereusstream.delay.ownership.TargetPublishOutcomeMutationFactory;
import com.nereusstream.delay.ownership.TargetWorkerOwnerActivation;
import com.nereusstream.delay.ownership.WorkerPublishOutcomeMutationFactory.OutcomeContext;
import com.nereusstream.delay.protocol.ArtifactGenerationSet;
import com.nereusstream.delay.protocol.AuthorIdentity;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CanonicalProtobuf;
import com.nereusstream.delay.protocol.CanonicalTargetPartition;
import com.nereusstream.delay.protocol.CapacityDimension;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.OwnerIdentity;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.ProtocolTuple;
import com.nereusstream.delay.protocol.PublishAdmissionBody;
import com.nereusstream.delay.protocol.PublishOutcomeBody;
import com.nereusstream.delay.protocol.PulsarSourceLock;
import com.nereusstream.delay.protocol.RecoveryInstallPhase;
import com.nereusstream.delay.protocol.RetryJitter;
import com.nereusstream.delay.protocol.RetryPolicySemantic;
import com.nereusstream.delay.protocol.StableCode;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.SystemMutationType;
import com.nereusstream.delay.protocol.TargetDispatchCompatibility;
import com.nereusstream.delay.protocol.TargetQueueState;
import com.nereusstream.delay.protocol.TargetQuotaAttemptBudget;
import com.nereusstream.delay.protocol.TargetQuotaScope;
import com.nereusstream.delay.store.ColumnFamily;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.ShardStoreConfig;
import com.nereusstream.delay.store.TargetCheckpointRootVerifier;
import com.nereusstream.delay.store.TargetKeyCodec;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.store.TargetValueEnvelope;
import com.nereusstream.delay.store.WorkerRuntimeTestSupport;
import com.nereusstream.delay.transport.TargetBaselineKafkaBroker;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.security.PublicKey;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Exercises a real successor lease and Source handoff at the Store boundary, without a physical destination. */
class TargetNativeRecoveryRealKafkaTest {
    private static final TargetStoreBackend.WriteLimits WRITES = new TargetStoreBackend.WriteLimits(128, 4 << 20);

    @TempDir
    Path directory;

    @Test
    @Tag("real-service")
    void successorHoldsNativeAttemptThroughRealSourceAfterOldOwnerExit() throws Exception {
        TargetBaselinePublicationRealKafkaTest.requireSdk();
        final var endpoint = System.getenv("NEREUS_DELAY_OXIA_ENDPOINT");
        if (endpoint == null || endpoint.isBlank()) {
            throw new IllegalStateException("real Oxia is required for Native successor leases");
        }
        final String namespace = System.getenv().getOrDefault("NEREUS_DELAY_OXIA_NAMESPACE", "default");
        final String prefix = "target-native-successor/" + UUID.randomUUID();
        final var config = ShardStoreConfig.defaults(directory.resolve("same-open-store"));
        final var shard = new TargetProtocolStoreTestFixture().scope.shard();
        try (var broker = new TargetBaselineKafkaBroker(
                required("kafkaBootstrap"), required("kafkaSourceTopic"), required("kafkaTargetTopic"), shard)) {
            final var prior = admitUnderOriginalOwner(broker, config, endpoint, namespace, prefix);
            try (var session = connect(endpoint, namespace, "successor", prefix);
                    var resources = WorkerRuntimeTestSupport.openWithSyntheticObservation(config);
                    var store = ShardStore.openTarget(config, shard, resources)) {
                final var leases = new OxiaOwnerLeaseStore(session.backend());
                assertFalse(java.util.Arrays.equals(prior.lease().sessionIdentity(), session.sessionIdentity()));
                assertTrue(leases.current(shard).isEmpty(), "old Oxia session must remove its ephemeral lease");
                assertEquals(
                        RecoveryInstallPhase.OPEN,
                        store.recoveryMetadata().installState().phase());
                assertNull(store.recoveryMetadata().checkpointId());
                assertEquals(prior.source(), store.appliedShardLogPosition());
                assertArrayEquals(prior.storeIncarnation(), store.metadata().storeIncarnation());
                final var barrier = broker.requireOriginalAndCaptureBarrier(prior.admission(), prior.source());
                assertEquals(prior.source().offset() + 1, barrier.exclusiveOffset());
                final var assignment = new SourceAssignment(shard, bytes(32, 0xa8), 2, barrier);
                final var lease = leases.acquire(
                                assignment,
                                "native-successor",
                                session.sessionIdentity(),
                                System.currentTimeMillis(),
                                120_000)
                        .orElseThrow();
                assertEquals(prior.lease().ownerEpoch() + 1, lease.ownerEpoch());
                final TargetStoreBackend.ReadAuthority readWhileAcquiring =
                        (metadata, scope) -> leaseGuard(leases, lease, store, false);
                final var reopened = TargetStoreBootstrap.reopen(
                        store,
                        prior.fixture().scope,
                        WRITES,
                        budget(),
                        readWhileAcquiring,
                        new TargetCheckpointRootVerifier.LedgerAuditLimits(8192, 32L << 20, 32_768, 64L << 20));
                final var active = TargetWorkerOwnerActivation.activate(
                        reopened, store, assignment, lease, leases, System::currentTimeMillis);
                try {
                    final var hold = appendRecoveryUnknown(broker, store, reopened.backend(), prior, leases, active);
                    final var admission = com.nereusstream.delay.protocol.TargetPublishAdmissionBody.decode(
                            prior.admission().canonicalBody());
                    System.out.printf(
                            "Native recovery K1 offset %d→%d, Oxia epoch %d→%d, original policy revision %d: "
                                    + "exact lease authors accepted, rehashed token rejected; UNCERTAIN/UNKNOWN, "
                                    + "inflight=1, executionBytes=%d retained; repeated same position wrote 0%n",
                            prior.source().offset(),
                            hold.source().offset(),
                            prior.lease().ownerEpoch(),
                            active.ownerEpoch(),
                            admission.nativePublication().policyHead().oxiaVersion(),
                            prior.attempt().executionBytes());
                } finally {
                    assertTrue(leases.release(active));
                }
            }
        }
    }

    private static Prior admitUnderOriginalOwner(
            TargetBaselineKafkaBroker broker, ShardStoreConfig config, String endpoint, String namespace, String prefix)
            throws Exception {
        final var artifacts = ArtifactGenerationSet.current(1, PulsarSourceLock.digest(), bytes(32, 0x7e));
        final var activated = new AtomicReference<OwnerLease>();
        try (var session = connect(endpoint, namespace, "original", prefix);
                var policy = new TargetNativePublicationTestPolicy(artifacts, endpoint, namespace)) {
            final var leases = new OxiaOwnerLeaseStore(session.backend());
            final var source = new TargetBaselinePublicationFixture.Source() {
                @Override
                public KafkaSourcePosition append(SystemMutation mutation) throws Exception {
                    final var lease = activated.get();
                    if (mutation.type() == SystemMutationType.TARGET_PUBLISH_ADMISSION) {
                        requirePublishWriter(leases, lease, mutation);
                    } else if (lease != null) {
                        requireCurrent(leases, lease);
                    }
                    return broker.append(mutation);
                }

                @Override
                public KafkaSourcePosition append(PreparedCommand command) throws Exception {
                    requireCurrent(leases, activated.get());
                    return broker.append(command);
                }
            };
            final var physical = CanonicalTargetPartition.decode(vector("target-compatibility", "pulsar.target"));
            final var managed = TargetDispatchCompatibility.decode(
                            vector("target-compatibility", "pulsar.journal.dispatch"))
                    .capability();
            try (var state = TargetBaselinePublicationFixture.openNative(
                    config.rootPath(), physical, artifacts, source, managed, policy, (store, root, image, rootAt) -> {
                        final var barrier = broker.requireOriginalAndCaptureBarrier(image, rootAt);
                        assertEquals(rootAt.offset() + 1, barrier.exclusiveOffset());
                        final var assignment = new SourceAssignment(rootAt.shardId(), bytes(32, 0xa7), 1, barrier);
                        final var lease = leases.acquire(
                                        assignment,
                                        "native-original",
                                        session.sessionIdentity(),
                                        System.currentTimeMillis(),
                                        120_000)
                                .orElseThrow();
                        activated.set(TargetWorkerOwnerActivation.activate(
                                root, store, assignment, lease, leases, System::currentTimeMillis));
                        return identity(activated.get(), 0xbc);
                    })) {
                final var lease = activated.get();
                requireCurrent(leases, lease);
                final var hashed = new OwnerIdentity(
                        bytes(16, 0xbb), bytes(16, 0xbc), lease.ownerEpoch(), Bytes.sha256(lease.leaseToken()));
                assertFalse(lease.matchesTargetPublishOwner(hashed), "writer must reject a rehashed lease token");
                final var admitted = state.admit(System.currentTimeMillis());
                assertEquals(5, admitted.body().bodyVersion());
                assertEquals(identity(lease, 0xbc), admitted.body().owner());
                assertEquals(lease.ownerEpoch(), state.store().runtimeMetadata().lastOpenedOwnerEpoch());
                assertEquals(
                        CurrentSendWorkKind.PUBLISHING,
                        admitted.message().runtime().currentWorkKind());
                assertEquals(
                        TargetQuotaAttemptBudget.Phase.ADMITTED,
                        state.attemptBudget().phase());
                assertNull(state.outcome());
                requireCurrent(leases, lease);
                broker.closeSourceWriter();
                return new Prior(
                        state.fixture(),
                        state.retryPolicy(),
                        state.admission(),
                        state.admissionSource(),
                        state.attemptBudget(),
                        lease,
                        state.store().metadata().storeIncarnation());
            }
        }
    }

    static RecoveryHold appendRecoveryUnknown(
            TargetBaselineKafkaBroker broker,
            ShardStore store,
            TargetStoreBackend backend,
            Prior prior,
            OxiaOwnerLeaseStore leases,
            OwnerLease lease)
            throws Exception {
        return appendRecoveryUnknown(broker, store, backend, prior.evidence(), leases, lease);
    }

    static RecoveryHold appendRecoveryUnknown(
            TargetBaselineKafkaBroker broker,
            ShardStore store,
            TargetStoreBackend backend,
            PriorAdmission prior,
            OxiaOwnerLeaseStore leases,
            OwnerLease lease)
            throws Exception {
        final var scope = prior.scope();
        final byte[] lineage = prior.lineage();
        final var originalOwner = com.nereusstream.delay.protocol.TargetPublishAdmissionBody.decode(
                        prior.admission().canonicalBody())
                .owner();
        assertTrue(prior.lease().matchesTargetPublishOwner(originalOwner));
        final var owner = identity(lease, 0xbd, originalOwner.deploymentId());
        final TargetStoreBackend.ReadAuthority reads = (metadata, requested) -> leaseGuard(leases, lease, store, true);
        final var discovery = new TargetPublishRecoveryDiscovery(backend, scope, lineage);
        final var reference = discovery.scan(budget(), null, 2, reads).entries().getFirst();
        assertEquals(prior.source(), reference.source());
        assertEquals(originalOwner, reference.admittedOwner());
        assertArrayEquals(prior.attempt().canonicalBytes(), reference.attempt().canonicalBytes());
        broker.requireOriginalAndCaptureBarrier(prior.admission(), prior.source());
        assertTrue(prior.admission().verifySignature(prior.admissionKey()));
        final var original = reference.requireImage(prior.admission(), prior.source());
        final var admission = new TargetPublishAdmissionStore(backend, scope, lineage, 16, 1, 1)
                .readRecovery(budget(), original, reads);
        final var key = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        final var context = holdContext(admission, prior.policy());
        final var signer = new TargetPublishOutcomeMutationFactory(2, key.getPrivate(), at -> {
            assertEquals(context.observedAt(), at);
            requireCurrent(leases, lease);
        });
        final var image = signer.createRecoveryUnknown(admission, owner, context);
        final var hold = PublishOutcomeBody.decode(image.canonicalBody());
        assertEquals(owner, AuthorIdentity.decode(image.authorIdentity()).asOwnerIdentity());
        assertTrue(image.verifySignature(key.getPublic()));
        assertEquals(3, hold.sideEffect());
        assertEquals(4, hold.disposition());
        assertEquals(5, hold.retryDecision().kind());
        assertFalse(hold.retryDecision().hasNextRetryAt());
        assertEquals(0, hold.evidence().length);
        assertArrayEquals(context.transfer(), hold.transfer());
        requireCurrent(leases, lease);
        final var at = broker.appendRecovery(image, () -> requirePublishWriter(leases, lease, image));
        assertEquals(prior.source().offset() + 1, at.offset());
        assertEquals(
                at.offset() + 1,
                broker.requireOriginalAndCaptureBarrier(image, at).exclusiveOffset());
        requireCurrent(leases, lease);

        final TargetStoreBackend.CommitAuthority writes = (metadata, requested, mutation) -> {
            assertEquals(scope, requested);
            assertArrayEquals(prior.storeIncarnation(), metadata.storeIncarnation());
            assertEquals(at, mutation.quota().counters().mutation().source());
            return leaseGuard(leases, lease, store, true);
        };
        final var outcomes = new TargetPublishOutcomeStore(backend, scope, lineage, 16, 1, 1);
        final var authorization = new TargetPublishOutcomeVerifier.Authorization(
                key.getPublic(),
                ProtocolTuple.currentSystemMutation(),
                owner,
                1,
                1_000,
                30_000,
                (exactScope, exactAuthor, exactPosition, time) -> scope.equals(exactScope)
                        && owner.equals(exactAuthor.asOwnerIdentity())
                        && at.equals(exactPosition)
                        && context.observedAt().equals(time),
                new TargetPublishOutcomeVerifier.RetryContext(original, original, prior.policy()));
        final var prepared = outcomes.prepareFirst(budget(), image, at, (requested, author, actual, position) -> {
            assertEquals(scope, requested);
            assertEquals(owner, author.asOwnerIdentity());
            assertArrayEquals(image.encodeFrame(), actual.encodeFrame());
            assertEquals(at, position);
            assertEquals(lease.ownerEpoch(), store.runtimeMetadata().lastOpenedOwnerEpoch());
            return authorization;
        });
        final long priorSequence = store.shardMutationSequence();
        final var applied = outcomes.commit(prepared, writes);
        assertEquals(ApplyStatus.APPLIED, applied.applyStatus());
        assertEquals(StableCode.RECOVERY_FIRST_SEND_UNCERTAIN, applied.stableCode());
        assertEquals(at, store.appliedShardLogPosition());
        assertEquals(priorSequence + 1, store.shardMutationSequence());
        assertSystemResult(store, image, at, StableCode.RECOVERY_FIRST_SEND_UNCERTAIN);
        requireUnknown(store, prior, at);
        assertTrue(discovery.scan(budget(), null, 2, reads).entries().isEmpty());

        final long after = store.latestSequenceNumber();
        final var replay = new TargetSystemReplayStore(backend, scope, lineage, 16, 1);
        final var replayed = replay.commit(
                replay.prepareIfPresent(budget(), image, at).orElseThrow(),
                (metadata, requested, mutation) -> {
                    throw new AssertionError("same Source position cannot write");
                },
                reads);
        assertArrayEquals(applied.encode(), replayed.encode());
        assertEquals(after, store.latestSequenceNumber());
        requireCurrent(leases, lease);
        return new RecoveryHold(image, at, authorization);
    }

    private static void requireUnknown(ShardStore store, PriorAdmission prior, KafkaSourcePosition at) {
        final var before = prior.attempt();
        final var after = TargetQuotaAttemptBudget.decode(TargetValueEnvelope.decode(
                        store.get(ColumnFamily.META, before.key()), TargetQuotaAttemptBudget.VALUE_TYPE)
                .payload());
        assertEquals(TargetQuotaAttemptBudget.Phase.UNKNOWN, after.phase());
        assertEquals(at, after.mutation().source());
        assertArrayEquals(before.publishAttemptId(), after.publishAttemptId());
        assertEquals(before.commitment(), after.commitment());
        assertEquals(before.allocated(), after.allocated());
        assertEquals(before.effectiveCharge(), after.effectiveCharge());
        assertEquals(1, after.effectiveCharge().amount(CapacityDimension.INFLIGHT_MESSAGES));
        assertEquals(before.executionBytes(), after.executionBytes());
        final var message = TargetMessageRecord.decode(TargetValueEnvelope.decode(
                        store.get(
                                ColumnFamily.ID,
                                TargetKeyCodec.message(before.locator().messageId())),
                        TargetMessageRecord.VALUE_TYPE)
                .payload());
        assertEquals(GenerationAggregateState.UNCERTAIN, message.aggregateState());
        assertEquals(CurrentSendWorkKind.NONE, message.runtime().currentWorkKind());
        final var original = com.nereusstream.delay.protocol.TargetPublishAdmissionBody.decode(
                        prior.admission().canonicalBody())
                .obligation();
        assertEquals(prior.lease().ownerEpoch(), original.ownerEpoch());
        assertEquals(List.of(original.uncertain()), message.runtime().attemptObligations());
        final var queue = TargetQueueState.decode(TargetValueEnvelope.decode(
                        store.get(
                                ColumnFamily.META,
                                TargetKeyCodec.state(before.locator().target())),
                        TargetQueueState.VALUE_TYPE)
                .payload());
        for (var domain : queue.domains()) {
            assertNull(domain.ordinaryHead());
            assertNull(domain.nativeHead());
        }
    }

    private static OutcomeContext holdContext(
            TargetPublishAdmissionStore.Recovery admission, RetryPolicySemantic policy) {
        final var body = admission.body();
        final long first = body.decisionTime().latestEpochMs();
        final var now = clock(Math.max(System.currentTimeMillis(), first));
        final long expiry = body.nativePublication() == null
                ? body.publication().expireAtEpochMs()
                : body.nativePublication().expireAtEpochMs();
        final byte[] transfer = new PublishAdmissionBody.ChargeVector(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)
                .canonicalBytes();
        final byte[] retry = CanonicalProtobuf.message(out -> {
            CanonicalProtobuf.uint32(out, 1, 5);
            CanonicalProtobuf.bytes(out, 2, policy.ref().canonicalBytes());
            CanonicalProtobuf.uint32(out, 3, body.attemptNo());
            CanonicalProtobuf.int64(out, 4, first);
            CanonicalProtobuf.int64(out, 5, Math.min(expiry, Math.addExact(first, policy.maxRetryDurationMs())));
            CanonicalProtobuf.uint32(out, 7, 1);
            CanonicalProtobuf.uint32(out, 8, StableCode.RECOVERY_FIRST_SEND_UNCERTAIN.wireValue());
            CanonicalProtobuf.uint32(out, 9, RetryJitter.MESSAGE_PUBLISH);
        });
        return new OutcomeContext(body.retryUntilEpochMs(), 4, transfer, now, retry);
    }

    static OxiaSyncOwnerLeaseBackend.ClientHandle connect(
            String endpoint, String namespace, String worker, String prefix) throws Exception {
        return OxiaSyncOwnerLeaseBackend.connect(
                endpoint, namespace, worker + '-' + UUID.randomUUID(), Duration.ofSeconds(15), prefix);
    }

    static OwnerIdentity identity(OwnerLease lease, int worker) {
        return identity(lease, worker, bytes(16, 0xbb));
    }

    static OwnerIdentity identity(OwnerLease lease, int worker, byte[] deployment) {
        return new OwnerIdentity(deployment, bytes(16, worker), lease.ownerEpoch(), lease.leaseToken());
    }

    static void requirePublishWriter(OxiaOwnerLeaseStore leases, OwnerLease lease, SystemMutation image) {
        requireCurrent(leases, lease);
        assertEquals(ShardLifecycleState.ACTIVE_FOR_COMMANDS, lease.state());
        assertEquals(lease.shardId(), image.shardId());
        final var author = AuthorIdentity.decode(image.authorIdentity());
        assertEquals(AuthorIdentity.Kind.OWNER, author.kind());
        assertTrue(
                lease.matchesTargetPublishOwner(author.asOwnerIdentity()),
                "signed Source author must carry the current lease epoch and exact fencing bytes");
    }

    static void requireCurrent(OxiaOwnerLeaseStore leases, OwnerLease expected) {
        final var current = leases.current(expected.shardId()).orElseThrow();
        assertTrue(current.sameIdentity(expected));
        assertEquals(expected.state(), current.state());
        assertTrue(current.validAt(System.currentTimeMillis()));
    }

    static TargetStoreBackend.CommitGuard leaseGuard(
            OxiaOwnerLeaseStore leases, OwnerLease expected, ShardStore store, boolean active) {
        requireCurrent(leases, expected);
        return new TargetStoreBackend.CommitGuard() {
            @Override
            public void requireCurrent() {
                assertTrue(expected.validAt(System.currentTimeMillis()));
                if (active) {
                    assertEquals(ShardLifecycleState.ACTIVE_FOR_COMMANDS, expected.state());
                    assertEquals(expected.ownerEpoch(), store.runtimeMetadata().lastOpenedOwnerEpoch());
                }
            }

            @Override
            public void close() {}
        };
    }

    record RecoveryHold(
            SystemMutation mutation,
            KafkaSourcePosition source,
            TargetPublishOutcomeVerifier.Authorization authorization) {}

    record Prior(
            TargetProtocolStoreTestFixture fixture,
            RetryPolicySemantic policy,
            SystemMutation admission,
            KafkaSourcePosition source,
            TargetQuotaAttemptBudget attempt,
            OwnerLease lease,
            byte[] storeIncarnation) {
        PriorAdmission evidence() {
            return new PriorAdmission(
                    fixture.scope,
                    fixture.lineage,
                    fixture.keys.getPublic(),
                    policy,
                    admission,
                    source,
                    attempt,
                    lease,
                    storeIncarnation);
        }
    }

    record PriorAdmission(
            TargetQuotaScope scope,
            byte[] lineage,
            PublicKey admissionKey,
            RetryPolicySemantic policy,
            SystemMutation admission,
            KafkaSourcePosition source,
            TargetQuotaAttemptBudget attempt,
            OwnerLease lease,
            byte[] storeIncarnation) {}
}
