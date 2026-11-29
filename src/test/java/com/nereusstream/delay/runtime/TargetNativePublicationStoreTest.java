package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.assertSystemResult;
import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.clock;
import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.vector;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.budget;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.bytes;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.guard;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;
import com.nereusstream.delay.ownership.TargetChannelControlMutationFactory;
import com.nereusstream.delay.ownership.TargetPublishAdmissionMutationFactory;
import com.nereusstream.delay.protocol.ArtifactGenerationSet;
import com.nereusstream.delay.protocol.CanonicalTargetPartition;
import com.nereusstream.delay.protocol.CapacityDimension;
import com.nereusstream.delay.protocol.CapacityVector;
import com.nereusstream.delay.protocol.ControlAuthorizationContext;
import com.nereusstream.delay.protocol.ControlRole;
import com.nereusstream.delay.protocol.ControlRoleSet;
import com.nereusstream.delay.protocol.CredentialUseLease;
import com.nereusstream.delay.protocol.DeliveryCapabilitySemantic;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.OwnerIdentity;
import com.nereusstream.delay.protocol.ProtocolTuple;
import com.nereusstream.delay.protocol.PulsarSourceLock;
import com.nereusstream.delay.protocol.StableCode;
import com.nereusstream.delay.protocol.TargetChannelControlRequest;
import com.nereusstream.delay.protocol.TargetChannelIdentity;
import com.nereusstream.delay.protocol.TargetDispatchCompatibility;
import com.nereusstream.delay.scheduler.TargetNativePolicyChecks;
import com.nereusstream.delay.semantic.TargetNativePolicyAuthority;
import com.nereusstream.delay.store.ColumnFamily;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.ShardStoreConfig;
import com.nereusstream.delay.store.TargetCheckpointRootVerifier;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.store.TargetValueEnvelope;
import com.nereusstream.delay.store.WorkerRuntimeTestSupport;
import java.nio.file.Path;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Native v5 first application and Store ownership revalidation before any physical SEND. */
class TargetNativePublicationStoreTest {
    @TempDir
    Path directory;

    @Test
    @Tag("real-service")
    void signedNativeAdmissionRevalidatesItsFrozenFirstOwnership() throws Exception {
        final String endpoint = System.getenv("NEREUS_DELAY_OXIA_ENDPOINT");
        assumeTrue(endpoint != null && !endpoint.isBlank(), "requires the disposable Oxia current-head service");
        final String configuredNamespace = System.getenv("NEREUS_DELAY_OXIA_NAMESPACE");
        final String namespace =
                configuredNamespace == null || configuredNamespace.isBlank() ? "default" : configuredNamespace;
        final long now = 1_030_000;
        final long base = now - TargetNativePublicationTestPolicy.LEAD;
        final long deliverAt = now + TargetNativePublicationTestPolicy.LEAD;
        final var fixture = new TargetProtocolStoreTestFixture(now + 240_000, now + 240_000);
        final var positions = new TargetStoreHeadMeasurement.LocalSource(fixture.origin, now);
        final var physical = CanonicalTargetPartition.decode(vector("target-compatibility", "pulsar.target"));
        final DeliveryCapabilitySemantic capability = TargetDispatchCompatibility.decode(
                        vector("target-compatibility", "pulsar.journal.dispatch"))
                .capability();
        final var profiles = TargetBaselinePublicationFixture.queueProfiles(
                physical, fixture.scope.shard(), capability, "member", TargetNativePublicationTestPolicy.LEAD_CAP);
        final var artifacts = ArtifactGenerationSet.current(1, PulsarSourceLock.digest(), bytes(32, 0x7e));
        final var actor = new ControlAuthorizationContext(
                fixture.actor.actorIdHash(),
                ControlRoleSet.of(ControlRole.TENANT_POLICY_ADMINISTRATOR, ControlRole.PLATFORM_OPERATOR),
                fixture.actor.tenantResourceScopeHash());
        final var owner = new OwnerIdentity(bytes(16, 0xd1), bytes(16, 0xd2), 1, bytes(32, 0xd3));
        final var config = ShardStoreConfig.defaults(directory);
        final var time = clock(now);
        final TargetStoreBackend.ReadAuthority readAuthority = (metadata, scope) -> guard();
        try (var resources = WorkerRuntimeTestSupport.openWithSyntheticObservation(config);
                var policy = new TargetNativePublicationTestPolicy(artifacts, endpoint, namespace)) {
            final TargetChannelIdentity channel;
            final KafkaSourcePosition channelAt;
            final TargetClaimRecord claim;
            final TargetNativePolicyAuthority currentPolicy;
            final TargetNativePolicyAuthority.Publication current;
            try (var store = ShardStore.createTarget(config, fixture.scope.shard(), resources)) {
                final var rootAt = positions.append(fixture.rootOperation.mutation());
                final var backend = fixture.bootstrap(
                                store, new TargetStoreBackend.WriteLimits(128, 4 << 20), rootAt, fixture.rootScopeProof)
                        .backend();
                final var queue = TargetBaselinePublicationFixture.createQueue(
                        fixture,
                        backend,
                        store,
                        actor,
                        physical,
                        profiles.dispatch(),
                        profiles.controls(),
                        profiles.destination(),
                        profiles.capability(),
                        positions,
                        rootAt,
                        base,
                        240_000,
                        deliverAt - base,
                        240_000,
                        null,
                        TargetBaselinePublicationFixture.defaultQueueSeed(fixture),
                        policy);
                final var template = TargetBaselinePublicationFixture.channel(
                        fixture,
                        profiles.destination(),
                        profiles.dispatch(),
                        profiles.controls(),
                        queue.allocation(),
                        1);
                final var old = template.credentialLease();
                channel = new TargetChannelIdentity(
                        template.context(),
                        new CredentialUseLease(
                                old.profile(),
                                old.kind(),
                                old.holderScopeDigest(),
                                old.secretGeneration(),
                                old.credentialBindingDigest(),
                                old.resolvedCredentialFingerprintDigest(),
                                clock(now - 10),
                                fixture.sourceRetryUntil,
                                old.protectionRevision()));
                final var factory = new TargetChannelControlMutationFactory(1, fixture.keys.getPrivate(), 1, 1 << 20);
                final var create = TargetBaselinePublicationFixture.prepare(
                        factory, fixture, actor, TargetChannelControlRequest.create(channel, owner), 0x91);
                channelAt = positions.append(create.mutation());
                TargetBaselinePublicationFixture.apply(
                        new TargetChannelControlStore(backend, fixture.scope, fixture.lineage, 16, 1),
                        store,
                        create,
                        channelAt,
                        TargetBaselinePublicationFixture.channelAuthority(
                                fixture,
                                actor,
                                owner,
                                physical,
                                profiles.dispatch(),
                                profiles.controls(),
                                profiles.destination(),
                                rootAt,
                                channel),
                        owner,
                        StableCode.OK,
                        8);

                final var heads = new TargetQueueSnapshotReader(backend, 1);
                final var target =
                        heads.readTarget(budget(), physical.id(), readAuthority).orElseThrow();
                final var domain = target.queue().domains().getFirst();
                final var head = domain.nativeHead();
                assertNotNull(head, "the signed Native member must be used by the production Schedule");
                assertEquals(queue.command().delayMessageId(), head.messageId());
                assertEquals(deliverAt, domain.ordinaryHead().timeEpochMs());
                final var cost =
                        new TargetHeadCostProbe(backend, fixture.scope, 1).probe(budget(), head, readAuthority);
                final var intent = cost.nativeProjection();
                assertEquals(policy.scope(), intent.scope());
                currentPolicy = policy.currentPolicy();
                current = currentPolicy.requireCurrent(policy.scope().digest());
                final var decision = TargetNativePolicyChecks.resolve(
                        policy.scope(),
                        true,
                        deliverAt,
                        intent.work().ordinaryEligibilityAtEpochMs(),
                        current,
                        policy.trust(),
                        channelAt,
                        time);
                assertEquals(TargetNativePolicyChecks.Action.NATIVE_CANDIDATE, decision.action(), decision.toString());
                assertEquals(now, decision.nativeActionAtEpochMs());
                assertTrue(time.latestEpochMs() < deliverAt);
                final var claims = new TargetClaimStore(backend, fixture.scope, fixture.lineage, 1, (kind, delta) -> {
                    assertEquals(TargetQuotaDelta.LocalClaimKind.CLAIM, kind);
                    assertEquals(channelAt, delta.mutation().source());
                });
                final long beforeRejected = store.latestSequenceNumber();
                final var wrongSnapshot = assertThrows(
                        IllegalStateException.class,
                        () -> claims.prepareClaim(
                                budget(),
                                head,
                                owner,
                                now,
                                now + 10_000,
                                cost.executionBytes(),
                                bytes(32, 0x94),
                                policy.unactivatedHead()));
                assertEquals("Native Claim changes its retained snapshot/head reference", wrongSnapshot.getMessage());
                assertEquals(beforeRejected, store.latestSequenceNumber());
                final var prepared = claims.prepareClaim(
                        budget(),
                        head,
                        owner,
                        now,
                        now + 10_000,
                        cost.executionBytes(),
                        bytes(32, 0x95),
                        decision.policyHeadRef());
                claims.commit(prepared, (a, b, c) -> guard());
                assertEquals(channelAt, store.appliedShardLogPosition());

                assertNull(
                        store.get(ColumnFamily.META, current.head().snapshot().encodedKey()));
                claim = prepared.claim();
            }
            try (var reopened = ShardStore.openTarget(config, fixture.scope.shard(), resources)) {
                final long beforeAudit = reopened.latestSequenceNumber();
                final var reopenedRoot = TargetStoreBootstrap.reopen(
                        reopened,
                        fixture.scope,
                        new TargetStoreBackend.WriteLimits(128, 4 << 20),
                        budget(),
                        readAuthority,
                        new TargetCheckpointRootVerifier.LedgerAuditLimits(4096, 32L << 20, 16_384, 32L << 20));
                assertEquals(beforeAudit, reopened.latestSequenceNumber());
                assertEquals(channelAt, reopened.appliedShardLogPosition());
                assertArrayEquals(
                        claim.canonicalBytes(),
                        TargetValueEnvelope.decode(
                                        reopened.get(ColumnFamily.INFLIGHT, claim.key()), TargetClaimRecord.VALUE_TYPE)
                                .payload());
                final var admissions = new TargetPublishAdmissionStore(
                        reopenedRoot.backend(), fixture.scope, fixture.lineage, 16, 1, 1);
                final var amounts = new long[CapacityDimension.COUNT];
                amounts[CapacityDimension.RESULT_BYTES.wireValue() - 1] = 64 << 10;
                final var body = admissions.prepareBody(
                        budget(),
                        claim,
                        channel,
                        profiles.capability().ref(),
                        artifacts.setDigest(),
                        fixture.sourceRetryUntil,
                        new CapacityVector(amounts),
                        CapacityVector.empty(),
                        time,
                        currentPolicy,
                        readAuthority);
                assertEquals(5, body.bodyVersion());
                assertEquals(now, body.nativePublication().actionAtEpochMs());
                assertEquals(deliverAt, body.nativePublication().deliverAtEpochMs());
                final var signed =
                        new TargetPublishAdmissionMutationFactory(1, fixture.keys.getPrivate(), 1 << 20).sign(body);
                final var admissionAt = positions.append(signed);
                final var result = admissions.commit(
                        admissions.prepareFirst(budget(), signed, admissionAt, (scope, author, image, position) -> {
                            assertEquals(fixture.scope, scope);
                            assertEquals(owner, author.asOwnerIdentity());
                            assertEquals(admissionAt, position);
                            assertArrayEquals(signed.encodeFrame(), image.encodeFrame());
                            return new TargetPublishAdmissionVerifier.Authorization(
                                    fixture.keys.getPublic(),
                                    ProtocolTuple.targetNativeMaterializedPublishAdmission(),
                                    1,
                                    1_000,
                                    30_000,
                                    (bound, writer, at, evidence) -> admissionAt.equals(at) && time.equals(evidence),
                                    (materialized, at) -> {
                                        assertEquals(admissionAt, at);
                                        assertArrayEquals(body.canonicalBytes(), materialized.canonicalBytes());
                                        materialized.channel().requireExactFrozenIdentity(channel);
                                    },
                                    currentPolicy);
                        }),
                        (a, b, c) -> guard());
                assertEquals(StableCode.OK, result.stableCode());
                assertEquals(ApplyStatus.APPLIED, result.applyStatus());
                assertSystemResult(reopened, signed, admissionAt);
                final var applied = admissions.readApplied(budget(), signed, readAuthority);
                assertArrayEquals(body.canonicalBytes(), applied.body().canonicalBytes());
                assertEquals(admissionAt, applied.source());
                assertEquals(
                        CurrentSendWorkKind.PUBLISHING,
                        applied.message().runtime().currentWorkKind());
                assertEquals(
                        current.head().snapshot(),
                        applied.body().nativePublication().policySnapshot());
                assertTrue(applied.message().runtime().attemptObligations().contains(body.obligation()));
                final long sequence = reopened.latestSequenceNumber();
                admissions.requireNativeOwnership(budget(), applied, clock(now + 2), readAuthority);
                assertEquals(sequence, reopened.latestSequenceNumber());
                System.out.printf(
                        "policy_revision=%d, claim_version=%d, admission_version=%d, admission_offset=%d%n",
                        current.revision(), claim.version(), body.bodyVersion(), admissionAt.offset());
                System.out.printf(
                        "action_at=%d, deliver_at=%d, work=%s, ownership_sequence_delta=%d%n",
                        now,
                        deliverAt,
                        applied.message().runtime().currentWorkKind(),
                        reopened.latestSequenceNumber() - sequence);
            }
        }
    }
}
