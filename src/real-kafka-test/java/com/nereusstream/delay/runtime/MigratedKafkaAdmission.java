package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.assertSystemResult;
import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.clock;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.budget;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.adapter.TargetOrdinaryPublishRequest;
import com.nereusstream.delay.ownership.ControlTargetRegistrationAuthority;
import com.nereusstream.delay.ownership.InMemoryControlTargetRegistrationAuthority;
import com.nereusstream.delay.ownership.TargetChannelControlMutationFactory;
import com.nereusstream.delay.ownership.TargetPublishAdmissionMutationFactory;
import com.nereusstream.delay.protocol.ArtifactGenerationSet;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CanonicalTargetPartition;
import com.nereusstream.delay.protocol.CapacityDimension;
import com.nereusstream.delay.protocol.CapacityVector;
import com.nereusstream.delay.protocol.ChannelKind;
import com.nereusstream.delay.protocol.ControlAuthorizationContext;
import com.nereusstream.delay.protocol.ControlOperationAuthorization;
import com.nereusstream.delay.protocol.ControlRole;
import com.nereusstream.delay.protocol.ControlRoleSet;
import com.nereusstream.delay.protocol.CredentialUseKind;
import com.nereusstream.delay.protocol.CredentialUseLease;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.OutcomeCapability;
import com.nereusstream.delay.protocol.ProfileSemanticEnvelope;
import com.nereusstream.delay.protocol.ProtocolTuple;
import com.nereusstream.delay.protocol.ShardSubject;
import com.nereusstream.delay.protocol.StableCode;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.TargetChannelControlRequest;
import com.nereusstream.delay.protocol.TargetChannelIdentity;
import com.nereusstream.delay.protocol.TargetControlScope;
import com.nereusstream.delay.protocol.TargetDispatchCompatibility;
import com.nereusstream.delay.protocol.TargetQuotaAttemptBudget;
import com.nereusstream.delay.protocol.TargetQuotaClaimCharge;
import com.nereusstream.delay.protocol.TargetQuotaScope;
import com.nereusstream.delay.store.ColumnFamily;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.TargetKeyCodec;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.store.TargetValueEnvelope;
import com.nereusstream.delay.transport.TargetBaselineKafkaBroker;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.util.List;
import java.util.function.BiConsumer;

/** A recovered K1 Claim and its two real Source records. Registration, credentials and clocks are local test inputs. */
public final class MigratedKafkaAdmission {
    private final TargetStoreBackend backend;
    private final TargetStoreBackend.ReadAuthority reads;
    private final TargetPublishAdmissionStore admissions;
    private final byte[] lineage;
    private final TargetChannelIdentity channel;
    private final ArtifactGenerationSet artifacts = TargetBaselinePublicationRealKafkaTest.artifacts();
    private final KeyPair keys;
    private final SystemMutation admission;
    private final KafkaSourcePosition admissionSource;
    private final TargetPublishAdmissionVerifier.Authorization authorization;

    TargetPublishAdmissionVerifier.Authorization originalAuthorization() {
        return authorization;
    }

    public static MigratedKafkaAdmission admit(
            TargetBaselineKafkaBroker broker,
            ShardStore store,
            TargetStoreBackend backend,
            TargetQuotaScope scope,
            byte[] lineage,
            TargetClaimRecord claim,
            ProfileSemanticEnvelope destination,
            ProfileSemanticEnvelope capability,
            Runnable guard,
            BiConsumer<SystemMutation, KafkaSourcePosition> shadow)
            throws Exception {
        return admit(
                broker, broker.target(), store, backend, scope, lineage, claim, destination, capability, guard, shadow);
    }

    static MigratedKafkaAdmission admit(
            TargetBaselineKafkaBroker broker,
            CanonicalTargetPartition physical,
            ShardStore store,
            TargetStoreBackend backend,
            TargetQuotaScope scope,
            byte[] lineage,
            TargetClaimRecord claim,
            ProfileSemanticEnvelope destination,
            ProfileSemanticEnvelope capability,
            Runnable guard,
            BiConsumer<SystemMutation, KafkaSourcePosition> shadow)
            throws Exception {
        guard.run();
        backend.requireStore(store);
        assertFalse(claim.selected().nativeCandidate());
        assertArrayEquals(store.metadata().storeIncarnation(), claim.storeIncarnation());
        assertEquals(claim.creation().source(), store.appliedShardLogPosition());
        assertEquals(3, ((KafkaSourcePosition) claim.creation().source()).offset());
        final var charge = TargetQuotaClaimCharge.decode(TargetValueEnvelope.decode(
                        store.get(ColumnFamily.META, claim.chargeKey()), TargetQuotaClaimCharge.VALUE_TYPE)
                .payload());
        claim.requireCharge(charge);
        assertArrayEquals(lineage, charge.recoveryLineage());
        final var state = new MigratedKafkaAdmission(
                broker, physical, store, backend, scope, lineage, claim, destination, capability, guard, shadow);
        assertNull(store.get(ColumnFamily.INFLIGHT, claim.key()));
        assertNull(store.get(ColumnFamily.META, claim.chargeKey()));
        final var applied = state.currentApplied();
        final var key = Bytes.concat(
                new byte[] {TargetKeyCodec.QUOTA_ATTEMPT_BUDGET_TAG, TargetKeyCodec.KEY_FORMAT},
                applied.body().publishAttemptId());
        final var attempt = TargetQuotaAttemptBudget.decodeForStore(
                key,
                TargetValueEnvelope.decode(store.get(ColumnFamily.META, key), TargetQuotaAttemptBudget.VALUE_TYPE)
                        .payload(),
                scope.shard());
        assertEquals(TargetQuotaAttemptBudget.Phase.ADMITTED, attempt.phase());
        assertEquals(charge.primaryIdentity(), attempt.primaryIdentity());
        assertEquals(charge.tenantIdentity(), attempt.tenantIdentity());
        assertEquals(charge.accounting(), attempt.accounting());
        assertEquals(charge.executionBytes(), attempt.executionBytes());
        assertArrayEquals(lineage, attempt.recoveryLineage());
        guard.run();
        return state;
    }

    private MigratedKafkaAdmission(
            TargetBaselineKafkaBroker broker,
            CanonicalTargetPartition physical,
            ShardStore store,
            TargetStoreBackend backend,
            TargetQuotaScope scope,
            byte[] lineage,
            TargetClaimRecord claim,
            ProfileSemanticEnvelope destination,
            ProfileSemanticEnvelope capability,
            Runnable guard,
            BiConsumer<SystemMutation, KafkaSourcePosition> shadow)
            throws Exception {
        this.backend = backend;
        this.lineage = Bytes.copy(lineage);
        reads = (metadata, actual) -> {
            assertEquals(scope, actual);
            assertArrayEquals(claim.storeIncarnation(), metadata.storeIncarnation());
            assertArrayEquals(store.metadata().dbIdentity(), metadata.dbIdentity());
            return new TargetStoreBackend.CommitGuard() {
                @Override
                public void requireCurrent() {
                    guard.run();
                }

                @Override
                public void close() {}
            };
        };
        final TargetStoreBackend.CommitAuthority writes = (metadata, actual, mutation) -> {
            assertEquals(scope, mutation.quota().shardScope());
            return reads.acquire(metadata, actual);
        };
        final var dispatch = TargetDispatchCompatibility.fromProfiles(physical, destination, capability);
        final var controls = new TargetControlScope(dispatch.target(), scope.shard(), List.of(), List.of());
        final var locator = claim.work().locator();
        assertEquals(physical.id(), locator.target());
        assertEquals(new TargetKeyCodec.Domain(0, 1), locator.domain());
        final boolean managed = dispatch.capability().outcomeCapability() == OutcomeCapability.PULSAR_BROKER_DEDUP;
        final var context = new TargetChannelIdentity.Context(
                scope.shard(),
                physical.id(),
                locator.domain(),
                locator.accountingIncarnation(),
                dispatch.digest(),
                controls.digest(),
                managed ? ChannelKind.PULSAR_DEDUP_PRODUCER : ChannelKind.BASELINE_PRODUCER,
                0,
                1,
                managed ? 1L : null,
                Bytes.sha256(physical.canonicalBytes()));
        final var issued = clock(System.currentTimeMillis());
        final long until = Math.addExact(issued.earliestEpochMs(), 240_000);
        // Both isolated producers have only local credential bindings.
        final byte[] fingerprint = Bytes.sha256(
                Bytes.utf8(managed ? "P1 anonymous fixture" : "K1 anonymous fixture"),
                physical.resource().canonicalBytes());
        channel = new TargetChannelIdentity(
                context,
                new CredentialUseLease(
                        destination.ref(),
                        CredentialUseKind.DESTINATION_CHANNEL,
                        context.credentialHolderScope(),
                        1,
                        Bytes.sha256(destination.ref().canonicalBytes(), dispatch.authorizationScope(), fingerprint),
                        fingerprint,
                        issued,
                        until,
                        1));
        channel.requireProjection(physical, dispatch, controls, destination);
        final var generator = KeyPairGenerator.getInstance("Ed25519");
        final var control = generator.generateKeyPair();
        keys = generator.generateKeyPair();
        final var actor = new ControlAuthorizationContext(
                Bytes.sha256(control.getPublic().getEncoded()),
                ControlRoleSet.of(ControlRole.TENANT_POLICY_ADMINISTRATOR, ControlRole.PLATFORM_OPERATOR),
                scope.tenantScope());
        final var create = TargetChannelControlRequest.create(channel, claim.owner());
        final ControlOperationAuthorization.TargetScopeProof proof =
                prepared -> prepared.request().equals(create.operationRequest())
                        && prepared.targets().size() == 1
                        && prepared.targets().getFirst().shard().equals(new ShardSubject(scope.shard()));
        final var signed = new TargetChannelControlMutationFactory(1, control.getPrivate(), 1, 1 << 20)
                .prepare(Bytes.sha256(channel.digest(), claim.digest()), create, actor, proof, until, until);
        final var registry = new InMemoryControlTargetRegistrationAuthority();
        assertEquals(
                ControlTargetRegistrationAuthority.RegistrationResult.RECORDED, registry.register(signed.control()));
        final var at = broker.appendRecovery(signed.mutation(), guard);
        assertEquals(4, at.offset());
        assertTrue(claim.creation().source().sameSourceIdentity(at));
        final var authority = new TargetChannelControlVerifier.Authority(
                registry,
                (version, source) -> version == 1 && at.equals(source) ? control.getPublic() : null,
                actor,
                proof,
                (actual, source) -> {
                    assertEquals(at, source);
                    assertEquals(claim.owner(), actual.owner());
                    actual.channel().requireExactFrozenIdentity(channel);
                    actual.channel().requireProjection(physical, dispatch, controls, destination);
                },
                1,
                claim.owner());
        final var channels = new TargetChannelControlStore(backend, scope, lineage, 16, 1);
        final var prepared =
                channels.prepareFirst(budget(), signed.control(), signed.mutation(), at, authority, claim.owner());
        assertEquals(StableCode.OK, channels.commit(prepared, writes).stableCode());
        assertSystemResult(store, signed.mutation(), at);
        shadow.accept(signed.mutation(), at);
        guard.run();
        requireChannel();

        admissions = new TargetPublishAdmissionStore(backend, scope, lineage, 16, 1, 1);
        final long[] reserve = new long[CapacityDimension.COUNT];
        reserve[CapacityDimension.RESULT_BYTES.wireValue() - 1] = 64 << 10;
        final var time = clock(System.currentTimeMillis());
        channel.credentialLease().requireActiveAt(time);
        assertTrue(time.earliestEpochMs() >= claim.work().ordinaryEligibilityAtEpochMs());
        assertTrue(time.latestEpochMs() < claim.deadlineEpochMs());
        final var body = admissions.prepareBody(
                budget(),
                claim,
                channel,
                capability.ref(),
                artifacts.setDigest(),
                until,
                new CapacityVector(reserve),
                CapacityVector.empty(),
                time,
                null,
                reads);
        assertEquals(4, body.bodyVersion());
        assertEquals(destination.ref(), body.publication().destinationProfile());
        assertEquals(physical, body.publication().physical());
        admission = new TargetPublishAdmissionMutationFactory(1, keys.getPrivate(), 1 << 20).sign(body);
        admissions.requireCurrentSubmission(budget(), admission, reads);
        admissionSource = broker.appendRecovery(admission, guard);
        assertEquals(5, admissionSource.offset());
        assertTrue(at.sameSourceIdentity(admissionSource));
        authorization = new TargetPublishAdmissionVerifier.Authorization(
                keys.getPublic(),
                ProtocolTuple.targetMaterializedPublishAdmission(),
                1,
                1_000,
                30_000,
                (actual, writer, source, evidence) -> scope.equals(actual)
                        && claim.owner().equals(writer.asOwnerIdentity())
                        && admissionSource.equals(source)
                        && time.equals(evidence),
                (actual, source) -> {
                    assertEquals(admissionSource, source);
                    assertArrayEquals(body.canonicalBytes(), actual.canonicalBytes());
                    actual.channel().requireExactFrozenIdentity(channel);
                    assertArrayEquals(
                            artifacts.setDigest(), actual.publication().artifactGenerationSetDigest());
                });
        final var plan =
                admissions.prepareFirst(budget(), admission, admissionSource, (actual, writer, image, source) -> {
                    assertEquals(scope, actual);
                    assertEquals(claim.owner(), writer.asOwnerIdentity());
                    assertArrayEquals(admission.encodeFrame(), image.encodeFrame());
                    assertEquals(admissionSource, source);
                    return authorization;
                });
        assertEquals(StableCode.OK, admissions.commit(plan, writes).stableCode());
        assertSystemResult(store, admission, admissionSource);
        shadow.accept(admission, admissionSource);
        guard.run();
    }

    private void requireChannel() {
        channel.credentialLease().requireActiveAt(clock(System.currentTimeMillis()));
        backend.guardedRead(
                budget(),
                reader -> {
                    final var slot = TargetChannelControlVerifier.readSlot(reader, channel, lineage);
                    slot.requireNewWork(channel);
                    return slot;
                },
                reads);
    }

    public TargetPublishAdmissionStore.Applied currentApplied() {
        final var applied = admissions.readApplied(budget(), admission, reads);
        assertEquals(admissionSource, applied.source());
        return applied;
    }

    public void requireCurrent(TargetOrdinaryPublishRequest request) {
        assertSame(artifacts, request.artifacts());
        request.applied().requireSame(currentApplied());
        request.publication().channel().requireExactFrozenIdentity(channel);
        requireChannel();
    }

    public ArtifactGenerationSet artifacts() {
        return artifacts;
    }

    public TargetChannelIdentity channel() {
        return channel;
    }

    public KeyPair keys() {
        return keys;
    }

    public SystemMutation admission() {
        return admission;
    }

    public KafkaSourcePosition admissionSource() {
        return admissionSource;
    }

    public long retryUntil() {
        return admission.retryUntilEpochMs();
    }
}
