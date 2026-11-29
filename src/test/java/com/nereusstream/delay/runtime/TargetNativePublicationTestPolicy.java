package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.assertSystemResult;
import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.clock;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.budget;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.bytes;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.guard;
import static org.junit.jupiter.api.Assertions.assertEquals;
import com.nereusstream.delay.protocol.ArtifactGenerationSet;
import com.nereusstream.delay.protocol.AuthorIdentity;
import com.nereusstream.delay.protocol.CanonicalTargetPartition;
import com.nereusstream.delay.protocol.ControlAuthor;
import com.nereusstream.delay.protocol.ControlAuthorizationContext;
import com.nereusstream.delay.protocol.ControlOperationAuthorization;
import com.nereusstream.delay.protocol.ControlRef;
import com.nereusstream.delay.protocol.ControlTargetKind;
import com.nereusstream.delay.protocol.ControlTargetRef;
import com.nereusstream.delay.protocol.HandoffPolicyHeadRef;
import com.nereusstream.delay.protocol.HandoffPolicyMode;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.PreparedControlOperation;
import com.nereusstream.delay.protocol.ShardSubject;
import com.nereusstream.delay.protocol.SourcePosition;
import com.nereusstream.delay.protocol.StableCode;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.SystemMutationType;
import com.nereusstream.delay.protocol.TargetControlScope;
import com.nereusstream.delay.protocol.TargetDispatchCompatibility;
import com.nereusstream.delay.protocol.TargetMembershipGrant;
import com.nereusstream.delay.protocol.TargetNativeArtifactSet;
import com.nereusstream.delay.protocol.TargetNativePolicyControlBody;
import com.nereusstream.delay.protocol.TargetNativePolicyControlRequest;
import com.nereusstream.delay.protocol.TargetNativePolicyScope;
import com.nereusstream.delay.protocol.TargetNativePolicySnapshot;
import com.nereusstream.delay.protocol.TargetPublishAdmissionBody;
import com.nereusstream.delay.semantic.OxiaSyncTargetNativePolicyAuthority;
import com.nereusstream.delay.semantic.TargetNativePolicyAuthority;
import com.nereusstream.delay.semantic.TargetNativePolicyTrust;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.TargetCheckpointDependencies;
import com.nereusstream.delay.store.TargetKeyCodec;
import com.nereusstream.delay.store.TargetStoreBackend;
import java.io.IOException;
import java.security.KeyPairGenerator;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/** Installs one signed publisher/activation/member and publishes the corresponding current head. */
final class TargetNativePublicationTestPolicy implements AutoCloseable {
    static final long LEAD_CAP = 60_000;
    static final long LEAD = 30_000;
    private static final long LEASE = 180_000;
    private static final int ISSUER = 9;

    private final TargetNativeArtifactSet artifacts;
    private final String endpoint;
    private final String namespace;
    private final List<TargetBaselinePublicationFixture.OriginalControl> originalControls = new ArrayList<>();
    private TargetNativePolicyScope scope;
    private TargetNativePolicyTrustStore trust;
    private OxiaSyncTargetNativePolicyAuthority.ClientHandle reader;
    private HandoffPolicyHeadRef unactivatedHead;

    TargetNativePublicationTestPolicy(
            final ArtifactGenerationSet artifacts, final String endpoint, final String namespace) {
        this.artifacts = new TargetNativeArtifactSet(
                artifacts.canonicalSchemaBundleHash(),
                artifacts.p1SourceLockDigest(),
                artifacts.environmentResetGeneration());
        this.endpoint = endpoint;
        this.namespace = namespace;
    }

    TargetNativePolicyScope scope() {
        return scope;
    }

    TargetNativePolicyTrustStore trust() {
        return trust;
    }

    TargetNativePolicyAuthority currentPolicy() {
        return reader.authority().readAuthority();
    }

    HandoffPolicyHeadRef unactivatedHead() {
        return unactivatedHead;
    }

    List<TargetBaselinePublicationFixture.OriginalControl> originalControls() {
        return List.copyOf(originalControls);
    }

    /** Capture Source-verified policy trust and the independently observed publication while applying the Admission. */
    TargetPublishAdmissionVerifier.MaterializationAuthority captureAdmission(
            TargetPublishAdmissionBody original,
            KafkaSourcePosition at,
            SourcePosition appliedFrontier,
            TargetNativePolicyAuthority.Publication publication) {
        final var binding = original.nativePublication();
        publication.requireScope(scope);
        final var snapshot = publication.head().snapshot();
        TargetNativePolicyTrust.requireAtOrBefore(appliedFrontier, at);
        final var activation = trust.requireTrusted(scope, snapshot, appliedFrontier);
        final var issuer = trust.publisher(scope.digest(), snapshot.issuerKeyGeneration(), activation.activeFrom())
                .orElseThrow();
        assertEquals(snapshot, binding.policySnapshot());
        assertEquals(publication.head().ref(publication.revision()), binding.policyHead());
        return (body, source) -> {
            assertEquals(at, source);
            org.junit.jupiter.api.Assertions.assertArrayEquals(original.canonicalBytes(), body.canonicalBytes());
            final var actual = body.nativePublication();
            assertEquals(activation.scope(), actual.policyScope());
            assertEquals(activation.snapshot(), actual.policySnapshot());
            assertEquals(publication.head().ref(publication.revision()), actual.policyHead());
            TargetNativePolicyTrust.requireAtOrBefore(issuer.activeFrom(), activation.activeFrom());
            TargetNativePolicyTrust.requireAtOrBefore(activation.activeFrom(), source);
            org.junit.jupiter.api.Assertions.assertTrue(actual.policySnapshot().verifySignature(issuer.key()));
        };
    }

    TargetNativePolicyScope install(
            final TargetProtocolStoreTestFixture fixture,
            final TargetStoreBackend backend,
            final ShardStore store,
            final ControlAuthorizationContext actor,
            final TargetBaselinePublicationFixture.Source source,
            final CanonicalTargetPartition physical,
            final byte[] allocation,
            final TargetDispatchCompatibility dispatch,
            final TargetControlScope controls,
            final TargetMembershipGrant membership)
            throws Exception {
        scope = new TargetNativePolicyScope(
                bytes(32, 0x78),
                actor.tenantResourceScopeHash(),
                fixture.scope.shard(),
                physical.id(),
                allocation,
                new TargetKeyCodec.Domain(0, 1),
                dispatch.digest(),
                controls.digest(),
                LEAD_CAP,
                artifacts);
        final var controlsStore = new TargetNativePolicyControlStore(backend, fixture.scope, fixture.lineage, 16, 1);
        final var issuer = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        final var installedAt = apply(
                fixture,
                store,
                controlsStore,
                actor,
                source,
                TargetNativePolicyControlRequest.installPublisher(scope, ISSUER, issuer.getPublic(), LEASE),
                0x79);
        final var issued = clock(installedAt.brokerPersistenceTimeEpochMs() - 2);
        final var snapshot = TargetNativePolicySnapshot.create(
                scope,
                1,
                HandoffPolicyMode.ENABLED,
                LEAD,
                issued.latestEpochMs(),
                issued.latestEpochMs() + LEASE,
                1,
                issued,
                ISSUER,
                issuer.getPrivate());
        final var activeAt = apply(
                fixture,
                store,
                controlsStore,
                actor,
                source,
                TargetNativePolicyControlRequest.activate(scope, snapshot),
                0x7a);
        final var approvedAt = apply(
                fixture,
                store,
                controlsStore,
                actor,
                source,
                TargetNativePolicyControlRequest.approveMember(scope, membership.digest()),
                0x7b);
        trust = new TargetNativePolicyTrustStore(
                backend,
                fixture.scope,
                fixture.lineage,
                4096,
                32L << 20,
                TimeUnit.SECONDS.toNanos(30),
                System::nanoTime,
                (a, b) -> guard());
        final var permit = trust.publisher(scope.digest(), ISSUER, activeAt).orElseThrow();
        assertEquals(installedAt, permit.activeFrom());
        assertEquals(snapshot, trust.requireTrusted(scope, snapshot, approvedAt).snapshot());
        assertEquals(
                membership,
                trust.member(membership.digest(), scope.digest(), approvedAt)
                        .orElseThrow()
                        .grant());
        final TargetNativePolicyTrust.PublisherScopeProof proof =
                (permission, publisher, at) -> permission.scope().equals(scope)
                        && Arrays.equals(publisher.tenantResourceScopeHash(), scope.controlResourceScope())
                        && activeAt.equals(at);
        final String prefix = "nereus-delay-native-v5/" + UUID.randomUUID();
        final TargetNativePolicyAuthority.Publication published;
        try (var publisher = OxiaSyncTargetNativePolicyAuthority.connect(
                endpoint, namespace, "native-v5-publisher", Duration.ofSeconds(10), prefix, trust, proof)) {
            published = publisher.authority().publish(permit, actor, activeAt, 0, snapshot);
        }
        reader = OxiaSyncTargetNativePolicyAuthority.connect(
                endpoint, namespace, "native-v5-reader", Duration.ofSeconds(10), prefix, trust, proof);
        final var observed = currentPolicy().requireCurrent(scope.digest());
        assertEquals(1, observed.revision());
        assertEquals(published, observed);
        assertEquals(snapshot, observed.head().snapshot());
        // A different signed snapshot for the same scope/generation has no Source activation.
        unactivatedHead = TargetNativePolicySnapshot.create(
                        scope,
                        1,
                        HandoffPolicyMode.ENABLED,
                        LEAD - 1,
                        issued.latestEpochMs(),
                        issued.latestEpochMs() + LEASE,
                        1,
                        issued,
                        ISSUER,
                        issuer.getPrivate())
                .headRef(observed.revision());
        return scope;
    }

    private KafkaSourcePosition apply(
            final TargetProtocolStoreTestFixture fixture,
            final ShardStore store,
            final TargetNativePolicyControlStore controls,
            final ControlAuthorizationContext actor,
            final TargetBaselinePublicationFixture.Source source,
            final TargetNativePolicyControlRequest request,
            final int operationByte)
            throws Exception {
        final var shard = fixture.scope.shard();
        final byte[] operation = bytes(32, operationByte);
        final var unsigned = new TargetNativePolicyControlBody(
                shard,
                fixture.sourceRetryUntil,
                new ControlRef(
                        operation,
                        PreparedControlOperation.requestHash(request.operationKind(), request.operationRequest()),
                        0),
                request,
                request.createsImmutableRecord() ? 1 : 0);
        final var mutation = SystemMutation.signed(
                shard,
                SystemMutationType.APPLY_SHARD_CONTROL,
                unsigned.retryUntil(),
                unsigned.logicalIdentity(),
                unsigned.canonicalBytes(),
                AuthorIdentity.control(actor.actorIdHash(), actor.roleSet().digest(), actor.tenantResourceScopeHash())
                        .canonicalBytes(),
                1,
                fixture.keys.getPrivate());
        final var target = new ControlTargetRef(
                0,
                ControlTargetKind.SHARD,
                new ShardSubject(shard),
                mutation.systemMutationId(),
                mutation.mutationHash());
        final var control = PreparedControlOperation.prepare(
                operation,
                request.operationKind(),
                new ControlAuthor(actor.actorIdHash(), actor.roleSet().digest(), actor.tenantResourceScopeHash()),
                request.operationRequest(),
                List.of(target),
                1,
                fixture.registrationRetryUntil,
                1,
                fixture.keys.getPrivate());
        fixture.registrations.register(control);
        final var at = source.append(mutation);
        final ControlOperationAuthorization.TargetScopeProof scopeProof =
                prepared -> prepared.request().equals(control.request())
                        && prepared.targets().equals(List.of(target));
        final var original = TargetBaselinePublicationFixture.controlAuthorization(control, actor, scopeProof);
        originalControls.add(new TargetBaselinePublicationFixture.OriginalControl(
                new TargetCheckpointDependencies.ControlImage(at, mutation), control, original));
        final var authority = new TargetNativePolicyControlVerifier.Authority(
                fixture.registrations,
                (version, position) -> version == 1 && at.equals(position) ? fixture.keys.getPublic() : null,
                actor,
                scopeProof);
        final var applied = controls.commit(
                controls.prepareFirst(budget(), control, mutation, at, authority),
                (metadata, writeScope, position) -> guard());
        assertEquals(StableCode.OK, applied.stableCode());
        assertEquals(ApplyStatus.APPLIED, applied.applyStatus());
        assertSystemResult(store, mutation, at);
        return at;
    }

    @Override
    public void close() throws IOException {
        closeCurrentHeadReader();
    }

    void closeCurrentHeadReader() throws IOException {
        if (reader != null) {
            final var original = reader;
            original.close();
            reader = null;
        }
    }
}
