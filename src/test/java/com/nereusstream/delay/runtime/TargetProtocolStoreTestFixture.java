package com.nereusstream.delay.runtime;

import com.nereusstream.delay.ownership.ControlTargetRegistrationAuthority;
import com.nereusstream.delay.ownership.InMemoryControlTargetRegistrationAuthority;
import com.nereusstream.delay.ownership.SourceReplayMutation;
import com.nereusstream.delay.ownership.TargetWorkerSourceStartup;
import com.nereusstream.delay.protocol.AuthorIdentity;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CapacityVector;
import com.nereusstream.delay.protocol.ControlAuthor;
import com.nereusstream.delay.protocol.ControlAuthorizationContext;
import com.nereusstream.delay.protocol.ControlOperationAuthorization;
import com.nereusstream.delay.protocol.ControlRef;
import com.nereusstream.delay.protocol.ControlRole;
import com.nereusstream.delay.protocol.ControlRoleSet;
import com.nereusstream.delay.protocol.ControlTargetKind;
import com.nereusstream.delay.protocol.ControlTargetRef;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.PreparedControlOperation;
import com.nereusstream.delay.protocol.ProtocolTuple;
import com.nereusstream.delay.protocol.ShardId;
import com.nereusstream.delay.protocol.ShardSubject;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.SystemMutationType;
import com.nereusstream.delay.protocol.TargetControlSnapshotInput;
import com.nereusstream.delay.protocol.TargetQuotaGrant;
import com.nereusstream.delay.protocol.TargetQuotaGrantActivation;
import com.nereusstream.delay.protocol.TargetQuotaGrantControlBody;
import com.nereusstream.delay.protocol.TargetQuotaGrantControlRequest;
import com.nereusstream.delay.protocol.TargetQuotaScope;
import com.nereusstream.delay.protocol.TargetQuotaUsage;
import com.nereusstream.delay.store.BoundedReadBudget;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.TargetStoreBackend;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Properties;

/** Real signed SHARD bootstrap shared by Store tests; external capacity and Owner are explicit fixture authorities. */
public final class TargetProtocolStoreTestFixture {
    final TargetQuotaGrantActivation template;
    final TargetQuotaGrantControlRequest request;
    final KafkaSourcePosition origin;
    final KafkaSourcePosition earlier;
    final byte[] lineage = bytes(16, 0xcc);
    final TargetQuotaScope scope;
    final TargetQuotaGrantControlRequest rootRequest;
    final KeyPair keys;
    final KeyPair snapshotKeys;
    final ControlAuthorizationContext actor;
    final InMemoryControlTargetRegistrationAuthority registrations = new InMemoryControlTargetRegistrationAuthority();
    final Signed operation;
    final Signed rootOperation;
    final TargetQuotaGrantControlVerifier.Authority rootAuthority;
    final ControlOperationAuthorization.TargetScopeProof rootScopeProof;
    final long registrationRetryUntil;
    final long sourceRetryUntil;
    private TargetControlSnapshotInput appliedInitialSnapshot;
    private TargetStoreBootstrap.InitialControlAuthority appliedInitialAuthority;

    TargetProtocolStoreTestFixture() throws Exception {
        this(400, 500);
    }

    TargetProtocolStoreTestFixture(long registrationRetryUntil, long sourceRetryUntil) throws Exception {
        this(registrationRetryUntil, sourceRetryUntil, null);
    }

    TargetProtocolStoreTestFixture(long registrationRetryUntil, long sourceRetryUntil, Integer partition)
            throws Exception {
        this.registrationRetryUntil = registrationRetryUntil;
        this.sourceRetryUntil = sourceRetryUntil;
        template = TargetQuotaGrantActivation.decode(raw("target.initial.activation"));
        final var original = (KafkaSourcePosition) template.mutation().source();
        if (partition == null) {
            request = template.request();
            origin = original;
        } else {
            final var shard = new ShardId(original.shardId().routeIncarnation(), partition);
            origin = new KafkaSourcePosition(
                    shard,
                    original.authenticatedClusterId(),
                    original.nativeTopicUuid(),
                    original.offset(),
                    original.leaderEpoch(),
                    original.brokerLogAppendTimeEpochMs());
            final var initial = template.request().next();
            request = new TargetQuotaGrantControlRequest(
                    new TargetQuotaGrant(
                            new TargetQuotaScope(
                                    shard,
                                    initial.scope().tenantScope(),
                                    initial.scope().target()),
                            initial.grantId(),
                            initial.version(),
                            initial.accounting(),
                            initial.limit(),
                            initial.tenantPolicyVersion(),
                            initial.tenantPolicyHash()),
                    null,
                    null);
        }
        earlier = source(origin, origin.offset() - 1, origin.brokerLogAppendTimeEpochMs() - 1);
        scope = request.next().scope().shardScope();
        final var grant = request.next();
        final long[] resources = grant.limit().resources().amounts();
        Arrays.fill(resources, 0, 15, 1L << 30);
        Arrays.fill(resources, 50, 55, 1L << 30);
        rootRequest = new TargetQuotaGrantControlRequest(
                new TargetQuotaGrant(
                        scope,
                        bytes(32, 0x71),
                        1,
                        grant.accounting(),
                        new TargetQuotaUsage(new CapacityVector(resources), 64, 64, 64, 64),
                        grant.tenantPolicyVersion(),
                        grant.tenantPolicyHash()),
                null,
                null);
        keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        snapshotKeys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        actor = new ControlAuthorizationContext(
                bytes(32, 0xa1), ControlRoleSet.of(ControlRole.PLATFORM_OPERATOR), bytes(32, 0xa2));
        rootScopeProof = prepared -> prepared.request().equals(rootRequest.operationRequest())
                && prepared.targets().size() == 1
                && new ShardSubject(scope.shard())
                        .equals(prepared.targets().getFirst().shard());
        operation = signed(request, bytes(32, 0x72), actor, keys, registrationRetryUntil, sourceRetryUntil);
        rootOperation = signed(rootRequest, bytes(32, 0x70), actor, keys, registrationRetryUntil, sourceRetryUntil);
        registrations.register(operation.control());
        registrations.register(rootOperation.control());
        rootAuthority = authority(registrations, keys, actor, earlier, rootRequest, (a, b, c, d) -> {});
    }

    TargetControlSnapshotInput snapshot() {
        return snapshot(earlier);
    }

    TargetControlSnapshotInput snapshot(KafkaSourcePosition actualRootSource) {
        return TargetControlSnapshotInput.signed(
                scope,
                lineage,
                rootRequest.next().digest(),
                actualRootSource,
                Bytes.sha256(rootOperation.mutation().canonicalEnvelope()),
                List.of(ProtocolTuple.currentSystemMutation()),
                List.of(),
                1,
                snapshotKeys.getPrivate());
    }

    /** Signed first-Root inputs; Source position, start/capacity and signing permissions remain test authorities. */
    public static TargetWorkerSourceStartup.Initial initialSource(
            ControlTargetRegistrationAuthority originalRegistrations) throws Exception {
        final var fixture = new TargetProtocolStoreTestFixture();
        originalRegistrations.register(fixture.rootOperation.control());
        final var source = fixture.earlier;
        final var snapshot = fixture.snapshot(source);
        final var original = fixture.rootAuthority;
        final var grants = new TargetQuotaGrantControlVerifier.Authority(
                originalRegistrations,
                original.keys(),
                original.routes(),
                (body, view, at, allocation) -> {
                    if (!fixture.rootRequest.equals(body.request())
                            || !source.equals(at)
                            || view.sequence() != 0
                            || view.source() != null
                            || allocation != null) {
                        throw new IllegalStateException("Root fixture changed its exact first Source/grant");
                    }
                },
                original.actor(),
                fixture.rootScopeProof);
        return new TargetWorkerSourceStartup.Initial(
                fixture.scope,
                fixture.lineage,
                fixture.rootOperation.control(),
                new SourceReplayMutation(fixture.rootOperation.mutation(), source, null, null),
                grants,
                (metadata, root, complete) -> {
                    if (!fixture.scope.shard().equals(metadata.shardId())
                            || !root.scope().equals(fixture.scope)
                            || !Arrays.equals(root.recoveryLineage(), fixture.lineage)
                            || complete.quota().counters().mutation().sequence() != 1
                            || !source.equals(
                                    complete.quota().counters().mutation().source())) {
                        throw new IllegalStateException("Root fixture lost its exact new Store/source batch");
                    }
                },
                snapshot,
                (input, control, mutation, at) -> {
                    if (!Arrays.equals(snapshot.canonicalBytes(), input.canonicalBytes())
                            || !source.equals(at)
                            || !Arrays.equals(
                                    fixture.rootOperation.mutation().canonicalEnvelope(), mutation.canonicalEnvelope())
                            || !Arrays.equals(
                                    fixture.rootOperation.control().canonicalBytes(), control.canonicalBytes())) {
                        throw new IllegalStateException("Root fixture snapshot changed its signed input");
                    }
                    return fixture.snapshotKeys.getPublic();
                });
    }

    TargetStoreBootstrap.Initialized bootstrap(ShardStore store, TargetStoreBackend.WriteLimits limits) {
        return TargetStoreBootstrap.commit(
                TargetStoreBootstrap.prepareWithControlSnapshot(
                        store,
                        scope,
                        lineage,
                        limits,
                        budget(),
                        rootOperation.control(),
                        rootOperation.mutation(),
                        earlier,
                        rootAuthority,
                        (a, b, c) -> {},
                        snapshot(),
                        (input, control, mutation, at) -> snapshotKeys.getPublic()),
                (a, b, c) -> guard());
    }

    TargetStoreBootstrap.Initialized bootstrap(
            ShardStore store, TargetStoreBackend.WriteLimits limits, KafkaSourcePosition actualRootSource) {
        return bootstrap(store, limits, actualRootSource, rootScopeProof);
    }

    TargetStoreBootstrap.Initialized bootstrap(
            ShardStore store,
            TargetStoreBackend.WriteLimits limits,
            KafkaSourcePosition actualRootSource,
            ControlOperationAuthorization.TargetScopeProof originalScope) {
        final var initial = snapshot(actualRootSource);
        final var grants =
                authority(registrations, keys, actor, actualRootSource, rootRequest, (body, view, at, allocation) -> {
                    if (!rootRequest.equals(body.request()) || !actualRootSource.equals(at) || allocation != null) {
                        throw new IllegalStateException("Root fixture changed its exact first Source/grant");
                    }
                });
        final var actualAuthority = new TargetQuotaGrantControlVerifier.Authority(
                grants.registrations(),
                grants.keys(),
                grants.routes(),
                grants.capacity(),
                grants.actor(),
                originalScope);
        appliedInitialSnapshot = initial;
        appliedInitialAuthority = (input, control, mutation, at) -> {
            if (!Arrays.equals(initial.canonicalBytes(), input.canonicalBytes())
                    || !actualRootSource.equals(at)
                    || !Arrays.equals(rootOperation.mutation().canonicalEnvelope(), mutation.canonicalEnvelope())
                    || !Arrays.equals(rootOperation.control().canonicalBytes(), control.canonicalBytes())) {
                throw new IllegalStateException("Root fixture snapshot changed its signed input");
            }
            return snapshotKeys.getPublic();
        };
        return TargetStoreBootstrap.commit(
                TargetStoreBootstrap.prepareWithControlSnapshot(
                        store,
                        scope,
                        lineage,
                        limits,
                        budget(),
                        rootOperation.control(),
                        rootOperation.mutation(),
                        actualRootSource,
                        actualAuthority,
                        (metadata, root, complete) -> {
                            if (!scope.shard().equals(metadata.shardId())
                                    || !root.scope().equals(scope)
                                    || complete.quota().counters().mutation().sequence() != 1
                                    || !actualRootSource.equals(complete.quota()
                                            .counters()
                                            .mutation()
                                            .source())) {
                                throw new IllegalStateException("Root fixture lost its exact new Store/source batch");
                            }
                        },
                        initial,
                        appliedInitialAuthority),
                (a, b, c) -> guard());
    }

    TargetControlSnapshotInput appliedInitialSnapshot() {
        return java.util.Objects.requireNonNull(appliedInitialSnapshot, "original applied initial snapshot");
    }

    TargetStoreBootstrap.InitialControlAuthority appliedInitialAuthority() {
        return java.util.Objects.requireNonNull(appliedInitialAuthority, "original applied initial authority");
    }

    static TargetQuotaGrantControlVerifier.Authority authority(
            InMemoryControlTargetRegistrationAuthority registrations,
            KeyPair keys,
            ControlAuthorizationContext actor,
            KafkaSourcePosition source,
            TargetQuotaGrantControlRequest request,
            TargetQuotaGrantControlVerifier.CapacityAuthority capacity) {
        return new TargetQuotaGrantControlVerifier.Authority(
                registrations,
                (version, position) -> version == 1 ? keys.getPublic() : null,
                (scope, position) -> {
                    scope.requireRoute(source.shardId(), request.next().scope().tenantScope());
                    if (!source.sameSourceIdentity(position)) {
                        throw new IllegalStateException("foreign source");
                    }
                },
                capacity,
                actor,
                prepared -> true);
    }

    record Signed(PreparedControlOperation control, SystemMutation mutation) {}

    static Signed signed(
            TargetQuotaGrantControlRequest request, byte[] operation, ControlAuthorizationContext actor, KeyPair keys) {
        return signed(request, operation, actor, keys, 400, 500);
    }

    static Signed signed(
            TargetQuotaGrantControlRequest request,
            byte[] operation,
            ControlAuthorizationContext actor,
            KeyPair keys,
            long registrationRetryUntil,
            long sourceRetryUntil) {
        final var ref = new ControlRef(
                operation,
                PreparedControlOperation.requestHash(request.operationKind(), request.operationRequest()),
                0);
        final var body =
                new TargetQuotaGrantControlBody(request.next().scope().shard(), sourceRetryUntil, ref, request);
        final var mutation = SystemMutation.signed(
                body.shard(),
                SystemMutationType.APPLY_SHARD_CONTROL,
                body.retryUntil(),
                body.logicalIdentity(),
                body.canonicalBytes(),
                AuthorIdentity.control(actor.actorIdHash(), actor.roleSet().digest(), actor.tenantResourceScopeHash())
                        .canonicalBytes(),
                1,
                keys.getPrivate());
        final var target = new ControlTargetRef(
                0,
                ControlTargetKind.SHARD,
                new ShardSubject(body.shard()),
                mutation.systemMutationId(),
                mutation.mutationHash());
        return new Signed(
                PreparedControlOperation.prepare(
                        operation,
                        request.operationKind(),
                        new ControlAuthor(
                                actor.actorIdHash(), actor.roleSet().digest(), actor.tenantResourceScopeHash()),
                        request.operationRequest(),
                        List.of(target),
                        1,
                        registrationRetryUntil,
                        1,
                        keys.getPrivate()),
                mutation);
    }

    static KafkaSourcePosition source(KafkaSourcePosition from, long offset, long time) {
        return new KafkaSourcePosition(
                from.shardId(),
                from.authenticatedClusterId(),
                from.nativeTopicUuid(),
                offset,
                from.leaderEpoch(),
                time);
    }

    static BoundedReadBudget budget() {
        return new BoundedReadBudget(2048, 32L << 20, 60_000_000_000L, System::nanoTime);
    }

    static TargetStoreBackend.CommitGuard guard() {
        return new TargetStoreBackend.CommitGuard() {
            @Override
            public void requireCurrent() {}

            @Override
            public void close() {}
        };
    }

    static byte[] bytes(int size, int value) {
        final byte[] result = new byte[size];
        Arrays.fill(result, (byte) value);
        return result;
    }

    private static byte[] raw(String key) throws Exception {
        final var values = new Properties();
        try (var stream = TargetProtocolStoreTestFixture.class.getResourceAsStream(
                "/ndip3/target-quota-grant-vectors.properties")) {
            values.load(stream);
        }
        return HexFormat.of().parseHex(values.getProperty(key));
    }
}
