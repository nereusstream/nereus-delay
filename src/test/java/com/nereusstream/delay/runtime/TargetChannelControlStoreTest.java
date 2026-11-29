package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.budget;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.bytes;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.guard;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import com.nereusstream.delay.ownership.TargetChannelControlMutationFactory;
import com.nereusstream.delay.protocol.AdapterKind;
import com.nereusstream.delay.protocol.AdapterMetadata;
import com.nereusstream.delay.protocol.AuthorIdentity;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CanonicalScheduleIntent;
import com.nereusstream.delay.protocol.CanonicalTargetPartition;
import com.nereusstream.delay.protocol.CapacityVector;
import com.nereusstream.delay.protocol.ChannelKind;
import com.nereusstream.delay.protocol.CommandId;
import com.nereusstream.delay.protocol.ControlAuthor;
import com.nereusstream.delay.protocol.ControlAuthorizationContext;
import com.nereusstream.delay.protocol.ControlOperationAuthorization;
import com.nereusstream.delay.protocol.ControlReason;
import com.nereusstream.delay.protocol.ControlReasonKind;
import com.nereusstream.delay.protocol.ControlRef;
import com.nereusstream.delay.protocol.ControlRole;
import com.nereusstream.delay.protocol.ControlRoleSet;
import com.nereusstream.delay.protocol.ControlTargetKind;
import com.nereusstream.delay.protocol.ControlTargetRef;
import com.nereusstream.delay.protocol.CredentialBinding;
import com.nereusstream.delay.protocol.CredentialBindingHead;
import com.nereusstream.delay.protocol.CredentialBindingProtection;
import com.nereusstream.delay.protocol.CredentialUseKind;
import com.nereusstream.delay.protocol.CredentialUseLease;
import com.nereusstream.delay.protocol.DestinationProfileSemantic;
import com.nereusstream.delay.protocol.KafkaMetadata;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.NativeDeliveryPolicy;
import com.nereusstream.delay.protocol.OrderingMode;
import com.nereusstream.delay.protocol.OwnerIdentity;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.PreparedControlOperation;
import com.nereusstream.delay.protocol.ProfileBindingControlState;
import com.nereusstream.delay.protocol.ProfileKind;
import com.nereusstream.delay.protocol.ProfileRef;
import com.nereusstream.delay.protocol.ProfileSemanticEnvelope;
import com.nereusstream.delay.protocol.ProtocolTuple;
import com.nereusstream.delay.protocol.ShardSubject;
import com.nereusstream.delay.protocol.StableCode;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.SystemMutationType;
import com.nereusstream.delay.protocol.TargetChannelControlRequest;
import com.nereusstream.delay.protocol.TargetChannelIdentity;
import com.nereusstream.delay.protocol.TargetChannelSlot;
import com.nereusstream.delay.protocol.TargetControlScope;
import com.nereusstream.delay.protocol.TargetDispatchCompatibility;
import com.nereusstream.delay.protocol.TargetMembershipControlBody;
import com.nereusstream.delay.protocol.TargetMembershipControlRequest;
import com.nereusstream.delay.protocol.TargetMembershipGrant;
import com.nereusstream.delay.protocol.TargetMembershipPolicy;
import com.nereusstream.delay.protocol.TargetPartitionHashInput;
import com.nereusstream.delay.protocol.TargetPartitionPolicy;
import com.nereusstream.delay.protocol.TargetQuotaGrant;
import com.nereusstream.delay.protocol.TargetQuotaGrantActivation;
import com.nereusstream.delay.protocol.TargetQuotaGrantControlRequest;
import com.nereusstream.delay.protocol.TargetQuotaUsage;
import com.nereusstream.delay.protocol.TargetScheduleBinding;
import com.nereusstream.delay.store.ColumnFamily;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.ShardStoreConfig;
import com.nereusstream.delay.store.TargetCheckpointRootVerifier;
import com.nereusstream.delay.store.TargetKeyCodec;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.store.TargetValueEnvelope;
import com.nereusstream.delay.store.WorkerRuntimeTestSupport;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Real signed lifecycle and RocksDB recovery; Source, Owner, capacity and channel material are scoped fixtures. */
class TargetChannelControlStoreTest {
    @TempDir
    Path root;

    @Test
    void baselineChannelCreateRenewAndStopSurvivePhysicalStoreReopen() throws Exception {
        final var fixture = new TargetProtocolStoreTestFixture();
        final var physical = CanonicalTargetPartition.decode(vector("target-compatibility", "kafka.target"));
        final var dispatch =
                TargetDispatchCompatibility.decode(vector("target-compatibility", "kafka.baseline.dispatch"));
        final var controls = new TargetControlScope(physical.id(), fixture.scope.shard(), List.of(), List.of());
        final var capability = new ProfileSemanticEnvelope(
                ProfileKind.DELIVERY_CAPABILITY, Bytes.utf8("cap"), 1, dispatch.capability());
        final var destination = new ProfileSemanticEnvelope(
                ProfileKind.DESTINATION,
                Bytes.utf8("member"),
                1,
                new DestinationProfileSemantic(
                        AdapterKind.KAFKA,
                        physical.resource(),
                        8,
                        TargetPartitionPolicy.EXPLICIT_ONLY,
                        TargetPartitionHashInput.DELAY_MESSAGE_ID,
                        List.of(3),
                        capability.ref(),
                        3,
                        0,
                        dispatch.authorizationScope(),
                        20_000,
                        10_000,
                        10_000,
                        1,
                        Bytes.utf8("member"),
                        dispatch.minimumTargetTopicTtlMs(),
                        dispatch.minimumTargetTopicRetentionMs(),
                        dispatch.adapterEncodingVersion(),
                        dispatch.targetPrerequisitePolicyDigest()));
        assertEquals(dispatch, TargetDispatchCompatibility.fromProfiles(physical, destination, capability));
        final var actor = new ControlAuthorizationContext(
                fixture.actor.actorIdHash(),
                ControlRoleSet.of(ControlRole.TENANT_POLICY_ADMINISTRATOR, ControlRole.PLATFORM_OPERATOR),
                fixture.actor.tenantResourceScopeHash());
        final var owner = new OwnerIdentity(bytes(16, 0xd1), bytes(16, 0xd2), 1, bytes(32, 0xd3));
        final var factory = new TargetChannelControlMutationFactory(1, fixture.keys.getPrivate(), 1, 1 << 20);
        final var limits = new TargetStoreBackend.WriteLimits(128, 4 << 20);
        final var config = ShardStoreConfig.defaults(root);
        final var createAt = source(fixture, 3);
        final var renewAt = source(fixture, 4);
        final var stopAt = source(fixture, 5);
        final var refusedAt = source(fixture, 6);
        final TargetChannelIdentity first;
        final TargetChannelIdentity second;
        final TargetChannelControlMutationFactory.Prepared create;
        final TargetChannelControlMutationFactory.Prepared renew;
        final TargetChannelControlMutationFactory.Prepared stop;
        final byte[] firstIdentity;
        final byte[] secondIdentity;
        final byte[] stoppedSlot;
        try (var resources = WorkerRuntimeTestSupport.openWithSyntheticObservation(config);
                var store = ShardStore.createTarget(config, fixture.scope.shard(), resources)) {
            final var backend = fixture.bootstrap(store, limits).backend();
            final var allocation =
                    createQueue(fixture, backend, store, actor, physical, dispatch, controls, destination, capability);
            first = channel(fixture, destination, dispatch, controls, allocation, 1);
            second = channel(fixture, destination, dispatch, controls, allocation, 2);
            assertArrayEquals(
                    first.context().producerIdentity(), second.context().producerIdentity());
            create = prepare(factory, fixture, actor, TargetChannelControlRequest.create(first, owner), 0x91);
            renew = prepare(
                    factory, fixture, actor, TargetChannelControlRequest.renew(second, first.digest(), owner), 0x92);
            stop = prepare(
                    factory,
                    fixture,
                    actor,
                    TargetChannelControlRequest.stop(
                            second, owner, new ControlReason(ControlReasonKind.OPERATOR_REQUEST, null, null)),
                    0x93);
            final var authority =
                    channelAuthority(fixture, actor, owner, physical, dispatch, controls, destination, first, second);
            final var channels = new TargetChannelControlStore(backend, fixture.scope, fixture.lineage, 16, 1);
            apply(channels, store, create, createAt, authority, owner, StableCode.OK, 5);
            requireNewWork(backend, first, fixture);
            firstIdentity = store.get(ColumnFamily.META, first.encodedKey());
            assertNotNull(firstIdentity);
            final long sequence = store.latestSequenceNumber();
            assertThrows(
                    IllegalStateException.class,
                    () -> channels.prepareFirst(
                            budget(), renew.control(), renew.mutation(), createAt, authority, owner));
            assertEquals(sequence, store.latestSequenceNumber());
            apply(channels, store, renew, renewAt, authority, owner, StableCode.OK, 6);
            requireNewWork(backend, second, fixture);
            assertThrows(IllegalStateException.class, () -> requireNewWork(backend, first, fixture));
            assertArrayEquals(firstIdentity, store.get(ColumnFamily.META, first.encodedKey()));
            secondIdentity = store.get(ColumnFamily.META, second.encodedKey());
            assertNotNull(secondIdentity);
            apply(channels, store, stop, stopAt, authority, owner, StableCode.OK, 7);
            assertEquals(
                    TargetChannelSlot.Phase.STOPPED,
                    readSlot(backend, second, fixture).phase());
            assertThrows(IllegalStateException.class, () -> requireNewWork(backend, second, fixture));
            stoppedSlot = store.get(
                    ColumnFamily.META,
                    TargetKeyCodec.channelSlot(second.context().producerIdentity()));
            assertEquals(1, channelSlotCount(store));
        }
        try (var resources = WorkerRuntimeTestSupport.openWithSyntheticObservation(config);
                var store = ShardStore.openTarget(config, fixture.scope.shard(), resources)) {
            final var reopened = TargetStoreBootstrap.reopenForArchiveRecovery(
                    store,
                    fixture.scope,
                    limits,
                    budget(),
                    (metadata, scope) -> {
                        assertEquals(fixture.scope, scope);
                        assertEquals(fixture.scope.shard(), metadata.shardId());
                        return guard();
                    },
                    new TargetCheckpointRootVerifier.LedgerAuditLimits(8192, 32L << 20, 8192, 32L << 20));
            assertArrayEquals(fixture.lineage, reopened.root().recoveryLineage());
            assertEquals(7, store.shardMutationSequence());
            assertEquals(stopAt, store.appliedShardLogPosition());
            final var slot = readSlot(reopened.backend(), second, fixture);
            assertEquals(TargetChannelSlot.Phase.STOPPED, slot.phase());
            assertEquals(2, slot.channel().context().channelGeneration());
            assertEquals(stopAt, slot.mutation().source());
            assertThrows(IllegalStateException.class, () -> requireNewWork(reopened.backend(), second, fixture));
            assertArrayEquals(firstIdentity, store.get(ColumnFamily.META, first.encodedKey()));
            assertArrayEquals(secondIdentity, store.get(ColumnFamily.META, second.encodedKey()));
            assertArrayEquals(stoppedSlot, store.get(ColumnFamily.META, slot.key()));
            assertResult(store, create, createAt, StableCode.OK);
            assertResult(store, renew, renewAt, StableCode.OK);
            assertResult(store, stop, stopAt, StableCode.OK);
            rejectFreshSummaryFirstAttributedToShard(reopened);
            final var third = channel(
                    fixture, destination, dispatch, controls, second.context().accountingIncarnation(), 3);
            final var refused = prepare(
                    factory, fixture, actor, TargetChannelControlRequest.renew(third, second.digest(), owner), 0x94);
            final var authority = channelAuthority(
                    fixture, actor, owner, physical, dispatch, controls, destination, first, second, third);
            apply(
                    new TargetChannelControlStore(reopened.backend(), fixture.scope, fixture.lineage, 16, 1),
                    store,
                    refused,
                    refusedAt,
                    authority,
                    owner,
                    StableCode.UNAUTHORIZED_SYSTEM_MUTATION,
                    8);
            assertNull(store.get(ColumnFamily.META, third.encodedKey()));
            assertArrayEquals(stoppedSlot, store.get(ColumnFamily.META, slot.key()));
            assertArrayEquals(firstIdentity, store.get(ColumnFamily.META, first.encodedKey()));
            assertArrayEquals(secondIdentity, store.get(ColumnFamily.META, second.encodedKey()));
            assertEquals(1, channelSlotCount(store));
        }
    }

    private static void rejectFreshSummaryFirstAttributedToShard(TargetStoreBootstrap.Reopened reopened) {
        final var dependencies = reopened.dependencies();
        assertEquals(1, dependencies.payloadOwners().size());
        final var owner = dependencies.payloadOwners().getFirst();
        final var first = dependencies.resultRecords().stream()
                .filter(record -> record.kind() == TargetResultRecord.Kind.COMMAND
                        && record.mutation().equals(owner.initializationSource()))
                .findFirst()
                .orElseThrow();
        final var outcome = CommandDedupeRecord.decode(first.typedPayload());
        // Counterfeit only the attribution; retain the exact successful command, Source and birth graph.
        final var wrong = TargetResultRecord.command(
                reopened.root(),
                new CommandId(first.logicalId()),
                outcome.protocolTuple(),
                outcome.commandHash(),
                outcome.result(),
                first.mutation(),
                (record, referenced) -> {
                    assertNull(referenced);
                    record.requireOwner(reopened.root());
                    assertArrayEquals(first.typedPayload(), record.typedPayload());
                    assertEquals(first.mutation(), record.mutation());
                });
        assertThrows(
                IllegalStateException.class,
                () -> TargetPayloadObligationSummaryBootstrap.requireColdInitialization(dependencies, owner, 0, wrong));
    }

    private static byte[] createQueue(
            TargetProtocolStoreTestFixture fixture,
            TargetStoreBackend backend,
            ShardStore store,
            ControlAuthorizationContext actor,
            CanonicalTargetPartition physical,
            TargetDispatchCompatibility dispatch,
            TargetControlScope controls,
            ProfileSemanticEnvelope destination,
            ProfileSemanticEnvelope capability)
            throws Exception {
        final var amounts = fixture.rootRequest.next().limit().resources().amounts();
        Arrays.fill(amounts, 50, 55, 0);
        final var target = new TargetQuotaGrantControlRequest(
                new TargetQuotaGrant(
                        fixture.scope.forTarget(physical.id()),
                        bytes(32, 0x81),
                        1,
                        fixture.rootRequest.next().accounting(),
                        new TargetQuotaUsage(new CapacityVector(amounts), 1, 64, 64, 64),
                        fixture.rootRequest.next().tenantPolicyVersion(),
                        fixture.rootRequest.next().tenantPolicyHash()),
                null,
                null);
        final var signedTarget = TargetProtocolStoreTestFixture.signed(target, bytes(32, 0x82), actor, fixture.keys);
        fixture.registrations.register(signedTarget.control());
        final var grants = new TargetQuotaGrantStore(backend, fixture.scope, fixture.lineage, 16, 1);
        final var grantAuthority = TargetProtocolStoreTestFixture.authority(
                fixture.registrations, fixture.keys, actor, fixture.origin, target, (body, view, at, allocation) -> {
                    assertEquals(target, body.request());
                    assertEquals(fixture.origin, at);
                    assertNotNull(allocation);
                    assertEquals(physical.id(), allocation.identity().target());
                });
        assertEquals(
                StableCode.OK,
                grants.commit(
                                grants.prepareFirst(
                                        budget(),
                                        signedTarget.control(),
                                        signedTarget.mutation(),
                                        fixture.origin,
                                        grantAuthority),
                                (a, b, c) -> guard())
                        .stableCode());
        final var policy = new TargetMembershipPolicy(
                fixture.scope.tenantScope(),
                destination.ref(),
                dispatch.digest(),
                dispatch,
                controls,
                actor.tenantResourceScopeHash());
        final byte[] operation = bytes(32, 0x83);
        final byte[] registration = TargetMembershipGrant.prepareRegistration(
                fixture.scope.tenantScope(),
                destination.ref(),
                dispatch,
                dispatch,
                controls,
                policy.digest(),
                operation);
        final var request = TargetMembershipControlRequest.issue(policy, registration);
        final var signed = signMembership(fixture, request, operation, actor);
        fixture.registrations.register(signed.control());
        final var memberAt = source(fixture, 1);
        final var memberships = new TargetMembershipControlStore(backend, fixture.scope, fixture.lineage, 16, 1);
        final var authority = new TargetMembershipControlVerifier.Authority(
                fixture.registrations,
                (ref, at, kind) -> {
                    assertArrayEquals(policy.digest(), ref);
                    assertEquals(memberAt, at);
                    assertEquals(request.operationKind(), kind);
                    return policy;
                },
                (version, at) -> version == 1 && memberAt.equals(at) ? fixture.keys.getPublic() : null,
                profiles(destination, capability),
                actor,
                prepared -> request.operationRequest().equals(prepared.request()));
        assertEquals(
                StableCode.OK,
                memberships
                        .commit(
                                memberships.prepareFirst(
                                        budget(), signed.control(), signed.mutation(), memberAt, physical, authority),
                                (a, b, c) -> guard())
                        .stableCode());
        final var membership = TargetMembershipGrant.fromRegistration(
                registration, signed.mutation().mutationHash(), memberAt);
        final byte[] activationKey = Bytes.concat(
                new byte[] {TargetKeyCodec.QUOTA_GRANT_ACTIVATION_TAG, TargetKeyCodec.KEY_FORMAT},
                target.next().scope().keySuffix());
        final var activation = TargetQuotaGrantActivation.decode(TargetValueEnvelope.decode(
                        store.get(ColumnFamily.META, activationKey), TargetQuotaGrantActivation.VALUE_TYPE)
                .payload());
        final byte[] allocation = activation.allocation().identity().accountingIncarnation();
        final var profiles = ProfileBindingControlState.empty()
                .activate(destination.ref(), fixture.earlier)
                .activate(capability.ref(), memberAt);
        final var sample = TargetScheduleBinding.decode(vector("target-binding-channel", "binding.best"))
                .intent();
        final var scheduleAt = source(fixture, 2);
        final long time = scheduleAt.brokerPersistenceTimeEpochMs();
        final var intent = CanonicalScheduleIntent.create(
                destination.ref(),
                sample.retryPolicy(),
                time + 100,
                time + 2000,
                sample.deliveryMode(),
                OrderingMode.BEST_EFFORT,
                sample.orderingKey(),
                bytes(4, 0x31),
                null,
                AdapterMetadata.kafka(new KafkaMetadata(null, List.of())),
                null,
                null,
                NativeDeliveryPolicy.FORBID);
        final var command = PreparedCommand.schedule(
                fixture.scope.shard(),
                new UUID((time << 16) | 0x7001L, 0x8000000000000001L),
                new UUID((time << 16) | 0x7002L, 0x8000000000000002L),
                intent,
                time + 1000);
        final var commands = new TargetCommandStore(backend, fixture.scope, fixture.lineage, 16, 1);
        final var commandPolicy = new TargetCommandStore.Policy(
                fixture.scope,
                1000,
                1000,
                10,
                Set.of(ProtocolTuple.managedCommand()),
                new TargetCommandStore.DeliveryWindow(100_000, 1, 100_000));
        assertEquals(
                StableCode.SCHEDULED,
                commands.commit(
                                commands.prepareFirst(
                                        budget(),
                                        command,
                                        scheduleAt,
                                        commandPolicy,
                                        (reader, binding, source) -> false,
                                        (reader, binding) -> Optional.empty(),
                                        (incoming, at) -> new TargetCommandStore.ScheduleAdmission(
                                                StableCode.OK,
                                                new TargetScheduleRegistration.Authority(
                                                        new TargetScheduleBinding(
                                                                incoming.delayMessageId(),
                                                                incoming.type(),
                                                                incoming.canonicalBody(),
                                                                at,
                                                                physical.id(),
                                                                new TargetKeyCodec.Domain(0, 1),
                                                                allocation,
                                                                membership
                                                                        .required()
                                                                        .digest(),
                                                                membership
                                                                        .offered()
                                                                        .digest(),
                                                                membership
                                                                        .controls()
                                                                        .digest(),
                                                                membership.digest(),
                                                                null,
                                                                null),
                                                        physical,
                                                        destination,
                                                        capability,
                                                        profiles,
                                                        0),
                                                TargetOrderState.OrderingContract.ADMISSION_WATERMARK),
                                        (binding, at) -> {
                                            throw new AssertionError("inline Schedule cannot resolve payload proof");
                                        }),
                                (a, b, c) -> guard())
                        .stableCode());
        assertEquals(scheduleAt, store.appliedShardLogPosition());
        assertEquals(4, store.shardMutationSequence());
        return allocation;
    }

    private static TargetProtocolStoreTestFixture.Signed signMembership(
            TargetProtocolStoreTestFixture fixture,
            TargetMembershipControlRequest request,
            byte[] operation,
            ControlAuthorizationContext actor) {
        final var body = new TargetMembershipControlBody(
                fixture.scope.shard(),
                500,
                new ControlRef(
                        operation,
                        PreparedControlOperation.requestHash(request.operationKind(), request.operationRequest()),
                        0),
                request);
        final var mutation = SystemMutation.signed(
                body.shard(),
                SystemMutationType.APPLY_SHARD_CONTROL,
                body.retryUntil(),
                body.logicalIdentity(),
                body.canonicalBytes(),
                AuthorIdentity.control(actor.actorIdHash(), actor.roleSet().digest(), actor.tenantResourceScopeHash())
                        .canonicalBytes(),
                1,
                fixture.keys.getPrivate());
        final var control = PreparedControlOperation.prepare(
                operation,
                request.operationKind(),
                new ControlAuthor(actor.actorIdHash(), actor.roleSet().digest(), actor.tenantResourceScopeHash()),
                request.operationRequest(),
                List.of(new ControlTargetRef(
                        0,
                        ControlTargetKind.SHARD,
                        new ShardSubject(body.shard()),
                        mutation.systemMutationId(),
                        mutation.mutationHash())),
                1,
                400,
                1,
                fixture.keys.getPrivate());
        return new TargetProtocolStoreTestFixture.Signed(control, mutation);
    }

    private static TargetChannelIdentity channel(
            TargetProtocolStoreTestFixture fixture,
            ProfileSemanticEnvelope destination,
            TargetDispatchCompatibility dispatch,
            TargetControlScope controls,
            byte[] allocation,
            long generation)
            throws Exception {
        final var template = TargetChannelIdentity.decode(vector("target-binding-channel", "channel.kafka.baseline"));
        final var context = new TargetChannelIdentity.Context(
                fixture.scope.shard(),
                dispatch.target(),
                new TargetKeyCodec.Domain(0, 1),
                allocation,
                dispatch.digest(),
                controls.digest(),
                ChannelKind.BASELINE_PRODUCER,
                0,
                generation,
                null,
                template.context().resourceGuardAttestationDigest());
        final var lease = template.credentialLease();
        return new TargetChannelIdentity(
                context,
                new CredentialUseLease(
                        destination.ref(),
                        CredentialUseKind.DESTINATION_CHANNEL,
                        context.credentialHolderScope(),
                        lease.secretGeneration(),
                        lease.credentialBindingDigest(),
                        lease.resolvedCredentialFingerprintDigest(),
                        lease.issuedAt(),
                        lease.validUntilEpochMs(),
                        lease.protectionRevision()));
    }

    private static TargetChannelControlMutationFactory.Prepared prepare(
            TargetChannelControlMutationFactory factory,
            TargetProtocolStoreTestFixture fixture,
            ControlAuthorizationContext actor,
            TargetChannelControlRequest request,
            int operation) {
        final var prepared = factory.prepare(bytes(32, operation), request, actor, scopeProof(fixture), 400, 500);
        fixture.registrations.register(prepared.control());
        return prepared;
    }

    private static ControlOperationAuthorization.TargetScopeProof scopeProof(TargetProtocolStoreTestFixture fixture) {
        return prepared -> prepared.request().branch() instanceof TargetChannelControlRequest request
                && request.channel().context().sourceShard().equals(fixture.scope.shard())
                && Arrays.equals(prepared.author().tenantResourceScopeHash(), fixture.actor.tenantResourceScopeHash())
                && prepared.targets().size() == 1
                && new ShardSubject(fixture.scope.shard())
                        .equals(prepared.targets().getFirst().shard());
    }

    private static TargetChannelControlVerifier.Authority channelAuthority(
            TargetProtocolStoreTestFixture fixture,
            ControlAuthorizationContext actor,
            OwnerIdentity owner,
            CanonicalTargetPartition physical,
            TargetDispatchCompatibility dispatch,
            TargetControlScope controls,
            ProfileSemanticEnvelope destination,
            TargetChannelIdentity... authorized) {
        return new TargetChannelControlVerifier.Authority(
                fixture.registrations,
                (version, at) ->
                        version == 1 && fixture.origin.sameSourceIdentity(at) ? fixture.keys.getPublic() : null,
                actor,
                scopeProof(fixture),
                (request, at) -> {
                    assertEquals(owner, request.owner());
                    assertEquals(fixture.scope.shard(), at.shardId());
                    if (Arrays.stream(authorized).noneMatch(request.channel()::equals)) {
                        throw new IllegalStateException("channel differs from captured fixture material");
                    }
                    request.channel().requireProjection(physical, dispatch, controls, destination);
                    assertArrayEquals(
                            request.channel().context().credentialHolderScope(),
                            request.channel().credentialLease().holderScopeDigest());
                },
                1,
                owner);
    }

    private static void apply(
            TargetChannelControlStore channels,
            ShardStore store,
            TargetChannelControlMutationFactory.Prepared operation,
            KafkaSourcePosition at,
            TargetChannelControlVerifier.Authority authority,
            OwnerIdentity owner,
            StableCode code,
            long sequence) {
        final var result = channels.commit(
                channels.prepareFirst(budget(), operation.control(), operation.mutation(), at, authority, owner),
                (a, b, c) -> guard());
        assertEquals(code, result.stableCode());
        assertEquals(code == StableCode.OK ? ApplyStatus.APPLIED : ApplyStatus.REJECTED, result.applyStatus());
        assertEquals(sequence, store.shardMutationSequence());
        assertEquals(at, store.appliedShardLogPosition());
        assertResult(store, operation, at, code);
    }

    private static void assertResult(
            ShardStore store,
            TargetChannelControlMutationFactory.Prepared operation,
            KafkaSourcePosition at,
            StableCode code) {
        final var first = result(
                store,
                Bytes.concat(
                        new byte[] {TargetKeyCodec.RESULT_SYSTEM_TAG, TargetKeyCodec.KEY_FORMAT},
                        operation.mutation().systemMutationId()));
        final var position = result(
                store,
                Bytes.concat(
                        new byte[] {TargetKeyCodec.RESULT_POSITION_TAG, TargetKeyCodec.KEY_FORMAT},
                        at.canonicalBytes()));
        assertEquals(TargetResultRecord.Kind.SYSTEM, first.kind());
        assertEquals(TargetResultRecord.Kind.POSITION_SYSTEM, position.kind());
        position.requireFirst(first);
        final var outcome = SystemMutationResult.decode(first.typedPayload());
        assertEquals(code, outcome.stableCode());
        assertEquals(code == StableCode.OK ? ApplyStatus.APPLIED : ApplyStatus.REJECTED, outcome.applyStatus());
        assertArrayEquals(operation.mutation().systemMutationId(), outcome.mutationId());
        assertArrayEquals(operation.mutation().mutationHash(), outcome.mutationHash());
        assertArrayEquals(at.canonicalBytes(), outcome.appliedSourcePosition());
        assertEquals(at, first.mutation().source());
        assertEquals(at, position.mutation().source());
    }

    private static TargetResultRecord result(ShardStore store, byte[] key) {
        return TargetResultRecord.decode(
                TargetValueEnvelope.decode(store.get(ColumnFamily.DEDUPE, key), TargetResultRecord.VALUE_TYPE)
                        .payload());
    }

    private static TargetChannelSlot readSlot(
            TargetStoreBackend backend, TargetChannelIdentity channel, TargetProtocolStoreTestFixture fixture) {
        return backend.guardedRead(
                budget(),
                reader -> TargetChannelControlVerifier.readSlot(reader, channel, fixture.lineage),
                (a, b) -> guard());
    }

    private static void requireNewWork(
            TargetStoreBackend backend, TargetChannelIdentity channel, TargetProtocolStoreTestFixture fixture) {
        backend.guardedRead(
                budget(),
                reader -> {
                    final var slot = TargetChannelControlVerifier.readSlot(reader, channel, fixture.lineage);
                    assertNotNull(slot);
                    slot.requireNewWork(channel);
                    return slot;
                },
                (a, b) -> guard());
    }

    private static int channelSlotCount(ShardStore store) {
        return store.scan(
                        ColumnFamily.META,
                        new byte[] {TargetKeyCodec.CHANNEL_SLOT_TAG},
                        new byte[] {(byte) (TargetKeyCodec.CHANNEL_SLOT_TAG + 1)},
                        2)
                .size();
    }

    private static KafkaSourcePosition source(TargetProtocolStoreTestFixture fixture, long offset) {
        return TargetProtocolStoreTestFixture.source(
                fixture.origin, fixture.origin.offset() + offset, fixture.origin.brokerLogAppendTimeEpochMs() + offset);
    }

    private static ProfileCatalog profiles(ProfileSemanticEnvelope destination, ProfileSemanticEnvelope capability) {
        return new ProfileCatalog() {
            @Override
            public ProfileSemanticEnvelope resolve(ProfileRef ref) {
                return ref.equals(destination.ref()) ? destination : ref.equals(capability.ref()) ? capability : null;
            }

            @Override
            public CredentialBinding resolveBinding(ProfileRef ref, long generation) {
                throw new AssertionError("membership cannot resolve private credentials");
            }

            @Override
            public CredentialBindingHead resolveHead(ProfileRef ref) {
                throw new AssertionError("membership cannot resolve private credentials");
            }

            @Override
            public CredentialBindingProtection resolveProtection(ProfileRef ref, long generation) {
                throw new AssertionError("membership cannot resolve private credentials");
            }
        };
    }

    private static byte[] vector(String name, String key) throws Exception {
        final var values = new Properties();
        try (var stream =
                TargetChannelControlStoreTest.class.getResourceAsStream("/ndip3/" + name + "-vectors.properties")) {
            values.load(stream);
        }
        return HexFormat.of().parseHex(values.getProperty(key));
    }
}
