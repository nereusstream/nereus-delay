package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.apply;
import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.assertResult;
import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.channel;
import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.channelAuthority;
import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.channelSlotCount;
import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.createQueue;
import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.prepare;
import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.readSlot;
import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.requireNewWork;
import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.source;
import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.vector;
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
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CanonicalTargetPartition;
import com.nereusstream.delay.protocol.CommandId;
import com.nereusstream.delay.protocol.ControlAuthorizationContext;
import com.nereusstream.delay.protocol.ControlReason;
import com.nereusstream.delay.protocol.ControlReasonKind;
import com.nereusstream.delay.protocol.ControlRole;
import com.nereusstream.delay.protocol.ControlRoleSet;
import com.nereusstream.delay.protocol.DestinationProfileSemantic;
import com.nereusstream.delay.protocol.OwnerIdentity;
import com.nereusstream.delay.protocol.ProfileKind;
import com.nereusstream.delay.protocol.ProfileSemanticEnvelope;
import com.nereusstream.delay.protocol.StableCode;
import com.nereusstream.delay.protocol.TargetChannelControlRequest;
import com.nereusstream.delay.protocol.TargetChannelIdentity;
import com.nereusstream.delay.protocol.TargetChannelSlot;
import com.nereusstream.delay.protocol.TargetControlScope;
import com.nereusstream.delay.protocol.TargetDispatchCompatibility;
import com.nereusstream.delay.protocol.TargetPartitionHashInput;
import com.nereusstream.delay.protocol.TargetPartitionPolicy;
import com.nereusstream.delay.store.ColumnFamily;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.ShardStoreConfig;
import com.nereusstream.delay.store.TargetCheckpointRootVerifier;
import com.nereusstream.delay.store.TargetKeyCodec;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.store.WorkerRuntimeTestSupport;
import java.nio.file.Path;
import java.util.List;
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
}
