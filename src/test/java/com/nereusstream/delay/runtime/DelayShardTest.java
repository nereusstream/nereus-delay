package com.nereusstream.delay.runtime;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.ownership.ControlTargetRegistrationAuthority;
import com.nereusstream.delay.ownership.InMemoryControlTargetRegistrationAuthority;
import com.nereusstream.delay.protocol.AcknowledgementSet;
import com.nereusstream.delay.protocol.ActiveLaneState;
import com.nereusstream.delay.protocol.AdapterKind;
import com.nereusstream.delay.protocol.AuthorIdentity;
import com.nereusstream.delay.protocol.BreakOrderingRequest;
import com.nereusstream.delay.protocol.BrokerResourceIdentity;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CanonicalPayloadCommitProof;
import com.nereusstream.delay.protocol.CanonicalProtobuf;
import com.nereusstream.delay.protocol.CanonicalScheduleIntent;
import com.nereusstream.delay.protocol.CapacityDimension;
import com.nereusstream.delay.protocol.CapacityGrant;
import com.nereusstream.delay.protocol.CapacityGrantKind;
import com.nereusstream.delay.protocol.CapacityVector;
import com.nereusstream.delay.protocol.ClaimMaterialization;
import com.nereusstream.delay.protocol.ClaimResultBody;
import com.nereusstream.delay.protocol.CloseLaneRequest;
import com.nereusstream.delay.protocol.ClosePolicy;
import com.nereusstream.delay.protocol.CommandBodies;
import com.nereusstream.delay.protocol.CommandId;
import com.nereusstream.delay.protocol.CommittedPayloadDescriptor;
import com.nereusstream.delay.protocol.ControlAuthor;
import com.nereusstream.delay.protocol.ControlOperationRequest;
import com.nereusstream.delay.protocol.ControlReason;
import com.nereusstream.delay.protocol.ControlReasonKind;
import com.nereusstream.delay.protocol.ControlRef;
import com.nereusstream.delay.protocol.ControlTargetKind;
import com.nereusstream.delay.protocol.ControlTargetRef;
import com.nereusstream.delay.protocol.DelayMessageId;
import com.nereusstream.delay.protocol.DeliveryCapabilitySemantic;
import com.nereusstream.delay.protocol.DeliveryMode;
import com.nereusstream.delay.protocol.DestinationLaneId;
import com.nereusstream.delay.protocol.DestinationProfileSemantic;
import com.nereusstream.delay.protocol.DlqExportMode;
import com.nereusstream.delay.protocol.DlqExportState;
import com.nereusstream.delay.protocol.EvidenceCursor;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.LaneCircuitState;
import com.nereusstream.delay.protocol.LaneControlTarget;
import com.nereusstream.delay.protocol.LaneRecordEnvelope;
import com.nereusstream.delay.protocol.LaneRetirementProgress;
import com.nereusstream.delay.protocol.LaneRuntimeBlockReason;
import com.nereusstream.delay.protocol.LaneTerminalGuard;
import com.nereusstream.delay.protocol.LargeScheduleIntent;
import com.nereusstream.delay.protocol.MessagePrecondition;
import com.nereusstream.delay.protocol.ObjectStoreProfileSemantic;
import com.nereusstream.delay.protocol.ObjectStoreProviderKind;
import com.nereusstream.delay.protocol.OrderingMode;
import com.nereusstream.delay.protocol.OutcomeCapability;
import com.nereusstream.delay.protocol.OwnerIdentity;
import com.nereusstream.delay.protocol.PayloadCommitProof;
import com.nereusstream.delay.protocol.PayloadForPublish;
import com.nereusstream.delay.protocol.PayloadProofIssuanceClosePayload;
import com.nereusstream.delay.protocol.PayloadProofTrustSet;
import com.nereusstream.delay.protocol.PayloadProofTrustSetActivatePayload;
import com.nereusstream.delay.protocol.PayloadProofTrustSetRef;
import com.nereusstream.delay.protocol.PayloadProofTrustSetSemantic;
import com.nereusstream.delay.protocol.PayloadProofVerifierKey;
import com.nereusstream.delay.protocol.PayloadReference;
import com.nereusstream.delay.protocol.PrepareLargeScheduleBody;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.PreparedControlOperation;
import com.nereusstream.delay.protocol.ProfileAcceptance;
import com.nereusstream.delay.protocol.ProfileBindingActivatePayload;
import com.nereusstream.delay.protocol.ProfileKind;
import com.nereusstream.delay.protocol.ProfileNewBindingClosePayload;
import com.nereusstream.delay.protocol.ProfileRef;
import com.nereusstream.delay.protocol.ProfileSemanticEnvelope;
import com.nereusstream.delay.protocol.ProtocolTestFixtures;
import com.nereusstream.delay.protocol.PublishAdmissionBody;
import com.nereusstream.delay.protocol.PublishAdmissionBodyTest.Fixture;
import com.nereusstream.delay.protocol.PublishOutcomeBody;
import com.nereusstream.delay.protocol.PulsarBrokerResourceIdentity;
import com.nereusstream.delay.protocol.PulsarMetadata;
import com.nereusstream.delay.protocol.QuotaGrantRef;
import com.nereusstream.delay.protocol.ResourceDeleteConfirmedBody;
import com.nereusstream.delay.protocol.ResourceKind;
import com.nereusstream.delay.protocol.ResourceRetireIntentBody;
import com.nereusstream.delay.protocol.RetryJitter;
import com.nereusstream.delay.protocol.RetryPolicyRef;
import com.nereusstream.delay.protocol.RetryPolicySemantic;
import com.nereusstream.delay.protocol.RouteIncarnation;
import com.nereusstream.delay.protocol.ShardCapacityEnvelope;
import com.nereusstream.delay.protocol.ShardId;
import com.nereusstream.delay.protocol.SloAuthoritativeStartFactory;
import com.nereusstream.delay.protocol.SloObjective;
import com.nereusstream.delay.protocol.SloObjectiveName;
import com.nereusstream.delay.protocol.SloPath;
import com.nereusstream.delay.protocol.SloPopulation;
import com.nereusstream.delay.protocol.SloSampleStart;
import com.nereusstream.delay.protocol.SloThresholdDirection;
import com.nereusstream.delay.protocol.SloThresholdUnit;
import com.nereusstream.delay.protocol.SourcePosition;
import com.nereusstream.delay.protocol.StableCode;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.SystemMutationType;
import com.nereusstream.delay.protocol.TargetPartitionHashInput;
import com.nereusstream.delay.protocol.TargetPartitionPolicy;
import com.nereusstream.delay.protocol.TimingCapability;
import com.nereusstream.delay.protocol.TrustedUtcIntervalEvidence;
import com.nereusstream.delay.protocol.UncertainPolicy;
import com.nereusstream.delay.store.CheckpointManifest;
import com.nereusstream.delay.store.ColumnFamily;
import com.nereusstream.delay.store.KeyCodec;
import com.nereusstream.delay.store.RecoveryCatalog;
import com.nereusstream.delay.store.RecoveryFloor;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.ShardStoreConfig;
import com.nereusstream.delay.store.SharedRocksDbResources;
import com.nereusstream.delay.store.SloObservationOutboxLimits;
import com.nereusstream.delay.store.SloObservationOutboxStore;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

class DelayShardTest {
    @TempDir
    Path tempDir;

    @Test
    void decoratedScheduleResolverRequiresTheExactShardProfileCatalog() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("profile-resolver-catalog-identity"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 58);
        final ProfileCatalog expected = unavailableProfileCatalog();
        final ProfileCatalog foreign = unavailableProfileCatalog();
        final ScheduleResolver raw = new ScheduleResolver() {
            @Override
            public ResolvedSchedule resolveSchedule(
                    final ShardId shard,
                    final DelayMessageId messageId,
                    final com.nereusstream.delay.protocol.CanonicalScheduleIntent intent,
                    final SourcePosition sourcePosition) {
                throw new AssertionError("construction must not invoke the resolver");
            }

            @Override
            public ResolvedPrepare resolvePrepare(
                    final ShardId shard,
                    final DelayMessageId messageId,
                    final com.nereusstream.delay.protocol.PrepareLargeScheduleBody body,
                    final SourcePosition sourcePosition) {
                throw new AssertionError("construction must not invoke the resolver");
            }
        };
        final ProfileCatalogScheduleResolver decorated = new ProfileCatalogScheduleResolver(raw, expected);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final long sequence = store.shardMutationSequence();

            assertThrows(
                    IllegalArgumentException.class,
                    () -> new DelayShard(store, DelayShardConfig.defaults(), null, null, decorated));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> new DelayShard(
                            store, DelayShardConfig.defaults(), null, null, decorated, null, null, null, foreign));
            assertEquals(sequence, store.shardMutationSequence());

            new DelayShard(store, DelayShardConfig.defaults(), null, null, decorated, null, null, null, expected);
            assertEquals(sequence, store.shardMutationSequence());
        }
    }

    @Test
    void physicalGcMutationPrimitivesAreNotPublicProductionApis() {
        final java.util.Set<String> expected = java.util.Set.of(
                "retireMessageIdentity",
                "compactRetiredMessageIdentity",
                "compactResourceDeleteConfirmation",
                "retireLaneWithTerminalGuard",
                "rebuildReadyIndexes");
        final java.util.Set<String> found = new java.util.HashSet<>();
        for (var method : DelayShard.class.getDeclaredMethods()) {
            if (expected.contains(method.getName())) {
                found.add(method.getName());
                assertFalse(java.lang.reflect.Modifier.isPublic(method.getModifiers()), method::toGenericString);
            }
        }
        assertEquals(expected, found);
        assertMethodIsNotPublic("revokeClaim", byte[].class, long.class);
        assertMethodIsNotPublic("materializeReservationExpiry", byte[].class);
        assertMethodIsNotPublic("materializeClosedLane", DestinationLaneId.class, int.class);
        assertMethodIsNotPublic("updateLaneGate", DestinationLaneId.class, long.class, AdmissionGate.class);
        assertMethodIsNotPublic("updateLaneReadiness", DestinationLaneId.class, RuntimeReadiness.class);
        assertMethodIsNotPublic("reserveControlCapacity", int.class, CapacityVector.class);
        assertMethodIsNotPublic("reserveSystemWriterCapacity", CapacityVector.class);
        assertMethodIsNotPublic("releaseControlCapacity", int.class, CapacityVector.class);
        assertMethodIsNotPublic("releaseSystemWriterCapacity", CapacityVector.class);
        assertMethodIsNotPublic("recordAttemptJournalMapping", byte[].class, long.class, long.class, byte[].class);
        assertMethodIsNotPublic("markAttemptJournalRetirementPending", byte[].class, long.class);
        assertMethodIsNotPublic("recordAttemptJournalRetirement", byte[].class, long.class, byte[].class);
        assertMethodIsNotPublic("admitPublishAttempt", PublishAttemptLedger.class, SourcePosition.class);
        assertMethodIsNotPublic(
                "applyUnknownPublishOutcome",
                byte[].class,
                long.class,
                byte[].class,
                byte[].class,
                SourcePosition.class);
        assertMethodIsNotPublic("applyPublishedPublishOutcome", byte[].class, long.class, SourcePosition.class);
        assertMethodIsNotPublic(
                "claimForPublish", DelayMessageId.class, AuthorIdentity.class, long.class, byte[].class, byte[].class);
    }

    private static void assertMethodIsNotPublic(final String name, final Class<?>... parameterTypes) {
        try {
            final var method = DelayShard.class.getDeclaredMethod(name, parameterTypes);
            assertFalse(java.lang.reflect.Modifier.isPublic(method.getModifiers()), method::toGenericString);
        } catch (NoSuchMethodException exception) {
            throw new AssertionError("missing physical mutation method " + name, exception);
        }
    }

    @Test
    void legacyRecordOnlyDiscoveryOverloadsAreNotPublicProductionApis() {
        assertMethodIsNotPublic("discoverDue", long.class, int.class);
        assertMethodIsNotPublic("discoverReady", long.class, int.class);
        assertMethodIsNotPublic("discoverExpiry", long.class, int.class);
        assertMethodIsNotPublic("discoverReservationExpiry", long.class, int.class);
        assertMethodIsNotPublic("discoverLaneCloseMaterialization", int.class);
    }

    @Test
    void strictFirstSeenIdentityTimingBindsRetryDeadlineAndUuidAge() {
        final ShardStoreConfig storage = ShardStoreConfig.defaults(tempDir.resolve("strict-identity-timing"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 63);
        final DelayShardConfig config = new DelayShardConfig(
                10_000, 1, 20_000, 10, 100, 4, 3, 100, 10_000, 3, 1, 2_000, 4_000, 0, 20_000, 40_000, 20_000, 100, 0);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("strict-identity-lane"));
        final CommandId validCommandId = CommandId.random(shardId);
        final long brokerTime = validCommandId.routingId().logicalTimestampEpochMs();
        final DelayMessageId validMessageId = DelayMessageId.random(shardId);
        final long validRetryUntil =
                Math.addExact(validCommandId.routingId().logicalTimestampEpochMs(), config.commandRetryWindowMs());
        final com.nereusstream.delay.protocol.ScheduleIntent validIntent =
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane,
                        brokerTime + 1_000,
                        brokerTime + 5_000,
                        OrderingMode.BEST_EFFORT,
                        Bytes.utf8("strict-identity"));
        final PreparedCommand valid = PreparedCommand.create(
                shardId,
                validCommandId,
                validMessageId,
                com.nereusstream.delay.protocol.CommandType.SCHEDULE,
                validRetryUntil,
                CommandBodies.schedule(validIntent));

        try (SharedRocksDbResources resources = new SharedRocksDbResources(storage);
                ShardStore store = ShardStore.open(storage, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, config);
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(valid, position(shardId, 0, brokerTime)).stableCode());

            final CommandId driftedCommandId = CommandId.random(shardId);
            final long driftedRetryUntil = Math.addExact(
                    driftedCommandId.routingId().logicalTimestampEpochMs(), config.commandRetryWindowMs() + 1);
            final PreparedCommand driftedDeadline = PreparedCommand.create(
                    shardId,
                    driftedCommandId,
                    validMessageId,
                    com.nereusstream.delay.protocol.CommandType.SCHEDULE,
                    driftedRetryUntil,
                    CommandBodies.schedule(validIntent));
            assertEquals(
                    StableCode.INVALID_COMMAND,
                    shard.apply(driftedDeadline, position(shardId, 1, brokerTime + 1))
                            .stableCode());
            assertEquals(
                    MessageStatus.SCHEDULED, shard.getMessage(validMessageId).status());

            final long oldTime = brokerTime - config.maximumPreparationAgeMs() - 1;
            final CommandId oldCommandId = new CommandId(selfRoutingBytes(shardId, oldTime, 7));
            final DelayMessageId oldCommandMessageId = DelayMessageId.random(shardId);
            final PreparedCommand oldCommand = PreparedCommand.create(
                    shardId,
                    oldCommandId,
                    oldCommandMessageId,
                    com.nereusstream.delay.protocol.CommandType.SCHEDULE,
                    Math.addExact(oldTime, config.commandRetryWindowMs()),
                    CommandBodies.schedule(validIntent));
            assertEquals(
                    StableCode.INVALID_COMMAND,
                    shard.apply(oldCommand, position(shardId, 2, brokerTime + 2))
                            .stableCode());
            assertNull(shard.getMessage(oldCommandMessageId));

            final CommandId currentCommandId = CommandId.random(shardId);
            final long currentRetryUntil = Math.addExact(
                    currentCommandId.routingId().logicalTimestampEpochMs(), config.commandRetryWindowMs());
            final DelayMessageId oldMessageId = new DelayMessageId(selfRoutingBytes(shardId, oldTime, 8));
            final PreparedCommand oldMessage = PreparedCommand.create(
                    shardId,
                    currentCommandId,
                    oldMessageId,
                    com.nereusstream.delay.protocol.CommandType.SCHEDULE,
                    currentRetryUntil,
                    CommandBodies.schedule(validIntent));
            assertEquals(
                    StableCode.INVALID_COMMAND,
                    shard.apply(oldMessage, position(shardId, 3, brokerTime + 3))
                            .stableCode());
            assertNull(shard.getMessage(oldMessageId));
        }
    }

    @Test
    void acceptsCompleteUnsignedPersistedShardSequences() {
        for (final int metadataKey : List.of(5, 11)) {
            final ShardStoreConfig config =
                    ShardStoreConfig.defaults(tempDir.resolve("unsigned-sequence-" + metadataKey));
            final ShardId shardId = new ShardId(RouteIncarnation.random(), 40 + metadataKey);
            try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                    ShardStore store = ShardStore.open(config, shardId, resources)) {
                final byte[] highBitSequence =
                        ByteBuffer.allocate(Long.BYTES).putLong(-1).array();
                store.write(batch ->
                        batch.putValue(ColumnFamily.META, 1, KeyCodec.metaFixed(metadataKey), highBitSequence));
            }
            try (SharedRocksDbResources resources = new SharedRocksDbResources(config)) {
                try (ShardStore reopened = ShardStore.open(config, shardId, resources)) {
                    final DelayShard shard = new DelayShard(reopened, DelayShardConfig.defaults());
                    if (metadataKey == 5) {
                        assertEquals(-1L, shard.mutationSequence());
                    } else {
                        assertEquals(-1L, shard.claimSequence());
                    }
                }
            }
        }
    }

    @Test
    void commandAppliedStartsShareClientCommandBatchesAndReplayIsIdempotent() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("command-applied-slo-batch"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 46);
        final SloObjective objective = commandAppliedObjective();
        final SloObservationOutboxLimits limits = new SloObservationOutboxLimits(8, 1L << 20);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("command-applied-slo-lane"));
        final PreparedCommand first = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("command-applied-first")),
                9_000);
        final PreparedCommand rejected = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane,
                        Long.MAX_VALUE - 1,
                        Long.MAX_VALUE,
                        OrderingMode.BEST_EFFORT,
                        Bytes.utf8("command-applied-rejected")),
                9_000);
        final SourcePosition firstPosition = position(shardId, 0, 1_000);
        final SourcePosition duplicatePosition = position(shardId, 1, 1_001);
        final SourcePosition rejectedPosition = position(shardId, 2, 1_002);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(
                    store, DelayShardConfig.defaults(), null, null, null, null, null, null, null, objective, limits);
            assertEquals(StableCode.SCHEDULED, shard.apply(first, firstPosition).stableCode());
            assertEquals(
                    StableCode.SCHEDULED, shard.apply(first, duplicatePosition).stableCode());
            assertEquals(
                    StableCode.INVALID_DELIVERY_WINDOW,
                    shard.apply(rejected, rejectedPosition).stableCode());

            final SloObservationOutboxStore outbox = new SloObservationOutboxStore(store);
            assertEquals(3, outbox.scan(10).size());
            assertNotNull(outbox.get(SloAuthoritativeStartFactory.commandApplied(objective, firstPosition)
                    .sampleId()));
            assertNotNull(outbox.get(SloAuthoritativeStartFactory.commandApplied(objective, duplicatePosition)
                    .sampleId()));
            assertNotNull(outbox.get(SloAuthoritativeStartFactory.commandApplied(objective, rejectedPosition)
                    .sampleId()));

            assertEquals(shard.apply(rejected, rejectedPosition), shard.apply(rejected, rejectedPosition));
            assertEquals(3, outbox.scan(10).size());
        }
    }

    @Test
    void commandReplayWithOnlyDueAdmissionObjectiveDoesNotMaterializeCommandAppliedStart() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("due-admission-only-command-replay"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 47);
        final SloObjective dueObjective = dueAdmissionObjective();
        final SloObservationOutboxLimits limits = new SloObservationOutboxLimits(8, 1L << 20);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("due-admission-only-replay-lane"));
        final PreparedCommand command = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("due-admission-only-replay")),
                9_000);
        final SourcePosition position = position(shardId, 0, 1_000);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(
                    store,
                    DelayShardConfig.defaults(),
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    dueObjective,
                    limits);

            assertEquals(StableCode.SCHEDULED, shard.apply(command, position).stableCode());
            assertEquals(StableCode.SCHEDULED, shard.apply(command, position).stableCode());
            assertTrue(new SloObservationOutboxStore(store).scan(10).isEmpty());
        }
    }

    @Test
    void commandAppliedOutboxCapacityAbortsTheBusinessBatch() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("command-applied-slo-capacity"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 47);
        final SloObjective objective = commandAppliedObjective();
        final SloObservationOutboxLimits limits = new SloObservationOutboxLimits(2, 1L << 20);
        final PreparedCommand first = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        DestinationLaneId.derive(Bytes.utf8("slo-capacity-first")),
                        2_000,
                        5_000,
                        OrderingMode.BEST_EFFORT,
                        Bytes.utf8("slo-capacity-first")),
                9_000);
        final PreparedCommand second = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        DestinationLaneId.derive(Bytes.utf8("slo-capacity-second")),
                        2_000,
                        5_000,
                        OrderingMode.BEST_EFFORT,
                        Bytes.utf8("slo-capacity-second")),
                9_000);
        final PreparedCommand third = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        DestinationLaneId.derive(Bytes.utf8("slo-capacity-third")),
                        2_000,
                        5_000,
                        OrderingMode.BEST_EFFORT,
                        Bytes.utf8("slo-capacity-third")),
                9_000);
        final SourcePosition firstPosition = position(shardId, 0, 1_000);
        final SourcePosition secondPosition = position(shardId, 1, 1_001);
        final SourcePosition thirdPosition = position(shardId, 2, 1_002);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(
                    store, DelayShardConfig.defaults(), null, null, null, null, null, null, null, objective, limits);
            assertEquals(StableCode.SCHEDULED, shard.apply(first, firstPosition).stableCode());
            assertEquals(
                    StableCode.SCHEDULED, shard.apply(second, secondPosition).stableCode());

            assertThrows(IllegalStateException.class, () -> shard.apply(third, thirdPosition));
            assertEquals(secondPosition, shard.lastAppliedSourcePosition());
            assertNull(shard.getMessage(third.delayMessageId()));
            assertEquals(2, new SloObservationOutboxStore(store).scan(10).size());
        }
    }

    @Test
    void mutationSequenceExhaustionFailsClosedBeforeCommandMutation() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("mutation-sequence-exhaustion"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 52);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("mutation-sequence-exhaustion-lane"));
        final PreparedCommand command = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("mutation-sequence-exhaustion")),
                9_000);
        final SourcePosition sourcePosition = position(shardId, 0, 1_000);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            store.write(batch -> batch.putValue(ColumnFamily.META, 1, KeyCodec.metaFixed(5), Bytes.u64beBits(-2L)));
            final DelayShard nearExhausted = new DelayShard(store, DelayShardConfig.defaults());

            assertEquals(
                    StableCode.SCHEDULED,
                    nearExhausted.apply(command, sourcePosition).stableCode());
            assertEquals(-1L, nearExhausted.mutationSequence());
            assertEquals(
                    -1L,
                    ByteBuffer.wrap(store.getValue(ColumnFamily.META, KeyCodec.metaFixed(5), 1)
                                    .payload())
                            .getLong());

            final DestinationLaneId blockedLane =
                    DestinationLaneId.derive(Bytes.utf8("mutation-sequence-exhaustion-blocked-lane"));
            final PreparedCommand blocked = PreparedCommand.schedule(
                    shardId,
                    new com.nereusstream.delay.protocol.ScheduleIntent(
                            blockedLane,
                            2_000,
                            5_000,
                            OrderingMode.BEST_EFFORT,
                            Bytes.utf8("mutation-sequence-exhaustion-blocked")),
                    9_000);
            final SourcePosition blockedPosition = position(shardId, 1, 1_001);
            assertThrows(ArithmeticException.class, () -> nearExhausted.apply(blocked, blockedPosition));
            assertNull(nearExhausted.getMessage(blocked.delayMessageId()));
            assertEquals(sourcePosition, nearExhausted.lastAppliedSourcePosition());
            assertEquals(-1L, nearExhausted.mutationSequence());
            assertEquals(
                    -1L,
                    ByteBuffer.wrap(store.getValue(ColumnFamily.META, KeyCodec.metaFixed(5), 1)
                                    .payload())
                            .getLong());
        }
    }

    @Test
    void activationRejectsPersistedAggregateQuotaDrift() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("quota-aggregate-drift"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 54);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("quota-aggregate-drift-lane"));
        final PreparedCommand command = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("quota-aggregate-drift")),
                9_000);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(command, position(shardId, 0, 1_000)).stableCode());
            final ShardQuota corrupt =
                    new ShardQuota(0, 0, 0, 0, 1, shard.quota().usageRevision());
            store.write(batch -> batch.putValue(ColumnFamily.META, 7, KeyCodec.metaQuota(1), corrupt.encode()));

            final IllegalStateException exception =
                    assertThrows(IllegalStateException.class, () -> new DelayShard(store, DelayShardConfig.defaults()));
            assertEquals("persisted shard quota disagrees with runtime state", exception.getMessage());
        }
    }

    @Test
    void activationRejectsPersistedClass2AggregateVectorDrift() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("quota-class2-drift"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 56);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("quota-class2-drift-lane"));
        final PreparedCommand command = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("quota-class2-drift")),
                9_000);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(command, position(shardId, 0, 1_000)).stableCode());
            final long[] corrupt = new long[CapacityDimension.COUNT];
            corrupt[CapacityDimension.ACTIVE_MESSAGES.wireValue() - 1] = 0;
            store.write(batch -> batch.putValue(
                    ColumnFamily.META, 7, KeyCodec.metaQuota(2), new CapacityVector(corrupt).canonicalBytes()));

            final IllegalStateException exception =
                    assertThrows(IllegalStateException.class, () -> new DelayShard(store, DelayShardConfig.defaults()));
            assertEquals("persisted quota aggregate disagrees with runtime state", exception.getMessage());
        }
    }

    @Test
    void class1LegacyQuotaIsRemovedAndLaneRevisionSurvivesRestart() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("quota-class1-migration"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 57);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("quota-class1-migration-lane"));
        final PreparedCommand first = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("quota-class1-first")),
                9_000);
        final PreparedCommand second = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 3_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("quota-class1-second")),
                9_000);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(first, position(shardId, 0, 1_000)).stableCode());
            store.write(batch -> batch.putValue(
                    ColumnFamily.META, 7, KeyCodec.metaQuota(1), shard.quota().encode()));
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(second, position(shardId, 1, 1_001)).stableCode());
            assertNull(store.getValue(ColumnFamily.META, KeyCodec.metaQuota(1), 7));
            assertEquals(2, shard.quota().usageRevision());
        }

        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(2, reopened.quota().usageRevision());
            assertEquals(2, reopened.quotaAggregateUsage().amount(CapacityDimension.ACTIVE_MESSAGES));
        }
    }

    @Test
    void activationRejectsPersistedOutcomeReserveDrift() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("outcome-reserve-drift"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 55);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            new DelayShard(store, DelayShardConfig.defaults());
            store.write(batch -> batch.putValue(
                    ColumnFamily.META, 7, KeyCodec.metaQuota(2), new OutcomeReserveUsage(1, 1).encode()));

            final IllegalStateException exception =
                    assertThrows(IllegalStateException.class, () -> new DelayShard(store, DelayShardConfig.defaults()));
            assertEquals("persisted outcome reserve disagrees with runtime state", exception.getMessage());
        }
    }

    @Test
    void activationRejectsQuotaClassesWithoutFrozenValueSchemas() {
        for (final int quotaClass : List.of(4, 5)) {
            final ShardStoreConfig config =
                    ShardStoreConfig.defaults(tempDir.resolve("unsupported-quota-class-" + quotaClass));
            final ShardId shardId = new ShardId(RouteIncarnation.random(), 5_500 + quotaClass);
            try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                    ShardStore store = ShardStore.open(config, shardId, resources)) {
                store.write(batch -> batch.putValue(
                        ColumnFamily.META, 7, KeyCodec.metaQuota(quotaClass), Bytes.utf8("unfrozen-projection")));

                final IllegalStateException exception = assertThrows(
                        IllegalStateException.class, () -> new DelayShard(store, DelayShardConfig.defaults()));
                assertEquals(
                        "meta/QUOTA quotaClass=" + quotaClass
                                + " value schema is not implemented; activation is fail-closed",
                        exception.getMessage());
            }
        }
    }

    @Test
    void terminalGenerationLookupRejectsKeyValueIdentityMismatch() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("terminal-key-mismatch"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 53);
        final DelayMessageId keyMessageId = DelayMessageId.random(shardId);
        final DelayMessageId valueMessageId = DelayMessageId.random(shardId);
        final SourcePosition source = position(shardId, 0, 1_000);
        final TerminalGenerationRecord misplaced = new TerminalGenerationRecord(
                valueMessageId, 0, MessageStatus.CANCELED, StableCode.CANCELED, 1, source.canonicalBytes(), false);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            store.write(batch -> batch.putValue(
                    ColumnFamily.TERMINAL, 1, KeyCodec.terminalGeneration(keyMessageId, 0), misplaced.encode()));

            assertThrows(IllegalStateException.class, () -> shard.getTerminalGeneration(keyMessageId, 0));
        }
    }

    @Test
    void systemMutationResultLookupRejectsKeyValueIdentityMismatch() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("system-result-key-mismatch"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 56);
        final byte[] keyMutationId = Bytes.sha256(Bytes.utf8("system-result-key"));
        final byte[] valueMutationId = Bytes.sha256(Bytes.utf8("system-result-value"));
        final byte[] mutationHash = Bytes.sha256(Bytes.utf8("system-result-hash"));
        final byte[] author = AuthorIdentity.service(Bytes.utf8("system-result-service"), Bytes.utf8("run-1"), 1)
                .canonicalBytes();
        final SystemMutationResult misplaced = new SystemMutationResult(
                valueMutationId,
                mutationHash,
                SystemMutationType.TIME_FENCE,
                9_000,
                author,
                ApplyStatus.APPLIED,
                StableCode.OK,
                position(shardId, 0, 1_000).canonicalBytes());
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            store.write(batch -> batch.putValue(
                    ColumnFamily.DEDUPE,
                    SystemMutationResult.VALUE_TYPE,
                    KeyCodec.dedupeSystemMutation(keyMutationId),
                    misplaced.encode()));

            assertThrows(IllegalStateException.class, () -> shard.getSystemMutationResult(keyMutationId));
        }
    }

    @Test
    void messageLookupRejectsForeignSourcePosition() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("message-source-shard-mismatch"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 59);
        final ShardId otherShardId = new ShardId(RouteIncarnation.random(), 60);
        final DelayMessageId messageId = DelayMessageId.random(shardId);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("message-source-shard-mismatch-lane"));
        final MessageRecord misplaced = new MessageRecord(
                MessageStatus.SCHEDULED,
                0,
                1,
                2_000,
                5_000,
                lane,
                OrderingMode.BEST_EFFORT,
                Bytes.utf8("payload"),
                position(otherShardId, 0, 1_000).canonicalBytes());
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            store.write(batch -> batch.putValue(ColumnFamily.ID, 1, KeyCodec.idMessage(messageId), misplaced.encode()));

            assertThrows(IllegalStateException.class, () -> shard.getMessage(messageId));
        }
    }

    @Test
    void routeKeyLookupsRejectForeignMessageShardBeforeMissingRead() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("missing-foreign-message-shard"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 57);
        final ShardId foreignShardId = new ShardId(RouteIncarnation.random(), 58);
        final DelayMessageId foreignMessageId = DelayMessageId.random(foreignShardId);
        final CommandId foreignCommandId = CommandId.random(foreignShardId);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertThrows(IllegalStateException.class, () -> shard.getMessage(foreignMessageId));
            assertThrows(IllegalStateException.class, () -> shard.findClaimForMessage(foreignMessageId));
            assertThrows(IllegalStateException.class, () -> shard.getTerminalGeneration(foreignMessageId, 0));
            assertThrows(IllegalStateException.class, () -> shard.getDlqExportRecord(foreignMessageId, 0));
            assertThrows(IllegalStateException.class, () -> shard.getCommandResult(foreignCommandId));
        }
    }

    @Test
    void commandResultLookupRejectsForeignSourcePosition() {
        final ShardStoreConfig config =
                ShardStoreConfig.defaults(tempDir.resolve("command-result-source-shard-mismatch"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 62);
        final ShardId otherShardId = new ShardId(RouteIncarnation.random(), 63);
        final PreparedCommand command = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        DestinationLaneId.derive(Bytes.utf8("command-result-source-shard-mismatch-lane")),
                        2_000,
                        5_000,
                        OrderingMode.BEST_EFFORT,
                        Bytes.utf8("payload")),
                9_000);
        final CommandResult misplaced = new CommandResult(
                ApplyStatus.REJECTED,
                StableCode.INVALID_COMMAND,
                -1,
                0,
                null,
                position(otherShardId, 0, 1_000).canonicalBytes());
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            store.write(batch -> batch.putValue(
                    ColumnFamily.DEDUPE, 2, KeyCodec.dedupeResult(command.commandId()), misplaced.encode()));

            assertThrows(IllegalStateException.class, () -> shard.getCommandResult(command.commandId()));
        }
    }

    @Test
    void commandDedupeLookupRejectsForeignSourcePosition() {
        final ShardStoreConfig config =
                ShardStoreConfig.defaults(tempDir.resolve("command-dedupe-source-shard-mismatch"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 61);
        final ShardId otherShardId = new ShardId(RouteIncarnation.random(), 62);
        final PreparedCommand command = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        DestinationLaneId.derive(Bytes.utf8("command-dedupe-source-shard-mismatch-lane")),
                        2_000,
                        5_000,
                        OrderingMode.BEST_EFFORT,
                        Bytes.utf8("payload")),
                9_000);
        final CommandResult misplaced = new CommandResult(
                ApplyStatus.REJECTED,
                StableCode.INVALID_COMMAND,
                -1,
                0,
                null,
                position(otherShardId, 0, 1_000).canonicalBytes());
        final CommandDedupeRecord record = new CommandDedupeRecord(command.commandHash(), misplaced);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            store.write(batch -> batch.putValue(
                    ColumnFamily.DEDUPE, 1, KeyCodec.dedupeCommand(command.commandId()), record.encode()));

            assertThrows(IllegalStateException.class, () -> shard.apply(command, position(shardId, 0, 1_001)));
        }
    }

    @Test
    void terminalGenerationConstructionRejectsForeignSourcePosition() {
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 64);
        final ShardId otherShardId = new ShardId(RouteIncarnation.random(), 65);
        final DelayMessageId messageId = DelayMessageId.random(shardId);
        assertThrows(
                IllegalArgumentException.class,
                () -> new TerminalGenerationRecord(
                        messageId,
                        0,
                        MessageStatus.CANCELED,
                        StableCode.CANCELED,
                        1,
                        position(otherShardId, 0, 1_000).canonicalBytes(),
                        false));
    }

    @Test
    void publishAttemptConstructionRejectsForeignSourcePosition() {
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 66);
        final ShardId otherShardId = new ShardId(RouteIncarnation.random(), 67);
        final DelayMessageId messageId = DelayMessageId.random(shardId);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("attempt-source-shard-mismatch-lane"));
        final byte[] attemptId = Bytes.sha256(Bytes.utf8("attempt-source-shard-mismatch-attempt"));
        final byte[] claimId = Bytes.sha256(Bytes.utf8("attempt-source-shard-mismatch-claim"));
        assertThrows(
                IllegalArgumentException.class,
                () -> PublishAttemptLedger.publishing(
                        messageId,
                        0,
                        attemptId,
                        claimId,
                        1,
                        1,
                        lane,
                        new byte[16],
                        Bytes.sha256(Bytes.utf8("attempt-owner")),
                        new byte[16],
                        Bytes.sha256(Bytes.utf8("attempt-prepared")),
                        Bytes.utf8("attempt-admission"),
                        position(otherShardId, 0, 1_000).canonicalBytes()));
    }

    @Test
    void claimLookupRejectsForeignMessageShard() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("claim-message-shard-mismatch"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 75);
        final ShardId otherShardId = new ShardId(RouteIncarnation.random(), 76);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("claim-message-shard-mismatch-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                otherShardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("claim-message-shard-mismatch")),
                9_000);
        final AuthorIdentity owner = AuthorIdentity.owner(
                Bytes.utf8("claim-mismatch-deployment"),
                Bytes.utf8("claim-mismatch-worker"),
                1,
                Bytes.sha256(Bytes.utf8("claim-mismatch-lease")));
        final ClaimRecord claim;
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, otherShardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, position(otherShardId, 0, 1_000)).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            claim = shard.claimForPublish(schedule.delayMessageId(), owner, 3_000, new byte[0], chargeVector());
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            store.write(batch ->
                    batch.putValue(ColumnFamily.INFLIGHT, ClaimRecord.VALUE_TYPE, claim.encodedKey(), claim.encode()));

            assertThrows(IllegalStateException.class, () -> shard.getClaim(claim.claimId(), claim.ownerEpoch()));
        }
    }

    @Test
    void activationRejectsForeignAppliedSourcePosition() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("applied-source-shard-mismatch"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 68);
        final ShardId otherShardId = new ShardId(RouteIncarnation.random(), 69);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            store.write(batch -> batch.putValue(
                    ColumnFamily.META,
                    1,
                    KeyCodec.metaFixed(3),
                    position(otherShardId, 0, 1_000).canonicalBytes()));

            assertThrows(IllegalStateException.class, () -> new DelayShard(store, DelayShardConfig.defaults()));
        }
    }

    @Test
    void activationRejectsForeignSourcePositionInProfileControlState() {
        final ShardStoreConfig config =
                ShardStoreConfig.defaults(tempDir.resolve("profile-control-source-shard-mismatch"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 70);
        final ShardId otherShardId = new ShardId(RouteIncarnation.random(), 71);
        final ProfileRef profile = new ProfileRef(bytes(4, 1), 1, bytes(32, 2), ProfileKind.DESTINATION);
        final com.nereusstream.delay.protocol.ProfileBindingControlState state =
                com.nereusstream.delay.protocol.ProfileBindingControlState.empty()
                        .activate(profile, position(otherShardId, 0, 1_000));
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            store.write(batch -> batch.putValue(ColumnFamily.META, 10, KeyCodec.metaFixed(13), state.canonicalBytes()));

            assertThrows(IllegalStateException.class, () -> new DelayShard(store, DelayShardConfig.defaults()));
        }
    }

    @Test
    void laneTerminalGuardLookupRejectsForeignSourcePosition() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("lane-guard-source-shard-mismatch"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 72);
        final ShardId otherShardId = new ShardId(RouteIncarnation.random(), 73);
        final ProfileRef destination = new ProfileRef(bytes(4, 1), 1, bytes(32, 2), ProfileKind.DESTINATION);
        final ProfileRef capability = new ProfileRef(bytes(4, 3), 1, bytes(32, 4), ProfileKind.DELIVERY_CAPABILITY);
        final byte[] tuple = ProtocolTestFixtures.canonicalKafkaLaneTuple(destination, capability);
        final DestinationLaneId lane = DestinationLaneId.derive(tuple);
        final LaneTerminalGuard misplaced = new LaneTerminalGuard(
                bytes(16, 5), 1, position(otherShardId, 0, 1_000), destination, capability, tuple, bytes(32, 6), 1);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            store.write(batch -> batch.putValue(
                    ColumnFamily.META,
                    2,
                    KeyCodec.metaLane(lane),
                    LaneRecordEnvelope.terminal(misplaced).canonicalBytes()));

            assertThrows(IllegalStateException.class, () -> shard.getLaneTerminalGuard(lane));
        }
    }

    @Test
    void typedActiveLaneStateIsReadAndUpdatedWithoutLegacyDowngrade() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("typed-lane-state-runtime"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 81);
        final ProfileRef destination = new ProfileRef(bytes(4, 1), 1, bytes(32, 2), ProfileKind.DESTINATION);
        final ProfileRef capability = new ProfileRef(bytes(4, 3), 1, bytes(32, 4), ProfileKind.DELIVERY_CAPABILITY);
        final byte[] tuple = ProtocolTestFixtures.canonicalKafkaLaneTuple(destination, capability);
        final DestinationLaneId lane = DestinationLaneId.derive(tuple);
        final ActiveLaneState state = new ActiveLaneState(
                lane,
                bytes(16, 5),
                AdmissionGate.OPEN,
                RuntimeReadiness.BLOCKED,
                LaneRuntimeBlockReason.CAPABILITY,
                1,
                1,
                destination,
                capability,
                tuple,
                1,
                zeroChargeVector(),
                null,
                null,
                LaneCircuitState.CLOSED,
                0,
                0,
                0,
                0,
                null,
                null,
                null);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final byte[] laneQuota = LaneQuotaUsageProjection.empty()
                    .ensureLane(lane, state.laneIncarnation(), 1)
                    .canonicalBytes();
            store.write(batch -> {
                batch.putValue(
                        ColumnFamily.META,
                        2,
                        KeyCodec.metaLane(lane),
                        LaneRecordEnvelope.active(state).canonicalBytes());
                batch.putValue(ColumnFamily.META, 7, KeyCodec.metaQuota(3), laneQuota);
            });
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());

            assertEquals(lane, shard.getLane(lane).laneId());
            shard.updateLaneGate(lane, 1, AdmissionGate.CLOSED);

            final LaneRecordEnvelope persisted =
                    LaneRecordEnvelope.decode(store.getValue(ColumnFamily.META, KeyCodec.metaLane(lane), 2)
                            .payload());
            assertTrue(persisted.typedActiveState().isPresent());
            final ActiveLaneState next = persisted.activeState();
            assertEquals(AdmissionGate.CLOSED, next.admissionGate());
            assertEquals(RuntimeReadiness.BLOCKED, next.runtimeReadiness());
            assertEquals(state.destinationProfile(), next.destinationProfile());
            assertEquals(state.capabilityProfile(), next.capabilityProfile());
            assertArrayEquals(state.canonicalLaneTuple(), next.canonicalLaneTuple());
            assertArrayEquals(state.laneIncarnation(), next.laneIncarnation());
            assertEquals(state.laneUsage(), next.laneUsage());
        }
    }

    @Test
    void typedActiveLaneStateRequiresPersistedPerLaneQuotaProjection() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("typed-lane-state-missing-quota"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 82);
        final ActiveLaneState state = typedActiveLaneState(zeroChargeVector());
        final DestinationLaneId lane = state.laneId();
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            store.write(batch -> batch.putValue(
                    ColumnFamily.META,
                    2,
                    KeyCodec.metaLane(lane),
                    LaneRecordEnvelope.active(state).canonicalBytes()));

            assertThrows(IllegalStateException.class, () -> new DelayShard(store, DelayShardConfig.defaults()));
        }
    }

    @Test
    void typedActiveLaneStateRejectsUsageDriftFromPerLaneQuotaProjection() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("typed-lane-state-quota-drift"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 83);
        final PublishAdmissionBody.ChargeVector driftedUsage =
                new PublishAdmissionBody.ChargeVector(1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0);
        final ActiveLaneState state = typedActiveLaneState(driftedUsage);
        final DestinationLaneId lane = state.laneId();
        final byte[] laneQuota = LaneQuotaUsageProjection.empty()
                .ensureLane(lane, state.laneIncarnation(), 1)
                .canonicalBytes();
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            store.write(batch -> {
                batch.putValue(
                        ColumnFamily.META,
                        2,
                        KeyCodec.metaLane(lane),
                        LaneRecordEnvelope.active(state).canonicalBytes());
                batch.putValue(ColumnFamily.META, 7, KeyCodec.metaQuota(3), laneQuota);
            });

            assertThrows(IllegalStateException.class, () -> new DelayShard(store, DelayShardConfig.defaults()));
        }
    }

    @Test
    void typedActiveLaneStateRejectsReadyKeyDriftAtConstruction() {
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 84);
        assertThrows(IllegalArgumentException.class, () -> typedReadyLaneState(shardId, Bytes.utf8("wrong-ready-key")));
    }

    /** Compatibility name retained for the implementation-status matrix. */
    @Test
    void typedActiveLaneStateRejectsReadyKeyDriftBeforeActivation() {
        typedActiveLaneStateRejectsReadyKeyDriftAtConstruction();
    }

    @Test
    void typedReadyProjectionRefreshesEarliestActionBoundaryFromCurrentHead() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("typed-lane-state-action-boundary"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 85);
        final ActiveLaneState template = typedActiveLaneState(zeroChargeVector());
        final DestinationLaneId lane = template.laneId();
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("typed-action-boundary")),
                9_000);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, position(shardId, 0, 1_000)).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final LaneRecord readyLane = shard.getLane(lane);
            final PublishAdmissionBody.ChargeVector usage = LaneQuotaUsageProjection.decode(
                            shard.laneQuotaUsage().canonicalBytes())
                    .usageFor(lane, readyLane.laneIncarnation());
            final byte[] certificate = PublishAdmissionBody.decode(Fixture.createForSourceWithLane(
                                    shardId,
                                    schedule.delayMessageId(),
                                    readyLane.laneIncarnation(),
                                    Bytes.utf8("timeline"),
                                    1,
                                    1,
                                    0,
                                    Bytes.sha256(Bytes.utf8("obligations")),
                                    Bytes.sha256(Bytes.utf8("semantic")),
                                    lane.bytes())
                            .body())
                    .readyCertificate()
                    .canonicalBytes();
            final ActiveLaneState stale = new ActiveLaneState(
                    lane,
                    readyLane.laneIncarnation(),
                    readyLane.admissionGate(),
                    readyLane.runtimeReadiness(),
                    null,
                    readyLane.laneControlVersion(),
                    readyLane.laneVersion(),
                    template.destinationProfile(),
                    template.capabilityProfile(),
                    template.canonicalLaneTuple(),
                    readyLane.weight(),
                    usage,
                    1L,
                    readyLane.nextEligibleAtEpochMs(),
                    LaneCircuitState.CLOSED,
                    0,
                    0,
                    0,
                    0,
                    KeyCodec.timelineReady(readyLane.nextEligibleAtEpochMs(), lane, readyLane.laneVersion()),
                    certificate,
                    null);
            store.write(batch -> batch.putValue(
                    ColumnFamily.META,
                    2,
                    KeyCodec.metaLane(lane),
                    LaneRecordEnvelope.active(stale).canonicalBytes()));
            assertThrows(IllegalStateException.class, () -> shard.discoverReady(10_000, 1));
            final com.nereusstream.delay.scheduler.PersistentLaneScheduler scheduler =
                    com.nereusstream.delay.scheduler.PersistentLaneSchedulerTestSupport.defaults(store);
            com.nereusstream.delay.scheduler.PersistentLaneSchedulerTestSupport.register(
                    scheduler, shard.getLane(lane));
            assertThrows(
                    IllegalStateException.class,
                    () ->
                            com.nereusstream.delay.scheduler.PersistentLaneSchedulerTestSupport
                                    .rebuildFromAuthoritativeReady(scheduler, 1));
            shard.rebuildReadyIndexes();

            final ActiveLaneState persisted = LaneRecordEnvelope.decode(
                            store.getValue(ColumnFamily.META, KeyCodec.metaLane(lane), 2)
                                    .payload())
                    .activeState();
            assertEquals(2_000L, persisted.earliestActionAtEpochMs());
            assertEquals(2_000L, persisted.nextEligibleAtEpochMs());
            assertEquals(
                    1,
                    com.nereusstream.delay.scheduler.PersistentLaneSchedulerTestSupport.rebuildFromAuthoritativeReady(
                            scheduler, 1));
        }
    }

    @Test
    void laneLookupRejectsKeyValueIdentityMismatch() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("lane-key-mismatch"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 57);
        final DestinationLaneId keyLane = DestinationLaneId.derive(Bytes.utf8("lane-key"));
        final DestinationLaneId valueLane = DestinationLaneId.derive(Bytes.utf8("lane-value"));
        final LaneRecord misplaced =
                new LaneRecord(valueLane, new byte[16], 1, 0, AdmissionGate.OPEN, RuntimeReadiness.READY, 1, 0);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            store.write(batch -> batch.putValue(
                    ColumnFamily.META,
                    2,
                    KeyCodec.metaLane(keyLane),
                    LaneRecordEnvelope.active(misplaced.encode()).canonicalBytes()));

            assertThrows(IllegalStateException.class, () -> shard.getLane(keyLane));
        }
    }

    @Test
    void laneCloseCursorLookupRejectsKeyValueIdentityMismatch() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("close-cursor-key-mismatch"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 58);
        final DestinationLaneId keyLane = DestinationLaneId.derive(Bytes.utf8("close-cursor-key"));
        final DestinationLaneId valueLane = DestinationLaneId.derive(Bytes.utf8("close-cursor-value"));
        final LaneRecord lane =
                new LaneRecord(keyLane, new byte[16], 1, 0, AdmissionGate.CLOSED, RuntimeReadiness.BLOCKED, 1, 0);
        final byte[] closeSource = position(shardId, 0, 1_000).canonicalBytes();
        final LaneCloseMaterializationCursor misplaced = new LaneCloseMaterializationCursor(
                valueLane,
                new byte[16],
                1,
                closeSource,
                LaneCloseMaterializationCursor.Phase.MESSAGES,
                null,
                0,
                0,
                0,
                0);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            store.write(batch -> {
                batch.putValue(
                        ColumnFamily.META,
                        2,
                        KeyCodec.metaLane(keyLane),
                        LaneRecordEnvelope.active(lane.encode()).canonicalBytes());
                batch.putValue(
                        ColumnFamily.TIMELINE,
                        LaneCloseMaterializationCursor.VALUE_TYPE,
                        KeyCodec.timelineSystem(LaneCloseMaterializationCursor.SYSTEM_WORK_KIND, 0, keyLane.bytes(), 1),
                        misplaced.canonicalBytes());
            });

            assertThrows(IllegalStateException.class, () -> shard.getLaneCloseCursor(keyLane));
        }
    }

    @Test
    void laneCloseMaterializationDiscoveryRejectsForeignSourcePosition() {
        final ShardStoreConfig config =
                ShardStoreConfig.defaults(tempDir.resolve("close-discovery-source-shard-mismatch"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 79);
        final ShardId otherShardId = new ShardId(RouteIncarnation.random(), 80);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("close-discovery-source-shard-mismatch"));
        final LaneRecord closed =
                new LaneRecord(lane, new byte[16], 1, 0, AdmissionGate.CLOSED, RuntimeReadiness.BLOCKED, 1, 0);
        final LaneCloseMaterializationCursor misplaced = new LaneCloseMaterializationCursor(
                lane,
                closed.laneIncarnation(),
                closed.laneControlVersion(),
                position(otherShardId, 0, 1_000).canonicalBytes(),
                LaneCloseMaterializationCursor.Phase.MESSAGES,
                null,
                0,
                0,
                0,
                0);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            store.write(batch -> {
                batch.putValue(
                        ColumnFamily.META,
                        2,
                        KeyCodec.metaLane(lane),
                        LaneRecordEnvelope.active(closed.encode()).canonicalBytes());
                batch.putValue(
                        ColumnFamily.TIMELINE,
                        LaneCloseMaterializationCursor.VALUE_TYPE,
                        KeyCodec.timelineSystem(
                                LaneCloseMaterializationCursor.SYSTEM_WORK_KIND,
                                0,
                                lane.bytes(),
                                closed.laneControlVersion()),
                        misplaced.canonicalBytes());
            });

            assertThrows(IllegalStateException.class, () -> shard.discoverLaneCloseMaterialization(1));
        }
    }

    @Test
    void admissionBudgetConfigRequiresAPositiveTotalAndSmallerUncertainBudget() {
        assertThrows(
                IllegalArgumentException.class,
                () -> new DelayShardConfig(10_000, 1, 20_000, 10, 100, 4, 3, 100, 10_000, 0, 0));
        assertThrows(
                IllegalArgumentException.class,
                () -> new DelayShardConfig(10_000, 1, 20_000, 10, 100, 4, 3, 100, 10_000, 1, 1));
    }

    @Test
    void cancelAndRescheduleRemainTooLateWhenUncertainObligationSurvivesCurrentWorkProjection() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("uncertain-control-guard"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 27);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("uncertain-control-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("uncertain-control")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 1_001);
        final KafkaSourcePosition unknownPosition = position(shardId, 2, 1_002);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final byte[] attemptId = Bytes.sha256(Bytes.utf8("uncertain-control-attempt"));
            final PublishAttemptLedger admission = PublishAttemptLedger.publishing(
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    Bytes.sha256(Bytes.utf8("uncertain-control-claim")),
                    42,
                    1,
                    lane,
                    new byte[16],
                    Bytes.sha256(Bytes.utf8("uncertain-control-owner")),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("uncertain-control-prepared")),
                    Bytes.utf8("admission"),
                    admissionPosition.canonicalBytes());
            shard.admitPublishAttempt(admission, admissionPosition);
            shard.applyUnknownPublishOutcome(
                    attemptId, 42, Bytes.utf8("unknown-outcome"), Bytes.utf8("unknown-evidence"), unknownPosition);

            final MessageRecord uncertain = shard.getMessage(schedule.delayMessageId());
            final MessageRecord scheduledProjection = new MessageRecord(
                            MessageStatus.SCHEDULED,
                            uncertain.generation(),
                            uncertain.stateVersion() + 1,
                            uncertain.deliverAtEpochMs(),
                            uncertain.expireAtEpochMs(),
                            uncertain.laneId(),
                            uncertain.orderingMode(),
                            uncertain.payload(),
                            uncertain.scheduleSourcePosition(),
                            uncertain.payloadReference(),
                            uncertain.retryEligibilityAtEpochMs())
                    .withRuntimeIndex(GenerationRuntimeIndex.none(
                            GenerationAggregateState.UNCERTAIN,
                            uncertain.runtimeIndex().attemptObligations(),
                            uncertain.runtimeIndex().admissionsUsed(),
                            uncertain.runtimeIndex().uncertainRetryAdmissionsUsed(),
                            uncertain.runtimeIndex().possibleDestinationDuplicate(),
                            uncertain.runtimeIndex().runtimeRevision() + 1));
            store.write(batch -> batch.putValue(
                    ColumnFamily.ID, 1, KeyCodec.idMessage(schedule.delayMessageId()), scheduledProjection.encode()));

            final PreparedCommand cancel = PreparedCommand.cancel(shardId, schedule.delayMessageId(), 0, 9_000);
            assertEquals(
                    StableCode.TOO_LATE,
                    shard.apply(cancel, position(shardId, 3, 1_003)).stableCode());
            final PreparedCommand reschedule =
                    PreparedCommand.reschedule(shardId, schedule.delayMessageId(), 0, 3_000, 6_000, 9_000);
            assertEquals(
                    StableCode.TOO_LATE,
                    shard.apply(reschedule, position(shardId, 4, 1_004)).stableCode());
            assertEquals(
                    MessageStatus.SCHEDULED,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertEquals(
                    1,
                    shard.getMessage(schedule.delayMessageId())
                            .runtimeIndex()
                            .attemptObligations()
                            .size());
        }
    }

    @Test
    void attemptJournalProjectionIsDurableWithoutAdvancingShardSourcePosition() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("attempt-journal-projection"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 28);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("attempt-journal-projection-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("attempt-journal-projection")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 1_001);
        final byte[] attemptId = Bytes.sha256(Bytes.utf8("attempt-journal-projection-attempt"));
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final PublishAttemptLedger admission = PublishAttemptLedger.publishing(
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    Bytes.sha256(Bytes.utf8("attempt-journal-projection-claim")),
                    42,
                    1,
                    lane,
                    new byte[16],
                    Bytes.sha256(Bytes.utf8("attempt-journal-projection-owner")),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("attempt-journal-projection-prepared")),
                    Bytes.utf8("admission"),
                    admissionPosition.canonicalBytes());
            shard.admitPublishAttempt(admission, admissionPosition);

            final byte[] mappedPosition = Bytes.sha256(Bytes.utf8("attempt-journal-mapped"));
            final PublishAttemptLedger mapped = shard.recordAttemptJournalMapping(attemptId, 42, 0, mappedPosition);
            assertTrue(mapped.mappingDurable());
            assertArrayEquals(mappedPosition, mapped.journalPosition());
            final PublishAttemptLedger pending = shard.markAttemptJournalRetirementPending(attemptId, 42);
            assertTrue(pending.retirementPending());
            final byte[] retiredPosition = Bytes.sha256(Bytes.utf8("attempt-journal-retired"));
            final PublishAttemptLedger retired = shard.recordAttemptJournalRetirement(attemptId, 42, retiredPosition);
            assertFalse(retired.retirementPending());
            assertArrayEquals(retiredPosition, retired.journalPosition());
            assertEquals(admissionPosition, shard.lastAppliedSourcePosition());
        }

        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, DelayShardConfig.defaults());
            final PublishAttemptLedger recovered = reopened.findOpenPublishAttempt(attemptId);
            assertNotNull(recovered);
            assertEquals(0, recovered.journalSequenceId());
            assertTrue(recovered.mappingDurable());
            assertFalse(recovered.retirementPending());
            assertArrayEquals(Bytes.sha256(Bytes.utf8("attempt-journal-retired")), recovered.journalPosition());
            assertEquals(admissionPosition, reopened.lastAppliedSourcePosition());
        }
    }

    @Test
    void appliesScheduleCancelAndRescheduleAtomicallyAndReplaysIdempotently() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir);
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 0);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("lane-a"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("hello")),
                9_000);
        final KafkaSourcePosition position0 = position(shardId, 0, 1_000);
        final KafkaSourcePosition position1 = position(shardId, 1, 1_100);
        final KafkaSourcePosition position2 = position(shardId, 2, 1_200);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            final CommandResult scheduled = shard.apply(schedule, position0);
            assertEquals(StableCode.SCHEDULED, scheduled.stableCode());
            assertEquals(
                    MessageStatus.SCHEDULED,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertEquals(
                    GenerationAggregateState.SCHEDULED,
                    shard.getMessage(schedule.delayMessageId()).runtimeIndex().aggregateState());
            assertEquals(
                    CurrentSendWorkKind.TIMELINE,
                    shard.getMessage(schedule.delayMessageId()).runtimeIndex().currentWorkKind());
            assertEquals(
                    TimelineWorkKind.INITIAL_SCHEDULE,
                    shard.getMessage(schedule.delayMessageId())
                            .runtimeIndex()
                            .timeline()
                            .workKind());
            assertNotNull(store.getValue(
                    ColumnFamily.TIMELINE,
                    KeyCodec.timelineDue(lane, 2_000, position0.sourceOrderToken(), schedule.delayMessageId(), 0),
                    1));
            assertNotNull(store.getValue(
                    ColumnFamily.TIMELINE, KeyCodec.timelineExpiry(5_000, lane, schedule.delayMessageId(), 0), 1));
            assertEquals(0, shard.discoverDue(1_999, 10).size());
            assertEquals(1, shard.discoverDue(2_000, 10).size());
            assertEquals(1, shard.discoverExpiry(5_000, 10).size());

            assertEquals(scheduled, shard.apply(schedule, position0));

            final PreparedCommand reschedule =
                    PreparedCommand.reschedule(shardId, schedule.delayMessageId(), 0, 3_000, 6_000, 9_000);
            final CommandResult superseded = shard.apply(reschedule, position1);
            assertEquals(StableCode.SUPERSEDED, superseded.stableCode());
            assertEquals(1, shard.getMessage(schedule.delayMessageId()).generation());
            assertEquals(
                    MessageStatus.SUPERSEDED,
                    shard.getTerminalGeneration(schedule.delayMessageId(), 0).status());
            assertEquals(
                    2, shard.getTerminalGeneration(schedule.delayMessageId(), 0).stateVersion());

            final PreparedCommand cancel = PreparedCommand.cancel(shardId, schedule.delayMessageId(), 1, 9_000);
            final CommandResult canceled = shard.apply(cancel, position2);
            assertEquals(StableCode.CANCELED, canceled.stableCode());
            assertEquals(
                    MessageStatus.CANCELED,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertEquals(
                    MessageStatus.CANCELED,
                    shard.getTerminalGeneration(schedule.delayMessageId(), 1).status());
            assertEquals(
                    3, shard.getTerminalGeneration(schedule.delayMessageId(), 1).stateVersion());
            assertNull(store.getValue(
                    ColumnFamily.TIMELINE,
                    KeyCodec.timelineDue(lane, 3_000, position1.sourceOrderToken(), schedule.delayMessageId(), 1),
                    1));
            assertNull(store.getValue(
                    ColumnFamily.TIMELINE, KeyCodec.timelineExpiry(6_000, lane, schedule.delayMessageId(), 1), 1));
            assertEquals(0, shard.discoverDue(10_000, 10).size());
            assertEquals(0, shard.discoverExpiry(10_000, 10).size());
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(position2, reopened.lastAppliedSourcePosition());
            assertEquals(
                    MessageStatus.CANCELED,
                    reopened.getMessage(schedule.delayMessageId()).status());
        }
    }

    @Test
    void timelineDiscoveryRejectsOrphanDueAndExpiryEntries() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("timeline-discovery-orphan"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 81);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("timeline-discovery-orphan-lane"));
        final DelayMessageId messageId = DelayMessageId.random(shardId);
        final KafkaSourcePosition sourcePosition = position(shardId, 0, 1_000);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            store.write(batch -> {
                batch.putValue(
                        ColumnFamily.TIMELINE,
                        1,
                        KeyCodec.timelineDue(lane, 2_000, sourcePosition.sourceOrderToken(), messageId, 0),
                        new TimelineEntry(messageId, 0).encode());
                batch.putValue(
                        ColumnFamily.TIMELINE,
                        1,
                        KeyCodec.timelineExpiry(5_000, lane, messageId, 0),
                        new TimelineEntry(messageId, 0).encode());
            });
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertThrows(IllegalStateException.class, () -> shard.discoverDue(2_000, 1));
            assertThrows(IllegalStateException.class, () -> shard.discoverExpiry(5_000, 1));
        }
    }

    @Test
    void messageGenerationAndStateVersionOverflowFailClosedBeforeMutation() {
        final ShardId stateVersionShardId = new ShardId(RouteIncarnation.random(), 41);
        final DestinationLaneId stateVersionLane = DestinationLaneId.derive(Bytes.utf8("state-version-overflow"));
        final PreparedCommand stateVersionSchedule = PreparedCommand.schedule(
                stateVersionShardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        stateVersionLane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("state-version-overflow")),
                9_000);
        final KafkaSourcePosition stateVersionSchedulePosition = position(stateVersionShardId, 0, 1_000);
        final KafkaSourcePosition stateVersionCancelPosition = position(stateVersionShardId, 1, 1_001);
        final ShardStoreConfig stateVersionConfig =
                ShardStoreConfig.defaults(tempDir.resolve("state-version-overflow"));
        try (SharedRocksDbResources resources = new SharedRocksDbResources(stateVersionConfig);
                ShardStore store = ShardStore.open(stateVersionConfig, stateVersionShardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(stateVersionSchedule, stateVersionSchedulePosition)
                            .stableCode());
            final MessageRecord exhausted = new MessageRecord(
                    MessageStatus.SCHEDULED,
                    0,
                    Long.MAX_VALUE,
                    2_000,
                    5_000,
                    stateVersionLane,
                    OrderingMode.BEST_EFFORT,
                    Bytes.utf8("state-version-overflow"),
                    stateVersionSchedulePosition.canonicalBytes());
            store.write(batch -> batch.putValue(
                    ColumnFamily.ID, 1, KeyCodec.idMessage(stateVersionSchedule.delayMessageId()), exhausted.encode()));

            final PreparedCommand cancel =
                    PreparedCommand.cancel(stateVersionShardId, stateVersionSchedule.delayMessageId(), 0, 9_000);
            assertEquals(
                    StableCode.INVALID_COMMAND,
                    shard.apply(cancel, stateVersionCancelPosition).stableCode());
            assertEquals(exhausted, shard.getMessage(stateVersionSchedule.delayMessageId()));
            assertEquals(stateVersionCancelPosition, shard.lastAppliedSourcePosition());
        }

        final ShardId generationShardId = new ShardId(RouteIncarnation.random(), 42);
        final DestinationLaneId generationLane = DestinationLaneId.derive(Bytes.utf8("generation-overflow"));
        final PreparedCommand generationSchedule = PreparedCommand.schedule(
                generationShardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        generationLane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("generation-overflow")),
                9_000);
        final KafkaSourcePosition generationSchedulePosition = position(generationShardId, 0, 1_000);
        final KafkaSourcePosition generationReschedulePosition = position(generationShardId, 1, 1_001);
        final ShardStoreConfig generationConfig = ShardStoreConfig.defaults(tempDir.resolve("generation-overflow"));
        try (SharedRocksDbResources resources = new SharedRocksDbResources(generationConfig);
                ShardStore store = ShardStore.open(generationConfig, generationShardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(generationSchedule, generationSchedulePosition).stableCode());
            final MessageRecord exhausted = new MessageRecord(
                    MessageStatus.SCHEDULED,
                    -1,
                    1,
                    2_000,
                    5_000,
                    generationLane,
                    OrderingMode.BEST_EFFORT,
                    Bytes.utf8("generation-overflow"),
                    generationSchedulePosition.canonicalBytes());
            store.write(batch -> {
                batch.putValue(
                        ColumnFamily.ID,
                        1,
                        KeyCodec.idMessage(generationSchedule.delayMessageId()),
                        exhausted.encode());
                batch.delete(
                        ColumnFamily.TIMELINE,
                        KeyCodec.timelineDue(
                                generationLane,
                                2_000,
                                generationSchedulePosition.sourceOrderToken(),
                                generationSchedule.delayMessageId(),
                                0));
                batch.delete(
                        ColumnFamily.TIMELINE,
                        KeyCodec.timelineExpiry(5_000, generationLane, generationSchedule.delayMessageId(), 0));
            });

            final PreparedCommand reschedule = PreparedCommand.reschedule(
                    generationShardId, generationSchedule.delayMessageId(), -1, 3_000, 6_000, 9_000);
            assertEquals(
                    StableCode.INVALID_COMMAND,
                    shard.apply(reschedule, generationReschedulePosition).stableCode());
            assertEquals(exhausted, shard.getMessage(generationSchedule.delayMessageId()));
            assertEquals(generationReschedulePosition, shard.lastAppliedSourcePosition());
        }
    }

    @Test
    void systemMutationStateVersionOverflowPersistsStaleResult() throws Exception {
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 43);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("system-state-version-overflow"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("system-state-version-overflow")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition expiryPosition = position(shardId, 1, 1_001);
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final TrustedUtcIntervalEvidence proof = new TrustedUtcIntervalEvidence(
                5_000,
                5_000,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("overflow-clock"),
                1,
                1,
                1,
                Bytes.sha256(Bytes.utf8("overflow-proof")),
                0,
                null);
        final byte[] body = expiryBody(shardId, schedule.delayMessageId(), 0, 5_000, proof.canonicalBytes());
        final byte[] owner = AuthorIdentity.owner(
                        Bytes.utf8("deployment"), Bytes.utf8("worker"), 1, Bytes.sha256(Bytes.utf8("lease")))
                .canonicalBytes();
        final SystemMutation mutation = SystemMutation.signed(
                shardId,
                SystemMutationType.EXPIRE_GENERATION,
                9_000,
                SystemMutation.computeExpiryLogicalIdentity(schedule.delayMessageId(), 0, 5_000),
                body,
                owner,
                1,
                keyPair.getPrivate());
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("system-state-version-overflow"));
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            final MessageRecord exhausted = new MessageRecord(
                    MessageStatus.SCHEDULED,
                    0,
                    Long.MAX_VALUE,
                    2_000,
                    5_000,
                    lane,
                    OrderingMode.BEST_EFFORT,
                    Bytes.utf8("system-state-version-overflow"),
                    schedulePosition.canonicalBytes());
            store.write(batch -> batch.putValue(
                    ColumnFamily.ID, 1, KeyCodec.idMessage(schedule.delayMessageId()), exhausted.encode()));

            final SystemMutationResult result =
                    shard.applySystemMutation(mutation, expiryPosition, keyPair.getPublic());

            assertEquals(ApplyStatus.REJECTED, result.applyStatus());
            assertEquals(StableCode.STALE_SYSTEM_MUTATION, result.stableCode());
            assertEquals(exhausted, shard.getMessage(schedule.delayMessageId()));
            assertEquals(expiryPosition, shard.lastAppliedSourcePosition());
            assertEquals(result, shard.getSystemMutationResult(mutation.systemMutationId()));
        }
    }

    @Test
    void sameKafkaOffsetWithDifferentCanonicalMetadataCannotReplayAsAnotherPosition() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("same-kafka-offset"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 32);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("same-kafka-offset-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("same-kafka-offset")),
                9_000);
        final UUID topic = UUID.randomUUID();
        final KafkaSourcePosition first = new KafkaSourcePosition(shardId, "cluster", topic, 7, 3, 1_000);
        final KafkaSourcePosition conflicting = new KafkaSourcePosition(shardId, "cluster", topic, 7, 4, 1_001);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(StableCode.SCHEDULED, shard.apply(schedule, first).stableCode());
            assertThrows(IllegalStateException.class, () -> shard.apply(schedule, conflicting));
            assertEquals(first, shard.lastAppliedSourcePosition());
        }
    }

    @Test
    void appliesRegistryCancelAndRescheduleWithGenerationAndStateVersionPreconditions() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("registry-cancel-reschedule"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 31);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("registry-cancel-reschedule-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("registry-body")),
                9_000);
        final KafkaSourcePosition position0 = position(shardId, 0, 1_000);
        final KafkaSourcePosition position1 = position(shardId, 1, 1_001);
        final KafkaSourcePosition position2 = position(shardId, 2, 1_002);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(StableCode.SCHEDULED, shard.apply(schedule, position0).stableCode());

            final PreparedCommand reschedule = PreparedCommand.reschedule(
                    shardId, schedule.delayMessageId(), new MessagePrecondition(0L, 1L), 3_000, 6_000, 9_000);
            assertEquals(
                    StableCode.SUPERSEDED, shard.apply(reschedule, position1).stableCode());
            assertEquals(1, shard.getMessage(schedule.delayMessageId()).generation());
            assertEquals(2, shard.getMessage(schedule.delayMessageId()).stateVersion());

            final PreparedCommand staleCancel =
                    PreparedCommand.cancel(shardId, schedule.delayMessageId(), new MessagePrecondition(0L, 1L), 9_000);
            assertEquals(
                    StableCode.VERSION_CONFLICT,
                    shard.apply(staleCancel, position2).stableCode());
            assertEquals(
                    MessageStatus.SCHEDULED,
                    shard.getMessage(schedule.delayMessageId()).status());

            final PreparedCommand cancel =
                    PreparedCommand.cancel(shardId, schedule.delayMessageId(), new MessagePrecondition(1L, 2L), 9_000);
            assertEquals(
                    StableCode.CANCELED,
                    shard.apply(cancel, position(shardId, 3, 1_003)).stableCode());
            assertEquals(
                    MessageStatus.CANCELED,
                    shard.getMessage(schedule.delayMessageId()).status());
        }
    }

    @Test
    void registryScheduleAndPrepareRequireAndUseExplicitLaneResolver() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("registry-schedule-resolver"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 32);
        final ProfileRef destination =
                new ProfileRef(Bytes.utf8("destination"), 1, bytes(32, 1), ProfileKind.DESTINATION);
        final ProfileRef capability =
                new ProfileRef(Bytes.utf8("capability"), 1, bytes(32, 3), ProfileKind.DELIVERY_CAPABILITY);
        final byte[] canonicalTuple = ProtocolTestFixtures.canonicalKafkaLaneTuple(destination, capability);
        final DestinationLaneId canonicalLane = DestinationLaneId.derive(canonicalTuple);
        final CanonicalScheduleIntent scheduleIntent = CanonicalScheduleIntent.create(
                destination,
                new com.nereusstream.delay.protocol.RetryPolicyRef(Bytes.utf8("retry"), 1, bytes(32, 2)),
                2_000,
                5_000,
                com.nereusstream.delay.protocol.DeliveryMode.MANAGED,
                OrderingMode.BEST_EFFORT,
                Bytes.utf8("ordering"),
                Bytes.utf8("payload"),
                null,
                com.nereusstream.delay.protocol.AdapterMetadata.kafka(
                        new com.nereusstream.delay.protocol.KafkaMetadata(null, List.of())),
                null,
                null);
        final PreparedCommand schedule = PreparedCommand.schedule(shardId, scheduleIntent, 9_000);
        final KafkaSourcePosition position0 = position(shardId, 0, 1_000);
        final KafkaSourcePosition position1 = position(shardId, 1, 1_001);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard withoutResolver = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.ROUTE_SNAPSHOT_UNAVAILABLE,
                    withoutResolver.apply(schedule, position0).stableCode());
            assertNull(withoutResolver.getMessage(schedule.delayMessageId()));
        }

        final ScheduleResolver resolver = new ScheduleResolver() {
            @Override
            public ResolvedSchedule resolveSchedule(
                    final ShardId shard,
                    final DelayMessageId messageId,
                    final CanonicalScheduleIntent intent,
                    final com.nereusstream.delay.protocol.SourcePosition source) {
                return new ResolvedSchedule(canonicalLane, canonicalTuple, intent.inlinePayload(), null);
            }

            @Override
            public ResolvedPrepare resolvePrepare(
                    final ShardId shard,
                    final DelayMessageId messageId,
                    final com.nereusstream.delay.protocol.PrepareLargeScheduleBody body,
                    final com.nereusstream.delay.protocol.SourcePosition source) {
                return new ResolvedPrepare(canonicalLane, canonicalTuple);
            }
        };
        final CanonicalScheduleIntent prepareIntent = CanonicalScheduleIntent.forPrepare(
                scheduleIntent.profile(),
                scheduleIntent.retryPolicy(),
                3_000,
                6_000,
                scheduleIntent.deliveryMode(),
                OrderingMode.BEST_EFFORT,
                scheduleIntent.orderingKey(),
                scheduleIntent.adapterMetadata(),
                null,
                null);
        final PreparedCommand prepare = PreparedCommand.prepareLarge(
                shardId,
                prepareIntent,
                2_000_000,
                Bytes.sha256(Bytes.utf8("large")),
                1_000,
                new PayloadProofTrustSetRef(1, bytes(32, 7)),
                new ProfileRef(Bytes.utf8("object-store"), 1, bytes(32, 8), ProfileKind.OBJECT_STORE),
                9_000);
        final ShardStoreConfig resolverConfig =
                ShardStoreConfig.defaults(tempDir.resolve("registry-schedule-resolver-enabled"));
        try (SharedRocksDbResources resources = new SharedRocksDbResources(resolverConfig);
                ShardStore store = ShardStore.open(resolverConfig, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults(), null, null, resolver);
            assertEquals(StableCode.SCHEDULED, shard.apply(schedule, position0).stableCode());
            final MessageRecord message = shard.getMessage(schedule.delayMessageId());
            assertEquals(canonicalLane, message.laneId());
            final ActiveLaneState activeLane = shard.getActiveLaneState(canonicalLane);
            assertNotNull(activeLane);
            assertEquals(RuntimeReadiness.RECOVERING_EVIDENCE, activeLane.runtimeReadiness());
            assertEquals(destination, activeLane.destinationProfile());
            assertEquals(capability, activeLane.capabilityProfile());
            assertArrayEquals(canonicalTuple, activeLane.canonicalLaneTuple());
            assertArrayEquals(Bytes.utf8("payload"), message.payload());
            assertEquals(StableCode.OK, shard.apply(prepare, position1).stableCode());
            final byte[] reservationId = Bytes.sha256(
                    Bytes.utf8("nereus-delay-reservation-id\0"),
                    prepare.commandId().bytes(),
                    prepare.delayMessageId().bytes(),
                    prepare.commandHash());
            assertEquals(
                    PayloadReservationStatus.RESERVED,
                    shard.getReservation(reservationId).status());
            assertEquals(
                    prepare.delayMessageId(),
                    shard.getReservation(reservationId).delayMessageId());
            assertEquals(
                    com.nereusstream.delay.protocol.CommandType.SCHEDULE,
                    shard.getScheduleBinding(schedule.delayMessageId()).commandType());
            assertArrayEquals(
                    schedule.canonicalBody(),
                    shard.getScheduleBinding(schedule.delayMessageId()).canonicalBody());
            assertEquals(
                    com.nereusstream.delay.protocol.CommandType.PREPARE_LARGE_SCHEDULE,
                    shard.getScheduleBinding(prepare.delayMessageId()).commandType());
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(resolverConfig);
                ShardStore store = ShardStore.open(resolverConfig, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, DelayShardConfig.defaults(), null, null, resolver);
            assertNotNull(reopened.getScheduleBinding(schedule.delayMessageId()));
            assertNotNull(reopened.getScheduleBinding(prepare.delayMessageId()));
        }
    }

    @Test
    void largeCommitAfterReopenRecoversCertifiedActionAtFromDurablePrepareBinding() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("large-commit-reopen-action-at"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 60);
        final byte[] resourceIncarnation = Bytes.sha256(Bytes.utf8("large-reopen-pulsar-resource"));
        final BrokerResourceIdentity target = BrokerResourceIdentity.pulsar(new PulsarBrokerResourceIdentity(
                "pulsar-cluster", resourceIncarnation, "persistent://tenant/ns/large-topic-partition-0", 17));
        final DeliveryCapabilitySemantic capabilityBody = new DeliveryCapabilitySemantic(
                AdapterKind.PULSAR,
                OutcomeCapability.AT_LEAST_ONCE,
                TimingCapability.ORDINARY_MANAGED | TimingCapability.PULSAR_GUARDED_HANDOFF,
                null,
                0,
                0,
                0,
                0,
                bytes(32, 61),
                bytes(32, 62),
                0,
                0);
        final ProfileSemanticEnvelope capability = new ProfileSemanticEnvelope(
                ProfileKind.DELIVERY_CAPABILITY, Bytes.utf8("large-reopen-capability"), 1, capabilityBody);
        final DestinationProfileSemantic destinationBody = new DestinationProfileSemantic(
                AdapterKind.PULSAR,
                target,
                1,
                TargetPartitionPolicy.HASH_ONLY,
                TargetPartitionHashInput.ORDERING_KEY,
                List.of(),
                capability.ref(),
                1,
                500,
                100,
                bytes(32, 63),
                4_000_000,
                1_024,
                4_000_000,
                1,
                Bytes.utf8("large-reopen-destination"),
                0,
                0,
                1,
                bytes(32, 64));
        final ProfileSemanticEnvelope destination = new ProfileSemanticEnvelope(
                ProfileKind.DESTINATION, Bytes.utf8("large-reopen-destination"), 1, destinationBody);
        final ObjectStoreProfileSemantic objectStoreBody = new ObjectStoreProfileSemantic(
                ObjectStoreProviderKind.S3,
                bytes(32, 65),
                bytes(32, 66),
                1,
                true,
                true,
                true,
                true,
                bytes(32, 67),
                4_000_000,
                ObjectStoreProfileSemantic.SINGLE_PUT,
                1,
                bytes(32, 68));
        final ProfileSemanticEnvelope objectStore = new ProfileSemanticEnvelope(
                ProfileKind.OBJECT_STORE, Bytes.utf8("large-reopen-object-store"), 1, objectStoreBody);
        final ObjectStoreProfileSemantic limitedObjectStoreBody = new ObjectStoreProfileSemantic(
                ObjectStoreProviderKind.S3,
                bytes(32, 72),
                bytes(32, 73),
                1,
                true,
                true,
                true,
                true,
                bytes(32, 74),
                1_000_000,
                ObjectStoreProfileSemantic.SINGLE_PUT,
                1,
                bytes(32, 75));
        final ProfileSemanticEnvelope limitedObjectStore = new ProfileSemanticEnvelope(
                ProfileKind.OBJECT_STORE, Bytes.utf8("large-reopen-limited-object-store"), 1, limitedObjectStoreBody);
        final ProfileCatalog profileCatalog = new ProfileCatalog() {
            @Override
            public ProfileSemanticEnvelope resolve(final ProfileRef reference) {
                if (destination.ref().equals(reference)) {
                    return destination;
                }
                if (capability.ref().equals(reference)) {
                    return capability;
                }
                if (objectStore.ref().equals(reference)) {
                    return objectStore;
                }
                return limitedObjectStore.ref().equals(reference) ? limitedObjectStore : null;
            }

            @Override
            public com.nereusstream.delay.protocol.CredentialBinding resolveBinding(
                    final ProfileRef reference, final long generation) {
                return null;
            }

            @Override
            public com.nereusstream.delay.protocol.CredentialBindingHead resolveHead(final ProfileRef reference) {
                if (destination.ref().equals(reference)) {
                    return com.nereusstream.delay.protocol.CredentialBindingHead.create(reference, 1, bytes(32, 69), 1);
                }
                if (objectStore.ref().equals(reference)) {
                    return com.nereusstream.delay.protocol.CredentialBindingHead.create(reference, 1, bytes(32, 70), 1);
                }
                if (limitedObjectStore.ref().equals(reference)) {
                    return com.nereusstream.delay.protocol.CredentialBindingHead.create(reference, 1, bytes(32, 76), 1);
                }
                return null;
            }

            @Override
            public com.nereusstream.delay.protocol.CredentialBindingProtection resolveProtection(
                    final ProfileRef reference, final long generation) {
                return null;
            }
        };
        final byte[] tuple = Bytes.concat(
                Bytes.sha256(Bytes.utf8("large-reopen-tenant-scope")),
                Bytes.u8(AdapterKind.PULSAR.wireValue()),
                Bytes.lp32(Bytes.utf8("pulsar-cluster")),
                Bytes.u8(2),
                resourceIncarnation,
                Bytes.u64be(17),
                Bytes.lp32(Bytes.utf8("persistent://tenant/ns/large-topic-partition-0")),
                Bytes.u32be(0),
                Bytes.lp32(destination.ref().profileId()),
                Bytes.u64beBits(destination.ref().version()),
                destination.ref().semanticHash(),
                Bytes.lp32(capability.ref().profileId()),
                Bytes.u64beBits(capability.ref().version()),
                capability.ref().semanticHash(),
                Bytes.u8(2),
                Bytes.u32be(0));
        final DestinationLaneId lane = DestinationLaneId.derive(tuple);
        final int[] prepareResolutions = {0};
        final ScheduleResolver rawResolver = new ScheduleResolver() {
            @Override
            public ResolvedSchedule resolveSchedule(
                    final ShardId shard,
                    final DelayMessageId messageId,
                    final CanonicalScheduleIntent intent,
                    final SourcePosition sourcePosition) {
                throw new AssertionError("large-payload recovery test must not resolve Schedule");
            }

            @Override
            public ResolvedPrepare resolvePrepare(
                    final ShardId shard,
                    final DelayMessageId messageId,
                    final PrepareLargeScheduleBody body,
                    final SourcePosition sourcePosition) {
                prepareResolutions[0]++;
                return new ResolvedPrepare(lane, tuple);
            }
        };
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair proofKey = generator.generateKeyPair();
        final KeyPair controlKey = generator.generateKeyPair();
        final PayloadProofTrustSetSemantic trustSet = new PayloadProofTrustSetSemantic(
                4, List.of(PayloadProofVerifierKey.fromPublicKey(7, proofKey.getPublic(), 0, 10_000)));
        final PayloadProofTrustSetControlCatalog trustCatalog =
                reference -> reference.equals(trustSet.ref()) ? trustSet : null;
        final AuthorIdentity control = AuthorIdentity.control(
                Bytes.sha256(Bytes.utf8("large-reopen-control-actor")),
                Bytes.sha256(Bytes.utf8("large-reopen-control-roles")),
                Bytes.sha256(Bytes.utf8("large-reopen-control-scope")));
        final CanonicalScheduleIntent intent = CanonicalScheduleIntent.forPrepare(
                destination.ref(),
                new RetryPolicyRef(Bytes.utf8("large-reopen-retry"), 1, bytes(32, 71)),
                3_000,
                6_000,
                DeliveryMode.MANAGED,
                OrderingMode.BEST_EFFORT,
                new byte[0],
                com.nereusstream.delay.protocol.AdapterMetadata.pulsar(new PulsarMetadata(null, null, null, List.of())),
                null,
                null);
        final byte[] payloadSha = Bytes.sha256(Bytes.utf8("large-reopen-payload"));
        final CanonicalScheduleIntent underflowIntent = CanonicalScheduleIntent.forPrepare(
                destination.ref(),
                intent.retryPolicy(),
                400,
                6_000,
                DeliveryMode.MANAGED,
                OrderingMode.BEST_EFFORT,
                new byte[0],
                intent.adapterMetadata(),
                null,
                null);
        final PreparedCommand underflowPrepare = PreparedCommand.prepareLarge(
                shardId, underflowIntent, 2_000_000, payloadSha, 1_000, trustSet.ref(), objectStore.ref(), 9_000);
        final byte[] underflowReservationId = Bytes.sha256(
                Bytes.utf8("nereus-delay-reservation-id\0"),
                underflowPrepare.commandId().bytes(),
                underflowPrepare.delayMessageId().bytes(),
                underflowPrepare.commandHash());
        final PreparedCommand objectOversizedPrepare = PreparedCommand.prepareLarge(
                shardId, intent, 2_000_000, payloadSha, 1_000, trustSet.ref(), limitedObjectStore.ref(), 9_000);
        final byte[] objectOversizedReservationId = Bytes.sha256(
                Bytes.utf8("nereus-delay-reservation-id\0"),
                        objectOversizedPrepare.commandId().bytes(),
                objectOversizedPrepare.delayMessageId().bytes(), objectOversizedPrepare.commandHash());
        final CommittedPayloadDescriptor objectOversizedDescriptor = new CommittedPayloadDescriptor(
                limitedObjectStore.ref(),
                Bytes.utf8("bucket"),
                Bytes.utf8("oversized-key"),
                Bytes.utf8("initial"),
                null,
                2_000_000,
                payloadSha,
                bytes(32, 77),
                bytes(32, 78));
        final CanonicalScheduleIntent objectOversizedScheduleIntent = CanonicalScheduleIntent.create(
                destination.ref(),
                intent.retryPolicy(),
                3_000,
                6_000,
                DeliveryMode.MANAGED,
                OrderingMode.BEST_EFFORT,
                new byte[0],
                null,
                objectOversizedDescriptor,
                intent.adapterMetadata(),
                null,
                null);
        final PreparedCommand objectOversizedSchedule =
                PreparedCommand.schedule(shardId, objectOversizedScheduleIntent, 9_000);
        final PreparedCommand prepare = PreparedCommand.prepareLarge(
                shardId, intent, 2_000_000, payloadSha, 1_000, trustSet.ref(), objectStore.ref(), 9_000);
        final byte[] reservationId = Bytes.sha256(
                Bytes.utf8("nereus-delay-reservation-id\0"),
                prepare.commandId().bytes(),
                prepare.delayMessageId().bytes(),
                prepare.commandHash());

        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(
                    store,
                    DelayShardConfig.defaults(),
                    null,
                    null,
                    rawResolver,
                    trustCatalog,
                    null,
                    null,
                    profileCatalog);
            int offset = 0;
            for (ProfileRef profile : List.of(destination.ref(), objectStore.ref(), limitedObjectStore.ref())) {
                final ControlRef ref = new ControlRef(
                        Bytes.sha256(Bytes.utf8("large-reopen-profile-op-" + offset)),
                        Bytes.sha256(Bytes.utf8("large-reopen-profile-request-" + offset)),
                        offset + 1L);
                final byte[] body = profileControlBody(
                        shardId, ref, 2, profile, new ProfileBindingActivatePayload(profile).canonicalBytes());
                final SystemMutation mutation = SystemMutation.signed(
                        shardId,
                        SystemMutationType.APPLY_SHARD_CONTROL,
                        9_000,
                        ref.logicalOperationIdentity(2),
                        body,
                        control.canonicalBytes(),
                        1,
                        controlKey.getPrivate());
                assertEquals(
                        StableCode.OK,
                        shard.applySystemMutation(
                                        mutation, position(shardId, offset, 1_000 + offset), controlKey.getPublic())
                                .stableCode());
                offset++;
            }
            final ControlRef trustRef = new ControlRef(
                    Bytes.sha256(Bytes.utf8("large-reopen-trust-op")),
                    Bytes.sha256(Bytes.utf8("large-reopen-trust-request")),
                    4);
            final byte[] trustBody = trustSetControlBody(
                    shardId,
                    trustRef,
                    12,
                    trustSet.ref(),
                    new PayloadProofTrustSetActivatePayload(trustSet.ref()).canonicalBytes());
            final SystemMutation trustMutation = SystemMutation.signed(
                    shardId,
                    SystemMutationType.APPLY_SHARD_CONTROL,
                    9_000,
                    trustRef.logicalOperationIdentity(12),
                    trustBody,
                    control.canonicalBytes(),
                    1,
                    controlKey.getPrivate());
            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(trustMutation, position(shardId, 3, 1_003), controlKey.getPublic())
                            .stableCode());
            assertEquals(
                    StableCode.INVALID_DELIVERY_WINDOW,
                    shard.apply(underflowPrepare, position(shardId, 4, 1_004)).stableCode());
            assertEquals(0, prepareResolutions[0]);
            assertNull(shard.getReservation(underflowReservationId));
            assertNull(shard.getScheduleBinding(underflowPrepare.delayMessageId()));
            assertNull(shard.getLane(lane));
            assertEquals(0, shard.quota().reservationMessages());
            assertEquals(
                    StableCode.PAYLOAD_TOO_LARGE,
                    shard.apply(objectOversizedPrepare, position(shardId, 5, 1_005))
                            .stableCode());
            assertEquals(0, prepareResolutions[0]);
            assertNull(shard.getReservation(objectOversizedReservationId));
            assertNull(shard.getScheduleBinding(objectOversizedPrepare.delayMessageId()));
            assertEquals(
                    StableCode.PAYLOAD_TOO_LARGE,
                    shard.apply(objectOversizedSchedule, position(shardId, 6, 1_006))
                            .stableCode());
            assertNull(shard.getMessage(objectOversizedSchedule.delayMessageId()));
            assertNull(shard.getScheduleBinding(objectOversizedSchedule.delayMessageId()));
            assertNull(shard.getLane(lane));
            assertEquals(0, shard.quota().reservationMessages());
            assertEquals(
                    StableCode.OK,
                    shard.apply(prepare, position(shardId, 7, 1_007)).stableCode());
            assertEquals(1, prepareResolutions[0]);
            assertNotNull(shard.getScheduleBinding(prepare.delayMessageId()));
            assertNull(shard.getMessage(prepare.delayMessageId()));
        }

        final CanonicalPayloadCommitProof proof = CanonicalPayloadCommitProof.signed(
                reservationId,
                Bytes.sha256(Bytes.utf8("large-reopen-tenant-scope")),
                shardId.routeIncarnation().bytes(),
                shardId.partition(),
                prepare.delayMessageId(),
                objectStore.ref(),
                4,
                7,
                Bytes.utf8("bucket"),
                Bytes.utf8("key"),
                Bytes.utf8("initial"),
                new byte[0],
                2_000_000,
                payloadSha,
                1_900,
                proofKey.getPrivate());
        final PreparedCommand commit =
                PreparedCommand.commitLarge(shardId, prepare.delayMessageId(), reservationId, proof, 9_000);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(
                    store,
                    DelayShardConfig.defaults(),
                    null,
                    null,
                    rawResolver,
                    trustCatalog,
                    null,
                    null,
                    profileCatalog);
            assertEquals(
                    StableCode.SCHEDULED,
                    reopened.apply(commit, position(shardId, 8, 1_500)).stableCode());
            final MessageRecord message = reopened.getMessage(prepare.delayMessageId());
            assertEquals(3_000, message.deliverAtEpochMs());
            assertEquals(2_500, message.runtimeIndex().timeline().actionAtEpochMs());
            assertEquals(2_500, message.retryEligibilityAtEpochMs());
            assertEquals(0, reopened.discoverReady(2_499, 10).size());
            assertThrows(
                    IllegalArgumentException.class, () -> reopened.updateLaneReadiness(lane, RuntimeReadiness.READY));
            assertEquals(
                    RuntimeReadiness.RECOVERING_EVIDENCE,
                    reopened.getActiveLaneState(lane).runtimeReadiness());
            assertEquals(0, reopened.discoverReady(2_500, 10).size());
        }
    }

    @Test
    void registryPrepareCannotDowngradeTrustSetAuthorityWithLegacyCommitBody() throws Exception {
        final ShardStoreConfig config =
                ShardStoreConfig.defaults(tempDir.resolve("registry-prepare-legacy-commit-trust-set"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 59);
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair semanticKey = generator.generateKeyPair();
        final KeyPair fallbackKey = generator.generateKeyPair();
        final PayloadProofTrustSetSemantic semantic = new PayloadProofTrustSetSemantic(
                4, List.of(PayloadProofVerifierKey.fromPublicKey(7, semanticKey.getPublic(), 0, 10_000)));
        final PayloadProofTrustSetControlCatalog catalog =
                reference -> reference.equals(semantic.ref()) ? semantic : null;
        final PayloadProofTrustSet fallback = new PayloadProofTrustSet(4, Map.of(7, fallbackKey.getPublic()));
        final ProfileRef capability = new ProfileRef(
                Bytes.utf8("capability"), 1, Bytes.sha256(Bytes.utf8("capability")), ProfileKind.DELIVERY_CAPABILITY);
        final ProfileRef destination =
                new ProfileRef(Bytes.utf8("destination"), 1, bytes(32, 59), ProfileKind.DESTINATION);
        final byte[] tuple = ProtocolTestFixtures.canonicalKafkaLaneTuple(destination, capability);
        final DestinationLaneId lane = DestinationLaneId.derive(tuple);
        final ScheduleResolver resolver = new ScheduleResolver() {
            @Override
            public ResolvedSchedule resolveSchedule(
                    final ShardId shard,
                    final DelayMessageId messageId,
                    final CanonicalScheduleIntent intent,
                    final SourcePosition sourcePosition) {
                throw new AssertionError("Prepare test must not resolve Schedule");
            }

            @Override
            public ResolvedPrepare resolvePrepare(
                    final ShardId shard,
                    final DelayMessageId messageId,
                    final PrepareLargeScheduleBody body,
                    final SourcePosition sourcePosition) {
                return new ResolvedPrepare(lane, tuple);
            }
        };
        final CanonicalScheduleIntent intent = CanonicalScheduleIntent.forPrepare(
                destination,
                new com.nereusstream.delay.protocol.RetryPolicyRef(Bytes.utf8("retry"), 1, bytes(32, 60)),
                3_000,
                6_000,
                com.nereusstream.delay.protocol.DeliveryMode.MANAGED,
                OrderingMode.BEST_EFFORT,
                Bytes.utf8("ordering"),
                com.nereusstream.delay.protocol.AdapterMetadata.kafka(
                        new com.nereusstream.delay.protocol.KafkaMetadata(null, List.of())),
                null,
                null);
        final byte[] payloadSha = Bytes.sha256(Bytes.utf8("registry-prepare-large-payload"));
        final ProfileRef objectStoreProfile = new ProfileRef(
                Bytes.utf8("object-store"),
                1,
                Bytes.sha256(Bytes.utf8("object-store-profile")),
                ProfileKind.OBJECT_STORE);
        final PreparedCommand prepare = PreparedCommand.prepareLarge(
                shardId, intent, 2_000_000, payloadSha, 1_000, semantic.ref(), objectStoreProfile, 9_000);
        final byte[] reservationId = Bytes.sha256(
                Bytes.utf8("nereus-delay-reservation-id\0"),
                prepare.commandId().bytes(),
                prepare.delayMessageId().bytes(),
                prepare.commandHash());
        final AuthorIdentity control = AuthorIdentity.control(
                Bytes.sha256(Bytes.utf8("trust-downgrade-control-actor")),
                Bytes.sha256(Bytes.utf8("trust-downgrade-control-roles")),
                Bytes.sha256(Bytes.utf8("trust-downgrade-control-scope")));

        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard =
                    new DelayShard(store, DelayShardConfig.defaults(), fallback, null, resolver, catalog);
            final ControlRef activateRef = new ControlRef(
                    Bytes.sha256(Bytes.utf8("trust-downgrade-activate-op")),
                    Bytes.sha256(Bytes.utf8("trust-downgrade-activate-request")),
                    1);
            final byte[] activateBody = trustSetControlBody(
                    shardId,
                    activateRef,
                    12,
                    semantic.ref(),
                    new PayloadProofTrustSetActivatePayload(semantic.ref()).canonicalBytes());
            final SystemMutation activate = SystemMutation.signed(
                    shardId,
                    SystemMutationType.APPLY_SHARD_CONTROL,
                    9_000,
                    activateRef.logicalOperationIdentity(12),
                    activateBody,
                    control.canonicalBytes(),
                    1,
                    semanticKey.getPrivate());
            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(activate, position(shardId, 0, 1_000), semanticKey.getPublic())
                            .stableCode());
            assertEquals(
                    StableCode.OK,
                    shard.apply(prepare, position(shardId, 1, 1_001)).stableCode());
            assertNotNull(shard.getScheduleBinding(prepare.delayMessageId()));

            final ProfileRef sameHashForeignProfile = new ProfileRef(
                    Bytes.utf8("foreign-object-store"), 1, objectStoreProfile.semanticHash(), ProfileKind.OBJECT_STORE);
            final CanonicalPayloadCommitProof typedProfileDowngrade = CanonicalPayloadCommitProof.signed(
                    reservationId,
                    Bytes.sha256(Bytes.utf8("tenant-scope")),
                    shardId.routeIncarnation().bytes(),
                    shardId.partition(),
                    prepare.delayMessageId(),
                    sameHashForeignProfile,
                    4,
                    7,
                    Bytes.utf8("bucket"),
                    Bytes.utf8("key"),
                    Bytes.utf8("initial"),
                    new byte[0],
                    2_000_000,
                    payloadSha,
                    1_900,
                    semanticKey.getPrivate());
            final PreparedCommand typedProfileCommit = PreparedCommand.commitLarge(
                    shardId, prepare.delayMessageId(), reservationId, typedProfileDowngrade, 9_000);
            assertEquals(
                    StableCode.PAYLOAD_PROOF_INVALID,
                    shard.apply(typedProfileCommit, position(shardId, 2, 1_400)).stableCode());

            final PayloadCommitProof legacyProfileDowngrade = PayloadCommitProof.signed(
                    4,
                    7,
                    shardId.routeIncarnation().bytes(),
                    shardId.partition(),
                    prepare.delayMessageId(),
                    reservationId,
                    Bytes.sha256(Bytes.utf8("foreign-object-store-profile")),
                    Bytes.utf8("bucket"),
                    Bytes.utf8("key"),
                    Bytes.utf8("initial"),
                    new byte[0],
                    2_000_000,
                    payloadSha,
                    1_900,
                    semanticKey.getPrivate());
            final PreparedCommand legacyProfileCommit =
                    PreparedCommand.commitLarge(shardId, prepare.delayMessageId(), legacyProfileDowngrade, 9_000);
            assertEquals(
                    StableCode.PAYLOAD_PROOF_INVALID,
                    shard.apply(legacyProfileCommit, position(shardId, 3, 1_450))
                            .stableCode());

            final PayloadCommitProof downgradeProof = PayloadCommitProof.signed(
                    4,
                    7,
                    shardId.routeIncarnation().bytes(),
                    shardId.partition(),
                    prepare.delayMessageId(),
                    reservationId,
                    objectStoreProfile.semanticHash(),
                    Bytes.utf8("bucket"),
                    Bytes.utf8("key"),
                    Bytes.utf8("initial"),
                    new byte[0],
                    2_000_000,
                    payloadSha,
                    1_900,
                    fallbackKey.getPrivate());
            final PreparedCommand legacyCommit =
                    PreparedCommand.commitLarge(shardId, prepare.delayMessageId(), downgradeProof, 9_000);

            assertEquals(
                    StableCode.PAYLOAD_PROOF_KEY_NOT_AUTHORIZED_AT_SOURCE_POSITION,
                    shard.apply(legacyCommit, position(shardId, 4, 1_500)).stableCode());
            assertEquals(
                    PayloadReservationStatus.RESERVED,
                    shard.getReservation(reservationId).status());
            assertEquals(1, shard.quota().reservationMessages());
            assertNull(shard.getMessage(prepare.delayMessageId()));

            final CanonicalPayloadCommitProof acceptedProof = CanonicalPayloadCommitProof.signed(
                    reservationId,
                    Bytes.sha256(Bytes.utf8("tenant-scope")),
                    shardId.routeIncarnation().bytes(),
                    shardId.partition(),
                    prepare.delayMessageId(),
                    objectStoreProfile,
                    4,
                    7,
                    Bytes.utf8("bucket"),
                    Bytes.utf8("key"),
                    Bytes.utf8("initial"),
                    new byte[0],
                    2_000_000,
                    payloadSha,
                    1_900,
                    semanticKey.getPrivate());
            final PreparedCommand acceptedCommit =
                    PreparedCommand.commitLarge(shardId, prepare.delayMessageId(), reservationId, acceptedProof, 9_000);
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(acceptedCommit, position(shardId, 5, 1_600)).stableCode());
            final PayloadReference committedReference =
                    shard.getReservation(reservationId).committedPayload();
            assertNotNull(committedReference);
            assertTrue(committedReference.hasCommitIdentity());
            assertArrayEquals(reservationId, committedReference.reservationId());
            assertArrayEquals(acceptedProof.proofId(), committedReference.proofId());
            final MessageRecord committedMessage = shard.getMessage(prepare.delayMessageId());
            final CommittedPayloadDescriptor committedDescriptor = new CommittedPayloadDescriptor(
                    objectStoreProfile,
                    acceptedProof.container(),
                    acceptedProof.objectKey(),
                    acceptedProof.immutableObjectVersion(),
                    acceptedProof.etag(),
                    acceptedProof.length(),
                    acceptedProof.payloadSha256(),
                    acceptedProof.reservationId(),
                    acceptedProof.proofId());
            final ProfileRef claimForeignProfile = new ProfileRef(
                    Bytes.utf8("claim-foreign-object-store"),
                    8,
                    objectStoreProfile.semanticHash(),
                    ProfileKind.OBJECT_STORE);
            final CommittedPayloadDescriptor claimForeignDescriptor = new CommittedPayloadDescriptor(
                    claimForeignProfile,
                    committedDescriptor.container(),
                    committedDescriptor.objectKey(),
                    committedDescriptor.immutableObjectVersion(),
                    committedDescriptor.etag(),
                    committedDescriptor.length(),
                    committedDescriptor.payloadSha256(),
                    committedDescriptor.reservationId(),
                    committedDescriptor.proofId());
            final ClaimMaterialization wrongClaimMaterialization = new ClaimMaterialization(
                    intent.profile(),
                    capability,
                    com.nereusstream.delay.protocol.BrokerResourceIdentity.kafka(
                            new com.nereusstream.delay.protocol.KafkaBrokerResourceIdentity(
                                    "fixture-target-cluster",
                                    java.util.UUID.nameUUIDFromBytes(Bytes.utf8("fixture-lane-topic")))),
                    3,
                    prepare.delayMessageId(),
                    Integer.toUnsignedLong(committedMessage.generation()),
                    PayloadForPublish.object(claimForeignDescriptor),
                    intent.adapterMetadata(),
                    committedMessage.deliverAtEpochMs(),
                    committedMessage.expireAtEpochMs(),
                    committedMessage.runtimeIndex().timeline().actionAtEpochMs());
            final IllegalArgumentException claimFailure = assertThrows(
                    IllegalArgumentException.class,
                    () -> shard.claimForPublish(
                            prepare.delayMessageId(),
                            AuthorIdentity.owner(
                                    Bytes.utf8("claim-deployment"),
                                    Bytes.utf8("claim-worker"),
                                    1,
                                    Bytes.sha256(Bytes.utf8("claim-lease"))),
                            3_000,
                            wrongClaimMaterialization,
                            new byte[] {1}));
            assertEquals("Claim materialization Prepare payload binding mismatch", claimFailure.getMessage());
            assertEquals(
                    MessageStatus.SCHEDULED,
                    shard.getMessage(prepare.delayMessageId()).status());

            final ControlRef closeRef = new ControlRef(
                    Bytes.sha256(Bytes.utf8("trust-downgrade-close-op")),
                    Bytes.sha256(Bytes.utf8("trust-downgrade-close-request")),
                    2);
            final PayloadProofIssuanceClosePayload closePayload = new PayloadProofIssuanceClosePayload(
                    semantic.ref(),
                    7,
                    new ControlReason(
                            ControlReasonKind.INCIDENT,
                            Bytes.sha256(Bytes.utf8("trust-downgrade-close-incident")),
                            null));
            final byte[] closeBody =
                    trustSetControlBody(shardId, closeRef, 13, semantic.ref(), closePayload.canonicalBytes());
            final SystemMutation close = SystemMutation.signed(
                    shardId,
                    SystemMutationType.APPLY_SHARD_CONTROL,
                    9_000,
                    closeRef.logicalOperationIdentity(13),
                    closeBody,
                    control.canonicalBytes(),
                    1,
                    semanticKey.getPrivate());
            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(close, position(shardId, 6, 1_625), semanticKey.getPublic())
                            .stableCode());
            assertFalse(shard.payloadProofTrustSetControlState()
                    .firstSeenIssuanceOpen(semantic.ref(), 7, position(shardId, 7, 1_650)));

            final PreparedCommand exactRetry =
                    PreparedCommand.commitLarge(shardId, prepare.delayMessageId(), reservationId, acceptedProof, 9_000);
            assertEquals(
                    StableCode.ALREADY_COMMITTED,
                    shard.apply(exactRetry, position(shardId, 7, 1_650)).stableCode());

            final byte[] forgedSignature = acceptedProof.signature();
            forgedSignature[0] ^= 1;
            final CanonicalPayloadCommitProof forgedHistoricalProof = new CanonicalPayloadCommitProof(
                    acceptedProof.reservationId(),
                    acceptedProof.tenantRoutingScope(),
                    acceptedProof.routeIncarnationUuid(),
                    acceptedProof.partition(),
                    acceptedProof.delayMessageId(),
                    acceptedProof.objectStoreProfile(),
                    acceptedProof.trustSetVersion(),
                    acceptedProof.proofKeyVersion(),
                    acceptedProof.container(),
                    acceptedProof.objectKey(),
                    acceptedProof.immutableObjectVersion(),
                    acceptedProof.etag(),
                    acceptedProof.length(),
                    acceptedProof.payloadSha256(),
                    acceptedProof.notAfterEpochMs(),
                    acceptedProof.proofId(),
                    forgedSignature);
            final PreparedCommand forgedRetry = PreparedCommand.commitLarge(
                    shardId, prepare.delayMessageId(), reservationId, forgedHistoricalProof, 9_000);
            assertEquals(
                    StableCode.PAYLOAD_PROOF_KEY_NOT_AUTHORIZED_AT_SOURCE_POSITION,
                    shard.apply(forgedRetry, position(shardId, 8, 1_700)).stableCode());

            final ProfileRef committedRetryForeignProfile = new ProfileRef(
                    Bytes.utf8("committed-retry-foreign-object-store"),
                    1,
                    objectStoreProfile.semanticHash(),
                    ProfileKind.OBJECT_STORE);
            final CanonicalPayloadCommitProof committedRetryDowngrade = CanonicalPayloadCommitProof.signed(
                    reservationId,
                    Bytes.sha256(Bytes.utf8("tenant-scope")),
                    shardId.routeIncarnation().bytes(),
                    shardId.partition(),
                    prepare.delayMessageId(),
                    committedRetryForeignProfile,
                    4,
                    7,
                    Bytes.utf8("bucket"),
                    Bytes.utf8("key"),
                    Bytes.utf8("initial"),
                    new byte[0],
                    2_000_000,
                    payloadSha,
                    1_900,
                    semanticKey.getPrivate());
            final PreparedCommand committedRetry = PreparedCommand.commitLarge(
                    shardId, prepare.delayMessageId(), reservationId, committedRetryDowngrade, 9_000);
            assertEquals(
                    StableCode.PAYLOAD_PROOF_INVALID,
                    shard.apply(committedRetry, position(shardId, 9, 1_750)).stableCode());
            assertEquals(
                    PayloadReservationStatus.COMMITTED,
                    shard.getReservation(reservationId).status());
        }
    }

    @Test
    void resolvedActionAtIsEarlierThanDeliverAtButOrderedKeyKeepsBusinessVisibilityOrder() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("resolved-action-at"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 86);
        final byte[] tuple = Bytes.utf8("resolved-action-at-lane");
        final DestinationLaneId lane = DestinationLaneId.derive(tuple);
        final ProfileRef profile = new ProfileRef(Bytes.utf8("destination"), 1, bytes(32, 86), ProfileKind.DESTINATION);
        final CanonicalScheduleIntent intent = CanonicalScheduleIntent.create(
                profile,
                new com.nereusstream.delay.protocol.RetryPolicyRef(Bytes.utf8("retry"), 1, bytes(32, 87)),
                2_000,
                5_000,
                com.nereusstream.delay.protocol.DeliveryMode.MANAGED,
                OrderingMode.DELIVERY_TIME_FIFO,
                Bytes.utf8("order"),
                Bytes.utf8("payload"),
                null,
                com.nereusstream.delay.protocol.AdapterMetadata.kafka(
                        new com.nereusstream.delay.protocol.KafkaMetadata(null, List.of())),
                null,
                null);
        final PreparedCommand command = PreparedCommand.schedule(shardId, intent, 9_000);
        final ScheduleResolver resolver = new ScheduleResolver() {
            @Override
            public ResolvedSchedule resolveSchedule(
                    final ShardId shard,
                    final DelayMessageId messageId,
                    final CanonicalScheduleIntent scheduleIntent,
                    final SourcePosition source) {
                return new ResolvedSchedule(lane, tuple, scheduleIntent.inlinePayload(), null, 1_500L);
            }

            @Override
            public ResolvedPrepare resolvePrepare(
                    final ShardId shard,
                    final DelayMessageId messageId,
                    final PrepareLargeScheduleBody body,
                    final SourcePosition source) {
                return new ResolvedPrepare(lane, tuple);
            }
        };
        final KafkaSourcePosition source = position(shardId, 0, 1_000);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults(), null, null, resolver);
            assertEquals(StableCode.SCHEDULED, shard.apply(command, source).stableCode());
            final MessageRecord message = shard.getMessage(command.delayMessageId());
            assertEquals(2_000, message.deliverAtEpochMs());
            assertEquals(1_500, message.retryEligibilityAtEpochMs());
            assertEquals(1_500, message.runtimeIndex().timeline().actionAtEpochMs());
            final byte[] orderedKey =
                    KeyCodec.timelineOrdered(lane, 2_000, source.sourceOrderToken(), command.delayMessageId(), 0);
            final var orderedValue = store.getValue(ColumnFamily.TIMELINE, orderedKey, 1);
            assertNotNull(orderedValue);
            final TimelineWorkRef storedWork = TimelineWorkRef.decode(orderedValue.payload());
            assertArrayEquals(orderedKey, storedWork.encodedTimelineKey());
            assertEquals(1_500, storedWork.actionAtEpochMs());
            assertEquals(1_500, storedWork.retryEligibilityAtEpochMs());
            assertArrayEquals(message.runtimeIndex().timeline().canonicalBytes(), storedWork.canonicalBytes());

            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            assertEquals(1_500, shard.getLane(lane).nextEligibleAtEpochMs());
            assertEquals(0, shard.discoverReady(1_499, 10).size());
            assertEquals(1, shard.discoverReady(1_500, 10).size());
            assertNotNull(store.getValue(
                    ColumnFamily.TIMELINE,
                    KeyCodec.timelineReady(1_500, lane, shard.getLane(lane).laneVersion()),
                    3));
        }
    }

    @Test
    void resolvedActionAtScratchIsBoundToTheScheduleMessageDuringReadyProjection() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("resolved-action-at-scratch"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 87);
        final byte[] tuple = Bytes.utf8("resolved-action-at-scratch-lane");
        final DestinationLaneId lane = DestinationLaneId.derive(tuple);
        final ProfileRef profile = new ProfileRef(Bytes.utf8("destination"), 1, bytes(32, 88), ProfileKind.DESTINATION);
        final ScheduleResolver resolver = new ScheduleResolver() {
            @Override
            public ResolvedSchedule resolveSchedule(
                    final ShardId shard,
                    final DelayMessageId messageId,
                    final CanonicalScheduleIntent scheduleIntent,
                    final SourcePosition source) {
                final long actionAt = scheduleIntent.deliverAtEpochMs() == 2_000 ? 1_500 : 900;
                return new ResolvedSchedule(lane, tuple, scheduleIntent.inlinePayload(), null, actionAt);
            }

            @Override
            public ResolvedPrepare resolvePrepare(
                    final ShardId shard,
                    final DelayMessageId messageId,
                    final PrepareLargeScheduleBody body,
                    final SourcePosition source) {
                return new ResolvedPrepare(lane, tuple);
            }
        };
        final CanonicalScheduleIntent firstIntent = CanonicalScheduleIntent.create(
                profile,
                new com.nereusstream.delay.protocol.RetryPolicyRef(Bytes.utf8("retry"), 1, bytes(32, 89)),
                1_000,
                5_000,
                com.nereusstream.delay.protocol.DeliveryMode.MANAGED,
                OrderingMode.DELIVERY_TIME_FIFO,
                Bytes.utf8("first"),
                Bytes.utf8("payload-1"),
                null,
                com.nereusstream.delay.protocol.AdapterMetadata.kafka(
                        new com.nereusstream.delay.protocol.KafkaMetadata(null, List.of())),
                null,
                null);
        final CanonicalScheduleIntent secondIntent = CanonicalScheduleIntent.create(
                profile,
                new com.nereusstream.delay.protocol.RetryPolicyRef(Bytes.utf8("retry"), 1, bytes(32, 89)),
                2_000,
                5_000,
                com.nereusstream.delay.protocol.DeliveryMode.MANAGED,
                OrderingMode.DELIVERY_TIME_FIFO,
                Bytes.utf8("second"),
                Bytes.utf8("payload-2"),
                null,
                com.nereusstream.delay.protocol.AdapterMetadata.kafka(
                        new com.nereusstream.delay.protocol.KafkaMetadata(null, List.of())),
                null,
                null);
        final PreparedCommand first = PreparedCommand.schedule(shardId, firstIntent, 9_000);
        final PreparedCommand second = PreparedCommand.schedule(shardId, secondIntent, 9_000);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults(), null, null, resolver);
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(first, position(shardId, 0, 500)).stableCode());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(second, position(shardId, 1, 600)).stableCode());

            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            assertEquals(900, shard.getLane(lane).nextEligibleAtEpochMs());
            assertEquals(0, shard.discoverReady(899, 10).size());
            final var ready = shard.discoverReady(900, 10);
            assertEquals(1, ready.size());
            assertEquals(first.delayMessageId(), ready.get(0).messageId());
        }
    }

    @Test
    void reschedulePreservesPinnedActionAtInPersistedRuntimeProjection() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("reschedule-action-at"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 88);
        final byte[] tuple = Bytes.utf8("reschedule-action-at-lane");
        final DestinationLaneId lane = DestinationLaneId.derive(tuple);
        final ProfileRef profile = new ProfileRef(Bytes.utf8("destination"), 1, bytes(32, 90), ProfileKind.DESTINATION);
        final CanonicalScheduleIntent intent = CanonicalScheduleIntent.create(
                profile,
                new com.nereusstream.delay.protocol.RetryPolicyRef(Bytes.utf8("retry"), 1, bytes(32, 91)),
                2_000,
                5_000,
                com.nereusstream.delay.protocol.DeliveryMode.MANAGED,
                OrderingMode.BEST_EFFORT,
                Bytes.utf8("ordering"),
                Bytes.utf8("payload"),
                null,
                com.nereusstream.delay.protocol.AdapterMetadata.kafka(
                        new com.nereusstream.delay.protocol.KafkaMetadata(null, List.of())),
                null,
                null);
        final PreparedCommand schedule = PreparedCommand.schedule(shardId, intent, 9_000);
        final PreparedCommand reschedule = PreparedCommand.reschedule(
                shardId, schedule.delayMessageId(), new MessagePrecondition(0L, 1L), 2_000, 6_000, 9_000);
        final ScheduleResolver resolver = new ScheduleResolver() {
            @Override
            public ResolvedSchedule resolveSchedule(
                    final ShardId shard,
                    final DelayMessageId messageId,
                    final CanonicalScheduleIntent scheduleIntent,
                    final SourcePosition source) {
                return new ResolvedSchedule(lane, tuple, scheduleIntent.inlinePayload(), null, 1_500L);
            }

            @Override
            public ResolvedPrepare resolvePrepare(
                    final ShardId shard,
                    final DelayMessageId messageId,
                    final PrepareLargeScheduleBody body,
                    final SourcePosition source) {
                return new ResolvedPrepare(lane, tuple);
            }
        };
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults(), null, null, resolver);
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, position(shardId, 0, 1_000)).stableCode());
            assertEquals(
                    1_500,
                    shard.getMessage(schedule.delayMessageId())
                            .runtimeIndex()
                            .timeline()
                            .actionAtEpochMs());

            assertEquals(
                    StableCode.SUPERSEDED,
                    shard.apply(reschedule, position(shardId, 1, 1_001)).stableCode());
            final MessageRecord rescheduled = shard.getMessage(schedule.delayMessageId());
            assertEquals(1, rescheduled.generation());
            assertEquals(2_000, rescheduled.deliverAtEpochMs());
            assertEquals(1_500, rescheduled.retryEligibilityAtEpochMs());
            assertEquals(1_500, rescheduled.runtimeIndex().timeline().actionAtEpochMs());
        }
    }

    @Test
    void uncertainRetryPreservesPinnedActionAtWithoutProfileCatalog() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("uncertain-retry-action-at"));
        final DelayShardConfig shardConfig = new DelayShardConfig(10_000, 1, 20_000, 10, 100, 4, 3, 100, 10_000, 3, 1);
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 89);
        final byte[] tuple = Bytes.utf8("lane");
        final DestinationLaneId lane = DestinationLaneId.derive(tuple);
        final ProfileRef profile = new ProfileRef(Bytes.utf8("destination"), 1, bytes(32, 92), ProfileKind.DESTINATION);
        final CanonicalScheduleIntent intent = CanonicalScheduleIntent.create(
                profile,
                new com.nereusstream.delay.protocol.RetryPolicyRef(Bytes.utf8("retry"), 1, bytes(32, 93)),
                2_000,
                5_000,
                com.nereusstream.delay.protocol.DeliveryMode.MANAGED,
                OrderingMode.BEST_EFFORT,
                Bytes.utf8("ordering"),
                Bytes.utf8("uncertain-retry-action-at"),
                null,
                com.nereusstream.delay.protocol.AdapterMetadata.kafka(
                        new com.nereusstream.delay.protocol.KafkaMetadata(null, List.of())),
                null,
                null);
        final PreparedCommand schedule = PreparedCommand.schedule(shardId, intent, 9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 1_001);
        final KafkaSourcePosition outcomePosition = position(shardId, 2, 1_002);
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final TrustedUtcIntervalEvidence observedAt = new TrustedUtcIntervalEvidence(
                1_002,
                1_002,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("clock"),
                1,
                5,
                5,
                Bytes.sha256(Bytes.utf8("uncertain-retry-action-at-proof")),
                0,
                null);
        final ScheduleResolver resolver = new ScheduleResolver() {
            @Override
            public ResolvedSchedule resolveSchedule(
                    final ShardId shard,
                    final DelayMessageId messageId,
                    final CanonicalScheduleIntent scheduleIntent,
                    final SourcePosition source) {
                return new ResolvedSchedule(lane, tuple, scheduleIntent.inlinePayload(), null, 1_500L);
            }

            @Override
            public ResolvedPrepare resolvePrepare(
                    final ShardId shard,
                    final DelayMessageId messageId,
                    final PrepareLargeScheduleBody body,
                    final SourcePosition source) {
                return new ResolvedPrepare(lane, tuple);
            }
        };
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, shardConfig, null, null, resolver);
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            assertEquals(
                    1_500,
                    shard.getMessage(schedule.delayMessageId())
                            .runtimeIndex()
                            .timeline()
                            .actionAtEpochMs());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final byte[] sourceTimelineKey = KeyCodec.timelineDue(
                    lane, 1_500, schedulePosition.sourceOrderToken(), schedule.delayMessageId(), 0);
            final Fixture fixture = Fixture.createForSource(
                    shardId,
                    schedule.delayMessageId(),
                    new byte[16],
                    sourceTimelineKey,
                    1,
                    0,
                    0,
                    GenerationRuntimeIndex.obligationSetDigest(List.of()),
                    Bytes.sha256(Bytes.utf8("uncertain-retry-action-at-semantic")),
                    1,
                    1,
                    1_500);
            final PublishAdmissionBody admissionBody = PublishAdmissionBody.decode(fixture.body());
            final byte[] attemptId = admissionBody.publishAttemptId();
            final byte[] outcomeBody = publishOutcomeBody(
                    shardId,
                    attemptId,
                    3,
                    4,
                    StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                    new byte[0],
                    observedAt.canonicalBytes(),
                    unknownRetryDecisionWithFirstAttempt(StableCode.RECOVERY_FIRST_SEND_UNCERTAIN, 2_001, 3_000));
            final SystemMutation mutation = SystemMutation.signed(
                    shardId,
                    SystemMutationType.PUBLISH_OUTCOME,
                    9_000,
                    publishOutcomeLogicalIdentity(outcomeBody),
                    outcomeBody,
                    fixture.owner(),
                    1,
                    keyPair.getPrivate());
            final PublishAttemptLedger admission = PublishAttemptLedger.publishing(
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    admissionBody.claimId(),
                    OwnerIdentity.decode(admissionBody.ownerIdentity()).ownerEpoch(),
                    admissionBody.descriptor().attemptNo(),
                    lane,
                    admissionBody.laneIncarnation(),
                    admissionBody.ownerIdentity(),
                    admissionBody.storeIncarnation(),
                    admissionBody.preparedPublishHash(),
                    fixture.body(),
                    admissionPosition.canonicalBytes());
            shard.admitPublishAttempt(admission, admissionPosition);

            assertEquals(
                    StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                    shard.applySystemMutation(mutation, outcomePosition, keyPair.getPublic())
                            .stableCode());
            final MessageRecord retry = shard.getMessage(schedule.delayMessageId());
            assertEquals(3_000, retry.retryEligibilityAtEpochMs());
            assertEquals(1_500, retry.runtimeIndex().timeline().actionAtEpochMs());
            assertEquals(3_000, shard.discoverDue(3_000, 10).get(0).eligibleAtEpochMs());
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, shardConfig, null, null, resolver);
            assertEquals(
                    1_500,
                    reopened.getMessage(schedule.delayMessageId())
                            .runtimeIndex()
                            .timeline()
                            .actionAtEpochMs());
        }
    }

    @Test
    void scheduleBindingLookupRejectsForeignMessageShard() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("binding-foreign-shard"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 84);
        final ShardId foreignShardId = new ShardId(RouteIncarnation.random(), 85);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertThrows(
                    IllegalStateException.class, () -> shard.getScheduleBinding(DelayMessageId.random(foreignShardId)));
        }
    }

    @Test
    void registryScheduleRequiresSourceVisibleRetryPolicySemantic() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("retry-policy-catalog"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 35);
        final ProfileRef profile = new ProfileRef(
                Bytes.utf8("destination"), 1, bytes(32, 31), com.nereusstream.delay.protocol.ProfileKind.DESTINATION);
        final RetryPolicySemantic policy = new RetryPolicySemantic(
                Bytes.utf8("retry"),
                1,
                100,
                10_000,
                5,
                60_000,
                UncertainPolicy.HOLD_FOR_EVIDENCE,
                0,
                DlqExportMode.NOT_CONFIGURED,
                0,
                0,
                0,
                0,
                false,
                bytes(32, 32));
        final CanonicalScheduleIntent intent = CanonicalScheduleIntent.create(
                profile,
                policy.ref(),
                2_000,
                5_000,
                com.nereusstream.delay.protocol.DeliveryMode.MANAGED,
                OrderingMode.BEST_EFFORT,
                Bytes.utf8("ordering"),
                Bytes.utf8("retry-policy"),
                null,
                com.nereusstream.delay.protocol.AdapterMetadata.kafka(
                        new com.nereusstream.delay.protocol.KafkaMetadata(null, List.of())),
                null,
                null);
        final PreparedCommand schedule = PreparedCommand.schedule(shardId, intent, 9_000);
        final byte[] tuple = Bytes.utf8("retry-policy-lane");
        final DestinationLaneId lane = DestinationLaneId.derive(tuple);
        final ScheduleResolver resolver = new ScheduleResolver() {
            @Override
            public ResolvedSchedule resolveSchedule(
                    final ShardId shard,
                    final DelayMessageId messageId,
                    final CanonicalScheduleIntent scheduleIntent,
                    final SourcePosition source) {
                return new ResolvedSchedule(lane, tuple, scheduleIntent.inlinePayload(), null);
            }

            @Override
            public ResolvedPrepare resolvePrepare(
                    final ShardId shard,
                    final DelayMessageId messageId,
                    final PrepareLargeScheduleBody body,
                    final SourcePosition source) {
                return new ResolvedPrepare(lane, tuple);
            }
        };
        final KafkaSourcePosition source = position(shardId, 0, 1_000);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final InMemoryRetryPolicyCatalog catalog = new InMemoryRetryPolicyCatalog();
            catalog.publish(policy, source);
            final DelayShard shard =
                    new DelayShard(store, DelayShardConfig.defaults(), null, null, resolver, null, catalog);
            assertEquals(StableCode.SCHEDULED, shard.apply(schedule, source).stableCode());
        }

        final ShardStoreConfig blockedConfig = ShardStoreConfig.defaults(tempDir.resolve("retry-policy-blocked"));
        try (SharedRocksDbResources resources = new SharedRocksDbResources(blockedConfig);
                ShardStore store = ShardStore.open(blockedConfig, shardId, resources)) {
            final DelayShard shard = new DelayShard(
                    store,
                    DelayShardConfig.defaults(),
                    null,
                    null,
                    resolver,
                    null,
                    (reference, sourcePosition) -> null);
            assertEquals(
                    StableCode.RETRY_POLICY_NOT_ACTIVE_AT_SOURCE_POSITION,
                    shard.apply(PreparedCommand.schedule(shardId, intent, 9_000), source)
                            .stableCode());
            assertNull(shard.getMessage(schedule.delayMessageId()));
        }
    }

    @Test
    void sourceOrderedOutcomeRejectsRetryDecisionThatDoesNotMatchPinnedJitter() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("retry-decision-binding"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 36);
        final ProfileRef profile = new ProfileRef(Bytes.utf8("destination"), 1, bytes(32, 41), ProfileKind.DESTINATION);
        final RetryPolicySemantic policy = new RetryPolicySemantic(
                Bytes.utf8("retry-decision"),
                1,
                100,
                1_000,
                5,
                4_000,
                UncertainPolicy.HOLD_FOR_EVIDENCE,
                0,
                DlqExportMode.NOT_CONFIGURED,
                0,
                0,
                0,
                0,
                false,
                bytes(32, 42));
        final CanonicalScheduleIntent intent = CanonicalScheduleIntent.create(
                profile,
                policy.ref(),
                2_000,
                5_000,
                com.nereusstream.delay.protocol.DeliveryMode.MANAGED,
                OrderingMode.BEST_EFFORT,
                Bytes.utf8("retry-decision-ordering"),
                Bytes.utf8("retry-decision-payload"),
                null,
                com.nereusstream.delay.protocol.AdapterMetadata.kafka(
                        new com.nereusstream.delay.protocol.KafkaMetadata(null, List.of())),
                null,
                null);
        final PreparedCommand schedule = PreparedCommand.schedule(shardId, intent, 9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 2_001);
        final KafkaSourcePosition rejectedOutcomePosition = position(shardId, 2, 2_002);
        final KafkaSourcePosition rejectedFirstAttemptPosition = position(shardId, 3, 2_003);
        final KafkaSourcePosition acceptedOutcomePosition = position(shardId, 4, 2_004);
        final byte[] tuple = Bytes.utf8("retry-decision-lane-tuple");
        final DestinationLaneId lane = DestinationLaneId.derive(tuple);
        final ScheduleResolver resolver = new ScheduleResolver() {
            @Override
            public ResolvedSchedule resolveSchedule(
                    final ShardId shard,
                    final DelayMessageId messageId,
                    final CanonicalScheduleIntent scheduleIntent,
                    final SourcePosition source) {
                return new ResolvedSchedule(lane, tuple, scheduleIntent.inlinePayload(), null);
            }

            @Override
            public ResolvedPrepare resolvePrepare(
                    final ShardId shard,
                    final DelayMessageId messageId,
                    final PrepareLargeScheduleBody body,
                    final SourcePosition source) {
                return new ResolvedPrepare(lane, tuple);
            }
        };
        final byte[] outcomeObservedAt = new TrustedUtcIntervalEvidence(
                        2_002,
                        2_002,
                        TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                        Bytes.utf8("retry-decision-clock"),
                        1,
                        1,
                        1,
                        Bytes.sha256(Bytes.utf8("retry-decision-proof")),
                        0,
                        null)
                .canonicalBytes();
        final long expectedNext = Math.addExact(
                2_002,
                RetryJitter.delayMs(
                        RetryJitter.MESSAGE_PUBLISH, schedule.delayMessageId(), 0, 1, policy.retryBackoffCap(1)));

        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final InMemoryRetryPolicyCatalog catalog = new InMemoryRetryPolicyCatalog();
            catalog.publish(policy, schedulePosition);
            final DelayShard shard =
                    new DelayShard(store, DelayShardConfig.defaults(), null, null, resolver, null, catalog);
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final KeyPairGenerator keyPairGenerator = KeyPairGenerator.getInstance("Ed25519");
            final KeyPair keyPair = keyPairGenerator.generateKeyPair();
            final byte[] sourceTimelineKey = KeyCodec.timelineDue(
                    lane, 2_000, schedulePosition.sourceOrderToken(), schedule.delayMessageId(), 0);
            final Fixture fixture = Fixture.createForSourceWithLane(
                    shardId,
                    schedule.delayMessageId(),
                    shard.getLane(lane).laneIncarnation(),
                    sourceTimelineKey,
                    1,
                    0,
                    0,
                    GenerationRuntimeIndex.obligationSetDigest(List.of()),
                    Bytes.sha256(Bytes.utf8("retry-decision-semantic")),
                    lane.bytes());
            final PublishAdmissionBody admissionBody = PublishAdmissionBody.decode(fixture.body());
            final byte[] attemptId = admissionBody.publishAttemptId();
            final byte[] ownerIdentity = admissionBody.ownerIdentity();
            final byte[] ownerAuthor = fixture.owner();
            final PublishAttemptLedger admission = PublishAttemptLedger.publishingWithRetryWindow(
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    admissionBody.claimId(),
                    7,
                    1,
                    lane,
                    admissionBody.laneIncarnation(),
                    ownerIdentity,
                    admissionBody.storeIncarnation(),
                    admissionBody.preparedPublishHash(),
                    fixture.body(),
                    admissionBody.decisionTime().latestEpochMs(),
                    5_000,
                    admissionPosition.canonicalBytes());
            assertTrue(admission.hasRetryWindow());
            assertEquals(2_001, admission.firstAttemptAtEpochMs());
            assertEquals(5_000, admission.retryDeadlineEpochMs());
            shard.admitPublishAttempt(admission, admissionPosition);
            final byte[] admissionCharge = admissionBody.chargeVector().canonicalBytes();

            final byte[] wrongRetry = retryDecisionForPolicy(
                    policy, 2, StableCode.DESTINATION_DEFINITIVE_RETRIABLE, 1, 2_001, 5_000, expectedNext + 1);
            final byte[] wrongOutcomeBody = publishOutcomeBody(
                    shardId,
                    attemptId,
                    2,
                    1,
                    StableCode.DESTINATION_DEFINITIVE_RETRIABLE,
                    new byte[0],
                    outcomeObservedAt,
                    wrongRetry,
                    admissionCharge);
            final SystemMutation wrongOutcome = SystemMutation.signed(
                    shardId,
                    SystemMutationType.PUBLISH_OUTCOME,
                    9_000,
                    publishOutcomeLogicalIdentity(wrongOutcomeBody),
                    wrongOutcomeBody,
                    ownerAuthor,
                    1,
                    keyPair.getPrivate());
            final SystemMutationResult rejected =
                    shard.applySystemMutation(wrongOutcome, rejectedOutcomePosition, keyPair.getPublic());
            assertEquals(StableCode.STALE_SYSTEM_MUTATION, rejected.stableCode());
            assertEquals(
                    MessageStatus.PUBLISHING,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertEquals(
                    AttemptLedgerState.PUBLISHING,
                    shard.findOpenPublishAttempt(attemptId).state());

            final byte[] wrongFirstAttemptRetry = retryDecisionForPolicy(
                    policy, 2, StableCode.DESTINATION_DEFINITIVE_RETRIABLE, 1, 2_000, 5_000, expectedNext);
            final byte[] wrongFirstAttemptBody = publishOutcomeBody(
                    shardId,
                    attemptId,
                    2,
                    1,
                    StableCode.DESTINATION_DEFINITIVE_RETRIABLE,
                    new byte[0],
                    outcomeObservedAt,
                    wrongFirstAttemptRetry,
                    admissionCharge);
            final SystemMutation wrongFirstAttempt = SystemMutation.signed(
                    shardId,
                    SystemMutationType.PUBLISH_OUTCOME,
                    9_000,
                    publishOutcomeLogicalIdentity(wrongFirstAttemptBody),
                    wrongFirstAttemptBody,
                    ownerAuthor,
                    1,
                    keyPair.getPrivate());
            assertEquals(
                    StableCode.STALE_SYSTEM_MUTATION,
                    shard.applySystemMutation(wrongFirstAttempt, rejectedFirstAttemptPosition, keyPair.getPublic())
                            .stableCode());
            assertEquals(
                    MessageStatus.PUBLISHING,
                    shard.getMessage(schedule.delayMessageId()).status());

            final byte[] validRetry = retryDecisionForPolicy(
                    policy, 2, StableCode.DESTINATION_DEFINITIVE_RETRIABLE, 1, 2_001, 5_000, expectedNext);
            final byte[] validOutcomeBody = publishOutcomeBody(
                    shardId,
                    attemptId,
                    2,
                    1,
                    StableCode.DESTINATION_DEFINITIVE_RETRIABLE,
                    new byte[0],
                    outcomeObservedAt,
                    validRetry,
                    admissionCharge);
            final SystemMutation validOutcome = SystemMutation.signed(
                    shardId,
                    SystemMutationType.PUBLISH_OUTCOME,
                    9_000,
                    publishOutcomeLogicalIdentity(validOutcomeBody),
                    validOutcomeBody,
                    ownerAuthor,
                    1,
                    keyPair.getPrivate());
            assertEquals(
                    StableCode.DESTINATION_DEFINITIVE_RETRIABLE,
                    shard.applySystemMutation(validOutcome, acceptedOutcomePosition, keyPair.getPublic())
                            .stableCode());
            assertEquals(
                    MessageStatus.SCHEDULED,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertEquals(
                    expectedNext, shard.getMessage(schedule.delayMessageId()).retryEligibilityAtEpochMs());
        }
    }

    @Test
    void canonicalAttemptLedgerRejectsStaleLaneIncarnationBeforePersistence() {
        final ShardStoreConfig config =
                ShardStoreConfig.defaults(tempDir.resolve("canonical-admission-lane-incarnation"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 37);
        final DestinationLaneId lane = new DestinationLaneId(Bytes.sha256(Bytes.utf8("lane")));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane,
                        2_000,
                        5_000,
                        OrderingMode.BEST_EFFORT,
                        Bytes.utf8("canonical-admission-lane-incarnation")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 1_001);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);

            final byte[] staleLaneIncarnation = shard.getLane(lane).laneIncarnation();
            staleLaneIncarnation[0] ^= 1;
            final byte[] sourceTimelineKey = KeyCodec.timelineDue(
                    lane, 2_000, schedulePosition.sourceOrderToken(), schedule.delayMessageId(), 0);
            final Fixture fixture = Fixture.createForSource(
                    shardId,
                    schedule.delayMessageId(),
                    staleLaneIncarnation,
                    sourceTimelineKey,
                    1,
                    0,
                    0,
                    GenerationRuntimeIndex.obligationSetDigest(List.of()),
                    Bytes.sha256(Bytes.utf8("canonical-admission-lane-incarnation-semantic")));
            final PublishAdmissionBody body = PublishAdmissionBody.decode(fixture.body());
            final PublishAttemptLedger admission = PublishAttemptLedger.publishingWithRetryWindow(
                    schedule.delayMessageId(),
                    0,
                    body.publishAttemptId(),
                    body.claimId(),
                    7,
                    1,
                    lane,
                    body.laneIncarnation(),
                    body.ownerIdentity(),
                    body.storeIncarnation(),
                    body.preparedPublishHash(),
                    fixture.body(),
                    body.decisionTime().latestEpochMs(),
                    5_000,
                    admissionPosition.canonicalBytes());

            final IllegalArgumentException failure = assertThrows(
                    IllegalArgumentException.class, () -> shard.admitPublishAttempt(admission, admissionPosition));
            assertEquals("typed retry window Lane identity is stale", failure.getMessage());
            assertEquals(schedulePosition, shard.lastAppliedSourcePosition());
            assertEquals(
                    MessageStatus.SCHEDULED,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertNull(shard.findOpenPublishAttempt(body.publishAttemptId()));
        }
    }

    @Test
    void profileBindingControlsGateNewRegistryBindingsBySourcePosition() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("profile-binding-controls"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 34);
        final ProfileRef profile = new ProfileRef(Bytes.utf8("destination"), 1, bytes(32, 21), ProfileKind.DESTINATION);
        final com.nereusstream.delay.protocol.RetryPolicyRef retryPolicy =
                new com.nereusstream.delay.protocol.RetryPolicyRef(Bytes.utf8("retry"), 1, bytes(32, 22));
        final CanonicalScheduleIntent intent = CanonicalScheduleIntent.create(
                profile,
                retryPolicy,
                2_000,
                5_000,
                com.nereusstream.delay.protocol.DeliveryMode.MANAGED,
                OrderingMode.BEST_EFFORT,
                Bytes.utf8("ordering"),
                Bytes.utf8("profile-gated"),
                null,
                com.nereusstream.delay.protocol.AdapterMetadata.kafka(
                        new com.nereusstream.delay.protocol.KafkaMetadata(null, List.of())),
                null,
                null);
        final byte[] tuple = Bytes.utf8("profile-gated-lane");
        final DestinationLaneId lane = DestinationLaneId.derive(tuple);
        final ScheduleResolver resolver = new ScheduleResolver() {
            @Override
            public ResolvedSchedule resolveSchedule(
                    final ShardId shard,
                    final DelayMessageId messageId,
                    final CanonicalScheduleIntent schedule,
                    final com.nereusstream.delay.protocol.SourcePosition source) {
                return new ResolvedSchedule(lane, tuple, schedule.inlinePayload(), null);
            }

            @Override
            public ResolvedPrepare resolvePrepare(
                    final ShardId shard,
                    final DelayMessageId messageId,
                    final com.nereusstream.delay.protocol.PrepareLargeScheduleBody body,
                    final com.nereusstream.delay.protocol.SourcePosition source) {
                return new ResolvedPrepare(lane, tuple);
            }
        };
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final AuthorIdentity control = AuthorIdentity.control(
                Bytes.sha256(Bytes.utf8("profile-control-actor")),
                Bytes.sha256(Bytes.utf8("profile-control-roles")),
                Bytes.sha256(Bytes.utf8("profile-control-scope")));
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults(), null, null, resolver);
            final ControlRef activateRef = new ControlRef(
                    Bytes.sha256(Bytes.utf8("profile-activate-op")),
                    Bytes.sha256(Bytes.utf8("profile-activate-request")),
                    1);
            final byte[] activateBody = profileControlBody(
                    shardId, activateRef, 2, profile, new ProfileBindingActivatePayload(profile).canonicalBytes());
            final SystemMutation activate = SystemMutation.signed(
                    shardId,
                    SystemMutationType.APPLY_SHARD_CONTROL,
                    9_000,
                    activateRef.logicalOperationIdentity(2),
                    activateBody,
                    control.canonicalBytes(),
                    1,
                    keyPair.getPrivate());
            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(activate, position(shardId, 0, 1_000), keyPair.getPublic())
                            .stableCode());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(PreparedCommand.schedule(shardId, intent, 9_000), position(shardId, 1, 1_001))
                            .stableCode());

            final ControlRef closeRef = new ControlRef(
                    Bytes.sha256(Bytes.utf8("profile-close-op")), Bytes.sha256(Bytes.utf8("profile-close-request")), 2);
            final ProfileNewBindingClosePayload closePayload = new ProfileNewBindingClosePayload(
                    profile,
                    new ControlReason(
                            ControlReasonKind.POLICY_CHANGE, Bytes.sha256(Bytes.utf8("profile-close-ticket")), null));
            final byte[] closeBody = profileControlBody(shardId, closeRef, 3, profile, closePayload.canonicalBytes());
            final SystemMutation close = SystemMutation.signed(
                    shardId,
                    SystemMutationType.APPLY_SHARD_CONTROL,
                    9_000,
                    closeRef.logicalOperationIdentity(3),
                    closeBody,
                    control.canonicalBytes(),
                    1,
                    keyPair.getPrivate());
            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(close, position(shardId, 2, 1_002), keyPair.getPublic())
                            .stableCode());
            final PreparedCommand later = PreparedCommand.schedule(shardId, intent, 9_000);
            assertEquals(
                    StableCode.PROFILE_DEPRECATED_FOR_NEW_USE,
                    shard.apply(later, position(shardId, 3, 1_003)).stableCode());
            assertEquals(
                    ProfileAcceptance.CLOSED_FOR_FIRST_BINDING,
                    shard.profileBindingControlState().firstBindingAcceptance(profile, position(shardId, 3, 1_003)));
        }
    }

    @Test
    void catalogBackedRegistryScheduleRejectsBeforeFirstProfileActivationMarker() {
        final ShardStoreConfig config =
                ShardStoreConfig.defaults(tempDir.resolve("profile-binding-requires-initial-marker"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 38);
        final ProfileRef profile = new ProfileRef(Bytes.utf8("destination"), 1, bytes(32, 38), ProfileKind.DESTINATION);
        final CanonicalScheduleIntent intent = CanonicalScheduleIntent.create(
                profile,
                new com.nereusstream.delay.protocol.RetryPolicyRef(Bytes.utf8("retry"), 1, bytes(32, 39)),
                2_000,
                5_000,
                com.nereusstream.delay.protocol.DeliveryMode.MANAGED,
                OrderingMode.BEST_EFFORT,
                Bytes.utf8("ordering"),
                Bytes.utf8("pre-marker"),
                null,
                com.nereusstream.delay.protocol.AdapterMetadata.kafka(
                        new com.nereusstream.delay.protocol.KafkaMetadata(null, List.of())),
                null,
                null);
        final PreparedCommand command = PreparedCommand.schedule(shardId, intent, 9_000);
        final ScheduleResolver resolver = new ScheduleResolver() {
            @Override
            public ResolvedSchedule resolveSchedule(
                    final ShardId shard,
                    final DelayMessageId messageId,
                    final CanonicalScheduleIntent schedule,
                    final SourcePosition sourcePosition) {
                throw new AssertionError("resolver must not run before Profile activation");
            }

            @Override
            public ResolvedPrepare resolvePrepare(
                    final ShardId shard,
                    final DelayMessageId messageId,
                    final PrepareLargeScheduleBody body,
                    final SourcePosition sourcePosition) {
                throw new AssertionError("resolver must not run before Profile activation");
            }
        };
        final ProfileCatalog catalog = new ProfileCatalog() {
            @Override
            public com.nereusstream.delay.protocol.ProfileSemanticEnvelope resolve(final ProfileRef reference) {
                return null;
            }

            @Override
            public com.nereusstream.delay.protocol.CredentialBinding resolveBinding(
                    final ProfileRef reference, final long generation) {
                return null;
            }

            @Override
            public com.nereusstream.delay.protocol.CredentialBindingHead resolveHead(final ProfileRef reference) {
                return null;
            }

            @Override
            public com.nereusstream.delay.protocol.CredentialBindingProtection resolveProtection(
                    final ProfileRef reference, final long generation) {
                return null;
            }
        };
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard =
                    new DelayShard(store, DelayShardConfig.defaults(), null, null, resolver, null, null, null, catalog);
            assertEquals(
                    StableCode.PROFILE_VERSION_NOT_ACTIVE_AT_SOURCE_POSITION,
                    shard.apply(command, position(shardId, 0, 1_000)).stableCode());
            assertNull(shard.getMessage(command.delayMessageId()));
            assertEquals(0, shard.profileBindingControlState().activations().size());
        }
    }

    @Test
    void catalogBackedActionAtDerivationFailsClosedWhenPinnedProfileDisappears() {
        final ShardStoreConfig config =
                ShardStoreConfig.defaults(tempDir.resolve("profile-binding-action-at-missing-catalog"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 39);
        final ProfileRef profile = new ProfileRef(Bytes.utf8("destination"), 1, bytes(32, 40), ProfileKind.DESTINATION);
        final CanonicalScheduleIntent intent = CanonicalScheduleIntent.create(
                profile,
                new com.nereusstream.delay.protocol.RetryPolicyRef(Bytes.utf8("retry"), 1, bytes(32, 41)),
                2_000,
                5_000,
                com.nereusstream.delay.protocol.DeliveryMode.MANAGED,
                OrderingMode.BEST_EFFORT,
                Bytes.utf8("ordering"),
                Bytes.utf8("missing-catalog"),
                null,
                com.nereusstream.delay.protocol.AdapterMetadata.kafka(
                        new com.nereusstream.delay.protocol.KafkaMetadata(null, List.of())),
                null,
                null);
        final byte[] tuple = Bytes.utf8("missing-catalog-lane");
        final DestinationLaneId lane = DestinationLaneId.derive(tuple);
        final ScheduleResolver resolver = new ScheduleResolver() {
            @Override
            public ResolvedSchedule resolveSchedule(
                    final ShardId shard,
                    final DelayMessageId messageId,
                    final CanonicalScheduleIntent schedule,
                    final SourcePosition sourcePosition) {
                return new ResolvedSchedule(lane, tuple, schedule.inlinePayload(), null);
            }

            @Override
            public ResolvedPrepare resolvePrepare(
                    final ShardId shard,
                    final DelayMessageId messageId,
                    final PrepareLargeScheduleBody body,
                    final SourcePosition sourcePosition) {
                return new ResolvedPrepare(lane, tuple);
            }
        };
        final PreparedCommand schedule = PreparedCommand.schedule(shardId, intent, 9_000);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults(), null, null, resolver);
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, position(shardId, 0, 1_000)).stableCode());
        }

        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(
                    store,
                    DelayShardConfig.defaults(),
                    null,
                    null,
                    resolver,
                    null,
                    null,
                    null,
                    unavailableProfileCatalog());
            final PreparedCommand reschedule = PreparedCommand.reschedule(
                    shardId,
                    schedule.delayMessageId(),
                    new com.nereusstream.delay.protocol.MessagePrecondition(0L, 1L),
                    2_500,
                    6_000,
                    9_000);
            assertEquals(
                    StableCode.ROUTE_SNAPSHOT_UNAVAILABLE,
                    shard.apply(reschedule, position(shardId, 1, 1_001)).stableCode());
            assertEquals(2_000, shard.getMessage(schedule.delayMessageId()).deliverAtEpochMs());
            assertEquals(1_001, shard.lastAppliedSourcePosition().brokerPersistenceTimeEpochMs());
        }
    }

    private static ProfileCatalog unavailableProfileCatalog() {
        return new ProfileCatalog() {
            @Override
            public com.nereusstream.delay.protocol.ProfileSemanticEnvelope resolve(final ProfileRef reference) {
                return null;
            }

            @Override
            public com.nereusstream.delay.protocol.CredentialBinding resolveBinding(
                    final ProfileRef reference, final long generation) {
                return null;
            }

            @Override
            public com.nereusstream.delay.protocol.CredentialBindingHead resolveHead(final ProfileRef reference) {
                return null;
            }

            @Override
            public com.nereusstream.delay.protocol.CredentialBindingProtection resolveProtection(
                    final ProfileRef reference, final long generation) {
                return null;
            }
        };
    }

    @Test
    void registryCommittedScheduleResolverPreservesOptionalEtag() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("registry-committed-schedule"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 33);
        final ProfileRef objectStore =
                new ProfileRef(Bytes.utf8("object-store"), 1, bytes(32, 4), ProfileKind.OBJECT_STORE);
        final CommittedPayloadDescriptor descriptor = new CommittedPayloadDescriptor(
                objectStore,
                Bytes.utf8("bucket"),
                Bytes.utf8("object"),
                Bytes.utf8("version"),
                null,
                7,
                Bytes.sha256(Bytes.utf8("committed")),
                bytes(32, 5),
                bytes(32, 6));
        final CanonicalScheduleIntent intent = CanonicalScheduleIntent.create(
                new ProfileRef(Bytes.utf8("destination"), 1, bytes(32, 7), ProfileKind.DESTINATION),
                new com.nereusstream.delay.protocol.RetryPolicyRef(Bytes.utf8("retry"), 1, bytes(32, 8)),
                2_000,
                5_000,
                com.nereusstream.delay.protocol.DeliveryMode.MANAGED,
                OrderingMode.BEST_EFFORT,
                new byte[0],
                null,
                descriptor,
                com.nereusstream.delay.protocol.AdapterMetadata.kafka(
                        new com.nereusstream.delay.protocol.KafkaMetadata(null, List.of())),
                null,
                null);
        final PreparedCommand command = PreparedCommand.schedule(shardId, intent, 9_000);
        final byte[] tuple = Bytes.utf8("committed-lane-tuple");
        final DestinationLaneId lane = DestinationLaneId.derive(tuple);
        final ScheduleResolver resolver = new ScheduleResolver() {
            @Override
            public ResolvedSchedule resolveSchedule(
                    final ShardId shard,
                    final DelayMessageId messageId,
                    final CanonicalScheduleIntent resolvedIntent,
                    final com.nereusstream.delay.protocol.SourcePosition source) {
                return new ResolvedSchedule(
                        lane,
                        tuple,
                        null,
                        com.nereusstream.delay.protocol.PayloadReference.fromDescriptor(
                                resolvedIntent.committedPayload()));
            }

            @Override
            public ResolvedPrepare resolvePrepare(
                    final ShardId shard,
                    final DelayMessageId messageId,
                    final com.nereusstream.delay.protocol.PrepareLargeScheduleBody body,
                    final com.nereusstream.delay.protocol.SourcePosition source) {
                throw new UnsupportedOperationException("not used by this test");
            }
        };
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults(), null, null, resolver);
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(command, position(shardId, 0, 1_000)).stableCode());
            assertEquals(
                    com.nereusstream.delay.protocol.PayloadReference.fromDescriptor(descriptor),
                    shard.getMessage(command.delayMessageId()).payloadReference());
            assertNull(shard.getMessage(command.delayMessageId())
                    .payloadReference()
                    .etag());
        }
    }

    @Test
    void rejectsWindowAndCommandIdentityConflictWithoutChangingMessageState() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir);
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 1);
        final KafkaSourcePosition position0 = position(shardId, 0, 10_000);
        final PreparedCommand invalid = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        DestinationLaneId.derive(Bytes.utf8("lane-b")), 1, 2, OrderingMode.BEST_EFFORT, new byte[0]),
                20_000);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.INVALID_DELIVERY_WINDOW,
                    shard.apply(invalid, position0).stableCode());
            assertNull(shard.getMessage(invalid.delayMessageId()));

            final PreparedCommand conflicting = PreparedCommand.create(
                    shardId,
                    invalid.commandId(),
                    invalid.delayMessageId(),
                    invalid.type(),
                    invalid.retryUntilEpochMs(),
                    com.nereusstream.delay.protocol.CommandBodies.schedule(
                            new com.nereusstream.delay.protocol.ScheduleIntent(
                                    DestinationLaneId.derive(Bytes.utf8("different")),
                                    11_000,
                                    12_000,
                                    OrderingMode.BEST_EFFORT,
                                    new byte[0])));
            final CommandResult conflict = shard.apply(conflicting, position(shardId, 1, 10_001));
            assertEquals(StableCode.COMMAND_ID_CONFLICT, conflict.stableCode());
            assertEquals(conflict, shard.apply(conflicting, position(shardId, 1, 10_001)));
        }
    }

    @Test
    void laterDuplicateCommandReplayAfterRestartUsesPositionAudit() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("later-command-duplicate"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 35);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("later-command-duplicate-lane"));
        final PreparedCommand command = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("later-command-duplicate")),
                9_000);
        final KafkaSourcePosition firstPosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition duplicatePosition = position(shardId, 1, 1_001);
        final CommandResult original;
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            original = shard.apply(command, firstPosition);
            assertEquals(original, shard.apply(command, duplicatePosition));
            assertEquals(duplicatePosition, shard.lastAppliedSourcePosition());
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(original, reopened.apply(command, duplicatePosition));
            assertEquals(duplicatePosition, reopened.lastAppliedSourcePosition());
            assertEquals(original, reopened.getCommandResult(command.commandId()));
        }
    }

    @Test
    void laterDuplicateOutsideBrokerRetryWindowReturnsPositionRejectionWithoutChangingLogicalResult() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("later-duplicate-expired"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 37);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("later-duplicate-expired-lane"));
        final PreparedCommand command = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("later-duplicate-expired")),
                2_000);
        final KafkaSourcePosition firstPosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition expiredPosition = position(shardId, 1, 2_001);
        final CommandResult first;
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            first = shard.apply(command, firstPosition);
            assertEquals(StableCode.SCHEDULED, first.stableCode());

            final CommandResult expired = shard.apply(command, expiredPosition);
            assertEquals(StableCode.COMMAND_RETRY_WINDOW_EXPIRED, expired.stableCode());
            assertEquals(ApplyStatus.REJECTED, expired.applyStatus());
            assertArrayEquals(expiredPosition.canonicalBytes(), expired.appliedSourcePosition());
            assertEquals(first, shard.getCommandResult(command.commandId()));
            assertEquals(expiredPosition, shard.lastAppliedSourcePosition());
            assertEquals(expired, shard.apply(command, expiredPosition));
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(first, reopened.getCommandResult(command.commandId()));
            assertEquals(
                    StableCode.COMMAND_RETRY_WINDOW_EXPIRED,
                    reopened.apply(command, expiredPosition).stableCode());
            assertEquals(expiredPosition, reopened.lastAppliedSourcePosition());
            final var changed = PreparedCommand.create(
                    shardId,
                    command.commandId(),
                    command.delayMessageId(),
                    command.type(),
                    command.retryUntilEpochMs(),
                    com.nereusstream.delay.protocol.CommandBodies.schedule(
                            new com.nereusstream.delay.protocol.ScheduleIntent(
                                    lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("changed"))));
            final var later = position(shardId, 2, 2_002);
            final var rejected = reopened.apply(changed, later);
            assertEquals(StableCode.COMMAND_RETRY_WINDOW_EXPIRED, rejected.stableCode());
            final long sequence = store.latestSequenceNumber();
            assertEquals(rejected, reopened.apply(changed, later));
            assertEquals(sequence, store.latestSequenceNumber());
            assertEquals(first, reopened.getCommandResult(command.commandId()));
        }
    }

    @Test
    void exactCommandReplayFailsClosedWhenPositionAuditIsMissing() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("missing-command-audit"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 36);
        final PreparedCommand command = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        DestinationLaneId.derive(Bytes.utf8("missing-command-audit-lane")),
                        2_000,
                        5_000,
                        OrderingMode.BEST_EFFORT,
                        Bytes.utf8("missing-command-audit")),
                9_000);
        final KafkaSourcePosition sourcePosition = position(shardId, 0, 1_000);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED, shard.apply(command, sourcePosition).stableCode());
            store.write(batch ->
                    batch.delete(ColumnFamily.DEDUPE, KeyCodec.dedupePosition(sourcePosition.canonicalBytes())));
            assertThrows(IllegalStateException.class, () -> shard.apply(command, sourcePosition));
        }
    }

    @Test
    void boundedQueryProjectionSeparatesActiveAndTerminalState() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("query-projection"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 28);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("query-projection-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("query-payload")),
                9_000);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, position(shardId, 0, 1_000)).stableCode());
            final MessageQuerySnapshot active = shard.queryMessageSnapshot(schedule.delayMessageId());
            assertEquals(GenerationAggregateState.SCHEDULED, active.state());
            assertEquals(PayloadAvailability.INLINE_RETAINED, active.payloadAvailability());
            assertNull(active.terminalCode());
            assertEquals(2_000, active.deliverAtEpochMs());
            assertEquals(5_000, active.expireAtEpochMs());

            final PreparedCommand cancel = PreparedCommand.cancel(shardId, schedule.delayMessageId(), 0, 9_000);
            assertEquals(
                    StableCode.CANCELED,
                    shard.apply(cancel, position(shardId, 1, 1_001)).stableCode());
            final MessageQuerySnapshot terminal = shard.queryMessageSnapshot(schedule.delayMessageId());
            assertEquals(GenerationAggregateState.CANCELED, terminal.state());
            assertEquals(StableCode.CANCELED, terminal.terminalCode());
            assertTrue(terminal.terminal());
            assertEquals(PayloadAvailability.INLINE_RETAINED, terminal.payloadAvailability());
        }
    }

    @Test
    void retiredMessageIdentityCompactsOnlyAfterFenceAndFloorThenExpiresOldId() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("retired-message-compaction"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 29);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("retired-message-compaction-lane"));
        final com.nereusstream.delay.protocol.ScheduleIntent intent =
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("retired-message-compaction"));
        final PreparedCommand schedule = PreparedCommand.schedule(shardId, intent, 9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition cancelPosition = position(shardId, 1, 1_001);
        final KafkaSourcePosition fencePosition = position(shardId, 2, 1_002);
        final KafkaSourcePosition reusePosition = position(shardId, 3, 1_003);
        final long reuseUntil = Math.addExact(
                schedule.delayMessageId().routingId().logicalTimestampEpochMs(),
                DelayShardConfig.defaults().maxMessageLifetimeMs());
        final TrustedUtcIntervalEvidence fenceProof = new TrustedUtcIntervalEvidence(
                reuseUntil,
                reuseUntil,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("retired-message-fence-clock"),
                1,
                1,
                1,
                Bytes.sha256(Bytes.utf8("retired-message-fence-proof")),
                0,
                null);
        final int keyVersion = 7;
        final byte[] fenceId = Bytes.sha256(
                Bytes.utf8("nereus-delay-time-fence-proof\0"),
                shardId.routeIncarnation().bytes(),
                Bytes.u32be(shardId.partition()),
                Bytes.i64be(reuseUntil),
                Bytes.u32be(keyVersion),
                Bytes.lp32(fenceProof.canonicalBytes()));
        final byte[] fenceBody =
                timeFenceBody(shardId, reuseUntil, keyVersion, fenceId, Long.MAX_VALUE, fenceProof.canonicalBytes());
        final KeyPairGenerator keyPairGenerator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = keyPairGenerator.generateKeyPair();
        final AuthorIdentity fenceAuthor = AuthorIdentity.fence(Bytes.utf8("retired-message-fence-writer"), keyVersion);
        final SystemMutation fenceMutation = SystemMutation.signed(
                shardId,
                SystemMutationType.TIME_FENCE,
                Long.MAX_VALUE,
                fenceId,
                fenceBody,
                fenceAuthor.canonicalBytes(),
                keyVersion,
                keyPair.getPrivate());

        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            assertEquals(
                    StableCode.CANCELED,
                    shard.apply(PreparedCommand.cancel(shardId, schedule.delayMessageId(), 0, 9_000), cancelPosition)
                            .stableCode());
            shard.retireMessageIdentity(schedule.delayMessageId(), reuseUntil);

            final RecoveryCatalog catalog = new RecoveryCatalog();
            assertEquals(
                    DelayShard.MessageIdentityGcDecision.SOURCE_FENCE_NOT_CLOSED,
                    shard.compactRetiredMessageIdentity(schedule.delayMessageId(), catalog, bytes(16, 1)));
            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(fenceMutation, fencePosition, keyPair.getPublic())
                            .stableCode());

            final CheckpointManifest manifest = retiredIdentityCoverageManifest(shardId, cancelPosition, 2);
            catalog.publish(manifest, 0);
            catalog.advanceFloor(manifest.checkpointId(), 1, Bytes.sha256(Bytes.utf8("retired-message-floor")));
            assertEquals(
                    DelayShard.MessageIdentityGcDecision.COMPACTED,
                    shard.compactRetiredMessageIdentity(schedule.delayMessageId(), catalog, manifest.checkpointId()));
            assertNull(shard.getMessage(schedule.delayMessageId()));
            assertNull(shard.getRetiredMessageIdentity(schedule.delayMessageId()));

            final PreparedCommand reused = PreparedCommand.create(
                    shardId,
                    CommandId.random(shardId),
                    schedule.delayMessageId(),
                    com.nereusstream.delay.protocol.CommandType.SCHEDULE,
                    Long.MAX_VALUE,
                    CommandBodies.schedule(intent));
            assertEquals(
                    StableCode.DELAY_MESSAGE_ID_EXPIRED,
                    shard.apply(reused, reusePosition).stableCode());
        }
    }

    @Test
    void fifoScheduleUsesOrderedTimelineNamespace() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("fifo"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 2);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("fifo-lane"));
        final PreparedCommand command = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.DELIVERY_TIME_FIFO, Bytes.utf8("fifo")),
                9_000);
        final KafkaSourcePosition position = position(shardId, 0, 1_000);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(StableCode.SCHEDULED, shard.apply(command, position).stableCode());
            assertNotNull(store.getValue(
                    ColumnFamily.TIMELINE,
                    KeyCodec.timelineOrdered(lane, 2_000, position.sourceOrderToken(), command.delayMessageId(), 0),
                    1));
            assertNull(store.getValue(
                    ColumnFamily.TIMELINE,
                    KeyCodec.timelineDue(lane, 2_000, position.sourceOrderToken(), command.delayMessageId(), 0),
                    1));
        }
    }

    @Test
    void readyIndexTracksLaneVersionAndCanBeDeterministicallyRebuilt() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("ready"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 5);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("ready-lane"));
        final PreparedCommand later = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 3_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("later")),
                9_000);
        final PreparedCommand earlier = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("earlier")),
                9_000);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(later, position(shardId, 0, 1_000)).stableCode());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(earlier, position(shardId, 1, 1_001)).stableCode());
            assertEquals(0, shard.discoverReady(10_000, 10).size());

            final LaneRecord readyLane = shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            assertEquals(2_000, readyLane.nextEligibleAtEpochMs());
            assertEquals(1, shard.discoverReady(10_000, 10).size());
            assertEquals(
                    earlier.delayMessageId(),
                    shard.discoverReady(10_000, 10).get(0).messageId());
            assertNotNull(store.getValue(
                    ColumnFamily.TIMELINE, KeyCodec.timelineReady(2_000, lane, readyLane.laneVersion()), 3));

            final PreparedCommand cancel = PreparedCommand.cancel(shardId, earlier.delayMessageId(), 0, 9_000);
            assertEquals(
                    StableCode.CANCELED,
                    shard.apply(cancel, position(shardId, 2, 1_002)).stableCode());
            final LaneRecord afterCancel = shard.getLane(lane);
            assertEquals(3_000, afterCancel.nextEligibleAtEpochMs());
            assertEquals(
                    later.delayMessageId(),
                    shard.discoverReady(10_000, 10).get(0).messageId());
            assertNull(store.getValue(
                    ColumnFamily.TIMELINE, KeyCodec.timelineReady(2_000, lane, readyLane.laneVersion()), 3));

            store.write(batch -> batch.delete(
                    ColumnFamily.TIMELINE, KeyCodec.timelineReady(3_000, lane, afterCancel.laneVersion())));
            assertEquals(0, shard.discoverReady(10_000, 10).size());
            assertEquals(1, shard.rebuildReadyIndexes());
            assertEquals(
                    later.delayMessageId(),
                    shard.discoverReady(10_000, 10).get(0).messageId());

            final LaneRecord paused =
                    shard.updateLaneGate(lane, afterCancel.laneControlVersion(), AdmissionGate.ADMIN_PAUSED);
            assertEquals(0, shard.discoverReady(10_000, 10).size());
            assertThrows(
                    IllegalStateException.class,
                    () -> shard.updateLaneGate(lane, afterCancel.laneControlVersion(), AdmissionGate.OPEN));
            final LaneRecord resumed = shard.updateLaneGate(lane, paused.laneControlVersion(), AdmissionGate.OPEN);
            assertEquals(RuntimeReadiness.BLOCKED, resumed.runtimeReadiness());
            assertEquals(0, shard.discoverReady(10_000, 10).size());
            shard.updateLaneReadiness(lane, RuntimeReadiness.RECOVERING_EVIDENCE);
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            assertEquals(1, shard.discoverReady(10_000, 10).size());

            shard.updateLaneReadiness(lane, RuntimeReadiness.BLOCKED);
            assertEquals(0, shard.discoverReady(10_000, 10).size());
            shard.updateLaneReadiness(lane, RuntimeReadiness.RECOVERING_EVIDENCE);
            assertEquals(0, shard.discoverReady(10_000, 10).size());
        }
    }

    @Test
    void readyRebuildRejectsTimelineKeyThatDiffersFromCurrentMessage() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("ready-key-mismatch"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 82);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("ready-key-mismatch-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("ready-key-mismatch")),
                9_000);
        final KafkaSourcePosition sourcePosition = position(shardId, 0, 1_000);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED, shard.apply(schedule, sourcePosition).stableCode());
            final byte[] correctKey =
                    KeyCodec.timelineDue(lane, 2_000, sourcePosition.sourceOrderToken(), schedule.delayMessageId(), 0);
            final byte[] wrongKey =
                    KeyCodec.timelineDue(lane, 2_001, sourcePosition.sourceOrderToken(), schedule.delayMessageId(), 0);
            store.write(batch -> {
                batch.delete(ColumnFamily.TIMELINE, correctKey);
                batch.putValue(
                        ColumnFamily.TIMELINE, 1, wrongKey, new TimelineEntry(schedule.delayMessageId(), 0).encode());
            });
            assertThrows(IllegalStateException.class, () -> shard.rebuildReadyIndexes());
        }
    }

    @Test
    void readyRebuildAuditsDamagedCandidateBehindHealthyHead() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("ready-damaged-tail"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 87);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("ready-damaged-tail-lane"));
        final PreparedCommand first = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("first")),
                9_000);
        final PreparedCommand second = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 3_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("second")),
                9_000);
        final KafkaSourcePosition firstPosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition secondPosition = position(shardId, 1, 1_001);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(StableCode.SCHEDULED, shard.apply(first, firstPosition).stableCode());
            assertEquals(
                    StableCode.SCHEDULED, shard.apply(second, secondPosition).stableCode());
            final LaneRecord readyLane = shard.updateLaneReadiness(lane, RuntimeReadiness.READY);

            final byte[] correctTail =
                    KeyCodec.timelineDue(lane, 3_000, secondPosition.sourceOrderToken(), second.delayMessageId(), 0);
            final byte[] damagedTail =
                    KeyCodec.timelineDue(lane, 3_001, secondPosition.sourceOrderToken(), second.delayMessageId(), 0);
            store.write(batch -> {
                batch.delete(ColumnFamily.TIMELINE, correctTail);
                batch.putValue(
                        ColumnFamily.TIMELINE, 1, damagedTail, new TimelineEntry(second.delayMessageId(), 0).encode());
            });

            assertEquals(
                    first.delayMessageId(),
                    shard.discoverReady(10_000, 1).get(0).messageId());
            final byte[] readyKey =
                    KeyCodec.timelineReady(readyLane.nextEligibleAtEpochMs(), lane, readyLane.laneVersion());
            final byte[] readyBeforeAudit = store.get(ColumnFamily.TIMELINE, readyKey);
            assertNotNull(readyBeforeAudit);
            final long sequenceBeforeAudit = store.latestSequenceNumber();
            assertThrows(IllegalStateException.class, shard::rebuildReadyIndexes);
            assertEquals(sequenceBeforeAudit, store.latestSequenceNumber());
            assertArrayEquals(readyBeforeAudit, store.get(ColumnFamily.TIMELINE, readyKey));
            assertEquals(
                    first.delayMessageId(),
                    shard.discoverReady(10_000, 1).get(0).messageId());
        }
    }

    @Test
    void readyDiscoveryRejectsMissingTimelineEntry() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("ready-missing-timeline"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 83);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("ready-missing-timeline-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("ready-missing-timeline")),
                9_000);
        final KafkaSourcePosition sourcePosition = position(shardId, 0, 1_000);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED, shard.apply(schedule, sourcePosition).stableCode());
            final LaneRecord readyLane = shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            store.write(batch -> batch.delete(
                    ColumnFamily.TIMELINE,
                    KeyCodec.timelineDue(
                            lane, 2_000, sourcePosition.sourceOrderToken(), schedule.delayMessageId(), 0)));
            assertThrows(IllegalStateException.class, () -> shard.discoverReady(10_000, 1));
            assertNotNull(store.getValue(
                    ColumnFamily.TIMELINE, KeyCodec.timelineReady(2_000, lane, readyLane.laneVersion()), 3));
        }
    }

    @Test
    void readyRebuildRejectsTimelineCandidateScanOverflow() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("ready-candidate-overflow"));
        final DelayShardConfig shardConfig = new DelayShardConfig(
                365L * 24 * 60 * 60 * 1000,
                1,
                365L * 24 * 60 * 60 * 1000,
                1,
                1L << 20,
                10,
                1L << 20,
                1L << 32,
                24L * 60 * 60 * 1000);
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 86);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("ready-candidate-overflow-lane"));
        final PreparedCommand first = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("first")),
                9_000);
        final KafkaSourcePosition firstPosition = position(shardId, 0, 1_000);
        final DelayMessageId secondMessageId = DelayMessageId.random(shardId);
        final KafkaSourcePosition secondPosition = position(shardId, 1, 1_001);
        final MessageRecord second = new MessageRecord(
                MessageStatus.SCHEDULED,
                0,
                1,
                3_000,
                5_000,
                lane,
                OrderingMode.BEST_EFFORT,
                Bytes.utf8("second"),
                secondPosition.canonicalBytes());
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, shardConfig);
            assertEquals(StableCode.SCHEDULED, shard.apply(first, firstPosition).stableCode());
            store.write(batch -> {
                batch.putValue(ColumnFamily.ID, 1, KeyCodec.idMessage(secondMessageId), second.encode());
                batch.putValue(
                        ColumnFamily.TIMELINE,
                        1,
                        KeyCodec.timelineDue(lane, 3_000, secondPosition.sourceOrderToken(), secondMessageId, 0),
                        new TimelineEntry(secondMessageId, 0).encode());
                batch.putValue(
                        ColumnFamily.TIMELINE,
                        1,
                        KeyCodec.timelineExpiry(5_000, lane, secondMessageId, 0),
                        new TimelineEntry(secondMessageId, 0).encode());
            });
            assertThrows(IllegalStateException.class, shard::rebuildReadyIndexes);
        }
    }

    @Test
    void sourceOrderedLaneControlPausesAndResumesWithClaimRollback() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("lane-control"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 6);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("source-ordered-lane-control"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("lane-control")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final AuthorIdentity owner = AuthorIdentity.owner(
                Bytes.utf8("lane-control-deployment"),
                Bytes.utf8("lane-control-worker"),
                7,
                Bytes.sha256(Bytes.utf8("lane-control-fence")));
        final AuthorIdentity control = AuthorIdentity.control(
                Bytes.sha256(Bytes.utf8("lane-control-actor")),
                Bytes.sha256(Bytes.utf8("lane-control-roles")),
                Bytes.sha256(Bytes.utf8("lane-control-scope")));
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final ClaimRecord claim =
                    shard.claimForPublish(schedule.delayMessageId(), owner, 2_500, new byte[0], chargeVector());
            assertEquals(
                    MessageStatus.CLAIMED,
                    shard.getMessage(schedule.delayMessageId()).status());

            final LaneRecord beforePause = shard.getLane(lane);
            final ControlRef pauseRef = new ControlRef(
                    Bytes.sha256(Bytes.utf8("lane-control-pause-op")),
                    Bytes.sha256(Bytes.utf8("lane-control-pause-request")),
                    1);
            final byte[] pauseBody = applyShardControlBody(
                    shardId, pauseRef, 8, lane, beforePause.laneIncarnation(), beforePause.laneControlVersion());
            final SystemMutation pause = SystemMutation.signed(
                    shardId,
                    SystemMutationType.APPLY_SHARD_CONTROL,
                    9_000,
                    pauseRef.logicalOperationIdentity(8),
                    pauseBody,
                    control.canonicalBytes(),
                    1,
                    keyPair.getPrivate());
            final SystemMutationResult pausedResult =
                    shard.applySystemMutation(pause, position(shardId, 1, 1_001), keyPair.getPublic());
            assertEquals(StableCode.OK, pausedResult.stableCode());
            assertEquals(AdmissionGate.ADMIN_PAUSED, shard.getLane(lane).admissionGate());
            assertEquals(RuntimeReadiness.BLOCKED, shard.getLane(lane).runtimeReadiness());
            assertEquals(
                    MessageStatus.SCHEDULED,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertNull(shard.getClaim(claim.claimId(), owner.generation()));
            assertEquals(0, shard.discoverReady(10_000, 10).size());
            assertEquals(
                    pausedResult, shard.applySystemMutation(pause, position(shardId, 1, 1_001), keyPair.getPublic()));

            final LaneRecord beforeResume = shard.getLane(lane);
            final ControlRef resumeRef = new ControlRef(
                    Bytes.sha256(Bytes.utf8("lane-control-resume-op")),
                    Bytes.sha256(Bytes.utf8("lane-control-resume-request")),
                    2);
            final byte[] resumeBody = applyShardControlBody(
                    shardId, resumeRef, 9, lane, beforeResume.laneIncarnation(), beforeResume.laneControlVersion());
            final SystemMutation resume = SystemMutation.signed(
                    shardId,
                    SystemMutationType.APPLY_SHARD_CONTROL,
                    9_000,
                    resumeRef.logicalOperationIdentity(9),
                    resumeBody,
                    control.canonicalBytes(),
                    1,
                    keyPair.getPrivate());
            final SystemMutationResult resumedResult =
                    shard.applySystemMutation(resume, position(shardId, 2, 1_002), keyPair.getPublic());
            assertEquals(StableCode.OK, resumedResult.stableCode());
            assertEquals(AdmissionGate.OPEN, shard.getLane(lane).admissionGate());
            assertEquals(RuntimeReadiness.BLOCKED, shard.getLane(lane).runtimeReadiness());
            assertEquals(0, shard.discoverReady(10_000, 10).size());
            shard.updateLaneReadiness(lane, RuntimeReadiness.RECOVERING_EVIDENCE);
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            assertEquals(1, shard.discoverReady(10_000, 10).size());
            assertEquals(
                    schedule.delayMessageId(),
                    shard.discoverReady(10_000, 10).get(0).messageId());

            final LaneRecord openLane = shard.getLane(lane);
            final ControlRef alreadyOpenRef = new ControlRef(
                    Bytes.sha256(Bytes.utf8("lane-control-already-open-op")),
                    Bytes.sha256(Bytes.utf8("lane-control-already-open-request")),
                    3);
            final byte[] alreadyOpenBody = applyShardControlBody(
                    shardId, alreadyOpenRef, 9, lane, openLane.laneIncarnation(), openLane.laneControlVersion());
            final SystemMutation alreadyOpen = SystemMutation.signed(
                    shardId,
                    SystemMutationType.APPLY_SHARD_CONTROL,
                    9_000,
                    alreadyOpenRef.logicalOperationIdentity(9),
                    alreadyOpenBody,
                    control.canonicalBytes(),
                    1,
                    keyPair.getPrivate());
            assertEquals(
                    StableCode.ALREADY_OPEN,
                    shard.applySystemMutation(alreadyOpen, position(shardId, 3, 1_003), keyPair.getPublic())
                            .stableCode());
        }
    }

    @Test
    void sourceOrderedLanePauseRestoresClaimPinnedActionAtWithoutResolver() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("lane-control-action-at"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 90);
        final byte[] tuple = Bytes.utf8("source-ordered-lane-control-action-at");
        final DestinationLaneId lane = DestinationLaneId.derive(tuple);
        final ProfileRef profile = new ProfileRef(Bytes.utf8("destination"), 1, bytes(32, 94), ProfileKind.DESTINATION);
        final CanonicalScheduleIntent intent = CanonicalScheduleIntent.create(
                profile,
                new com.nereusstream.delay.protocol.RetryPolicyRef(Bytes.utf8("retry"), 1, bytes(32, 95)),
                2_000,
                5_000,
                com.nereusstream.delay.protocol.DeliveryMode.MANAGED,
                OrderingMode.BEST_EFFORT,
                Bytes.utf8("ordering"),
                Bytes.utf8("lane-control-action-at"),
                null,
                com.nereusstream.delay.protocol.AdapterMetadata.kafka(
                        new com.nereusstream.delay.protocol.KafkaMetadata(null, List.of())),
                null,
                null);
        final PreparedCommand schedule = PreparedCommand.schedule(shardId, intent, 9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final ScheduleResolver resolver = new ScheduleResolver() {
            @Override
            public ResolvedSchedule resolveSchedule(
                    final ShardId shard,
                    final DelayMessageId messageId,
                    final CanonicalScheduleIntent scheduleIntent,
                    final SourcePosition source) {
                return new ResolvedSchedule(lane, tuple, scheduleIntent.inlinePayload(), null, 1_500L);
            }

            @Override
            public ResolvedPrepare resolvePrepare(
                    final ShardId shard,
                    final DelayMessageId messageId,
                    final PrepareLargeScheduleBody body,
                    final SourcePosition source) {
                return new ResolvedPrepare(lane, tuple);
            }
        };
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final AuthorIdentity owner = AuthorIdentity.owner(
                Bytes.utf8("lane-control-action-at-deployment"),
                Bytes.utf8("lane-control-action-at-worker"),
                7,
                Bytes.sha256(Bytes.utf8("lane-control-action-at-fence")));
        final AuthorIdentity control = AuthorIdentity.control(
                Bytes.sha256(Bytes.utf8("lane-control-action-at-actor")),
                Bytes.sha256(Bytes.utf8("lane-control-action-at-roles")),
                Bytes.sha256(Bytes.utf8("lane-control-action-at-scope")));
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults(), null, null, resolver);
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final ClaimRecord claim =
                    shard.claimForPublish(schedule.delayMessageId(), owner, 2_500, new byte[0], chargeVector());

            final LaneRecord beforePause = shard.getLane(lane);
            final ControlRef pauseRef = new ControlRef(
                    Bytes.sha256(Bytes.utf8("lane-control-action-at-pause-op")),
                    Bytes.sha256(Bytes.utf8("lane-control-action-at-pause-request")),
                    1);
            final byte[] pauseBody = applyShardControlBody(
                    shardId, pauseRef, 8, lane, beforePause.laneIncarnation(), beforePause.laneControlVersion());
            final SystemMutation pause = SystemMutation.signed(
                    shardId,
                    SystemMutationType.APPLY_SHARD_CONTROL,
                    9_000,
                    pauseRef.logicalOperationIdentity(8),
                    pauseBody,
                    control.canonicalBytes(),
                    1,
                    keyPair.getPrivate());
            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(pause, position(shardId, 1, 1_001), keyPair.getPublic())
                            .stableCode());

            final MessageRecord restored = shard.getMessage(schedule.delayMessageId());
            assertEquals(MessageStatus.SCHEDULED, restored.status());
            assertEquals(1_500, restored.retryEligibilityAtEpochMs());
            assertEquals(1_500, restored.runtimeIndex().timeline().actionAtEpochMs());
            assertArrayEquals(
                    claim.timelineKey(), restored.runtimeIndex().timeline().encodedTimelineKey());
            assertArrayEquals(
                    KeyCodec.timelineDue(
                            lane, 1_500, schedulePosition.sourceOrderToken(), schedule.delayMessageId(), 0),
                    restored.runtimeIndex().timeline().encodedTimelineKey());
        }
    }

    @Test
    void configuredControlRegistrationRejectsUnregisteredMarkerBeforeHandler() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("unregistered-control-marker"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 66);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("unregistered-control-marker-lane"));
        final byte[] laneIncarnation = bytes(16, 91);
        final ControlRef controlRef = new ControlRef(
                Bytes.sha256(Bytes.utf8("unregistered-control-operation")),
                Bytes.sha256(Bytes.utf8("unregistered-control-request")),
                0);
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final AuthorIdentity control = AuthorIdentity.control(
                Bytes.sha256(Bytes.utf8("unregistered-control-actor")),
                Bytes.sha256(Bytes.utf8("unregistered-control-roles")),
                Bytes.sha256(Bytes.utf8("unregistered-control-scope")));
        final byte[] body = applyShardControlBody(shardId, controlRef, 8, lane, laneIncarnation, 1);
        final SystemMutation mutation = SystemMutation.signed(
                shardId,
                SystemMutationType.APPLY_SHARD_CONTROL,
                9_000,
                controlRef.logicalOperationIdentity(8),
                body,
                control.canonicalBytes(),
                1,
                keyPair.getPrivate());
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(
                    store,
                    DelayShardConfig.defaults(),
                    null,
                    null,
                    null,
                    null,
                    null,
                    new InMemoryControlTargetRegistrationAuthority());

            final SystemMutationResult result =
                    shard.applySystemMutation(mutation, position(shardId, 0, 1_000), keyPair.getPublic());
            assertEquals(ApplyStatus.REJECTED, result.applyStatus());
            assertEquals(StableCode.UNAUTHORIZED_SYSTEM_MUTATION, result.stableCode());
            assertNull(shard.getLane(lane));
        }
    }

    @Test
    void controlRegistrationAuthorityFailureRetainsSourcePositionForRetry() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("control-registration-failure"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 68);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("control-registration-failure-lane"));
        final byte[] laneIncarnation = bytes(16, 92);
        final ControlRef controlRef = new ControlRef(
                Bytes.sha256(Bytes.utf8("control-registration-failure-operation")),
                Bytes.sha256(Bytes.utf8("control-registration-failure-request")),
                0);
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final AuthorIdentity control = AuthorIdentity.control(
                Bytes.sha256(Bytes.utf8("control-registration-failure-actor")),
                Bytes.sha256(Bytes.utf8("control-registration-failure-roles")),
                Bytes.sha256(Bytes.utf8("control-registration-failure-scope")));
        final byte[] body = applyShardControlBody(shardId, controlRef, 8, lane, laneIncarnation, 1);
        final SystemMutation mutation = SystemMutation.signed(
                shardId,
                SystemMutationType.APPLY_SHARD_CONTROL,
                9_000,
                controlRef.logicalOperationIdentity(8),
                body,
                control.canonicalBytes(),
                1,
                keyPair.getPrivate());
        final ControlTargetRegistrationAuthority unavailable = new ControlTargetRegistrationAuthority() {
            @Override
            public RegistrationResult register(final PreparedControlOperation prepared) {
                throw new IllegalStateException("control registry unavailable");
            }

            @Override
            public java.util.Optional<PreparedControlOperation> find(final byte[] operationId) {
                throw new IllegalStateException("control registry lookup unavailable");
            }

            @Override
            public void validateMutation(
                    final PreparedControlOperation prepared,
                    final ControlTargetRef target,
                    final SystemMutation value) {
                throw new IllegalStateException("control registry validation unavailable");
            }
        };
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard =
                    new DelayShard(store, DelayShardConfig.defaults(), null, null, null, null, null, unavailable);
            assertThrows(
                    IllegalStateException.class,
                    () -> shard.applySystemMutation(mutation, position(shardId, 0, 1_000), keyPair.getPublic()));
            assertNull(shard.lastAppliedSourcePosition());
            assertNull(shard.getLane(lane));
        }
    }

    @ParameterizedTest
    @EnumSource(RuntimeReadiness.class)
    void configuredControlRegistrationAppliesExactRegisteredMarker(final RuntimeReadiness initialReadiness)
            throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("registered-control-marker"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 67);
        final ProfileRef destination =
                new ProfileRef(Bytes.utf8("destination"), 1, bytes(32, 1), ProfileKind.DESTINATION);
        final ProfileRef capability =
                new ProfileRef(Bytes.utf8("capability"), 1, bytes(32, 2), ProfileKind.DELIVERY_CAPABILITY);
        final byte[] tuple =
                ProtocolTestFixtures.canonicalKafkaLaneTuple(destination, capability, OrderingMode.BEST_EFFORT);
        final DestinationLaneId lane = DestinationLaneId.derive(tuple);
        final CanonicalScheduleIntent intent = CanonicalScheduleIntent.create(
                destination,
                new RetryPolicyRef(Bytes.utf8("retry"), 1, bytes(32, 3)),
                2_000,
                5_000,
                com.nereusstream.delay.protocol.DeliveryMode.MANAGED,
                OrderingMode.BEST_EFFORT,
                new byte[0],
                Bytes.utf8("registered-control-marker"),
                null,
                com.nereusstream.delay.protocol.AdapterMetadata.kafka(
                        new com.nereusstream.delay.protocol.KafkaMetadata(null, List.of())),
                null,
                null);
        final PreparedCommand schedule = PreparedCommand.schedule(shardId, intent, 9_000);
        final ScheduleResolver resolver = inlineLaneResolver(lane, tuple);
        final KeyPair keyPair = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        final InMemoryControlTargetRegistrationAuthority authority = new InMemoryControlTargetRegistrationAuthority();
        final ControlReason reason = new ControlReason(ControlReasonKind.OPERATOR_REQUEST, null, null);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard =
                    new DelayShard(store, DelayShardConfig.defaults(), null, null, resolver, null, null, authority);
            final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            final MessageRecord pending = shard.getMessage(schedule.delayMessageId());
            final byte[] dueKey = pending.runtimeIndex().timeline().encodedTimelineKey();
            final ActiveLaneState created = shard.getActiveLaneState(lane);
            assertNotNull(created);
            assertEquals(RuntimeReadiness.RECOVERING_EVIDENCE, created.runtimeReadiness());

            final LaneRuntimeBlockReason initialBlockReason =
                    initialReadiness == RuntimeReadiness.BLOCKED ? LaneRuntimeBlockReason.CAPABILITY : null;
            if (initialReadiness == RuntimeReadiness.READY) {
                DelayShardTestSupport.activateTypedLaneReadinessForTest(shard, lane);
            } else if (initialBlockReason != null) {
                persistBlockedLane(store, created, initialBlockReason);
            }

            final ActiveLaneState before = shard.getActiveLaneState(lane);
            assertEquals(initialReadiness, before.runtimeReadiness());
            final byte[] oldReadyKey = before.encodedReadyKey();
            final byte[] certificate = before.readyCertificate();
            if (initialReadiness == RuntimeReadiness.READY) {
                assertNotNull(oldReadyKey);
                assertNotNull(certificate);
                assertNotNull(store.get(ColumnFamily.TIMELINE, oldReadyKey));
                assertEquals(
                        schedule.delayMessageId(),
                        shard.discoverReady(2_100, 1).getFirst().messageId());
            }

            final var pause = registerLaneGate(
                    authority,
                    shardId,
                    shard.getLane(lane),
                    ControlOperationRequest.pauseDestinationLane(reason),
                    keyPair);
            final KafkaSourcePosition pausePosition = position(shardId, 1, 1_001);
            applyRegisteredLaneGate(store, shard, pause, pausePosition, keyPair);
            final ActiveLaneState paused = shard.getActiveLaneState(lane);
            assertEquals(AdmissionGate.ADMIN_PAUSED, paused.admissionGate());
            assertEquals(before.laneControlVersion() + 1, paused.laneControlVersion());
            assertTrue(paused.laneVersion() > before.laneVersion());
            assertEquals(initialReadiness, paused.runtimeReadiness());
            assertEquals(initialBlockReason, paused.runtimeBlockReason());
            assertArrayEquals(certificate, paused.readyCertificate());
            assertNull(paused.encodedReadyKey());
            assertTrue(shard.discoverReady(2_100, 1).isEmpty());
            assertTrue(store.scan(ColumnFamily.TIMELINE, new byte[] {3, 1}, new byte[] {3, 2}, 2)
                    .isEmpty());
            if (oldReadyKey != null) {
                assertNull(store.get(ColumnFamily.TIMELINE, oldReadyKey));
                assertThrows(
                        IllegalStateException.class,
                        () -> DelayShardTestSupport.activateTypedLaneReadinessForTest(shard, lane));
            }
            assertArrayEquals(
                    pending.encode(),
                    shard.getMessage(schedule.delayMessageId()).encode());
            assertNotNull(store.get(ColumnFamily.TIMELINE, dueKey));

            final var resume = registerLaneGate(
                    authority,
                    shardId,
                    shard.getLane(lane),
                    ControlOperationRequest.resumeDestinationLane(reason),
                    keyPair);
            final KafkaSourcePosition resumePosition = position(shardId, 2, 1_002);
            applyRegisteredLaneGate(store, shard, resume, resumePosition, keyPair);

            final ActiveLaneState resumed = shard.getActiveLaneState(lane);
            assertEquals(AdmissionGate.OPEN, resumed.admissionGate());
            assertEquals(paused.laneControlVersion() + 1, resumed.laneControlVersion());
            assertTrue(resumed.laneVersion() > paused.laneVersion());
            assertArrayEquals(before.laneIncarnation(), resumed.laneIncarnation());
            assertEquals(initialReadiness, resumed.runtimeReadiness());
            assertEquals(initialBlockReason, resumed.runtimeBlockReason());
            assertArrayEquals(certificate, resumed.readyCertificate());
            assertArrayEquals(
                    pending.encode(),
                    shard.getMessage(schedule.delayMessageId()).encode());
            assertNotNull(store.get(ColumnFamily.TIMELINE, dueKey));
            final var readyRows = store.scan(ColumnFamily.TIMELINE, new byte[] {3, 1}, new byte[] {3, 2}, 2);
            if (oldReadyKey != null) {
                final byte[] resumedReadyKey =
                        KeyCodec.timelineReady(resumed.nextEligibleAtEpochMs(), lane, resumed.laneVersion());
                assertArrayEquals(resumedReadyKey, resumed.encodedReadyKey());
                assertEquals(1, readyRows.size());
                assertArrayEquals(resumedReadyKey, readyRows.getFirst().key());
                assertNull(store.get(ColumnFamily.TIMELINE, oldReadyKey));
                assertEquals(
                        schedule.delayMessageId(),
                        shard.discoverReady(2_100, 1).getFirst().messageId());
            } else {
                assertNull(resumed.encodedReadyKey());
                assertTrue(readyRows.isEmpty());
                assertTrue(shard.discoverReady(2_100, 1).isEmpty());
            }
        }
    }

    private static void persistBlockedLane(
            final ShardStore store, final ActiveLaneState state, final LaneRuntimeBlockReason reason) {
        final ActiveLaneState blocked = state.withLocalProjection(
                state.admissionGate(),
                RuntimeReadiness.BLOCKED,
                reason,
                state.laneControlVersion(),
                state.laneVersion(),
                state.schedulerWeight(),
                state.laneUsage(),
                state.earliestActionAtEpochMs(),
                state.nextEligibleAtEpochMs(),
                null,
                null);
        store.write(batch -> batch.putValue(
                ColumnFamily.META,
                2,
                KeyCodec.metaLane(state.laneId()),
                LaneRecordEnvelope.active(blocked).canonicalBytes()));
    }

    private static ScheduleResolver inlineLaneResolver(final DestinationLaneId lane, final byte[] tuple) {
        return new ScheduleResolver() {
            @Override
            public ResolvedSchedule resolveSchedule(
                    final ShardId shard,
                    final DelayMessageId id,
                    final CanonicalScheduleIntent input,
                    final SourcePosition source) {
                return new ResolvedSchedule(lane, tuple, input.inlinePayload(), null);
            }

            @Override
            public ResolvedPrepare resolvePrepare(
                    final ShardId shard,
                    final DelayMessageId id,
                    final PrepareLargeScheduleBody body,
                    final SourcePosition source) {
                throw new AssertionError("fixture only schedules an inline payload");
            }
        };
    }

    private static SystemMutation registerLaneGate(
            final InMemoryControlTargetRegistrationAuthority authority,
            final ShardId shardId,
            final LaneRecord lane,
            final ControlOperationRequest request,
            final KeyPair keyPair) {
        final int kind =
                switch (request.kind()) {
                    case PAUSE_DESTINATION_LANE -> 8;
                    case RESUME_DESTINATION_LANE -> 9;
                    case BREAK_ORDERING_DOMAIN -> 10;
                    case CLOSE_DESTINATION_LANE -> 11;
                    default -> throw new AssertionError("fixture only registers Lane gate controls");
                };
        final byte[] operationId = Bytes.sha256(Bytes.u32be(kind));
        final ControlRef ref =
                new ControlRef(operationId, PreparedControlOperation.requestHash(request.kind(), request), 0);
        final AuthorIdentity author = AuthorIdentity.control(
                Bytes.sha256(Bytes.utf8("registered-control-actor")),
                Bytes.sha256(Bytes.utf8("registered-control-roles")),
                Bytes.sha256(Bytes.utf8("registered-control-scope")));
        final CloseLaneRequest close = request.branch() instanceof CloseLaneRequest branch ? branch : null;
        final byte[] body = applyShardControlBody(
                shardId, ref, kind, lane.laneId(), lane.laneIncarnation(), lane.laneControlVersion(), close);
        final SystemMutation mutation = SystemMutation.signed(
                shardId,
                SystemMutationType.APPLY_SHARD_CONTROL,
                9_000,
                ref.logicalOperationIdentity(kind),
                body,
                author.canonicalBytes(),
                1,
                keyPair.getPrivate());
        final ControlTargetRef target = new ControlTargetRef(
                0,
                ControlTargetKind.LANE,
                new LaneControlTarget(lane.laneId().bytes(), lane.laneIncarnation(), lane.laneControlVersion()),
                mutation.systemMutationId(),
                mutation.mutationHash());
        final PreparedControlOperation prepared = PreparedControlOperation.prepare(
                operationId,
                request.kind(),
                new ControlAuthor(
                        Bytes.sha256(Bytes.utf8("registered-control-author")),
                        Bytes.sha256(Bytes.utf8("registered-control-author-roles")),
                        Bytes.sha256(Bytes.utf8("registered-control-author-scope"))),
                request,
                List.of(target),
                1,
                9_000,
                1,
                keyPair.getPrivate());
        assertEquals(ControlTargetRegistrationAuthority.RegistrationResult.RECORDED, authority.register(prepared));
        return mutation;
    }

    private static void applyRegisteredLaneGate(
            final ShardStore store,
            final DelayShard shard,
            final SystemMutation mutation,
            final SourcePosition position,
            final KeyPair keyPair) {
        final SystemMutationResult result = shard.applySystemMutation(mutation, position, keyPair.getPublic());
        assertEquals(StableCode.OK, result.stableCode());
        assertEquals(ApplyStatus.APPLIED, result.applyStatus());
        assertArrayEquals(position.canonicalBytes(), result.appliedSourcePosition());
        assertEquals(result, shard.getSystemMutationResult(mutation.systemMutationId()));
        assertArrayEquals(
                mutation.systemMutationId(),
                store.getValue(ColumnFamily.DEDUPE, KeyCodec.dedupePosition(position.canonicalBytes()), 3)
                        .payload());
        assertEquals(position, shard.lastAppliedSourcePosition());
    }

    @Test
    void sourceOrderedLaneBreakAndCloseRequireOrderLossAcknowledgements() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("lane-break-close"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 7);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("source-ordered-break-close"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.DELIVERY_TIME_FIFO, Bytes.utf8("strict-lane-control")),
                9_000);
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final AuthorIdentity control = AuthorIdentity.control(
                Bytes.sha256(Bytes.utf8("break-close-actor")),
                Bytes.sha256(Bytes.utf8("break-close-roles")),
                Bytes.sha256(Bytes.utf8("break-close-scope")));
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, position(shardId, 0, 1_000)).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final LaneRecord beforeBreak = shard.getLane(lane);
            final ControlRef breakRef =
                    new ControlRef(Bytes.sha256(Bytes.utf8("break-op")), Bytes.sha256(Bytes.utf8("break-request")), 1);
            final byte[] breakBody = applyShardControlBody(
                    shardId, breakRef, 10, lane, beforeBreak.laneIncarnation(), beforeBreak.laneControlVersion());
            final SystemMutation breakMutation = SystemMutation.signed(
                    shardId,
                    SystemMutationType.APPLY_SHARD_CONTROL,
                    9_000,
                    breakRef.logicalOperationIdentity(10),
                    breakBody,
                    control.canonicalBytes(),
                    1,
                    keyPair.getPrivate());
            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(breakMutation, position(shardId, 1, 1_001), keyPair.getPublic())
                            .stableCode());
            assertEquals(AdmissionGate.ORDERING_BROKEN, shard.getLane(lane).admissionGate());
            assertEquals(0, shard.discoverReady(10_000, 10).size());

            final LaneRecord beforeClose = shard.getLane(lane);
            final ControlRef closeRef =
                    new ControlRef(Bytes.sha256(Bytes.utf8("close-op")), Bytes.sha256(Bytes.utf8("close-request")), 2);
            final byte[] closeBody = applyShardControlBody(
                    shardId, closeRef, 11, lane, beforeClose.laneIncarnation(), beforeClose.laneControlVersion());
            final SystemMutation closeMutation = SystemMutation.signed(
                    shardId,
                    SystemMutationType.APPLY_SHARD_CONTROL,
                    9_000,
                    closeRef.logicalOperationIdentity(11),
                    closeBody,
                    control.canonicalBytes(),
                    1,
                    keyPair.getPrivate());
            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(closeMutation, position(shardId, 2, 1_002), keyPair.getPublic())
                            .stableCode());
            assertEquals(AdmissionGate.CLOSED, shard.getLane(lane).admissionGate());
            assertEquals(0, shard.discoverReady(10_000, 10).size());
        }
    }

    private enum StrictLaneCloseScenario {
        DIRECT_CLOSE,
        BREAK_THEN_CLOSE,
        EMPTY_WITHOUT_ACKNOWLEDGEMENTS
    }

    @ParameterizedTest
    @EnumSource(StrictLaneCloseScenario.class)
    void registeredTypedStrictLaneBreakAndCloseAreDurable(final StrictLaneCloseScenario scenario) throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("typed-strict-close"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 68);
        final ProfileRef destination =
                new ProfileRef(Bytes.utf8("destination"), 1, bytes(32, 1), ProfileKind.DESTINATION);
        final ProfileRef capability =
                new ProfileRef(Bytes.utf8("capability"), 1, bytes(32, 2), ProfileKind.DELIVERY_CAPABILITY);
        final byte[] tuple = ProtocolTestFixtures.canonicalKafkaLaneTuple(destination, capability);
        final DestinationLaneId lane = DestinationLaneId.derive(tuple);
        final CanonicalScheduleIntent intent = CanonicalScheduleIntent.create(
                destination,
                new RetryPolicyRef(Bytes.utf8("retry"), 1, bytes(32, 3)),
                2_000,
                5_000,
                DeliveryMode.MANAGED,
                OrderingMode.DELIVERY_TIME_FIFO,
                Bytes.utf8("typed-strict"),
                Bytes.utf8("close-me"),
                null,
                com.nereusstream.delay.protocol.AdapterMetadata.kafka(
                        new com.nereusstream.delay.protocol.KafkaMetadata(null, List.of())),
                null,
                null);
        final PreparedCommand schedule = PreparedCommand.schedule(shardId, intent, 9_000);
        final KeyPair keyPair = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        final InMemoryControlTargetRegistrationAuthority authority = new InMemoryControlTargetRegistrationAuthority();
        final AcknowledgementSet acknowledgements = AcknowledgementSet.decode(acknowledgementSet());
        final ControlReason reason = new ControlReason(ControlReasonKind.OPERATOR_REQUEST, null, null);
        final ClosePolicy policy = ClosePolicy._FREEZE_UNADMITTED_AND_PRESERVE_ADMITTED;
        final SystemMutation close;
        final KafkaSourcePosition closePosition;
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(
                    store,
                    DelayShardConfig.defaults(),
                    null,
                    null,
                    inlineLaneResolver(lane, tuple),
                    null,
                    null,
                    authority);
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, position(shardId, 0, 1_000)).stableCode());
            assertEquals(1, shard.quota().pendingMessages());
            if (scenario == StrictLaneCloseScenario.EMPTY_WITHOUT_ACKNOWLEDGEMENTS) {
                final PreparedCommand cancel = PreparedCommand.cancel(shardId, schedule.delayMessageId(), 0, 9_000);
                assertEquals(
                        StableCode.CANCELED,
                        shard.apply(cancel, position(shardId, 1, 1_001)).stableCode());
                assertEquals(0, shard.quota().pendingMessages());
                final ActiveLaneState current = shard.getActiveLaneState(lane);
                // An already BLOCKED Lane can be persisted by the old Close path, exposing the separate ACK guard.
                persistBlockedLane(store, current, LaneRuntimeBlockReason.CAPABILITY);
                final var unacknowledged = registerLaneGate(
                        authority,
                        shardId,
                        shard.getLane(lane),
                        ControlOperationRequest.closeDestinationLane(
                                new CloseLaneRequest(reason, policy, false, AcknowledgementSet.empty())),
                        keyPair);
                final KafkaSourcePosition rejectedAt = position(shardId, 2, 1_002);
                final var result = shard.applySystemMutation(unacknowledged, rejectedAt, keyPair.getPublic());
                assertEquals(StableCode.UNAUTHORIZED_SYSTEM_MUTATION, result.stableCode());
                assertEquals(ApplyStatus.REJECTED, result.applyStatus());
                assertEquals(result, shard.getSystemMutationResult(unacknowledged.systemMutationId()));
                assertArrayEquals(
                        unacknowledged.systemMutationId(),
                        store.getValue(ColumnFamily.DEDUPE, KeyCodec.dedupePosition(rejectedAt.canonicalBytes()), 3)
                                .payload());
                assertEquals(AdmissionGate.OPEN, shard.getActiveLaneState(lane).admissionGate());
                assertEquals(
                        current.laneControlVersion(),
                        shard.getActiveLaneState(lane).laneControlVersion());
                assertNull(shard.getLaneCloseCursor(lane));
                assertEquals(0, shard.quota().pendingMessages());
                return;
            }

            DelayShardTestSupport.activateTypedLaneReadinessForTest(shard, lane);
            final ActiveLaneState ready = shard.getActiveLaneState(lane);
            assertNotNull(ready.readyCertificate());
            assertNotNull(ready.encodedReadyKey());
            assertNotNull(store.get(ColumnFamily.TIMELINE, ready.encodedReadyKey()));
            final MessageRecord pending = shard.getMessage(schedule.delayMessageId());
            final byte[] expiry = KeyCodec.timelineExpiry(5_000, lane, schedule.delayMessageId(), 0);
            assertNotNull(store.get(ColumnFamily.TIMELINE, expiry));
            long nextOffset = 1;
            if (scenario == StrictLaneCloseScenario.BREAK_THEN_CLOSE) {
                final var breakOrder = registerLaneGate(
                        authority,
                        shardId,
                        shard.getLane(lane),
                        ControlOperationRequest.breakOrdering(new BreakOrderingRequest(acknowledgements)),
                        keyPair);
                applyRegisteredLaneGate(store, shard, breakOrder, position(shardId, nextOffset++, 1_001), keyPair);
                final var broken = shard.getActiveLaneState(lane);
                assertClosedTypedGate(broken, AdmissionGate.ORDERING_BROKEN);
                assertEquals(ready.laneControlVersion() + 1, broken.laneControlVersion());
                assertNull(store.get(ColumnFamily.TIMELINE, ready.encodedReadyKey()));
                assertEquals(1, shard.quota().pendingMessages());
                assertNull(shard.getLaneCloseCursor(lane));
                assertArrayEquals(
                        pending.encode(),
                        shard.getMessage(schedule.delayMessageId()).encode());
                assertNotNull(store.get(ColumnFamily.TIMELINE, expiry));
            }

            final LaneRecord beforeClose = shard.getLane(lane);
            close = registerLaneGate(
                    authority,
                    shardId,
                    beforeClose,
                    ControlOperationRequest.closeDestinationLane(
                            new CloseLaneRequest(reason, policy, true, acknowledgements)),
                    keyPair);
            closePosition = position(shardId, nextOffset, 1_000 + nextOffset);
            applyRegisteredLaneGate(store, shard, close, closePosition, keyPair);
            final var closed = shard.getActiveLaneState(lane);
            assertClosedTypedGate(closed, AdmissionGate.CLOSED);
            assertEquals(beforeClose.laneControlVersion() + 1, closed.laneControlVersion());
            assertEquals(0, shard.quota().pendingMessages());
            assertTrue(store.scan(ColumnFamily.TIMELINE, new byte[] {3, 1}, new byte[] {3, 2}, 2)
                    .isEmpty());
            final var cursor = shard.getLaneCloseCursor(lane);
            assertNotNull(cursor);
            assertArrayEquals(closePosition.canonicalBytes(), cursor.closeSourcePosition());
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened =
                    new DelayShard(store, DelayShardConfig.defaults(), null, null, null, null, null, authority);
            assertClosedTypedGate(reopened.getActiveLaneState(lane), AdmissionGate.CLOSED);
            final var original = reopened.getSystemMutationResult(close.systemMutationId());
            assertEquals(StableCode.OK, original.stableCode());
            assertEquals(original, reopened.applySystemMutation(close, closePosition, keyPair.getPublic()));
            assertEquals(closePosition, reopened.lastAppliedSourcePosition());
            assertEquals(0, reopened.quota().pendingMessages());
            final LaneCloseMaterializer materializer = new LaneCloseMaterializer();
            assertEquals(1, materializer.runTurn(reopened, 1, 1).materializedMessages());
            assertEquals(
                    StableCode.LANE_CLOSED_BEFORE_ADMISSION,
                    reopened.getTerminalGeneration(schedule.delayMessageId(), 0).terminalCode());
            assertTrue(materializer.runTurn(reopened, 1, 1).complete());
            assertNull(reopened.getLaneCloseCursor(lane));
            assertEquals(0, reopened.quota().pendingMessages());
        }
    }

    private static void assertClosedTypedGate(final ActiveLaneState lane, final AdmissionGate expectedGate) {
        assertEquals(expectedGate, lane.admissionGate());
        assertEquals(RuntimeReadiness.RECOVERING_EVIDENCE, lane.runtimeReadiness());
        assertNull(lane.runtimeBlockReason());
        assertNull(lane.readyCertificate());
        assertNull(lane.encodedReadyKey());
    }

    @Test
    void closeTransfersUnadmittedQuotaAndResumesBoundedMaterializationCursor() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("lane-close-materialization"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 68);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("lane-close-materialization"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("close-me")),
                9_000);
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final AuthorIdentity control = AuthorIdentity.control(
                Bytes.sha256(Bytes.utf8("close-materialize-actor")),
                Bytes.sha256(Bytes.utf8("close-materialize-roles")),
                Bytes.sha256(Bytes.utf8("close-materialize-scope")));
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, position(shardId, 0, 1_000)).stableCode());
            assertEquals(1, shard.quota().pendingMessages());
            final LaneRecord beforeClose = shard.getLane(lane);
            final ControlRef closeRef = new ControlRef(
                    Bytes.sha256(Bytes.utf8("close-materialize-op")),
                    Bytes.sha256(Bytes.utf8("close-materialize-request")),
                    0);
            final byte[] closeBody = applyShardControlBody(
                    shardId, closeRef, 11, lane, beforeClose.laneIncarnation(), beforeClose.laneControlVersion());
            final SystemMutation closeMutation = SystemMutation.signed(
                    shardId,
                    SystemMutationType.APPLY_SHARD_CONTROL,
                    9_000,
                    closeRef.logicalOperationIdentity(11),
                    closeBody,
                    control.canonicalBytes(),
                    1,
                    keyPair.getPrivate());
            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(closeMutation, position(shardId, 1, 1_001), keyPair.getPublic())
                            .stableCode());
            assertEquals(0, shard.quota().pendingMessages());
            assertNotNull(shard.getLaneCloseCursor(lane));
            final List<DelayShard.LaneCloseMaterializationWork> discovered = shard.discoverLaneCloseMaterialization(1);
            assertEquals(1, discovered.size());
            assertEquals(lane, discovered.get(0).laneId());
            assertEquals(0, discovered.get(0).nextEligibleAtEpochMs());
            assertThrows(IllegalArgumentException.class, () -> shard.discoverLaneCloseMaterialization(0));

            final PreparedCommand cancel = PreparedCommand.cancel(shardId, schedule.delayMessageId(), 0, 9_000);
            assertEquals(
                    StableCode.ALREADY_DEAD_LETTERED,
                    shard.apply(cancel, position(shardId, 2, 1_002)).stableCode());

            final LaneCloseMaterializer materializer = new LaneCloseMaterializer();
            final LaneCloseMaterializer.TurnResult messageTurn = materializer.runTurn(shard, 1, 1);
            assertEquals(1, messageTurn.materializedMessages());
            assertFalse(messageTurn.complete());
            assertEquals(
                    MessageStatus.DEAD_LETTER,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertEquals(
                    StableCode.LANE_CLOSED_BEFORE_ADMISSION,
                    shard.getTerminalGeneration(schedule.delayMessageId(), 0).terminalCode());
            assertNotNull(shard.getLaneCloseCursor(lane));

            final LaneCloseMaterializer.TurnResult reservationTurn = materializer.runTurn(shard, 1, 1);
            assertEquals(0, reservationTurn.materializedReservations());
            assertTrue(reservationTurn.complete());
            assertNull(shard.getLaneCloseCursor(lane));
            assertTrue(shard.discoverLaneCloseMaterialization(1).isEmpty());
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    MessageStatus.DEAD_LETTER,
                    reopened.getMessage(schedule.delayMessageId()).status());
            assertEquals(
                    StableCode.LANE_CLOSED_BEFORE_ADMISSION,
                    reopened.getTerminalGeneration(schedule.delayMessageId(), 0).terminalCode());
            assertNull(reopened.getLaneCloseCursor(lane));
        }
    }

    @Test
    void closeAbandonsUncommittedReservationWithoutReleasingQuotaTwice() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("lane-close-reservation"));
        final DelayShardConfig shardConfig = new DelayShardConfig(10_000, 1, 20_000, 10, 100, 4, 3, 100, 10_000);
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 69);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("lane-close-reservation"));
        final LargeScheduleIntent intent = new LargeScheduleIntent(
                lane,
                2_000,
                5_000,
                OrderingMode.BEST_EFFORT,
                8,
                Bytes.sha256(Bytes.utf8("lane-close-reservation-payload")),
                4_000,
                9);
        final PreparedCommand prepare = PreparedCommand.prepareLarge(shardId, intent, 9_000);
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final PayloadProofTrustSet trustSet = new PayloadProofTrustSet(9, Map.of(2, keyPair.getPublic()));
        final byte[] reservationId = Bytes.sha256(
                Bytes.utf8("nereus-delay-reservation-id\0"),
                prepare.commandId().bytes(),
                prepare.delayMessageId().bytes(),
                prepare.commandHash());
        final AuthorIdentity control = AuthorIdentity.control(
                Bytes.sha256(Bytes.utf8("close-reservation-actor")),
                Bytes.sha256(Bytes.utf8("close-reservation-roles")),
                Bytes.sha256(Bytes.utf8("close-reservation-scope")));
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, shardConfig, trustSet);
            assertEquals(
                    StableCode.OK,
                    shard.apply(prepare, position(shardId, 0, 1_000)).stableCode());
            assertEquals(1, shard.quota().reservationMessages());
            final LaneRecord beforeClose = shard.getLane(lane);
            final ControlRef closeRef = new ControlRef(
                    Bytes.sha256(Bytes.utf8("close-reservation-op")),
                    Bytes.sha256(Bytes.utf8("close-reservation-request")),
                    0);
            final byte[] closeBody = applyShardControlBody(
                    shardId, closeRef, 11, lane, beforeClose.laneIncarnation(), beforeClose.laneControlVersion());
            final SystemMutation closeMutation = SystemMutation.signed(
                    shardId,
                    SystemMutationType.APPLY_SHARD_CONTROL,
                    9_000,
                    closeRef.logicalOperationIdentity(11),
                    closeBody,
                    control.canonicalBytes(),
                    1,
                    keyPair.getPrivate());
            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(closeMutation, position(shardId, 1, 1_001), keyPair.getPublic())
                            .stableCode());
            assertEquals(0, shard.quota().reservationMessages());
            assertEquals(
                    StableCode.PAYLOAD_RESERVATION_CLOSED,
                    shard.apply(
                                    PreparedCommand.commitLarge(
                                            shardId,
                                            prepare.delayMessageId(),
                                            PayloadCommitProof.signed(
                                                    9,
                                                    2,
                                                    shardId.routeIncarnation().bytes(),
                                                    shardId.partition(),
                                                    prepare.delayMessageId(),
                                                    reservationId,
                                                    Bytes.sha256(Bytes.utf8("close-reservation-profile")),
                                                    Bytes.utf8("bucket"),
                                                    Bytes.utf8("key"),
                                                    Bytes.utf8("initial"),
                                                    new byte[0],
                                                    intent.expectedPayloadLength(),
                                                    intent.payloadSha256(),
                                                    5_000,
                                                    keyPair.getPrivate()),
                                            9_000),
                                    position(shardId, 2, 1_002))
                            .stableCode());
            final DelayShard.LaneCloseMaterializationResult phase = shard.materializeClosedLane(lane, 1);
            assertFalse(phase.complete());
            assertEquals(
                    LaneCloseMaterializationCursor.Phase.RESERVATIONS,
                    shard.getLaneCloseCursor(lane).phase());
            assertEquals(0, shard.quota().reservationMessages());
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, shardConfig, trustSet);
            assertEquals(
                    LaneCloseMaterializationCursor.Phase.RESERVATIONS,
                    reopened.getLaneCloseCursor(lane).phase());
            final DelayShard.LaneCloseMaterializationResult done = reopened.materializeClosedLane(lane, 1);
            assertTrue(done.complete());
            assertEquals(
                    PayloadReservationStatus.ABANDONED,
                    reopened.getReservation(reservationId).status());
            assertEquals(0, reopened.quota().reservationMessages());
            assertNull(store.getValue(
                    ColumnFamily.TIMELINE,
                    KeyCodec.reservationExpiry(intent.reservationTtlMs() + 1_000, reservationId),
                    5));
            assertNull(reopened.getLaneCloseCursor(lane));
        }
    }

    @Test
    void sourceOrderedTrustSetControlsPersistMarkersAndCloseFirstSeenIssuance() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("trust-set-controls"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 18);
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final PayloadProofVerifierKey verifier =
                PayloadProofVerifierKey.fromPublicKey(7, keyPair.getPublic(), 0, 10_000);
        final PayloadProofTrustSetSemantic semantic = new PayloadProofTrustSetSemantic(4, List.of(verifier));
        final PayloadProofTrustSetControlCatalog catalog =
                reference -> reference.equals(semantic.ref()) ? semantic : null;
        final AuthorIdentity control = AuthorIdentity.control(
                Bytes.sha256(Bytes.utf8("trust-control-actor")),
                Bytes.sha256(Bytes.utf8("trust-control-roles")),
                Bytes.sha256(Bytes.utf8("trust-control-scope")));
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults(), null, null, null, catalog);
            final ControlRef activateRef = new ControlRef(
                    Bytes.sha256(Bytes.utf8("trust-activate-op")),
                    Bytes.sha256(Bytes.utf8("trust-activate-request")),
                    1);
            final byte[] activateBody = trustSetControlBody(
                    shardId,
                    activateRef,
                    12,
                    semantic.ref(),
                    new PayloadProofTrustSetActivatePayload(semantic.ref()).canonicalBytes());
            final SystemMutation activate = SystemMutation.signed(
                    shardId,
                    SystemMutationType.APPLY_SHARD_CONTROL,
                    9_000,
                    activateRef.logicalOperationIdentity(12),
                    activateBody,
                    control.canonicalBytes(),
                    1,
                    keyPair.getPrivate());
            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(activate, position(shardId, 1, 1_001), keyPair.getPublic())
                            .stableCode());
            assertTrue(
                    shard.payloadProofTrustSetControlState().activatedAt(semantic.ref(), position(shardId, 1, 1_001)));
            assertTrue(shard.payloadProofTrustSetControlState()
                    .firstSeenIssuanceOpen(semantic.ref(), 7, position(shardId, 1, 1_001)));

            final ControlRef closeRef = new ControlRef(
                    Bytes.sha256(Bytes.utf8("trust-close-op")), Bytes.sha256(Bytes.utf8("trust-close-request")), 2);
            final PayloadProofIssuanceClosePayload closePayload = new PayloadProofIssuanceClosePayload(
                    semantic.ref(),
                    7,
                    new ControlReason(ControlReasonKind.INCIDENT, Bytes.sha256(Bytes.utf8("incident")), null));
            final byte[] closeBody =
                    trustSetControlBody(shardId, closeRef, 13, semantic.ref(), closePayload.canonicalBytes());
            final SystemMutation close = SystemMutation.signed(
                    shardId,
                    SystemMutationType.APPLY_SHARD_CONTROL,
                    9_000,
                    closeRef.logicalOperationIdentity(13),
                    closeBody,
                    control.canonicalBytes(),
                    1,
                    keyPair.getPrivate());
            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(close, position(shardId, 2, 1_002), keyPair.getPublic())
                            .stableCode());
            assertFalse(shard.payloadProofTrustSetControlState()
                    .firstSeenIssuanceOpen(semantic.ref(), 7, position(shardId, 3, 1_003)));
            assertTrue(shard.payloadProofTrustSetControlState()
                    .historicalVerificationAllowed(semantic.ref(), 7, position(shardId, 3, 1_003)));
            assertNotNull(store.getValue(ColumnFamily.META, KeyCodec.metaFixed(12), 9));
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, DelayShardConfig.defaults(), null, null, null, catalog);
            assertFalse(reopened.payloadProofTrustSetControlState()
                    .firstSeenIssuanceOpen(semantic.ref(), 7, position(shardId, 3, 1_003)));
            assertTrue(reopened.payloadProofTrustSetControlState()
                    .historicalVerificationAllowed(semantic.ref(), 7, position(shardId, 3, 1_003)));
        }
    }

    @Test
    void laneRetirementAtomicallyReplacesActiveValueWithTerminalGuard() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("lane-terminal-guard"));
        final DelayShardConfig shardConfig = new DelayShardConfig(10_000, 1, 20_000, 10, 100, 1, 1, 1_000, 10_000);
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 8);
        final KafkaSourcePosition source = position(shardId, 0, 1_000);
        final ProfileRef destination = new ProfileRef(bytes(4, 1), 1, bytes(32, 2), ProfileKind.DESTINATION);
        final ProfileRef capability = new ProfileRef(bytes(4, 3), 1, bytes(32, 4), ProfileKind.DELIVERY_CAPABILITY);
        final byte[] tuple = ProtocolTestFixtures.canonicalKafkaLaneTuple(destination, capability);
        final DestinationLaneId lane = DestinationLaneId.derive(tuple);
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("terminal-lane")),
                9_000);
        final byte[] retirementId = bytes(32, 6);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, shardConfig);
            assertEquals(StableCode.SCHEDULED, shard.apply(schedule, source).stableCode());
            assertEquals(1, shard.quota().laneCount());
            // Complete the local cancellation accounting before simulating the
            // floor-protected GC phase. The lane slot remains charged until
            // the terminal guard replaces the active Lane value.
            final PreparedCommand cancel = PreparedCommand.cancel(shardId, schedule.delayMessageId(), 0, 9_000);
            assertEquals(
                    StableCode.CANCELED,
                    shard.apply(cancel, position(shardId, 1, 1_001)).stableCode());
            // Simulate the floor-protected GC phase: no current message or
            // timeline work remains, but the lane metadata is retained.
            store.write(batch -> {
                batch.delete(ColumnFamily.ID, KeyCodec.idMessage(schedule.delayMessageId()));
                batch.delete(
                        ColumnFamily.TIMELINE,
                        KeyCodec.timelineDue(lane, 2_000, source.sourceOrderToken(), schedule.delayMessageId(), 0));
                batch.delete(ColumnFamily.TIMELINE, KeyCodec.timelineExpiry(5_000, lane, schedule.delayMessageId(), 0));
            });
            final LaneRecord closed = shard.updateLaneGate(lane, 1, AdmissionGate.CLOSED);
            final LaneTerminalGuard guard = new LaneTerminalGuard(
                    closed.laneIncarnation(),
                    closed.laneControlVersion(),
                    source,
                    destination,
                    capability,
                    tuple,
                    retirementId,
                    1);
            final LaneRetirementProgress progress = new LaneRetirementProgress(retirementId, 1, source);
            final KafkaSourcePosition conflictingSource = new KafkaSourcePosition(
                    shardId,
                    "cluster-a",
                    UUID.nameUUIDFromBytes(Bytes.utf8("topic")),
                    source.offset() + 2,
                    7,
                    source.brokerLogAppendTimeEpochMs() + 1);
            final LaneTerminalGuard conflictingGuard = new LaneTerminalGuard(
                    closed.laneIncarnation(),
                    closed.laneControlVersion(),
                    conflictingSource,
                    destination,
                    capability,
                    tuple,
                    retirementId,
                    1);
            final LaneRetirementProgress conflictingProgress =
                    new LaneRetirementProgress(retirementId, 1, conflictingSource);
            assertThrows(
                    IllegalStateException.class,
                    () -> shard.retireLaneWithTerminalGuard(
                            lane, closed.laneControlVersion(), conflictingProgress, conflictingGuard));
            assertEquals(guard, shard.retireLaneWithTerminalGuard(lane, closed.laneControlVersion(), progress, guard));
            assertEquals(AdmissionGate.RETIRED, shard.getLane(lane).admissionGate());
            assertEquals(guard, shard.getLaneTerminalGuard(lane));
            assertEquals(0, shard.quota().laneCount());
            assertThrows(
                    IllegalStateException.class,
                    () -> shard.updateLaneGate(lane, closed.laneControlVersion(), AdmissionGate.OPEN));
        }

        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, shardConfig);
            assertNotNull(reopened.getLaneTerminalGuard(lane));
            assertEquals(0, reopened.quota().laneCount());
            final PreparedCommand replacement = PreparedCommand.schedule(
                    shardId,
                    new com.nereusstream.delay.protocol.ScheduleIntent(
                            lane, 2_100, 5_100, OrderingMode.BEST_EFFORT, Bytes.utf8("must-not-reopen")),
                    9_000);
            assertEquals(
                    StableCode.LANE_TERMINALLY_CLOSED,
                    reopened.apply(replacement, position(shardId, 2, 1_002)).stableCode());
            final DestinationLaneId replacementLane = DestinationLaneId.derive(Bytes.utf8("replacement-lane"));
            final PreparedCommand replacementSchedule = PreparedCommand.schedule(
                    shardId,
                    new com.nereusstream.delay.protocol.ScheduleIntent(
                            replacementLane, 2_100, 5_100, OrderingMode.BEST_EFFORT, Bytes.utf8("replacement")),
                    9_000);
            assertEquals(
                    StableCode.SCHEDULED,
                    reopened.apply(replacementSchedule, position(shardId, 3, 1_003))
                            .stableCode());
            assertEquals(1, reopened.quota().laneCount());

            final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
            final KeyPair keyPair = generator.generateKeyPair();
            final AuthorIdentity control = AuthorIdentity.control(
                    Bytes.sha256(Bytes.utf8("terminal-resume-actor")),
                    Bytes.sha256(Bytes.utf8("terminal-resume-roles")),
                    Bytes.sha256(Bytes.utf8("terminal-resume-scope")));
            final LaneRecord terminalLane = reopened.getLane(lane);
            final ControlRef resumeRef = new ControlRef(
                    Bytes.sha256(Bytes.utf8("terminal-resume-op")),
                    Bytes.sha256(Bytes.utf8("terminal-resume-request")),
                    4);
            final byte[] resumeBody = applyShardControlBody(
                    shardId, resumeRef, 9, lane, terminalLane.laneIncarnation(), terminalLane.laneControlVersion());
            final SystemMutation resume = SystemMutation.signed(
                    shardId,
                    SystemMutationType.APPLY_SHARD_CONTROL,
                    9_000,
                    resumeRef.logicalOperationIdentity(9),
                    resumeBody,
                    control.canonicalBytes(),
                    1,
                    keyPair.getPrivate());
            assertEquals(
                    StableCode.LANE_TERMINALLY_CLOSED,
                    reopened.applySystemMutation(resume, position(shardId, 4, 1_004), keyPair.getPublic())
                            .stableCode());
        }
    }

    @Test
    void laneRetirementRejectsInflightKeyValueMismatchBeforeRetiring() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("lane-retirement-inflight-mismatch"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 74);
        final KafkaSourcePosition source = position(shardId, 0, 1_000);
        final ProfileRef destination = new ProfileRef(bytes(4, 1), 1, bytes(32, 2), ProfileKind.DESTINATION);
        final ProfileRef capability = new ProfileRef(bytes(4, 3), 1, bytes(32, 4), ProfileKind.DELIVERY_CAPABILITY);
        final byte[] tuple = ProtocolTestFixtures.canonicalKafkaLaneTuple(destination, capability);
        final DestinationLaneId lane = DestinationLaneId.derive(tuple);
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("lane-retirement-inflight-mismatch")),
                9_000);
        final byte[] retirementId = bytes(32, 6);
        final byte[] valueAttemptId = Bytes.sha256(Bytes.utf8("lane-retirement-value-attempt"));
        final byte[] keyAttemptId = Bytes.sha256(Bytes.utf8("lane-retirement-key-attempt"));
        final PublishAttemptLedger misplaced = PublishAttemptLedger.publishing(
                schedule.delayMessageId(),
                0,
                valueAttemptId,
                Bytes.sha256(Bytes.utf8("lane-retirement-claim")),
                1,
                1,
                lane,
                new byte[16],
                Bytes.sha256(Bytes.utf8("lane-retirement-owner")),
                new byte[16],
                Bytes.sha256(Bytes.utf8("lane-retirement-prepared")),
                Bytes.utf8("lane-retirement-admission"),
                source.canonicalBytes());
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(StableCode.SCHEDULED, shard.apply(schedule, source).stableCode());
            store.write(batch -> {
                batch.delete(ColumnFamily.ID, KeyCodec.idMessage(schedule.delayMessageId()));
                batch.delete(
                        ColumnFamily.TIMELINE,
                        KeyCodec.timelineDue(lane, 2_000, source.sourceOrderToken(), schedule.delayMessageId(), 0));
                batch.delete(ColumnFamily.TIMELINE, KeyCodec.timelineExpiry(5_000, lane, schedule.delayMessageId(), 0));
                batch.putValue(
                        ColumnFamily.INFLIGHT,
                        PublishAttemptLedger.VALUE_TYPE,
                        KeyCodec.inflight((byte) 2, 1, keyAttemptId),
                        misplaced.encode());
            });
            final LaneRecord closed = shard.updateLaneGate(lane, 1, AdmissionGate.CLOSED);
            final LaneTerminalGuard guard = new LaneTerminalGuard(
                    closed.laneIncarnation(),
                    closed.laneControlVersion(),
                    source,
                    destination,
                    capability,
                    tuple,
                    retirementId,
                    1);
            final LaneRetirementProgress progress = new LaneRetirementProgress(retirementId, 1, source);

            final IllegalStateException exception = assertThrows(
                    IllegalStateException.class,
                    () -> shard.retireLaneWithTerminalGuard(lane, closed.laneControlVersion(), progress, guard));
            assertEquals("open publish attempt key/value mismatch", exception.getMessage());
        }
    }

    @Test
    void largePayloadCommitCannotResurrectTerminalLaneGuard() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("terminal-commit-reservation"));
        final DelayShardConfig shardConfig = new DelayShardConfig(10_000, 1, 20_000, 10, 100, 4, 3, 100, 10_000);
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 75);
        final KafkaSourcePosition source = position(shardId, 0, 1_000);
        final ProfileRef destination = new ProfileRef(bytes(4, 1), 1, bytes(32, 2), ProfileKind.DESTINATION);
        final ProfileRef capability = new ProfileRef(bytes(4, 3), 1, bytes(32, 4), ProfileKind.DELIVERY_CAPABILITY);
        final byte[] tuple = ProtocolTestFixtures.canonicalKafkaLaneTuple(destination, capability);
        final DestinationLaneId lane = DestinationLaneId.derive(tuple);
        final LargeScheduleIntent intent = new LargeScheduleIntent(
                lane,
                2_000,
                5_000,
                OrderingMode.BEST_EFFORT,
                8,
                Bytes.sha256(Bytes.utf8("terminal-commit-payload")),
                4_000,
                9);
        final PreparedCommand prepare = PreparedCommand.prepareLarge(shardId, intent, 9_000);
        final byte[] reservationId = Bytes.sha256(
                Bytes.utf8("nereus-delay-reservation-id\0"),
                prepare.commandId().bytes(),
                prepare.delayMessageId().bytes(),
                prepare.commandHash());
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final PayloadProofTrustSet trustSet = new PayloadProofTrustSet(9, Map.of(2, keyPair.getPublic()));
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, shardConfig, trustSet);
            assertEquals(StableCode.OK, shard.apply(prepare, source).stableCode());
            final LaneRecord closed = shard.updateLaneGate(lane, 1, AdmissionGate.CLOSED);
            final LaneTerminalGuard guard = new LaneTerminalGuard(
                    closed.laneIncarnation(),
                    closed.laneControlVersion(),
                    source,
                    destination,
                    capability,
                    tuple,
                    bytes(32, 6),
                    1);
            final LaneRetirementProgress progress = new LaneRetirementProgress(bytes(32, 6), 1, source);
            assertThrows(
                    IllegalStateException.class,
                    () -> shard.retireLaneWithTerminalGuard(lane, closed.laneControlVersion(), progress, guard));

            // Simulate the externally proven terminal replacement so this
            // branch is exercised independently of the local retirement scan.
            store.write(batch -> batch.putValue(
                    ColumnFamily.META,
                    2,
                    KeyCodec.metaLane(lane),
                    LaneRecordEnvelope.terminal(guard).canonicalBytes()));
            final PayloadCommitProof proof = PayloadCommitProof.signed(
                    9,
                    2,
                    shardId.routeIncarnation().bytes(),
                    shardId.partition(),
                    prepare.delayMessageId(),
                    reservationId,
                    Bytes.sha256(Bytes.utf8("terminal-commit-profile")),
                    Bytes.utf8("bucket"),
                    Bytes.utf8("terminal-commit-key"),
                    Bytes.utf8("initial"),
                    new byte[0],
                    intent.expectedPayloadLength(),
                    intent.payloadSha256(),
                    5_000,
                    keyPair.getPrivate());
            final PreparedCommand commit = PreparedCommand.commitLarge(shardId, prepare.delayMessageId(), proof, 9_000);
            assertEquals(
                    StableCode.LANE_TERMINALLY_CLOSED,
                    shard.apply(commit, position(shardId, 1, 1_001)).stableCode());
            assertNull(shard.getMessage(prepare.delayMessageId()));
            assertEquals(guard, shard.getLaneTerminalGuard(lane));
            assertEquals(
                    PayloadReservationStatus.RESERVED,
                    shard.getReservation(reservationId).status());
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            assertThrows(IllegalStateException.class, () -> new DelayShard(store, shardConfig, trustSet));
        }
    }

    @Test
    void hardQuotaRejectsNewScheduleAndReleasesOnCancel() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("quota"));
        final DelayShardConfig shardConfig = new DelayShardConfig(10_000, 1, 20_000, 1, 3, 1, 1, 1_000, 10_000);
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 3);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("quota-lane"));
        final PreparedCommand first = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("abc")),
                9_000);
        final PreparedCommand second = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_100, 5_100, OrderingMode.BEST_EFFORT, Bytes.utf8("d")),
                9_000);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, shardConfig);
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(first, position(shardId, 0, 1_000)).stableCode());
            assertEquals(1, shard.quota().pendingMessages());
            assertEquals(3, shard.quota().pendingBytes());
            assertEquals(
                    StableCode.HARD_QUOTA_EXCEEDED,
                    shard.apply(second, position(shardId, 1, 1_001)).stableCode());
            final PreparedCommand cancel = PreparedCommand.cancel(shardId, first.delayMessageId(), 0, 9_000);
            assertEquals(
                    StableCode.CANCELED,
                    shard.apply(cancel, position(shardId, 2, 1_002)).stableCode());
            assertEquals(0, shard.quota().pendingMessages());
            assertEquals(0, shard.quota().pendingBytes());
            final PreparedCommand retry = PreparedCommand.schedule(
                    shardId,
                    new com.nereusstream.delay.protocol.ScheduleIntent(
                            lane, 2_100, 5_100, OrderingMode.BEST_EFFORT, Bytes.utf8("d")),
                    9_000);
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(retry, position(shardId, 3, 1_003)).stableCode());
        }
    }

    @Test
    void largePayloadPrepareCommitUsesReservationQuotaAndObjectReference() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("large"));
        final DelayShardConfig shardConfig = new DelayShardConfig(10_000, 1, 20_000, 10, 100, 4, 3, 100, 10_000);
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 4);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("large-lane"));
        final LargeScheduleIntent intent = new LargeScheduleIntent(
                lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, 8, Bytes.sha256(Bytes.utf8("large")), 4_000, 9);
        final PreparedCommand prepare = PreparedCommand.prepareLarge(shardId, intent, 9_000);
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final PayloadProofTrustSet trustSet = new PayloadProofTrustSet(9, Map.of(2, keyPair.getPublic()));
        final KafkaSourcePosition preparePosition = position(shardId, 0, 1_000);
        final byte[] reservationId = Bytes.sha256(
                Bytes.utf8("nereus-delay-reservation-id\0"),
                prepare.commandId().bytes(),
                prepare.delayMessageId().bytes(),
                prepare.commandHash());
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, shardConfig, trustSet);
            assertEquals(StableCode.OK, shard.apply(prepare, preparePosition).stableCode());
            assertEquals(
                    PayloadReservationStatus.RESERVED,
                    shard.getReservation(reservationId).status());
            assertEquals(1, shard.quota().reservationMessages());
            assertEquals(8, shard.quota().reservationBytes());

            final PreparedCommand abandonedPrepare = PreparedCommand.prepareLarge(shardId, intent, 9_000);
            assertEquals(
                    StableCode.OK,
                    shard.apply(abandonedPrepare, position(shardId, 1, 1_001)).stableCode());
            final PreparedCommand abandon =
                    PreparedCommand.cancel(shardId, abandonedPrepare.delayMessageId(), 0, 9_000);
            assertEquals(
                    StableCode.PAYLOAD_RESERVATION_ABANDONED,
                    shard.apply(abandon, position(shardId, 2, 1_002)).stableCode());
            assertEquals(1, shard.quota().reservationMessages());

            final ProfileRef profile = new ProfileRef(
                    Bytes.utf8("object-store"), 1, Bytes.sha256(Bytes.utf8("profile")), ProfileKind.OBJECT_STORE);
            final CanonicalPayloadCommitProof proof = CanonicalPayloadCommitProof.signed(
                    reservationId,
                    Bytes.sha256(Bytes.utf8("tenant-scope")),
                    shardId.routeIncarnation().bytes(),
                    shardId.partition(),
                    prepare.delayMessageId(),
                    profile,
                    9,
                    2,
                    Bytes.utf8("bucket"),
                    Bytes.utf8("key"),
                    Bytes.utf8("initial"),
                    new byte[0],
                    intent.expectedPayloadLength(),
                    intent.payloadSha256(),
                    5_000,
                    keyPair.getPrivate());
            final PreparedCommand commit =
                    PreparedCommand.commitLarge(shardId, prepare.delayMessageId(), reservationId, proof, 9_000);
            final KafkaSourcePosition commitPosition = position(shardId, 3, 1_003);
            assertEquals(
                    StableCode.SCHEDULED, shard.apply(commit, commitPosition).stableCode());
            final MessageRecord message = shard.getMessage(prepare.delayMessageId());
            assertNotNull(message.payloadReference());
            assertEquals(8, message.payloadLength());
            final PayloadReservation committed = shard.getReservation(reservationId);
            assertEquals(PayloadReservationStatus.COMMITTED, committed.status());
            assertArrayEquals(commitPosition.canonicalBytes(), committed.sourcePosition());
            assertEquals(1, shard.quota().pendingMessages());
            assertEquals(0, shard.quota().reservationMessages());
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, shardConfig, trustSet);
            assertEquals(8, reopened.getMessage(prepare.delayMessageId()).payloadLength());
            assertEquals(0, reopened.quota().reservationMessages());
        }
    }

    @Test
    void reservationLookupRejectsKeyValueIdentityMismatch() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("reservation-key-mismatch"));
        final DelayShardConfig shardConfig = new DelayShardConfig(10_000, 1, 20_000, 10, 100, 4, 3, 100, 10_000);
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 61);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("reservation-key-mismatch-lane"));
        final LargeScheduleIntent intent = new LargeScheduleIntent(
                lane,
                2_000,
                5_000,
                OrderingMode.BEST_EFFORT,
                8,
                Bytes.sha256(Bytes.utf8("reservation-key-mismatch-payload")),
                4_000,
                9);
        final PreparedCommand prepare = PreparedCommand.prepareLarge(shardId, intent, 9_000);
        final byte[] reservationId = Bytes.sha256(
                Bytes.utf8("nereus-delay-reservation-id\0"),
                prepare.commandId().bytes(),
                prepare.delayMessageId().bytes(),
                prepare.commandHash());
        final byte[] misplacedId = Bytes.sha256(Bytes.utf8("misplaced-reservation-key"));
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, shardConfig);
            assertEquals(
                    StableCode.OK,
                    shard.apply(prepare, position(shardId, 0, 1_000)).stableCode());
            final PayloadReservation reservation = shard.getReservation(reservationId);
            store.write(batch -> {
                batch.delete(ColumnFamily.ID, KeyCodec.idReservation(reservationId));
                batch.putValue(ColumnFamily.ID, 2, KeyCodec.idReservation(misplacedId), reservation.encode());
            });

            assertThrows(IllegalStateException.class, () -> shard.getReservation(misplacedId));
            final PreparedCommand cancel = PreparedCommand.cancel(shardId, prepare.delayMessageId(), 0, 9_000);
            assertThrows(IllegalStateException.class, () -> shard.apply(cancel, position(shardId, 1, 1_001)));
        }
    }

    @Test
    void cancelRejectsMultipleReservationsForOneMessage() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("duplicate-reservations"));
        final DelayShardConfig shardConfig = new DelayShardConfig(10_000, 1, 20_000, 10, 100, 4, 3, 100, 10_000);
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 62);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("duplicate-reservations-lane"));
        final LargeScheduleIntent intent = new LargeScheduleIntent(
                lane,
                2_000,
                5_000,
                OrderingMode.BEST_EFFORT,
                8,
                Bytes.sha256(Bytes.utf8("duplicate-reservations-payload")),
                4_000,
                9);
        final PreparedCommand prepare = PreparedCommand.prepareLarge(shardId, intent, 9_000);
        final byte[] reservationId = Bytes.sha256(
                Bytes.utf8("nereus-delay-reservation-id\0"),
                prepare.commandId().bytes(),
                prepare.delayMessageId().bytes(),
                prepare.commandHash());
        final byte[] duplicateId = Bytes.sha256(Bytes.utf8("duplicate-reservation-id"));
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, shardConfig);
            assertEquals(
                    StableCode.OK,
                    shard.apply(prepare, position(shardId, 0, 1_000)).stableCode());
            final PayloadReservation reservation = shard.getReservation(reservationId);
            final PayloadReservation duplicate = new PayloadReservation(
                    shardId,
                    duplicateId,
                    reservation.commandId(),
                    reservation.delayMessageId(),
                    reservation.commandHash(),
                    reservation.intent(),
                    reservation.reservationExpiryEpochMs(),
                    PayloadReservationStatus.RESERVED,
                    reservation.stateVersion(),
                    reservation.sourcePosition(),
                    null);
            store.write(batch ->
                    batch.putValue(ColumnFamily.ID, 2, KeyCodec.idReservation(duplicateId), duplicate.encode()));

            final PreparedCommand cancel = PreparedCommand.cancel(shardId, prepare.delayMessageId(), 0, 9_000);
            assertThrows(IllegalStateException.class, () -> shard.apply(cancel, position(shardId, 1, 1_001)));
        }
    }

    @Test
    void reservationExpiryDiscoveryRejectsStaleIdProjection() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("stale-reservation-expiry"));
        final DelayShardConfig shardConfig = new DelayShardConfig(10_000, 1, 20_000, 10, 100, 4, 3, 100, 10_000);
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 63);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("stale-reservation-expiry-lane"));
        final LargeScheduleIntent intent = new LargeScheduleIntent(
                lane,
                2_000,
                5_000,
                OrderingMode.BEST_EFFORT,
                8,
                Bytes.sha256(Bytes.utf8("stale-reservation-expiry-payload")),
                4_000,
                9);
        final PreparedCommand prepare = PreparedCommand.prepareLarge(shardId, intent, 9_000);
        final byte[] reservationId = Bytes.sha256(
                Bytes.utf8("nereus-delay-reservation-id\0"),
                prepare.commandId().bytes(),
                prepare.delayMessageId().bytes(),
                prepare.commandHash());
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, shardConfig);
            assertEquals(
                    StableCode.OK,
                    shard.apply(prepare, position(shardId, 0, 1_000)).stableCode());
            final PayloadReservation reservation = shard.getReservation(reservationId);
            final PayloadReservation stale = new PayloadReservation(
                    shardId,
                    reservation.reservationId(),
                    reservation.commandId(),
                    reservation.delayMessageId(),
                    reservation.commandHash(),
                    reservation.intent(),
                    reservation.reservationExpiryEpochMs(),
                    PayloadReservationStatus.ABANDONED,
                    Math.addExact(reservation.stateVersion(), 1),
                    reservation.sourcePosition(),
                    null);
            store.write(
                    batch -> batch.putValue(ColumnFamily.ID, 2, KeyCodec.idReservation(reservationId), stale.encode()));

            assertThrows(IllegalStateException.class, () -> shard.discoverReservationExpiry(5_000, 10));
        }
    }

    @Test
    void timeFenceOverlaysReservedPayloadAndBoundedCursorMaterializesExpiry() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("reservation-fence"));
        final DelayShardConfig shardConfig = new DelayShardConfig(10_000, 1, 20_000, 10, 100, 4, 3, 100, 10_000);
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 8);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("reservation-fence-lane"));
        final LargeScheduleIntent intent = new LargeScheduleIntent(
                lane,
                2_000,
                5_000,
                OrderingMode.BEST_EFFORT,
                8,
                Bytes.sha256(Bytes.utf8("reservation-fence-payload")),
                4_000,
                9);
        final PreparedCommand prepare = PreparedCommand.prepareLarge(shardId, intent, 9_000);
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final PayloadProofTrustSet trustSet = new PayloadProofTrustSet(9, Map.of(2, keyPair.getPublic()));
        final byte[] reservationId = Bytes.sha256(
                Bytes.utf8("nereus-delay-reservation-id\0"),
                prepare.commandId().bytes(),
                prepare.delayMessageId().bytes(),
                prepare.commandHash());
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, shardConfig, trustSet);
            assertEquals(
                    StableCode.OK,
                    shard.apply(prepare, position(shardId, 0, 1_000)).stableCode());
            assertEquals(
                    PayloadReservationStatus.RESERVED,
                    shard.getReservation(reservationId).status());
            final ReservationQuerySnapshot reserved = shard.queryReservationSnapshot(reservationId);
            assertEquals(PayloadReservationStatus.RESERVED, reserved.status());
            assertEquals(PayloadAvailability.UPLOAD_PENDING, reserved.payloadAvailability());

            final TrustedUtcIntervalEvidence fenceProof = new TrustedUtcIntervalEvidence(
                    5_000,
                    5_000,
                    TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                    Bytes.utf8("reservation-fence-clock"),
                    1,
                    1,
                    1,
                    Bytes.sha256(Bytes.utf8("reservation-fence-proof")),
                    0,
                    null);
            final byte[] proofId = Bytes.sha256(
                    Bytes.utf8("nereus-delay-time-fence-proof\0"),
                    shardId.routeIncarnation().bytes(),
                    Bytes.u32be(shardId.partition()),
                    Bytes.i64be(5_000),
                    Bytes.u32be(1),
                    Bytes.lp32(fenceProof.canonicalBytes()));
            final AuthorIdentity fenceAuthor = AuthorIdentity.fence(Bytes.utf8("reservation-fence-writer"), 1);
            final SystemMutation fence = SystemMutation.signed(
                    shardId,
                    SystemMutationType.TIME_FENCE,
                    9_000,
                    proofId,
                    timeFenceBody(shardId, 5_000, 1, proofId, fenceProof.canonicalBytes()),
                    fenceAuthor.canonicalBytes(),
                    1,
                    keyPair.getPrivate());
            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(fence, position(shardId, 1, 1_001), keyPair.getPublic())
                            .stableCode());
            assertEquals(
                    PayloadReservationStatus.EXPIRED,
                    shard.getReservation(reservationId).status());
            assertEquals(
                    PayloadReservationStatus.EXPIRED,
                    shard.queryReservationSnapshot(reservationId).status());
            assertEquals(
                    PayloadAvailability.NOT_APPLICABLE,
                    shard.queryReservationSnapshot(reservationId).payloadAvailability());
            assertEquals(1, shard.quota().reservationMessages());
            assertEquals(1, shard.discoverReservationExpiry(5_000, 10).size());

            final PayloadCommitProof proof = PayloadCommitProof.signed(
                    9,
                    2,
                    shardId.routeIncarnation().bytes(),
                    shardId.partition(),
                    prepare.delayMessageId(),
                    reservationId,
                    Bytes.sha256(Bytes.utf8("reservation-fence-profile")),
                    Bytes.utf8("bucket"),
                    Bytes.utf8("reservation-fence-key"),
                    Bytes.utf8("initial"),
                    new byte[0],
                    intent.expectedPayloadLength(),
                    intent.payloadSha256(),
                    5_000,
                    keyPair.getPrivate());
            final PreparedCommand commit = PreparedCommand.commitLarge(shardId, prepare.delayMessageId(), proof, 9_000);
            assertEquals(
                    StableCode.RESERVATION_EXPIRED,
                    shard.apply(commit, position(shardId, 2, 1_002)).stableCode());

            final PayloadReservation materialized = shard.materializeReservationExpiry(reservationId);
            assertEquals(PayloadReservationStatus.EXPIRED, materialized.status());
            assertEquals(0, shard.quota().reservationMessages());
            assertNull(store.getValue(ColumnFamily.TIMELINE, KeyCodec.reservationExpiry(5_000, reservationId), 5));
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, shardConfig, trustSet);
            assertEquals(
                    PayloadReservationStatus.EXPIRED,
                    reopened.getReservation(reservationId).status());
            assertEquals(0, reopened.quota().reservationMessages());
        }
    }

    @Test
    void publishAdmissionAndUnknownOutcomeMoveOneAttemptAcrossInflightKeysAtomically() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("attempt-ledger"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 9);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("attempt-lane"));
        final PreparedCommand command = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("attempt")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 1_001);
        final KafkaSourcePosition outcomePosition = position(shardId, 2, 1_002);
        final byte[] attemptId = Bytes.sha256(Bytes.utf8("attempt-id"));
        final byte[] claimId = Bytes.sha256(Bytes.utf8("claim-id"));
        final byte[] ownerIdentity = Bytes.sha256(Bytes.utf8("owner"));
        final byte[] preparedHash = Bytes.sha256(Bytes.utf8("prepared-publish"));
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED, shard.apply(command, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final PublishAttemptLedger admission = PublishAttemptLedger.publishing(
                    command.delayMessageId(),
                    0,
                    attemptId,
                    claimId,
                    42,
                    1,
                    lane,
                    new byte[16],
                    ownerIdentity,
                    store.metadata().storeIncarnation(),
                    preparedHash,
                    Bytes.utf8("admission-body"),
                    admissionPosition.canonicalBytes());

            assertEquals(admission, shard.admitPublishAttempt(admission, admissionPosition));
            assertEquals(
                    MessageStatus.PUBLISHING,
                    shard.getMessage(command.delayMessageId()).status());
            assertEquals(
                    CurrentSendWorkKind.PUBLISHING,
                    shard.getMessage(command.delayMessageId()).runtimeIndex().currentWorkKind());
            assertEquals(
                    1,
                    shard.getMessage(command.delayMessageId())
                            .runtimeIndex()
                            .attemptObligations()
                            .size());
            assertNull(store.getValue(
                    ColumnFamily.TIMELINE,
                    KeyCodec.timelineDue(lane, 2_000, schedulePosition.sourceOrderToken(), command.delayMessageId(), 0),
                    1));
            assertNotNull(
                    store.getValue(ColumnFamily.INFLIGHT, admission.encodedKey(), PublishAttemptLedger.VALUE_TYPE));
            assertEquals(
                    admission.obligationRef(),
                    AttemptObligationRef.decode(admission.obligationRef().canonicalBytes()));
            assertEquals(admission, PublishAttemptLedger.decode(admission.encode()));

            final PublishAttemptLedger uncertain = shard.applyUnknownPublishOutcome(
                    attemptId, 42, Bytes.utf8("unknown-outcome"), Bytes.utf8("timeout-evidence"), outcomePosition);
            assertEquals(AttemptLedgerState.UNCERTAIN, uncertain.state());
            assertEquals(uncertain, PublishAttemptLedger.decode(uncertain.encode()));
            assertEquals(
                    AttemptLedgerState.UNCERTAIN,
                    shard.getPublishAttempt(attemptId, 42).state());
            assertEquals(uncertain, shard.findOpenPublishAttempt(attemptId));
            assertEquals(
                    MessageStatus.UNCERTAIN,
                    shard.getMessage(command.delayMessageId()).status());
            assertEquals(
                    GenerationAggregateState.UNCERTAIN,
                    shard.getMessage(command.delayMessageId()).runtimeIndex().aggregateState());
            assertEquals(
                    CurrentSendWorkKind.NONE,
                    shard.getMessage(command.delayMessageId()).runtimeIndex().currentWorkKind());
            assertEquals(
                    1,
                    shard.getMessage(command.delayMessageId())
                            .runtimeIndex()
                            .attemptObligations()
                            .size());
            assertNull(store.getValue(ColumnFamily.INFLIGHT, admission.encodedKey(), PublishAttemptLedger.VALUE_TYPE));
            assertNotNull(
                    store.getValue(ColumnFamily.INFLIGHT, uncertain.encodedKey(), PublishAttemptLedger.VALUE_TYPE));
            assertArrayEquals(outcomePosition.canonicalBytes(), uncertain.sourcePosition());
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    AttemptLedgerState.UNCERTAIN,
                    reopened.findOpenPublishAttempt(attemptId).state());
            assertEquals(outcomePosition, reopened.lastAppliedSourcePosition());
        }
    }

    @Test
    void unknownOutcomeFailsClosedWithoutRecreatingAMissingLaneProjection() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("unknown-outcome-missing-lane"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 92);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("unknown-missing-lane"));
        final PreparedCommand command = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("unknown-missing-lane")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 1_001);
        final KafkaSourcePosition outcomePosition = position(shardId, 2, 1_002);
        final byte[] attemptId = Bytes.sha256(Bytes.utf8("unknown-missing-lane-attempt"));
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED, shard.apply(command, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final PublishAttemptLedger admission = PublishAttemptLedger.publishing(
                    command.delayMessageId(),
                    0,
                    attemptId,
                    Bytes.sha256(Bytes.utf8("unknown-missing-lane-claim")),
                    42,
                    1,
                    lane,
                    shard.getLane(lane).laneIncarnation(),
                    Bytes.sha256(Bytes.utf8("unknown-missing-lane-owner")),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("unknown-missing-lane-prepared")),
                    Bytes.utf8("admission"),
                    admissionPosition.canonicalBytes());
            shard.admitPublishAttempt(admission, admissionPosition);

            store.write(batch -> batch.delete(ColumnFamily.META, KeyCodec.metaLane(lane)));

            final IllegalStateException failure = assertThrows(
                    IllegalStateException.class,
                    () -> shard.applyUnknownPublishOutcome(
                            attemptId,
                            42,
                            Bytes.utf8("unknown-outcome"),
                            Bytes.utf8("timeout-evidence"),
                            outcomePosition));
            assertEquals("unknown outcome references a missing Lane", failure.getMessage());
            assertNull(shard.getLane(lane));
            assertEquals(
                    MessageStatus.PUBLISHING,
                    shard.getMessage(command.delayMessageId()).status());
            assertEquals(
                    AttemptLedgerState.PUBLISHING,
                    shard.getPublishAttempt(attemptId, 42).state());
            assertEquals(admissionPosition, shard.lastAppliedSourcePosition());
        }
    }

    @Test
    void rescheduleFailsClosedWithoutRecreatingAMissingLaneProjection() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("reschedule-missing-lane"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 93);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("reschedule-missing-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("reschedule-missing-lane")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition reschedulePosition = position(shardId, 1, 1_001);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            store.write(batch -> batch.delete(ColumnFamily.META, KeyCodec.metaLane(lane)));

            final PreparedCommand reschedule =
                    PreparedCommand.reschedule(shardId, schedule.delayMessageId(), 0, 3_000, 6_000, 9_000);
            final IllegalStateException failure =
                    assertThrows(IllegalStateException.class, () -> shard.apply(reschedule, reschedulePosition));
            assertEquals("reschedule references a message on a missing Lane", failure.getMessage());
            assertNull(shard.getLane(lane));
            assertEquals(
                    MessageStatus.SCHEDULED,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertEquals(0, shard.getMessage(schedule.delayMessageId()).generation());
            assertEquals(schedulePosition, shard.lastAppliedSourcePosition());
        }
    }

    @Test
    void reservedPayloadCancelFailsClosedWithoutRecreatingAMissingLaneProjection() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("reservation-cancel-missing-lane"));
        final DelayShardConfig shardConfig = new DelayShardConfig(10_000, 1, 20_000, 10, 100, 4, 3, 100, 10_000);
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 94);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("reservation-cancel-missing-lane"));
        final LargeScheduleIntent intent = new LargeScheduleIntent(
                lane,
                2_000,
                5_000,
                OrderingMode.BEST_EFFORT,
                8,
                Bytes.sha256(Bytes.utf8("reservation-cancel-missing-lane")),
                4_000,
                9);
        final PreparedCommand prepare = PreparedCommand.prepareLarge(shardId, intent, 9_000);
        final KafkaSourcePosition preparePosition = position(shardId, 0, 1_000);
        final byte[] reservationId = Bytes.sha256(
                Bytes.utf8("nereus-delay-reservation-id\0"),
                prepare.commandId().bytes(),
                prepare.delayMessageId().bytes(),
                prepare.commandHash());
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, shardConfig);
            assertEquals(StableCode.OK, shard.apply(prepare, preparePosition).stableCode());
            store.write(batch -> batch.delete(ColumnFamily.META, KeyCodec.metaLane(lane)));

            final PreparedCommand cancel = PreparedCommand.cancel(shardId, prepare.delayMessageId(), 0, 9_000);
            final IllegalStateException failure =
                    assertThrows(IllegalStateException.class, () -> shard.apply(cancel, position(shardId, 1, 1_001)));
            assertEquals("cancel references a reservation on a missing Lane", failure.getMessage());
            assertNull(shard.getLane(lane));
            assertEquals(
                    PayloadReservationStatus.RESERVED,
                    shard.getReservation(reservationId).status());
            assertEquals(preparePosition, shard.lastAppliedSourcePosition());
        }
    }

    @Test
    void largePayloadCommitFailsClosedWithoutRecreatingAMissingLaneProjection() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("large-commit-missing-lane"));
        final DelayShardConfig shardConfig = new DelayShardConfig(10_000, 1, 20_000, 10, 100, 4, 3, 100, 10_000);
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 95);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("large-commit-missing-lane"));
        final LargeScheduleIntent intent = new LargeScheduleIntent(
                lane,
                2_000,
                5_000,
                OrderingMode.BEST_EFFORT,
                8,
                Bytes.sha256(Bytes.utf8("large-commit-missing-lane")),
                4_000,
                9);
        final PreparedCommand prepare = PreparedCommand.prepareLarge(shardId, intent, 9_000);
        final KafkaSourcePosition preparePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition commitPosition = position(shardId, 1, 1_001);
        final byte[] reservationId = Bytes.sha256(
                Bytes.utf8("nereus-delay-reservation-id\0"),
                prepare.commandId().bytes(),
                prepare.delayMessageId().bytes(),
                prepare.commandHash());
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, shardConfig);
            assertEquals(StableCode.OK, shard.apply(prepare, preparePosition).stableCode());
            store.write(batch -> batch.delete(ColumnFamily.META, KeyCodec.metaLane(lane)));

            final PayloadCommitProof proof = PayloadCommitProof.signed(
                    9,
                    2,
                    shardId.routeIncarnation().bytes(),
                    shardId.partition(),
                    prepare.delayMessageId(),
                    reservationId,
                    Bytes.sha256(Bytes.utf8("missing-lane-profile")),
                    Bytes.utf8("bucket"),
                    Bytes.utf8("key"),
                    Bytes.utf8("initial"),
                    new byte[0],
                    intent.expectedPayloadLength(),
                    intent.payloadSha256(),
                    5_000,
                    keyPair.getPrivate());
            final PreparedCommand commit = PreparedCommand.commitLarge(shardId, prepare.delayMessageId(), proof, 9_000);
            final IllegalStateException failure =
                    assertThrows(IllegalStateException.class, () -> shard.apply(commit, commitPosition));
            assertEquals("large payload commit references a reservation on a missing Lane", failure.getMessage());
            assertNull(shard.getLane(lane));
            assertEquals(
                    PayloadReservationStatus.RESERVED,
                    shard.getReservation(reservationId).status());
            assertNull(shard.getMessage(prepare.delayMessageId()));
            assertEquals(preparePosition, shard.lastAppliedSourcePosition());
        }
    }

    @Test
    void notPublishedOutcomeFailsClosedWithoutRecreatingAMissingLaneProjection() throws Exception {
        final ShardStoreConfig config =
                ShardStoreConfig.defaults(tempDir.resolve("not-published-outcome-missing-lane"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 96);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("not-published-missing-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("not-published-missing-lane")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 1_001);
        final KafkaSourcePosition outcomePosition = position(shardId, 2, 2_002);
        final byte[] attemptId = Bytes.sha256(Bytes.utf8("not-published-missing-lane-attempt"));
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final byte[] owner = AuthorIdentity.owner(
                        Bytes.utf8("deployment"),
                        Bytes.utf8("worker"),
                        42,
                        Bytes.sha256(Bytes.utf8("not-published-missing-lane-lease")))
                .canonicalBytes();
        final byte[] body =
                publishNotPublishedBody(shardId, attemptId, 1, StableCode.DESTINATION_DEFINITIVE_RETRIABLE, 2_002);
        final SystemMutation mutation = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_OUTCOME,
                9_000,
                publishOutcomeLogicalIdentity(body),
                body,
                owner,
                1,
                keyPair.getPrivate());
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final PublishAttemptLedger admission = PublishAttemptLedger.publishing(
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    Bytes.sha256(Bytes.utf8("not-published-missing-lane-claim")),
                    42,
                    1,
                    lane,
                    shard.getLane(lane).laneIncarnation(),
                    Bytes.sha256(Bytes.utf8("not-published-missing-lane-owner")),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("not-published-missing-lane-prepared")),
                    Bytes.utf8("admission"),
                    admissionPosition.canonicalBytes());
            shard.admitPublishAttempt(admission, admissionPosition);
            store.write(batch -> batch.delete(ColumnFamily.META, KeyCodec.metaLane(lane)));

            final IllegalStateException failure = assertThrows(
                    IllegalStateException.class,
                    () -> shard.applySystemMutation(mutation, outcomePosition, keyPair.getPublic()));
            assertEquals("publish outcome references a missing Lane", failure.getMessage());
            assertNull(shard.getLane(lane));
            assertEquals(
                    MessageStatus.PUBLISHING,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertEquals(
                    AttemptLedgerState.PUBLISHING,
                    shard.getPublishAttempt(attemptId, 42).state());
            assertEquals(admissionPosition, shard.lastAppliedSourcePosition());
        }
    }

    @Test
    void malformedCanonicalAdmissionLedgerDoesNotDowngradeToZeroCharge() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("malformed-canonical-admission"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 91);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("malformed-canonical-admission-lane"));
        final PreparedCommand command = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("malformed-canonical-admission")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 1_001);
        final byte[] attemptId = Bytes.sha256(Bytes.utf8("malformed-canonical-attempt"));
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED, shard.apply(command, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final PublishAttemptLedger malformed = PublishAttemptLedger.publishing(
                    command.delayMessageId(),
                    0,
                    attemptId,
                    Bytes.sha256(Bytes.utf8("malformed-canonical-claim")),
                    42,
                    1,
                    lane,
                    shard.getLane(lane).laneIncarnation(),
                    Bytes.sha256(Bytes.utf8("malformed-canonical-owner")),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("malformed-canonical-prepared")),
                    new byte[] {0x0a},
                    admissionPosition.canonicalBytes());

            final IllegalStateException failure = assertThrows(
                    IllegalStateException.class, () -> shard.admitPublishAttempt(malformed, admissionPosition));
            assertEquals("malformed canonical PUBLISH_ADMISSION body in attempt ledger", failure.getMessage());
            assertEquals(
                    MessageStatus.SCHEDULED,
                    shard.getMessage(command.delayMessageId()).status());
            assertNull(shard.findOpenPublishAttempt(attemptId));
        }
    }

    @Test
    void verifiedPublishSuccessClosesPublishingLedgerAndRetainsTerminalHistory() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("attempt-success"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 10);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("success-lane"));
        final PreparedCommand command = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("success")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 1_001);
        final KafkaSourcePosition outcomePosition = position(shardId, 2, 1_002);
        final byte[] attemptId = Bytes.sha256(Bytes.utf8("success-attempt"));
        final PublishAttemptLedger[] holder = new PublishAttemptLedger[1];
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED, shard.apply(command, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            holder[0] = PublishAttemptLedger.publishing(
                    command.delayMessageId(),
                    0,
                    attemptId,
                    Bytes.sha256(Bytes.utf8("success-claim")),
                    7,
                    1,
                    lane,
                    new byte[16],
                    Bytes.sha256(Bytes.utf8("success-owner")),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("success-prepared")),
                    Bytes.utf8("admission"),
                    admissionPosition.canonicalBytes());
            shard.admitPublishAttempt(holder[0], admissionPosition);
            assertEquals(
                    MessageStatus.PUBLISHED,
                    shard.applyPublishedPublishOutcome(attemptId, 7, outcomePosition)
                            .status());
            assertNull(shard.findOpenPublishAttempt(attemptId));
            assertEquals(
                    MessageStatus.PUBLISHED,
                    shard.getMessage(command.delayMessageId()).status());
            assertEquals(
                    MessageStatus.PUBLISHED,
                    shard.getTerminalGeneration(command.delayMessageId(), 0).status());
            assertEquals(0, shard.quota().pendingMessages());
        }
    }

    @Test
    void sourceOrderedExpireMutationAtomicallyClosesScheduledGenerationAndDedupes() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("system-expiry"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 12);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("expiry-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("expiry")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition wrongIdentityPosition = position(shardId, 1, 1_001);
        final KafkaSourcePosition expiryPosition = position(shardId, 2, 1_002);
        final KafkaSourcePosition duplicatePosition = position(shardId, 3, 1_003);
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final TrustedUtcIntervalEvidence proof = new TrustedUtcIntervalEvidence(
                5_000,
                5_000,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("clock"),
                1,
                1,
                1,
                Bytes.sha256(Bytes.utf8("expiry-proof")),
                0,
                null);
        final byte[] body = expiryBody(shardId, schedule.delayMessageId(), 0, 5_000, proof.canonicalBytes());
        final byte[] author = AuthorIdentity.owner(
                        Bytes.utf8("deployment"), Bytes.utf8("worker"), 1, Bytes.sha256(Bytes.utf8("lease")))
                .canonicalBytes();
        final SystemMutation mutation = SystemMutation.signed(
                shardId,
                SystemMutationType.EXPIRE_GENERATION,
                9_000,
                SystemMutation.computeExpiryLogicalIdentity(schedule.delayMessageId(), 0, 5_000),
                body,
                author,
                1,
                keyPair.getPrivate());
        final SystemMutation wrongIdentityMutation = SystemMutation.signed(
                shardId,
                SystemMutationType.EXPIRE_GENERATION,
                9_000,
                Bytes.sha256(Bytes.utf8("wrong-expiry-identity")),
                body,
                author,
                1,
                keyPair.getPrivate());
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            final SystemMutationResult unauthorized =
                    shard.applySystemMutation(wrongIdentityMutation, wrongIdentityPosition, keyPair.getPublic());
            assertEquals(ApplyStatus.REJECTED, unauthorized.applyStatus());
            assertEquals(StableCode.UNAUTHORIZED_SYSTEM_MUTATION, unauthorized.stableCode());
            assertEquals(
                    MessageStatus.SCHEDULED,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertEquals(1, shard.quota().pendingMessages());
            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(mutation, expiryPosition, keyPair.getPublic())
                            .stableCode());
            assertEquals(
                    MessageStatus.EXPIRED,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertEquals(
                    StableCode.ALREADY_EXPIRED,
                    shard.getTerminalGeneration(schedule.delayMessageId(), 0).terminalCode());
            assertEquals(0, shard.quota().pendingMessages());
            assertEquals(0, shard.discoverExpiry(10_000, 10).size());
            final SystemMutationResult duplicate =
                    shard.applySystemMutation(mutation, duplicatePosition, keyPair.getPublic());
            assertEquals(StableCode.OK, duplicate.stableCode());
            assertEquals(duplicate, shard.applySystemMutation(mutation, duplicatePosition, keyPair.getPublic()));
            assertEquals(duplicatePosition, shard.lastAppliedSourcePosition());
            assertArrayEquals(
                    expiryPosition.canonicalBytes(),
                    shard.getSystemMutationResult(mutation.systemMutationId()).appliedSourcePosition());
            assertThrows(
                    IllegalStateException.class,
                    () -> shard.applySystemMutation(mutation, position(shardId, 3, 1_004), keyPair.getPublic()));
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    MessageStatus.EXPIRED,
                    reopened.getMessage(schedule.delayMessageId()).status());
            assertEquals(
                    StableCode.OK,
                    reopened.getSystemMutationResult(mutation.systemMutationId())
                            .stableCode());
            assertEquals(
                    StableCode.OK,
                    reopened.applySystemMutation(mutation, duplicatePosition, keyPair.getPublic())
                            .stableCode());
            assertEquals(duplicatePosition, reopened.lastAppliedSourcePosition());
        }
    }

    @Test
    void systemMutationDuplicateOutsideRetryWindowKeepsFirstResultAndUsesPositionAuditOnly() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("system-mutation-window"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 14);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("system-mutation-window-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("system-mutation-window")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition firstPosition = position(shardId, 1, 1_001);
        final KafkaSourcePosition expiredDuplicatePosition = position(shardId, 2, 1_002);
        final TrustedUtcIntervalEvidence proof = new TrustedUtcIntervalEvidence(
                5_000,
                5_000,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("window-clock"),
                1,
                1,
                1,
                Bytes.sha256(Bytes.utf8("window-proof")),
                0,
                null);
        final long retryUntil = 1_001;
        final byte[] body =
                expiryBody(shardId, schedule.delayMessageId(), 0, 5_000, retryUntil, proof.canonicalBytes());
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final AuthorIdentity owner = AuthorIdentity.owner(
                Bytes.utf8("deployment"), Bytes.utf8("window-worker"), 1, Bytes.sha256(Bytes.utf8("window-lease")));
        final SystemMutation mutation = SystemMutation.signed(
                shardId,
                SystemMutationType.EXPIRE_GENERATION,
                retryUntil,
                SystemMutation.computeExpiryLogicalIdentity(schedule.delayMessageId(), 0, 5_000),
                body,
                owner.canonicalBytes(),
                1,
                keyPair.getPrivate());

        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(mutation, firstPosition, keyPair.getPublic())
                            .stableCode());
            assertEquals(
                    MessageStatus.EXPIRED,
                    shard.getMessage(schedule.delayMessageId()).status());

            final SystemMutationResult expired =
                    shard.applySystemMutation(mutation, expiredDuplicatePosition, keyPair.getPublic());
            assertEquals(ApplyStatus.REJECTED, expired.applyStatus());
            assertEquals(StableCode.SYSTEM_MUTATION_RETRY_WINDOW_EXPIRED, expired.stableCode());
            assertEquals(expired, shard.applySystemMutation(mutation, expiredDuplicatePosition, keyPair.getPublic()));
            final SystemMutationResult firstResult = shard.getSystemMutationResult(mutation.systemMutationId());
            assertEquals(StableCode.OK, firstResult.stableCode());
            assertArrayEquals(firstPosition.canonicalBytes(), firstResult.appliedSourcePosition());
            assertEquals(expiredDuplicatePosition, shard.lastAppliedSourcePosition());
        }
    }

    @Test
    void firstSeenSystemMutationAfterTimeFenceIsPositionLevelExpired() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("system-mutation-fenced-window"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 15);
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final int keyVersion = 1;
        final AuthorIdentity fence = AuthorIdentity.fence(Bytes.utf8("window-fence"), keyVersion);
        final TrustedUtcIntervalEvidence firstProof = new TrustedUtcIntervalEvidence(
                3_000,
                3_000,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("first-fence-clock"),
                1,
                1,
                1,
                Bytes.sha256(Bytes.utf8("first-fence-proof")),
                0,
                null);
        final long firstCloseThrough = 3_000;
        final byte[] firstProofId = Bytes.sha256(
                Bytes.utf8("nereus-delay-time-fence-proof\0"),
                shardId.routeIncarnation().bytes(),
                Bytes.u32be(shardId.partition()),
                Bytes.i64be(firstCloseThrough),
                Bytes.u32be(keyVersion),
                Bytes.lp32(firstProof.canonicalBytes()));
        final byte[] firstBody =
                timeFenceBody(shardId, firstCloseThrough, keyVersion, firstProofId, firstProof.canonicalBytes());
        final SystemMutation firstFence = SystemMutation.signed(
                shardId,
                SystemMutationType.TIME_FENCE,
                9_000,
                firstProofId,
                firstBody,
                fence.canonicalBytes(),
                keyVersion,
                keyPair.getPrivate());

        final TrustedUtcIntervalEvidence secondProof = new TrustedUtcIntervalEvidence(
                4_000,
                4_000,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("second-fence-clock"),
                1,
                2,
                2,
                Bytes.sha256(Bytes.utf8("second-fence-proof")),
                0,
                null);
        final long secondCloseThrough = 4_000;
        final byte[] secondProofId = Bytes.sha256(
                Bytes.utf8("nereus-delay-time-fence-proof\0"),
                shardId.routeIncarnation().bytes(),
                Bytes.u32be(shardId.partition()),
                Bytes.i64be(secondCloseThrough),
                Bytes.u32be(keyVersion),
                Bytes.lp32(secondProof.canonicalBytes()));
        final long secondRetryUntil = 2_000;
        final byte[] secondBodyWithRetry = timeFenceBody(
                shardId, secondCloseThrough, keyVersion, secondProofId, secondRetryUntil, secondProof.canonicalBytes());
        final SystemMutation secondFence = SystemMutation.signed(
                shardId,
                SystemMutationType.TIME_FENCE,
                secondRetryUntil,
                secondProofId,
                secondBodyWithRetry,
                fence.canonicalBytes(),
                keyVersion,
                keyPair.getPrivate());

        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(firstFence, position(shardId, 0, 1_000), keyPair.getPublic())
                            .stableCode());
            final SystemMutationResult expired =
                    shard.applySystemMutation(secondFence, position(shardId, 1, 2_000), keyPair.getPublic());
            assertEquals(ApplyStatus.REJECTED, expired.applyStatus());
            assertEquals(StableCode.SYSTEM_MUTATION_RETRY_WINDOW_EXPIRED, expired.stableCode());
            assertEquals(
                    expired, shard.applySystemMutation(secondFence, position(shardId, 1, 2_000), keyPair.getPublic()));
            assertEquals(
                    StableCode.SYSTEM_MUTATION_RETRY_WINDOW_EXPIRED,
                    shard.getSystemMutationResult(secondFence.systemMutationId())
                            .stableCode());
            assertEquals(position(shardId, 1, 2_000), shard.lastAppliedSourcePosition());
        }
    }

    @Test
    void sourceOrderedPublishOutcomeAtomicallyMovesAttemptToUncertainAndRetainsDedupe() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("system-outcome-unknown"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 13);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("outcome-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("outcome")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 1_001);
        final KafkaSourcePosition outcomePosition = position(shardId, 2, 1_002);
        final byte[] attemptId = Bytes.sha256(Bytes.utf8("system-outcome-attempt"));
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final byte[] owner = AuthorIdentity.owner(
                        Bytes.utf8("deployment"), Bytes.utf8("worker"), 42, Bytes.sha256(Bytes.utf8("lease")))
                .canonicalBytes();
        final TrustedUtcIntervalEvidence observedAt = new TrustedUtcIntervalEvidence(
                1_002,
                1_002,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("clock"),
                1,
                2,
                2,
                Bytes.sha256(Bytes.utf8("outcome-proof")),
                0,
                null);
        final byte[] body = publishOutcomeBody(
                shardId,
                attemptId,
                3,
                4,
                StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                new byte[0],
                observedAt.canonicalBytes());
        final SystemMutation mutation = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_OUTCOME,
                9_000,
                publishOutcomeLogicalIdentity(body),
                body,
                owner,
                1,
                keyPair.getPrivate());
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final PublishAttemptLedger admission = PublishAttemptLedger.publishing(
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    Bytes.sha256(Bytes.utf8("claim")),
                    42,
                    1,
                    lane,
                    new byte[16],
                    Bytes.sha256(Bytes.utf8("owner")),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("prepared")),
                    Bytes.utf8("admission"),
                    admissionPosition.canonicalBytes());
            shard.admitPublishAttempt(admission, admissionPosition);

            assertEquals(
                    StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                    shard.applySystemMutation(mutation, outcomePosition, keyPair.getPublic())
                            .stableCode());
            assertEquals(
                    MessageStatus.UNCERTAIN,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertEquals(
                    AttemptLedgerState.UNCERTAIN,
                    shard.findOpenPublishAttempt(attemptId).state());
            assertEquals(
                    StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                    shard.getSystemMutationResult(mutation.systemMutationId()).stableCode());
        }
    }

    @Test
    void sourceOrderedRecoveryUnknownFencesFullOwnerIdentityAndAcceptsExactNewOwnerTuple() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("system-outcome-recovery-owner"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 41);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("recovery-owner-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("recovery-owner")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 1_001);
        final KafkaSourcePosition wrongOutcomePosition = position(shardId, 2, 1_002);
        final KafkaSourcePosition wrongRecoveryPosition = position(shardId, 3, 1_003);
        final KafkaSourcePosition recoveryOutcomePosition = position(shardId, 4, 1_004);
        final byte[] attemptId = Bytes.sha256(Bytes.utf8("recovery-owner-attempt"));
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final AuthorIdentity admittedOwner = AuthorIdentity.owner(
                Bytes.utf8("deployment"),
                Bytes.utf8("admitted-worker"),
                42,
                Bytes.sha256(Bytes.utf8("admitted-lease")));
        final AuthorIdentity wrongOwner = AuthorIdentity.owner(
                Bytes.utf8("deployment"), Bytes.utf8("wrong-worker"), 42, Bytes.sha256(Bytes.utf8("wrong-lease")));
        final AuthorIdentity recoveryOwner = AuthorIdentity.owner(
                Bytes.utf8("deployment"),
                Bytes.utf8("recovery-worker"),
                43,
                Bytes.sha256(Bytes.utf8("recovery-lease")));
        final byte[] wrongObservedAt = new TrustedUtcIntervalEvidence(
                        1_002,
                        1_002,
                        TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                        Bytes.utf8("wrong-clock"),
                        1,
                        2,
                        2,
                        Bytes.sha256(Bytes.utf8("wrong-recovery-proof")),
                        0,
                        null)
                .canonicalBytes();
        final byte[] recoveryObservedAt = new TrustedUtcIntervalEvidence(
                        1_003,
                        1_003,
                        TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                        Bytes.utf8("recovery-clock"),
                        1,
                        3,
                        3,
                        Bytes.sha256(Bytes.utf8("recovery-proof")),
                        0,
                        null)
                .canonicalBytes();
        final byte[] wrongBody = publishOutcomeBody(
                shardId,
                attemptId,
                3,
                4,
                StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                new byte[0],
                wrongObservedAt,
                uncertainHoldRetryDecision(StableCode.RECOVERY_FIRST_SEND_UNCERTAIN));
        final byte[] recoveryBody = publishOutcomeBody(
                shardId,
                attemptId,
                3,
                4,
                StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                new byte[0],
                recoveryObservedAt,
                uncertainHoldRetryDecision(StableCode.RECOVERY_FIRST_SEND_UNCERTAIN));
        final byte[] wrongRecoveryBody = publishOutcomeBody(
                shardId,
                attemptId,
                3,
                4,
                StableCode.DESTINATION_OUTCOME_UNKNOWN,
                new byte[0],
                wrongObservedAt,
                uncertainHoldRetryDecision(StableCode.DESTINATION_OUTCOME_UNKNOWN));
        final SystemMutation wrongOwnerMutation = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_OUTCOME,
                9_000,
                publishOutcomeLogicalIdentity(wrongBody),
                wrongBody,
                wrongOwner.canonicalBytes(),
                1,
                keyPair.getPrivate());
        final SystemMutation recoveryMutation = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_OUTCOME,
                9_000,
                publishOutcomeLogicalIdentity(recoveryBody),
                recoveryBody,
                recoveryOwner.canonicalBytes(),
                1,
                keyPair.getPrivate());
        final SystemMutation wrongRecoveryMutation = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_OUTCOME,
                9_000,
                publishOutcomeLogicalIdentity(wrongRecoveryBody),
                wrongRecoveryBody,
                recoveryOwner.canonicalBytes(),
                1,
                keyPair.getPrivate());
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final PublishAttemptLedger admission = PublishAttemptLedger.publishing(
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    Bytes.sha256(Bytes.utf8("recovery-owner-claim")),
                    admittedOwner.generation(),
                    1,
                    lane,
                    shard.getLane(lane).laneIncarnation(),
                    admittedOwner.asOwnerIdentity().canonicalBytes(),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("recovery-owner-prepared")),
                    Bytes.utf8("admission"),
                    admissionPosition.canonicalBytes());
            shard.admitPublishAttempt(admission, admissionPosition);

            final SystemMutationResult wrongResult =
                    shard.applySystemMutation(wrongOwnerMutation, wrongOutcomePosition, keyPair.getPublic());
            assertEquals(ApplyStatus.REJECTED, wrongResult.applyStatus());
            assertEquals(StableCode.UNAUTHORIZED_SYSTEM_MUTATION, wrongResult.stableCode());
            assertEquals(
                    AttemptLedgerState.PUBLISHING,
                    shard.getPublishAttempt(attemptId, 42).state());

            final SystemMutationResult wrongRecoveryResult =
                    shard.applySystemMutation(wrongRecoveryMutation, wrongRecoveryPosition, keyPair.getPublic());
            assertEquals(ApplyStatus.REJECTED, wrongRecoveryResult.applyStatus());
            assertEquals(StableCode.UNAUTHORIZED_SYSTEM_MUTATION, wrongRecoveryResult.stableCode());
            assertEquals(
                    AttemptLedgerState.PUBLISHING,
                    shard.getPublishAttempt(attemptId, 42).state());

            final SystemMutationResult recoveryResult =
                    shard.applySystemMutation(recoveryMutation, recoveryOutcomePosition, keyPair.getPublic());
            assertEquals(StableCode.RECOVERY_FIRST_SEND_UNCERTAIN, recoveryResult.stableCode());
            assertEquals(
                    MessageStatus.UNCERTAIN,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertEquals(
                    AttemptLedgerState.UNCERTAIN,
                    shard.getPublishAttempt(attemptId, 42).state());
            assertNull(shard.getPublishAttempt(attemptId, 43));
        }
    }

    @Test
    void sourceOrderedUnknownOutcomeMaterializesPinnedPolicyUncertainRetry() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("system-uncertain-retry"));
        final DelayShardConfig shardConfig = new DelayShardConfig(10_000, 1, 20_000, 10, 100, 4, 3, 100, 10_000, 3, 1);
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 28);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("uncertain-retry-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("uncertain-retry")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 1_001);
        final KafkaSourcePosition outcomePosition = position(shardId, 2, 1_002);
        final byte[] attemptId = Bytes.sha256(Bytes.utf8("policy-uncertain-retry-attempt"));
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final byte[] owner = AuthorIdentity.owner(
                        Bytes.utf8("deployment"), Bytes.utf8("worker"), 42, Bytes.sha256(Bytes.utf8("lease")))
                .canonicalBytes();
        final TrustedUtcIntervalEvidence observedAt = new TrustedUtcIntervalEvidence(
                1_002,
                1_002,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("clock"),
                1,
                5,
                5,
                Bytes.sha256(Bytes.utf8("uncertain-retry-proof")),
                0,
                null);
        final byte[] body = publishOutcomeBody(
                shardId,
                attemptId,
                3,
                4,
                StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                new byte[0],
                observedAt.canonicalBytes(),
                unknownRetryDecision(StableCode.RECOVERY_FIRST_SEND_UNCERTAIN, 3_000));
        final PublishOutcomeBody parsed = PublishOutcomeBody.decode(body);
        assertEquals(2, parsed.retryDecision().kind());
        assertEquals(3_000, parsed.retryDecision().nextRetryAt());
        final SystemMutation mutation = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_OUTCOME,
                9_000,
                publishOutcomeLogicalIdentity(body),
                body,
                owner,
                1,
                keyPair.getPrivate());
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, shardConfig);
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final PublishAttemptLedger admission = PublishAttemptLedger.publishing(
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    Bytes.sha256(Bytes.utf8("policy-uncertain-retry-claim")),
                    42,
                    1,
                    lane,
                    new byte[16],
                    Bytes.sha256(Bytes.utf8("policy-uncertain-retry-owner")),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("policy-uncertain-retry-prepared")),
                    Bytes.utf8("admission"),
                    admissionPosition.canonicalBytes());
            shard.admitPublishAttempt(admission, admissionPosition);

            final SystemMutationResult result =
                    shard.applySystemMutation(mutation, outcomePosition, keyPair.getPublic());

            assertEquals(StableCode.RECOVERY_FIRST_SEND_UNCERTAIN, result.stableCode());
            final MessageRecord retry = shard.getMessage(schedule.delayMessageId());
            assertEquals(MessageStatus.SCHEDULED, retry.status());
            assertEquals(
                    GenerationAggregateState.UNCERTAIN, retry.runtimeIndex().aggregateState());
            assertEquals(CurrentSendWorkKind.TIMELINE, retry.runtimeIndex().currentWorkKind());
            assertEquals(
                    TimelineWorkKind.UNCERTAIN_RETRY,
                    retry.runtimeIndex().timeline().workKind());
            assertEquals(
                    UncertainRetryAuthority.PINNED_POLICY,
                    retry.runtimeIndex().timeline().uncertainRetryAuthority());
            assertEquals(2, retry.runtimeIndex().timeline().candidateAttemptNo());
            assertEquals(3_000, retry.retryEligibilityAtEpochMs());
            assertEquals(1, retry.runtimeIndex().admissionsUsed());
            assertEquals(0, retry.runtimeIndex().uncertainRetryAdmissionsUsed());
            assertEquals(
                    AttemptLedgerState.UNCERTAIN,
                    shard.getPublishAttempt(attemptId, 42).state());
            assertEquals(0, shard.discoverDue(2_999, 10).size());
            assertEquals(1, shard.discoverDue(3_000, 10).size());
            assertEquals(result, shard.getSystemMutationResult(mutation.systemMutationId()));
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, shardConfig);
            final MessageRecord retry = reopened.getMessage(schedule.delayMessageId());
            assertEquals(MessageStatus.SCHEDULED, retry.status());
            assertEquals(
                    TimelineWorkKind.UNCERTAIN_RETRY,
                    retry.runtimeIndex().timeline().workKind());
            assertEquals(
                    UncertainRetryAuthority.PINNED_POLICY,
                    retry.runtimeIndex().timeline().uncertainRetryAuthority());
            assertEquals(
                    AttemptLedgerState.UNCERTAIN,
                    reopened.getPublishAttempt(attemptId, 42).state());
            assertEquals(1, reopened.discoverDue(3_000, 10).size());
        }
    }

    @Test
    void sourceOrderedPublishedEvidenceRemovesUncertainRetryWorkAndTerminalizes() throws Exception {
        final ShardStoreConfig config =
                ShardStoreConfig.defaults(tempDir.resolve("system-published-evidence-with-retry-work"));
        final DelayShardConfig shardConfig = new DelayShardConfig(10_000, 1, 20_000, 10, 100, 4, 3, 100, 10_000, 3, 1);
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 29);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("published-evidence-retry-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("published-evidence-retry")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 1_001);
        final KafkaSourcePosition unknownPosition = position(shardId, 2, 1_002);
        final KafkaSourcePosition resolvePosition = position(shardId, 3, 1_003);
        final byte[] attemptId = Bytes.sha256(Bytes.utf8("published-evidence-retry-attempt"));
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final AuthorIdentity owner = AuthorIdentity.owner(
                Bytes.utf8("deployment"), Bytes.utf8("worker"), 42, Bytes.sha256(Bytes.utf8("lease")));
        final TrustedUtcIntervalEvidence observedAt = new TrustedUtcIntervalEvidence(
                1_002,
                1_002,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("clock"),
                1,
                5,
                5,
                Bytes.sha256(Bytes.utf8("published-evidence-retry-proof")),
                0,
                null);
        final byte[] unknownBody = publishOutcomeBody(
                shardId,
                attemptId,
                3,
                4,
                StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                new byte[0],
                observedAt.canonicalBytes(),
                unknownRetryDecision(StableCode.RECOVERY_FIRST_SEND_UNCERTAIN, 3_000));
        final SystemMutation unknown = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_OUTCOME,
                9_000,
                publishOutcomeLogicalIdentity(unknownBody),
                unknownBody,
                owner.canonicalBytes(),
                1,
                keyPair.getPrivate());
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, shardConfig);
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final byte[] laneIncarnation = shard.getLane(lane).laneIncarnation();
            final PublishAttemptLedger admission = PublishAttemptLedger.publishing(
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    Bytes.sha256(Bytes.utf8("published-evidence-retry-claim")),
                    42,
                    1,
                    lane,
                    laneIncarnation,
                    Bytes.sha256(Bytes.utf8("published-evidence-retry-owner")),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("published-evidence-retry-prepared")),
                    Bytes.utf8("admission"),
                    admissionPosition.canonicalBytes());
            shard.admitPublishAttempt(admission, admissionPosition);
            assertEquals(
                    StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                    shard.applySystemMutation(unknown, unknownPosition, keyPair.getPublic())
                            .stableCode());
            assertEquals(
                    CurrentSendWorkKind.TIMELINE,
                    shard.getMessage(schedule.delayMessageId()).runtimeIndex().currentWorkKind());

            final ControlRef controlRef = new ControlRef(
                    Bytes.sha256(Bytes.utf8("published-evidence-retry-operation")),
                    Bytes.sha256(Bytes.utf8("published-evidence-retry-request")),
                    1);
            final byte[] resolveBody = resolveUncertainEvidenceBody(
                    shardId,
                    controlRef,
                    lane,
                    laneIncarnation,
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    1,
                    publishEvidence(attemptId, true, StableCode.OK));
            final SystemMutation resolve = SystemMutation.signed(
                    shardId,
                    SystemMutationType.RESOLVE_UNCERTAIN,
                    9_000,
                    controlRef.logicalOperationIdentity(SystemMutationType.RESOLVE_UNCERTAIN),
                    resolveBody,
                    AuthorIdentity.control(
                                    Bytes.sha256(Bytes.utf8("actor")),
                                    Bytes.sha256(Bytes.utf8("role")),
                                    Bytes.sha256(Bytes.utf8("scope")))
                            .canonicalBytes(),
                    1,
                    keyPair.getPrivate());

            final SystemMutationResult result =
                    shard.applySystemMutation(resolve, resolvePosition, keyPair.getPublic());
            assertEquals(StableCode.OK, result.stableCode());
            assertEquals(
                    MessageStatus.PUBLISHED,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertTrue(
                    shard.getMessage(schedule.delayMessageId()).runtimeIndex().possibleDestinationDuplicate());
            assertEquals(0, shard.discoverDue(10_000, 10).size());
            assertNull(shard.getPublishAttempt(attemptId, 42));
            assertEquals(0, shard.quota().pendingMessages());
            assertEquals(result, shard.applySystemMutation(resolve, resolvePosition, keyPair.getPublic()));
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, shardConfig);
            assertEquals(
                    MessageStatus.PUBLISHED,
                    reopened.getMessage(schedule.delayMessageId()).status());
            assertTrue(reopened.getMessage(schedule.delayMessageId())
                    .runtimeIndex()
                    .possibleDestinationDuplicate());
            assertNull(reopened.getPublishAttempt(attemptId, 42));
            assertEquals(0, reopened.quota().pendingMessages());
        }
    }

    @Test
    void sourceOrderedResolveUncertainNotPublishedEvidenceNormalizesDefinitiveRetry() throws Exception {
        final ShardStoreConfig config =
                ShardStoreConfig.defaults(tempDir.resolve("system-not-published-evidence-retry"));
        final DelayShardConfig shardConfig = new DelayShardConfig(10_000, 1, 20_000, 10, 100, 4, 3, 100, 10_000, 3, 1);
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 35);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("not-published-evidence-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("not-published-evidence")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 1_001);
        final KafkaSourcePosition unknownPosition = position(shardId, 2, 1_002);
        final KafkaSourcePosition resolvePosition = position(shardId, 3, 1_003);
        final byte[] attemptId = Bytes.sha256(Bytes.utf8("not-published-evidence-attempt"));
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final AuthorIdentity owner = AuthorIdentity.owner(
                Bytes.utf8("deployment"), Bytes.utf8("worker"), 42, Bytes.sha256(Bytes.utf8("lease")));
        final TrustedUtcIntervalEvidence observedAt = new TrustedUtcIntervalEvidence(
                1_002,
                1_002,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("clock"),
                1,
                9,
                9,
                Bytes.sha256(Bytes.utf8("not-published-evidence-proof")),
                0,
                null);
        final byte[] unknownBody = publishOutcomeBody(
                shardId,
                attemptId,
                3,
                4,
                StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                new byte[0],
                observedAt.canonicalBytes());
        final SystemMutation unknown = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_OUTCOME,
                9_000,
                publishOutcomeLogicalIdentity(unknownBody),
                unknownBody,
                owner.canonicalBytes(),
                1,
                keyPair.getPrivate());
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, shardConfig);
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final byte[] laneIncarnation = shard.getLane(lane).laneIncarnation();
            final PublishAttemptLedger admission = PublishAttemptLedger.publishing(
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    Bytes.sha256(Bytes.utf8("not-published-evidence-claim")),
                    42,
                    1,
                    lane,
                    laneIncarnation,
                    Bytes.sha256(Bytes.utf8("not-published-evidence-owner")),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("not-published-evidence-prepared")),
                    Bytes.utf8("admission"),
                    admissionPosition.canonicalBytes());
            shard.admitPublishAttempt(admission, admissionPosition);
            assertEquals(
                    StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                    shard.applySystemMutation(unknown, unknownPosition, keyPair.getPublic())
                            .stableCode());
            assertEquals(
                    CurrentSendWorkKind.NONE,
                    shard.getMessage(schedule.delayMessageId()).runtimeIndex().currentWorkKind());

            final ControlRef controlRef = new ControlRef(
                    Bytes.sha256(Bytes.utf8("not-published-evidence-operation")),
                    Bytes.sha256(Bytes.utf8("not-published-evidence-request")),
                    7);
            final byte[] resolveBody = resolveUncertainEvidenceBody(
                    shardId,
                    controlRef,
                    lane,
                    laneIncarnation,
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    2,
                    publishEvidence(attemptId, false, StableCode.NATIVE_GUARD_DEFINITIVE_NOT_PERSISTED));
            final SystemMutation resolve = SystemMutation.signed(
                    shardId,
                    SystemMutationType.RESOLVE_UNCERTAIN,
                    9_000,
                    controlRef.logicalOperationIdentity(SystemMutationType.RESOLVE_UNCERTAIN),
                    resolveBody,
                    AuthorIdentity.control(
                                    Bytes.sha256(Bytes.utf8("actor")),
                                    Bytes.sha256(Bytes.utf8("role")),
                                    Bytes.sha256(Bytes.utf8("scope")))
                            .canonicalBytes(),
                    1,
                    keyPair.getPrivate());

            final SystemMutationResult result =
                    shard.applySystemMutation(resolve, resolvePosition, keyPair.getPublic());
            assertEquals(StableCode.OK, result.stableCode());
            final MessageRecord retry = shard.getMessage(schedule.delayMessageId());
            assertEquals(MessageStatus.SCHEDULED, retry.status());
            assertEquals(
                    GenerationAggregateState.RETRY_WAIT, retry.runtimeIndex().aggregateState());
            assertEquals(CurrentSendWorkKind.TIMELINE, retry.runtimeIndex().currentWorkKind());
            assertEquals(
                    TimelineWorkKind.DEFINITIVE_RETRY,
                    retry.runtimeIndex().timeline().workKind());
            assertEquals(2_000, retry.retryEligibilityAtEpochMs());
            assertNull(shard.getPublishAttempt(attemptId, 42));
            assertEquals(1, shard.quota().pendingMessages());
            assertTrue(shard.quota().pendingBytes() > 0);
            assertEquals(1, shard.discoverDue(2_000, 10).size());
            assertEquals(result, shard.applySystemMutation(resolve, resolvePosition, keyPair.getPublic()));
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, shardConfig);
            final MessageRecord retry = reopened.getMessage(schedule.delayMessageId());
            assertEquals(
                    TimelineWorkKind.DEFINITIVE_RETRY,
                    retry.runtimeIndex().timeline().workKind());
            assertEquals(1, reopened.discoverDue(2_000, 10).size());
            assertNull(reopened.getPublishAttempt(attemptId, 42));
        }
    }

    @Test
    void sourceOrderedResolveUncertainRetryMaterializesControlOverrideTimeline() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("system-control-uncertain-retry"));
        final DelayShardConfig shardConfig = new DelayShardConfig(10_000, 1, 20_000, 10, 100, 4, 3, 100, 10_000, 3, 0);
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 31);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("control-uncertain-retry-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("control-uncertain-retry")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 1_001);
        final KafkaSourcePosition unknownPosition = position(shardId, 2, 1_002);
        final KafkaSourcePosition resolvePosition = position(shardId, 3, 2_001);
        final byte[] attemptId = Bytes.sha256(Bytes.utf8("control-uncertain-retry-attempt"));
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final byte[] owner = AuthorIdentity.owner(
                        Bytes.utf8("deployment"), Bytes.utf8("worker"), 42, Bytes.sha256(Bytes.utf8("lease")))
                .canonicalBytes();
        final TrustedUtcIntervalEvidence observedAt = new TrustedUtcIntervalEvidence(
                1_002,
                1_002,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("clock"),
                1,
                7,
                7,
                Bytes.sha256(Bytes.utf8("control-uncertain-retry-proof")),
                0,
                null);
        final byte[] unknownBody = publishOutcomeBody(
                shardId,
                attemptId,
                3,
                4,
                StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                new byte[0],
                observedAt.canonicalBytes());
        final SystemMutation unknown = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_OUTCOME,
                9_000,
                publishOutcomeLogicalIdentity(unknownBody),
                unknownBody,
                owner,
                1,
                keyPair.getPrivate());
        final ControlRef controlRef = new ControlRef(
                Bytes.sha256(Bytes.utf8("resolve-operation")), Bytes.sha256(Bytes.utf8("resolve-request")), 4);
        final byte[] acknowledgementHash = Bytes.sha256(Bytes.utf8("possible-duplicate-ack"));
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, shardConfig);
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final byte[] laneIncarnation = shard.getLane(lane).laneIncarnation();
            final PublishAttemptLedger admission = PublishAttemptLedger.publishing(
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    Bytes.sha256(Bytes.utf8("control-uncertain-retry-claim")),
                    42,
                    1,
                    lane,
                    laneIncarnation,
                    Bytes.sha256(Bytes.utf8("control-uncertain-retry-owner")),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("control-uncertain-retry-prepared")),
                    Bytes.utf8("admission"),
                    admissionPosition.canonicalBytes());
            shard.admitPublishAttempt(admission, admissionPosition);
            assertEquals(
                    StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                    shard.applySystemMutation(unknown, unknownPosition, keyPair.getPublic())
                            .stableCode());

            final byte[] body = resolveUncertainRetryBody(
                    shardId,
                    controlRef,
                    lane,
                    laneIncarnation,
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    acknowledgementHash);
            final SystemMutation resolve = SystemMutation.signed(
                    shardId,
                    SystemMutationType.RESOLVE_UNCERTAIN,
                    9_000,
                    controlRef.logicalOperationIdentity(SystemMutationType.RESOLVE_UNCERTAIN),
                    body,
                    AuthorIdentity.control(
                                    Bytes.sha256(Bytes.utf8("actor")),
                                    Bytes.sha256(Bytes.utf8("role")),
                                    Bytes.sha256(Bytes.utf8("scope")))
                            .canonicalBytes(),
                    1,
                    keyPair.getPrivate());

            final SystemMutationResult result =
                    shard.applySystemMutation(resolve, resolvePosition, keyPair.getPublic());
            assertEquals(StableCode.OK, result.stableCode());
            final MessageRecord retry = shard.getMessage(schedule.delayMessageId());
            assertEquals(MessageStatus.SCHEDULED, retry.status());
            assertEquals(
                    GenerationAggregateState.UNCERTAIN, retry.runtimeIndex().aggregateState());
            assertEquals(CurrentSendWorkKind.TIMELINE, retry.runtimeIndex().currentWorkKind());
            assertEquals(
                    TimelineWorkKind.UNCERTAIN_RETRY,
                    retry.runtimeIndex().timeline().workKind());
            assertEquals(
                    UncertainRetryAuthority.CONTROL_OVERRIDE,
                    retry.runtimeIndex().timeline().uncertainRetryAuthority());
            assertArrayEquals(
                    controlRef.canonicalBytes(), retry.runtimeIndex().timeline().uncertainRetryControl());
            assertArrayEquals(
                    resolvePosition.canonicalBytes(),
                    retry.runtimeIndex().timeline().uncertainRetryControlPosition());
            assertEquals(2_001, retry.retryEligibilityAtEpochMs());
            assertEquals(2, retry.runtimeIndex().timeline().candidateAttemptNo());
            assertEquals(1, retry.runtimeIndex().admissionsUsed());
            assertEquals(0, retry.runtimeIndex().uncertainRetryAdmissionsUsed());
            assertEquals(
                    AttemptLedgerState.UNCERTAIN,
                    shard.getPublishAttempt(attemptId, 42).state());
            assertEquals(0, shard.discoverDue(2_000, 10).size());
            assertEquals(1, shard.discoverDue(2_001, 10).size());
            assertEquals(result, shard.applySystemMutation(resolve, resolvePosition, keyPair.getPublic()));
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, shardConfig);
            final MessageRecord retry = reopened.getMessage(schedule.delayMessageId());
            assertEquals(
                    TimelineWorkKind.UNCERTAIN_RETRY,
                    retry.runtimeIndex().timeline().workKind());
            assertEquals(
                    UncertainRetryAuthority.CONTROL_OVERRIDE,
                    retry.runtimeIndex().timeline().uncertainRetryAuthority());
            assertEquals(
                    AttemptLedgerState.UNCERTAIN,
                    reopened.getPublishAttempt(attemptId, 42).state());
        }
    }

    @Test
    void sourceOrderedNotPublishedEvidenceRevokesClaimAndNormalizesDefinitiveRetry() throws Exception {
        final ShardStoreConfig config =
                ShardStoreConfig.defaults(tempDir.resolve("system-not-published-evidence-claimed"));
        final DelayShardConfig shardConfig = new DelayShardConfig(10_000, 1, 20_000, 10, 100, 4, 3, 100, 10_000, 3, 0);
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 36);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("not-published-evidence-claimed-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("not-published-evidence-claimed")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 1_001);
        final KafkaSourcePosition unknownPosition = position(shardId, 2, 1_002);
        final KafkaSourcePosition retryPosition = position(shardId, 3, 2_001);
        final KafkaSourcePosition evidencePosition = position(shardId, 4, 2_002);
        final byte[] attemptId = Bytes.sha256(Bytes.utf8("not-published-evidence-claimed-attempt"));
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final AuthorIdentity owner = AuthorIdentity.owner(
                Bytes.utf8("deployment"), Bytes.utf8("worker"), 42, Bytes.sha256(Bytes.utf8("lease")));
        final TrustedUtcIntervalEvidence observedAt = new TrustedUtcIntervalEvidence(
                1_002,
                1_002,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("clock"),
                1,
                10,
                10,
                Bytes.sha256(Bytes.utf8("not-published-evidence-claimed-proof")),
                0,
                null);
        final byte[] unknownBody = publishOutcomeBody(
                shardId,
                attemptId,
                3,
                4,
                StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                new byte[0],
                observedAt.canonicalBytes());
        final SystemMutation unknown = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_OUTCOME,
                9_000,
                publishOutcomeLogicalIdentity(unknownBody),
                unknownBody,
                owner.canonicalBytes(),
                1,
                keyPair.getPrivate());
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, shardConfig);
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final byte[] laneIncarnation = shard.getLane(lane).laneIncarnation();
            final PublishAttemptLedger admission = PublishAttemptLedger.publishing(
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    Bytes.sha256(Bytes.utf8("not-published-evidence-claimed-claim")),
                    42,
                    1,
                    lane,
                    laneIncarnation,
                    owner.canonicalBytes(),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("not-published-evidence-claimed-prepared")),
                    Bytes.utf8("admission"),
                    admissionPosition.canonicalBytes());
            shard.admitPublishAttempt(admission, admissionPosition);
            assertEquals(
                    StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                    shard.applySystemMutation(unknown, unknownPosition, keyPair.getPublic())
                            .stableCode());

            final ControlRef retryRef = new ControlRef(
                    Bytes.sha256(Bytes.utf8("claimed-retry-operation")),
                    Bytes.sha256(Bytes.utf8("claimed-retry-request")),
                    8);
            final byte[] retryBody = resolveUncertainRetryBody(
                    shardId,
                    retryRef,
                    lane,
                    laneIncarnation,
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    Bytes.sha256(Bytes.utf8("claimed-retry-ack")));
            final SystemMutation retry = SystemMutation.signed(
                    shardId,
                    SystemMutationType.RESOLVE_UNCERTAIN,
                    9_000,
                    retryRef.logicalOperationIdentity(SystemMutationType.RESOLVE_UNCERTAIN),
                    retryBody,
                    AuthorIdentity.control(
                                    Bytes.sha256(Bytes.utf8("actor")),
                                    Bytes.sha256(Bytes.utf8("role")),
                                    Bytes.sha256(Bytes.utf8("scope")))
                            .canonicalBytes(),
                    1,
                    keyPair.getPrivate());
            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(retry, retryPosition, keyPair.getPublic())
                            .stableCode());

            final ClaimRecord claim =
                    shard.claimForPublish(schedule.delayMessageId(), owner, 3_000, new byte[0], chargeVector());
            assertEquals(
                    TimelineWorkKind.UNCERTAIN_RETRY.wireValue(),
                    ClaimResultBody.decodePrecondition(claim.preconditionBytes())
                            .sourceWorkKind());
            assertEquals(
                    CurrentSendWorkKind.CLAIMED,
                    shard.getMessage(schedule.delayMessageId()).runtimeIndex().currentWorkKind());
            assertNotNull(shard.getClaim(claim.claimId(), owner.generation()));

            final ControlRef evidenceRef = new ControlRef(
                    Bytes.sha256(Bytes.utf8("claimed-not-published-operation")),
                    Bytes.sha256(Bytes.utf8("claimed-not-published-request")),
                    9);
            final byte[] evidenceBody = resolveUncertainEvidenceBody(
                    shardId,
                    evidenceRef,
                    lane,
                    laneIncarnation,
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    2,
                    publishEvidence(attemptId, false, StableCode.NATIVE_GUARD_DEFINITIVE_NOT_PERSISTED));
            final SystemMutation evidence = SystemMutation.signed(
                    shardId,
                    SystemMutationType.RESOLVE_UNCERTAIN,
                    9_000,
                    evidenceRef.logicalOperationIdentity(SystemMutationType.RESOLVE_UNCERTAIN),
                    evidenceBody,
                    AuthorIdentity.control(
                                    Bytes.sha256(Bytes.utf8("actor")),
                                    Bytes.sha256(Bytes.utf8("role")),
                                    Bytes.sha256(Bytes.utf8("scope")))
                            .canonicalBytes(),
                    1,
                    keyPair.getPrivate());

            final SystemMutationResult result =
                    shard.applySystemMutation(evidence, evidencePosition, keyPair.getPublic());
            assertEquals(StableCode.OK, result.stableCode());
            final MessageRecord next = shard.getMessage(schedule.delayMessageId());
            assertEquals(MessageStatus.SCHEDULED, next.status());
            assertEquals(
                    GenerationAggregateState.RETRY_WAIT, next.runtimeIndex().aggregateState());
            assertEquals(CurrentSendWorkKind.TIMELINE, next.runtimeIndex().currentWorkKind());
            assertEquals(
                    TimelineWorkKind.DEFINITIVE_RETRY,
                    next.runtimeIndex().timeline().workKind());
            assertEquals(2_002, next.retryEligibilityAtEpochMs());
            assertNull(shard.getClaim(claim.claimId(), owner.generation()));
            assertNull(shard.getPublishAttempt(attemptId, owner.generation()));
            assertEquals(result, shard.applySystemMutation(evidence, evidencePosition, keyPair.getPublic()));
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, shardConfig);
            final MessageRecord next = reopened.getMessage(schedule.delayMessageId());
            assertEquals(
                    TimelineWorkKind.DEFINITIVE_RETRY,
                    next.runtimeIndex().timeline().workKind());
            assertEquals(2_002, next.retryEligibilityAtEpochMs());
            assertEquals(1, reopened.discoverDue(2_002, 10).size());
        }
    }

    @Test
    void sourceOrderedNotPublishedEvidenceRevokesClaimWhenAnotherUncertainObligationRemains() throws Exception {
        final ShardStoreConfig config =
                ShardStoreConfig.defaults(tempDir.resolve("system-not-published-evidence-remaining-uncertain"));
        final DelayShardConfig shardConfig = new DelayShardConfig(10_000, 1, 20_000, 10, 100, 4, 3, 100, 10_000, 3, 1);
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 37);
        final DestinationLaneId lane = new DestinationLaneId(Bytes.sha256(Bytes.utf8("lane")));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("not-published-evidence-remaining")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition firstAdmissionPosition = position(shardId, 1, 1_001);
        final KafkaSourcePosition firstUnknownPosition = position(shardId, 2, 1_002);
        final KafkaSourcePosition secondAdmissionPosition = position(shardId, 3, 3_001);
        final KafkaSourcePosition secondUnknownPosition = position(shardId, 4, 3_002);
        final KafkaSourcePosition retryPosition = position(shardId, 5, 4_001);
        final KafkaSourcePosition evidencePosition = position(shardId, 6, 4_002);
        final byte[] firstAttemptId = Bytes.sha256(Bytes.utf8("not-published-evidence-remaining-first"));
        final byte[] secondAttemptId = Bytes.sha256(Bytes.utf8("attempt"));
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final AuthorIdentity owner = AuthorIdentity.owner(
                Bytes.utf8("deployment"), Bytes.utf8("worker"), 7, Bytes.sha256(Bytes.utf8("lease")));
        final TrustedUtcIntervalEvidence firstObservedAt = new TrustedUtcIntervalEvidence(
                1_002,
                1_002,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("clock"),
                1,
                11,
                11,
                Bytes.sha256(Bytes.utf8("remaining-first-proof")),
                0,
                null);
        final TrustedUtcIntervalEvidence secondObservedAt = new TrustedUtcIntervalEvidence(
                3_002,
                3_002,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("clock"),
                1,
                12,
                12,
                Bytes.sha256(Bytes.utf8("remaining-second-proof")),
                0,
                null);
        final byte[] firstUnknownBody = publishOutcomeBody(
                shardId,
                firstAttemptId,
                3,
                4,
                StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                new byte[0],
                firstObservedAt.canonicalBytes(),
                unknownRetryDecision(StableCode.RECOVERY_FIRST_SEND_UNCERTAIN, 3_000));
        final byte[] secondUnknownBody = publishOutcomeBody(
                shardId,
                secondAttemptId,
                3,
                4,
                StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                new byte[0],
                secondObservedAt.canonicalBytes());
        final SystemMutation firstUnknown = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_OUTCOME,
                9_000,
                publishOutcomeLogicalIdentity(firstUnknownBody),
                firstUnknownBody,
                owner.canonicalBytes(),
                1,
                keyPair.getPrivate());
        final SystemMutation secondUnknown = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_OUTCOME,
                9_000,
                publishOutcomeLogicalIdentity(secondUnknownBody),
                secondUnknownBody,
                owner.canonicalBytes(),
                1,
                keyPair.getPrivate());
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, shardConfig);
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final byte[] laneIncarnation = shard.getLane(lane).laneIncarnation();
            final PublishAttemptLedger firstAdmission = PublishAttemptLedger.publishing(
                    schedule.delayMessageId(),
                    0,
                    firstAttemptId,
                    Bytes.sha256(Bytes.utf8("remaining-first-claim")),
                    owner.generation(),
                    1,
                    lane,
                    laneIncarnation,
                    owner.canonicalBytes(),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("remaining-first-prepared")),
                    Bytes.utf8("admission"),
                    firstAdmissionPosition.canonicalBytes());
            shard.admitPublishAttempt(firstAdmission, firstAdmissionPosition);
            assertEquals(
                    StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                    shard.applySystemMutation(firstUnknown, firstUnknownPosition, keyPair.getPublic())
                            .stableCode());

            final MessageRecord firstRetry = shard.getMessage(schedule.delayMessageId());
            final Fixture secondFixture = Fixture.createForSource(
                    shardId,
                    schedule.delayMessageId(),
                    laneIncarnation,
                    firstRetry.runtimeIndex().timeline().encodedTimelineKey(),
                    3,
                    1,
                    0,
                    GenerationRuntimeIndex.obligationSetDigest(
                            firstRetry.runtimeIndex().attemptObligations()),
                    firstRetry.runtimeIndex().timeline().semanticWorkDigest(),
                    2,
                    firstRetry.stateVersion());
            final SystemMutation secondAdmission = SystemMutation.signed(
                    shardId,
                    SystemMutationType.PUBLISH_ADMISSION,
                    9_000,
                    PublishAdmissionBody.decode(secondFixture.body()).publishAttemptId(),
                    secondFixture.body(),
                    secondFixture.owner(),
                    1,
                    keyPair.getPrivate());
            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(secondAdmission, secondAdmissionPosition, keyPair.getPublic())
                            .stableCode());
            assertEquals(
                    StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                    shard.applySystemMutation(secondUnknown, secondUnknownPosition, keyPair.getPublic())
                            .stableCode());
            assertEquals(
                    2,
                    shard.getMessage(schedule.delayMessageId())
                            .runtimeIndex()
                            .attemptObligations()
                            .size());

            final ControlRef retryRef = new ControlRef(
                    Bytes.sha256(Bytes.utf8("remaining-retry-operation")),
                    Bytes.sha256(Bytes.utf8("remaining-retry-request")),
                    10);
            final byte[] retryBody = resolveUncertainRetryBody(
                    shardId,
                    retryRef,
                    lane,
                    laneIncarnation,
                    schedule.delayMessageId(),
                    0,
                    secondAttemptId,
                    Bytes.sha256(Bytes.utf8("remaining-retry-ack")));
            final SystemMutation retry = SystemMutation.signed(
                    shardId,
                    SystemMutationType.RESOLVE_UNCERTAIN,
                    9_000,
                    retryRef.logicalOperationIdentity(SystemMutationType.RESOLVE_UNCERTAIN),
                    retryBody,
                    AuthorIdentity.control(
                                    Bytes.sha256(Bytes.utf8("actor")),
                                    Bytes.sha256(Bytes.utf8("role")),
                                    Bytes.sha256(Bytes.utf8("scope")))
                            .canonicalBytes(),
                    1,
                    keyPair.getPrivate());
            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(retry, retryPosition, keyPair.getPublic())
                            .stableCode());

            final TimelineWorkRef claimedWork =
                    shard.getMessage(schedule.delayMessageId()).runtimeIndex().timeline();
            final ClaimRecord firstClaim =
                    shard.claimForPublish(schedule.delayMessageId(), owner, 4_500, new byte[0], chargeVector());
            final MessageRecord revoked = shard.revokeClaim(firstClaim.claimId(), owner.generation());
            assertEquals(MessageStatus.SCHEDULED, revoked.status());
            assertEquals(CurrentSendWorkKind.TIMELINE, revoked.runtimeIndex().currentWorkKind());
            assertEquals(
                    TimelineWorkKind.UNCERTAIN_RETRY,
                    revoked.runtimeIndex().timeline().workKind());
            assertEquals(
                    UncertainRetryAuthority.CONTROL_OVERRIDE,
                    revoked.runtimeIndex().timeline().uncertainRetryAuthority());
            assertArrayEquals(
                    claimedWork.semanticWorkDigest(),
                    revoked.runtimeIndex().timeline().semanticWorkDigest());
            assertArrayEquals(
                    claimedWork.uncertainRetryControl(),
                    revoked.runtimeIndex().timeline().uncertainRetryControl());
            assertArrayEquals(
                    claimedWork.uncertainRetryControlPosition(),
                    revoked.runtimeIndex().timeline().uncertainRetryControlPosition());
            assertNull(shard.getClaim(firstClaim.claimId(), owner.generation()));

            final ClaimRecord claim =
                    shard.claimForPublish(schedule.delayMessageId(), owner, 4_500, new byte[0], chargeVector());
            final long claimedStateVersion =
                    shard.getMessage(schedule.delayMessageId()).stateVersion();
            assertEquals(
                    CurrentSendWorkKind.CLAIMED,
                    shard.getMessage(schedule.delayMessageId()).runtimeIndex().currentWorkKind());
            assertNotNull(shard.getClaim(claim.claimId(), owner.generation()));

            final ControlRef evidenceRef = new ControlRef(
                    Bytes.sha256(Bytes.utf8("remaining-not-published-operation")),
                    Bytes.sha256(Bytes.utf8("remaining-not-published-request")),
                    11);
            final byte[] evidenceBody = resolveUncertainEvidenceBody(
                    shardId,
                    evidenceRef,
                    lane,
                    laneIncarnation,
                    schedule.delayMessageId(),
                    0,
                    firstAttemptId,
                    2,
                    publishEvidence(firstAttemptId, false, StableCode.NATIVE_GUARD_DEFINITIVE_NOT_PERSISTED));
            final SystemMutation evidence = SystemMutation.signed(
                    shardId,
                    SystemMutationType.RESOLVE_UNCERTAIN,
                    9_000,
                    evidenceRef.logicalOperationIdentity(SystemMutationType.RESOLVE_UNCERTAIN),
                    evidenceBody,
                    AuthorIdentity.control(
                                    Bytes.sha256(Bytes.utf8("actor")),
                                    Bytes.sha256(Bytes.utf8("role")),
                                    Bytes.sha256(Bytes.utf8("scope")))
                            .canonicalBytes(),
                    1,
                    keyPair.getPrivate());
            final SystemMutationResult result =
                    shard.applySystemMutation(evidence, evidencePosition, keyPair.getPublic());

            assertEquals(StableCode.OK, result.stableCode());
            final MessageRecord uncertain = shard.getMessage(schedule.delayMessageId());
            assertEquals(MessageStatus.UNCERTAIN, uncertain.status());
            assertEquals(Math.addExact(claimedStateVersion, 1), uncertain.stateVersion());
            assertEquals(
                    GenerationAggregateState.UNCERTAIN, uncertain.runtimeIndex().aggregateState());
            assertEquals(CurrentSendWorkKind.NONE, uncertain.runtimeIndex().currentWorkKind());
            assertEquals(1, uncertain.runtimeIndex().attemptObligations().size());
            assertNull(shard.getClaim(claim.claimId(), owner.generation()));
            assertNull(shard.getPublishAttempt(firstAttemptId, owner.generation()));
            assertEquals(
                    AttemptLedgerState.UNCERTAIN,
                    shard.getPublishAttempt(secondAttemptId, owner.generation()).state());
            assertEquals(result, shard.applySystemMutation(evidence, evidencePosition, keyPair.getPublic()));
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, shardConfig);
            assertEquals(
                    MessageStatus.UNCERTAIN,
                    reopened.getMessage(schedule.delayMessageId()).status());
            assertEquals(
                    CurrentSendWorkKind.NONE,
                    reopened.getMessage(schedule.delayMessageId())
                            .runtimeIndex()
                            .currentWorkKind());
            assertEquals(
                    1,
                    reopened.getMessage(schedule.delayMessageId())
                            .runtimeIndex()
                            .attemptObligations()
                            .size());
            assertEquals(
                    AttemptLedgerState.UNCERTAIN,
                    reopened.getPublishAttempt(secondAttemptId, owner.generation())
                            .state());
        }
    }

    @Test
    void sourceOrderedResolveUncertainPublishedEvidenceSettlesExactObligation() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("system-control-published-evidence"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 34);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("control-published-evidence-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("control-published-evidence")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 1_001);
        final KafkaSourcePosition unknownPosition = position(shardId, 2, 1_002);
        final KafkaSourcePosition resolvePosition = position(shardId, 3, 2_001);
        final byte[] attemptId = Bytes.sha256(Bytes.utf8("control-published-evidence-attempt"));
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final byte[] owner = AuthorIdentity.owner(
                        Bytes.utf8("deployment"), Bytes.utf8("worker"), 42, Bytes.sha256(Bytes.utf8("lease")))
                .canonicalBytes();
        final TrustedUtcIntervalEvidence observedAt = new TrustedUtcIntervalEvidence(
                1_002,
                1_002,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("clock"),
                1,
                8,
                8,
                Bytes.sha256(Bytes.utf8("published-evidence-proof")),
                0,
                null);
        final byte[] unknownBody = publishOutcomeBody(
                shardId,
                attemptId,
                3,
                4,
                StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                new byte[0],
                observedAt.canonicalBytes());
        final SystemMutation unknown = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_OUTCOME,
                9_000,
                publishOutcomeLogicalIdentity(unknownBody),
                unknownBody,
                owner,
                1,
                keyPair.getPrivate());
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final byte[] laneIncarnation = shard.getLane(lane).laneIncarnation();
            final PublishAttemptLedger admission = PublishAttemptLedger.publishing(
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    Bytes.sha256(Bytes.utf8("published-evidence-claim")),
                    42,
                    1,
                    lane,
                    laneIncarnation,
                    Bytes.sha256(Bytes.utf8("published-evidence-owner")),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("published-evidence-prepared")),
                    Bytes.utf8("admission"),
                    admissionPosition.canonicalBytes());
            shard.admitPublishAttempt(admission, admissionPosition);
            assertEquals(
                    StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                    shard.applySystemMutation(unknown, unknownPosition, keyPair.getPublic())
                            .stableCode());

            final ControlRef controlRef = new ControlRef(
                    Bytes.sha256(Bytes.utf8("published-evidence-operation")),
                    Bytes.sha256(Bytes.utf8("published-evidence-request")),
                    6);
            final byte[] evidence = publishEvidence(attemptId, true, StableCode.OK);
            final byte[] body = resolveUncertainEvidenceBody(
                    shardId, controlRef, lane, laneIncarnation, schedule.delayMessageId(), 0, attemptId, 1, evidence);
            final SystemMutation resolve = SystemMutation.signed(
                    shardId,
                    SystemMutationType.RESOLVE_UNCERTAIN,
                    9_000,
                    controlRef.logicalOperationIdentity(SystemMutationType.RESOLVE_UNCERTAIN),
                    body,
                    AuthorIdentity.control(
                                    Bytes.sha256(Bytes.utf8("actor")),
                                    Bytes.sha256(Bytes.utf8("role")),
                                    Bytes.sha256(Bytes.utf8("scope")))
                            .canonicalBytes(),
                    1,
                    keyPair.getPrivate());

            final SystemMutationResult result =
                    shard.applySystemMutation(resolve, resolvePosition, keyPair.getPublic());
            assertEquals(StableCode.OK, result.stableCode());
            assertEquals(
                    MessageStatus.PUBLISHED,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertNull(shard.getPublishAttempt(attemptId, 42));
            assertEquals(
                    MessageStatus.PUBLISHED,
                    shard.getTerminalGeneration(schedule.delayMessageId(), 0).status());
            assertEquals(0, shard.quota().pendingMessages());
            assertEquals(result, shard.applySystemMutation(resolve, resolvePosition, keyPair.getPublic()));
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    MessageStatus.PUBLISHED,
                    reopened.getMessage(schedule.delayMessageId()).status());
            assertNull(reopened.getPublishAttempt(attemptId, 42));
            assertEquals(0, reopened.quota().pendingMessages());
        }
    }

    @Test
    void sourceOrderedResolveUncertainTerminalizesPossibleDeliveryAndRetainsObligation() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("system-control-terminal"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 33);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("control-terminal-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("control-terminal")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 1_001);
        final KafkaSourcePosition unknownPosition = position(shardId, 2, 1_002);
        final KafkaSourcePosition resolvePosition = position(shardId, 3, 2_100);
        final byte[] attemptId = Bytes.sha256(Bytes.utf8("control-terminal-attempt"));
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final byte[] owner = AuthorIdentity.owner(
                        Bytes.utf8("deployment"), Bytes.utf8("worker"), 42, Bytes.sha256(Bytes.utf8("lease")))
                .canonicalBytes();
        final TrustedUtcIntervalEvidence observedAt = new TrustedUtcIntervalEvidence(
                1_002,
                1_002,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("clock"),
                1,
                7,
                7,
                Bytes.sha256(Bytes.utf8("control-terminal-proof")),
                0,
                null);
        final byte[] unknownBody = publishOutcomeBody(
                shardId,
                attemptId,
                3,
                4,
                StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                new byte[0],
                observedAt.canonicalBytes());
        final SystemMutation unknown = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_OUTCOME,
                9_000,
                publishOutcomeLogicalIdentity(unknownBody),
                unknownBody,
                owner,
                1,
                keyPair.getPrivate());
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final byte[] laneIncarnation = shard.getLane(lane).laneIncarnation();
            final PublishAttemptLedger admission = PublishAttemptLedger.publishing(
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    Bytes.sha256(Bytes.utf8("control-terminal-claim")),
                    42,
                    1,
                    lane,
                    laneIncarnation,
                    Bytes.sha256(Bytes.utf8("control-terminal-owner")),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("control-terminal-prepared")),
                    Bytes.utf8("admission"),
                    admissionPosition.canonicalBytes());
            shard.admitPublishAttempt(admission, admissionPosition);
            assertEquals(
                    StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                    shard.applySystemMutation(unknown, unknownPosition, keyPair.getPublic())
                            .stableCode());
            final ControlRef controlRef = new ControlRef(
                    Bytes.sha256(Bytes.utf8("terminal-operation")), Bytes.sha256(Bytes.utf8("terminal-request")), 5);
            final byte[] body = resolvePossibleDeliveryTerminalBody(
                    shardId,
                    controlRef,
                    lane,
                    laneIncarnation,
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    Bytes.sha256(Bytes.utf8("terminal-ack")));
            final SystemMutation resolve = SystemMutation.signed(
                    shardId,
                    SystemMutationType.RESOLVE_UNCERTAIN,
                    9_000,
                    controlRef.logicalOperationIdentity(SystemMutationType.RESOLVE_UNCERTAIN),
                    body,
                    AuthorIdentity.control(
                                    Bytes.sha256(Bytes.utf8("actor")),
                                    Bytes.sha256(Bytes.utf8("role")),
                                    Bytes.sha256(Bytes.utf8("scope")))
                            .canonicalBytes(),
                    1,
                    keyPair.getPrivate());

            final SystemMutationResult result =
                    shard.applySystemMutation(resolve, resolvePosition, keyPair.getPublic());
            assertEquals(StableCode.DESTINATION_OUTCOME_UNKNOWN, result.stableCode());
            final MessageRecord terminal = shard.getMessage(schedule.delayMessageId());
            assertEquals(MessageStatus.DEAD_LETTER, terminal.status());
            assertEquals(CurrentSendWorkKind.NONE, terminal.runtimeIndex().currentWorkKind());
            assertTrue(terminal.runtimeIndex().possibleDestinationDuplicate());
            assertEquals(1, terminal.runtimeIndex().attemptObligations().size());
            assertEquals(
                    AttemptLedgerState.UNCERTAIN,
                    shard.getPublishAttempt(attemptId, 42).state());
            assertEquals(
                    1,
                    shard.getTerminalGeneration(schedule.delayMessageId(), 0)
                            .openObligations()
                            .size());
            assertEquals(0, shard.quota().pendingMessages());
            assertEquals(0, shard.discoverExpiry(5_000, 10).size());
            assertEquals(result, shard.applySystemMutation(resolve, resolvePosition, keyPair.getPublic()));
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    MessageStatus.DEAD_LETTER,
                    reopened.getMessage(schedule.delayMessageId()).status());
            assertTrue(reopened.getMessage(schedule.delayMessageId())
                    .runtimeIndex()
                    .possibleDestinationDuplicate());
            assertEquals(
                    AttemptLedgerState.UNCERTAIN,
                    reopened.getPublishAttempt(attemptId, 42).state());
            assertEquals(0, reopened.quota().pendingMessages());
        }
    }

    @Test
    void sourceOrderedAdmissionConsumesUncertainRetryBudgetOnlyForTheNewAttempt() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("system-uncertain-admission"));
        final DelayShardConfig shardConfig = new DelayShardConfig(10_000, 1, 20_000, 10, 100, 4, 3, 100, 10_000, 3, 1);
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 29);
        final DestinationLaneId lane = new DestinationLaneId(Bytes.sha256(Bytes.utf8("lane")));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("uncertain-admission")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 1_001);
        final KafkaSourcePosition unknownPosition = position(shardId, 2, 1_002);
        final KafkaSourcePosition retryAdmissionPosition = position(shardId, 3, 3_001);
        final byte[] firstAttemptId = Bytes.sha256(Bytes.utf8("uncertain-admission-first"));
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final byte[] owner = AuthorIdentity.owner(
                        Bytes.utf8("deployment"), Bytes.utf8("worker"), 42, Bytes.sha256(Bytes.utf8("lease")))
                .canonicalBytes();
        final TrustedUtcIntervalEvidence observedAt = new TrustedUtcIntervalEvidence(
                1_002,
                1_002,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("clock"),
                1,
                6,
                6,
                Bytes.sha256(Bytes.utf8("uncertain-admission-proof")),
                0,
                null);
        final byte[] outcomeBody = publishOutcomeBody(
                shardId,
                firstAttemptId,
                3,
                4,
                StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                new byte[0],
                observedAt.canonicalBytes(),
                unknownRetryDecision(StableCode.RECOVERY_FIRST_SEND_UNCERTAIN, 3_000));
        final SystemMutation unknown = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_OUTCOME,
                9_000,
                publishOutcomeLogicalIdentity(outcomeBody),
                outcomeBody,
                owner,
                1,
                keyPair.getPrivate());
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, shardConfig);
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final PublishAttemptLedger firstAdmission = PublishAttemptLedger.publishing(
                    schedule.delayMessageId(),
                    0,
                    firstAttemptId,
                    Bytes.sha256(Bytes.utf8("uncertain-admission-claim")),
                    42,
                    1,
                    lane,
                    LaneRecord.initial(lane, schedulePosition).laneIncarnation(),
                    Bytes.sha256(Bytes.utf8("uncertain-admission-owner")),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("uncertain-admission-prepared")),
                    Bytes.utf8("admission"),
                    admissionPosition.canonicalBytes());
            shard.admitPublishAttempt(firstAdmission, admissionPosition);
            assertEquals(
                    StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                    shard.applySystemMutation(unknown, unknownPosition, keyPair.getPublic())
                            .stableCode());

            final MessageRecord uncertainRetry = shard.getMessage(schedule.delayMessageId());
            final byte[] retryTimelineKey =
                    uncertainRetry.runtimeIndex().timeline().encodedTimelineKey();
            final TimelineWorkRef retryWork = uncertainRetry.runtimeIndex().timeline();
            final Fixture fixture = Fixture.createForSource(
                    shardId,
                    schedule.delayMessageId(),
                    LaneRecord.initial(lane, schedulePosition).laneIncarnation(),
                    retryTimelineKey,
                    3,
                    1,
                    0,
                    GenerationRuntimeIndex.obligationSetDigest(
                            uncertainRetry.runtimeIndex().attemptObligations()),
                    retryWork.semanticWorkDigest(),
                    2,
                    uncertainRetry.stateVersion());
            final SystemMutation retryAdmission = SystemMutation.signed(
                    shardId,
                    SystemMutationType.PUBLISH_ADMISSION,
                    9_000,
                    PublishAdmissionBody.decode(fixture.body()).publishAttemptId(),
                    fixture.body(),
                    fixture.owner(),
                    1,
                    keyPair.getPrivate());

            final SystemMutationResult result =
                    shard.applySystemMutation(retryAdmission, retryAdmissionPosition, keyPair.getPublic());

            assertEquals(StableCode.OK, result.stableCode());
            final MessageRecord publishing = shard.getMessage(schedule.delayMessageId());
            assertEquals(MessageStatus.PUBLISHING, publishing.status());
            assertEquals(
                    GenerationAggregateState.UNCERTAIN,
                    publishing.runtimeIndex().aggregateState());
            assertEquals(
                    CurrentSendWorkKind.PUBLISHING, publishing.runtimeIndex().currentWorkKind());
            assertEquals(2, publishing.runtimeIndex().admissionsUsed());
            assertEquals(1, publishing.runtimeIndex().uncertainRetryAdmissionsUsed());
            assertEquals(2, publishing.runtimeIndex().attemptObligations().size());
            assertEquals(
                    AttemptLedgerState.UNCERTAIN,
                    shard.getPublishAttempt(firstAttemptId, 42).state());
            final PublishAdmissionBody admitted = PublishAdmissionBody.decode(fixture.body());
            assertEquals(
                    AttemptLedgerState.PUBLISHING,
                    shard.getPublishAttempt(admitted.publishAttemptId(), 7).state());
            assertEquals(result, shard.getSystemMutationResult(retryAdmission.systemMutationId()));
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, shardConfig);
            final MessageRecord publishing = reopened.getMessage(schedule.delayMessageId());
            assertEquals(MessageStatus.PUBLISHING, publishing.status());
            assertEquals(2, publishing.runtimeIndex().admissionsUsed());
            assertEquals(1, publishing.runtimeIndex().uncertainRetryAdmissionsUsed());
            assertEquals(2, publishing.runtimeIndex().attemptObligations().size());
        }
    }

    @Test
    void sourceOrderedEvidenceResolutionClosesUncertainAttempt() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("system-evidence-resolution"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 19);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("evidence-resolution-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("evidence")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 1_001);
        final KafkaSourcePosition unknownPosition = position(shardId, 2, 1_002);
        final byte[] attemptId = Bytes.sha256(Bytes.utf8("system-resolution-attempt"));
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final byte[] owner = AuthorIdentity.owner(
                        Bytes.utf8("deployment"), Bytes.utf8("worker"), 42, Bytes.sha256(Bytes.utf8("lease")))
                .canonicalBytes();
        final TrustedUtcIntervalEvidence unknownObserved = new TrustedUtcIntervalEvidence(
                1_002,
                1_002,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("clock"),
                1,
                2,
                2,
                Bytes.sha256(Bytes.utf8("unknown-proof")),
                0,
                null);
        final byte[] unknownBody = publishOutcomeBody(
                shardId,
                attemptId,
                3,
                4,
                StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                new byte[0],
                unknownObserved.canonicalBytes());
        final SystemMutation unknown = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_OUTCOME,
                9_000,
                publishOutcomeLogicalIdentity(unknownBody),
                unknownBody,
                owner,
                1,
                keyPair.getPrivate());
        final byte[] resolutionBody = evidenceResolutionBody(
                shardId,
                attemptId,
                StableCode.OK,
                1,
                0,
                new TrustedUtcIntervalEvidence(
                                1_003,
                                1_003,
                                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                                Bytes.utf8("clock"),
                                1,
                                3,
                                3,
                                Bytes.sha256(Bytes.utf8("resolution-proof")),
                                0,
                                null)
                        .canonicalBytes());
        final byte[] service = AuthorIdentity.service(Bytes.utf8("evidence-service"), Bytes.utf8("run"), 1)
                .canonicalBytes();
        final byte[] mismatchedResolutionBody = evidenceResolutionBody(
                shardId,
                attemptId,
                StableCode.OK,
                1,
                0,
                new TrustedUtcIntervalEvidence(
                                1_003,
                                1_003,
                                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                                Bytes.utf8("clock"),
                                1,
                                3,
                                3,
                                Bytes.sha256(Bytes.utf8("resolution-proof-mismatch")),
                                0,
                                null)
                        .canonicalBytes(),
                chargeVectorWithActiveMessages(1));
        final SystemMutation mismatchedResolution = SystemMutation.signed(
                shardId,
                SystemMutationType.EVIDENCE_RESOLUTION,
                9_000,
                evidenceResolutionLogicalIdentity(mismatchedResolutionBody),
                mismatchedResolutionBody,
                service,
                1,
                keyPair.getPrivate());
        final SystemMutation resolution = SystemMutation.signed(
                shardId,
                SystemMutationType.EVIDENCE_RESOLUTION,
                9_000,
                evidenceResolutionLogicalIdentity(resolutionBody),
                resolutionBody,
                service,
                1,
                keyPair.getPrivate());
        final SystemMutation wrongIdentityResolution = SystemMutation.signed(
                shardId,
                SystemMutationType.EVIDENCE_RESOLUTION,
                9_000,
                Bytes.sha256(Bytes.utf8("wrong-evidence-resolution-identity")),
                resolutionBody,
                service,
                1,
                keyPair.getPrivate());
        final KafkaSourcePosition wrongIdentityResolutionPosition = position(shardId, 3, 1_003);
        final KafkaSourcePosition mismatchedResolutionPosition = position(shardId, 4, 1_004);
        final KafkaSourcePosition resolutionPositionAfterMismatch = position(shardId, 5, 1_005);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final PublishAttemptLedger admission = PublishAttemptLedger.publishing(
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    Bytes.sha256(Bytes.utf8("claim")),
                    42,
                    1,
                    lane,
                    new byte[16],
                    Bytes.sha256(Bytes.utf8("owner")),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("prepared")),
                    Bytes.utf8("admission"),
                    admissionPosition.canonicalBytes());
            shard.admitPublishAttempt(admission, admissionPosition);
            assertEquals(
                    StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                    shard.applySystemMutation(unknown, unknownPosition, keyPair.getPublic())
                            .stableCode());
            assertEquals(
                    MessageStatus.UNCERTAIN,
                    shard.getMessage(schedule.delayMessageId()).status());

            final SystemMutationResult wrongIdentity = shard.applySystemMutation(
                    wrongIdentityResolution, wrongIdentityResolutionPosition, keyPair.getPublic());
            assertEquals(ApplyStatus.REJECTED, wrongIdentity.applyStatus());
            assertEquals(StableCode.UNAUTHORIZED_SYSTEM_MUTATION, wrongIdentity.stableCode());
            assertEquals(
                    MessageStatus.UNCERTAIN,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertNotNull(shard.findOpenPublishAttempt(attemptId));

            final SystemMutationResult mismatched =
                    shard.applySystemMutation(mismatchedResolution, mismatchedResolutionPosition, keyPair.getPublic());
            assertEquals(ApplyStatus.REJECTED, mismatched.applyStatus());
            assertEquals(StableCode.STALE_SYSTEM_MUTATION, mismatched.stableCode());
            assertEquals(
                    MessageStatus.UNCERTAIN,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertNotNull(shard.findOpenPublishAttempt(attemptId));

            final SystemMutationResult result =
                    shard.applySystemMutation(resolution, resolutionPositionAfterMismatch, keyPair.getPublic());

            assertEquals(StableCode.OK, result.stableCode());
            assertEquals(
                    MessageStatus.PUBLISHED,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertEquals(
                    MessageStatus.PUBLISHED,
                    shard.getTerminalGeneration(schedule.delayMessageId(), 0).status());
            assertNull(shard.findOpenPublishAttempt(attemptId));
            assertEquals(result, shard.getSystemMutationResult(resolution.systemMutationId()));
        }
    }

    @Test
    void sourceOrderedEvidenceResolutionRequeuesVerifiedNotPublishedAttempt() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("system-evidence-retry"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 20);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("evidence-retry-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("evidence-retry")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 1_001);
        final KafkaSourcePosition unknownPosition = position(shardId, 2, 1_002);
        final KafkaSourcePosition resolutionPosition = position(shardId, 3, 2_002);
        final byte[] attemptId = Bytes.sha256(Bytes.utf8("system-resolution-retry-attempt"));
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final byte[] owner = AuthorIdentity.owner(
                        Bytes.utf8("deployment"), Bytes.utf8("worker"), 42, Bytes.sha256(Bytes.utf8("lease")))
                .canonicalBytes();
        final TrustedUtcIntervalEvidence unknownObserved = new TrustedUtcIntervalEvidence(
                1_002,
                1_002,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("clock"),
                1,
                2,
                2,
                Bytes.sha256(Bytes.utf8("unknown-retry-proof")),
                0,
                null);
        final byte[] unknownBody = publishOutcomeBody(
                shardId,
                attemptId,
                3,
                4,
                StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                new byte[0],
                unknownObserved.canonicalBytes());
        final SystemMutation unknown = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_OUTCOME,
                9_000,
                publishOutcomeLogicalIdentity(unknownBody),
                unknownBody,
                owner,
                1,
                keyPair.getPrivate());
        final byte[] resolutionBody = evidenceResolutionBody(
                shardId,
                attemptId,
                StableCode.DESTINATION_DEFINITIVE_RETRIABLE,
                2,
                1,
                new TrustedUtcIntervalEvidence(
                                2_002,
                                2_002,
                                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                                Bytes.utf8("clock"),
                                1,
                                3,
                                3,
                                Bytes.sha256(Bytes.utf8("resolution-retry-proof")),
                                0,
                                null)
                        .canonicalBytes());
        final byte[] service = AuthorIdentity.service(Bytes.utf8("evidence-service"), Bytes.utf8("run"), 1)
                .canonicalBytes();
        final SystemMutation resolution = SystemMutation.signed(
                shardId,
                SystemMutationType.EVIDENCE_RESOLUTION,
                9_000,
                evidenceResolutionLogicalIdentity(resolutionBody),
                resolutionBody,
                service,
                1,
                keyPair.getPrivate());
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final PublishAttemptLedger admission = PublishAttemptLedger.publishing(
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    Bytes.sha256(Bytes.utf8("claim")),
                    42,
                    1,
                    lane,
                    new byte[16],
                    Bytes.sha256(Bytes.utf8("owner")),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("prepared")),
                    Bytes.utf8("admission"),
                    admissionPosition.canonicalBytes());
            shard.admitPublishAttempt(admission, admissionPosition);
            assertEquals(
                    StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                    shard.applySystemMutation(unknown, unknownPosition, keyPair.getPublic())
                            .stableCode());

            final SystemMutationResult result =
                    shard.applySystemMutation(resolution, resolutionPosition, keyPair.getPublic());

            assertEquals(StableCode.DESTINATION_DEFINITIVE_RETRIABLE, result.stableCode());
            assertEquals(
                    MessageStatus.SCHEDULED,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertEquals(2_002, shard.getMessage(schedule.delayMessageId()).retryEligibilityAtEpochMs());
            assertNull(shard.findOpenPublishAttempt(attemptId));
            assertEquals(1, shard.discoverDue(2_002, 10).size());
        }
    }

    @Test
    void sourceOrderedPublishSuccessUsesEvidenceAndClosesAttempt() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("system-outcome-published"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 14);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("published-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("published")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 1_001);
        final KafkaSourcePosition outcomePosition = position(shardId, 2, 1_002);
        final KafkaSourcePosition validOutcomePosition = position(shardId, 3, 1_003);
        final byte[] attemptId = Bytes.sha256(Bytes.utf8("system-published-attempt"));
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final byte[] owner = AuthorIdentity.owner(
                        Bytes.utf8("deployment"), Bytes.utf8("worker"), 7, Bytes.sha256(Bytes.utf8("lease")))
                .canonicalBytes();
        final TrustedUtcIntervalEvidence observedAt = new TrustedUtcIntervalEvidence(
                1_002,
                1_002,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("clock"),
                1,
                3,
                3,
                Bytes.sha256(Bytes.utf8("published-proof")),
                0,
                null);
        final byte[] body = publishOutcomeBody(
                shardId, attemptId, 1, 0, StableCode.OK, nestedPlaceholder(), observedAt.canonicalBytes());
        final PublishOutcomeBody parsedOutcome = PublishOutcomeBody.decode(body);
        assertEquals(1, parsedOutcome.retryDecision().kind());
        assertEquals(1, parsedOutcome.retryDecision().completedAttemptNo());
        final SystemMutation mutation = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_OUTCOME,
                9_000,
                publishOutcomeLogicalIdentity(body),
                body,
                owner,
                1,
                keyPair.getPrivate());
        final SystemMutation wrongIdentity = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_OUTCOME,
                9_000,
                Bytes.sha256(Bytes.utf8("wrong-publish-outcome-identity")),
                body,
                owner,
                1,
                keyPair.getPrivate());
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final PublishAttemptLedger admission = PublishAttemptLedger.publishing(
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    Bytes.sha256(Bytes.utf8("claim")),
                    7,
                    1,
                    lane,
                    new byte[16],
                    Bytes.sha256(Bytes.utf8("owner")),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("prepared")),
                    Bytes.utf8("admission"),
                    admissionPosition.canonicalBytes());
            shard.admitPublishAttempt(admission, admissionPosition);

            final SystemMutationResult rejected =
                    shard.applySystemMutation(wrongIdentity, outcomePosition, keyPair.getPublic());
            assertEquals(ApplyStatus.REJECTED, rejected.applyStatus());
            assertEquals(StableCode.UNAUTHORIZED_SYSTEM_MUTATION, rejected.stableCode());
            assertEquals(
                    MessageStatus.PUBLISHING,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertEquals(
                    AttemptLedgerState.PUBLISHING,
                    shard.findOpenPublishAttempt(attemptId).state());

            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(mutation, validOutcomePosition, keyPair.getPublic())
                            .stableCode());
            assertEquals(
                    MessageStatus.PUBLISHED,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertNull(shard.findOpenPublishAttempt(attemptId));
        }
    }

    @Test
    void sourceOrderedNotPublishedRetriableClosesAttemptAndRequeuesBestEffortWork() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("system-outcome-retry"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 16);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("retry-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("retry")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 1_001);
        final KafkaSourcePosition outcomePosition = position(shardId, 2, 2_002);
        final byte[] attemptId = Bytes.sha256(Bytes.utf8("system-retry-attempt"));
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final byte[] owner = AuthorIdentity.owner(
                        Bytes.utf8("deployment"), Bytes.utf8("worker"), 42, Bytes.sha256(Bytes.utf8("lease")))
                .canonicalBytes();
        final byte[] body =
                publishNotPublishedBody(shardId, attemptId, 1, StableCode.DESTINATION_DEFINITIVE_RETRIABLE, 2_002);
        final SystemMutation mutation = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_OUTCOME,
                9_000,
                publishOutcomeLogicalIdentity(body),
                body,
                owner,
                1,
                keyPair.getPrivate());
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final PublishAttemptLedger admission = PublishAttemptLedger.publishing(
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    Bytes.sha256(Bytes.utf8("claim")),
                    42,
                    1,
                    lane,
                    new byte[16],
                    Bytes.sha256(Bytes.utf8("owner")),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("prepared")),
                    Bytes.utf8("admission"),
                    admissionPosition.canonicalBytes());
            shard.admitPublishAttempt(admission, admissionPosition);
            assertEquals(
                    1,
                    shard.getMessage(schedule.delayMessageId()).runtimeIndex().admissionsUsed());

            final SystemMutationResult result =
                    shard.applySystemMutation(mutation, outcomePosition, keyPair.getPublic());

            assertEquals(StableCode.DESTINATION_DEFINITIVE_RETRIABLE, result.stableCode());
            assertEquals(
                    MessageStatus.SCHEDULED,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertEquals(2_002, shard.getMessage(schedule.delayMessageId()).retryEligibilityAtEpochMs());
            assertEquals(
                    1,
                    shard.getMessage(schedule.delayMessageId()).runtimeIndex().admissionsUsed());
            assertEquals(
                    2,
                    shard.getMessage(schedule.delayMessageId())
                            .runtimeIndex()
                            .timeline()
                            .candidateAttemptNo());
            assertNull(shard.findOpenPublishAttempt(attemptId));
            assertEquals(0, shard.discoverDue(2_001, 10).size());
            assertEquals(1, shard.discoverDue(2_002, 10).size());
            assertEquals(result, shard.getSystemMutationResult(mutation.systemMutationId()));
        }
    }

    @Test
    void closedLaneNotPublishedOutcomeTerminalizesWithoutRetry() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("system-outcome-closed-lane"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 70);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("closed-outcome-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("closed-outcome")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 1_001);
        final KafkaSourcePosition closePosition = position(shardId, 2, 1_002);
        final KafkaSourcePosition outcomePosition = position(shardId, 3, 1_003);
        final byte[] attemptId = Bytes.sha256(Bytes.utf8("closed-outcome-attempt"));
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final byte[] owner = AuthorIdentity.owner(
                        Bytes.utf8("deployment"), Bytes.utf8("worker"), 42, Bytes.sha256(Bytes.utf8("lease")))
                .canonicalBytes();
        final byte[] outcomeBody =
                publishNotPublishedBody(shardId, attemptId, 1, StableCode.DESTINATION_DEFINITIVE_RETRIABLE, 2_002);
        final SystemMutation outcome = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_OUTCOME,
                9_000,
                publishOutcomeLogicalIdentity(outcomeBody),
                outcomeBody,
                owner,
                1,
                keyPair.getPrivate());
        final AuthorIdentity control = AuthorIdentity.control(
                Bytes.sha256(Bytes.utf8("closed-actor")),
                Bytes.sha256(Bytes.utf8("closed-roles")),
                Bytes.sha256(Bytes.utf8("closed-scope")));
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final PublishAttemptLedger admission = PublishAttemptLedger.publishing(
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    Bytes.sha256(Bytes.utf8("claim")),
                    42,
                    1,
                    lane,
                    new byte[16],
                    Bytes.sha256(Bytes.utf8("owner")),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("prepared")),
                    Bytes.utf8("admission"),
                    admissionPosition.canonicalBytes());
            shard.admitPublishAttempt(admission, admissionPosition);

            final LaneRecord beforeClose = shard.getLane(lane);
            final ControlRef closeRef = new ControlRef(
                    Bytes.sha256(Bytes.utf8("closed-close-op")), Bytes.sha256(Bytes.utf8("closed-close-request")), 0);
            final byte[] closeBody = applyShardControlBody(
                    shardId, closeRef, 11, lane, beforeClose.laneIncarnation(), beforeClose.laneControlVersion());
            final SystemMutation close = SystemMutation.signed(
                    shardId,
                    SystemMutationType.APPLY_SHARD_CONTROL,
                    9_000,
                    closeRef.logicalOperationIdentity(11),
                    closeBody,
                    control.canonicalBytes(),
                    1,
                    keyPair.getPrivate());
            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(close, closePosition, keyPair.getPublic())
                            .stableCode());

            final SystemMutationResult result =
                    shard.applySystemMutation(outcome, outcomePosition, keyPair.getPublic());
            assertEquals(StableCode.LANE_CLOSED_AFTER_ADMISSION_NOT_PUBLISHED, result.stableCode());
            assertEquals(
                    MessageStatus.DEAD_LETTER,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertEquals(
                    StableCode.LANE_CLOSED_AFTER_ADMISSION_NOT_PUBLISHED,
                    shard.getTerminalGeneration(schedule.delayMessageId(), 0).terminalCode());
            assertNull(shard.findOpenPublishAttempt(attemptId));
            assertEquals(0, shard.quota().pendingMessages());
            assertEquals(0, shard.discoverDue(10_000, 10).size());
        }
    }

    @Test
    void closedLaneUnknownOutcomeKeepsUncertainWithoutRetryTimeline() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("system-unknown-closed-lane"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 71);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("closed-unknown-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("closed-unknown")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 1_001);
        final KafkaSourcePosition closePosition = position(shardId, 2, 1_002);
        final KafkaSourcePosition outcomePosition = position(shardId, 3, 1_003);
        final byte[] attemptId = Bytes.sha256(Bytes.utf8("closed-unknown-attempt"));
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final byte[] owner = AuthorIdentity.owner(
                        Bytes.utf8("deployment"), Bytes.utf8("worker"), 42, Bytes.sha256(Bytes.utf8("lease")))
                .canonicalBytes();
        final TrustedUtcIntervalEvidence observedAt = new TrustedUtcIntervalEvidence(
                1_003,
                1_003,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("clock"),
                1,
                6,
                6,
                Bytes.sha256(Bytes.utf8("closed-unknown-proof")),
                0,
                null);
        final byte[] unknownBody = publishOutcomeBody(
                shardId,
                attemptId,
                3,
                4,
                StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                new byte[0],
                observedAt.canonicalBytes());
        final SystemMutation unknown = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_OUTCOME,
                9_000,
                publishOutcomeLogicalIdentity(unknownBody),
                unknownBody,
                owner,
                1,
                keyPair.getPrivate());
        final AuthorIdentity control = AuthorIdentity.control(
                Bytes.sha256(Bytes.utf8("unknown-closed-actor")),
                Bytes.sha256(Bytes.utf8("unknown-closed-roles")),
                Bytes.sha256(Bytes.utf8("unknown-closed-scope")));
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final PublishAttemptLedger admission = PublishAttemptLedger.publishing(
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    Bytes.sha256(Bytes.utf8("claim")),
                    42,
                    1,
                    lane,
                    new byte[16],
                    Bytes.sha256(Bytes.utf8("owner")),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("prepared")),
                    Bytes.utf8("admission"),
                    admissionPosition.canonicalBytes());
            shard.admitPublishAttempt(admission, admissionPosition);

            final LaneRecord beforeClose = shard.getLane(lane);
            final ControlRef closeRef = new ControlRef(
                    Bytes.sha256(Bytes.utf8("unknown-close-op")), Bytes.sha256(Bytes.utf8("unknown-close-request")), 0);
            final byte[] closeBody = applyShardControlBody(
                    shardId, closeRef, 11, lane, beforeClose.laneIncarnation(), beforeClose.laneControlVersion());
            final SystemMutation close = SystemMutation.signed(
                    shardId,
                    SystemMutationType.APPLY_SHARD_CONTROL,
                    9_000,
                    closeRef.logicalOperationIdentity(11),
                    closeBody,
                    control.canonicalBytes(),
                    1,
                    keyPair.getPrivate());
            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(close, closePosition, keyPair.getPublic())
                            .stableCode());

            final SystemMutationResult result =
                    shard.applySystemMutation(unknown, outcomePosition, keyPair.getPublic());
            assertEquals(StableCode.RECOVERY_FIRST_SEND_UNCERTAIN, result.stableCode());
            assertEquals(
                    MessageStatus.UNCERTAIN,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertEquals(
                    CurrentSendWorkKind.NONE,
                    shard.getMessage(schedule.delayMessageId()).runtimeIndex().currentWorkKind());
            assertEquals(
                    AttemptLedgerState.UNCERTAIN,
                    shard.getPublishAttempt(attemptId, 42).state());
            assertEquals(0, shard.discoverDue(10_000, 10).size());
        }
    }

    @Test
    void sourceOrderedNotPublishedPermanentClosesGenerationAndReleasesQuota() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("system-outcome-permanent"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 17);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("permanent-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("permanent")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 1_001);
        final KafkaSourcePosition outcomePosition = position(shardId, 2, 2_002);
        final byte[] attemptId = Bytes.sha256(Bytes.utf8("system-permanent-attempt"));
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final byte[] owner = AuthorIdentity.owner(
                        Bytes.utf8("deployment"), Bytes.utf8("worker"), 42, Bytes.sha256(Bytes.utf8("lease")))
                .canonicalBytes();
        final byte[] body =
                publishNotPublishedBody(shardId, attemptId, 2, StableCode.DESTINATION_DEFINITIVE_PERMANENT, -1);
        final PublishOutcomeBody parsed = PublishOutcomeBody.decode(body);
        assertEquals(3, parsed.retryDecision().kind());
        assertEquals(1, parsed.retryDecision().completedAttemptNo());
        assertEquals(5_000, parsed.retryDecision().retryDeadline());
        assertFalse(parsed.retryDecision().hasNextRetryAt());
        final SystemMutation mutation = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_OUTCOME,
                9_000,
                publishOutcomeLogicalIdentity(body),
                body,
                owner,
                1,
                keyPair.getPrivate());
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final PublishAttemptLedger admission = PublishAttemptLedger.publishing(
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    Bytes.sha256(Bytes.utf8("claim")),
                    42,
                    1,
                    lane,
                    new byte[16],
                    Bytes.sha256(Bytes.utf8("owner")),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("prepared")),
                    Bytes.utf8("admission"),
                    admissionPosition.canonicalBytes());
            shard.admitPublishAttempt(admission, admissionPosition);

            final SystemMutationResult result =
                    shard.applySystemMutation(mutation, outcomePosition, keyPair.getPublic());

            assertEquals(StableCode.DESTINATION_DEFINITIVE_PERMANENT, result.stableCode());
            assertEquals(
                    MessageStatus.DEAD_LETTER,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertEquals(
                    StableCode.DESTINATION_DEFINITIVE_PERMANENT,
                    shard.getTerminalGeneration(schedule.delayMessageId(), 0).terminalCode());
            assertNull(shard.findOpenPublishAttempt(attemptId));
            assertEquals(0, shard.quota().pendingMessages());
            assertEquals(0, shard.discoverDue(10_000, 10).size());
        }
    }

    @Test
    void sourceOrderedNotPublishedLaneUnavailableBlocksLaneAndKeepsRetryTimeline() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("system-outcome-lane"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 18);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("lane-unavailable"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("lane")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 1_001);
        final KafkaSourcePosition outcomePosition = position(shardId, 2, 2_002);
        final byte[] attemptId = Bytes.sha256(Bytes.utf8("system-lane-attempt"));
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final byte[] owner = AuthorIdentity.owner(
                        Bytes.utf8("deployment"), Bytes.utf8("worker"), 42, Bytes.sha256(Bytes.utf8("lease")))
                .canonicalBytes();
        final byte[] body = publishNotPublishedBody(shardId, attemptId, 3, StableCode.CAPABILITY_UNAVAILABLE, 2_002);
        final SystemMutation mutation = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_OUTCOME,
                9_000,
                publishOutcomeLogicalIdentity(body),
                body,
                owner,
                1,
                keyPair.getPrivate());
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final PublishAttemptLedger admission = PublishAttemptLedger.publishing(
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    Bytes.sha256(Bytes.utf8("claim")),
                    42,
                    1,
                    lane,
                    new byte[16],
                    Bytes.sha256(Bytes.utf8("owner")),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("prepared")),
                    Bytes.utf8("admission"),
                    admissionPosition.canonicalBytes());
            shard.admitPublishAttempt(admission, admissionPosition);

            final SystemMutationResult result =
                    shard.applySystemMutation(mutation, outcomePosition, keyPair.getPublic());

            assertEquals(StableCode.CAPABILITY_UNAVAILABLE, result.stableCode());
            assertEquals(RuntimeReadiness.BLOCKED, shard.getLane(lane).runtimeReadiness());
            assertEquals(
                    MessageStatus.SCHEDULED,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertEquals(2_002, shard.getMessage(schedule.delayMessageId()).retryEligibilityAtEpochMs());
            assertNull(shard.findOpenPublishAttempt(attemptId));
            assertEquals(1, shard.discoverDue(2_002, 10).size());
        }
    }

    @Test
    void sourceOrderedPublishAdmissionPersistsAttemptAndMutationResultTogether() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("system-admission"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 15);
        final DelayMessageId messageId = DelayMessageId.random(shardId);
        final DestinationLaneId lane = new DestinationLaneId(Bytes.sha256(Bytes.utf8("lane")));
        final PreparedCommand schedule = PreparedCommand.create(
                shardId,
                com.nereusstream.delay.protocol.CommandId.random(shardId),
                messageId,
                com.nereusstream.delay.protocol.CommandType.SCHEDULE,
                9_000,
                com.nereusstream.delay.protocol.CommandBodies.schedule(
                        new com.nereusstream.delay.protocol.ScheduleIntent(
                                lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("hello"))));
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final byte[] sourceTimelineKey =
                KeyCodec.timelineDue(lane, 2_000, schedulePosition.sourceOrderToken(), messageId, 0);
        final TimelineWorkRef sourceWork = new TimelineWorkRef(
                TimelineWorkKind.INITIAL_SCHEDULE,
                sourceTimelineKey,
                2_000,
                2_000,
                1,
                1,
                false,
                UncertainRetryAuthority.NONE,
                null,
                null);
        final Fixture fixture = Fixture.createForSource(
                shardId,
                messageId,
                LaneRecord.initial(lane, schedulePosition).laneIncarnation(),
                sourceTimelineKey,
                1,
                0,
                0,
                GenerationRuntimeIndex.obligationSetDigest(java.util.List.of()),
                sourceWork.semanticWorkDigest());
        final KafkaSourcePosition wrongIdentityPosition = position(shardId, 1, 2_001);
        final KafkaSourcePosition admissionPosition = position(shardId, 2, 2_002);
        final java.security.KeyPairGenerator keyPairGenerator = java.security.KeyPairGenerator.getInstance("Ed25519");
        final java.security.KeyPair keyPair = keyPairGenerator.generateKeyPair();
        final SystemMutation mutation = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_ADMISSION,
                9_000,
                PublishAdmissionBody.decode(fixture.body()).publishAttemptId(),
                fixture.body(),
                fixture.owner(),
                1,
                keyPair.getPrivate());
        final SystemMutation wrongIdentityMutation = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_ADMISSION,
                9_000,
                Bytes.sha256(Bytes.utf8("wrong-admission-identity")),
                fixture.body(),
                fixture.owner(),
                1,
                keyPair.getPrivate());
        final PublishAdmissionBody parsed = PublishAdmissionBody.decode(fixture.body());
        final SloObjective dueObjective = dueAdmissionObjective();

        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(
                    store,
                    DelayShardConfig.defaults(),
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    dueObjective,
                    new SloObservationOutboxLimits(8, 1L << 20));
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            assertNull(shard.getClaim(parsed.claimId(), 1));

            final SystemMutationResult unauthorized =
                    shard.applySystemMutation(wrongIdentityMutation, wrongIdentityPosition, keyPair.getPublic());
            assertEquals(ApplyStatus.REJECTED, unauthorized.applyStatus());
            assertEquals(StableCode.UNAUTHORIZED_SYSTEM_MUTATION, unauthorized.stableCode());
            assertEquals(MessageStatus.SCHEDULED, shard.getMessage(messageId).status());
            assertNull(shard.findOpenPublishAttempt(parsed.publishAttemptId()));

            final SystemMutationResult result =
                    shard.applySystemMutation(mutation, admissionPosition, keyPair.getPublic());

            assertEquals(StableCode.OK, result.stableCode());
            assertEquals(MessageStatus.PUBLISHING, shard.getMessage(messageId).status());
            final PublishAttemptLedger ledger = shard.findOpenPublishAttempt(parsed.publishAttemptId());
            assertNotNull(ledger);
            assertEquals(AttemptLedgerState.PUBLISHING, ledger.state());
            assertEquals(parsed.descriptor().attemptNo(), ledger.attemptNo());
            assertArrayEquals(fixture.body(), ledger.admissionBytes());
            assertEquals(result, shard.getSystemMutationResult(mutation.systemMutationId()));
            final SloObservationOutboxStore outbox = new SloObservationOutboxStore(store);
            final SloSampleStart expectedStart = SloAuthoritativeStartFactory.dueAdmission(
                    dueObjective,
                    messageId,
                    parsed.generation(),
                    SloPath.ORDINARY_MANAGED,
                    parsed.descriptor().actionAtEpochMs(),
                    Bytes.sha256(parsed.descriptor().canonicalBytes()));
            assertNotNull(outbox.get(expectedStart.sampleId()));
            assertEquals(result, shard.applySystemMutation(mutation, admissionPosition, keyPair.getPublic()));
            assertEquals(1, outbox.scan(10).size());
        }
    }

    @Test
    void dueAdmissionSloCapacityFailureDoesNotBecomeStaleMutation() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("system-admission-slo-capacity"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 18);
        final DelayMessageId messageId = DelayMessageId.random(shardId);
        final DestinationLaneId lane = new DestinationLaneId(Bytes.sha256(Bytes.utf8("lane")));
        final PreparedCommand schedule = PreparedCommand.create(
                shardId,
                com.nereusstream.delay.protocol.CommandId.random(shardId),
                messageId,
                com.nereusstream.delay.protocol.CommandType.SCHEDULE,
                9_000,
                com.nereusstream.delay.protocol.CommandBodies.schedule(
                        new com.nereusstream.delay.protocol.ScheduleIntent(
                                lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("hello"))));
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final byte[] sourceTimelineKey =
                KeyCodec.timelineDue(lane, 2_000, schedulePosition.sourceOrderToken(), messageId, 0);
        final Fixture fixture = Fixture.createForSource(
                shardId,
                messageId,
                LaneRecord.initial(lane, schedulePosition).laneIncarnation(),
                sourceTimelineKey,
                1,
                0,
                0,
                GenerationRuntimeIndex.obligationSetDigest(List.of()),
                new TimelineWorkRef(
                                TimelineWorkKind.INITIAL_SCHEDULE,
                                sourceTimelineKey,
                                2_000,
                                2_000,
                                1,
                                1,
                                false,
                                UncertainRetryAuthority.NONE,
                                null,
                                null)
                        .semanticWorkDigest());
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 2_002);
        final java.security.KeyPairGenerator keyPairGenerator = java.security.KeyPairGenerator.getInstance("Ed25519");
        final java.security.KeyPair keyPair = keyPairGenerator.generateKeyPair();
        final SystemMutation mutation = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_ADMISSION,
                9_000,
                PublishAdmissionBody.decode(fixture.body()).publishAttemptId(),
                fixture.body(),
                fixture.owner(),
                1,
                keyPair.getPrivate());
        final PublishAdmissionBody parsed = PublishAdmissionBody.decode(fixture.body());
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(
                    store,
                    DelayShardConfig.defaults(),
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    null,
                    dueAdmissionObjective(),
                    new SloObservationOutboxLimits(8, 1));
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);

            assertThrows(
                    IllegalStateException.class,
                    () -> shard.applySystemMutation(mutation, admissionPosition, keyPair.getPublic()));
            assertEquals(schedulePosition, shard.lastAppliedSourcePosition());
            assertNull(shard.getSystemMutationResult(mutation.systemMutationId()));
            assertNull(shard.findOpenPublishAttempt(parsed.publishAttemptId()));
            assertEquals(MessageStatus.SCHEDULED, shard.getMessage(messageId).status());
        }
    }

    @Test
    void admissionOutcomeReserveGatesAndThenReleasesFromDurableUsage() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("admission-outcome-reserve"));
        final DelayShardConfig shardConfig =
                new DelayShardConfig(10_000, 1, 20_000, 10, 100, 4, 3, 100, 10_000, 10, 0, 1, 1);
        assertEquals(1, shardConfig.maxOutcomeReserveBytes());
        assertEquals(1, shardConfig.maxOutcomeReserveRecords());
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 16);
        final DelayMessageId messageId = DelayMessageId.random(shardId);
        final DestinationLaneId lane = new DestinationLaneId(Bytes.sha256(Bytes.utf8("lane")));
        final PreparedCommand schedule = PreparedCommand.create(
                shardId,
                com.nereusstream.delay.protocol.CommandId.random(shardId),
                messageId,
                com.nereusstream.delay.protocol.CommandType.SCHEDULE,
                9_000,
                com.nereusstream.delay.protocol.CommandBodies.schedule(
                        new com.nereusstream.delay.protocol.ScheduleIntent(
                                lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("reserve"))));
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final byte[] sourceTimelineKey =
                KeyCodec.timelineDue(lane, 2_000, schedulePosition.sourceOrderToken(), messageId, 0);
        final TimelineWorkRef sourceWork = new TimelineWorkRef(
                TimelineWorkKind.INITIAL_SCHEDULE,
                sourceTimelineKey,
                2_000,
                2_000,
                1,
                1,
                false,
                UncertainRetryAuthority.NONE,
                null,
                null);
        final Fixture fixture = Fixture.createForSource(
                shardId,
                messageId,
                LaneRecord.initial(lane, schedulePosition).laneIncarnation(),
                sourceTimelineKey,
                1,
                0,
                0,
                GenerationRuntimeIndex.obligationSetDigest(List.of()),
                sourceWork.semanticWorkDigest());
        final byte[] chargedBody = replaceAdmissionCharge(fixture.body(), 2, 2);
        assertEquals(2, PublishAdmissionBody.decode(chargedBody).chargeVector().resultRecords());
        assertEquals(2, PublishAdmissionBody.decode(chargedBody).chargeVector().resultBytes());
        assertFalse(OutcomeReserveUsage.empty()
                .fits(
                        OutcomeReserveUsage.from(
                                PublishAdmissionBody.decode(chargedBody).chargeVector()),
                        1,
                        1));
        final KeyPairGenerator keyPairGenerator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = keyPairGenerator.generateKeyPair();
        final SystemMutation mutation = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_ADMISSION,
                9_000,
                PublishAdmissionBody.decode(chargedBody).publishAttemptId(),
                chargedBody,
                fixture.owner(),
                1,
                keyPair.getPrivate());
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 2_001);

        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, shardConfig);
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final SystemMutationResult gated =
                    shard.applySystemMutation(mutation, admissionPosition, keyPair.getPublic());
            assertEquals(StableCode.ADMISSION_CAPACITY_GATED, gated.stableCode());
            assertEquals(MessageStatus.SCHEDULED, shard.getMessage(messageId).status());
            assertNull(shard.findOpenPublishAttempt(
                    PublishAdmissionBody.decode(chargedBody).publishAttemptId()));
            assertEquals(OutcomeReserveUsage.empty(), shard.outcomeReserve());
            assertEquals(admissionPosition, shard.lastAppliedSourcePosition());
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            assertEquals(OutcomeReserveUsage.empty(), new DelayShard(store, shardConfig).outcomeReserve());
        }
    }

    @Test
    void admissionOutcomeReserveGateRevokesLiveClaimWithoutConsumingAttempt() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("admission-outcome-claim-gate"));
        final DelayShardConfig shardConfig =
                new DelayShardConfig(10_000, 1, 20_000, 10, 100, 4, 3, 100, 10_000, 10, 0, 1, 1);
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 18);
        final DelayMessageId messageId = DelayMessageId.random(shardId);
        final DestinationLaneId lane = new DestinationLaneId(Bytes.sha256(Bytes.utf8("lane")));
        final PreparedCommand schedule = PreparedCommand.create(
                shardId,
                com.nereusstream.delay.protocol.CommandId.random(shardId),
                messageId,
                com.nereusstream.delay.protocol.CommandType.SCHEDULE,
                9_000,
                com.nereusstream.delay.protocol.CommandBodies.schedule(
                        new com.nereusstream.delay.protocol.ScheduleIntent(
                                lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("claim-gate"))));
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final byte[] sourceTimelineKey =
                KeyCodec.timelineDue(lane, 2_000, schedulePosition.sourceOrderToken(), messageId, 0);
        final TimelineWorkRef sourceWork = new TimelineWorkRef(
                TimelineWorkKind.INITIAL_SCHEDULE,
                sourceTimelineKey,
                2_000,
                2_000,
                1,
                1,
                false,
                UncertainRetryAuthority.NONE,
                null,
                null);
        final Fixture fixture = Fixture.createForSource(
                shardId,
                messageId,
                LaneRecord.initial(lane, schedulePosition).laneIncarnation(),
                sourceTimelineKey,
                1,
                0,
                0,
                GenerationRuntimeIndex.obligationSetDigest(List.of()),
                sourceWork.semanticWorkDigest());
        final KeyPairGenerator keyPairGenerator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = keyPairGenerator.generateKeyPair();
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 2_001);

        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, shardConfig);
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final AuthorIdentity owner = AuthorIdentity.decode(fixture.owner());
            final PublishAdmissionBody fixtureAdmission = PublishAdmissionBody.decode(fixture.body());
            final ClaimRecord claim = shard.claimForPublish(
                    messageId, owner, 3_000, fixtureAdmission.descriptor().materializationBytes(), chargeVector());
            final byte[] claimBody = replaceAdmissionClaim(
                    fixture.body(), claim, store.metadata().storeIncarnation());
            final byte[] chargedBody = replaceAdmissionCharge(claimBody, 2, 2);
            final PublishAdmissionBody admissionBody = PublishAdmissionBody.decode(chargedBody);
            final SystemMutation mutation = SystemMutation.signed(
                    shardId,
                    SystemMutationType.PUBLISH_ADMISSION,
                    9_000,
                    PublishAdmissionBody.decode(chargedBody).publishAttemptId(),
                    chargedBody,
                    fixture.owner(),
                    1,
                    keyPair.getPrivate());

            assertEquals(MessageStatus.CLAIMED, shard.getMessage(messageId).status());
            assertEquals(
                    StableCode.ADMISSION_CAPACITY_GATED,
                    shard.applySystemMutation(mutation, admissionPosition, keyPair.getPublic())
                            .stableCode());
            final MessageRecord restored = shard.getMessage(messageId);
            assertEquals(MessageStatus.SCHEDULED, restored.status());
            assertEquals(0, restored.runtimeIndex().admissionsUsed());
            assertEquals(CurrentSendWorkKind.TIMELINE, restored.runtimeIndex().currentWorkKind());
            assertNull(shard.getClaim(claim.claimId(), owner.generation()));
            assertNull(shard.findOpenPublishAttempt(admissionBody.publishAttemptId()));
            assertNotNull(store.getValue(
                    ColumnFamily.TIMELINE,
                    KeyCodec.timelineDue(lane, 2_000, schedulePosition.sourceOrderToken(), messageId, 0),
                    1));
            assertEquals(1, shard.discoverReady(10_000, 10).size());
            assertEquals(OutcomeReserveUsage.empty(), shard.outcomeReserve());
        }
    }

    @Test
    void publishAdmissionTimingFailureRevokesMatchingClaimBeforePersistingStaleMutation() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("admission-timing-claim"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 19);
        final DelayMessageId messageId = DelayMessageId.random(shardId);
        final DestinationLaneId lane = new DestinationLaneId(Bytes.sha256(Bytes.utf8("lane")));
        final PreparedCommand schedule = PreparedCommand.create(
                shardId,
                com.nereusstream.delay.protocol.CommandId.random(shardId),
                messageId,
                com.nereusstream.delay.protocol.CommandType.SCHEDULE,
                9_000,
                com.nereusstream.delay.protocol.CommandBodies.schedule(
                        new com.nereusstream.delay.protocol.ScheduleIntent(
                                lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("timing-claim"))));
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 2_001);
        final KeyPairGenerator keyPairGenerator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = keyPairGenerator.generateKeyPair();

        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final Fixture fixture = Fixture.createForSource(
                    shardId,
                    messageId,
                    shard.getLane(lane).laneIncarnation(),
                    KeyCodec.timelineDue(lane, 2_000, schedulePosition.sourceOrderToken(), messageId, 0),
                    1,
                    0,
                    0,
                    Bytes.sha256(Bytes.utf8("obligations")),
                    Bytes.sha256(Bytes.utf8("semantic")),
                    1,
                    1,
                    1_500);
            final PublishAdmissionBody fixtureAdmission = PublishAdmissionBody.decode(fixture.body());
            final AuthorIdentity owner = AuthorIdentity.decode(fixture.owner());
            final ClaimRecord claim = shard.claimForPublish(
                    messageId, owner, 3_000, fixtureAdmission.descriptor().materializationBytes(), chargeVector());
            final byte[] claimBody = replaceAdmissionClaim(
                    fixture.body(), claim, store.metadata().storeIncarnation());
            final PublishAdmissionBody admissionBody = PublishAdmissionBody.decode(claimBody);
            final SystemMutation mutation = SystemMutation.signed(
                    shardId,
                    SystemMutationType.PUBLISH_ADMISSION,
                    9_000,
                    PublishAdmissionBody.decode(claimBody).publishAttemptId(),
                    claimBody,
                    fixture.owner(),
                    1,
                    keyPair.getPrivate());

            assertEquals(
                    MessageStatus.CLAIMED, shard.getMessage(fixture.messageId()).status());
            assertEquals(
                    StableCode.STALE_SYSTEM_MUTATION,
                    shard.applySystemMutation(mutation, admissionPosition, keyPair.getPublic())
                            .stableCode());
            assertEquals(
                    MessageStatus.SCHEDULED,
                    shard.getMessage(fixture.messageId()).status());
            assertNull(shard.getClaim(claim.claimId(), owner.generation()));
            assertNull(shard.findOpenPublishAttempt(admissionBody.publishAttemptId()));
            assertEquals(1, shard.discoverReady(10_000, 10).size());
        }
    }

    @Test
    void admissionOutcomeReserveChargeIsReleasedByVerifiedPublish() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("admission-outcome-release"));
        final DelayShardConfig shardConfig =
                new DelayShardConfig(10_000, 1, 20_000, 10, 100, 4, 3, 100, 10_000, 10, 0, 10, 10);
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 17);
        final DelayMessageId messageId = DelayMessageId.random(shardId);
        final DestinationLaneId lane = new DestinationLaneId(Bytes.sha256(Bytes.utf8("lane")));
        final PreparedCommand schedule = PreparedCommand.create(
                shardId,
                com.nereusstream.delay.protocol.CommandId.random(shardId),
                messageId,
                com.nereusstream.delay.protocol.CommandType.SCHEDULE,
                9_000,
                com.nereusstream.delay.protocol.CommandBodies.schedule(
                        new com.nereusstream.delay.protocol.ScheduleIntent(
                                lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("reserve-release"))));
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final byte[] sourceTimelineKey =
                KeyCodec.timelineDue(lane, 2_000, schedulePosition.sourceOrderToken(), messageId, 0);
        final TimelineWorkRef sourceWork = new TimelineWorkRef(
                TimelineWorkKind.INITIAL_SCHEDULE,
                sourceTimelineKey,
                2_000,
                2_000,
                1,
                1,
                false,
                UncertainRetryAuthority.NONE,
                null,
                null);
        final Fixture fixture = Fixture.createForSource(
                shardId,
                messageId,
                LaneRecord.initial(lane, schedulePosition).laneIncarnation(),
                sourceTimelineKey,
                1,
                0,
                0,
                GenerationRuntimeIndex.obligationSetDigest(List.of()),
                sourceWork.semanticWorkDigest());
        final byte[] chargedBody = replaceAdmissionCharge(fixture.body(), 2, 2);
        final PublishAdmissionBody parsed = PublishAdmissionBody.decode(chargedBody);
        final KeyPairGenerator keyPairGenerator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = keyPairGenerator.generateKeyPair();
        final SystemMutation admission = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_ADMISSION,
                9_000,
                PublishAdmissionBody.decode(chargedBody).publishAttemptId(),
                chargedBody,
                fixture.owner(),
                1,
                keyPair.getPrivate());
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 2_001);
        final TrustedUtcIntervalEvidence outcomeObservedAt = new TrustedUtcIntervalEvidence(
                2_002,
                2_002,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("outcome-clock"),
                1,
                1,
                1,
                Bytes.sha256(Bytes.utf8("outcome-proof")),
                0,
                null);
        final byte[] verifiedRetry = verifiedRetryDecision(
                StableCode.OK,
                parsed.decisionTime().latestEpochMs(),
                parsed.descriptor().expireAtEpochMs());
        final byte[] mismatchedOutcomeBody = publishOutcomeBody(
                shardId,
                parsed.publishAttemptId(),
                1,
                0,
                StableCode.OK,
                nestedPlaceholder(),
                outcomeObservedAt.canonicalBytes(),
                verifiedRetry,
                chargeVectorWithActiveMessages(1));
        final SystemMutation mismatchedOutcome = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_OUTCOME,
                9_000,
                publishOutcomeLogicalIdentity(mismatchedOutcomeBody),
                mismatchedOutcomeBody,
                fixture.owner(),
                1,
                keyPair.getPrivate());
        final byte[] outcomeBody = publishOutcomeBody(
                shardId,
                parsed.publishAttemptId(),
                1,
                0,
                StableCode.OK,
                nestedPlaceholder(),
                outcomeObservedAt.canonicalBytes(),
                verifiedRetry,
                parsed.chargeVector().canonicalBytes());
        final SystemMutation outcome = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_OUTCOME,
                9_000,
                publishOutcomeLogicalIdentity(outcomeBody),
                outcomeBody,
                fixture.owner(),
                1,
                keyPair.getPrivate());
        final KafkaSourcePosition mismatchedOutcomePosition = position(shardId, 2, 2_002);
        final KafkaSourcePosition outcomePosition = position(shardId, 3, 2_003);

        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, shardConfig);
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(admission, admissionPosition, keyPair.getPublic())
                            .stableCode());
            assertEquals(new OutcomeReserveUsage(2, 2), shard.outcomeReserve());
            assertEquals(2, shard.quotaAggregateUsage().amount(CapacityDimension.RESULT_RECORDS));
            assertEquals(2, shard.quotaAggregateUsage().amount(CapacityDimension.RESULT_BYTES));
            assertEquals(
                    shard.quotaAggregateUsage(),
                    CapacityVector.decode(store.getValue(ColumnFamily.META, KeyCodec.metaQuota(2), 7)
                            .payload()));
            assertEquals(MessageStatus.PUBLISHING, shard.getMessage(messageId).status());
            assertNotNull(shard.findOpenPublishAttempt(parsed.publishAttemptId()));
        }

        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, shardConfig);
            assertEquals(2, shard.outcomeReserveVector().amount(CapacityDimension.RESULT_RECORDS));
            assertEquals(2, shard.outcomeReserveVector().amount(CapacityDimension.RESULT_BYTES));
            final SystemMutationResult mismatched =
                    shard.applySystemMutation(mismatchedOutcome, mismatchedOutcomePosition, keyPair.getPublic());
            assertEquals(ApplyStatus.REJECTED, mismatched.applyStatus());
            assertEquals(StableCode.STALE_SYSTEM_MUTATION, mismatched.stableCode());
            assertEquals(new OutcomeReserveUsage(2, 2), shard.outcomeReserve());
            assertEquals(MessageStatus.PUBLISHING, shard.getMessage(messageId).status());
            assertNotNull(shard.findOpenPublishAttempt(parsed.publishAttemptId()));

            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(outcome, outcomePosition, keyPair.getPublic())
                            .stableCode());
            assertEquals(OutcomeReserveUsage.empty(), shard.outcomeReserve());
            assertEquals(MessageStatus.PUBLISHED, shard.getMessage(messageId).status());
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            assertEquals(OutcomeReserveUsage.empty(), new DelayShard(store, shardConfig).outcomeReserve());
        }
    }

    @Test
    void boundCapacityEnvelopeChargesExactOutcomeVectorAndRejectsIdentityDrift() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("bound-capacity-envelope"));
        final DelayShardConfig shardConfig =
                new DelayShardConfig(10_000, 1, 20_000, 10, 100, 4, 3, 100, 10_000, 10, 0, 10, 10);
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 19);
        final DelayMessageId messageId = DelayMessageId.random(shardId);
        final DestinationLaneId lane = new DestinationLaneId(Bytes.sha256(Bytes.utf8("lane")));
        final PreparedCommand schedule = PreparedCommand.create(
                shardId,
                com.nereusstream.delay.protocol.CommandId.random(shardId),
                messageId,
                com.nereusstream.delay.protocol.CommandType.SCHEDULE,
                9_000,
                com.nereusstream.delay.protocol.CommandBodies.schedule(
                        new com.nereusstream.delay.protocol.ScheduleIntent(
                                lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("bound-capacity"))));
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final byte[] sourceTimelineKey =
                KeyCodec.timelineDue(lane, 2_000, schedulePosition.sourceOrderToken(), messageId, 0);
        final TimelineWorkRef sourceWork = new TimelineWorkRef(
                TimelineWorkKind.INITIAL_SCHEDULE,
                sourceTimelineKey,
                2_000,
                2_000,
                1,
                1,
                false,
                UncertainRetryAuthority.NONE,
                null,
                null);
        final Fixture fixture = Fixture.createForSource(
                shardId,
                messageId,
                LaneRecord.initial(lane, schedulePosition).laneIncarnation(),
                sourceTimelineKey,
                1,
                0,
                0,
                GenerationRuntimeIndex.obligationSetDigest(List.of()),
                sourceWork.semanticWorkDigest());
        final byte[] chargedBody = replaceAdmissionCharge(fixture.body(), 1, 1);
        final PublishAdmissionBody parsed = PublishAdmissionBody.decode(chargedBody);
        final KeyPairGenerator keyPairGenerator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = keyPairGenerator.generateKeyPair();
        final SystemMutation admission = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_ADMISSION,
                9_000,
                PublishAdmissionBody.decode(chargedBody).publishAttemptId(),
                chargedBody,
                fixture.owner(),
                1,
                keyPair.getPrivate());
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 2_001);
        final ShardCapacityEnvelope envelope = capacityEnvelope(1);

        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, shardConfig, null, envelope);
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(admission, admissionPosition, keyPair.getPublic())
                            .stableCode());
            assertEquals(1, shard.outcomeReserveVector().amount(CapacityDimension.RESULT_RECORDS));
            assertEquals(1, shard.outcomeReserveVector().amount(CapacityDimension.RESULT_BYTES));
            assertEquals(envelope, shard.capacityEnvelope());
            assertEquals(
                    shard.outcomeReserveVector(),
                    CapacityVector.decode(store.getValue(
                                    ColumnFamily.META,
                                    KeyCodec.metaControlReserve(
                                            2, envelope.outcomeReserve().grantId()),
                                    8)
                            .payload()));
            assertNotNull(shard.findOpenPublishAttempt(parsed.publishAttemptId()));
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, shardConfig, null, envelope);
            assertEquals(1, reopened.outcomeReserveVector().amount(CapacityDimension.RESULT_RECORDS));
            assertEquals(1, reopened.outcomeReserveVector().amount(CapacityDimension.RESULT_BYTES));
            assertThrows(
                    IllegalStateException.class, () -> new DelayShard(store, shardConfig, null, capacityEnvelope(2)));
            final long[] staleOutcome = new long[CapacityDimension.COUNT];
            staleOutcome[CapacityDimension.RESULT_RECORDS.wireValue() - 1] = 2;
            store.write(batch -> batch.putValue(
                    ColumnFamily.META,
                    8,
                    KeyCodec.metaControlReserve(2, envelope.outcomeReserve().grantId()),
                    new CapacityVector(staleOutcome).canonicalBytes()));
            assertThrows(IllegalStateException.class, () -> new DelayShard(store, shardConfig, null, envelope));
            final long[] repairedOutcome = new long[CapacityDimension.COUNT];
            repairedOutcome[CapacityDimension.RESULT_RECORDS.wireValue() - 1] = 1;
            store.write(batch -> batch.putValue(
                    ColumnFamily.META,
                    8,
                    KeyCodec.metaControlReserve(2, envelope.outcomeReserve().grantId()),
                    new CapacityVector(repairedOutcome).canonicalBytes()));
            final long[] staleReserve = new long[CapacityDimension.COUNT];
            staleReserve[CapacityDimension.CONTROL_RESERVE_BYTES.wireValue() - 1] = 1;
            store.write(batch -> batch.putValue(
                    ColumnFamily.META,
                    8,
                    KeyCodec.metaControlReserve(3, envelope.nonOutcomeControl().grantId()),
                    new CapacityVector(staleReserve).canonicalBytes()));
            assertThrows(IllegalStateException.class, () -> new DelayShard(store, shardConfig, null, envelope));
        }
    }

    @Test
    void mutableControlReserveProjectionUsesGrantBoundedCheckedArithmetic() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("control-reserve-accounting"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 20);
        final ShardCapacityEnvelope envelope = capacityEnvelopeWithNonOutcomeReserve();
        final CapacityVector oneReserveByte = capacityVector(CapacityDimension.CONTROL_RESERVE_BYTES, 1);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults(), null, envelope);
            assertEquals(CapacityVector.empty(), shard.controlReserveUsage(3));
            assertEquals(oneReserveByte, shard.reserveControlCapacity(3, oneReserveByte));
            assertEquals(oneReserveByte, shard.controlReserveUsage(3));
            assertThrows(
                    IllegalStateException.class,
                    () -> shard.reserveControlCapacity(
                            3, new CapacityVector(capacityAmounts(CapacityDimension.CONTROL_RESERVE_BYTES, 4))));
            assertEquals(CapacityVector.empty(), shard.releaseControlCapacity(3, oneReserveByte));
            assertNull(store.getValue(
                    ColumnFamily.META,
                    KeyCodec.metaControlReserve(3, envelope.nonOutcomeControl().grantId()),
                    8));
            assertEquals(CapacityVector.empty(), shard.controlReserveUsage(6));
        }
    }

    @Test
    void systemWriterReserveProjectionIsPartitionedAndPersistsAcrossReopen() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("system-writer-reserve-accounting"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 21);
        final ShardCapacityEnvelope envelope = capacityEnvelopeWithSystemWriterReserve();
        final CapacityVector oneWriterRecord = capacityVector(CapacityDimension.SYSTEM_WRITER_RESERVED_RECORDS, 1);
        final CapacityVector oneWriterByte = capacityVector(CapacityDimension.SYSTEM_WRITER_RESERVED_BYTES, 1);
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults(), null, envelope);
            assertEquals(CapacityVector.empty(), shard.controlReserveUsage(6));
            assertEquals(oneWriterRecord, shard.reserveControlCapacity(6, oneWriterRecord));
            assertEquals(oneWriterRecord, shard.controlReserveUsage(6));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> shard.reserveControlCapacity(6, capacityVector(CapacityDimension.CONTROL_RESERVE_BYTES, 1)));
            assertThrows(IllegalArgumentException.class, () -> shard.reserveControlCapacity(3, oneWriterByte));
            assertEquals(
                    oneWriterRecord,
                    CapacityVector.decode(store.getValue(
                                    ColumnFamily.META,
                                    KeyCodec.metaControlReserve(
                                            6, envelope.nonOutcomeControl().grantId()),
                                    8)
                            .payload()));
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, DelayShardConfig.defaults(), null, envelope);
            assertEquals(oneWriterRecord, reopened.systemWriterReserveUsage());
            final CapacityVector recordAndByte = oneWriterRecord.add(oneWriterByte);
            assertEquals(recordAndByte, reopened.reserveSystemWriterCapacity(oneWriterByte));
            assertEquals(oneWriterByte, reopened.releaseSystemWriterCapacity(oneWriterRecord));
            assertEquals(CapacityVector.empty(), reopened.releaseSystemWriterCapacity(oneWriterByte));
            assertNull(store.getValue(
                    ColumnFamily.META,
                    KeyCodec.metaControlReserve(6, envelope.nonOutcomeControl().grantId()),
                    8));
        }
    }

    @Test
    void systemWriterReserveProjectionRejectsWrongPersistedDimensions() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("system-writer-reserve-fence"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 22);
        final ShardCapacityEnvelope envelope = capacityEnvelopeWithSystemWriterReserve();
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            store.write(batch -> batch.putValue(
                    ColumnFamily.META,
                    8,
                    KeyCodec.metaControlReserve(6, envelope.nonOutcomeControl().grantId()),
                    capacityVector(CapacityDimension.CONTROL_RESERVE_BYTES, 1).canonicalBytes()));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> new DelayShard(store, DelayShardConfig.defaults(), null, envelope));
            assertNull(store.getValue(
                    ColumnFamily.META,
                    KeyCodec.metaControlReserve(1, envelope.outcomeReserve().grantId()),
                    8));
        }
    }

    @Test
    void sourceOrderedPublishAdmissionFailsClosedWhenGenerationBudgetIsExhausted() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("system-admission-budget"));
        final DelayShardConfig shardConfig = new DelayShardConfig(10_000, 1, 20_000, 10, 100, 4, 3, 100, 10_000, 1, 0);
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 25);
        final DestinationLaneId lane = new DestinationLaneId(Bytes.sha256(Bytes.utf8("lane")));
        final DelayMessageId messageId = DelayMessageId.random(shardId);
        final PreparedCommand schedule = PreparedCommand.create(
                shardId,
                com.nereusstream.delay.protocol.CommandId.random(shardId),
                messageId,
                com.nereusstream.delay.protocol.CommandType.SCHEDULE,
                9_000,
                com.nereusstream.delay.protocol.CommandBodies.schedule(
                        new com.nereusstream.delay.protocol.ScheduleIntent(
                                lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("budget"))));
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final byte[] sourceTimelineKey =
                KeyCodec.timelineDue(lane, 2_000, schedulePosition.sourceOrderToken(), messageId, 0);
        final TimelineWorkRef sourceWork = new TimelineWorkRef(
                TimelineWorkKind.INITIAL_SCHEDULE,
                sourceTimelineKey,
                2_000,
                2_000,
                1,
                1,
                false,
                UncertainRetryAuthority.NONE,
                null,
                null);
        final byte[] laneIncarnation =
                LaneRecord.initial(lane, schedulePosition).laneIncarnation();
        final Fixture firstFixture = Fixture.createForSource(
                shardId,
                messageId,
                laneIncarnation,
                sourceTimelineKey,
                1,
                0,
                0,
                GenerationRuntimeIndex.obligationSetDigest(java.util.List.of()),
                sourceWork.semanticWorkDigest());
        final PublishAdmissionBody firstBody = PublishAdmissionBody.decode(firstFixture.body());
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final SystemMutation firstAdmission = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_ADMISSION,
                9_000,
                PublishAdmissionBody.decode(firstFixture.body()).publishAttemptId(),
                firstFixture.body(),
                firstFixture.owner(),
                7,
                keyPair.getPrivate());
        final KafkaSourcePosition firstAdmissionPosition = position(shardId, 1, 1_001);
        final byte[] outcomeBody = publishNotPublishedBody(
                shardId,
                firstBody.publishAttemptId(),
                1,
                StableCode.DESTINATION_DEFINITIVE_RETRIABLE,
                2_002,
                firstBody.decisionTime().latestEpochMs(),
                firstBody.descriptor().expireAtEpochMs());
        final SystemMutation outcome = SystemMutation.signed(
                shardId,
                SystemMutationType.PUBLISH_OUTCOME,
                9_000,
                publishOutcomeLogicalIdentity(outcomeBody),
                outcomeBody,
                firstFixture.owner(),
                7,
                keyPair.getPrivate());
        final KafkaSourcePosition outcomePosition = position(shardId, 2, 2_002);

        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, shardConfig);
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(firstAdmission, firstAdmissionPosition, keyPair.getPublic())
                            .stableCode());
            assertEquals(
                    StableCode.DESTINATION_DEFINITIVE_RETRIABLE,
                    shard.applySystemMutation(outcome, outcomePosition, keyPair.getPublic())
                            .stableCode());
            final MessageRecord retry = shard.getMessage(messageId);
            assertEquals(1, retry.runtimeIndex().admissionsUsed());
            assertEquals(
                    TimelineWorkKind.DEFINITIVE_RETRY,
                    retry.runtimeIndex().timeline().workKind());

            final Fixture secondFixture = Fixture.createForSource(
                    shardId,
                    messageId,
                    laneIncarnation,
                    retry.runtimeIndex().timeline().encodedTimelineKey(),
                    2,
                    1,
                    0,
                    GenerationRuntimeIndex.obligationSetDigest(java.util.List.of()),
                    retry.runtimeIndex().timeline().semanticWorkDigest(),
                    2,
                    retry.stateVersion());
            final SystemMutation secondAdmission = SystemMutation.signed(
                    shardId,
                    SystemMutationType.PUBLISH_ADMISSION,
                    9_000,
                    PublishAdmissionBody.decode(secondFixture.body()).publishAttemptId(),
                    secondFixture.body(),
                    secondFixture.owner(),
                    7,
                    keyPair.getPrivate());
            final SystemMutationResult rejected =
                    shard.applySystemMutation(secondAdmission, position(shardId, 3, 2_003), keyPair.getPublic());

            assertEquals(StableCode.STALE_SYSTEM_MUTATION, rejected.stableCode());
            assertEquals(MessageStatus.SCHEDULED, shard.getMessage(messageId).status());
            assertEquals(1, shard.getMessage(messageId).runtimeIndex().admissionsUsed());
            assertNull(shard.findOpenPublishAttempt(firstBody.publishAttemptId()));
        }
    }

    @Test
    void resourceRetireIntentIsSourceOrderedDurableAndVersionFenced() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("resource-retire-intent"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 26);
        final long expectedVersion = Long.MIN_VALUE;
        final byte[] resource = localStoreResource(shardId);
        final byte[] firstProtections = resourceProtectionSet(Bytes.sha256(Bytes.utf8("first-protection")));
        final byte[] body = resourceRetireBody(shardId, resource, expectedVersion, firstProtections);
        final ResourceRetireIntentBody parsed = ResourceRetireIntentBody.decode(body);
        final byte[] service = AuthorIdentity.service(Bytes.utf8("resource-service"), Bytes.utf8("run-1"), 1)
                .canonicalBytes();
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final byte[] logicalIdentity = SystemMutation.computeResourceRetireLogicalIdentity(
                parsed.resourceKind(), parsed.resource().identityHash(), parsed.expectedResourceStateVersion());
        final SystemMutation mutation = SystemMutation.signed(
                shardId,
                SystemMutationType.RESOURCE_RETIRE_INTENT,
                9_000,
                logicalIdentity,
                body,
                service,
                1,
                keyPair.getPrivate());
        final KafkaSourcePosition firstPosition = position(shardId, 0, 1_000);

        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            final SystemMutationResult applied =
                    shard.applySystemMutation(mutation, firstPosition, keyPair.getPublic());
            assertEquals(StableCode.OK, applied.stableCode());
            final ResourceRetireIntentRecord stored = shard.getResourceRetireIntent(
                    ResourceKind.LOCAL_STORE, parsed.resource().identityHash(), expectedVersion);
            assertNotNull(stored);
            assertArrayEquals(mutation.systemMutationId(), stored.mutationId());
            assertEquals(1, stored.appliedMutationSequence());
            assertArrayEquals(firstPosition.canonicalBytes(), stored.appliedSourcePosition());
            assertEquals(applied, shard.applySystemMutation(mutation, firstPosition, keyPair.getPublic()));

            final SystemMutation wrongIdentity = SystemMutation.signed(
                    shardId,
                    SystemMutationType.RESOURCE_RETIRE_INTENT,
                    9_000,
                    Bytes.sha256(Bytes.utf8("wrong-identity")),
                    body,
                    service,
                    1,
                    keyPair.getPrivate());
            assertEquals(
                    StableCode.UNAUTHORIZED_SYSTEM_MUTATION,
                    shard.applySystemMutation(wrongIdentity, position(shardId, 1, 1_001), keyPair.getPublic())
                            .stableCode());

            final byte[] secondProtections = resourceProtectionSet(Bytes.sha256(Bytes.utf8("second-protection")));
            final SystemMutation conflicting = SystemMutation.signed(
                    shardId,
                    SystemMutationType.RESOURCE_RETIRE_INTENT,
                    9_000,
                    logicalIdentity,
                    resourceRetireBody(shardId, resource, expectedVersion, secondProtections),
                    service,
                    1,
                    keyPair.getPrivate());
            assertEquals(
                    StableCode.VERSION_CONFLICT,
                    shard.applySystemMutation(conflicting, position(shardId, 2, 1_002), keyPair.getPublic())
                            .stableCode());
            assertArrayEquals(
                    mutation.mutationHash(),
                    shard.getResourceRetireIntent(
                                    ResourceKind.LOCAL_STORE, parsed.resource().identityHash(), expectedVersion)
                            .mutationHash());
        }

        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, DelayShardConfig.defaults());
            final ResourceRetireIntentRecord stored = reopened.getResourceRetireIntent(
                    ResourceKind.LOCAL_STORE, parsed.resource().identityHash(), expectedVersion);
            assertNotNull(stored);
            assertArrayEquals(mutation.systemMutationId(), stored.mutationId());
            assertEquals(position(shardId, 2, 1_002), reopened.lastAppliedSourcePosition());
        }
    }

    @Test
    void resourceRetireIntentRejectsForeignProtectionSourceBeforePersistence() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("resource-retire-source-shard"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 33);
        final ShardId foreignShard = new ShardId(RouteIncarnation.random(), 34);
        final byte[] resource = localStoreResource(shardId);
        final byte[] protections = resourceProtectionSet(
                Bytes.sha256(Bytes.utf8("foreign-protection")),
                position(foreignShard, 1, 1_000).canonicalBytes());
        final byte[] body = resourceRetireBody(shardId, resource, 1, protections);
        final ResourceRetireIntentBody parsed = ResourceRetireIntentBody.decode(body);
        final byte[] service = AuthorIdentity.service(Bytes.utf8("foreign-protection-service"), Bytes.utf8("run-1"), 1)
                .canonicalBytes();
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final SystemMutation mutation = SystemMutation.signed(
                shardId,
                SystemMutationType.RESOURCE_RETIRE_INTENT,
                9_000,
                SystemMutation.computeResourceRetireLogicalIdentity(
                        parsed.resourceKind(), parsed.resource().identityHash(), parsed.expectedResourceStateVersion()),
                body,
                service,
                1,
                keyPair.getPrivate());

        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            final SystemMutationResult result =
                    shard.applySystemMutation(mutation, position(shardId, 0, 1_001), keyPair.getPublic());
            assertEquals(StableCode.STALE_SYSTEM_MUTATION, result.stableCode());
            assertNull(shard.getResourceRetireIntent(
                    ResourceKind.LOCAL_STORE, parsed.resource().identityHash(), 1));
        }
    }

    @Test
    void gcRetireIntentLookupRejectsKeyValueIdentityMismatch() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("gc-key-mismatch"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 54);
        final byte[] resource = localStoreResource(shardId);
        final byte[] body = resourceRetireBody(
                shardId, resource, 7, resourceProtectionSet(Bytes.sha256(Bytes.utf8("gc-key-mismatch-protection"))));
        final ResourceRetireIntentBody parsed = ResourceRetireIntentBody.decode(body);
        final byte[] service = AuthorIdentity.service(Bytes.utf8("gc-key-mismatch-service"), Bytes.utf8("run-1"), 1)
                .canonicalBytes();
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final SystemMutation mutation = SystemMutation.signed(
                shardId,
                SystemMutationType.RESOURCE_RETIRE_INTENT,
                9_000,
                SystemMutation.computeResourceRetireLogicalIdentity(
                        parsed.resourceKind(), parsed.resource().identityHash(), 7),
                body,
                service,
                1,
                keyPair.getPrivate());
        final ShardId otherShardId = new ShardId(RouteIncarnation.random(), 55);
        final ResourceRetireIntentBody other = ResourceRetireIntentBody.decode(resourceRetireBody(
                otherShardId,
                localStoreResource(otherShardId),
                7,
                resourceProtectionSet(Bytes.sha256(Bytes.utf8("gc-key-mismatch-other-protection")))));
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(mutation, position(shardId, 0, 1_000), keyPair.getPublic())
                            .stableCode());
            final ResourceRetireIntentRecord stored = shard.getResourceRetireIntent(
                    ResourceKind.LOCAL_STORE, parsed.resource().identityHash(), 7);
            final ResourceRetireIntentRecord misplaced = new ResourceRetireIntentRecord(
                    stored.mutationId(),
                    stored.mutationHash(),
                    other.resourceKind(),
                    other.resource().canonicalBytes(),
                    other.resource().identityHash(),
                    stored.expectedResourceStateVersion(),
                    stored.appliedMutationSequence(),
                    stored.protections(),
                    stored.appliedSourcePosition());
            store.write(batch -> batch.putValue(
                    ColumnFamily.GC,
                    ResourceRetireIntentRecord.VALUE_TYPE,
                    KeyCodec.gcRetireIntent(
                            ResourceKind.LOCAL_STORE, parsed.resource().identityHash(), 7),
                    misplaced.encode()));

            assertThrows(
                    IllegalStateException.class,
                    () -> shard.getResourceRetireIntent(
                            ResourceKind.LOCAL_STORE, parsed.resource().identityHash(), 7));
        }
    }

    @Test
    void resourceDeleteConfirmationRequiresExactIntentAndRetainsLocalTombstone() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("resource-delete-confirmed"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 27);
        final byte[] resource = localStoreResource(shardId);
        final byte[] protections = resourceProtectionSet(Bytes.sha256(Bytes.utf8("delete-protection")));
        final byte[] retireBody = resourceRetireBody(shardId, resource, 3, protections);
        final ResourceRetireIntentBody parsedRetire = ResourceRetireIntentBody.decode(retireBody);
        final byte[] service = AuthorIdentity.service(Bytes.utf8("delete-service"), Bytes.utf8("run-1"), 1)
                .canonicalBytes();
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final SystemMutation retire = SystemMutation.signed(
                shardId,
                SystemMutationType.RESOURCE_RETIRE_INTENT,
                9_000,
                SystemMutation.computeResourceRetireLogicalIdentity(
                        parsedRetire.resourceKind(), parsedRetire.resource().identityHash(), 3),
                retireBody,
                service,
                1,
                keyPair.getPrivate());
        final ResourceDeleteConfirmedBody.DeleteOutcome outcome =
                ResourceDeleteConfirmedBody.DeleteOutcome.ALREADY_ABSENT;
        final byte[] confirmationBody = resourceDeleteConfirmedBody(
                shardId, retire, parsedRetire, outcome, Bytes.sha256(Bytes.utf8("provider-request-1")));
        final ResourceDeleteConfirmedBody parsedConfirmation = ResourceDeleteConfirmedBody.decode(confirmationBody);
        final SystemMutation confirmation = SystemMutation.signed(
                shardId,
                SystemMutationType.RESOURCE_DELETE_CONFIRMED,
                9_000,
                parsedConfirmation.intent().mutationId(),
                confirmationBody,
                service,
                1,
                keyPair.getPrivate());

        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(retire, position(shardId, 0, 1_000), keyPair.getPublic())
                            .stableCode());
            final SystemMutationResult applied =
                    shard.applySystemMutation(confirmation, position(shardId, 1, 1_001), keyPair.getPublic());
            assertEquals(StableCode.OK, applied.stableCode());
            final ResourceDeleteConfirmedRecord tombstone = shard.getResourceDeleteConfirmation(
                    ResourceKind.LOCAL_STORE, parsedRetire.resource().identityHash(), 3);
            assertNotNull(tombstone);
            assertEquals(outcome, tombstone.outcome());
            assertEquals(2, tombstone.appliedMutationSequence());
            assertArrayEquals(
                    retire.systemMutationId(), tombstone.retireIntent().mutationId());
            assertArrayEquals(confirmation.systemMutationId(), tombstone.confirmationMutationId());
            final ResourceRetireIntentRecord stored = shard.getResourceRetireIntent(
                    ResourceKind.LOCAL_STORE, parsedRetire.resource().identityHash(), 3);
            assertNotNull(stored);
            final RecoveryFloor beforeConfirmation = RecoveryFloor.create(
                    java.util.Arrays.copyOf(Bytes.sha256(Bytes.utf8("lineage")), 16),
                    java.util.Arrays.copyOf(Bytes.sha256(Bytes.utf8("checkpoint")), 16),
                    Bytes.sha256(Bytes.utf8("manifest")),
                    1,
                    position(shardId, 1, 1_001),
                    1,
                    Bytes.sha256(Bytes.utf8("evidence")));
            assertEquals(
                    ResourceGcGuard.Decision.FLOOR_SOURCE_OR_SEQUENCE_NOT_COVERING,
                    ResourceGcGuard.evaluate(stored, tombstone, beforeConfirmation));
            final RecoveryFloor covering = RecoveryFloor.create(
                    java.util.Arrays.copyOf(Bytes.sha256(Bytes.utf8("lineage")), 16),
                    java.util.Arrays.copyOf(Bytes.sha256(Bytes.utf8("checkpoint")), 16),
                    Bytes.sha256(Bytes.utf8("manifest")),
                    2,
                    position(shardId, 1, 1_001),
                    2,
                    Bytes.sha256(Bytes.utf8("evidence-2")));
            assertEquals(
                    ResourceGcGuard.Decision.SOURCE_AND_SEQUENCE_COVERED,
                    ResourceGcGuard.evaluate(stored, tombstone, covering));
            final RecoveryFloor conflictingPosition = RecoveryFloor.create(
                    covering.recoveryLineageId(),
                    covering.checkpointId(),
                    covering.manifestSha256(),
                    covering.catalogGeneration(),
                    position(shardId, 1, 1_002),
                    covering.includedMutationSequence(),
                    covering.evidenceCursorDigest());
            assertEquals(
                    ResourceGcGuard.Decision.FLOOR_SOURCE_OR_SEQUENCE_NOT_COVERING,
                    ResourceGcGuard.evaluate(stored, tombstone, conflictingPosition));
            assertEquals(
                    applied, shard.applySystemMutation(confirmation, position(shardId, 1, 1_001), keyPair.getPublic()));

            final byte[] conflictingBody = resourceDeleteConfirmedBody(
                    shardId, retire, parsedRetire, outcome, Bytes.sha256(Bytes.utf8("provider-request-2")));
            final ResourceDeleteConfirmedBody parsedConflict = ResourceDeleteConfirmedBody.decode(conflictingBody);
            final SystemMutation conflicting = SystemMutation.signed(
                    shardId,
                    SystemMutationType.RESOURCE_DELETE_CONFIRMED,
                    9_000,
                    parsedConflict.intent().mutationId(),
                    conflictingBody,
                    service,
                    1,
                    keyPair.getPrivate());
            assertEquals(
                    StableCode.VERSION_CONFLICT,
                    shard.applySystemMutation(conflicting, position(shardId, 2, 1_002), keyPair.getPublic())
                            .stableCode());
        }

        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    ResourceDeleteConfirmedBody.DeleteOutcome.ALREADY_ABSENT,
                    reopened.getResourceDeleteConfirmation(
                                    ResourceKind.LOCAL_STORE,
                                    parsedRetire.resource().identityHash(),
                                    3)
                            .outcome());
            assertEquals(position(shardId, 2, 1_002), reopened.lastAppliedSourcePosition());
        }
    }

    @Test
    void localClaimIsDurableAndRecoveryRequeueRestoresSemanticTimelineAtomically() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("claim-lifecycle"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 20);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("claim-lifecycle-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("claim")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final AuthorIdentity owner = AuthorIdentity.owner(
                Bytes.utf8("deployment"), Bytes.utf8("worker"), 42, Bytes.sha256(Bytes.utf8("lease")));
        final byte[] timelineKey =
                KeyCodec.timelineDue(lane, 2_000, schedulePosition.sourceOrderToken(), schedule.delayMessageId(), 0);
        final ClaimRecord claim;
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);

            claim = shard.claimForPublish(schedule.delayMessageId(), owner, 3_000, new byte[0], chargeVector());

            assertEquals(
                    MessageStatus.CLAIMED,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertEquals(
                    CurrentSendWorkKind.CLAIMED,
                    shard.getMessage(schedule.delayMessageId()).runtimeIndex().currentWorkKind());
            assertArrayEquals(
                    claim.claimId(),
                    shard.getMessage(schedule.delayMessageId()).runtimeIndex().claimId());
            assertEquals(1, shard.claimSequence());
            assertEquals(claim, shard.getClaim(claim.claimId(), owner.generation()));
            assertNull(store.getValue(ColumnFamily.TIMELINE, timelineKey, 1));
            assertNotNull(store.getValue(
                    ColumnFamily.TIMELINE, KeyCodec.timelineExpiry(5_000, lane, schedule.delayMessageId(), 0), 1));
            assertEquals(0, shard.discoverDue(10_000, 10).size());
            assertEquals(0, shard.discoverReady(10_000, 10).size());
            assertEquals(1, shard.discoverExpiry(10_000, 10).size());
        }
        try (SharedRocksDbResources reopenedResources = new SharedRocksDbResources(config);
                ShardStore reopenedStore = ShardStore.open(config, shardId, reopenedResources)) {
            final DelayShard reopened = new DelayShard(reopenedStore, DelayShardConfig.defaults());
            assertEquals(1, reopened.claimSequence());
            assertEquals(
                    MessageStatus.CLAIMED,
                    reopened.getMessage(schedule.delayMessageId()).status());
            assertEquals(claim, reopened.getClaim(claim.claimId(), owner.generation()));
            final TimelineWorkRef originalWork = TimelineWorkRef.decode(claim.sourceTimelineWork());
            assertEquals(1, reopened.requeueClaimsForRecovery());
            final MessageRecord restored = reopened.getMessage(schedule.delayMessageId());
            assertEquals(MessageStatus.SCHEDULED, restored.status());
            assertEquals(CurrentSendWorkKind.TIMELINE, restored.runtimeIndex().currentWorkKind());
            assertNull(reopened.getClaim(claim.claimId(), owner.generation()));
            final TimelineWorkRef recoveredWork = restored.runtimeIndex().timeline();
            assertArrayEquals(originalWork.semanticWorkDigest(), recoveredWork.semanticWorkDigest());
            assertNotEquals(originalWork.workInstanceDigest(), recoveredWork.workInstanceDigest());
            assertTrue(recoveredWork.runtimeRevision() > originalWork.runtimeRevision());
            assertNotNull(reopenedStore.getValue(ColumnFamily.TIMELINE, timelineKey, 1));
            assertEquals(1, reopened.discoverReady(10_000, 10).size());

            // The requeued work can be claimed again, while the ordinary owner
            // drain path still fences and restores that new Claim by epoch.
            final ClaimRecord retryClaim =
                    reopened.claimForPublish(schedule.delayMessageId(), owner, 3_000, new byte[0], chargeVector());
            assertEquals(2, reopened.claimSequence());
            assertEquals(1, reopened.revokeClaimsForOwner(owner.generation()));
            assertEquals(
                    MessageStatus.SCHEDULED,
                    reopened.getMessage(schedule.delayMessageId()).status());
            assertNull(reopened.getClaim(retryClaim.claimId(), owner.generation()));
            assertEquals(0, reopened.revokeClaimsForOwner(owner.generation()));
        }
    }

    @Test
    void shardActivationFailsClosedForOrphanedPublishLedger() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("orphaned-ledger"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 21);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("orphaned-ledger-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("orphaned")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 1_001);
        final byte[] attemptId = Bytes.sha256(Bytes.utf8("orphaned-ledger-attempt"));
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final PublishAttemptLedger admission = PublishAttemptLedger.publishing(
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    Bytes.sha256(Bytes.utf8("claim")),
                    42,
                    1,
                    lane,
                    new byte[16],
                    Bytes.sha256(Bytes.utf8("owner")),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("prepared")),
                    Bytes.utf8("admission"),
                    admissionPosition.canonicalBytes());
            shard.admitPublishAttempt(admission, admissionPosition);
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            store.write(batch -> batch.delete(ColumnFamily.ID, KeyCodec.idMessage(schedule.delayMessageId())));
            assertThrows(IllegalStateException.class, () -> new DelayShard(store, DelayShardConfig.defaults()));
        }
    }

    @Test
    void terminalSummaryRetainsASecondOpenObligationAndReopensSafely() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("terminal-obligation-summary"));
        final DelayShardConfig shardConfig = new DelayShardConfig(10_000, 1, 20_000, 10, 100, 4, 3, 100, 10_000, 2, 1);
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 26);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("terminal-summary-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("terminal-summary")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition firstAdmissionPosition = position(shardId, 1, 1_001);
        final KafkaSourcePosition terminalPosition = position(shardId, 2, 1_002);
        final byte[] firstAttemptId = Bytes.sha256(Bytes.utf8("terminal-summary-first"));
        final byte[] secondAttemptId = Bytes.sha256(Bytes.utf8("terminal-summary-second"));

        TerminalGenerationRecord summary;
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, shardConfig);
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final PublishAttemptLedger first = PublishAttemptLedger.publishing(
                    schedule.delayMessageId(),
                    0,
                    firstAttemptId,
                    Bytes.sha256(Bytes.utf8("terminal-summary-first-claim")),
                    42,
                    1,
                    lane,
                    new byte[16],
                    Bytes.sha256(Bytes.utf8("terminal-summary-owner")),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("terminal-summary-prepared")),
                    Bytes.utf8("terminal-summary-first-admission"),
                    firstAdmissionPosition.canonicalBytes());
            shard.admitPublishAttempt(first, firstAdmissionPosition);
            assertEquals(1, shard.laneQuotaUsage().entries().get(0).usage().inflightMessages());

            final MessageRecord current = shard.getMessage(schedule.delayMessageId());
            final PublishAttemptLedger second = PublishAttemptLedger.publishing(
                    schedule.delayMessageId(),
                    0,
                    secondAttemptId,
                    Bytes.sha256(Bytes.utf8("terminal-summary-second-claim")),
                    43,
                    2,
                    lane,
                    shard.getLane(lane).laneIncarnation(),
                    Bytes.sha256(Bytes.utf8("terminal-summary-owner-2")),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("terminal-summary-prepared-2")),
                    Bytes.utf8("terminal-summary-second-admission"),
                    firstAdmissionPosition.canonicalBytes());
            final List<AttemptObligationRef> obligations =
                    new ArrayList<>(List.of(first.obligationRef(), second.obligationRef()));
            obligations.sort(DelayShardTest::compareObligations);
            final MessageRecord withSecond = new MessageRecord(
                            MessageStatus.PUBLISHING,
                            current.generation(),
                            current.stateVersion(),
                            current.deliverAtEpochMs(),
                            current.expireAtEpochMs(),
                            current.laneId(),
                            current.orderingMode(),
                            current.payload(),
                            current.scheduleSourcePosition(),
                            current.payloadReference(),
                            current.retryEligibilityAtEpochMs())
                    .withRuntimeIndex(GenerationRuntimeIndex.publishing(
                            // A second admission with the first attempt still open consumes one uncertain retry.
                            firstAttemptId, obligations, 2, 1, false, current.stateVersion()));
            store.write(batch -> {
                batch.putValue(ColumnFamily.ID, 1, KeyCodec.idMessage(schedule.delayMessageId()), withSecond.encode());
                batch.putValue(
                        ColumnFamily.INFLIGHT, PublishAttemptLedger.VALUE_TYPE, second.encodedKey(), second.encode());
            });

            final MessageRecord published = shard.applyPublishedPublishOutcome(firstAttemptId, 42, terminalPosition);
            assertEquals(MessageStatus.PUBLISHED, published.status());
            summary = shard.getTerminalGeneration(schedule.delayMessageId(), 0);
            assertNotNull(summary);
            assertEquals(List.of(second.obligationRef()), summary.openObligations());
            assertEquals(summary.openObligations(), published.runtimeIndex().attemptObligations());
            final TerminalGenerationRecord retained = summary;

            final MessageRecord latePublished =
                    shard.applyPublishedPublishOutcome(secondAttemptId, 43, position(shardId, 3, 1_003));
            assertEquals(MessageStatus.PUBLISHED, latePublished.status());
            assertTrue(latePublished.runtimeIndex().possibleDestinationDuplicate());
            assertEquals(List.of(), latePublished.runtimeIndex().attemptObligations());
            assertEquals(
                    List.of(),
                    shard.getTerminalGeneration(schedule.delayMessageId(), 0).openObligations());
            assertNull(shard.getPublishAttempt(secondAttemptId, 43));
            assertEquals(0, shard.laneQuotaUsage().entries().get(0).usage().inflightMessages());
            assertEquals(List.of(second.obligationRef()), retained.openObligations());
            summary = shard.getTerminalGeneration(schedule.delayMessageId(), 0);
        }

        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, shardConfig);
            assertEquals(
                    summary.openObligations(),
                    reopened.getTerminalGeneration(schedule.delayMessageId(), 0).openObligations());
            assertTrue(reopened.getMessage(schedule.delayMessageId())
                    .runtimeIndex()
                    .possibleDestinationDuplicate());
            assertNull(reopened.getPublishAttempt(secondAttemptId, 43));
        }
    }

    @Test
    void lateOutcomeSettlesOlderGenerationThroughTerminalSummary() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("historical-terminal-outcome"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 30);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("historical-terminal-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("historical-terminal")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 1_001);
        final KafkaSourcePosition generationOnePosition = position(shardId, 2, 1_002);
        final KafkaSourcePosition outcomePosition = position(shardId, 3, 1_003);
        final KafkaSourcePosition secondOutcomePosition = position(shardId, 4, 1_004);
        final KafkaSourcePosition thirdOutcomePosition = position(shardId, 5, 1_005);
        final KafkaSourcePosition resolutionPosition = position(shardId, 6, 1_006);
        final byte[] attemptId = Bytes.sha256(Bytes.utf8("historical-terminal-attempt"));
        final byte[] secondAttemptId = Bytes.sha256(Bytes.utf8("historical-terminal-second-attempt"));
        final byte[] thirdAttemptId = Bytes.sha256(Bytes.utf8("historical-terminal-third-attempt"));
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final AuthorIdentity owner = AuthorIdentity.owner(
                Bytes.utf8("deployment"), Bytes.utf8("worker"), 42, Bytes.sha256(Bytes.utf8("lease")));
        final AuthorIdentity secondOwner = AuthorIdentity.owner(
                Bytes.utf8("deployment"), Bytes.utf8("worker"), 43, Bytes.sha256(Bytes.utf8("lease-2")));
        final AuthorIdentity thirdOwner = AuthorIdentity.owner(
                Bytes.utf8("deployment"), Bytes.utf8("worker"), 44, Bytes.sha256(Bytes.utf8("lease-3")));
        TerminalGenerationRecord oldSummary;
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final PublishAttemptLedger oldAttempt = PublishAttemptLedger.publishing(
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    Bytes.sha256(Bytes.utf8("historical-terminal-claim")),
                    owner.generation(),
                    1,
                    lane,
                    shard.getLane(lane).laneIncarnation(),
                    owner.canonicalBytes(),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("historical-terminal-prepared")),
                    Bytes.utf8("historical-admission"),
                    admissionPosition.canonicalBytes());
            shard.admitPublishAttempt(oldAttempt, admissionPosition);

            final MessageRecord prior = shard.getMessage(schedule.delayMessageId());
            final byte[] nextTimelineKey = KeyCodec.timelineDue(
                    lane, 3_000, generationOnePosition.sourceOrderToken(), schedule.delayMessageId(), 1);
            final MessageRecord next = new MessageRecord(
                            MessageStatus.SCHEDULED,
                            1,
                            prior.stateVersion() + 1,
                            3_000,
                            6_000,
                            lane,
                            OrderingMode.BEST_EFFORT,
                            prior.payload(),
                            generationOnePosition.canonicalBytes(),
                            prior.payloadReference(),
                            3_000)
                    .withRuntimeIndex(GenerationRuntimeIndex.timeline(
                            GenerationAggregateState.SCHEDULED,
                            TimelineWorkRef.initial(nextTimelineKey, 3_000, prior.stateVersion() + 1),
                            List.of(),
                            0,
                            0,
                            false,
                            prior.stateVersion() + 1));
            oldSummary = new TerminalGenerationRecord(
                    schedule.delayMessageId(),
                    0,
                    MessageStatus.SUPERSEDED,
                    StableCode.SUPERSEDED,
                    prior.stateVersion(),
                    generationOnePosition.canonicalBytes(),
                    false,
                    List.of(oldAttempt.obligationRef()));
            final TerminalGenerationRecord initialSummary = oldSummary;
            store.write(batch -> {
                batch.putValue(ColumnFamily.ID, 1, KeyCodec.idMessage(schedule.delayMessageId()), next.encode());
                batch.putValue(
                        ColumnFamily.TIMELINE,
                        1,
                        nextTimelineKey,
                        new TimelineEntry(schedule.delayMessageId(), 1).encode());
                batch.putValue(
                        ColumnFamily.TIMELINE,
                        1,
                        KeyCodec.timelineExpiry(6_000, lane, schedule.delayMessageId(), 1),
                        new TimelineEntry(schedule.delayMessageId(), 1).encode());
                batch.putValue(
                        ColumnFamily.TERMINAL,
                        1,
                        KeyCodec.terminalGeneration(schedule.delayMessageId(), 0),
                        initialSummary.encode());
            });

            final TrustedUtcIntervalEvidence observedAt = new TrustedUtcIntervalEvidence(
                    1_003,
                    1_003,
                    TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                    Bytes.utf8("clock"),
                    1,
                    7,
                    7,
                    Bytes.sha256(Bytes.utf8("historical-outcome-proof")),
                    0,
                    null);
            final byte[] outcomeBody =
                    publishNotPublishedBody(shardId, attemptId, 1, StableCode.DESTINATION_DEFINITIVE_RETRIABLE, 3_000);
            final SystemMutation outcome = SystemMutation.signed(
                    shardId,
                    SystemMutationType.PUBLISH_OUTCOME,
                    9_000,
                    publishOutcomeLogicalIdentity(outcomeBody),
                    outcomeBody,
                    owner.canonicalBytes(),
                    1,
                    keyPair.getPrivate());

            final SystemMutationResult result =
                    shard.applySystemMutation(outcome, outcomePosition, keyPair.getPublic());

            assertEquals(StableCode.DESTINATION_DEFINITIVE_RETRIABLE, result.stableCode());
            assertEquals(
                    MessageStatus.SCHEDULED,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertFalse(
                    shard.getMessage(schedule.delayMessageId()).runtimeIndex().possibleDestinationDuplicate());
            assertEquals(
                    List.of(),
                    shard.getTerminalGeneration(schedule.delayMessageId(), 0).openObligations());
            assertNull(shard.getPublishAttempt(attemptId, owner.generation()));
            assertEquals(result, shard.getSystemMutationResult(outcome.systemMutationId()));

            final PublishAttemptLedger second = PublishAttemptLedger.publishing(
                    schedule.delayMessageId(),
                    0,
                    secondAttemptId,
                    Bytes.sha256(Bytes.utf8("historical-terminal-second-claim")),
                    secondOwner.generation(),
                    2,
                    lane,
                    shard.getLane(lane).laneIncarnation(),
                    secondOwner.canonicalBytes(),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("historical-terminal-second-prepared")),
                    Bytes.utf8("historical-second-admission"),
                    secondOutcomePosition.canonicalBytes());
            final TerminalGenerationRecord secondSummary = new TerminalGenerationRecord(
                    schedule.delayMessageId(),
                    0,
                    MessageStatus.SUPERSEDED,
                    StableCode.SUPERSEDED,
                    prior.stateVersion(),
                    generationOnePosition.canonicalBytes(),
                    false,
                    List.of(second.obligationRef()));
            oldSummary = secondSummary;
            store.write(batch -> {
                batch.putValue(
                        ColumnFamily.INFLIGHT, PublishAttemptLedger.VALUE_TYPE, second.encodedKey(), second.encode());
                batch.putValue(
                        ColumnFamily.TERMINAL,
                        1,
                        KeyCodec.terminalGeneration(schedule.delayMessageId(), 0),
                        secondSummary.encode());
            });
            final byte[] secondOutcomeBody = publishOutcomeBody(
                    shardId, secondAttemptId, 1, 0, StableCode.OK, nestedPlaceholder(), observedAt.canonicalBytes());
            final SystemMutation secondOutcome = SystemMutation.signed(
                    shardId,
                    SystemMutationType.PUBLISH_OUTCOME,
                    9_000,
                    publishOutcomeLogicalIdentity(secondOutcomeBody),
                    secondOutcomeBody,
                    secondOwner.canonicalBytes(),
                    1,
                    keyPair.getPrivate());
            final SystemMutationResult secondResult =
                    shard.applySystemMutation(secondOutcome, secondOutcomePosition, keyPair.getPublic());
            assertEquals(StableCode.OK, secondResult.stableCode());
            assertTrue(shard.getTerminalGeneration(schedule.delayMessageId(), 0).possibleDestinationDuplicate());
            assertEquals(
                    List.of(),
                    shard.getTerminalGeneration(schedule.delayMessageId(), 0).openObligations());
            assertNull(shard.getPublishAttempt(secondAttemptId, secondOwner.generation()));

            final PublishAttemptLedger third = PublishAttemptLedger.publishing(
                    schedule.delayMessageId(),
                    0,
                    thirdAttemptId,
                    Bytes.sha256(Bytes.utf8("historical-terminal-third-claim")),
                    thirdOwner.generation(),
                    3,
                    lane,
                    shard.getLane(lane).laneIncarnation(),
                    thirdOwner.canonicalBytes(),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("historical-terminal-third-prepared")),
                    Bytes.utf8("historical-third-admission"),
                    thirdOutcomePosition.canonicalBytes());
            final TerminalGenerationRecord thirdSummary = new TerminalGenerationRecord(
                    schedule.delayMessageId(),
                    0,
                    MessageStatus.SUPERSEDED,
                    StableCode.SUPERSEDED,
                    prior.stateVersion(),
                    generationOnePosition.canonicalBytes(),
                    true,
                    List.of(third.obligationRef()));
            oldSummary = thirdSummary;
            store.write(batch -> {
                batch.putValue(
                        ColumnFamily.INFLIGHT, PublishAttemptLedger.VALUE_TYPE, third.encodedKey(), third.encode());
                batch.putValue(
                        ColumnFamily.TERMINAL,
                        1,
                        KeyCodec.terminalGeneration(schedule.delayMessageId(), 0),
                        thirdSummary.encode());
            });
            final byte[] unknownBody = publishOutcomeBody(
                    shardId,
                    thirdAttemptId,
                    3,
                    4,
                    StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                    new byte[0],
                    observedAt.canonicalBytes());
            final SystemMutation unknown = SystemMutation.signed(
                    shardId,
                    SystemMutationType.PUBLISH_OUTCOME,
                    9_000,
                    publishOutcomeLogicalIdentity(unknownBody),
                    unknownBody,
                    thirdOwner.canonicalBytes(),
                    1,
                    keyPair.getPrivate());
            final SystemMutationResult unknownResult =
                    shard.applySystemMutation(unknown, thirdOutcomePosition, keyPair.getPublic());
            assertEquals(StableCode.RECOVERY_FIRST_SEND_UNCERTAIN, unknownResult.stableCode());
            assertEquals(
                    AttemptLedgerState.UNCERTAIN,
                    shard.getPublishAttempt(thirdAttemptId, thirdOwner.generation())
                            .state());
            assertEquals(
                    AttemptLedgerState.UNCERTAIN,
                    shard.getTerminalGeneration(schedule.delayMessageId(), 0)
                            .openObligations()
                            .get(0)
                            .ledgerState());

            final byte[] resolutionBody = evidenceResolutionBody(
                    shardId,
                    thirdAttemptId,
                    StableCode.OK,
                    1,
                    0,
                    new TrustedUtcIntervalEvidence(
                                    1_006,
                                    1_006,
                                    TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                                    Bytes.utf8("clock"),
                                    1,
                                    8,
                                    8,
                                    Bytes.sha256(Bytes.utf8("historical-resolution-proof")),
                                    0,
                                    null)
                            .canonicalBytes());
            final AuthorIdentity service =
                    AuthorIdentity.service(Bytes.utf8("evidence-service"), Bytes.utf8("historical-run"), 2);
            final SystemMutation resolution = SystemMutation.signed(
                    shardId,
                    SystemMutationType.EVIDENCE_RESOLUTION,
                    9_000,
                    evidenceResolutionLogicalIdentity(resolutionBody),
                    resolutionBody,
                    service.canonicalBytes(),
                    1,
                    keyPair.getPrivate());
            final SystemMutationResult resolutionResult =
                    shard.applySystemMutation(resolution, resolutionPosition, keyPair.getPublic());
            assertEquals(StableCode.OK, resolutionResult.stableCode());
            assertTrue(shard.getTerminalGeneration(schedule.delayMessageId(), 0).possibleDestinationDuplicate());
            assertEquals(
                    List.of(),
                    shard.getTerminalGeneration(schedule.delayMessageId(), 0).openObligations());
            assertNull(shard.getPublishAttempt(thirdAttemptId, thirdOwner.generation()));
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    MessageStatus.SCHEDULED,
                    reopened.getMessage(schedule.delayMessageId()).status());
            assertEquals(
                    oldSummary.generation(),
                    reopened.getTerminalGeneration(schedule.delayMessageId(), 0).generation());
            assertTrue(
                    reopened.getTerminalGeneration(schedule.delayMessageId(), 0).possibleDestinationDuplicate());
            assertNull(reopened.getPublishAttempt(attemptId, owner.generation()));
            assertNull(reopened.getPublishAttempt(secondAttemptId, secondOwner.generation()));
            assertNull(reopened.getPublishAttempt(thirdAttemptId, thirdOwner.generation()));
        }
    }

    @Test
    void resolveUncertainPublishedEvidenceSettlesOlderGenerationThroughTerminalSummary() throws Exception {
        final ShardStoreConfig config =
                ShardStoreConfig.defaults(tempDir.resolve("historical-resolve-published-evidence"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 31);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("historical-resolve-published-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("historical-resolve-published")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 1_001);
        final KafkaSourcePosition unknownPosition = position(shardId, 2, 1_002);
        final KafkaSourcePosition generationOnePosition = position(shardId, 3, 1_003);
        final KafkaSourcePosition resolvePosition = position(shardId, 4, 1_004);
        final byte[] attemptId = Bytes.sha256(Bytes.utf8("historical-resolve-published-attempt"));
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final AuthorIdentity owner = AuthorIdentity.owner(
                Bytes.utf8("deployment"), Bytes.utf8("worker"), 42, Bytes.sha256(Bytes.utf8("lease")));
        TerminalGenerationRecord oldSummary;
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final PublishAttemptLedger oldAttempt = PublishAttemptLedger.publishing(
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    Bytes.sha256(Bytes.utf8("historical-resolve-published-claim")),
                    owner.generation(),
                    1,
                    lane,
                    shard.getLane(lane).laneIncarnation(),
                    owner.canonicalBytes(),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("historical-resolve-published")),
                    Bytes.utf8("historical-admission"),
                    admissionPosition.canonicalBytes());
            shard.admitPublishAttempt(oldAttempt, admissionPosition);

            final TrustedUtcIntervalEvidence observedAt = new TrustedUtcIntervalEvidence(
                    1_002,
                    1_002,
                    TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                    Bytes.utf8("clock"),
                    1,
                    7,
                    7,
                    Bytes.sha256(Bytes.utf8("historical-resolve-published-proof")),
                    0,
                    null);
            final byte[] unknownBody = publishOutcomeBody(
                    shardId,
                    attemptId,
                    3,
                    4,
                    StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                    new byte[0],
                    observedAt.canonicalBytes());
            final SystemMutation unknown = SystemMutation.signed(
                    shardId,
                    SystemMutationType.PUBLISH_OUTCOME,
                    9_000,
                    publishOutcomeLogicalIdentity(unknownBody),
                    unknownBody,
                    owner.canonicalBytes(),
                    1,
                    keyPair.getPrivate());
            assertEquals(
                    StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                    shard.applySystemMutation(unknown, unknownPosition, keyPair.getPublic())
                            .stableCode());
            final PublishAttemptLedger uncertainAttempt = shard.getPublishAttempt(attemptId, owner.generation());
            assertEquals(AttemptLedgerState.UNCERTAIN, uncertainAttempt.state());

            final MessageRecord prior = shard.getMessage(schedule.delayMessageId());
            final byte[] nextTimelineKey = KeyCodec.timelineDue(
                    lane, 3_000, generationOnePosition.sourceOrderToken(), schedule.delayMessageId(), 1);
            final MessageRecord next = new MessageRecord(
                            MessageStatus.SCHEDULED,
                            1,
                            prior.stateVersion() + 1,
                            3_000,
                            6_000,
                            lane,
                            OrderingMode.BEST_EFFORT,
                            prior.payload(),
                            generationOnePosition.canonicalBytes(),
                            prior.payloadReference(),
                            3_000)
                    .withRuntimeIndex(GenerationRuntimeIndex.timeline(
                            GenerationAggregateState.SCHEDULED,
                            TimelineWorkRef.initial(nextTimelineKey, 3_000, prior.stateVersion() + 1),
                            List.of(),
                            0,
                            0,
                            false,
                            prior.stateVersion() + 1));
            oldSummary = new TerminalGenerationRecord(
                    schedule.delayMessageId(),
                    0,
                    MessageStatus.SUPERSEDED,
                    StableCode.SUPERSEDED,
                    prior.stateVersion(),
                    generationOnePosition.canonicalBytes(),
                    false,
                    List.of(uncertainAttempt.obligationRef()));
            final TerminalGenerationRecord initialSummary = oldSummary;
            store.write(batch -> {
                batch.putValue(ColumnFamily.ID, 1, KeyCodec.idMessage(schedule.delayMessageId()), next.encode());
                batch.putValue(
                        ColumnFamily.TIMELINE,
                        1,
                        nextTimelineKey,
                        new TimelineEntry(schedule.delayMessageId(), 1).encode());
                batch.putValue(
                        ColumnFamily.TIMELINE,
                        1,
                        KeyCodec.timelineExpiry(6_000, lane, schedule.delayMessageId(), 1),
                        new TimelineEntry(schedule.delayMessageId(), 1).encode());
                batch.putValue(
                        ColumnFamily.TERMINAL,
                        1,
                        KeyCodec.terminalGeneration(schedule.delayMessageId(), 0),
                        initialSummary.encode());
            });

            final ControlRef controlRef = new ControlRef(
                    Bytes.sha256(Bytes.utf8("historical-resolve-published-operation")),
                    Bytes.sha256(Bytes.utf8("historical-resolve-published-request")),
                    6);
            final byte[] evidence = publishEvidence(attemptId, true, StableCode.OK);
            final byte[] resolveBody = resolveUncertainEvidenceBody(
                    shardId,
                    controlRef,
                    lane,
                    shard.getLane(lane).laneIncarnation(),
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    1,
                    evidence);
            final SystemMutation resolve = SystemMutation.signed(
                    shardId,
                    SystemMutationType.RESOLVE_UNCERTAIN,
                    9_000,
                    controlRef.logicalOperationIdentity(SystemMutationType.RESOLVE_UNCERTAIN),
                    resolveBody,
                    AuthorIdentity.control(
                                    Bytes.sha256(Bytes.utf8("actor")),
                                    Bytes.sha256(Bytes.utf8("role")),
                                    Bytes.sha256(Bytes.utf8("scope")))
                            .canonicalBytes(),
                    1,
                    keyPair.getPrivate());

            final SystemMutationResult result =
                    shard.applySystemMutation(resolve, resolvePosition, keyPair.getPublic());
            assertEquals(StableCode.OK, result.stableCode());
            assertEquals(
                    MessageStatus.SCHEDULED,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertEquals(1, shard.getMessage(schedule.delayMessageId()).generation());
            assertTrue(shard.getTerminalGeneration(schedule.delayMessageId(), 0).possibleDestinationDuplicate());
            assertEquals(
                    List.of(),
                    shard.getTerminalGeneration(schedule.delayMessageId(), 0).openObligations());
            assertNull(shard.getPublishAttempt(attemptId, owner.generation()));
            assertEquals(result, shard.applySystemMutation(resolve, resolvePosition, keyPair.getPublic()));
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    MessageStatus.SCHEDULED,
                    reopened.getMessage(schedule.delayMessageId()).status());
            assertEquals(1, reopened.getMessage(schedule.delayMessageId()).generation());
            assertEquals(
                    oldSummary.generation(),
                    reopened.getTerminalGeneration(schedule.delayMessageId(), 0).generation());
            assertTrue(
                    reopened.getTerminalGeneration(schedule.delayMessageId(), 0).possibleDestinationDuplicate());
            assertEquals(
                    List.of(),
                    reopened.getTerminalGeneration(schedule.delayMessageId(), 0).openObligations());
            assertNull(reopened.getPublishAttempt(attemptId, owner.generation()));
        }
    }

    @Test
    void claimResultConsumesExactClaimAndTerminalizesCurrentGeneration() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("claim-result-claimed"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 23);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("claim-result-claimed-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("claim-result")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition resultPosition = position(shardId, 1, 2_100);
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final AuthorIdentity owner = AuthorIdentity.owner(
                Bytes.utf8("deployment"), Bytes.utf8("worker"), 42, Bytes.sha256(Bytes.utf8("lease")));
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final ClaimRecord claim =
                    shard.claimForPublish(schedule.delayMessageId(), owner, 3_000, new byte[0], chargeVector());
            final byte[] body = claimResultBody(
                    shardId,
                    claim.claimId(),
                    schedule.delayMessageId(),
                    0,
                    lane,
                    claim.laneIncarnation(),
                    claim.laneControlVersion(),
                    claim.runtimeLaneVersion(),
                    claim.timelineKey(),
                    owner.canonicalBytes(),
                    store.metadata().storeIncarnation(),
                    3_000,
                    1,
                    2_000,
                    2_000);
            final SystemMutation mutation = SystemMutation.signed(
                    shardId,
                    SystemMutationType.CLAIM_RESULT,
                    9_000,
                    claim.claimId(),
                    body,
                    owner.canonicalBytes(),
                    1,
                    keyPair.getPrivate());

            final SystemMutationResult result =
                    shard.applySystemMutation(mutation, resultPosition, keyPair.getPublic());

            assertEquals(StableCode.CLAIM_PERMANENT_FAILURE, result.stableCode());
            assertEquals(
                    MessageStatus.DEAD_LETTER,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertNull(shard.getClaim(claim.claimId(), owner.generation()));
            assertEquals(0, shard.quota().pendingMessages());
            assertEquals(
                    StableCode.CLAIM_PERMANENT_FAILURE,
                    shard.getTerminalGeneration(schedule.delayMessageId(), 0).terminalCode());
            final DlqExportRecord dlqExport = shard.getDlqExportRecord(schedule.delayMessageId(), 0);
            assertNotNull(dlqExport);
            assertEquals(DlqExportState.NOT_CONFIGURED, dlqExport.state());
            assertEquals(
                    DlqExportState.NOT_CONFIGURED,
                    shard.queryMessageSnapshot(schedule.delayMessageId()).dlqExportState());
        }
    }

    @Test
    void replayDeadLetterCreatesNextGenerationAndRetainsOldTerminalSummary() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("replay-dead-letter"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 32);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("replay-dead-letter-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("replay-dead-letter")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition resultPosition = position(shardId, 1, 2_100);
        final KafkaSourcePosition replayPosition = position(shardId, 2, 2_200);
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final AuthorIdentity owner = AuthorIdentity.owner(
                Bytes.utf8("deployment"), Bytes.utf8("worker"), 42, Bytes.sha256(Bytes.utf8("lease")));
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final ClaimRecord claim =
                    shard.claimForPublish(schedule.delayMessageId(), owner, 3_000, new byte[0], chargeVector());
            final byte[] resultBody = claimResultBody(
                    shardId,
                    claim.claimId(),
                    schedule.delayMessageId(),
                    0,
                    lane,
                    claim.laneIncarnation(),
                    claim.laneControlVersion(),
                    claim.runtimeLaneVersion(),
                    claim.timelineKey(),
                    owner.canonicalBytes(),
                    store.metadata().storeIncarnation(),
                    3_000,
                    1,
                    2_000,
                    2_000);
            final SystemMutation resultMutation = SystemMutation.signed(
                    shardId,
                    SystemMutationType.CLAIM_RESULT,
                    9_000,
                    claim.claimId(),
                    resultBody,
                    owner.canonicalBytes(),
                    1,
                    keyPair.getPrivate());
            assertEquals(
                    StableCode.CLAIM_PERMANENT_FAILURE,
                    shard.applySystemMutation(resultMutation, resultPosition, keyPair.getPublic())
                            .stableCode());
            final MessageRecord dead = shard.getMessage(schedule.delayMessageId());
            assertEquals(MessageStatus.DEAD_LETTER, dead.status());
            assertEquals(0, shard.quota().pendingMessages());

            final ControlRef controlRef = new ControlRef(
                    Bytes.sha256(Bytes.utf8("replay-operation")), Bytes.sha256(Bytes.utf8("replay-request")), 9);
            final byte[] replayBody = replayDeadLetterBody(
                    shardId,
                    controlRef,
                    schedule.delayMessageId(),
                    dead.generation(),
                    dead.stateVersion(),
                    3_000,
                    8_000);
            final SystemMutation replay = SystemMutation.signed(
                    shardId,
                    SystemMutationType.REPLAY_DEAD_LETTER,
                    9_000,
                    controlRef.logicalOperationIdentity(SystemMutationType.REPLAY_DEAD_LETTER),
                    replayBody,
                    AuthorIdentity.control(
                                    Bytes.sha256(Bytes.utf8("actor")),
                                    Bytes.sha256(Bytes.utf8("role")),
                                    Bytes.sha256(Bytes.utf8("scope")))
                            .canonicalBytes(),
                    1,
                    keyPair.getPrivate());
            final SystemMutationResult replayResult =
                    shard.applySystemMutation(replay, replayPosition, keyPair.getPublic());

            assertEquals(StableCode.OK, replayResult.stableCode());
            final MessageRecord next = shard.getMessage(schedule.delayMessageId());
            assertEquals(MessageStatus.SCHEDULED, next.status());
            assertEquals(1, next.generation());
            assertEquals(3_000, next.deliverAtEpochMs());
            assertEquals(8_000, next.expireAtEpochMs());
            assertEquals(
                    TimelineWorkKind.INITIAL_SCHEDULE,
                    next.runtimeIndex().timeline().workKind());
            assertEquals(0, next.runtimeIndex().admissionsUsed());
            assertEquals(1, shard.quota().pendingMessages());
            assertEquals(1, shard.discoverDue(3_000, 10).size());
            assertEquals(
                    MessageStatus.DEAD_LETTER,
                    shard.getTerminalGeneration(schedule.delayMessageId(), 0).status());
            assertEquals(replayResult, shard.applySystemMutation(replay, replayPosition, keyPair.getPublic()));
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    MessageStatus.SCHEDULED,
                    reopened.getMessage(schedule.delayMessageId()).status());
            assertEquals(1, reopened.getMessage(schedule.delayMessageId()).generation());
            assertEquals(
                    MessageStatus.DEAD_LETTER,
                    reopened.getTerminalGeneration(schedule.delayMessageId(), 0).status());
            assertEquals(1, reopened.quota().pendingMessages());
        }
    }

    @Test
    void timeFenceMonotonicallyClosesIngressWithoutOverwritingCommandIdentity() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("time-fence-ingress"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 34);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("time-fence-lane"));
        final KafkaSourcePosition fencePosition = position(shardId, 0, 2_000);
        final TrustedUtcIntervalEvidence proof = new TrustedUtcIntervalEvidence(
                3_000,
                3_000,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("fence-clock"),
                1,
                9,
                9,
                Bytes.sha256(Bytes.utf8("fence-proof")),
                0,
                null);
        final int keyVersion = 7;
        final long closeThrough = 3_000;
        final byte[] proofId = Bytes.sha256(
                Bytes.utf8("nereus-delay-time-fence-proof\0"),
                shardId.routeIncarnation().bytes(),
                Bytes.u32be(shardId.partition()),
                Bytes.i64be(closeThrough),
                Bytes.u32be(keyVersion),
                Bytes.lp32(proof.canonicalBytes()));
        final byte[] fenceBody = timeFenceBody(shardId, closeThrough, keyVersion, proofId, proof.canonicalBytes());
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final AuthorIdentity fence = AuthorIdentity.fence(Bytes.utf8("fence-writer"), keyVersion);
        final SystemMutation fenceMutation = SystemMutation.signed(
                shardId,
                SystemMutationType.TIME_FENCE,
                9_000,
                proofId,
                fenceBody,
                fence.canonicalBytes(),
                keyVersion,
                keyPair.getPrivate());
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(fenceMutation, fencePosition, keyPair.getPublic())
                            .stableCode());
            assertEquals(closeThrough, shard.closedIngressDeadlineThrough());
            assertArrayEquals(proofId, store.runtimeMetadata().lastIngressFenceProofId());
            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(fenceMutation, fencePosition, keyPair.getPublic())
                            .stableCode());
            store.write(batch ->
                    batch.delete(ColumnFamily.DEDUPE, KeyCodec.dedupePosition(fencePosition.canonicalBytes())));
            assertThrows(
                    IllegalStateException.class,
                    () -> shard.applySystemMutation(fenceMutation, fencePosition, keyPair.getPublic()));

            final PreparedCommand closed = PreparedCommand.schedule(
                    shardId,
                    new com.nereusstream.delay.protocol.ScheduleIntent(
                            lane, 4_000, 7_000, OrderingMode.BEST_EFFORT, Bytes.utf8("closed")),
                    3_000);
            final CommandResult closedResult = shard.apply(closed, position(shardId, 1, 2_500));
            assertEquals(StableCode.COMMAND_RETRY_WINDOW_EXPIRED, closedResult.stableCode());
            assertNull(shard.getMessage(closed.delayMessageId()));
            assertNull(shard.getCommandResult(closed.commandId()));
            assertEquals(closedResult, shard.apply(closed, position(shardId, 1, 2_500)));
            assertThrows(
                    IllegalStateException.class,
                    () -> shard.applySystemMutation(fenceMutation, position(shardId, 1, 2_500), keyPair.getPublic()));

            final PreparedCommand open = PreparedCommand.schedule(
                    shardId,
                    new com.nereusstream.delay.protocol.ScheduleIntent(
                            lane, 4_000, 7_000, OrderingMode.BEST_EFFORT, Bytes.utf8("open")),
                    4_000);
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(open, position(shardId, 2, 2_501)).stableCode());
            assertEquals(closeThrough, shard.closedIngressDeadlineThrough());
            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(fenceMutation, position(shardId, 3, 2_502), keyPair.getPublic())
                            .stableCode());
        }
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard reopened = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(closeThrough, reopened.closedIngressDeadlineThrough());
            assertArrayEquals(proofId, store.runtimeMetadata().lastIngressFenceProofId());
        }
    }

    @Test
    void timeFenceRequiresConfiguredSafetyMarginAtTheExactBoundary() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("time-fence-safety-margin"));
        final DelayShardConfig shardConfig = new DelayShardConfig(
                10_000, 1, 20_000, 10, 100, 4, 3, 100, 10_000, 3, 1, 2_000, 4_000, 0, 20_000, 0, 0, 0, 500);
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 35);
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final int keyVersion = 7;
        final long closeThrough = 3_000;
        final AuthorIdentity fence = AuthorIdentity.fence(Bytes.utf8("fence-writer"), keyVersion);

        final TrustedUtcIntervalEvidence belowMargin = new TrustedUtcIntervalEvidence(
                3_499,
                3_499,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("fence-clock"),
                1,
                10,
                10,
                Bytes.sha256(Bytes.utf8("fence-proof-below-margin")),
                0,
                null);
        final byte[] belowMarginId = Bytes.sha256(
                Bytes.utf8("nereus-delay-time-fence-proof\0"),
                shardId.routeIncarnation().bytes(),
                Bytes.u32be(shardId.partition()),
                Bytes.i64be(closeThrough),
                Bytes.u32be(keyVersion),
                Bytes.lp32(belowMargin.canonicalBytes()));
        final SystemMutation belowMarginMutation = SystemMutation.signed(
                shardId,
                SystemMutationType.TIME_FENCE,
                9_000,
                belowMarginId,
                timeFenceBody(shardId, closeThrough, keyVersion, belowMarginId, belowMargin.canonicalBytes()),
                fence.canonicalBytes(),
                keyVersion,
                keyPair.getPrivate());

        final TrustedUtcIntervalEvidence atMargin = new TrustedUtcIntervalEvidence(
                3_500,
                3_500,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("fence-clock"),
                1,
                11,
                11,
                Bytes.sha256(Bytes.utf8("fence-proof-at-margin")),
                0,
                null);
        final byte[] atMarginId = Bytes.sha256(
                Bytes.utf8("nereus-delay-time-fence-proof\0"),
                shardId.routeIncarnation().bytes(),
                Bytes.u32be(shardId.partition()),
                Bytes.i64be(closeThrough),
                Bytes.u32be(keyVersion),
                Bytes.lp32(atMargin.canonicalBytes()));
        final SystemMutation atMarginMutation = SystemMutation.signed(
                shardId,
                SystemMutationType.TIME_FENCE,
                9_000,
                atMarginId,
                timeFenceBody(shardId, closeThrough, keyVersion, atMarginId, atMargin.canonicalBytes()),
                fence.canonicalBytes(),
                keyVersion,
                keyPair.getPrivate());

        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, shardConfig);
            assertEquals(
                    StableCode.UNAUTHORIZED_SYSTEM_MUTATION,
                    shard.applySystemMutation(belowMarginMutation, position(shardId, 0, 2_000), keyPair.getPublic())
                            .stableCode());
            assertEquals(
                    StableCode.OK,
                    shard.applySystemMutation(atMarginMutation, position(shardId, 1, 2_001), keyPair.getPublic())
                            .stableCode());

            final TrustedUtcIntervalEvidence overflowingProof = new TrustedUtcIntervalEvidence(
                    Long.MAX_VALUE,
                    Long.MAX_VALUE,
                    TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                    Bytes.utf8("fence-clock"),
                    1,
                    12,
                    12,
                    Bytes.sha256(Bytes.utf8("fence-proof-overflow")),
                    0,
                    null);
            final byte[] overflowingProofId = Bytes.sha256(
                    Bytes.utf8("nereus-delay-time-fence-proof\0"),
                    shardId.routeIncarnation().bytes(),
                    Bytes.u32be(shardId.partition()),
                    Bytes.i64be(Long.MAX_VALUE),
                    Bytes.u32be(keyVersion),
                    Bytes.lp32(overflowingProof.canonicalBytes()));
            final SystemMutation overflowingMutation = SystemMutation.signed(
                    shardId,
                    SystemMutationType.TIME_FENCE,
                    9_000,
                    overflowingProofId,
                    timeFenceBody(
                            shardId, Long.MAX_VALUE, keyVersion, overflowingProofId, overflowingProof.canonicalBytes()),
                    fence.canonicalBytes(),
                    keyVersion,
                    keyPair.getPrivate());
            assertEquals(
                    StableCode.UNAUTHORIZED_SYSTEM_MUTATION,
                    shard.applySystemMutation(overflowingMutation, position(shardId, 2, 2_002), keyPair.getPublic())
                            .stableCode());
            assertEquals(closeThrough, shard.closedIngressDeadlineThrough());
        }
    }

    @Test
    void publishAdmissionConsumesExactLocalClaimBeforeCreatingAttemptLedger() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("claim-admission"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 24);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("claim-admission-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("claim-admission")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition admissionPosition = position(shardId, 1, 2_001);
        final AuthorIdentity owner = AuthorIdentity.owner(
                Bytes.utf8("deployment"), Bytes.utf8("worker"), 42, Bytes.sha256(Bytes.utf8("lease")));
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            shard.updateLaneReadiness(lane, RuntimeReadiness.READY);
            final ClaimRecord claim =
                    shard.claimForPublish(schedule.delayMessageId(), owner, 3_000, new byte[0], chargeVector());
            final byte[] attemptId = Bytes.sha256(Bytes.utf8("claim-admission-attempt"));
            final PublishAttemptLedger admission = PublishAttemptLedger.publishing(
                    schedule.delayMessageId(),
                    0,
                    attemptId,
                    claim.claimId(),
                    owner.generation(),
                    1,
                    lane,
                    claim.laneIncarnation(),
                    owner.asOwnerIdentity().canonicalBytes(),
                    store.metadata().storeIncarnation(),
                    Bytes.sha256(Bytes.utf8("prepared")),
                    Bytes.utf8("admission"),
                    admissionPosition.canonicalBytes());

            shard.admitPublishAttempt(admission, admissionPosition);

            assertEquals(
                    MessageStatus.PUBLISHING,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertNull(shard.getClaim(claim.claimId(), owner.generation()));
            assertEquals(admission, shard.getPublishAttempt(attemptId, owner.generation()));
            assertEquals(List.of(admission), shard.listOpenPublishAttempts());
            assertNull(store.getValue(ColumnFamily.TIMELINE, claim.timelineKey(), 1));
            assertNull(store.getValue(
                    ColumnFamily.TIMELINE, KeyCodec.timelineExpiry(5_000, lane, schedule.delayMessageId(), 0), 1));
        }
    }

    @Test
    void openAttemptLookupUsesOutcomeReserveBoundInsteadOfMessageBound() {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("open-attempt-scan-bound"));
        final DelayShardConfig shardConfig = new DelayShardConfig(10_000, 1, 20_000, 1, 1_000, 4, 3, 100, 10_000, 3, 0);
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 91);
        final DelayMessageId messageId = DelayMessageId.random(shardId);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("open-attempt-scan-lane"));
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, shardConfig);
            final List<PublishAttemptLedger> attempts = new ArrayList<>();
            for (int index = 0; index < 3; index++) {
                final int attempt = index + 1;
                attempts.add(PublishAttemptLedger.publishing(
                        messageId,
                        0,
                        Bytes.sha256(Bytes.utf8("open-attempt-id-" + attempt)),
                        Bytes.sha256(Bytes.utf8("open-attempt-claim-" + attempt)),
                        attempt,
                        attempt,
                        lane,
                        new byte[PublishAttemptLedger.INCARNATION_LENGTH],
                        Bytes.sha256(Bytes.utf8("open-attempt-owner-" + attempt)),
                        store.metadata().storeIncarnation(),
                        Bytes.sha256(Bytes.utf8("open-attempt-prepared-" + attempt)),
                        Bytes.utf8("legacy-admission"),
                        position(shardId, attempt, 1_000L + attempt).canonicalBytes()));
            }
            store.write(batch -> {
                for (PublishAttemptLedger attempt : attempts) {
                    batch.putValue(
                            ColumnFamily.INFLIGHT,
                            PublishAttemptLedger.VALUE_TYPE,
                            attempt.encodedKey(),
                            attempt.encode());
                }
            });

            assertEquals(3, shard.listOpenPublishAttempts().size());
            for (PublishAttemptLedger attempt : attempts) {
                assertEquals(attempt, shard.findOpenPublishAttempt(attempt.publishAttemptId()));
            }
        }
    }

    @Test
    void sourceOrderedClaimResultTerminalizesMatchingReplayStableTimeline() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("system-claim-result"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 21);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("claim-result-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("claim-result")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition wrongIdentityPosition = position(shardId, 1, 1_099);
        final KafkaSourcePosition claimResultPosition = position(shardId, 2, 1_100);
        final KafkaSourcePosition validClaimResultPosition = position(shardId, 3, 1_101);
        final KafkaSourcePosition duplicatePosition = position(shardId, 4, 1_102);
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final byte[] owner = AuthorIdentity.owner(
                        Bytes.utf8("deployment"), Bytes.utf8("worker"), 1, Bytes.sha256(Bytes.utf8("lease")))
                .canonicalBytes();
        final byte[] claimId = Bytes.sha256(Bytes.utf8("claim-result-claim"));

        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            final LaneRecord laneRecord = shard.getLane(lane);
            final byte[] timelineKey = KeyCodec.timelineDue(
                    lane, 2_000, schedulePosition.sourceOrderToken(), schedule.delayMessageId(), 0);
            final byte[] body = claimResultBody(
                    shardId,
                    claimId,
                    schedule.delayMessageId(),
                    0,
                    lane,
                    laneRecord.laneIncarnation(),
                    1,
                    laneRecord.laneVersion(),
                    timelineKey,
                    owner,
                    store.metadata().storeIncarnation(),
                    3_000,
                    1,
                    1_500,
                    1_500);
            final byte[] mismatchedTransfer = claimResultBody(
                    shardId,
                    claimId,
                    schedule.delayMessageId(),
                    0,
                    lane,
                    laneRecord.laneIncarnation(),
                    1,
                    laneRecord.laneVersion(),
                    timelineKey,
                    owner,
                    store.metadata().storeIncarnation(),
                    3_000,
                    1,
                    1_500,
                    1_500,
                    chargeVectorWithActiveMessages(1));
            assertThrows(IllegalArgumentException.class, () -> ClaimResultBody.decode(mismatchedTransfer));
            final SystemMutation mismatchedMutation = SystemMutation.signed(
                    shardId,
                    SystemMutationType.CLAIM_RESULT,
                    9_000,
                    claimId,
                    mismatchedTransfer,
                    owner,
                    1,
                    keyPair.getPrivate());
            final SystemMutation wrongIdentityMutation = SystemMutation.signed(
                    shardId,
                    SystemMutationType.CLAIM_RESULT,
                    9_000,
                    Bytes.sha256(Bytes.utf8("wrong-claim-result-identity")),
                    body,
                    owner,
                    1,
                    keyPair.getPrivate());
            final SystemMutationResult unauthorized =
                    shard.applySystemMutation(wrongIdentityMutation, wrongIdentityPosition, keyPair.getPublic());
            assertEquals(ApplyStatus.REJECTED, unauthorized.applyStatus());
            assertEquals(StableCode.UNAUTHORIZED_SYSTEM_MUTATION, unauthorized.stableCode());
            assertEquals(
                    MessageStatus.SCHEDULED,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertEquals(1, shard.quota().pendingMessages());
            assertNotNull(store.getValue(ColumnFamily.TIMELINE, timelineKey, 1));
            final SystemMutationResult mismatchedResult =
                    shard.applySystemMutation(mismatchedMutation, claimResultPosition, keyPair.getPublic());
            assertEquals(ApplyStatus.REJECTED, mismatchedResult.applyStatus());
            assertEquals(StableCode.STALE_SYSTEM_MUTATION, mismatchedResult.stableCode());
            assertEquals(
                    MessageStatus.SCHEDULED,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertEquals(1, shard.quota().pendingMessages());
            assertNotNull(store.getValue(ColumnFamily.TIMELINE, timelineKey, 1));
            final ClaimResultBody parsed = ClaimResultBody.decode(body);
            assertEquals(1, parsed.resultKind());
            assertEquals(StableCode.CLAIM_PERMANENT_FAILURE, parsed.stableCode());
            final SystemMutation mutation = SystemMutation.signed(
                    shardId, SystemMutationType.CLAIM_RESULT, 9_000, claimId, body, owner, 1, keyPair.getPrivate());

            final SystemMutationResult result =
                    shard.applySystemMutation(mutation, validClaimResultPosition, keyPair.getPublic());

            assertEquals(StableCode.CLAIM_PERMANENT_FAILURE, result.stableCode());
            assertEquals(
                    MessageStatus.DEAD_LETTER,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertEquals(
                    StableCode.CLAIM_PERMANENT_FAILURE,
                    shard.getTerminalGeneration(schedule.delayMessageId(), 0).terminalCode());
            assertEquals(0, shard.quota().pendingMessages());
            assertEquals(0, shard.discoverDue(10_000, 10).size());
            assertEquals(0, shard.discoverExpiry(10_000, 10).size());
            assertEquals(result, shard.applySystemMutation(mutation, duplicatePosition, keyPair.getPublic()));
            assertEquals(duplicatePosition, shard.lastAppliedSourcePosition());
            assertEquals(result, shard.getSystemMutationResult(mutation.systemMutationId()));
        }
    }

    @Test
    void staleClaimResultDoesNotTerminalizeChangedTimeline() throws Exception {
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("system-claim-result-stale"));
        final ShardId shardId = new ShardId(RouteIncarnation.random(), 22);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8("claim-result-stale-lane"));
        final PreparedCommand schedule = PreparedCommand.schedule(
                shardId,
                new com.nereusstream.delay.protocol.ScheduleIntent(
                        lane, 2_000, 5_000, OrderingMode.BEST_EFFORT, Bytes.utf8("claim-result-stale")),
                9_000);
        final KafkaSourcePosition schedulePosition = position(shardId, 0, 1_000);
        final KafkaSourcePosition claimResultPosition = position(shardId, 1, 1_100);
        final KeyPairGenerator generator = KeyPairGenerator.getInstance("Ed25519");
        final KeyPair keyPair = generator.generateKeyPair();
        final byte[] owner = AuthorIdentity.owner(
                        Bytes.utf8("deployment"), Bytes.utf8("worker"), 1, Bytes.sha256(Bytes.utf8("lease")))
                .canonicalBytes();
        final byte[] claimId = Bytes.sha256(Bytes.utf8("claim-result-stale-claim"));

        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shardId, resources)) {
            final DelayShard shard = new DelayShard(store, DelayShardConfig.defaults());
            assertEquals(
                    StableCode.SCHEDULED,
                    shard.apply(schedule, schedulePosition).stableCode());
            final LaneRecord laneRecord = shard.getLane(lane);
            final byte[] timelineKey = KeyCodec.timelineDue(
                    lane, 2_000, schedulePosition.sourceOrderToken(), schedule.delayMessageId(), 0);
            final byte[] body = claimResultBody(
                    shardId,
                    claimId,
                    schedule.delayMessageId(),
                    0,
                    lane,
                    laneRecord.laneIncarnation(),
                    1,
                    laneRecord.laneVersion(),
                    Bytes.sha256(timelineKey),
                    owner,
                    store.metadata().storeIncarnation(),
                    3_000,
                    1,
                    1_500,
                    1_500);
            final SystemMutation mutation = SystemMutation.signed(
                    shardId, SystemMutationType.CLAIM_RESULT, 9_000, claimId, body, owner, 1, keyPair.getPrivate());

            final SystemMutationResult result =
                    shard.applySystemMutation(mutation, claimResultPosition, keyPair.getPublic());

            assertEquals(StableCode.STALE_SYSTEM_MUTATION, result.stableCode());
            assertEquals(
                    MessageStatus.SCHEDULED,
                    shard.getMessage(schedule.delayMessageId()).status());
            assertEquals(1, shard.quota().pendingMessages());
            assertNotNull(store.getValue(ColumnFamily.TIMELINE, timelineKey, 1));
        }
    }

    private static byte[] expiryBody(
            final ShardId shard,
            final com.nereusstream.delay.protocol.DelayMessageId messageId,
            final int generation,
            final long expireAt,
            final byte[] proof) {
        return expiryBody(shard, messageId, generation, expireAt, 9_000, proof);
    }

    private static byte[] expiryBody(
            final ShardId shard,
            final com.nereusstream.delay.protocol.DelayMessageId messageId,
            final int generation,
            final long expireAt,
            final long retryUntil,
            final byte[] proof) {
        final byte[] subject = CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, shard.routeIncarnation().bytes());
            CanonicalProtobuf.uint32(output, 2, shard.partition());
        });
        return CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, subject);
            CanonicalProtobuf.uint32(output, 2, SystemMutationType.EXPIRE_GENERATION.wireValue());
            CanonicalProtobuf.int64(output, 3, retryUntil);
            CanonicalProtobuf.bytes(output, 10, messageId.bytes());
            CanonicalProtobuf.uint32(output, 11, generation);
            CanonicalProtobuf.int64(output, 12, expireAt);
            CanonicalProtobuf.bytes(output, 13, proof);
        });
    }

    private static byte[] timeFenceBody(
            final ShardId shard,
            final long closeThrough,
            final int keyVersion,
            final byte[] proofId,
            final byte[] proof) {
        return timeFenceBody(shard, closeThrough, keyVersion, proofId, 9_000, proof);
    }

    private static byte[] timeFenceBody(
            final ShardId shard,
            final long closeThrough,
            final int keyVersion,
            final byte[] proofId,
            final long retryUntil,
            final byte[] proof) {
        final byte[] subject = CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, shard.routeIncarnation().bytes());
            CanonicalProtobuf.uint32(output, 2, shard.partition());
        });
        return CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, subject);
            CanonicalProtobuf.uint32(output, 2, SystemMutationType.TIME_FENCE.wireValue());
            CanonicalProtobuf.int64(output, 3, retryUntil);
            CanonicalProtobuf.int64(output, 10, closeThrough);
            CanonicalProtobuf.uint32(output, 11, keyVersion);
            CanonicalProtobuf.bytes(output, 12, proofId);
            CanonicalProtobuf.bytes(output, 13, proof);
        });
    }

    private static byte[] applyShardControlBody(
            final ShardId shard,
            final ControlRef controlRef,
            final int controlKind,
            final DestinationLaneId lane,
            final byte[] laneIncarnation,
            final long expectedControlVersion) {
        return applyShardControlBody(
                shard, controlRef, controlKind, lane, laneIncarnation, expectedControlVersion, null);
    }

    private static byte[] applyShardControlBody(
            final ShardId shard,
            final ControlRef controlRef,
            final int controlKind,
            final DestinationLaneId lane,
            final byte[] laneIncarnation,
            final long expectedControlVersion,
            final CloseLaneRequest close) {
        final byte[] subject = CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, shard.routeIncarnation().bytes());
            CanonicalProtobuf.uint32(output, 2, shard.partition());
        });
        final byte[] laneTarget = CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, lane.bytes());
            CanonicalProtobuf.bytes(output, 2, laneIncarnation);
            CanonicalProtobuf.int64(output, 3, expectedControlVersion);
        });
        final byte[] branch =
                switch (controlKind) {
                    case 8, 9 ->
                        CanonicalProtobuf.message(output -> {
                            CanonicalProtobuf.bytes(output, 1, laneTarget);
                            CanonicalProtobuf.bytes(output, 2, controlReason());
                        });
                    case 10 ->
                        CanonicalProtobuf.message(output -> {
                            CanonicalProtobuf.bytes(output, 1, laneTarget);
                            CanonicalProtobuf.bytes(output, 2, acknowledgementSet());
                        });
                    case 11 ->
                        CanonicalProtobuf.message(output -> {
                            CanonicalProtobuf.bytes(output, 1, laneTarget);
                            CanonicalProtobuf.bytes(output, 2, controlReason());
                            CanonicalProtobuf.uint32(output, 3, 1);
                            CanonicalProtobuf.uint32(output, 4, close == null || close.allowOrderBreak() ? 1 : 0);
                            CanonicalProtobuf.bytes(
                                    output,
                                    5,
                                    close == null
                                            ? acknowledgementSet()
                                            : close.acknowledgements().canonicalBytes());
                        });
                    default -> throw new IllegalArgumentException("unsupported test lane control kind");
                };
        final byte[] payload =
                CanonicalProtobuf.message(output -> CanonicalProtobuf.bytes(output, controlKind, branch));
        return CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, subject);
            CanonicalProtobuf.uint32(output, 2, SystemMutationType.APPLY_SHARD_CONTROL.wireValue());
            CanonicalProtobuf.int64(output, 3, 9_000);
            CanonicalProtobuf.bytes(output, 10, controlRef.canonicalBytes());
            CanonicalProtobuf.uint32(output, 11, controlKind);
            CanonicalProtobuf.uint32(output, 12, 1);
            CanonicalProtobuf.bytes(output, 13, Bytes.sha256(Bytes.utf8("lane-control-semantic")));
            CanonicalProtobuf.int64(output, 14, expectedControlVersion);
            CanonicalProtobuf.bytes(output, 15, payload);
        });
    }

    private static byte[] trustSetControlBody(
            final ShardId shard,
            final ControlRef controlRef,
            final int controlKind,
            final PayloadProofTrustSetRef trustSet,
            final byte[] branch) {
        final byte[] subject = CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, shard.routeIncarnation().bytes());
            CanonicalProtobuf.uint32(output, 2, shard.partition());
        });
        final byte[] payload =
                CanonicalProtobuf.message(output -> CanonicalProtobuf.bytes(output, controlKind, branch));
        return CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, subject);
            CanonicalProtobuf.uint32(output, 2, SystemMutationType.APPLY_SHARD_CONTROL.wireValue());
            CanonicalProtobuf.int64(output, 3, 9_000);
            CanonicalProtobuf.bytes(output, 10, controlRef.canonicalBytes());
            CanonicalProtobuf.uint32(output, 11, controlKind);
            CanonicalProtobuf.uint32(output, 12, trustSet.version());
            CanonicalProtobuf.bytes(output, 13, trustSet.semanticHash());
            CanonicalProtobuf.bytes(output, 15, payload);
        });
    }

    private static byte[] profileControlBody(
            final ShardId shard,
            final ControlRef controlRef,
            final int controlKind,
            final ProfileRef profile,
            final byte[] branch) {
        final byte[] subject = CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, shard.routeIncarnation().bytes());
            CanonicalProtobuf.uint32(output, 2, shard.partition());
        });
        final byte[] payload =
                CanonicalProtobuf.message(output -> CanonicalProtobuf.bytes(output, controlKind, branch));
        return CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, subject);
            CanonicalProtobuf.uint32(output, 2, SystemMutationType.APPLY_SHARD_CONTROL.wireValue());
            CanonicalProtobuf.int64(output, 3, 9_000);
            CanonicalProtobuf.bytes(output, 10, controlRef.canonicalBytes());
            CanonicalProtobuf.uint32(output, 11, controlKind);
            CanonicalProtobuf.uint32(output, 12, profile.version());
            CanonicalProtobuf.bytes(output, 13, profile.semanticHash());
            CanonicalProtobuf.bytes(output, 15, payload);
        });
    }

    private static byte[] controlReason() {
        return CanonicalProtobuf.message(output -> CanonicalProtobuf.uint32(output, 1, 1));
    }

    private static byte[] acknowledgementSet() {
        final byte[] scope = Bytes.sha256(Bytes.utf8("lane-control-ack-scope"));
        final byte[] possibleDuplicate = CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.uint32(output, 1, 1);
            CanonicalProtobuf.bytes(output, 2, Bytes.sha256(Bytes.utf8("possible-duplicate")));
            CanonicalProtobuf.bytes(output, 3, scope);
        });
        final byte[] orderLoss = CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.uint32(output, 1, 3);
            CanonicalProtobuf.bytes(output, 2, Bytes.sha256(Bytes.utf8("order-loss")));
            CanonicalProtobuf.bytes(output, 3, scope);
        });
        return CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, possibleDuplicate);
            CanonicalProtobuf.bytes(output, 1, orderLoss);
        });
    }

    private static byte[] publishOutcomeBody(
            final ShardId shard,
            final byte[] attemptId,
            final int sideEffect,
            final int disposition,
            final StableCode stableCode,
            final byte[] evidence,
            final byte[] observedAt) {
        final byte[] retry = sideEffect == 3 ? nestedPlaceholder() : verifiedRetryDecision(stableCode);
        return publishOutcomeBody(
                shard,
                attemptId,
                sideEffect,
                disposition,
                stableCode,
                evidence,
                observedAt,
                retry,
                sideEffect == 3 ? nestedPlaceholder() : chargeVector());
    }

    private static byte[] publishOutcomeBody(
            final ShardId shard,
            final byte[] attemptId,
            final int sideEffect,
            final int disposition,
            final StableCode stableCode,
            final byte[] evidence,
            final byte[] observedAt,
            final byte[] retry) {
        return publishOutcomeBody(
                shard,
                attemptId,
                sideEffect,
                disposition,
                stableCode,
                evidence,
                observedAt,
                retry,
                sideEffect == 3 ? nestedPlaceholder() : chargeVector());
    }

    private static byte[] publishOutcomeBody(
            final ShardId shard,
            final byte[] attemptId,
            final int sideEffect,
            final int disposition,
            final StableCode stableCode,
            final byte[] evidence,
            final byte[] observedAt,
            final byte[] retry,
            final byte[] transfer) {
        final byte[] subject = CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, shard.routeIncarnation().bytes());
            CanonicalProtobuf.uint32(output, 2, shard.partition());
        });
        return CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, subject);
            CanonicalProtobuf.uint32(output, 2, SystemMutationType.PUBLISH_OUTCOME.wireValue());
            CanonicalProtobuf.int64(output, 3, 9_000);
            CanonicalProtobuf.bytes(output, 10, attemptId);
            CanonicalProtobuf.uint32(output, 11, sideEffect);
            CanonicalProtobuf.uint32(output, 12, disposition);
            CanonicalProtobuf.uint32(output, 13, stableCode.wireValue());
            if (sideEffect != 3) {
                CanonicalProtobuf.bytes(output, 14, publishEvidence(attemptId, sideEffect == 1, stableCode));
            }
            CanonicalProtobuf.bytes(output, 15, transfer);
            CanonicalProtobuf.bytes(output, 16, observedAt);
            CanonicalProtobuf.bytes(output, 17, retry);
        });
    }

    private static byte[] unknownRetryDecision(final StableCode cause, final long nextRetryAt) {
        return unknownRetryDecisionWithFirstAttempt(cause, 2_000, nextRetryAt);
    }

    private static byte[] unknownRetryDecisionWithFirstAttempt(
            final StableCode cause, final long firstAttemptAt, final long nextRetryAt) {
        final byte[] policy = CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, Bytes.utf8("unknown-retry-policy"));
            CanonicalProtobuf.uint32(output, 2, 1);
            CanonicalProtobuf.bytes(output, 3, Bytes.sha256(Bytes.utf8("unknown-retry-policy-hash")));
        });
        return CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.uint32(output, 1, 2);
            CanonicalProtobuf.bytes(output, 2, policy);
            CanonicalProtobuf.uint32(output, 3, 1);
            CanonicalProtobuf.int64(output, 4, firstAttemptAt);
            CanonicalProtobuf.int64(output, 5, 5_000);
            CanonicalProtobuf.int64(output, 6, nextRetryAt);
            CanonicalProtobuf.uint32(output, 7, 1);
            CanonicalProtobuf.uint32(output, 8, cause.wireValue());
            CanonicalProtobuf.uint32(output, 9, 1);
        });
    }

    private static byte[] retryDecisionForPolicy(
            final RetryPolicySemantic policy,
            final int kind,
            final StableCode cause,
            final long completedAttemptNo,
            final long firstAttemptAt,
            final long retryDeadline,
            final Long nextRetryAt) {
        return CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.uint32(output, 1, kind);
            CanonicalProtobuf.bytes(output, 2, policy.ref().canonicalBytes());
            CanonicalProtobuf.uint64(output, 3, completedAttemptNo);
            CanonicalProtobuf.int64(output, 4, firstAttemptAt);
            CanonicalProtobuf.int64(output, 5, retryDeadline);
            if (nextRetryAt != null) {
                CanonicalProtobuf.int64(output, 6, nextRetryAt);
            }
            CanonicalProtobuf.uint32(output, 7, RetryPolicySemantic.JITTER_ALGORITHM_VERSION);
            CanonicalProtobuf.uint32(output, 8, cause.wireValue());
            CanonicalProtobuf.uint32(output, 9, RetryJitter.MESSAGE_PUBLISH);
        });
    }

    private static byte[] uncertainHoldRetryDecision(final StableCode cause) {
        final byte[] policy = CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, Bytes.utf8("recovery-hold-policy"));
            CanonicalProtobuf.uint32(output, 2, 1);
            CanonicalProtobuf.bytes(output, 3, Bytes.sha256(Bytes.utf8("recovery-hold-policy-hash")));
        });
        return CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.uint32(output, 1, 5);
            CanonicalProtobuf.bytes(output, 2, policy);
            CanonicalProtobuf.uint32(output, 3, 1);
            CanonicalProtobuf.int64(output, 4, 2_000);
            CanonicalProtobuf.int64(output, 5, 5_000);
            CanonicalProtobuf.uint32(output, 7, 1);
            CanonicalProtobuf.uint32(output, 8, cause.wireValue());
            CanonicalProtobuf.uint32(output, 9, 1);
        });
    }

    private static byte[] verifiedRetryDecision(final StableCode stableCode) {
        return verifiedRetryDecision(stableCode, 2_000, 5_000);
    }

    private static byte[] verifiedRetryDecision(
            final StableCode stableCode, final long firstAttemptAt, final long retryDeadline) {
        final byte[] policy = CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, Bytes.utf8("policy"));
            CanonicalProtobuf.uint32(output, 2, 1);
            CanonicalProtobuf.bytes(output, 3, Bytes.sha256(Bytes.utf8("policy-hash")));
        });
        return CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.uint32(output, 1, 1);
            CanonicalProtobuf.bytes(output, 2, policy);
            CanonicalProtobuf.uint32(output, 3, 1);
            CanonicalProtobuf.int64(output, 4, firstAttemptAt);
            CanonicalProtobuf.int64(output, 5, retryDeadline);
            CanonicalProtobuf.uint32(output, 7, 1);
            CanonicalProtobuf.uint32(output, 8, stableCode.wireValue());
            CanonicalProtobuf.uint32(output, 9, 1);
        });
    }

    private static byte[] publishNotPublishedBody(
            final ShardId shard,
            final byte[] attemptId,
            final int disposition,
            final StableCode stableCode,
            final long nextRetryAt) {
        return publishNotPublishedBody(shard, attemptId, disposition, stableCode, nextRetryAt, 2_000, 5_000);
    }

    private static byte[] publishNotPublishedBody(
            final ShardId shard,
            final byte[] attemptId,
            final int disposition,
            final StableCode stableCode,
            final long nextRetryAt,
            final long firstAttemptAt,
            final long retryDeadline) {
        final byte[] subject = CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, shard.routeIncarnation().bytes());
            CanonicalProtobuf.uint32(output, 2, shard.partition());
        });
        final byte[] policy = CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, Bytes.utf8("policy"));
            CanonicalProtobuf.uint32(output, 2, 1);
            CanonicalProtobuf.bytes(output, 3, Bytes.sha256(Bytes.utf8("policy-hash")));
        });
        final byte[] retry = CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.uint32(
                    output,
                    1,
                    switch (disposition) {
                        case 1 -> 2;
                        case 2 -> 3;
                        case 3 -> 4;
                        default -> throw new IllegalArgumentException("invalid test disposition");
                    });
            CanonicalProtobuf.bytes(output, 2, policy);
            CanonicalProtobuf.uint32(output, 3, 1);
            CanonicalProtobuf.int64(output, 4, firstAttemptAt);
            CanonicalProtobuf.int64(output, 5, retryDeadline);
            if (disposition != 2) {
                CanonicalProtobuf.int64(output, 6, nextRetryAt);
            }
            CanonicalProtobuf.uint32(output, 7, 1);
            CanonicalProtobuf.uint32(output, 8, stableCode.wireValue());
            CanonicalProtobuf.uint32(output, 9, 1);
        });
        return CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, subject);
            CanonicalProtobuf.uint32(output, 2, SystemMutationType.PUBLISH_OUTCOME.wireValue());
            CanonicalProtobuf.int64(output, 3, 9_000);
            CanonicalProtobuf.bytes(output, 10, attemptId);
            CanonicalProtobuf.uint32(output, 11, 2);
            CanonicalProtobuf.uint32(output, 12, disposition);
            CanonicalProtobuf.uint32(output, 13, stableCode.wireValue());
            CanonicalProtobuf.bytes(output, 14, publishEvidence(attemptId, false, stableCode));
            CanonicalProtobuf.bytes(output, 15, chargeVector());
            CanonicalProtobuf.bytes(
                    output,
                    16,
                    new TrustedUtcIntervalEvidence(
                                    2_002,
                                    2_002,
                                    TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                                    Bytes.utf8("clock"),
                                    1,
                                    4,
                                    4,
                                    Bytes.sha256(Bytes.utf8("retry-proof")),
                                    0,
                                    null)
                            .canonicalBytes());
            CanonicalProtobuf.bytes(output, 17, retry);
        });
    }

    private static byte[] evidenceResolutionBody(
            final ShardId shard,
            final byte[] attemptId,
            final StableCode stableCode,
            final int sideEffect,
            final int disposition,
            final byte[] observedAt) {
        return evidenceResolutionBody(
                shard, attemptId, stableCode, sideEffect, disposition, observedAt, chargeVector());
    }

    private static byte[] evidenceResolutionBody(
            final ShardId shard,
            final byte[] attemptId,
            final StableCode stableCode,
            final int sideEffect,
            final int disposition,
            final byte[] observedAt,
            final byte[] transfer) {
        final byte[] subject = CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, shard.routeIncarnation().bytes());
            CanonicalProtobuf.uint32(output, 2, shard.partition());
        });
        final byte[] policy = CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, Bytes.utf8("policy"));
            CanonicalProtobuf.uint32(output, 2, 1);
            CanonicalProtobuf.bytes(output, 3, Bytes.sha256(Bytes.utf8("policy-hash")));
        });
        final byte[] retry = CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.uint32(output, 1, sideEffect == 1 ? 1 : disposition == 3 ? 4 : 2);
            CanonicalProtobuf.bytes(output, 2, policy);
            CanonicalProtobuf.uint32(output, 3, 1);
            CanonicalProtobuf.int64(output, 4, 2_000);
            CanonicalProtobuf.int64(output, 5, 5_000);
            if (sideEffect == 2 && disposition != 2) {
                CanonicalProtobuf.int64(output, 6, 2_002);
            }
            CanonicalProtobuf.uint32(output, 7, 1);
            CanonicalProtobuf.uint32(output, 8, stableCode.wireValue());
            CanonicalProtobuf.uint32(output, 9, 1);
        });
        return CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, subject);
            CanonicalProtobuf.uint32(output, 2, SystemMutationType.EVIDENCE_RESOLUTION.wireValue());
            CanonicalProtobuf.int64(output, 3, 9_000);
            CanonicalProtobuf.bytes(output, 10, attemptId);
            CanonicalProtobuf.bytes(output, 11, evidenceCursor());
            CanonicalProtobuf.bytes(output, 12, publishEvidence(attemptId, sideEffect == 1, stableCode));
            CanonicalProtobuf.uint32(output, 13, stableCode.wireValue());
            CanonicalProtobuf.uint32(output, 14, sideEffect);
            CanonicalProtobuf.uint32(output, 15, disposition);
            CanonicalProtobuf.bytes(output, 16, transfer);
            CanonicalProtobuf.bytes(output, 17, observedAt);
            CanonicalProtobuf.bytes(output, 18, retry);
        });
    }

    private static byte[] resolveUncertainRetryBody(
            final ShardId shard,
            final ControlRef controlRef,
            final DestinationLaneId lane,
            final byte[] laneIncarnation,
            final DelayMessageId messageId,
            final int generation,
            final byte[] attemptId,
            final byte[] acknowledgementHash) {
        final byte[] subject = CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, shard.routeIncarnation().bytes());
            CanonicalProtobuf.uint32(output, 2, shard.partition());
        });
        return CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, subject);
            CanonicalProtobuf.uint32(output, 2, SystemMutationType.RESOLVE_UNCERTAIN.wireValue());
            CanonicalProtobuf.int64(output, 3, 9_000);
            CanonicalProtobuf.bytes(output, 10, controlRef.canonicalBytes());
            CanonicalProtobuf.bytes(output, 11, lane.bytes());
            CanonicalProtobuf.bytes(output, 12, laneIncarnation);
            CanonicalProtobuf.bytes(output, 13, messageId.bytes());
            CanonicalProtobuf.uint32(output, 14, generation);
            CanonicalProtobuf.bytes(output, 15, attemptId);
            CanonicalProtobuf.uint32(output, 16, 3);
            CanonicalProtobuf.uint32(output, 18, 1);
            CanonicalProtobuf.uint32(output, 19, 0);
            CanonicalProtobuf.bytes(output, 20, acknowledgementHash);
        });
    }

    private static byte[] resolveUncertainEvidenceBody(
            final ShardId shard,
            final ControlRef controlRef,
            final DestinationLaneId lane,
            final byte[] laneIncarnation,
            final DelayMessageId messageId,
            final int generation,
            final byte[] attemptId,
            final int resolutionKind,
            final byte[] evidence) {
        final byte[] subject = CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, shard.routeIncarnation().bytes());
            CanonicalProtobuf.uint32(output, 2, shard.partition());
        });
        return CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, subject);
            CanonicalProtobuf.uint32(output, 2, SystemMutationType.RESOLVE_UNCERTAIN.wireValue());
            CanonicalProtobuf.int64(output, 3, 9_000);
            CanonicalProtobuf.bytes(output, 10, controlRef.canonicalBytes());
            CanonicalProtobuf.bytes(output, 11, lane.bytes());
            CanonicalProtobuf.bytes(output, 12, laneIncarnation);
            CanonicalProtobuf.bytes(output, 13, messageId.bytes());
            CanonicalProtobuf.uint32(output, 14, generation);
            CanonicalProtobuf.bytes(output, 15, attemptId);
            CanonicalProtobuf.uint32(output, 16, resolutionKind);
            CanonicalProtobuf.bytes(output, 17, evidence);
            CanonicalProtobuf.uint32(output, 18, 0);
            CanonicalProtobuf.uint32(output, 19, 0);
        });
    }

    private static byte[] resolvePossibleDeliveryTerminalBody(
            final ShardId shard,
            final ControlRef controlRef,
            final DestinationLaneId lane,
            final byte[] laneIncarnation,
            final DelayMessageId messageId,
            final int generation,
            final byte[] attemptId,
            final byte[] acknowledgementHash) {
        final byte[] subject = CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, shard.routeIncarnation().bytes());
            CanonicalProtobuf.uint32(output, 2, shard.partition());
        });
        return CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, subject);
            CanonicalProtobuf.uint32(output, 2, SystemMutationType.RESOLVE_UNCERTAIN.wireValue());
            CanonicalProtobuf.int64(output, 3, 9_000);
            CanonicalProtobuf.bytes(output, 10, controlRef.canonicalBytes());
            CanonicalProtobuf.bytes(output, 11, lane.bytes());
            CanonicalProtobuf.bytes(output, 12, laneIncarnation);
            CanonicalProtobuf.bytes(output, 13, messageId.bytes());
            CanonicalProtobuf.uint32(output, 14, generation);
            CanonicalProtobuf.bytes(output, 15, attemptId);
            CanonicalProtobuf.uint32(output, 16, 4);
            CanonicalProtobuf.uint32(output, 18, 0);
            CanonicalProtobuf.uint32(output, 19, 1);
            CanonicalProtobuf.bytes(output, 20, acknowledgementHash);
        });
    }

    private static byte[] replayDeadLetterBody(
            final ShardId shard,
            final ControlRef controlRef,
            final DelayMessageId messageId,
            final int generation,
            final long stateVersion,
            final long deliverAt,
            final long expireAt) {
        final byte[] subject = CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, shard.routeIncarnation().bytes());
            CanonicalProtobuf.uint32(output, 2, shard.partition());
        });
        return CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, subject);
            CanonicalProtobuf.uint32(output, 2, SystemMutationType.REPLAY_DEAD_LETTER.wireValue());
            CanonicalProtobuf.int64(output, 3, 9_000);
            CanonicalProtobuf.bytes(output, 10, controlRef.canonicalBytes());
            CanonicalProtobuf.bytes(output, 11, messageId.bytes());
            CanonicalProtobuf.uint32(output, 12, generation);
            CanonicalProtobuf.uint32(output, 13, stateVersion);
            CanonicalProtobuf.int64(output, 14, deliverAt);
            CanonicalProtobuf.int64(output, 15, expireAt);
            CanonicalProtobuf.bytes(
                    output,
                    16,
                    new com.nereusstream.delay.protocol.RetryPolicyRef(
                                    Bytes.utf8("replay-policy"), 1, Bytes.sha256(Bytes.utf8("replay-policy-semantic")))
                            .canonicalBytes());
            CanonicalProtobuf.uint32(output, 17, 0);
        });
    }

    private static byte[] claimResultBody(
            final ShardId shard,
            final byte[] claimId,
            final DelayMessageId messageId,
            final int generation,
            final DestinationLaneId lane,
            final byte[] laneIncarnation,
            final long laneControlVersion,
            final long runtimeLaneVersion,
            final byte[] timelineKey,
            final byte[] owner,
            final byte[] storeIncarnation,
            final long claimDeadline,
            final int sourceWorkKind,
            final long observedAtEarliest,
            final long observedAtLatest) {
        return claimResultBody(
                shard,
                claimId,
                messageId,
                generation,
                lane,
                laneIncarnation,
                laneControlVersion,
                runtimeLaneVersion,
                timelineKey,
                owner,
                storeIncarnation,
                claimDeadline,
                sourceWorkKind,
                observedAtEarliest,
                observedAtLatest,
                chargeVector());
    }

    private static byte[] claimResultBody(
            final ShardId shard,
            final byte[] claimId,
            final DelayMessageId messageId,
            final int generation,
            final DestinationLaneId lane,
            final byte[] laneIncarnation,
            final long laneControlVersion,
            final long runtimeLaneVersion,
            final byte[] timelineKey,
            final byte[] owner,
            final byte[] storeIncarnation,
            final long claimDeadline,
            final int sourceWorkKind,
            final long observedAtEarliest,
            final long observedAtLatest,
            final byte[] transfer) {
        final byte[] subject = CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, shard.routeIncarnation().bytes());
            CanonicalProtobuf.uint32(output, 2, shard.partition());
        });
        final byte[] precondition = CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, claimId);
            CanonicalProtobuf.bytes(output, 2, messageId.bytes());
            CanonicalProtobuf.uint32(output, 3, generation);
            CanonicalProtobuf.int64(output, 4, 1);
            CanonicalProtobuf.bytes(output, 5, lane.bytes());
            CanonicalProtobuf.bytes(output, 6, laneIncarnation);
            CanonicalProtobuf.int64(output, 7, laneControlVersion);
            CanonicalProtobuf.int64(output, 8, runtimeLaneVersion);
            CanonicalProtobuf.bytes(output, 9, Bytes.sha256(timelineKey));
            CanonicalProtobuf.bytes(output, 12, chargeVector());
            CanonicalProtobuf.int64(output, 13, claimDeadline);
            CanonicalProtobuf.bytes(
                    output, 14, AuthorIdentity.decode(owner).asOwnerIdentity().canonicalBytes());
            CanonicalProtobuf.bytes(output, 15, storeIncarnation);
            CanonicalProtobuf.uint32(output, 16, sourceWorkKind);
            CanonicalProtobuf.uint32(output, 17, 0);
            CanonicalProtobuf.uint32(output, 18, 0);
            CanonicalProtobuf.bytes(output, 19, Bytes.sha256(Bytes.utf8("nereus-delay-attempt-obligation-set\0")));
            CanonicalProtobuf.bytes(
                    output, 20, claimTimelineSemanticDigest(messageId, lane, timelineKey, sourceWorkKind));
        });
        final byte[] observedAt = new TrustedUtcIntervalEvidence(
                        observedAtEarliest,
                        observedAtLatest,
                        TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                        Bytes.utf8("claim-clock"),
                        1,
                        1,
                        1,
                        Bytes.sha256(Bytes.utf8("claim-result-proof")),
                        0,
                        null)
                .canonicalBytes();
        return CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, subject);
            CanonicalProtobuf.uint32(output, 2, SystemMutationType.CLAIM_RESULT.wireValue());
            CanonicalProtobuf.int64(output, 3, 9_000);
            CanonicalProtobuf.bytes(output, 10, claimId);
            CanonicalProtobuf.bytes(output, 11, messageId.bytes());
            CanonicalProtobuf.uint32(output, 12, generation);
            CanonicalProtobuf.bytes(output, 13, lane.bytes());
            CanonicalProtobuf.bytes(output, 14, laneIncarnation);
            CanonicalProtobuf.bytes(output, 15, precondition);
            CanonicalProtobuf.uint32(output, 16, 1);
            CanonicalProtobuf.uint32(output, 17, StableCode.CLAIM_PERMANENT_FAILURE.wireValue());
            CanonicalProtobuf.bytes(output, 18, observedAt);
            CanonicalProtobuf.bytes(output, 20, transfer);
        });
    }

    private static byte[] claimTimelineSemanticDigest(
            final DelayMessageId messageId,
            final DestinationLaneId lane,
            final byte[] timelineKey,
            final int sourceWorkKind) {
        final byte[] semanticFields = CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.uint32(output, 1, sourceWorkKind);
            CanonicalProtobuf.bytes(output, 2, timelineKey);
            CanonicalProtobuf.bytes(output, 3, Bytes.sha256(timelineKey));
            CanonicalProtobuf.int64(output, 4, 2_000);
            CanonicalProtobuf.int64(output, 5, 2_000);
            CanonicalProtobuf.uint32(output, 6, 1);
            CanonicalProtobuf.uint32(output, 8, 0);
            CanonicalProtobuf.uint32(output, 9, 1);
        });
        return Bytes.sha256(Bytes.utf8("nereus-delay-timeline-work-semantic\0"), semanticFields);
    }

    private static byte[] chargeVector() {
        return CanonicalProtobuf.message(output -> {
            for (int number = 1; number <= 17; number++) {
                CanonicalProtobuf.uint32(output, number, 0);
            }
        });
    }

    private static byte[] chargeVectorWithActiveMessages(final long activeMessages) {
        return CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.uint64(output, 1, activeMessages);
            for (int number = 2; number <= 17; number++) {
                CanonicalProtobuf.uint64(output, number, 0);
            }
        });
    }

    private static CapacityVector capacityVector(final CapacityDimension dimension, final long amount) {
        return new CapacityVector(capacityAmounts(dimension, amount));
    }

    private static long[] capacityAmounts(final CapacityDimension dimension, final long amount) {
        final long[] result = new long[CapacityDimension.COUNT];
        result[dimension.wireValue() - 1] = amount;
        return result;
    }

    private static ShardCapacityEnvelope capacityEnvelopeWithNonOutcomeReserve() {
        final PublishAdmissionBody.ChargeVector logicalLimit =
                new PublishAdmissionBody.ChargeVector(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
        final QuotaGrantRef logicalGrant =
                new QuotaGrantRef(Bytes.sha256(Bytes.utf8("control-reserve-logical-grant")), 1, logicalLimit);
        final CapacityVector nonOutcomeVector = capacityVector(CapacityDimension.CONTROL_RESERVE_BYTES, 3);
        final CapacityGrant outcome = new CapacityGrant(
                CapacityGrantKind.OUTCOME_RESERVE,
                Bytes.sha256(Bytes.utf8("control-reserve-outcome-grant")),
                1,
                CapacityVector.empty());
        final CapacityGrant nonOutcome = new CapacityGrant(
                CapacityGrantKind.NON_OUTCOME_CONTROL,
                Bytes.sha256(Bytes.utf8("control-reserve-non-outcome-grant")),
                1,
                nonOutcomeVector);
        final CapacityGrant recovery = new CapacityGrant(
                CapacityGrantKind.RECOVERY_WORKING,
                Bytes.sha256(Bytes.utf8("control-reserve-recovery-grant")),
                1,
                CapacityVector.empty());
        final CapacityGrant emergency = new CapacityGrant(
                CapacityGrantKind.EMERGENCY_HEADROOM,
                Bytes.sha256(Bytes.utf8("control-reserve-emergency-grant")),
                1,
                CapacityVector.empty());
        return new ShardCapacityEnvelope(
                Bytes.sha256(Bytes.utf8("control-reserve-envelope")),
                1,
                logicalGrant,
                nonOutcomeVector,
                outcome,
                nonOutcome,
                recovery,
                emergency,
                Bytes.sha256(Bytes.utf8("control-reserve-artifact")));
    }

    private static ShardCapacityEnvelope capacityEnvelopeWithSystemWriterReserve() {
        final PublishAdmissionBody.ChargeVector logicalLimit =
                new PublishAdmissionBody.ChargeVector(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
        final QuotaGrantRef logicalGrant =
                new QuotaGrantRef(Bytes.sha256(Bytes.utf8("system-writer-logical-grant")), 1, logicalLimit);
        final long[] writerAmounts = new long[CapacityDimension.COUNT];
        writerAmounts[CapacityDimension.SYSTEM_WRITER_RESERVED_RECORDS.wireValue() - 1] = 2;
        writerAmounts[CapacityDimension.SYSTEM_WRITER_RESERVED_BYTES.wireValue() - 1] = 4;
        writerAmounts[CapacityDimension.SYSTEM_WRITER_RESERVED_BYTES_PER_SECOND.wireValue() - 1] = 8;
        writerAmounts[CapacityDimension.CONTROL_RESERVE_BYTES.wireValue() - 1] = 3;
        final CapacityVector writerVector = new CapacityVector(writerAmounts);
        final CapacityGrant outcome = new CapacityGrant(
                CapacityGrantKind.OUTCOME_RESERVE,
                Bytes.sha256(Bytes.utf8("system-writer-outcome-grant")),
                1,
                CapacityVector.empty());
        final CapacityGrant nonOutcome = new CapacityGrant(
                CapacityGrantKind.NON_OUTCOME_CONTROL,
                Bytes.sha256(Bytes.utf8("system-writer-non-outcome-grant")),
                1,
                writerVector);
        final CapacityGrant recovery = new CapacityGrant(
                CapacityGrantKind.RECOVERY_WORKING,
                Bytes.sha256(Bytes.utf8("system-writer-recovery-grant")),
                1,
                CapacityVector.empty());
        final CapacityGrant emergency = new CapacityGrant(
                CapacityGrantKind.EMERGENCY_HEADROOM,
                Bytes.sha256(Bytes.utf8("system-writer-emergency-grant")),
                1,
                CapacityVector.empty());
        return new ShardCapacityEnvelope(
                Bytes.sha256(Bytes.utf8("system-writer-envelope")),
                1,
                logicalGrant,
                writerVector,
                outcome,
                nonOutcome,
                recovery,
                emergency,
                Bytes.sha256(Bytes.utf8("system-writer-artifact")));
    }

    private static ShardCapacityEnvelope capacityEnvelope(final long envelopeVersion) {
        final PublishAdmissionBody.ChargeVector logicalLimit =
                new PublishAdmissionBody.ChargeVector(0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 0, 0, 0, 0, 0, 0, 0);
        final QuotaGrantRef logicalGrant =
                new QuotaGrantRef(Bytes.sha256(Bytes.utf8("bound-capacity-logical-grant")), 1, logicalLimit);
        final long[] outcomeAmounts = new long[CapacityDimension.COUNT];
        outcomeAmounts[CapacityDimension.RESULT_RECORDS.wireValue() - 1] = 1;
        outcomeAmounts[CapacityDimension.RESULT_BYTES.wireValue() - 1] = 1;
        final CapacityVector outcomeVector = new CapacityVector(outcomeAmounts);
        final CapacityGrant outcomeGrant = new CapacityGrant(
                CapacityGrantKind.OUTCOME_RESERVE,
                Bytes.sha256(Bytes.utf8("bound-capacity-outcome-grant")),
                1,
                outcomeVector);
        final CapacityVector empty = CapacityVector.empty();
        final CapacityGrant nonOutcome = new CapacityGrant(
                CapacityGrantKind.NON_OUTCOME_CONTROL,
                Bytes.sha256(Bytes.utf8("bound-capacity-non-outcome-grant")),
                1,
                empty);
        final CapacityGrant recovery = new CapacityGrant(
                CapacityGrantKind.RECOVERY_WORKING,
                Bytes.sha256(Bytes.utf8("bound-capacity-recovery-grant")),
                1,
                empty);
        final CapacityGrant emergency = new CapacityGrant(
                CapacityGrantKind.EMERGENCY_HEADROOM,
                Bytes.sha256(Bytes.utf8("bound-capacity-emergency-grant")),
                1,
                empty);
        return new ShardCapacityEnvelope(
                Bytes.sha256(Bytes.utf8("bound-capacity-envelope-" + envelopeVersion)),
                envelopeVersion,
                logicalGrant,
                outcomeVector,
                outcomeGrant,
                nonOutcome,
                recovery,
                emergency,
                Bytes.sha256(Bytes.utf8("bound-capacity-artifact")));
    }

    private static byte[] replaceAdmissionCharge(final byte[] body, final long resultRecords, final long resultBytes) {
        final byte[] charge = CanonicalProtobuf.message(output -> {
            for (int number = 1; number <= 17; number++) {
                final long value = number == 9 ? resultRecords : number == 10 ? resultBytes : 0;
                CanonicalProtobuf.uint64(output, number, value);
            }
        });
        final CanonicalProtobuf.Reader reader = new CanonicalProtobuf.Reader(body);
        return CanonicalProtobuf.message(output -> {
            while (reader.hasRemaining()) {
                final CanonicalProtobuf.Reader.Field field = reader.next();
                if (field.number() == 19) {
                    CanonicalProtobuf.bytes(output, 19, charge);
                } else if (field.wireType() == 0) {
                    CanonicalProtobuf.uint64Bits(output, field.number(), field.unsignedValue());
                } else {
                    CanonicalProtobuf.bytes(output, field.number(), field.rawValue());
                }
            }
        });
    }

    private static byte[] replaceAdmissionClaim(
            final byte[] body, final ClaimRecord claim, final byte[] storeIncarnation) {
        final List<CanonicalProtobuf.Reader.Field> fields = new ArrayList<>();
        final CanonicalProtobuf.Reader reader = new CanonicalProtobuf.Reader(body);
        while (reader.hasRemaining()) {
            fields.add(reader.next());
        }
        final byte[] certificate = fields.stream()
                .filter(field -> field.number() == 23)
                .findFirst()
                .map(field -> replaceReadyCertificate(field.rawValue(), storeIncarnation))
                .orElseThrow();
        final byte[] certificateDigest = readyCertificateDigest(certificate);
        return CanonicalProtobuf.message(output -> {
            for (CanonicalProtobuf.Reader.Field field : fields) {
                switch (field.number()) {
                    case 11 -> CanonicalProtobuf.bytes(output, 11, storeIncarnation);
                    case 12 -> CanonicalProtobuf.bytes(output, 12, claim.claimId());
                    case 20 -> CanonicalProtobuf.bytes(output, 20, certificateDigest);
                    case 23 -> CanonicalProtobuf.bytes(output, 23, certificate);
                    case 25 -> CanonicalProtobuf.bytes(output, 25, claim.preconditionBytes());
                    default -> {
                        if (field.wireType() == 0) {
                            CanonicalProtobuf.uint64Bits(output, field.number(), field.unsignedValue());
                        } else {
                            CanonicalProtobuf.bytes(output, field.number(), field.rawValue());
                        }
                    }
                }
            }
        });
    }

    private static byte[] replaceReadyCertificate(final byte[] encoded, final byte[] storeIncarnation) {
        final CanonicalProtobuf.Reader reader = new CanonicalProtobuf.Reader(encoded);
        final byte[] prefix = CanonicalProtobuf.message(output -> {
            while (reader.hasRemaining()) {
                final CanonicalProtobuf.Reader.Field field = reader.next();
                if (field.number() == 16) {
                    break;
                }
                if (field.number() == 3) {
                    CanonicalProtobuf.bytes(output, 3, storeIncarnation);
                } else if (field.wireType() == 0) {
                    CanonicalProtobuf.uint64Bits(output, field.number(), field.unsignedValue());
                } else {
                    CanonicalProtobuf.bytes(output, field.number(), field.rawValue());
                }
            }
        });
        return CanonicalProtobuf.message(output -> {
            final CanonicalProtobuf.Reader prefixReader = new CanonicalProtobuf.Reader(prefix);
            while (prefixReader.hasRemaining()) {
                final CanonicalProtobuf.Reader.Field field = prefixReader.next();
                if (field.wireType() == 0) {
                    CanonicalProtobuf.uint64Bits(output, field.number(), field.unsignedValue());
                } else {
                    CanonicalProtobuf.bytes(output, field.number(), field.rawValue());
                }
            }
            CanonicalProtobuf.bytes(output, 16, Bytes.sha256(Bytes.utf8("nereus-delay-ready-certificate\0"), prefix));
        });
    }

    private static byte[] readyCertificateDigest(final byte[] certificate) {
        final CanonicalProtobuf.Reader reader = new CanonicalProtobuf.Reader(certificate);
        final byte[] prefix = CanonicalProtobuf.message(output -> {
            while (reader.hasRemaining()) {
                final CanonicalProtobuf.Reader.Field field = reader.next();
                if (field.number() == 16) {
                    break;
                }
                if (field.wireType() == 0) {
                    CanonicalProtobuf.uint64Bits(output, field.number(), field.unsignedValue());
                } else {
                    CanonicalProtobuf.bytes(output, field.number(), field.rawValue());
                }
            }
        });
        return Bytes.sha256(Bytes.utf8("nereus-delay-ready-certificate\0"), prefix);
    }

    private static byte[] nestedPlaceholder() {
        return CanonicalProtobuf.message(output -> CanonicalProtobuf.bytes(output, 1, new byte[] {1}));
    }

    private static byte[] publishOutcomeLogicalIdentity(final byte[] body) {
        return PublishOutcomeBody.decode(body).initialLogicalOperationIdentity();
    }

    private static byte[] evidenceResolutionLogicalIdentity(final byte[] body) {
        return PublishOutcomeBody.decodeEvidenceResolution(body).evidenceResolutionLogicalOperationIdentity();
    }

    private static byte[] evidenceCursor() {
        return EvidenceCursor.kafka(
                        Bytes.sha256(Bytes.utf8("evidence-resolution-lane")),
                        new byte[16],
                        java.util.Arrays.copyOf(Bytes.sha256(Bytes.utf8("evidence-resolution-topic")), 16),
                        0,
                        1,
                        2_002,
                        1,
                        1)
                .canonicalBytes();
    }

    private static byte[] publishEvidence(
            final byte[] attemptId, final boolean published, final StableCode stableCode) {
        final byte[] owner = com.nereusstream.delay.protocol.ExternalDeliveryIdentity.publishAttempt(attemptId)
                .canonicalBytes();
        final byte[] branch = published
                ? CanonicalProtobuf.message(output -> {
                    CanonicalProtobuf.bytes(
                            output,
                            1,
                            com.nereusstream.delay.protocol.BrokerResourceIdentity.kafka(
                                            new com.nereusstream.delay.protocol.KafkaBrokerResourceIdentity(
                                                    "cluster-a",
                                                    java.util.UUID.nameUUIDFromBytes(
                                                            Bytes.utf8("publish-evidence-topic"))))
                                    .canonicalBytes());
                    CanonicalProtobuf.uint32(output, 2, 0);
                    CanonicalProtobuf.uint64(output, 3, 1);
                    CanonicalProtobuf.uint64(output, 5, 2_002);
                    CanonicalProtobuf.bytes(output, 6, owner);
                    CanonicalProtobuf.bytes(output, 7, Bytes.sha256(Bytes.utf8("prepared-evidence")));
                    CanonicalProtobuf.bytes(output, 8, Bytes.sha256(Bytes.utf8("response-evidence")));
                })
                : CanonicalProtobuf.message(output -> {
                    CanonicalProtobuf.bytes(
                            output, 1, com.nereusstream.delay.protocol.ProtocolTestFixtures.baselineKafkaChannel());
                    CanonicalProtobuf.bytes(output, 2, owner);
                    CanonicalProtobuf.bytes(output, 3, Bytes.sha256(Bytes.utf8("prepared-evidence")));
                    CanonicalProtobuf.uint32(output, 4, 1);
                    CanonicalProtobuf.bytes(output, 5, Bytes.sha256(Bytes.utf8("request-evidence")));
                    CanonicalProtobuf.uint32(output, 6, 1);
                    CanonicalProtobuf.uint32(output, 7, stableCode.wireValue());
                });
        return com.nereusstream.delay.protocol.PublishEvidence.create(
                        published
                                ? com.nereusstream.delay.protocol.PublishEvidenceKind.KAFKA_PRODUCE_ACK
                                : com.nereusstream.delay.protocol.PublishEvidenceKind.ADAPTER_NON_SUBMISSION,
                        published
                                ? com.nereusstream.delay.protocol.EvidenceVerificationStatus.VERIFIED_PUBLISHED
                                : com.nereusstream.delay.protocol.EvidenceVerificationStatus.VERIFIED_NOT_PUBLISHED,
                        branch)
                .canonicalBytes();
    }

    private static int compareObligations(final AttemptObligationRef left, final AttemptObligationRef right) {
        final int id = compareUnsigned(left.publishAttemptId(), right.publishAttemptId());
        return id != 0 ? id : compareUnsigned(left.encodedInflightKey(), right.encodedInflightKey());
    }

    private static int compareUnsigned(final byte[] left, final byte[] right) {
        final int length = Math.min(left.length, right.length);
        for (int index = 0; index < length; index++) {
            final int comparison = Integer.compare(left[index] & 0xff, right[index] & 0xff);
            if (comparison != 0) {
                return comparison;
            }
        }
        return Integer.compare(left.length, right.length);
    }

    private static byte[] resourceRetireBody(
            final ShardId shard, final byte[] resource, final long expectedVersion, final byte[] protections) {
        return CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, CanonicalProtobuf.message(subject -> {
                CanonicalProtobuf.bytes(subject, 1, shard.routeIncarnation().bytes());
                CanonicalProtobuf.uint32(subject, 2, shard.partition());
            }));
            CanonicalProtobuf.uint32(output, 2, SystemMutationType.RESOURCE_RETIRE_INTENT.wireValue());
            CanonicalProtobuf.int64(output, 3, 9_000);
            CanonicalProtobuf.uint32(output, 10, ResourceKind.LOCAL_STORE.wireValue());
            CanonicalProtobuf.bytes(output, 11, resource);
            CanonicalProtobuf.uint64Bits(output, 12, expectedVersion);
            CanonicalProtobuf.bytes(output, 13, protections);
        });
    }

    private static byte[] localStoreResource(final ShardId shard) {
        return CanonicalProtobuf.message(
                output -> CanonicalProtobuf.bytes(output, 7, CanonicalProtobuf.message(local -> {
                    CanonicalProtobuf.bytes(local, 1, CanonicalProtobuf.message(subject -> {
                        CanonicalProtobuf.bytes(
                                subject, 1, shard.routeIncarnation().bytes());
                        CanonicalProtobuf.uint32(subject, 2, shard.partition());
                    }));
                    CanonicalProtobuf.bytes(local, 2, new byte[16]);
                    CanonicalProtobuf.bytes(local, 3, Bytes.sha256(Bytes.utf8("db-identity")));
                    CanonicalProtobuf.bytes(local, 4, Bytes.sha256(Bytes.utf8("root-policy")));
                })));
    }

    private static byte[] resourceProtectionSet(final byte[] protectedResourceId) {
        final byte[] reference = CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.uint32(output, 1, 3);
            CanonicalProtobuf.bytes(output, 2, protectedResourceId);
            CanonicalProtobuf.uint32(output, 3, 1);
        });
        final byte[] repeated = CanonicalProtobuf.message(output -> CanonicalProtobuf.bytes(output, 1, reference));
        final byte[] digest = Bytes.sha256(Bytes.utf8("nereus-delay-protection-set\0"), repeated);
        return CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, reference);
            CanonicalProtobuf.bytes(output, 2, digest);
        });
    }

    private static byte[] resourceProtectionSet(final byte[] protectedResourceId, final byte[] sourcePosition) {
        final byte[] reference = CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.uint32(output, 1, 2);
            CanonicalProtobuf.bytes(output, 2, protectedResourceId);
            CanonicalProtobuf.uint32(output, 3, 1);
            CanonicalProtobuf.bytes(output, 4, sourcePosition);
        });
        final byte[] repeated = CanonicalProtobuf.message(output -> CanonicalProtobuf.bytes(output, 1, reference));
        final byte[] digest = Bytes.sha256(Bytes.utf8("nereus-delay-protection-set\0"), repeated);
        return CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, reference);
            CanonicalProtobuf.bytes(output, 2, digest);
        });
    }

    private static byte[] resourceDeleteConfirmedBody(
            final ShardId shard,
            final SystemMutation retire,
            final ResourceRetireIntentBody parsedRetire,
            final ResourceDeleteConfirmedBody.DeleteOutcome outcome,
            final byte[] providerRequestHash) {
        final TrustedUtcIntervalEvidence time = new TrustedUtcIntervalEvidence(
                2_000,
                2_001,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("delete-clock"),
                1,
                8,
                8,
                Bytes.sha256(Bytes.utf8("delete-time")),
                0,
                null);
        final TrustedUtcIntervalEvidence confirmationTime = new TrustedUtcIntervalEvidence(
                2_002,
                2_003,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("delete-confirmed-clock"),
                1,
                9,
                8,
                Bytes.sha256(Bytes.utf8("delete-confirmed-time")),
                0,
                null);
        final byte[] intent = CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, retire.systemMutationId());
            CanonicalProtobuf.bytes(output, 2, retire.mutationHash());
            CanonicalProtobuf.bytes(output, 3, parsedRetire.resource().identityHash());
            CanonicalProtobuf.uint64Bits(output, 4, parsedRetire.expectedResourceStateVersion());
        });
        final byte[] evidence = CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, parsedRetire.resource().identityHash());
            CanonicalProtobuf.bytes(output, 2, providerRequestHash);
            CanonicalProtobuf.uint32(output, 3, outcome.wireValue());
            CanonicalProtobuf.bytes(output, 6, Bytes.sha256(Bytes.utf8("delete-response")));
            CanonicalProtobuf.bytes(output, 7, time.canonicalBytes());
        });
        return CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.bytes(output, 1, CanonicalProtobuf.message(subject -> {
                CanonicalProtobuf.bytes(subject, 1, shard.routeIncarnation().bytes());
                CanonicalProtobuf.uint32(subject, 2, shard.partition());
            }));
            CanonicalProtobuf.uint32(output, 2, SystemMutationType.RESOURCE_DELETE_CONFIRMED.wireValue());
            CanonicalProtobuf.int64(output, 3, 9_000);
            CanonicalProtobuf.bytes(output, 10, intent);
            CanonicalProtobuf.uint32(output, 11, outcome.wireValue());
            CanonicalProtobuf.bytes(output, 12, evidence);
            CanonicalProtobuf.bytes(output, 13, confirmationTime.canonicalBytes());
        });
    }

    private static SloObjective commandAppliedObjective() {
        return new SloObjective(
                SloObjectiveName.COMMAND_APPLIED_LATENCY,
                SloPopulation.ALL_ACCEPTED,
                SloThresholdDirection.AT_MOST,
                SloThresholdUnit.MILLISECONDS,
                1_000,
                99,
                100,
                60_000,
                1,
                List.of(),
                1,
                Bytes.sha256(Bytes.utf8("command-applied-slo-envelope")));
    }

    private static SloObjective dueAdmissionObjective() {
        return new SloObjective(
                SloObjectiveName.DUE_ADMISSION_LAG,
                SloPopulation.ALL_ACCEPTED,
                SloThresholdDirection.AT_MOST,
                SloThresholdUnit.MILLISECONDS,
                1_000,
                99,
                100,
                60_000,
                1,
                List.of(),
                1,
                Bytes.sha256(Bytes.utf8("due-admission-slo-envelope")));
    }

    private static CheckpointManifest retiredIdentityCoverageManifest(
            final ShardId shard, final KafkaSourcePosition position, final long mutationSequence) {
        final byte[] checkpointId =
                java.util.Arrays.copyOf(Bytes.sha256(Bytes.utf8("retired-identity-checkpoint")), 16);
        final byte[] lineageId = java.util.Arrays.copyOf(Bytes.sha256(Bytes.utf8("retired-identity-lineage")), 16);
        final CheckpointManifest.FileEntry file = new CheckpointManifest.FileEntry(
                "CURRENT",
                1,
                Bytes.sha256(Bytes.utf8("retired-identity-file")),
                Bytes.utf8("object/current"),
                Bytes.utf8("version"),
                null);
        return new CheckpointManifest(
                checkpointId,
                lineageId,
                0,
                null,
                null,
                new CheckpointManifest.CreatedBy(
                        Bytes.sha256(Bytes.utf8("deployment")), Bytes.sha256(Bytes.utf8("worker")), 1),
                new CheckpointManifest.CreatedAt(
                        position.brokerPersistenceTimeEpochMs(),
                        position.brokerPersistenceTimeEpochMs(),
                        "CERTIFIED_HOST_CLOCK",
                        Bytes.sha256(Bytes.utf8("checkpoint-clock")),
                        1,
                        position.offset(),
                        position.offset(),
                        Bytes.sha256(Bytes.utf8("checkpoint-time-proof")),
                        0,
                        null),
                shard,
                Bytes.sha256(Bytes.utf8("db-identity")),
                UUID.randomUUID(),
                1,
                mutationSequence,
                position,
                new byte[32],
                new byte[32],
                List.of(file));
    }

    private static byte[] bytes(final int length, final int value) {
        final byte[] result = new byte[length];
        java.util.Arrays.fill(result, (byte) value);
        return result;
    }

    private static byte[] selfRoutingBytes(final ShardId shardId, final long timestamp, final int randomSeed) {
        if (timestamp < 0 || timestamp >= (1L << 48)) {
            throw new IllegalArgumentException("test UUIDv7 timestamp is outside the 48-bit range");
        }
        final byte[] prefix = new byte[37];
        final ByteBuffer buffer = ByteBuffer.wrap(prefix);
        buffer.put((byte) 1);
        buffer.put(shardId.routeIncarnation().bytes());
        buffer.putInt(shardId.partition());
        buffer.putLong((timestamp << 16) | 0x7000L | (randomSeed & 0x0fffL));
        buffer.putLong(0x8000_0000_0000_0000L | (randomSeed & 0x3fff_ffff_ffff_ffffL));
        return Bytes.concat(prefix, Bytes.crc32cbe(prefix));
    }

    private static ActiveLaneState typedActiveLaneState(final PublishAdmissionBody.ChargeVector usage) {
        final ProfileRef destination = new ProfileRef(bytes(4, 1), 1, bytes(32, 2), ProfileKind.DESTINATION);
        final ProfileRef capability = new ProfileRef(bytes(4, 3), 1, bytes(32, 4), ProfileKind.DELIVERY_CAPABILITY);
        final byte[] tuple = ProtocolTestFixtures.canonicalKafkaLaneTuple(destination, capability);
        return new ActiveLaneState(
                DestinationLaneId.derive(tuple),
                bytes(16, 5),
                AdmissionGate.OPEN,
                RuntimeReadiness.BLOCKED,
                LaneRuntimeBlockReason.CAPABILITY,
                1,
                1,
                destination,
                capability,
                tuple,
                1,
                usage,
                null,
                null,
                LaneCircuitState.CLOSED,
                0,
                0,
                0,
                0,
                null,
                null,
                null);
    }

    private static ActiveLaneState typedReadyLaneState(final ShardId shardId, final byte[] encodedReadyKey) {
        final ProfileRef destination = new ProfileRef(bytes(4, 1), 1, bytes(32, 2), ProfileKind.DESTINATION);
        final ProfileRef capability = new ProfileRef(bytes(4, 3), 1, bytes(32, 4), ProfileKind.DELIVERY_CAPABILITY);
        final byte[] tuple = ProtocolTestFixtures.canonicalKafkaLaneTuple(destination, capability);
        final byte[] certificate = PublishAdmissionBody.decode(Fixture.createForSourceWithLane(
                                shardId,
                                DelayMessageId.random(shardId),
                                bytes(16, 5),
                                Bytes.utf8("timeline"),
                                1,
                                1,
                                0,
                                Bytes.sha256(Bytes.utf8("obligations")),
                                Bytes.sha256(Bytes.utf8("semantic")),
                                DestinationLaneId.derive(tuple).bytes())
                        .body())
                .readyCertificate()
                .canonicalBytes();
        return new ActiveLaneState(
                DestinationLaneId.derive(tuple),
                bytes(16, 5),
                AdmissionGate.OPEN,
                RuntimeReadiness.READY,
                null,
                1,
                1,
                destination,
                capability,
                tuple,
                1,
                zeroChargeVector(),
                100L,
                200L,
                LaneCircuitState.CLOSED,
                0,
                0,
                0,
                0,
                encodedReadyKey,
                certificate,
                null);
    }

    private static PublishAdmissionBody.ChargeVector zeroChargeVector() {
        return new PublishAdmissionBody.ChargeVector(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0);
    }

    private static KafkaSourcePosition position(final ShardId shard, final long offset, final long timestamp) {
        return new KafkaSourcePosition(
                shard, "cluster-a", UUID.nameUUIDFromBytes(Bytes.utf8("topic")), offset, 1, timestamp);
    }
}
