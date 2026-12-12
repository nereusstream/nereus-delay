package com.nereusstream.delay.store;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.ownership.ControlTargetRegistrationAuthority;
import com.nereusstream.delay.ownership.InMemoryControlTargetRegistrationAuthority;
import com.nereusstream.delay.ownership.InMemoryOwnerLeaseStore;
import com.nereusstream.delay.ownership.LegacyCheckpointTailReplayer;
import com.nereusstream.delay.ownership.MigrationMinioObjects;
import com.nereusstream.delay.ownership.MigrationOxiaAdoption;
import com.nereusstream.delay.ownership.OwnerLease;
import com.nereusstream.delay.ownership.ReplayTurnBudget;
import com.nereusstream.delay.ownership.ShardLifecycleState;
import com.nereusstream.delay.ownership.SourceAssignment;
import com.nereusstream.delay.ownership.SourceRecordConsumer;
import com.nereusstream.delay.ownership.SourceReplayEntry;
import com.nereusstream.delay.ownership.SourceReplayMutation;
import com.nereusstream.delay.ownership.SourceReplayOutcome;
import com.nereusstream.delay.ownership.SourceReplayRecord;
import com.nereusstream.delay.ownership.SourceReplaySuccessor;
import com.nereusstream.delay.ownership.TargetMigrationControlMutationFactory;
import com.nereusstream.delay.ownership.TargetTimeFenceMutationFactory;
import com.nereusstream.delay.protocol.AdapterKind;
import com.nereusstream.delay.protocol.AdapterMetadata;
import com.nereusstream.delay.protocol.AuthorIdentity;
import com.nereusstream.delay.protocol.BrokerResourceIdentity;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CanonicalProtobuf;
import com.nereusstream.delay.protocol.CanonicalScheduleIntent;
import com.nereusstream.delay.protocol.CanonicalTargetPartition;
import com.nereusstream.delay.protocol.CapacityDimension;
import com.nereusstream.delay.protocol.CapacityVector;
import com.nereusstream.delay.protocol.CheckpointResource;
import com.nereusstream.delay.protocol.CheckpointUploadIntent;
import com.nereusstream.delay.protocol.CheckpointUploadState;
import com.nereusstream.delay.protocol.CommandCodec;
import com.nereusstream.delay.protocol.CommandId;
import com.nereusstream.delay.protocol.CommittedPayloadDescriptor;
import com.nereusstream.delay.protocol.CompatibleControlSnapshot;
import com.nereusstream.delay.protocol.ControlAuthorizationContext;
import com.nereusstream.delay.protocol.ControlReason;
import com.nereusstream.delay.protocol.ControlReasonKind;
import com.nereusstream.delay.protocol.ControlRef;
import com.nereusstream.delay.protocol.ControlRole;
import com.nereusstream.delay.protocol.ControlRoleSet;
import com.nereusstream.delay.protocol.CredentialBinding;
import com.nereusstream.delay.protocol.CredentialBindingHead;
import com.nereusstream.delay.protocol.CredentialBindingProtection;
import com.nereusstream.delay.protocol.DelayMessageId;
import com.nereusstream.delay.protocol.DeliveryCapabilitySemantic;
import com.nereusstream.delay.protocol.DeliveryMode;
import com.nereusstream.delay.protocol.DestinationLaneId;
import com.nereusstream.delay.protocol.DestinationProfileSemantic;
import com.nereusstream.delay.protocol.DlqExportMode;
import com.nereusstream.delay.protocol.KafkaActivationBarrier;
import com.nereusstream.delay.protocol.KafkaBrokerResourceIdentity;
import com.nereusstream.delay.protocol.KafkaMetadata;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.LaneControlTarget;
import com.nereusstream.delay.protocol.LaneQuotaUsageMap;
import com.nereusstream.delay.protocol.LaneRecordEnvelope;
import com.nereusstream.delay.protocol.MessagePrecondition;
import com.nereusstream.delay.protocol.NativeDeliveryPolicy;
import com.nereusstream.delay.protocol.ObjectStoreProfileSemantic;
import com.nereusstream.delay.protocol.ObjectStoreProviderKind;
import com.nereusstream.delay.protocol.OrderingMode;
import com.nereusstream.delay.protocol.OutcomeCapability;
import com.nereusstream.delay.protocol.OwnerIdentity;
import com.nereusstream.delay.protocol.PayloadForPublish;
import com.nereusstream.delay.protocol.PayloadReference;
import com.nereusstream.delay.protocol.PayloadReservationReceipt;
import com.nereusstream.delay.protocol.PrepareLargeScheduleBody;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.PreparedControlOperation;
import com.nereusstream.delay.protocol.ProfileKind;
import com.nereusstream.delay.protocol.ProfileRef;
import com.nereusstream.delay.protocol.ProfileSemanticEnvelope;
import com.nereusstream.delay.protocol.ProtocolTestFixtures;
import com.nereusstream.delay.protocol.ProtocolTuple;
import com.nereusstream.delay.protocol.PublishAdmissionBody;
import com.nereusstream.delay.protocol.PublishAdmissionBodyTest;
import com.nereusstream.delay.protocol.PublishOutcomeBody;
import com.nereusstream.delay.protocol.PulsarSourcePosition;
import com.nereusstream.delay.protocol.QuotaGrantRef;
import com.nereusstream.delay.protocol.ResolvedPayload;
import com.nereusstream.delay.protocol.RetryPolicySemantic;
import com.nereusstream.delay.protocol.RouteIncarnation;
import com.nereusstream.delay.protocol.RouteSnapshot;
import com.nereusstream.delay.protocol.ScheduleBinding;
import com.nereusstream.delay.protocol.SelfRoutingId;
import com.nereusstream.delay.protocol.ShardId;
import com.nereusstream.delay.protocol.ShardSubject;
import com.nereusstream.delay.protocol.SourcePosition;
import com.nereusstream.delay.protocol.SourcePositionCodec;
import com.nereusstream.delay.protocol.StableCode;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.SystemMutationType;
import com.nereusstream.delay.protocol.TargetControlScope;
import com.nereusstream.delay.protocol.TargetDispatchCompatibility;
import com.nereusstream.delay.protocol.TargetExpireGenerationBody;
import com.nereusstream.delay.protocol.TargetHeadRef;
import com.nereusstream.delay.protocol.TargetInlinePayloadSourceFacts;
import com.nereusstream.delay.protocol.TargetMigrationActivateRequest;
import com.nereusstream.delay.protocol.TargetMigrationActivationAttempt;
import com.nereusstream.delay.protocol.TargetMigrationCustodyGuard;
import com.nereusstream.delay.protocol.TargetMigrationObjectReference;
import com.nereusstream.delay.protocol.TargetMigrationOrigin;
import com.nereusstream.delay.protocol.TargetMigrationPayloadHistory;
import com.nereusstream.delay.protocol.TargetMigrationPlan;
import com.nereusstream.delay.protocol.TargetMigrationPrefixRecord;
import com.nereusstream.delay.protocol.TargetMigrationRecordReference;
import com.nereusstream.delay.protocol.TargetMigrationRoot;
import com.nereusstream.delay.protocol.TargetMigrationRootIssuerAuthorization;
import com.nereusstream.delay.protocol.TargetMigrationShadowProgress;
import com.nereusstream.delay.protocol.TargetObjectPayloadOrigin;
import com.nereusstream.delay.protocol.TargetPartitionHashInput;
import com.nereusstream.delay.protocol.TargetPartitionPolicy;
import com.nereusstream.delay.protocol.TargetQueueState;
import com.nereusstream.delay.protocol.TargetQuotaAccounting;
import com.nereusstream.delay.protocol.TargetQuotaAggregate;
import com.nereusstream.delay.protocol.TargetQuotaAttemptBudget;
import com.nereusstream.delay.protocol.TargetQuotaBookkeeping;
import com.nereusstream.delay.protocol.TargetQuotaIdentity;
import com.nereusstream.delay.protocol.TargetQuotaIncarnation;
import com.nereusstream.delay.protocol.TargetQuotaMutation;
import com.nereusstream.delay.protocol.TargetQuotaPayloadOwner;
import com.nereusstream.delay.protocol.TargetQuotaScope;
import com.nereusstream.delay.protocol.TargetQuotaUsage;
import com.nereusstream.delay.protocol.TargetResourceReclaimBody;
import com.nereusstream.delay.protocol.TargetScheduleBinding;
import com.nereusstream.delay.protocol.TargetTimeFenceBody;
import com.nereusstream.delay.protocol.TargetUncommittedPayloadFacts;
import com.nereusstream.delay.protocol.TerminalPolicySemantic;
import com.nereusstream.delay.protocol.TimingCapability;
import com.nereusstream.delay.protocol.TrustedUtcIntervalEvidence;
import com.nereusstream.delay.protocol.UncertainPolicy;
import com.nereusstream.delay.runtime.AdmissionGate;
import com.nereusstream.delay.runtime.ApplyStatus;
import com.nereusstream.delay.runtime.CommandResult;
import com.nereusstream.delay.runtime.CurrentSendWorkKind;
import com.nereusstream.delay.runtime.DelayShard;
import com.nereusstream.delay.runtime.DelayShardConfig;
import com.nereusstream.delay.runtime.GenerationAggregateState;
import com.nereusstream.delay.runtime.GenerationRuntimeIndex;
import com.nereusstream.delay.runtime.MessageRecord;
import com.nereusstream.delay.runtime.MessageStatus;
import com.nereusstream.delay.runtime.PayloadReservation;
import com.nereusstream.delay.runtime.PayloadReservationStatus;
import com.nereusstream.delay.runtime.ProfileCatalog;
import com.nereusstream.delay.runtime.PublishAttemptLedger;
import com.nereusstream.delay.runtime.RetiredMessageIdentityRecord;
import com.nereusstream.delay.runtime.RetryPolicyCatalog;
import com.nereusstream.delay.runtime.ScheduleResolver;
import com.nereusstream.delay.runtime.SystemMutationResult;
import com.nereusstream.delay.runtime.TargetClaimRecord;
import com.nereusstream.delay.runtime.TargetClaimStore;
import com.nereusstream.delay.runtime.TargetCloseStore;
import com.nereusstream.delay.runtime.TargetCommandReplayStore;
import com.nereusstream.delay.runtime.TargetCommandStore;
import com.nereusstream.delay.runtime.TargetExpireGenerationStore;
import com.nereusstream.delay.runtime.TargetExpireGenerationVerifier;
import com.nereusstream.delay.runtime.TargetExpiryDiscoveryStore;
import com.nereusstream.delay.runtime.TargetExpiryRef;
import com.nereusstream.delay.runtime.TargetHeadCostProbe;
import com.nereusstream.delay.runtime.TargetMembershipStoreAuthority;
import com.nereusstream.delay.runtime.TargetMessageRecord;
import com.nereusstream.delay.runtime.TargetMigrationArchiveStore;
import com.nereusstream.delay.runtime.TargetMigrationImporter;
import com.nereusstream.delay.runtime.TargetMigrationStore;
import com.nereusstream.delay.runtime.TargetMigrationTargetApplied;
import com.nereusstream.delay.runtime.TargetObjectPayloadAcceptance;
import com.nereusstream.delay.runtime.TargetOrderState;
import com.nereusstream.delay.runtime.TargetQuotaDelta;
import com.nereusstream.delay.runtime.TargetReservationRecord;
import com.nereusstream.delay.runtime.TargetResourceReclaimDiscovery;
import com.nereusstream.delay.runtime.TargetResultLedgerAudit;
import com.nereusstream.delay.runtime.TargetResultRecord;
import com.nereusstream.delay.runtime.TargetStoreBootstrap;
import com.nereusstream.delay.runtime.TargetSystemReplayStore;
import com.nereusstream.delay.runtime.TargetTerminalGenerationRecord;
import com.nereusstream.delay.runtime.TargetTimeFenceStore;
import com.nereusstream.delay.runtime.TargetTimeFenceVerifier;
import com.nereusstream.delay.runtime.TargetTimelineWorkRef;
import com.nereusstream.delay.runtime.TargetUncommittedPayloadReclaim;
import com.nereusstream.delay.runtime.TerminalGenerationRecord;
import com.nereusstream.delay.runtime.TimelineEntry;
import com.nereusstream.delay.runtime.TimelineWorkKind;
import com.nereusstream.delay.runtime.TimelineWorkRef;
import com.nereusstream.delay.runtime.UncertainRetryAuthority;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.KeyPairGenerator;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.DBOptions;
import org.rocksdb.FlushOptions;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;

class LegacyCheckpointImageInspectorTest {
    @TempDir
    Path tempDir;

    @ParameterizedTest
    @EnumSource(PendingLane.class)
    void pendingOrdinaryMessageWithoutConversionProofBlocksMigrationMaterial(PendingLane control) throws Exception {
        requireMissingProof(control, pendingImage(control, Bytes.utf8("still needs delivery")));
    }

    @Test
    void readsEveryFixedMigrationCompanionChunkAndRejectsAnOversizedIndexBeforeChunkIo() throws Exception {
        final var pending = pendingImage(PendingLane.OPEN, bytes(600, 27));
        final var view = pending.view();
        final var originals = view.entries().stream()
                .map(entry -> Bytes.concat(Bytes.u8(1), entry.canonicalBytes()))
                .toList();
        final int singleChunkBytes = 13
                + originals.stream()
                        .mapToInt(value -> Integer.BYTES + value.length)
                        .sum();
        final int chunkBytes = singleChunkBytes - 1;
        final var limits = new LegacyMigrationBundle.Limits(1_024, 1 << 20, chunkBytes, 128);
        final var section = LegacyMigrationBundle.Section.CUSTODY;
        final var objectRoot = Files.createDirectory(tempDir.resolve("immutable-companion"));
        try (var held = pending.hold()) {
            final var material = LegacyMigrationBundle.prepare(view, held, limits);
            assertEquals("BLOCKED", material.summary(), "the round trip supplies no live migration authority");
            final var writer = new LocalCompanionObjects(objectRoot, view.manifest());
            final var original = putCompanion(writer, material, section, originals, limits);
            final var chunks = original.chunks();
            assertEquals(2, chunks.size());
            final var manifest = original.manifest();

            final var reader = new LocalCompanionObjects(objectRoot, view.manifest());
            final var loaded = LegacyMigrationBundle.readCompanion(manifest, section, material, held, limits, reader);
            final var expectedReads = new ArrayList<CheckpointResource>();
            expectedReads.add(manifest);
            chunks.forEach(chunk -> expectedReads.add(chunk.object()));
            assertEquals(expectedReads, reader.reads);
            assertEquals(chunks, loaded.companion().chunks());
            final var records = loaded.records();
            assertEquals(originals.size(), records.size());
            for (int ordinal = 0; ordinal < originals.size(); ordinal++) {
                assertArrayEquals(originals.get(ordinal), records.get(ordinal));
            }
            final var next = chunks.get(1);
            assertEquals(
                    new LegacyMigrationBundle.RecordLocation(chunks.getFirst().object(), next.firstOrdinal() - 1),
                    loaded.companion().locate(next.firstOrdinal() - 1));
            assertEquals(
                    new LegacyMigrationBundle.RecordLocation(next.object(), 0),
                    loaded.companion().locate(next.firstOrdinal()));

            final var limitedReader = new LocalCompanionObjects(objectRoot, view.manifest());
            final var fewer = new LegacyMigrationBundle.Limits(
                    limits.maxEntries(), limits.maxRetainedBytes(), limits.maxChunkBytes(), chunks.size() - 1);
            final var denied = assertThrows(
                    IllegalArgumentException.class,
                    () -> LegacyMigrationBundle.readCompanion(manifest, section, material, held, fewer, limitedReader));
            assertEquals("companion manifest exceeds its chunk count bound", denied.getMessage());
            assertEquals(List.of(manifest), limitedReader.reads);
        }
    }

    @Test
    void recoveryVerifiesThreeOriginalCompanionsInOneFlightBeforeOpeningTheLegacyCopy() throws Exception {
        final var pending = pendingImage(PendingLane.OPEN, bytes(8 << 10, 28));
        final var view = pending.view();
        final var limits = new LegacyMigrationBundle.Limits(1_024, 1 << 20, 16 << 10, 128);
        final var objects = Files.createDirectory(tempDir.resolve("fixed-recovery-companions"));
        final var replayRoot = tempDir.resolve("restored-legacy");
        try (var held = pending.hold()) {
            final var material = LegacyMigrationBundle.prepare(view, held, limits);
            assertEquals("BLOCKED", material.summary(), "this fixture has no deployment authority");
            final var custody = new ArrayList<byte[]>();
            view.entries().forEach(value -> custody.add(Bytes.concat(Bytes.u8(1), value.canonicalBytes())));
            material.dispositions().forEach(value -> custody.add(Bytes.concat(Bytes.u8(2), value.canonicalBytes())));
            material.entities().forEach(value -> custody.add(Bytes.concat(Bytes.u8(3), value.canonicalBytes())));
            material.externalRecords().forEach(value -> custody.add(Bytes.concat(Bytes.u8(4), value.canonicalBytes())));
            final var expected = List.of(
                    material.mappings().stream()
                            .map(LegacyMigrationBundle.LaneMapping::canonicalBytes)
                            .toList(),
                    custody,
                    List.of(Bytes.concat(
                            material.baseline().canonicalBytes(),
                            view.manifest().manifestSha256(),
                            material.conservation().canonicalBytes())));
            final var writer = new LocalCompanionObjects(objects, view.manifest());
            final var companions = new ArrayList<LegacyMigrationBundle.Companion>();
            for (var section : LegacyMigrationBundle.Section.values()) {
                companions.add(putCompanion(writer, material, section, expected.get(section.ordinal()), limits));
            }
            assertTrue(companions.get(1).chunks().size() > 1);
            final var manifests = companions.stream()
                    .map(LegacyMigrationBundle.Companion::manifest)
                    .toList();
            final var chunks = companions.stream()
                    .flatMap(companion -> companion.chunks().stream())
                    .map(LegacyMigrationBundle.Chunk::object)
                    .toList();
            final long tight = material.retainedBytes()
                    + 3L
                            * expected.stream()
                                    .flatMap(List::stream)
                                    .mapToLong(value -> value.length)
                                    .sum()
                    - 1;
            try (var restricted = pending.hold(tight)) {
                // The former driver loaded all three sections before applying its combined byte ceiling.
                final var previous = new LocalCompanionObjects(objects, view.manifest());
                for (var companion : companions) {
                    LegacyMigrationBundle.readCompanion(
                            companion.manifest(), companion.section(), material, restricted, limits, previous);
                }
                assertEquals(manifests.size() + chunks.size(), previous.reads.size());
                assertTrue(previous.reads.containsAll(chunks));
                assertEquals(3, previous.reservations);

                final var denied = new LocalCompanionObjects(objects, view.manifest());
                assertThrows(
                        IllegalStateException.class,
                        () -> LegacyMigrationBundle.verifyRecoveredCompanions(
                                material,
                                restricted,
                                limits,
                                denied,
                                tight,
                                manifests.get(0),
                                manifests.get(1),
                                manifests.get(2)));
                assertEquals(manifests, denied.reads);
                assertEquals(0, denied.reservations);
                assertFalse(Files.exists(replayRoot));
            }
            final var reader = new LocalCompanionObjects(objects, view.manifest());
            final var verified = LegacyMigrationBundle.verifyRecoveredCompanions(
                    material,
                    held,
                    limits,
                    reader,
                    held.retainedBytes(),
                    manifests.get(0),
                    manifests.get(1),
                    manifests.get(2));
            assertEquals(companions, List.of(verified.mapping(), verified.custody(), verified.conservation()));
            final var expectedReads = new ArrayList<>(manifests);
            expectedReads.addAll(chunks);
            assertEquals(expectedReads, reader.reads);
            assertEquals(3, reader.reservations);
            final var config = ShardStoreConfig.defaults(replayRoot);
            try (var resources = new SharedRocksDbResources(config);
                    var copy = ShardStore.openLegacyCheckpointReplayCopy(
                            config,
                            pending.cut().shardId(),
                            resources,
                            pending.image(),
                            view.manifest(),
                            finiteLimits())) {
                assertEquals(pending.cut(), copy.store().appliedShardLogPosition());
            }
        }
    }

    @Test
    void laneFreeLegacyCheckpointReadsItsEmptyMappingManifestWithoutAChunkReservation() throws Exception {
        final var shard = new ShardId(RouteIncarnation.random(), 0);
        final var storeConfig = ShardStoreConfig.defaults(tempDir.resolve("fence-only-store"));
        final var shardConfig = DelayShardConfig.defaults();
        final var image = tempDir.resolve("fence-only-checkpoint");
        final var checkpointId = bytes(16, 41);
        final long now = System.currentTimeMillis();
        final var source = new KafkaSourcePosition(shard, "fence-only-source", UUID.randomUUID(), 1, null, now);
        final var key = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        final var fence = signedFence(source, shardConfig, key);
        final CheckpointManifest manifest;
        try (var resources = new SharedRocksDbResources(storeConfig);
                var store = ShardStore.open(storeConfig, shard, resources)) {
            final var applier = new DelayShard(store, shardConfig);
            assertEquals(
                    StableCode.OK,
                    applier.applySystemMutation(fence, source, key.getPublic()).stableCode());
            store.createCheckpoint(image, checkpointId);
            manifest = manifestFor(image, shard, store, checkpointId, source);
        }
        final var view = LegacyCheckpointStateInventory.inspectComplete(
                image,
                shard,
                manifest,
                finiteLimits(),
                new LegacyCheckpointStateInventory.ReadLimits(1_024, 1 << 20, 60_000_000_000L));
        final var limits = new LegacyMigrationBundle.Limits(1_024, 1 << 20, 1 << 16, 128);
        final var objects = Files.createDirectory(tempDir.resolve("fence-only-objects"));
        try (var held =
                new MissingMessageNoFuture(view, null, source, Bytes.sha256(fence.encodeFrame()), List.of(), 1 << 20)) {
            final var material = LegacyMigrationBundle.prepare(view, held, limits);
            assertTrue(material.mappings().isEmpty());
            assertTrue(material.entities().isEmpty());
            assertEquals("BLOCKED", material.summary());
            final var section = LegacyMigrationBundle.Section.MAPPING;
            final var written =
                    putCompanion(new LocalCompanionObjects(objects, manifest), material, section, List.of(), limits);
            final var reader = new LocalCompanionObjects(objects, manifest);
            final var loaded =
                    LegacyMigrationBundle.readCompanion(written.manifest(), section, material, held, limits, reader);
            assertEquals(written, loaded.companion());
            assertTrue(loaded.records().isEmpty());
            assertEquals(List.of(written.manifest()), reader.reads);
            assertEquals(0, reader.reservations);
        }
    }

    private static SystemMutation signedFence(
            SourcePosition source, DelayShardConfig shardConfig, java.security.KeyPair key) {
        final long now = source.brokerPersistenceTimeEpochMs();
        final var shard = source.shardId();
        final var time = new TrustedUtcIntervalEvidence(
                now,
                now,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("fixture-clock"),
                1,
                1,
                1,
                bytes(32, 42),
                0,
                null);
        final long retryUntil = now + 10_000;
        final var body =
                new TargetTimeFenceBody(shard, retryUntil, now - shardConfig.timeFenceSafetyMarginMs(), 1, time);
        return SystemMutation.signed(
                shard,
                SystemMutationType.TIME_FENCE,
                retryUntil,
                body.proofId(),
                body.canonicalBytes(),
                AuthorIdentity.fence(Bytes.utf8("fixture-fence"), 1).canonicalBytes(),
                1,
                key.getPrivate());
    }

    private record ObjectSchedule(
            PendingImage pending,
            LegacyMigrationBundle.LaneMapping mapping,
            LegacyMigrationBundle.Conversion spec,
            List<LegacyMigrationBundle.ExternalRecord> external,
            TargetQuotaIncarnation target) {}

    private static ObjectSchedule objectSchedule(Path tempDir, MigrationLog log, Service service) throws Exception {
        final var managed = log instanceof ManagedLog actual ? actual : null;
        final var capability = new ProfileSemanticEnvelope(
                ProfileKind.DELIVERY_CAPABILITY,
                Bytes.utf8("capability"),
                1,
                managed != null
                        ? managed.capability()
                        : new DeliveryCapabilitySemantic(
                                AdapterKind.KAFKA,
                                OutcomeCapability.AT_LEAST_ONCE,
                                TimingCapability.ORDINARY_MANAGED,
                                null,
                                0,
                                0,
                                0,
                                0,
                                bytes(32, 44),
                                bytes(32, 45),
                                0,
                                0));
        final var physical = log instanceof OrdinaryLog ordinary
                ? ordinary.target()
                : log instanceof SettlementLog retained ? retained.target() : null;
        final var destination = new ProfileSemanticEnvelope(
                ProfileKind.DESTINATION,
                Bytes.utf8("destination"),
                1,
                new DestinationProfileSemantic(
                        managed != null ? AdapterKind.PULSAR : AdapterKind.KAFKA,
                        physical != null
                                ? physical.resource()
                                : BrokerResourceIdentity.kafka(new KafkaBrokerResourceIdentity(
                                        "fixture-target-cluster",
                                        UUID.nameUUIDFromBytes(Bytes.utf8("fixture-lane-topic")))),
                        physical == null ? 4 : 1,
                        TargetPartitionPolicy.EXPLICIT_ONLY,
                        TargetPartitionHashInput.DELAY_MESSAGE_ID,
                        List.of(physical == null ? 3 : Math.toIntExact(physical.physicalPartition())),
                        capability.ref(),
                        3,
                        0,
                        0,
                        bytes(32, 25),
                        1 << 20,
                        4096,
                        65536,
                        1,
                        Bytes.utf8("destination"),
                        0,
                        0,
                        1,
                        bytes(32, 46)));
        final boolean strict = service == Service.STRICT_COMMITTED || service == Service.STRICT_EXPIRY;
        final boolean takeClaim = service == Service.UNRESOLVED || service == Service.REVOKED;
        final boolean committed = strict || service.retained() || takeClaim || service == Service.OLD_RETRY;
        if (service == Service.LARGE || committed || service == Service.ORDINARY || service.reservedAtActivation()) {
            final var order = strict ? OrderingMode.DELIVERY_TIME_FIFO : OrderingMode.BEST_EFFORT;
            final var shard = log == null ? new ShardId(RouteIncarnation.random(), 0) : log.shard();
            final var prepareAt = log == null
                    ? new KafkaSourcePosition(
                            shard, "pending-origin", UUID.randomUUID(), 1, null, System.currentTimeMillis())
                    : null;
            final SourcePosition cut;
            PreparedCommand canceled = null;
            LegacyPendingPublish publishing = null;
            LegacyPendingPublish.Claimed drained = null;
            final var config = ShardStoreConfig.defaults(tempDir.resolve("pending-store"));
            final var tuple = physical == null
                    ? ProtocolTestFixtures.canonicalKafkaLaneTuple(destination.ref(), capability.ref(), order)
                    : managed != null
                            ? ProtocolTestFixtures.canonicalPulsarLaneTuple(
                                    destination.ref(), capability.ref(), order, physical)
                            : ProtocolTestFixtures.canonicalKafkaLaneTuple(
                                    destination.ref(), capability.ref(), order, physical);
            if (physical != null) {
                assertEquals(physical, CanonicalTargetPartition.fromLaneTuple(tuple));
            }
            final var mapping = legacyMapping(tuple);
            final var image = tempDir.resolve("pending-checkpoint");
            final var checkpointId = bytes(16, 21);
            final LegacyLargeSchedule large;
            final LegacyCustodySettlement settlement;
            final CheckpointManifest manifest;
            try (var resources = new SharedRocksDbResources(config);
                    var store = ShardStore.open(config, shard, resources)) {
                settlement = service.retained() ? new LegacyCustodySettlement(store) : null;
                large = LegacyLargeSchedule.prepare(
                        tempDir,
                        store,
                        prepareAt,
                        destination,
                        capability,
                        LocalCompanionObjects.OBJECT,
                        (service == Service.ABANDON || takeClaim ? ABANDON_RETRY : RETRY).ref(),
                        tuple,
                        mapping.legacyProjection().tenantRouteScopeDigest(),
                        order,
                        log,
                        takeClaim ? ABANDON_RETRY : null,
                        service == Service.OLD_RETRY);
                final var original = large.receipt().appliedSourcePosition();
                large.requirePrepared(store);
                if (committed) {
                    final var old = large.reopen(store);
                    final var commitAt = log == null ? nextPosition(original) : log.append(large.commit());
                    requireLegacyCommit(large, old, store, commitAt);
                    if (service == Service.OLD_RETRY) {
                        cut = commitAt;
                    } else if (strict) {
                        cut = commitAt;
                        large.requireStrictCommitted(store);
                    } else if (service == Service.REVOKED) {
                        drained = LegacyPendingPublish.claim(large, store, old);
                        cut = commitAt;
                        requireClaimedCut(tempDir, store, old, drained, cut);
                    } else if (service == Service.UNRESOLVED) {
                        publishing = LegacyPendingPublish.freeze(tempDir, large, store, old);
                        cut = publishing.at();
                    } else {
                        canceled = cancelAt(
                                log == null ? nextPosition(commitAt) : commitAt,
                                large.prepare().delayMessageId());
                        cut = log == null ? nextPosition(commitAt) : log.append(canceled);
                        final var result = old.apply(canceled, cut);
                        assertEquals(ApplyStatus.APPLIED, result.applyStatus());
                        assertEquals(StableCode.CANCELED, result.stableCode());
                        large.requireCanceled(store, canceled, cut);
                        settlement.freeze(store, old, large, canceled, cut, (SettlementLog) log);
                        Files.write(
                                image.resolveSibling("legacy-cancel.frame"),
                                CommandCodec.encodeFrame(canceled),
                                StandardOpenOption.CREATE_NEW);
                    }
                } else {
                    cut = original;
                }
                store.createCheckpoint(image, checkpointId);
                manifest = manifestFor(image, shard, store, checkpointId, cut);
            }
            final var view = LegacyCheckpointStateInventory.inspectComplete(
                    image,
                    shard,
                    manifest,
                    finiteLimits(),
                    new LegacyCheckpointStateInventory.ReadLimits(1024, 1 << 20, 60_000_000_000L));
            return mappedSchedule(
                    new PendingImage(
                            image,
                            view,
                            large.prepare(),
                            cut,
                            publishing == null
                                    ? (canceled != null ? canceled : committed ? large.commit() : large.prepare())
                                            .canonicalFrameDigest()
                                    : Bytes.sha256(publishing.admission().canonicalEnvelope()),
                            mapping,
                            large,
                            canceled,
                            publishing,
                            drained,
                            settlement),
                    destination,
                    capability);
        }
        final var descriptor = new CommittedPayloadDescriptor(
                LocalCompanionObjects.PROFILE,
                Bytes.utf8("bucket"),
                bytes(6100, 47),
                Bytes.utf8("version"),
                null,
                7,
                Bytes.sha256(Bytes.utf8("payload")),
                bytes(32, 48),
                bytes(32, 49));
        final var pending = pendingImage(
                tempDir,
                PendingLane.OPEN,
                null,
                descriptor,
                destination.ref(),
                capability.ref(),
                log,
                service == Service.PULSAR);
        return mappedSchedule(pending, destination, capability);
    }

    private static ObjectSchedule mappedSchedule(
            PendingImage pending, ProfileSemanticEnvelope destination, ProfileSemanticEnvelope capability) {
        final var view = pending.view();
        final var command = pending.command();
        final var source = new LegacyMigrationBundle.ExternalRecord(
                "SOURCE", command.commandId().bytes(), pending.bindingSource(), CommandCodec.encodeFrame(command));
        final var profiles = List.of(
                new LegacyMigrationBundle.ExternalRecord(
                        "PROFILE", destination.ref().profileId(), pending.cut(), destination.canonicalBytes()),
                new LegacyMigrationBundle.ExternalRecord(
                        "PROFILE", capability.ref().profileId(), pending.cut(), capability.canonicalBytes()),
                source);
        final var accounting = new TargetQuotaAccounting(bytes(32, 50), 4, 2, 2, 1);
        final var mapping = pending.mapping();
        final var scope = new TargetQuotaScope(
                pending.cut().shardId(), mapping.legacyProjection().tenantRouteScopeDigest(), null);
        final var lineage = bytes(16, 52);
        final var target = TargetQuotaIncarnation.allocate(
                scope.forTarget(mapping.physicalTarget().id()),
                accounting,
                lineage,
                new TargetQuotaMutation(
                        view.manifest().shardMutationSequence(), pending.cut(), pending.lastFrameDigest()),
                (prior, next) -> assertEquals(scope, next.scope().shardScope()));
        final var dispatch =
                TargetDispatchCompatibility.fromProfiles(mapping.physicalTarget(), destination, capability);
        final var controls = new TargetControlScope(dispatch.target(), scope.shard(), List.of(), List.of());
        final var support = List.of(
                new LegacyMigrationBundle.TargetRow(
                        ColumnFamily.META,
                        target.key(),
                        TargetValueEnvelope.encode(TargetQuotaIncarnation.VALUE_TYPE, target.canonicalBytes())),
                new LegacyMigrationBundle.TargetRow(
                        ColumnFamily.META,
                        TargetKeyCodec.dispatchCompatibility(dispatch.digest()),
                        TargetValueEnvelope.encode(TargetDispatchCompatibility.VALUE_TYPE, dispatch.canonicalBytes())),
                new LegacyMigrationBundle.TargetRow(
                        ColumnFamily.META,
                        TargetKeyCodec.controlScope(controls.digest()),
                        TargetValueEnvelope.encode(TargetControlScope.VALUE_TYPE, controls.canonicalBytes())));
        final var spec = new LegacyMigrationBundle.Conversion(
                dispatch.digest(), accounting, destination, capability, source, support);
        final var mapped = new LegacyMigrationBundle.LaneMapping(
                mapping.canonicalLaneTuple(),
                dispatch.authorizationScope(),
                controls.digest(),
                mapping.domain(),
                target.identity().accountingIncarnation(),
                dispatch.digest());
        final var external = new ArrayList<>(profiles);
        if (pending.large() != null) {
            final var large = pending.large();
            final var receipt = large.receipt();
            if (pending.publishing() != null) {
                external.addAll(pending.publishing().evidence());
            }
            if (pending.committedAtC()) {
                external.add(new LegacyMigrationBundle.ExternalRecord(
                        "SOURCE",
                        large.commit().commandId().bytes(),
                        pending.retainedAtC() ? pending.originalCommit() : pending.cut(),
                        CommandCodec.encodeFrame(large.commit())));
            }
            if (pending.canceled() != null) {
                external.add(new LegacyMigrationBundle.ExternalRecord(
                        "SOURCE",
                        pending.canceled().commandId().bytes(),
                        pending.cut(),
                        CommandCodec.encodeFrame(pending.canceled())));
            }
            external.add(new LegacyMigrationBundle.ExternalRecord(
                    "CONTROL",
                    large.activation().systemMutationId(),
                    large.activationSource(),
                    large.activation().encodeFrame()));
            external.add(new LegacyMigrationBundle.ExternalRecord(
                    "PROTECTION",
                    large.trust().semanticHash(),
                    large.activationSource(),
                    large.trust().canonicalBytes()));
            external.add(new LegacyMigrationBundle.ExternalRecord(
                    "PROFILE",
                    LocalCompanionObjects.PROFILE.profileId(),
                    pending.cut(),
                    LocalCompanionObjects.OBJECT.canonicalBytes()));
            external.add(new LegacyMigrationBundle.ExternalRecord(
                    "RECEIPT", receipt.reservationId(), receipt.appliedSourcePosition(), receipt.frame()));
        }
        return new ObjectSchedule(pending, mapped, spec, List.copyOf(external), target);
    }

    @Test
    void resumesPreparedScheduleAndActivatesAfterDurableIntentAndLegacyPrefix() throws Exception {
        migrateSchedule(tempDir, Service.LOCAL, null);
    }

    @Test
    @org.junit.jupiter.api.Tag("real-service")
    @org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable(named = "NEREUS_DELAY_MINIO_ENDPOINT", matches = ".+")
    void storesBaselineAndPrefixInOneVersionedMinioBucket() throws Exception {
        migrateSchedule(tempDir, Service.MINIO, null);
    }

    @Test
    @org.junit.jupiter.api.Tag("real-service")
    @org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable(named = "NEREUS_DELAY_OXIA_ENDPOINT", matches = ".+")
    void recoversMigrationAssignmentAfterCatalogAdoption() throws Exception {
        migrateSchedule(tempDir, Service.OXIA, null);
    }

    @Test
    @org.junit.jupiter.api.Tag("real-service")
    @org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable(named = "NEREUS_DELAY_OXIA_ENDPOINT", matches = ".+")
    void restoresSettledGenerationFromPublishedChild() throws Exception {
        migrateSchedule(tempDir, Service.SETTLED_CHECKPOINT, null);
    }

    @Test
    @org.junit.jupiter.api.Tag("real-service")
    @org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable(named = "NEREUS_DELAY_OXIA_ENDPOINT", matches = ".+")
    void reopensMigratedPulsarStoreWithSuccessorAssignment() throws Exception {
        migrateSchedule(tempDir, Service.PULSAR, null);
    }

    @Test
    void commitsOriginalReservedPayloadBetweenMigrationCheckpointAndActivation() throws Exception {
        migrateSchedule(tempDir, Service.LARGE, null);
    }

    @Test
    void migratesCommittedLargePayloadWithItsOriginalStrictHead() throws Exception {
        migrateSchedule(tempDir, Service.STRICT_COMMITTED, null);
    }

    @Test
    void executesOriginalOrdinaryMessageAfterMigration() throws Exception {
        migrateSchedule(tempDir, Service.ORDINARY, null);
    }

    @Test
    void expiresImportedStrictClaimBeforeAdmission() throws Exception {
        migrateSchedule(tempDir, Service.STRICT_EXPIRY, null);
    }

    @Test
    void commitsImportedReservationAfterActivation() throws Exception {
        migrateSchedule(tempDir, Service.TARGET_COMMIT, null);
    }

    @Test
    void retainsCanceledImportedReservationUntilItsProvenFence() throws Exception {
        migrateSchedule(tempDir, Service.ABANDON, null);
    }

    @Test
    void retainsCanceledLegacyObjectAcrossPrefixAndRecovery() throws Exception {
        migrateSchedule(tempDir, Service.RETAINED, null);
    }

    @Test
    void preservesPublishingObligationAcrossUnknownAndColdRecovery() throws Exception {
        migrateSchedule(tempDir, Service.UNRESOLVED, null);
    }

    @Test
    void auditsClaimedExpiryBeforeOwnerDrainAndConvertsOnlyTheRequeuedCut() throws Exception {
        migrateSchedule(tempDir, Service.REVOKED, null);
    }

    private static void requireClaimedCut(
            Path dir, ShardStore store, DelayShard old, LegacyPendingPublish.Claimed selected, SourcePosition cut)
            throws Exception {
        final var claim = selected.record();
        final var image = dir.resolve("claimed");
        final var checkpointId = bytes(16, 22);
        store.createCheckpoint(image, checkpointId);
        final var manifest = manifestFor(image, store.shardId(), store, checkpointId, cut);
        final var files = CheckpointFileInventory.collect(image);
        final var view = LegacyCheckpointStateInventory.inspectComplete(
                image,
                store.shardId(),
                manifest,
                finiteLimits(),
                new LegacyCheckpointStateInventory.ReadLimits(1024, 1 << 20, 60_000_000_000L));
        final var inventory = view.inventory();
        final var reasons = inventory.conflicts().stream()
                .map(LegacyCheckpointStateInventory.Conflict::reason)
                .toList();
        assertTrue(reasons.contains(
                LegacyCheckpointStateInventory.ConflictReason.CLAIM_REQUIRES_SOURCE_CUT_RECONCILIATION));
        assertFalse(
                reasons.contains(LegacyCheckpointStateInventory.ConflictReason.TIMELINE_INDEX_ORPHANED_OR_STALE),
                () -> reasons.toString());
        assertArrayEquals(
                claim.encode(),
                ValueEnvelope.decodeAny(row(view, claim.encodedKey(), ColumnFamily.INFLIGHT)
                                .value())
                        .payload());
        final var expiry = KeyCodec.timelineExpiry(
                old.getMessage(claim.delayMessageId()).expireAtEpochMs(),
                claim.laneId(),
                claim.delayMessageId(),
                claim.generation());
        final var value = row(view, expiry, ColumnFamily.TIMELINE).value();
        assertArrayEquals(
                claim.sourceTimelineWork(), ValueEnvelope.decode(value, 1).payload());
        assertEquals(inventory.scannedBytes() + expiry.length + value.length, inventory.chargedBytes());
        assertFalse(reasons.contains(LegacyCheckpointStateInventory.ConflictReason.EXPIRY_INDEX_MISSING));
        assertFalse(reasons.contains(LegacyCheckpointStateInventory.ConflictReason.EXPIRY_INDEX_VALUE_MISMATCH));
        assertEquals(
                BoundedReadBudget.Exhaustion.RECORDS,
                assertThrows(
                                ReadIncompleteException.class,
                                () -> LegacyCheckpointStateInventory.inspect(
                                        image,
                                        store.shardId(),
                                        manifest,
                                        finiteLimits(),
                                        new LegacyCheckpointStateInventory.ReadLimits(
                                                Math.toIntExact(inventory.scannedRecords()), 1 << 20, 60_000_000_000L)))
                        .reason());
        selected.drain(store, old);
        assertFileInventoriesEqual(files, CheckpointFileInventory.collect(image));
    }

    @Test
    void retainsOldCommitFirstAndExpiredPositionWithoutOverwritingNativeClaim() throws Exception {
        migrateSchedule(tempDir, Service.OLD_RETRY, null);
    }

    private enum Service {
        OLD_RETRY,
        REVOKED,
        UNRESOLVED,
        RETAINED,
        SETTLED_CHECKPOINT,
        ABANDON,
        TARGET_COMMIT,
        STRICT_EXPIRY,
        ORDINARY,
        STRICT_COMMITTED,
        LOCAL,
        LARGE,
        MINIO,
        OXIA,
        PULSAR;

        boolean retained() {
            return this == RETAINED || this == SETTLED_CHECKPOINT;
        }

        boolean reservedAtActivation() {
            return this == TARGET_COMMIT || this == ABANDON;
        }

        boolean usesOxia() {
            return this == OXIA || this == PULSAR;
        }
    }

    private static void migrateSchedule(Path tempDir, Service serviceKind, MigrationLog log) throws Exception {
        final boolean minio = serviceKind == Service.MINIO;
        final var f = objectSchedule(tempDir, log, serviceKind);
        final var pending = f.pending();
        final var originalFiles = CheckpointFileInventory.collect(pending.image());
        final var objects = Files.createDirectory(tempDir.resolve("sealed"));
        final var scope = f.target().scope().shardScope();
        final var config = ShardStoreConfig.defaults(tempDir.resolve("target"));
        final var keys = new LocalActivation(scope);
        final var bounds = new LegacyMigrationBundle.Limits(1024, 1 << 20, 8192, 128);
        final var limits =
                new TargetMigrationImporter.Limits(new TargetStoreBackend.WriteLimits(128, 1 << 20), 8, 1, 1, 1024);
        try (var held = new ScheduleHold(pending, f.mapping(), f.spec(), f.external(), bounds.maxRetainedBytes());
                var resources = serviceKind.usesOxia()
                        ? WorkerRuntimeTestSupport.openWithSyntheticObservation(config)
                        : new SharedRocksDbResources(config)) {
            final var writer = new LocalCompanionObjects(objects, pending.view().manifest());
            if (pending.publishing() != null) {
                final var missing = f.external().stream()
                        .filter(e -> !e.kind().equals("PRODUCER"))
                        .toList();
                assertEquals(f.external().size() - 1, missing.size());
                try (var incomplete =
                        new ScheduleHold(pending, f.mapping(), f.spec(), missing, bounds.maxRetainedBytes())) {
                    final var blocked = LegacyMigrationBundle.prepare(pending.view(), incomplete, bounds);
                    assertEquals("BLOCKED", blocked.summary());
                    assertEquals(List.of(), blocked.conflicts());
                    assertEquals(
                            List.of(LegacyMigrationBundle.Audit.EXTERNAL_LEGACY_OBLIGATIONS_NOT_AUDITED),
                            blocked.blockers());
                    assertEquals(
                            "blocked material cannot be sealed for migration",
                            assertThrows(
                                            IllegalStateException.class,
                                            () -> LegacyMigrationBundle.seal(blocked, incomplete, bounds, writer))
                                    .getMessage());
                    assertEquals(0, writer.reservations);
                    try (var entries = Files.list(objects)) {
                        assertEquals(0, entries.count());
                    }
                }
            }
            final var material = LegacyMigrationBundle.prepare(pending.view(), held, bounds);
            assertEquals("READY", material.summary());
            final var service = minio
                    ? new MigrationMinioObjects(
                            bytes(32, 53),
                            pending.view().manifest(),
                            bounds,
                            S3CompatibleMinioRealSmokeTest.migrationAdapter(),
                            S3CompatibleMinioRealSmokeTest.migrationAdapter(),
                            held::requireCurrent)
                    : null;
            final var sealed = LegacyMigrationBundle.seal(material, held, bounds, minio ? service : writer);
            final var verified = LegacyMigrationBundle.verifyRecoveredCompanions(
                    material,
                    held,
                    bounds,
                    minio
                            ? service
                            : new LocalCompanionObjects(objects, pending.view().manifest()),
                    held.retainedBytes(),
                    sealed.mapping().manifest(),
                    sealed.custody().manifest(),
                    sealed.conservation().manifest());
            final var recovered = new LegacyMigrationBundle.Sealed(
                    material, verified.mapping(), verified.custody(), verified.conservation());
            final PreparedImport check;
            final TargetMigrationPlan plan;
            final TargetMigrationObjectReference candidate;
            try (var target = ShardStore.createTarget(config, scope.shard(), resources)) {
                plan = migrationPlan(
                        recovered,
                        recovered.custody(),
                        scope,
                        f.target().recoveryLineage(),
                        writer,
                        target.metadata(),
                        Bytes.sha256(keys.history),
                        pending.settlement() == null
                                ? null
                                : pending.settlement().closedDomain());
                check = new PreparedImport(plan, recovered, held, f.target(), tempDir.resolve("prepared-c"));
                final var importer = TargetMigrationImporter.begin(
                        target, plan, f.target().accounting(), limits, check, importBudget());
                final var projected = LegacyMigrationBundle.project(recovered, held, plan, bounds);
                final var rows = TargetMigrationImporter.importedRows(
                        plan,
                        importer.root(),
                        LegacyMigrationBundle.baselineInputs(projected, recovered, importer.root(), held),
                        limits,
                        held.retainedBytes() - projected.retainedBytes());
                final var guards =
                        LegacyMigrationBundle.baselineGuards(projected, recovered, plan, importer.root(), held);
                assertEquals(check.retained == null ? List.of() : List.of(check.retained), guards);
                importer.importBatch(rows, guards, importBudget());
                final var sealedC = importer.seal(check, importBudget());
                candidate = sealedC.candidate();
                check.requireStore(target);
                assertEquals(
                        "MIGRATION_PREPARED image is not a normal restore/READY candidate",
                        assertThrows(
                                        IllegalArgumentException.class,
                                        () -> TargetCheckpointRootVerifier.validate(
                                                check.image, scope.shard(), finiteLimits()))
                                .getMessage());
            }
            final var denied = assertThrows(
                    IllegalStateException.class, () -> ShardStore.openTarget(config, scope.shard(), resources));
            assertEquals(
                    "MIGRATION_PREPARED is not a serviceable/restore-ready Target Store",
                    denied.getCause().getMessage());
            try (var reopened = ShardStore.openMigrationTarget(config, scope.shard(), resources)) {
                final long sequence = reopened.latestSequenceNumber();
                final var resumed = TargetMigrationImporter.resume(reopened, plan, limits, check, importBudget());
                final var r = candidate.resource();
                final var other = new TargetMigrationObjectReference(new CheckpointResource(
                        r.recoveryLineageId(),
                        r.checkpointId(),
                        r.objectStoreProfile(),
                        r.container(),
                        r.objectKey(),
                        Bytes.utf8("different-version"),
                        r.manifestLength(),
                        r.manifestSha256()));
                assertEquals(
                        "wrong prepared image",
                        assertThrows(IllegalStateException.class, () -> resumed.resumeSealed(other, importBudget()))
                                .getMessage());
                final var restored = resumed.resumeSealed(candidate, importBudget());
                assertEquals(candidate, restored.candidate());
                check.requireStore(reopened);
                assertEquals(sequence, reopened.latestSequenceNumber());
                check.exact = keys.sign(plan, candidate);
                final var staged = resumed.stageActivation(
                        restored, check.exact.control(), check.exact.mutation(), importBudget(), check.commits());
                check.intent = staged.attempt();
                assertEquals(2, check.intent.schemaVersion());
                staged.requireCurrent();
                assertEquals(
                        ControlTargetRegistrationAuthority.RegistrationResult.RECORDED,
                        keys.registry.register(staged.control()));
                keys.registry.validateMutation(
                        staged.control(), staged.control().targets().getFirst(), staged.input());
                final var charged = aggregate(reopened, resumed.root());
                assertEquals(check.intent.preparedAt(), charged.mutation());
                assertEquals(check.expected.primaryTotal().add(check.attemptCharge()), charged.usage());
                check.requireStore(reopened);
                if (log == null) {
                    requireNoActivation(reopened, staged.input(), nextPosition(nextPosition(pending.cut())));
                }
            }
            final List<PublishedMigration> publications;
            try (var reopened = ShardStore.openMigrationTarget(config, scope.shard(), resources);
                    var copy = ShardStore.openLegacyCheckpointReplayCopy(
                            config,
                            scope.shard(),
                            resources,
                            pending.image(),
                            pending.view().manifest(),
                            finiteLimits())) {
                publications = activateAfterRestart(
                        reopened,
                        copy,
                        limits,
                        check,
                        keys,
                        bounds,
                        log,
                        resources,
                        serviceKind,
                        minio
                                ? service
                                : new LocalCompanionObjects(
                                        objects, pending.view().manifest(), "TAIL"));
            }
            if (serviceKind.usesOxia()) {
                assertEquals(0, resources.registeredPhysicalUsageSources());
                assertEquals(serviceKind == Service.PULSAR ? 1 : 2, publications.size());
                for (var published : publications) {
                    published.restore(config, resources, limits);
                }
            }
        }
        if (log != null || pending.large() != null) {
            // Only the protected inputs survive. Reconstruct C, its held accounting and the actual A from storage.
            if (log != null && pending.settlement() == null) {
                log.closeWriter();
            }
            recoverShadow(
                    config,
                    pending.image(),
                    objects,
                    keys,
                    log,
                    bounds,
                    limits,
                    f.spec().destination().canonicalBytes(),
                    f.spec().capability().canonicalBytes(),
                    pending.large(),
                    pending.publishing(),
                    pending.drained(),
                    pending.settlement(),
                    serviceKind);
        }
        assertFileInventoriesEqual(originalFiles, CheckpointFileInventory.collect(pending.image()));
    }

    /** Only the opt-in K1 source set supplies a physical log. */
    interface MigrationLog {
        ShardId shard();

        KafkaSourcePosition append(PreparedCommand command) throws Exception;

        KafkaSourcePosition append(SystemMutation mutation) throws Exception;

        void closeWriter();

        SourceReplayEntry fetch(long offset) throws Exception;
    }

    interface SettlementLog extends MigrationLog {
        CanonicalTargetPartition target();

        void requireUnusedTarget() throws Exception;

        KafkaSourcePosition appendManagement(SystemMutation mutation, Runnable current) throws Exception;
    }

    static void settleRetained(Path directory, SettlementLog log) throws Exception {
        migrateSchedule(directory, Service.RETAINED, log);
    }

    interface OrdinaryLog extends MigrationLog {
        CanonicalTargetPartition target();

        SystemMutation publish(
                ShardStore store,
                TargetStoreBackend backend,
                TargetMigrationPlan plan,
                TargetClaimRecord claim,
                ProfileSemanticEnvelope destination,
                ProfileSemanticEnvelope capability,
                Runnable guard,
                BiConsumer<SystemMutation, KafkaSourcePosition> shadow,
                RetryPolicySemantic retry,
                PayloadForPublish payload,
                ResolvedPayload resolved)
                throws Exception;
    }

    interface ManagedLog extends OrdinaryLog {
        DeliveryCapabilitySemantic capability();

        OwnerLease acquireOwner(ShardStore store, TargetMigrationPlan plan, SystemMutation activation) throws Exception;

        void requireOwner();

        TargetCheckpointOutcomeAuthority.Originals originals();

        TargetStoreBootstrap.RecoveryHistory recoveryHistory(
                ShardStore store, TargetCheckpointDependencies prior, TargetStoreBackend.CommitGuard ownerGuard);

        TargetStoreBackend.CommitGuard ownerGuard(ShardStore store);

        void releaseOwner();
    }

    static void publishAfterMigration(Path directory, OrdinaryLog log) throws Exception {
        migrateSchedule(directory, Service.ORDINARY, log);
    }

    static void recoverActivatedMigration(Path directory, MigrationLog log) throws Exception {
        migrateSchedule(directory, Service.LOCAL, log);
    }

    private static void recoverShadow(
            ShardStoreConfig config,
            Path image,
            Path objects,
            LocalActivation keys,
            MigrationLog log,
            LegacyMigrationBundle.Limits bounds,
            TargetMigrationImporter.Limits limits,
            byte[] destination,
            byte[] capability,
            LegacyLargeSchedule large,
            LegacyPendingPublish frozen,
            LegacyPendingPublish.Claimed drained,
            LegacyCustodySettlement settlement,
            Service service)
            throws Exception {
        final var shard = large == null ? log.shard() : large.prepare().shardId();
        try (var resources = service == Service.SETTLED_CHECKPOINT
                        ? WorkerRuntimeTestSupport.openWithSyntheticObservation(config)
                        : new SharedRocksDbResources(config);
                var store = ShardStore.openTarget(config, shard, resources)) {
            final long sequence = store.latestSequenceNumber();
            final var root = TargetMigrationStore.readNative(store, importBudget());
            final var plan = root.plan();
            final var oldRef = plan.oldManifest().resource();
            final var manifestBytes = LocalCompanionObjects.readFile(
                    objects, oldRef, Math.toIntExact(finiteLimits().maxManifestBytes()));
            plan.oldManifest().requireContent(manifestBytes);
            final var manifest = CheckpointManifest.decodeCanonicalJson(manifestBytes, finiteLimits());
            final var view = LegacyCheckpointStateInventory.inspectComplete(
                    image,
                    shard,
                    manifest,
                    finiteLimits(),
                    new LegacyCheckpointStateInventory.ReadLimits(1024, 1 << 20, 60_000_000_000L));
            assertArrayEquals(
                    plan.oldStore(), view.inventory().physicalProof().metadata().storeIncarnation());
            assertArrayEquals(plan.oldDbIdentity(), manifest.dbIdentity());
            final SourceReplayRecord schedule;
            if (large == null) {
                schedule = (SourceReplayRecord) log.fetch(0);
            } else if (log != null) {
                final var trust = (SourceReplayMutation) log.fetch(0);
                assertArrayEquals(
                        large.activation().encodeFrame(), trust.mutation().encodeFrame());
                assertEquals(large.activationSource(), trust.position());
                schedule = (SourceReplayRecord) log.fetch(1);
                assertArrayEquals(
                        CommandCodec.encodeFrame(large.prepare()), CommandCodec.encodeFrame(schedule.command()));
                assertEquals(large.receipt().appliedSourcePosition(), schedule.position());
            } else {
                schedule =
                        new SourceReplayRecord(large.prepare(), large.receipt().appliedSourcePosition(), null, null);
            }
            final var cut = plan.baseline().source();
            final boolean committed = large != null && !cut.equals(schedule.position());
            final var canceled = service.retained()
                    ? CommandCodec.decodeFrame(Files.readAllBytes(image.resolveSibling("legacy-cancel.frame")))
                    : null;
            final var publishing = frozen == null ? null : frozen.reload(image.getParent(), cut);
            if (publishing != null) {
                SourceReplaySuccessor.strictKafka().validate(nextPosition(schedule.position()), cut);
                assertArrayEquals(
                        Bytes.sha256(publishing.admission().canonicalEnvelope()),
                        plan.baseline().mutationDigest());
            } else if (canceled != null) {
                settlement.requireOriginal(large, canceled, cut, (SettlementLog) log);
                assertArrayEquals(
                        canceled.canonicalFrameDigest(), plan.baseline().mutationDigest());
            } else if (committed) {
                assertEquals(nextPosition(schedule.position()), cut);
                assertArrayEquals(
                        large.commit().canonicalFrameDigest(), plan.baseline().mutationDigest());
            } else {
                assertEquals(schedule.position(), cut);
            }
            final var command = schedule.command();
            final var binding = row(view, KeyCodec.idScheduleBinding(command.delayMessageId()), ColumnFamily.ID);
            final var tuple = ScheduleBinding.decode(
                            ValueEnvelope.decode(binding.value(), 4).payload())
                    .canonicalLaneTuple();
            final var pending = new PendingImage(
                    image,
                    view,
                    command,
                    cut,
                    publishing == null
                            ? (canceled != null ? canceled : committed ? large.commit() : command)
                                    .canonicalFrameDigest()
                            : Bytes.sha256(publishing.admission().canonicalEnvelope()),
                    legacyMapping(tuple),
                    large,
                    canceled,
                    publishing,
                    drained,
                    settlement);
            final var f = mappedSchedule(
                    pending, ProfileSemanticEnvelope.decode(destination), ProfileSemanticEnvelope.decode(capability));
            try (var held = new ScheduleHold(pending, f.mapping(), f.spec(), f.external(), bounds.maxRetainedBytes())) {
                final var material = LegacyMigrationBundle.prepare(view, held, bounds);
                assertEquals("READY", material.summary());
                assertEquals(plan.baseline(), material.baseline());
                final var files = new LocalCompanionObjects(objects, manifest);
                final var verified = LegacyMigrationBundle.verifyRecoveredCompanions(
                        material,
                        held,
                        bounds,
                        files,
                        held.retainedBytes(),
                        plan.mapping().resource(),
                        plan.custody().resource(),
                        plan.conservation().resource());
                final var sealed = new LegacyMigrationBundle.Sealed(
                        material, verified.mapping(), verified.custody(), verified.conservation());
                PublishedMigration child = null;
                try (var copy = ShardStore.openLegacyCheckpointReplayCopy(
                        config, shard, resources, image, manifest, finiteLimits())) {
                    final var old = large == null
                            ? new DelayShard(copy.store(), DelayShardConfig.defaults())
                            : large.reopen(copy.store());
                    assertEquals(cut, copy.store().appliedShardLogPosition());
                    final var attempt = TargetMigrationStore.readAttemptNative(store, plan, importBudget());
                    assertArrayEquals(
                            root.activation().encodeFrame(), attempt.input().encodeFrame());
                    final var check =
                            new PreparedImport(plan, sealed, held, f.target(), image.resolveSibling("prepared-c"));
                    final var importer = TargetMigrationImporter.resume(store, plan, limits, check, importBudget());
                    final var projected = LegacyMigrationBundle.project(sealed, held, plan, bounds);
                    final var inputs = LegacyMigrationBundle.baselineInputs(projected, sealed, importer.root(), held);
                    for (var original : TargetMigrationImporter.importedRows(
                            plan, importer.root(), inputs, limits, held.retainedBytes() - projected.retainedBytes())) {
                        check.requireRow(plan, original);
                    }
                    final var prefix = TargetMigrationPrefixRecord.decode(TargetValueEnvelope.decode(
                                    store.get(
                                            ColumnFamily.META,
                                            TargetMigrationPrefixRecord.keyFor(
                                                    plan.migrationId(),
                                                    TargetQuotaMutation.increment(
                                                            plan.baseline().sequence()))),
                                    TargetMigrationPrefixRecord.VALUE_TYPE)
                            .payload());
                    check.candidate = check.candidateReference(check.inventory());
                    check.intent = attempt;
                    check.recoveredRoot = root;
                    check.recoveredPrefix = prefix;
                    final boolean prefixCommit = pending.reservedAtC() && !service.reservedAtActivation();
                    if (prefixCommit) {
                        final var commit = log == null
                                ? new SourceReplayRecord(large.commit(), nextPosition(schedule.position()), null, null)
                                : (SourceReplayRecord) log.fetch(2);
                        assertArrayEquals(
                                CommandCodec.encodeFrame(large.commit()), CommandCodec.encodeFrame(commit.command()));
                        held.prefixEntry = commit;
                        check.requireCommitted(store, prefix);
                    }
                    final var candidate = importer.resumeSealed(attempt.candidate(), importBudget());
                    check.exact =
                            TargetMigrationControlMutationFactory.Prepared.restore(attempt.control(), attempt.input());
                    final var activated = TargetMigrationStore.resumeActivated(
                            candidate,
                            check.exact.control(),
                            check.exact.mutation(),
                            root.activatedAt().source(),
                            keys.authority(check, root.activatedAt().source(), keys.management.getPublic()),
                            importBudget());
                    final SourceReplayEntry entry;
                    final SourceReplayMutation activation;
                    if (publishing != null) {
                        entry = new SourceReplayMutation(publishing.unknown(), nextPosition(cut), null, null);
                        activation =
                                new SourceReplayMutation(attempt.input(), nextPosition(entry.position()), null, null);
                        publishing.applyUnknown(copy.store(), old, large, entry.position());
                    } else if (!prefixCommit) {
                        if (canceled != null) {
                            large.requireCanceled(copy.store(), canceled, cut);
                        } else if (drained != null) {
                            drained.requireRestored(copy.store(), old);
                        } else if (service == Service.OLD_RETRY) {
                            assertEquals(
                                    MessageStatus.SCHEDULED,
                                    old.getMessage(command.delayMessageId()).status());
                            large.requireCustody(
                                    old.getReservation(large.receipt().reservationId()), large.receipt());
                        } else if (committed) {
                            large.requireStrictCommitted(copy.store());
                        } else if (large != null) {
                            large.requirePrepared(copy.store());
                        }
                        final var fence = settlement != null && log != null
                                ? (SourceReplayMutation) log.fetch(4)
                                : large != null
                                        ? new SourceReplayMutation(
                                                SystemMutation.decodeFrame(Files.readAllBytes(
                                                        image.resolveSibling("strict-prefix.frame"))),
                                                nextPosition(cut),
                                                null,
                                                null)
                                        : (SourceReplayMutation) log.fetch(1);
                        entry = fence;
                        activation = settlement != null && log != null
                                ? (SourceReplayMutation) log.fetch(5)
                                : large != null
                                        ? new SourceReplayMutation(
                                                attempt.input(), nextPosition(entry.position()), null, null)
                                        : (SourceReplayMutation) log.fetch(2);
                        if (settlement != null) {
                            assertArrayEquals(
                                    Files.readAllBytes(image.resolveSibling("strict-prefix.frame")),
                                    fence.mutation().encodeFrame());
                        }
                        final var outcome =
                                old.applySystemMutation(fence.mutation(), fence.position(), keys.fence.getPublic());
                        assertEquals(StableCode.OK, outcome.stableCode());
                    } else {
                        large.requirePrepared(copy.store());
                        entry = held.prefixEntry;
                        activation = log == null
                                ? new SourceReplayMutation(attempt.input(), nextPosition(entry.position()), null, null)
                                : (SourceReplayMutation) log.fetch(3);
                        requireLegacyCommit(large, old, copy.store(), entry.position());
                    }
                    SourceReplaySuccessor.strictKafka().validate(cut, entry.position());
                    assertEquals(prefix.at().source(), entry.position());
                    held.prefixEntry = entry;
                    final long replaySequence = copy.store().latestSequenceNumber();
                    assertTrue(importer.replayPersistedPrefix(candidate, entry, copy.store(), importBudget()));
                    assertEquals(replaySequence, copy.store().latestSequenceNumber());
                    SourceReplaySuccessor.strictKafka().validate(entry.position(), activation.position());
                    assertArrayEquals(
                            attempt.input().encodeFrame(), activation.mutation().encodeFrame());
                    assertEquals(root.activatedAt().source(), activation.position());
                    final var atActivation = requireActivatedLedger(activated, check, prefix, bounds, files);
                    synchronizeShadow(activated, check, store, old, copy, activation, entry.position());
                    assertEquals(sequence, store.latestSequenceNumber());
                    System.out.println((log != null ? "Recovered K1" : "Recovered local large-payload")
                            + " migration shadow from C=" + cut
                            + (prefixCommit
                                    ? " through COMMIT="
                                    : publishing != null ? " through UNKNOWN=" : " through TIME_FENCE=")
                            + entry.position()
                            + " and A=" + activation.position()
                            + ", Target sequence unchanged: " + sequence);
                    if (service == Service.ORDINARY
                            || service == Service.STRICT_EXPIRY
                            || service == Service.OLD_RETRY) {
                        final var retry = service == Service.OLD_RETRY
                                ? new OldRetry(
                                        importer,
                                        candidate,
                                        bounds,
                                        new LocalCompanionObjects(objects, manifest, "LATER"),
                                        config,
                                        resources)
                                : null;
                        final var terminal = requireOrdinaryExecution(
                                store, check, activated, keys, (OrdinaryLog) log, old, copy, f.spec(), retry);
                        if (terminal != null) {
                            auditRetainedAfterReopen(
                                    config,
                                    resources,
                                    store,
                                    check,
                                    terminal,
                                    log instanceof ManagedLog managed
                                            ? new ManagedResume(managed, keys, limits)
                                            : null);
                        }
                    } else if (service == Service.ABANDON) {
                        final var proof = abandonOnTarget(
                                store,
                                check,
                                activated,
                                old,
                                copy,
                                new TargetMigrationPayloadMaterials(material, held, bounds, files));
                        proof.requireActual(auditRetainedAfterReopen(config, resources, store, check, proof.cut()));
                    } else if (publishing != null) {
                        publishing.requireUncertain(old, large, entry.position());
                    } else if (check.retained != null) {
                        large.requireCustody(old.getReservation(large.receipt().reservationId()), large.receipt());
                        assertEquals(
                                MessageStatus.CANCELED,
                                old.getMessage(command.delayMessageId()).status());
                        child = settleCanceledGeneration(
                                config,
                                resources,
                                store,
                                copy,
                                old,
                                check,
                                keys,
                                activated,
                                atActivation,
                                (SettlementLog) log,
                                limits,
                                bounds,
                                new LocalCompanionObjects(objects, manifest, "SETTLE"),
                                service == Service.SETTLED_CHECKPOINT);
                    } else if (drained != null) {
                        drained.requireOwner(ShardLifecycleState.FENCED);
                        assertEquals(3, old.getMessage(command.delayMessageId()).stateVersion());
                        assertTrue(old.listOpenPublishAttempts().isEmpty());
                        large.requireCustody(old.getReservation(large.receipt().reservationId()), large.receipt());
                    } else if (large != null) {
                        final var accepted = service == Service.TARGET_COMMIT
                                ? commitOnTarget(
                                        store,
                                        check,
                                        activated,
                                        old,
                                        copy,
                                        new TargetMigrationPayloadMaterials(material, held, bounds, files))
                                : null;
                        final var terminal = requireRetainedCommit(store, check, activated, old, copy, accepted);
                        auditRetainedAfterReopen(config, resources, store, check, terminal);
                    }
                }
                if (service == Service.SETTLED_CHECKPOINT) {
                    assertNotNull(child);
                    assertEquals(0, resources.registeredPhysicalUsageSources());
                    child.restore(config, resources, limits);
                }
            }
        }
    }

    private static PublishedMigration settleCanceledGeneration(
            ShardStoreConfig config,
            SharedRocksDbResources resources,
            ShardStore store,
            ShardStore.LegacyCheckpointReplayCopy copy,
            DelayShard old,
            PreparedImport check,
            LocalActivation keys,
            TargetMigrationStore.Activated activated,
            TargetCheckpointDependencies before,
            SettlementLog log,
            TargetMigrationImporter.Limits limits,
            LegacyMigrationBundle.Limits bounds,
            LocalCompanionObjects files,
            boolean publish)
            throws Exception {
        final var plan = check.plan;
        final var pending = check.held.pending;
        final var writer = pending.settlement();
        final var prior = before.migrationGuard(pending.command().delayMessageId());
        assertEquals(check.retained, prior);
        final var history = publish
                ? new OriginalMigration(
                        before.migrationRoot(),
                        activated.result(),
                        check,
                        keys,
                        before.migrationPrefixes().getFirst(),
                        new TargetMigrationPayloadMaterials(check.sealed.material(), check.held, bounds, files),
                        null)
                : null;
        final var parent = publish ? formalCheckpoint(before, activated, history, resources, Service.OXIA, null) : null;
        if (log != null) {
            log.requireUnusedTarget();
        }
        final var evidence = writer.seal(
                plan,
                prior,
                check.sealed,
                check.held,
                bounds,
                files,
                pending.large(),
                pending.canceled(),
                copy.store());
        final var request = evidence.proof().request();
        final var atA = before.migrationRoot().activatedAt();
        final long deadline = atA.source().brokerPersistenceTimeEpochMs() + 30_000;
        final var issued = new TargetMigrationControlMutationFactory(1, keys.control.getPrivate(), 1, 1 << 20)
                .prepare(
                        Bytes.sha256(Bytes.utf8("settle-retained"), prior.digest()),
                        request,
                        keys.actor,
                        op -> op.request().equals(request.operationRequest()),
                        deadline,
                        deadline);
        assertEquals(
                ControlTargetRegistrationAuthority.RegistrationResult.RECORDED,
                keys.registry.register(issued.control()));
        final var file = issued.mutation().encodeFrame();
        final var registration = issued.control().canonicalBytes();
        files.requireReserved(Math.addExact(file.length, registration.length), 2);
        final var controlRef = new TargetMigrationObjectReference(
                files.put(LegacyMigrationBundle.Section.CUSTODY, 1, false, registration));
        final var frameRef =
                new TargetMigrationObjectReference(files.put(LegacyMigrationBundle.Section.CUSTODY, 2, false, file));
        final Runnable authenticate = () -> {
            assertFalse(Thread.holdsLock(store));
            writer.authenticate(
                    evidence,
                    plan,
                    check.sealed,
                    check.held,
                    bounds,
                    files,
                    pending.large(),
                    pending.canceled(),
                    copy.store());
            final var saved = restoreSettlement(keys, controlRef, frameRef, files, bounds);
            assertArrayEquals(registration, saved.control().canonicalBytes());
            assertArrayEquals(file, saved.mutation().encodeFrame());
        };
        authenticate.run();
        final var exact = restoreSettlement(keys, controlRef, frameRef, files, bounds);
        final var at = log == null
                ? nextPosition(atA.source())
                : log.appendManagement(exact.mutation(), check::requireLocalCurrent);
        SourceReplaySuccessor.strictKafka().validate(atA.source(), at);
        final var entry = log == null
                ? new SourceReplayMutation(exact.mutation(), at, null, null)
                : (SourceReplayMutation) log.fetch(6);
        assertEquals(at, entry.position());
        assertArrayEquals(file, entry.mutation().encodeFrame());
        final var stamp = new TargetQuotaMutation(
                TargetQuotaMutation.increment(atA.sequence()),
                at,
                Bytes.sha256(entry.mutation().canonicalEnvelope()));
        final var authority = new TargetMigrationStore.Authority(
                keys.registry,
                (version, source) -> {
                    assertEquals(1, version);
                    assertEquals(at, source);
                    return keys.control.getPublic();
                },
                keys.actor,
                op -> op.request().equals(request.operationRequest()),
                (prepared, input, source, original) -> {
                    assertEquals(at, source);
                    assertArrayEquals(registration, prepared.canonicalBytes());
                    assertArrayEquals(file, input.encodeFrame());
                    assertArrayEquals(request.canonicalBytes(), original.canonicalBytes());
                    authenticate.run();
                    return check::requireLocalCurrent;
                });
        final TargetMigrationCustodyGuard.SettlementAuthority terminal = (actual, proposed, charged) -> {
            check.requireLocalCurrent();
            assertEquals(stamp, charged);
            evidence.requireLocal(actual, proposed, charged);
        };
        final var backend = activated.backend();
        final long initial = store.latestSequenceNumber();
        final long shadow = copy.store().latestSequenceNumber();
        final var proof = files.root.resolve(
                new String(request.noFutureProof().resource().objectKey(), java.nio.charset.StandardCharsets.UTF_8));
        final var withheld = proof.resolveSibling("withheld");
        Files.move(proof, withheld);
        try {
            final var failure = assertThrows(
                    UncheckedIOException.class,
                    () -> TargetMigrationStore.prepareSettlement(
                            backend,
                            plan.scope(),
                            plan.newLineage(),
                            limits,
                            importBudget(),
                            exact.control(),
                            entry.mutation(),
                            at,
                            authority,
                            terminal));
            assertTrue(failure.getCause() instanceof java.nio.file.NoSuchFileException);
            assertEquals(proof.toString(), ((java.nio.file.NoSuchFileException) failure.getCause()).getFile());
        } finally {
            Files.move(withheld, proof);
        }
        assertEquals(initial, store.latestSequenceNumber());
        assertEquals(shadow, copy.store().latestSequenceNumber());
        check.requireRetained(store);
        assertEquals(atA.source(), store.appliedShardLogPosition());
        final var prepared = TargetMigrationStore.prepareSettlement(
                backend,
                plan.scope(),
                plan.newLineage(),
                limits,
                importBudget(),
                exact.control(),
                entry.mutation(),
                at,
                authority,
                terminal);
        final var result = TargetMigrationStore.commitSettlement(prepared, check.commits());
        assertEquals(ApplyStatus.APPLIED, result.applyStatus());
        assertEquals(StableCode.OK, result.stableCode());
        final var applied =
                TargetMigrationTargetApplied.read(copy, store, plan, entry, importBudget(), check::requireLocalCurrent);
        assertArrayEquals(
                result.encode(), applied.outcome().systemMutationResult().encode());
        assertEquals(atA.source(), applied.progress().prior());
        assertEquals(stamp, applied.progress().appliedAt());
        old.applyMigrationTargetPosition(applied);
        final var expected = prior.settle(entry.mutation(), stamp, terminal);
        final var after = requireSettlement(store, check, backend, before, expected, entry, old, copy, result);
        if (publish) {
            final var settled = new SettlementHistory(
                    evidence,
                    controlRef,
                    frameRef,
                    expected,
                    result,
                    proof,
                    after.root().aggregate());
            final var child = formalCheckpoint(
                    after, activated, history.withSettlement(settled), resources, Service.OXIA, parent);
            store.close();
            return child;
        }
        store.close();
        try (var reopened = ShardStore.openTarget(config, plan.scope().shard(), resources)) {
            final var current = TargetStoreBootstrap.reopen(
                    reopened,
                    plan.scope(),
                    new TargetStoreBackend.WriteLimits(128, 1 << 20),
                    importBudget(),
                    check::guard,
                    PreparedImport.LEDGER);
            authenticate.run();
            final var restored = restoreSettlement(keys, controlRef, frameRef, files, bounds);
            final var loaded = log == null
                    ? new SourceReplayMutation(restored.mutation(), at, null, null)
                    : (SourceReplayMutation) log.fetch(6);
            assertEquals(at, loaded.position());
            assertArrayEquals(
                    restored.mutation().encodeFrame(), loaded.mutation().encodeFrame());
            final var audited =
                    requireSettlement(reopened, check, current.backend(), before, expected, loaded, old, copy, result);
            assertArrayEquals(
                    after.root().aggregate().canonicalBytes(),
                    audited.root().aggregate().canonicalBytes());
            if (log != null) {
                log.requireUnusedTarget();
            }
            System.out.println("Recovered exact settlement " + at
                    + ", generation 0 remains blocked, Target and shadow replay zero writes");
        }
        return null;
    }

    private static TargetMigrationControlMutationFactory.Prepared restoreSettlement(
            LocalActivation keys,
            TargetMigrationObjectReference control,
            TargetMigrationObjectReference frame,
            LocalCompanionObjects files,
            LegacyMigrationBundle.Limits bounds) {
        final var raw = files.readExact(control.resource(), bounds.maxChunkBytes());
        final var wire = files.readExact(frame.resource(), bounds.maxChunkBytes());
        control.requireContent(raw);
        frame.requireContent(wire);
        final var prepared = PreparedControlOperation.decode(raw);
        final var restored = TargetMigrationControlMutationFactory.Prepared.restore(
                prepared, SystemMutation.decodeTargetFrame(wire));
        assertTrue(prepared.verifySignature(keys.control.getPublic()));
        assertTrue(restored.mutation().verifySignature(keys.control.getPublic()));
        assertArrayEquals(
                raw, keys.registry.find(prepared.operationId()).orElseThrow().canonicalBytes());
        keys.registry.validateMutation(prepared, prepared.targets().getFirst(), restored.mutation());
        return restored;
    }

    private static TargetCheckpointDependencies requireSettlement(
            ShardStore store,
            PreparedImport check,
            TargetStoreBackend backend,
            TargetCheckpointDependencies before,
            TargetMigrationCustodyGuard expected,
            SourceReplayMutation entry,
            DelayShard old,
            ShardStore.LegacyCheckpointReplayCopy copy,
            SystemMutationResult result) {
        final long sequence = store.latestSequenceNumber();
        final long shadow = copy.store().latestSequenceNumber();
        final var plan = check.plan;
        assertEquals(entry.position(), store.appliedShardLogPosition());
        assertEquals(entry.position(), copy.store().appliedShardLogPosition());
        assertEquals(expected.settledAt().sequence(), store.shardMutationSequence());
        assertEquals(store.shardMutationSequence(), copy.store().shardMutationSequence());
        final var replay = new TargetSystemReplayStore(backend, plan.scope(), plan.newLineage(), 8, 1);
        final var same = replay.prepareIfPresent(importBudget(), entry.mutation(), entry.position())
                .orElseThrow();
        assertArrayEquals(
                result.encode(),
                replay.commit(same, check.commits(), check::guard).encode());
        old.applyMigrationTargetPosition(TargetMigrationTargetApplied.read(
                copy, store, plan, entry, importBudget(), check::requireLocalCurrent));
        final var after = backend.guardedRead(
                importBudget(),
                reader -> {
                    TargetMigrationStore.requireApplied(
                            reader,
                            List.of(),
                            expected.owner(),
                            entry.mutation(),
                            expected.settledAt(),
                            reader.aggregate().mutation());
                    assertEquals(
                            "original legacy custody/terminal generation prohibits Target send",
                            assertThrows(
                                            IllegalStateException.class,
                                            () -> TargetMigrationStore.requireSendAllowed(
                                                    reader, expected.messageId(), expected.originalGeneration()))
                                    .getMessage());
                    return reader.auditLedger(PreparedImport.LEDGER);
                },
                check::guard);
        assertEquals(before.migrationRoot(), after.migrationRoot());
        assertEquals(before.migrationAttempt(), after.migrationAttempt());
        assertEquals(before.migrationPrefixes(), after.migrationPrefixes());
        assertEquals(List.of(expected), after.migrationGuards());
        assertTrue(after.migrationOrigins().isEmpty());
        assertTrue(after.messageStates().isEmpty());
        assertTrue(after.payloadOwners().isEmpty());
        assertTrue(after.admissions().isEmpty());
        assertNull(store.get(
                ColumnFamily.META, TargetKeyCodec.state(check.target.identity().target())));
        assertEquals(4, after.resultRecords().size());
        for (var row : before.resultRecords()) {
            assertArrayEquals(
                    row.canonicalBytes(), after.resultRecord(row.key()).canonicalBytes());
        }
        final var first = after.resultRecord(Bytes.concat(
                new byte[] {TargetKeyCodec.RESULT_SYSTEM_TAG, 1},
                entry.mutation().systemMutationId()));
        final var pos = after.resultRecord(Bytes.concat(
                new byte[] {TargetKeyCodec.RESULT_POSITION_TAG, 1},
                entry.position().canonicalBytes()));
        pos.requireFirst(first);
        final var prior = check.retained;
        final var added = check.stateCharge(expected.key(), expected.canonicalBytes())
                .add(first.recordCharge())
                .add(pos.recordCharge());
        final var removed = check.stateCharge(prior.key(), prior.canonicalBytes());
        final var usage = before.root()
                .aggregate()
                .usage()
                .subtract(PreparedImport.resources(removed))
                .add(PreparedImport.resources(added));
        assertEquals(usage, after.root().aggregate().usage());
        assertEquals(2, after.quotaCounters().size());
        for (var counter : after.quotaCounters()) {
            final var base = before.quotaCounters().stream()
                    .filter(c -> c.identity().equals(counter.identity()))
                    .findFirst()
                    .orElseThrow();
            assertEquals(
                    base.usage().resources().subtract(removed).add(added),
                    counter.usage().resources());
            assertEquals(base.revision() + 1, counter.revision());
            assertEquals(expected.settledAt(), counter.mutation());
        }
        final var pending = check.held.pending;
        pending.large().requireCanceledHistory(copy.store(), pending.canceled(), pending.cut());
        assertEquals(sequence, store.latestSequenceNumber());
        assertEquals(shadow, copy.store().latestSequenceNumber());
        return after;
    }

    private static TargetHeadRef ordinaryHead(TargetStoreBackend backend, PreparedImport check) {
        final var queue = backend.guardedRead(
                importBudget(),
                reader -> TargetQueueState.decode(TargetValueEnvelope.decode(
                                reader.get(
                                        ColumnFamily.META,
                                        TargetKeyCodec.state(
                                                check.target.identity().target())),
                                TargetQueueState.VALUE_TYPE)
                        .payload()),
                check::guard);
        final var head = queue.domains().getFirst().ordinaryHead();
        assertEquals(check.held.pending.command().delayMessageId(), head.messageId());
        return head;
    }

    private static TargetCheckpointDependencies requireOrdinaryExecution(
            ShardStore store,
            PreparedImport check,
            TargetMigrationStore.Activated activated,
            LocalActivation keys,
            OrdinaryLog log,
            DelayShard old,
            ShardStore.LegacyCheckpointReplayCopy copy,
            LegacyMigrationBundle.Conversion spec,
            OldRetry retry)
            throws Exception {
        final var plan = check.plan;
        final var scope = plan.scope();
        final var backend = new TargetStoreBackend(
                store,
                scope,
                activated.root().identity().accountingIncarnation(),
                plan.newLineage(),
                new TargetStoreBackend.WriteLimits(128, 1 << 20));
        final var original = ordinaryHead(backend, check);
        if (log != null) {
            final long wait = original.timeEpochMs() - System.currentTimeMillis();
            assertTrue(wait <= 5_000);
            if (wait > 0) {
                Thread.sleep(wait);
            }
        }
        final long now = log == null ? original.timeEpochMs() : System.currentTimeMillis();
        final var managed = log instanceof ManagedLog actual ? actual : null;
        final var leases = new InMemoryOwnerLeaseStore();
        final OwnerLease lease;
        if (managed == null) {
            final var acquiring =
                    leases.acquire(scope.shard(), "ordinary", now, 60_000).orElseThrow();
            lease = leases.transition(acquiring, ShardLifecycleState.ACTIVE_FOR_COMMANDS)
                    .orElseThrow();
        } else {
            lease = managed.acquireOwner(store, plan, activated.migration().activation());
        }
        try {
            final var owner = new OwnerIdentity(keys.deployment, bytes(32, 82), lease.ownerEpoch(), lease.leaseToken());
            final Runnable current = () -> {
                check.requireLocalCurrent();
                assertArrayEquals(plan.newStore(), store.metadata().storeIncarnation());
                if (managed != null) {
                    managed.requireOwner();
                } else {
                    final var actual = leases.current(scope.shard()).orElseThrow();
                    assertTrue(lease.sameIdentity(actual));
                    assertEquals(ShardLifecycleState.ACTIVE_FOR_COMMANDS, actual.state());
                    assertTrue(actual.validAt(log == null ? now : System.currentTimeMillis()));
                }
            };
            final Runnable guard = () -> {
                current.run();
                assertTrue(lease.matchesTargetPublishOwner(owner));
                if (managed != null) {
                    assertEquals(lease.ownerEpoch(), store.runtimeMetadata().lastOpenedOwnerEpoch());
                }
            };
            final var activation = activated.migration().activatedAt();
            final var initial = aggregate(store, activated.root()).usage().resources();
            final var probe = new TargetHeadCostProbe(backend, scope, 1);
            TargetClaimRecord previous = null;
            for (int step = 1; step <= 3; step++) {
                final int ordinal = step;
                final boolean revoke = step == 2;
                final var head = revoke ? previous.selected() : ordinaryHead(backend, check);
                final var digest = Bytes.sha256(
                        Bytes.utf8("claim-after-migration"),
                        owner.canonicalBytes(),
                        head.canonicalBytes(),
                        plan.newStore(),
                        activation.canonicalBytes(),
                        Bytes.u32be(ordinal));
                final var claims = new TargetClaimStore(backend, scope, plan.newLineage(), 1, (kind, delta) -> {
                    guard.run();
                    assertEquals(
                            revoke ? TargetQuotaDelta.LocalClaimKind.REVOKE : TargetQuotaDelta.LocalClaimKind.CLAIM,
                            kind);
                    assertTrue(delta.mutation().isLocalClaim());
                    assertArrayEquals(digest, delta.mutation().mutationDigest());
                    assertEquals(activation.source(), delta.mutation().source());
                    assertEquals(activation.sequence(), delta.mutation().sequence());
                    assertEquals(ordinal, delta.mutation().localOrdinal());
                });
                final TargetClaimStore.Prepared prepared;
                if (revoke) {
                    final var stored = previous;
                    final var foreign =
                            new OwnerIdentity(keys.deployment, bytes(32, 83), lease.ownerEpoch(), lease.leaseToken());
                    final var sequence = store.latestSequenceNumber();
                    assertThrows(
                            IllegalStateException.class,
                            () -> claims.prepareRevoke(importBudget(), stored, foreign, digest));
                    assertEquals(sequence, store.latestSequenceNumber());
                    assertTrue(claims.isCurrent(importBudget(), stored, check::guard));
                    prepared = claims.prepareRevoke(importBudget(), stored, owner, digest);
                } else {
                    final var cost = probe.probe(importBudget(), head, check::guard);
                    prepared = claims.prepareClaim(
                            importBudget(),
                            head,
                            owner,
                            now,
                            Math.min(now + 30_000, cost.expireAtEpochMs()),
                            cost.executionBytes(),
                            digest);
                    assertEquals(owner, prepared.claim().owner());
                    if (previous != null) {
                        assertFalse(Arrays.equals(
                                previous.claimId(), prepared.claim().claimId()));
                    }
                }
                claims.commit(prepared, (metadata, actual, mutation) -> {
                    guard.run();
                    return check.guard(metadata, actual);
                });
                previous = prepared.claim();
                assertEquals(!revoke, claims.isCurrent(importBudget(), previous, check::guard));
                assertEquals(activation.source(), store.appliedShardLogPosition());
                assertEquals(activation.sequence(), store.shardMutationSequence());
                final var after = aggregate(store, activated.root());
                assertEquals(ordinal, after.mutation().localOrdinal());
                final var used = after.usage().resources();
                assertEquals(revoke ? 0 : 1, used.amount(CapacityDimension.INFLIGHT_MESSAGES));
                assertEquals(revoke ? 0 : previous.executionBytes(), used.amount(CapacityDimension.INFLIGHT_BYTES));
                assertEquals(
                        initial.amount(CapacityDimension.ACTIVE_MESSAGES),
                        used.amount(CapacityDimension.ACTIVE_MESSAGES));
                assertEquals(
                        initial.amount(CapacityDimension.PENDING_PAYLOAD_BYTES),
                        used.amount(CapacityDimension.PENDING_PAYLOAD_BYTES));
                if (retry != null) {
                    retry.verify(store, check, backend, previous, guard, lease, old, copy);
                    return null;
                }
                if (check.held.pending.committedAtC()) {
                    return expireStrictClaim(store, check, backend, previous, lease, guard, old, copy);
                }
            }
            if (log == null) {
                return null;
            }
            final var pending = check.held.pending;
            final var large = pending.large();
            final var ref = large.committedPayload();
            large.requireCustody(old.getReservation(ref.reservationId()), large.receipt());
            final var payload = PayloadForPublish.object(new CommittedPayloadDescriptor(
                    large.receipt().objectStoreProfile(),
                    ref.container(),
                    ref.objectKey(),
                    ref.immutableObjectVersion(),
                    ref.etag(),
                    ref.length(),
                    ref.payloadSha256(),
                    ref.reservationId(),
                    ref.proofId()));
            final var bytes = Files.readAllBytes(payloadFile(pending));
            assertArrayEquals(ref.payloadSha256(), Bytes.sha256(bytes));
            final var outcome = log.publish(
                    store,
                    backend,
                    plan,
                    previous,
                    spec.destination(),
                    spec.capability(),
                    guard,
                    (mutation, position) -> {
                        current.run();
                        final var applied = TargetMigrationTargetApplied.read(
                                copy,
                                store,
                                plan,
                                new SourceReplayMutation(mutation, position, null, null),
                                importBudget(),
                                current);
                        final var result = applied.outcome().systemMutationResult();
                        assertEquals(ApplyStatus.APPLIED, result.applyStatus());
                        assertEquals(
                                managed != null && mutation.type() == SystemMutationType.PUBLISH_OUTCOME
                                        ? StableCode.RECOVERY_FIRST_SEND_UNCERTAIN
                                        : StableCode.OK,
                                result.stableCode());
                        old.applyMigrationTargetPosition(applied);
                        assertEquals(position, copy.store().appliedShardLogPosition());
                        assertEquals(position, store.appliedShardLogPosition());
                        assertEquals(store.shardMutationSequence(), copy.store().shardMutationSequence());
                    },
                    RETRY,
                    payload,
                    ResolvedPayload.of(bytes));
            current.run();
            final var sequence = store.latestSequenceNumber();
            final var replay = new TargetSystemReplayStore(backend, scope, plan.newLineage(), 16, 1);
            final var originalResult = replay.commit(
                    replay.prepareIfPresent(importBudget(), outcome, store.appliedShardLogPosition())
                            .orElseThrow(),
                    check.commits(),
                    check::guard);
            assertEquals(ApplyStatus.APPLIED, originalResult.applyStatus());
            assertEquals(StableCode.OK, originalResult.stableCode());
            final var ledger = backend.guardedRead(
                    importBudget(),
                    reader -> reader.auditLedger(PreparedImport.LEDGER, managed == null ? null : managed.originals()),
                    check::guard);
            final var id = original.messageId();
            assertEquals(
                    GenerationAggregateState.PUBLISHED,
                    ledger.messageState(id).runtime().aggregateState());
            assertEquals(
                    TargetQuotaPayloadOwner.Phase.RETAINED,
                    ledger.payloadOwner(id).phase());
            assertEquals(ref, ledger.payloadOwner(id).committedPayload());
            assertEquals(
                    TargetQuotaAccounting.retainedPayload(ref.length()),
                    ledger.payloadOwner(id).payloadCharge());
            assertEquals(1, ledger.admissions().size());
            assertEquals(
                    TargetQuotaAttemptBudget.Phase.RESOLVED_AWAITING_FLOOR,
                    ledger.admissions().getFirst().attempt().phase());
            assertEquals(sequence, store.latestSequenceNumber());
            return ledger;
        } finally {
            if (managed == null) {
                assertTrue(leases.release(lease));
            }
            // The managed fixture holds its successor through the physical reopen, including failure cleanup.
        }
    }

    private static TargetCheckpointDependencies expireStrictClaim(
            ShardStore store,
            PreparedImport check,
            TargetStoreBackend backend,
            TargetClaimRecord claim,
            OwnerLease lease,
            Runnable guard,
            DelayShard old,
            ShardStore.LegacyCheckpointReplayCopy copy)
            throws Exception {
        final var plan = check.plan;
        final var scope = plan.scope();
        final var locator = claim.work().locator();
        final var id = locator.messageId();
        final var before = TargetMessageRecord.decodeForStore(
                TargetKeyCodec.message(id),
                TargetValueEnvelope.decode(
                                store.get(ColumnFamily.ID, TargetKeyCodec.message(id)), TargetMessageRecord.VALUE_TYPE)
                        .payload(),
                scope.shard());
        claim.requireCurrent(before);
        final var orderKey = TargetKeyCodec.orderState(locator.target(), locator.orderingDomain());
        final var order = TargetOrderState.decode(
                TargetValueEnvelope.decode(store.get(ColumnFamily.META, orderKey), TargetOrderState.VALUE_TYPE)
                        .payload());
        order.requireBarrierProjection(before);
        assertEquals(TargetOrderState.OrderingContract.LEGACY_DELIVERY_TIME_FIFO, order.orderingContract());
        assertEquals(id, order.barrier().locator().messageId());
        assertNull(order.lastAdmittedOrder());
        assertNull(store.get(ColumnFamily.TIMELINE, claim.work().ordinaryKey()));
        assertNull(store.get(ColumnFamily.TIMELINE, claim.selected().key()));
        final var expires = before.expireAtEpochMs();
        final var discovery = new TargetExpiryDiscoveryStore(backend, scope);
        final var proof = expiryClock(expires, 2);
        final long sequence = store.latestSequenceNumber();
        assertTrue(discovery
                .discover(importBudget(), null, expiryClock(expires - 1, 1), check::guard)
                .candidate()
                .isEmpty());
        final var candidate = discovery
                .discover(importBudget(), null, proof, check::guard)
                .candidate()
                .orElseThrow();
        assertEquals(locator, candidate.locator());
        assertEquals(expires, candidate.expireAtEpochMs());
        assertEquals(sequence, store.latestSequenceNumber());
        final var frontier = (KafkaSourcePosition) store.appliedShardLogPosition();
        final var at = new KafkaSourcePosition(
                scope.shard(),
                frontier.authenticatedClusterId(),
                frontier.nativeTopicUuid(),
                frontier.offset() + 1,
                frontier.leaderEpoch(),
                proof.latestEpochMs());
        SourceReplaySuccessor.strictKafka().validate(frontier, at);
        final long retryUntil = at.brokerPersistenceTimeEpochMs() + 10_000;
        final var body = new TargetExpireGenerationBody(
                scope.shard(), retryUntil, id, locator.generation(), candidate.expireAtEpochMs(), proof);
        final Runnable current = () -> {
            guard.run();
            assertTrue(lease.validAt(at.brokerPersistenceTimeEpochMs()));
        };
        current.run();
        final var author = AuthorIdentity.owner(
                claim.owner().deploymentId(),
                claim.owner().workerRunId(),
                lease.ownerEpoch(),
                Bytes.sha256(lease.leaseToken()));
        final var keys = java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        final var mutation = SystemMutation.signed(
                scope.shard(),
                SystemMutationType.EXPIRE_GENERATION,
                retryUntil,
                body.logicalOperationIdentity(),
                body.canonicalBytes(),
                author.canonicalBytes(),
                1,
                keys.getPrivate());
        final var replay = new TargetSystemReplayStore(backend, scope, plan.newLineage(), 16, 1);
        final var budget = importBudget();
        current.run();
        assertTrue(replay.prepareIfPresent(budget, mutation, at).isEmpty());
        final var expiry = new TargetExpireGenerationStore(backend, scope, plan.newLineage(), 16, 1);
        final var prepared = expiry.prepareFirst(budget, mutation, at, (actual, writer, image, position) -> {
            assertEquals(1, image.signingKeyVersion());
            assertEquals(scope, actual);
            assertArrayEquals(author.canonicalBytes(), writer.canonicalBytes());
            assertArrayEquals(mutation.encodeFrame(), image.encodeFrame());
            assertEquals(at, position);
            return new TargetExpireGenerationVerifier.Authorization(
                    keys.getPublic(),
                    1,
                    (s, w, p, e) -> s.equals(scope)
                            && Arrays.equals(w.canonicalBytes(), author.canonicalBytes())
                            && p.equals(at)
                            && proof.equals(e));
        });
        final var result = expiry.commit(prepared, (metadata, actual, write) -> {
            current.run();
            return check.guard(metadata, actual);
        });
        assertEquals(ApplyStatus.APPLIED, result.applyStatus());
        assertEquals(StableCode.OK, result.stableCode());
        final var applied = TargetMigrationTargetApplied.read(
                copy, store, plan, new SourceReplayMutation(mutation, at, null, null), importBudget(), current);
        assertArrayEquals(
                result.encode(), applied.outcome().systemMutationResult().encode());
        old.applyMigrationTargetPosition(applied);
        assertEquals(at, copy.store().appliedShardLogPosition());
        assertEquals(store.shardMutationSequence(), copy.store().shardMutationSequence());
        final long settled = store.latestSequenceNumber();
        assertArrayEquals(
                result.encode(),
                replay.commit(
                                replay.prepareIfPresent(importBudget(), mutation, at)
                                        .orElseThrow(),
                                check.commits(),
                                check::guard)
                        .encode());
        final var ledger =
                backend.guardedRead(importBudget(), reader -> reader.auditLedger(PreparedImport.LEDGER), check::guard);
        final var after = ledger.messageState(id);
        assertEquals(before.stateVersion() + 1, after.stateVersion());
        assertEquals(before.runtime().runtimeRevision() + 1, after.runtime().runtimeRevision());
        assertEquals(GenerationAggregateState.EXPIRED, after.runtime().aggregateState());
        assertEquals(CurrentSendWorkKind.NONE, after.runtime().currentWorkKind());
        assertEquals(0, after.runtime().admissionsUsed());
        assertTrue(ledger.admissions().isEmpty());
        final var terminal = TargetTerminalGenerationRecord.decode(TargetValueEnvelope.decode(
                        store.get(ColumnFamily.TERMINAL, TargetTerminalGenerationRecord.key(locator)),
                        TargetTerminalGenerationRecord.VALUE_TYPE)
                .payload());
        assertEquals(StableCode.ALREADY_EXPIRED, terminal.terminalCode());
        assertEquals(at, terminal.mutation().source());
        assertEquals(after.runtime(), terminal.runtime());
        assertNull(store.get(ColumnFamily.INFLIGHT, claim.key()));
        assertNull(store.get(ColumnFamily.META, claim.chargeKey()));
        assertNull(store.get(ColumnFamily.TIMELINE, new TargetExpiryRef(locator, expires).encodedKey()));
        assertNull(store.get(ColumnFamily.TIMELINE, claim.work().ordinaryKey()));
        assertNull(store.get(ColumnFamily.TIMELINE, claim.selected().key()));
        final var queue = TargetQueueState.decode(TargetValueEnvelope.decode(
                        store.get(ColumnFamily.META, TargetKeyCodec.state(locator.target())),
                        TargetQueueState.VALUE_TYPE)
                .payload());
        assertNull(queue.domains().getFirst().ordinaryHead());
        final var released = TargetOrderState.decodeForStore(
                orderKey,
                TargetValueEnvelope.decode(store.get(ColumnFamily.META, orderKey), TargetOrderState.VALUE_TYPE)
                        .payload(),
                scope.shard(),
                queue);
        assertNull(released.barrier());
        assertNull(released.serviceableHead());
        assertNull(released.lastAdmittedOrder());
        assertEquals(order.orderingContract(), released.orderingContract());
        assertEquals(order.controlVersion(), released.controlVersion());
        final var retained = ledger.payloadOwner(id);
        retained.requireQualifiedSummary();
        assertEquals(0, retained.unresolvedCount());
        assertEquals(TargetQuotaPayloadOwner.Phase.RETAINED, retained.phase());
        assertEquals(check.held.pending.large().committedPayload(), retained.committedPayload());
        assertEquals(TargetQuotaAccounting.retainedPayload(retained.length()), retained.payloadCharge());
        assertEquals(check.ownerAtC.primaryIdentity(), retained.primaryIdentity());
        terminal.requireOwner(retained);
        final var reservation = check.reservationAtC;
        reservation.requireOwner(retained);
        for (var key : List.of(reservation.key(), reservation.lookupKey())) {
            assertArrayEquals(
                    reservation.canonicalBytes(),
                    TargetValueEnvelope.decode(store.get(ColumnFamily.ID, key), TargetReservationRecord.VALUE_TYPE)
                            .payload());
        }
        final var used = ledger.root().aggregate().usage().resources();
        assertEquals(0, used.amount(CapacityDimension.INFLIGHT_MESSAGES));
        assertEquals(0, used.amount(CapacityDimension.INFLIGHT_BYTES));
        assertEquals(0, used.amount(CapacityDimension.ACTIVE_MESSAGES));
        assertEquals(0, used.amount(CapacityDimension.PENDING_PAYLOAD_BYTES));
        assertEquals(settled, store.latestSequenceNumber());
        return ledger;
    }

    private static TrustedUtcIntervalEvidence expiryClock(long earliest, long sample) {
        return new TrustedUtcIntervalEvidence(
                earliest,
                earliest + 1,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("migration-expiry-clock"),
                1,
                sample,
                1,
                Bytes.sha256(Bytes.u64beBits(earliest)),
                0,
                null);
    }

    private static Path payloadFile(PendingImage pending) throws java.io.IOException {
        try (var paths = Files.walk(pending.image().resolveSibling("objects"))) {
            final var files = paths.filter(Files::isRegularFile).toList();
            assertEquals(1, files.size());
            return files.getFirst();
        }
    }

    private static PreparedCommand cancelAt(SourcePosition at, DelayMessageId id) {
        final var command = new CommandId(SelfRoutingId.fromLogicalUuid(
                        at.shardId(),
                        new UUID((at.brokerPersistenceTimeEpochMs() << 16) | 0x7001L, 0x8000000000000001L))
                .bytes());
        return PreparedCommand.cancel(
                at.shardId(),
                command,
                id,
                new MessagePrecondition(null, null),
                at.brokerPersistenceTimeEpochMs() + 1000);
    }

    private static TargetCommandStore.Prepared prepareCancel(
            TargetStoreBackend backend,
            TargetCommandStore commands,
            TargetMigrationPlan plan,
            PreparedCommand cancel,
            SourcePosition at) {
        final var scope = plan.scope();
        final var lineage = plan.newLineage();
        final var budget = importBudget();
        final var replay = new TargetCommandReplayStore(backend, scope, lineage, 8, 1);
        assertTrue(replay.prepareReplayOrExpired(budget, cancel, at).isEmpty());
        final var policy = new TargetCommandStore.Policy(
                scope,
                1000,
                1000,
                10,
                java.util.Set.of(cancel.protocolTuple()),
                new TargetCommandStore.DeliveryWindow(10_000, 1, 100_000));
        return commands.prepareFirst(
                budget,
                cancel,
                at,
                policy,
                (reader, binding, source) -> {
                    assertEquals(at, source);
                    final var control = new TargetControlScope(binding.target(), scope.shard(), List.of(), List.of());
                    assertArrayEquals(control.digest(), binding.controlScopeRef());
                    assertArrayEquals(
                            control.canonicalBytes(),
                            TargetValueEnvelope.decode(
                                            reader.get(ColumnFamily.META, control.encodedKey()),
                                            TargetControlScope.VALUE_TYPE)
                                    .payload());
                    return !control.controls().isEmpty();
                },
                (reader, binding) -> {
                    throw new AssertionError("Cancel changed to reservation closure");
                },
                (command, source) -> {
                    throw new AssertionError("Cancel changed to Schedule");
                },
                (binding, source) -> {
                    throw new AssertionError("Cancel changed to Commit");
                });
    }

    private static void advanceCommandShadow(
            PreparedImport check,
            DelayShard old,
            ShardStore.LegacyCheckpointReplayCopy copy,
            ShardStore store,
            PreparedCommand command,
            SourcePosition at,
            StableCode code) {
        final var applied = TargetMigrationTargetApplied.read(
                copy,
                store,
                check.plan,
                new SourceReplayRecord(command, at, null, null),
                importBudget(),
                check::requireLocalCurrent);
        assertEquals(code, applied.outcome().commandResult().stableCode());
        old.applyMigrationTargetPosition(applied);
        assertEquals(at, copy.store().appliedShardLogPosition());
        assertEquals(at, store.appliedShardLogPosition());
        assertEquals(copy.store().shardMutationSequence(), store.shardMutationSequence());
    }

    private record AcceptedCommit(
            TargetResultRecord first,
            TargetResultRecord position,
            TargetMigrationPayloadMaterials materials,
            TargetMigrationPayloadHistory history) {}

    private static AcceptedCommit commitOnTarget(
            ShardStore store,
            PreparedImport check,
            TargetMigrationStore.Activated activated,
            DelayShard old,
            ShardStore.LegacyCheckpointReplayCopy copy,
            TargetMigrationPayloadMaterials materials) {
        final var backend = activated.backend();
        final var initial =
                backend.guardedRead(importBudget(), reader -> reader.auditLedger(PreparedImport.LEDGER), check::guard);
        final var reservation = check.reservationAtC;
        final var binding = initial.requireBinding(reservation.locator());
        final var history = materials.collect(initial, binding, reservation);
        assertEquals(6, history.evidence().size());
        check.requireOriginalCommand(
                history,
                check.held.pending.large().prepare(),
                binding.bindingSource(),
                TargetMigrationPayloadHistory.Kind.PREPARE_SOURCE,
                TargetMigrationPayloadHistory.Kind.PREPARE_FIRST,
                TargetMigrationPayloadHistory.Kind.PREPARE_RESULT);
        final var refused = applyTargetCommit(store, check, activated, old, copy, true);
        check.requireReserved(store);
        final var rejected =
                backend.guardedRead(importBudget(), reader -> reader.auditLedger(PreparedImport.LEDGER), check::guard);
        assertEquals(5, rejected.resultRecords().size());
        requireCommandCharges(check, initial, rejected, check.targetUsage, refused);
        final var accepted = applyTargetCommit(store, check, activated, old, copy, false);
        assertFalse(Arrays.equals(
                refused.getFirst().logicalId(), accepted.getFirst().logicalId()));
        final var stamp = accepted.getFirst().mutation();
        check.requireCommittedProjection(store, stamp);
        check.requireSchedule(store, stamp.source());
        final var active =
                backend.guardedRead(importBudget(), reader -> reader.auditLedger(PreparedImport.LEDGER), check::guard);
        final var committed = active.reservationProjection(reservation.key());
        assertEquals(stamp, committed.mutation());
        assertEquals(reservation.migrationOrigin(), committed.migrationOrigin());
        assertEquals(reservation.prepareAnchor(), committed.prepareAnchor());
        materials.requireComplete(active);
        materials.requireActual(active, binding, committed, history);
        assertEquals(8, active.resultRecords().size());
        requireCommandCharges(
                check,
                initial,
                active,
                check.committedUsage,
                java.util.stream.Stream.concat(refused.stream(), accepted.stream())
                        .toList());
        assertNull(store.get(
                ColumnFamily.DEDUPE,
                Bytes.concat(
                        new byte[] {TargetKeyCodec.RESULT_COMMAND_TAG, TargetKeyCodec.KEY_FORMAT},
                        check.held.pending.command().commandId().bytes())));
        return new AcceptedCommit(accepted.getFirst(), accepted.getLast(), materials, history);
    }

    private static void requireCommandCharges(
            PreparedImport check,
            TargetCheckpointDependencies initial,
            TargetCheckpointDependencies actual,
            TargetQuotaUsage projected,
            List<TargetResultRecord> results) {
        var target = projected;
        var aggregate =
                initial.root().aggregate().usage().subtract(check.targetUsage).add(projected);
        for (var row : results) {
            assertArrayEquals(
                    row.canonicalBytes(), actual.resultRecord(row.key()).canonicalBytes());
            final var charge = PreparedImport.resources(row.recordCharge());
            aggregate = aggregate.add(charge);
            if (row.kind() != TargetResultRecord.Kind.POSITION_COMMAND) {
                target = target.add(charge);
            }
        }
        assertEquals(aggregate, actual.root().aggregate().usage());
        assertEquals(
                target,
                actual.quotaCounters().stream()
                        .filter(counter -> counter.identity().equals(check.target.identity()))
                        .findFirst()
                        .orElseThrow()
                        .usage());
    }

    private static List<TargetResultRecord> applyTargetCommit(
            ShardStore store,
            PreparedImport check,
            TargetMigrationStore.Activated activated,
            DelayShard old,
            ShardStore.LegacyCheckpointReplayCopy copy,
            boolean wrongAddress) {
        final var large = check.held.pending.large();
        final var prior = store.appliedShardLogPosition();
        final var at = nextPosition(prior);
        assertEquals(wrongAddress ? 4 : 5, ((KafkaSourcePosition) at).offset());
        // The writer domain is a local input. No legacy Command ID or writer permit is reused.
        final var commit = wrongAddress ? large.differentAddressCommit(old, at) : large.targetCommit(old, at);
        return applyReservationCommand(
                store,
                check,
                activated,
                old,
                copy,
                commit,
                at,
                wrongAddress ? StableCode.PAYLOAD_PROOF_INVALID : StableCode.SCHEDULED);
    }

    private static List<TargetResultRecord> applyReservationCommand(
            ShardStore store,
            PreparedImport check,
            TargetMigrationStore.Activated activated,
            DelayShard old,
            ShardStore.LegacyCheckpointReplayCopy copy,
            PreparedCommand command,
            SourcePosition at,
            StableCode expected) {
        final var plan = check.plan;
        final var large = check.held.pending.large();
        final var backend = activated.backend();
        final var scope = plan.scope();
        final var lineage = plan.newLineage();
        final var prior = store.appliedShardLogPosition();
        assertFalse(large.commit().commandId().equals(command.commandId()));
        assertNull(old.getCommandResult(command.commandId()));
        final var tuples = java.util.Set.copyOf(copy.store().controlSnapshot().protocolTuples());
        assertTrue(tuples.contains(ProtocolTuple.managedCommand()));
        assertEquals(ProtocolTuple.managedCommand(), command.protocolTuple());
        final var policy = new TargetCommandStore.Policy(
                scope, 1000, 1000, 10, tuples, new TargetCommandStore.DeliveryWindow(10_000, 1, 100_000));
        final var budget = importBudget();
        final var replay = new TargetCommandReplayStore(backend, scope, lineage, 8, 1);
        assertTrue(replay.prepareReplayOrExpired(budget, command, at).isEmpty());
        final var commands = new TargetCommandStore(backend, scope, lineage, 8, 1);
        final var lane = old.getActiveLaneState(large.binding().laneId());
        assertEquals(AdmissionGate.OPEN, lane.admissionGate());
        final var controls = new TargetCloseStore(backend, scope, lineage, 8, 1)
                .reservationControls((reader, binding) -> {
                    assertFalse(expected == StableCode.VERSION_CONFLICT);
                    assertEquals(prior, reader.source());
                    assertEquals(large.receipt().appliedSourcePosition(), binding.bindingSource());
                    final var control = new TargetControlScope(binding.target(), scope.shard(), List.of(), List.of());
                    assertArrayEquals(control.digest(), binding.controlScopeRef());
                    assertArrayEquals(
                            control.canonicalBytes(),
                            TargetValueEnvelope.decode(
                                            reader.get(ColumnFamily.META, control.encodedKey()),
                                            TargetControlScope.VALUE_TYPE)
                                    .payload());
                    return java.util.Optional.empty();
                });
        final var prepared = commands.prepareFirst(
                budget,
                command,
                at,
                policy,
                (reader, binding, source) -> {
                    throw new AssertionError("Reservation changed to Message cancellation");
                },
                controls,
                (input, source) -> {
                    throw new AssertionError("Reservation entered new ingress");
                },
                (binding, source) -> {
                    assertEquals(at, source);
                    return large.targetProofs(old, binding, source);
                });
        final long before = store.shardMutationSequence();
        final var result = commands.commit(prepared, check.commits());
        assertEquals(
                expected == StableCode.PAYLOAD_PROOF_INVALID ? ApplyStatus.REJECTED : ApplyStatus.APPLIED,
                result.applyStatus());
        assertEquals(expected, result.stableCode());
        assertEquals(before + 1, store.shardMutationSequence());
        advanceCommandShadow(check, old, copy, store, command, at, result.stableCode());
        assertArrayEquals(
                large.reserved().encode(),
                old.getReservation(large.receipt().reservationId()).encode());
        assertNull(old.getMessage(command.delayMessageId()));
        final long written = store.latestSequenceNumber();
        assertEquals(
                result,
                replay.commit(
                        replay.prepareReplayOrExpired(importBudget(), command, at)
                                .orElseThrow(),
                        check.commits(),
                        check::guard));
        assertEquals(written, store.latestSequenceNumber());
        final var stamp = new TargetQuotaMutation(before + 1, at, command.canonicalFrameDigest());
        final var first = TargetResultRecord.command(
                check.target,
                command.commandId(),
                command.protocolTuple(),
                command.commandHash(),
                result,
                stamp,
                (r, unused) -> r.requireOwner(check.target));
        final var query = TargetResultRecord.result(first, (r, original) -> r.requireFirst(original));
        final var position =
                TargetResultRecord.position(activated.root(), first, stamp, (r, original) -> r.requireFirst(original));
        final var records = List.of(first, query, position);
        for (var row : records) {
            assertArrayEquals(
                    row.canonicalBytes(),
                    TargetValueEnvelope.decode(store.get(ColumnFamily.DEDUPE, row.key()), TargetResultRecord.VALUE_TYPE)
                            .payload());
        }
        return records;
    }

    private record UncommittedEvidence(
            TargetCheckpointDependencies cut,
            TargetMigrationPayloadMaterials materials,
            TargetQuotaPayloadOwner expected,
            byte[] bytes) {
        void requireActual(TargetCheckpointDependencies ledger) {
            final var frozen = TargetUncommittedPayloadFacts.decode(bytes);
            assertTrue(frozen.migrated());
            assertNull(frozen.prepareFirst());
            assertNull(frozen.preparePosition());
            assertEquals(6, frozen.migrationHistory().evidence().size());
            assertArrayEquals(bytes, frozen.canonicalBytes());
            assertArrayEquals(
                    expected.canonicalBytes(),
                    ledger.payloadOwner(expected.messageId()).canonicalBytes());
            materials.requireActual(ledger, frozen.binding(), frozen.reservation(), frozen.migrationHistory());
            TargetUncommittedPayloadReclaim.requireFacts(ledger, expected, frozen);
        }
    }

    private static UncommittedEvidence abandonOnTarget(
            ShardStore store,
            PreparedImport check,
            TargetMigrationStore.Activated activated,
            DelayShard old,
            ShardStore.LegacyCheckpointReplayCopy copy,
            TargetMigrationPayloadMaterials materials)
            throws Exception {
        final var original = check.reservationAtC;
        final var id = original.locator().messageId();
        final var backend = activated.backend();
        final var initial =
                backend.guardedRead(importBudget(), reader -> reader.auditLedger(PreparedImport.LEDGER), check::guard);
        final var binding = initial.requireBinding(original.locator());
        final var history = materials.collect(initial, binding, original);
        assertEquals(ABANDON_RETRY.ref(), binding.intent().retryPolicy());
        ABANDON_TERMINAL.requirePrimaryReleasePolicy(ABANDON_RETRY);
        final var prior = nextPosition(store.appliedShardLogPosition());
        final var request = cancelAt(prior, id);
        final var conflict = PreparedCommand.cancel(
                prior.shardId(),
                request.commandId(),
                id,
                new MessagePrecondition(0L, original.stateVersion() + 1),
                request.retryUntilEpochMs());
        final var unchanged = applyReservationCommand(
                store, check, activated, old, copy, conflict, prior, StableCode.VERSION_CONFLICT);
        check.requireReserved(store);
        final var afterConflict =
                backend.guardedRead(importBudget(), reader -> reader.auditLedger(PreparedImport.LEDGER), check::guard);
        requireCommandCharges(check, initial, afterConflict, check.targetUsage, unchanged);
        final var at = nextPosition(prior);
        final var cancel = cancelAt(at, id);
        assertFalse(conflict.commandId().equals(cancel.commandId()));
        final var accepted = applyReservationCommand(
                store, check, activated, old, copy, cancel, at, StableCode.PAYLOAD_RESERVATION_ABANDONED);
        final var cause = new TargetInlinePayloadSourceFacts.Frame(
                1, accepted.getFirst().mutation(), CommandCodec.encodeFrame(cancel));
        final var abandoned = original.finish(PayloadReservationStatus.ABANDONED, cause.appliedAt(), null);
        final var current =
                backend.guardedRead(importBudget(), reader -> reader.auditLedger(PreparedImport.LEDGER), check::guard);
        assertNull(current.messageState(id));
        assertTrue(current.admissions().isEmpty());
        assertTrue(current.terminalGenerations().isEmpty());
        final var retained = current.payloadOwner(id);
        abandoned.requireOwner(retained);
        assertEquals(TargetQuotaPayloadOwner.Phase.RETAINED, retained.phase());
        assertEquals(check.ownerAtC.primaryIdentity(), retained.primaryIdentity());
        assertEquals(TargetQuotaAccounting.retainedPayload(retained.length()), retained.payloadCharge());
        assertNull(retained.committedPayload());
        assertEquals(cause.appliedAt(), retained.mutation());
        assertEquals(original.migrationOrigin(), abandoned.migrationOrigin());
        assertEquals(original.prepareAnchor(), abandoned.prepareAnchor());
        assertArrayEquals(
                check.held.pending.large().receipt().frame(),
                abandoned.migrationOrigin().originalReceipt().frame());
        assertNull(store.get(ColumnFamily.ID, original.targetIndexKey()));
        assertNull(store.get(ColumnFamily.TIMELINE, original.expiryKey()));
        var removed = check.ownerAtC.recordCharge().add(check.ownerAtC.payloadCharge());
        for (var key : List.of(original.key(), original.lookupKey(), original.targetIndexKey(), original.expiryKey())) {
            removed = removed.add(check.stateCharge(key, original.canonicalBytes()));
        }
        var added = retained.recordCharge().add(retained.payloadCharge());
        for (var key : List.of(abandoned.key(), abandoned.lookupKey())) {
            assertArrayEquals(
                    abandoned.canonicalBytes(),
                    current.reservationProjection(key).canonicalBytes());
            added = added.add(check.stateCharge(key, abandoned.canonicalBytes()));
        }
        final var usage =
                check.targetUsage.subtract(PreparedImport.resources(removed)).add(PreparedImport.resources(added));
        requireCommandCharges(
                check,
                initial,
                current,
                usage,
                java.util.stream.Stream.concat(unchanged.stream(), accepted.stream())
                        .toList());
        final var deadline = ABANDON_TERMINAL.retentionDeadline(cause.appliedAt());
        final var signing =
                java.security.KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        final var early = applyRetentionFence(store, check, backend, old, copy, signing, deadline - 1);
        assertEquals(
                "frozen uncommitted retention has not closed at the accepted Source fence",
                assertThrows(
                                IllegalArgumentException.class,
                                () -> new TargetUncommittedPayloadFacts(
                                        binding,
                                        abandoned,
                                        null,
                                        null,
                                        cause,
                                        early,
                                        ABANDON_RETRY,
                                        ABANDON_TERMINAL,
                                        history))
                        .getMessage());
        final var fence = applyRetentionFence(store, check, backend, old, copy, signing, deadline);
        final var scope = check.plan.scope();
        final var discovery = new TargetResourceReclaimDiscovery(backend, scope, check.plan.newLineage());
        final long written = store.latestSequenceNumber();
        final var candidates = discovery
                .scan(importBudget(), null, 1, check::guard, false, false, false, false, true)
                .candidates();
        assertEquals(1, candidates.size());
        final var candidate = candidates.getFirst();
        discovery.requireCandidate(candidate);
        assertTrue(candidate.uncommittedObject());
        assertFalse(candidate.pendingObject());
        final var selected = (TargetResourceReclaimBody.UncommittedObjectRetire) candidate.operation();
        assertNull(selected.facts());
        assertArrayEquals(retained.canonicalBytes(), selected.expected().canonicalBytes());
        final var cut =
                backend.guardedRead(importBudget(), reader -> reader.auditLedger(PreparedImport.LEDGER), check::guard);
        final var facts = new TargetUncommittedPayloadFacts(
                binding, abandoned, null, null, cause, fence, ABANDON_RETRY, ABANDON_TERMINAL, history);
        final var proof = new UncommittedEvidence(cut, materials, selected.expected(), facts.canonicalBytes());
        proof.requireActual(cut);
        assertEquals(written, store.latestSequenceNumber());
        return proof;
    }

    private static TargetInlinePayloadSourceFacts.Frame applyRetentionFence(
            ShardStore store,
            PreparedImport check,
            TargetStoreBackend backend,
            DelayShard old,
            ShardStore.LegacyCheckpointReplayCopy copy,
            java.security.KeyPair signing,
            long through) {
        final var prior = (KafkaSourcePosition) store.appliedShardLogPosition();
        final var scope = check.plan.scope();
        final var proof = expiryClock(through + 10, prior.offset() + 1);
        final var at = new KafkaSourcePosition(
                scope.shard(),
                prior.authenticatedClusterId(),
                prior.nativeTopicUuid(),
                prior.offset() + 1,
                prior.leaderEpoch(),
                proof.latestEpochMs());
        SourceReplaySuccessor.strictKafka().validate(prior, at);
        final var writer = Bytes.sha256(signing.getPublic().getEncoded());
        final var author = AuthorIdentity.fence(writer, 1);
        final var mutation = new TargetTimeFenceMutationFactory(writer, 1, 1, signing.getPrivate(), 1 << 20)
                .prepare(scope.shard(), through, through + 1000, proof, 5, 10)
                .mutation();
        final var budget = importBudget();
        final var replay = new TargetSystemReplayStore(backend, scope, check.plan.newLineage(), 16, 1);
        assertTrue(replay.prepareIfPresent(budget, mutation, at).isEmpty());
        final var fences = new TargetTimeFenceStore(backend, scope, check.plan.newLineage(), 16, 1);
        final var prepared = fences.prepareFirst(budget, mutation, at, (actual, actor, input, position) -> {
            assertEquals(scope, actual);
            assertEquals(author, actor);
            assertEquals(1, input.signingKeyVersion());
            assertEquals(at, position);
            assertArrayEquals(mutation.encodeFrame(), input.encodeFrame());
            return new TargetTimeFenceVerifier.Authorization(
                    signing.getPublic(),
                    5,
                    10,
                    (s, w, p, e) -> scope.equals(s) && author.equals(w) && at.equals(p) && proof.equals(e));
        });
        final var result = fences.commit(prepared, check.commits());
        assertEquals(ApplyStatus.APPLIED, result.applyStatus());
        assertEquals(StableCode.OK, result.stableCode());
        final var original = new SourceReplayMutation(mutation, at, null, null);
        final var applied = TargetMigrationTargetApplied.read(
                copy, store, check.plan, original, importBudget(), check::requireLocalCurrent);
        old.applyMigrationTargetPosition(applied);
        assertEquals(at, store.appliedShardLogPosition());
        assertEquals(at, copy.store().appliedShardLogPosition());
        assertEquals(store.shardMutationSequence(), copy.store().shardMutationSequence());
        assertEquals(through, old.closedIngressDeadlineThrough());
        final var ledger = backend.guardedRead(
                importBudget(),
                reader -> {
                    assertEquals(through, reader.closedIngressDeadlineThrough());
                    return reader.auditLedger(PreparedImport.LEDGER);
                },
                check::guard);
        return new TargetInlinePayloadSourceFacts.Frame(
                2, ledger.requireTimeFence(original).mutation(), mutation.canonicalEnvelope());
    }

    private static TargetCheckpointDependencies requireRetainedCommit(
            ShardStore store,
            PreparedImport check,
            TargetMigrationStore.Activated activated,
            DelayShard old,
            ShardStore.LegacyCheckpointReplayCopy copy,
            AcceptedCommit accepted) {
        final var plan = check.plan;
        final var large = check.held.pending.large();
        final var scope = plan.scope();
        final var lineage = plan.newLineage();
        final var backend = new TargetStoreBackend(
                store,
                scope,
                activated.root().identity().accountingIncarnation(),
                lineage,
                new TargetStoreBackend.WriteLimits(128, 1 << 20));
        final var discovery = new TargetResourceReclaimDiscovery(backend, scope, lineage);
        assertTrue(discovery
                .scan(importBudget(), null, 1, check::guard, false, false, false, true)
                .candidates()
                .isEmpty());
        final var at = nextPosition(store.appliedShardLogPosition());
        final var id = large.prepare().delayMessageId();
        final var cancel = cancelAt(at, id);
        final var commands = new TargetCommandStore(backend, scope, lineage, 8, 1);
        assertNull(old.getCommandResult(cancel.commandId()));
        final long before = store.latestSequenceNumber();
        final var foreign = cancelAt(at, DelayMessageId.random(scope.shard()));
        assertEquals(
                "logical grant activation is absent",
                assertThrows(IllegalStateException.class, () -> prepareCancel(backend, commands, plan, foreign, at))
                        .getMessage());
        final var invalid = PreparedCommand.cancel(
                scope.shard(),
                cancel.commandId(),
                id,
                new MessagePrecondition(null, null),
                cancel.retryUntilEpochMs() - 1);
        assertEquals(
                "logical grant activation is absent",
                assertThrows(IllegalStateException.class, () -> prepareCancel(backend, commands, plan, invalid, at))
                        .getMessage());
        assertEquals(before, store.latestSequenceNumber());
        final var result = commands.commit(prepareCancel(backend, commands, plan, cancel, at), check.commits());
        assertEquals(StableCode.CANCELED, result.stableCode());
        advanceCommandShadow(check, old, copy, store, cancel, at, StableCode.CANCELED);
        final var replay = new TargetCommandReplayStore(backend, scope, lineage, 8, 1);
        final long written = store.latestSequenceNumber();
        assertEquals(
                result,
                replay.commit(
                        replay.prepareReplayOrExpired(importBudget(), cancel, at)
                                .orElseThrow(),
                        check.commits(),
                        check::guard));
        assertEquals(written, store.latestSequenceNumber());
        final var first =
                backend.guardedRead(importBudget(), reader -> reader.auditLedger(PreparedImport.LEDGER), check::guard);
        final var retained = first.payloadOwner(id);
        assertEquals(
                GenerationAggregateState.CANCELED,
                first.messageState(id).runtime().aggregateState());
        assertEquals(TargetQuotaPayloadOwner.Phase.RETAINED, retained.phase());
        assertEquals(large.committedPayload(), retained.committedPayload());
        assertEquals(TargetQuotaAccounting.retainedPayload(large.receipt().expectedLength()), retained.payloadCharge());
        retained.requireQualifiedSummary();
        assertEquals(0, retained.unresolvedCount());
        assertEquals(0, first.root().aggregate().usage().resources().amount(CapacityDimension.ACTIVE_MESSAGES));
        assertEquals(0, first.root().aggregate().usage().resources().amount(CapacityDimension.PENDING_PAYLOAD_BYTES));
        if (check.held.pending.committedAtC() || accepted != null) {
            final var candidate = discovery
                    .scan(importBudget(), null, 1, check::guard, false, false, false, true)
                    .candidates()
                    .getFirst();
            discovery.requireCandidate(candidate);
            assertTrue(candidate.needsObjectProof());
            final var origin = backend.guardedRead(
                    importBudget(),
                    reader -> {
                        assertArrayEquals(
                                retained.canonicalBytes(),
                                TargetValueEnvelope.decode(
                                                reader.get(ColumnFamily.META, retained.key()),
                                                TargetQuotaPayloadOwner.VALUE_TYPE)
                                        .payload());
                        return TargetObjectPayloadAcceptance.collect(
                                reader, candidate.objectSelection().expected());
                    },
                    check::guard);
            assertEquals(
                    check.reservationAtC.migrationOrigin(), origin.reservation().migrationOrigin());
            assertNull(origin.prepareFirst());
            assertNull(origin.preparePosition());
            if (accepted == null) {
                assertNull(origin.acceptedFirst());
                assertNull(origin.acceptedPosition());
            } else {
                assertArrayEquals(
                        accepted.first().canonicalBytes(),
                        origin.acceptedFirst().canonicalBytes());
                assertArrayEquals(
                        accepted.position().canonicalBytes(),
                        origin.acceptedPosition().canonicalBytes());
                assertEquals(origin.reservation().mutation(), origin.acceptedAt());
                final var frozen = origin.withMigrationHistory(accepted.history());
                final var decoded = TargetObjectPayloadOrigin.decode(frozen.canonicalBytes());
                assertEquals(6, decoded.migrationHistory().evidence().size());
                accepted.materials()
                        .requireActual(first, decoded.binding(), decoded.reservation(), decoded.migrationHistory());
                TargetObjectPayloadAcceptance.requireActual(first, retained, decoded);
            }
            assertEquals(written, store.latestSequenceNumber());
            return first;
        }
        final var repeated = nextPosition(at);
        assertEquals(
                result,
                replay.commit(
                        replay.prepareReplayOrExpired(importBudget(), cancel, repeated)
                                .orElseThrow(),
                        check.commits(),
                        check::guard));
        advanceCommandShadow(check, old, copy, store, cancel, repeated, StableCode.CANCELED);
        final var positionKey = Bytes.concat(
                new byte[] {TargetKeyCodec.RESULT_POSITION_TAG, TargetKeyCodec.KEY_FORMAT}, repeated.canonicalBytes());
        final var position = TargetResultRecord.decode(
                TargetValueEnvelope.decode(store.get(ColumnFamily.DEDUPE, positionKey), TargetResultRecord.VALUE_TYPE)
                        .payload());
        assertArrayEquals(cancel.commandId().bytes(), position.logicalId());
        assertEquals(
                first.root().aggregate().usage().add(PreparedImport.resources(position.recordCharge())),
                aggregate(store, activated.root()).usage());
        final var later = nextPosition(repeated);
        final var again = cancelAt(later, id);
        assertEquals(
                StableCode.ALREADY_CANCELED,
                commands.commit(prepareCancel(backend, commands, plan, again, later), check.commits())
                        .stableCode());
        advanceCommandShadow(check, old, copy, store, again, later, StableCode.ALREADY_CANCELED);
        final var current =
                backend.guardedRead(importBudget(), reader -> reader.auditLedger(PreparedImport.LEDGER), check::guard);
        for (var row : first.resultRecords()) {
            assertArrayEquals(
                    row.canonicalBytes(), current.resultRecord(row.key()).canonicalBytes());
        }
        assertEquals(first.resultRecords().size() + 4, current.resultRecords().size());
        assertArrayEquals(retained.canonicalBytes(), current.payloadOwner(id).canonicalBytes());
        final long settled = store.latestSequenceNumber();
        final var shortRead = new BoundedReadBudget(7, 1 << 20, 1_000_000_000L, System::nanoTime);
        var page =
                discovery.scan(shortRead, null, 1, check::guard, false, false, false, true, false, false, false, true);
        assertTrue(page.candidates().isEmpty());
        assertEquals(TargetResourceReclaimDiscovery.Stop.READ_BUDGET, page.stop());
        int seen = 0;
        for (int i = 0; i < 12 && !page.complete(); i++) {
            page = discovery.scan(
                    importBudget(),
                    page.continuation(),
                    1,
                    check::guard,
                    false,
                    false,
                    false,
                    true,
                    false,
                    false,
                    false,
                    true);
            if (i == 0) {
                assertTrue(page.candidates().isEmpty());
                assertEquals(TargetResourceReclaimDiscovery.Stop.PAGE_LIMIT, page.stop());
            }
            for (var candidate : page.candidates()) {
                discovery.requireCandidate(candidate);
                assertFalse(candidate.objectPayload());
                final var deletion = (TargetResourceReclaimBody.RetainedRecordDelete) candidate.operation();
                assertArrayEquals(position.canonicalBytes(), deletion.expected().canonicalBytes());
                seen++;
            }
        }
        assertTrue(page.complete());
        assertEquals(1, seen);
        assertEquals(settled, store.latestSequenceNumber());
        return current;
    }

    /** The retained first is immutable even when the Target now has live, locally claimed work. */
    private record OldRetry(
            TargetMigrationImporter importer,
            TargetMigrationImporter.PreparedCandidate candidate,
            LegacyMigrationBundle.Limits bounds,
            LegacyMigrationBundle.ImmutableObjects objects,
            ShardStoreConfig config,
            SharedRocksDbResources resources) {
        private static CommandResult physical(CommandResult result, SourcePosition at) {
            return new CommandResult(
                    result.applyStatus(),
                    result.stableCode(),
                    result.generation(),
                    result.stateVersion(),
                    result.messageStatus(),
                    at.canonicalBytes());
        }

        void verify(
                ShardStore store,
                PreparedImport check,
                TargetStoreBackend backend,
                TargetClaimRecord claim,
                Runnable guard,
                OwnerLease lease,
                DelayShard old,
                ShardStore.LegacyCheckpointReplayCopy copy) {
            final var pending = check.held.pending;
            final var command = pending.large().commit();
            final var shadow = copy.store();
            final var original = old.getCommandResult(command.commandId());
            assertEquals(StableCode.SCHEDULED, original.stableCode());
            assertArrayEquals(pending.cut().canonicalBytes(), original.appliedSourcePosition());
            final var before = backend.guardedRead(
                    importBudget(), reader -> reader.auditLedger(PreparedImport.LEDGER), check::guard);
            final var messageKey = TargetKeyCodec.message(command.delayMessageId());
            final var queueKey = TargetKeyCodec.state(check.target.identity().target());
            final var message = store.get(ColumnFamily.ID, messageKey);
            final var protectedRows = new LegacyMigrationBundle.TargetRow[] {
                new LegacyMigrationBundle.TargetRow(ColumnFamily.ID, messageKey, message),
                new LegacyMigrationBundle.TargetRow(
                        ColumnFamily.META, queueKey, store.get(ColumnFamily.META, queueKey)),
                new LegacyMigrationBundle.TargetRow(
                        ColumnFamily.META, claim.chargeKey(), store.get(ColumnFamily.META, claim.chargeKey())),
                new LegacyMigrationBundle.TargetRow(
                        ColumnFamily.INFLIGHT, claim.key(), store.get(ColumnFamily.INFLIGHT, claim.key())),
                new LegacyMigrationBundle.TargetRow(
                        ColumnFamily.META, check.ownerAtC.key(), store.get(ColumnFamily.META, check.ownerAtC.key()))
            };
            claim.requireCurrent(
                    TargetMessageRecord.decode(TargetValueEnvelope.decode(message, TargetMessageRecord.VALUE_TYPE)
                            .payload()));
            final var materials =
                    new TargetMigrationPayloadMaterials(check.sealed.material(), check.held, bounds, objects);
            var expected = before.root().aggregate().usage();
            var after = before;
            for (int step = 0; step < 2; step++) {
                guard.run();
                final var prior = (KafkaSourcePosition) store.appliedShardLogPosition();
                final long time = command.retryUntilEpochMs() + step;
                final var at = new KafkaSourcePosition(
                        prior.shardId(),
                        prior.authenticatedClusterId(),
                        prior.nativeTopicUuid(),
                        prior.offset() + 1,
                        prior.leaderEpoch(),
                        time);
                SourceReplaySuccessor.strictKafka().validate(prior, at);
                assertTrue(time < claim.deadlineEpochMs());
                assertTrue(lease.validAt(time));
                assertTrue(time >= claim.selected().timeEpochMs());
                assertTrue(command.retryUntilEpochMs() > old.closedIngressDeadlineThrough());
                final var entry = new SourceReplayRecord(
                        CommandCodec.decodeFrame(CommandCodec.encodeFrame(command)), at, null, null);
                check.held.prefixEntry = entry;
                final var actual = old.apply(entry.command(), at);
                if (step == 0) {
                    assertEquals(original, actual);
                } else {
                    assertEquals(
                            new CommandResult(
                                    ApplyStatus.REJECTED,
                                    StableCode.COMMAND_RETRY_WINDOW_EXPIRED,
                                    -1,
                                    0,
                                    null,
                                    at.canonicalBytes()),
                            actual);
                }
                assertEquals(prior, store.appliedShardLogPosition());
                assertFalse(importer.replayPersistedPrefix(candidate, entry, shadow, importBudget()));
                final var reads = new LegacyCheckpointStateInventory.ReadLimits(1024, 192 << 10, 60_000_000_000L);
                if (step == 1) {
                    final long targetBefore = store.latestSequenceNumber();
                    final long shadowBefore = shadow.latestSequenceNumber();
                    final var substituted = SourceReplayOutcome.command(at, physical(original, at));
                    assertEquals(
                            "physical retained result differs from the old Command decision",
                            assertThrows(
                                            IllegalArgumentException.class,
                                            () -> LegacyMigrationBundle.projectRetainedResult(
                                                    check.sealed,
                                                    check.held,
                                                    entry,
                                                    substituted,
                                                    shadow,
                                                    candidate,
                                                    objects,
                                                    reads,
                                                    bounds,
                                                    importBudget()))
                                    .getMessage());
                    assertEquals(targetBefore, store.latestSequenceNumber());
                    assertEquals(shadowBefore, shadow.latestSequenceNumber());
                }
                final var result = SourceReplayOutcome.command(at, physical(actual, at));
                final var projection = LegacyMigrationBundle.projectRetainedResult(
                        check.sealed,
                        check.held,
                        entry,
                        result,
                        shadow,
                        candidate,
                        objects,
                        reads,
                        bounds,
                        importBudget());
                assertTrue(projection.desired().isEmpty());
                assertTrue(projection.deletions().isEmpty());
                assertTrue(projection.retained().isEmpty());
                guard.run();
                importer.applyLegacyPrefix(candidate, shadow, projection, importBudget(), check.commits());
                assertEquals(at, store.appliedShardLogPosition());
                assertEquals(shadow.shardMutationSequence(), store.shardMutationSequence());
                final long oldSequence = shadow.latestSequenceNumber();
                final long sequence = store.latestSequenceNumber();
                assertEquals(actual, old.apply(entry.command(), at));
                assertTrue(importer.replayPersistedPrefix(candidate, entry, shadow, importBudget()));
                assertEquals(original, old.getCommandResult(command.commandId()));
                for (var key : List.of(
                        KeyCodec.dedupeCommand(command.commandId()),
                        KeyCodec.dedupeResult(command.commandId()),
                        KeyCodec.dedupePosition(pending.cut().canonicalBytes()))) {
                    assertArrayEquals(
                            row(pending.view(), key, ColumnFamily.DEDUPE).value(),
                            shadow.get(ColumnFamily.DEDUPE, key));
                }
                assertTrue(old.matchesCommandPosition(command.commandId(), at));
                after = backend.guardedRead(
                        importBudget(), reader -> reader.auditLedger(PreparedImport.LEDGER), check::guard);
                assertEquals(before.migrationRoot(), after.migrationRoot());
                assertEquals(before.migrationGuards(), after.migrationGuards());
                assertEquals(before.migrationOrigins(), after.migrationOrigins());
                assertEquals(
                        before.resultRecords().size(), after.resultRecords().size());
                for (var preserved : before.resultRecords()) {
                    assertArrayEquals(
                            preserved.canonicalBytes(),
                            after.resultRecord(preserved.key()).canonicalBytes());
                }
                assertEquals(step + 2, after.migrationPrefixes().size());
                final var prefix = after.migrationPrefixes().stream()
                        .filter(p -> p.at().source().equals(at))
                        .findFirst()
                        .orElseThrow();
                assertEquals(prior, prefix.prior().source());
                assertArrayEquals(command.canonicalFrameDigest(), prefix.rawFrameDigest());
                assertArrayEquals(command.commandHash(), prefix.originalSemanticHash());
                expected = expected.add(
                        PreparedImport.resources(check.stateCharge(prefix.key(), prefix.canonicalBytes())));
                assertEquals(expected, after.root().aggregate().usage());
                for (var row : protectedRows) {
                    assertArrayEquals(row.value(), store.get(row.family(), row.key()));
                }
                assertEquals(oldSequence, shadow.latestSequenceNumber());
                assertEquals(sequence, store.latestSequenceNumber());
                guard.run();
            }
            final var reopened = auditRetainedAfterReopen(config, resources, store, check, after, protectedRows);
            final var reservation = reopened.reservationProjection(check.reservationAtC.key());
            final var binding = reopened.requireBinding(reservation.locator());
            materials.requireComplete(reopened);
            final var history = materials.collect(reopened, binding, reservation);
            assertEquals(9, history.evidence().size());
            materials.requireActual(reopened, binding, reservation, history);
            guard.run();
        }
    }

    private static TargetCheckpointDependencies auditRetainedAfterReopen(
            ShardStoreConfig config,
            SharedRocksDbResources resources,
            ShardStore previous,
            PreparedImport check,
            TargetCheckpointDependencies expected,
            LegacyMigrationBundle.TargetRow... protectedRows) {
        return auditRetainedAfterReopen(config, resources, previous, check, expected, null, protectedRows);
    }

    private static TargetCheckpointDependencies auditRetainedAfterReopen(
            ShardStoreConfig config,
            SharedRocksDbResources resources,
            ShardStore previous,
            PreparedImport check,
            TargetCheckpointDependencies expected,
            ManagedResume recovery,
            LegacyMigrationBundle.TargetRow... protectedRows) {
        final var managed = recovery == null ? null : recovery.log();
        if (managed != null) {
            check.captureSettledCharges(expected);
        }
        previous.close();
        final var scope = check.plan.scope();
        try (var store = ShardStore.openTarget(config, scope.shard(), resources)) {
            final long sequence = store.latestSequenceNumber();
            final var limits = new TargetStoreBackend.WriteLimits(128, 1 << 20);
            final TargetStoreBootstrap.Reopened reopened;
            final var originals = managed == null ? null : managed.originals();
            if (managed == null) {
                reopened = TargetStoreBootstrap.reopen(
                        store, scope, limits, importBudget(), check::guard, PreparedImport.LEDGER);
            } else {
                try (var hold = check.guard(store.metadata(), scope)) {
                    final TargetStoreBackend.ReadAuthority reads = (metadata, requested) -> {
                        assertEquals(scope, requested);
                        hold.requireCurrent();
                        return managed.ownerGuard(store);
                    };
                    recovery.requireResumed(store, check, expected);
                    assertEquals(sequence, store.latestSequenceNumber());
                    final var missing = assertThrows(
                            IllegalStateException.class,
                            () -> TargetStoreBootstrap.reopen(
                                    store, scope, limits, importBudget(), reads, PreparedImport.LEDGER));
                    assertTrue(missing.getMessage().contains("original signed Outcome history"));
                    final var incomplete = new TargetCheckpointOutcomeAuthority.Originals(
                            originals.admissions(),
                            List.of(originals.outcomes().getFirst()),
                            originals.maximumRecords(),
                            originals.maximumBytes(),
                            originals.admissionHistory(),
                            originals.admissionAuthority(),
                            originals.outcomeHistory(),
                            originals.outcomeAuthority());
                    final var gap = assertThrows(
                            IllegalArgumentException.class,
                            () -> TargetStoreBootstrap.reopen(
                                    store, scope, limits, importBudget(), reads, PreparedImport.LEDGER, incomplete));
                    assertTrue(gap.getMessage().contains("every original input"));
                    final var untrusted = new TargetCheckpointOutcomeAuthority.Originals(
                            originals.admissions(),
                            originals.outcomes(),
                            originals.maximumRecords(),
                            originals.maximumBytes(),
                            originals.admissionHistory(),
                            (s, writer, image, at) -> {
                                assertFalse(Thread.holdsLock(store));
                                return null;
                            },
                            originals.outcomeHistory(),
                            originals.outcomeAuthority());
                    final var denied = assertThrows(
                            IllegalArgumentException.class,
                            () -> TargetStoreBootstrap.reopen(
                                    store, scope, limits, importBudget(), reads, PreparedImport.LEDGER, untrusted));
                    assertTrue(denied.getMessage().contains("retained Admission is unauthorized"));
                    assertEquals(sequence, store.latestSequenceNumber());
                    reopened = TargetStoreBootstrap.reopen(
                            store, scope, limits, importBudget(), reads, PreparedImport.LEDGER, originals);
                    hold.requireCurrent();
                    managed.requireOwner();
                    final var original = originals.outcomes().getLast().image();
                    final var cursor = PublishOutcomeBody.decodeEvidenceResolution(original.canonicalBody())
                            .evidenceCursor();
                    assertEquals(List.of(cursor), store.runtimeMetadata().evidenceCursors());
                }
            }
            final var after = reopened.backend()
                    .guardedRead(
                            importBudget(),
                            reader -> reader.auditLedger(PreparedImport.LEDGER, originals),
                            check::guard);
            assertEquals(expected.migrationRoot(), after.migrationRoot());
            assertEquals(expected.migrationPrefixes(), after.migrationPrefixes());
            for (var row : protectedRows) {
                assertArrayEquals(row.value(), store.get(row.family(), row.key()));
            }
            assertArrayEquals(
                    expected.root().aggregate().canonicalBytes(),
                    after.root().aggregate().canonicalBytes());
            final var id = check.held.pending.command().delayMessageId();
            if (expected.messageState(id) == null) {
                assertNull(after.messageState(id));
            } else {
                assertArrayEquals(
                        expected.messageState(id).primaryDigest(),
                        after.messageState(id).primaryDigest());
            }
            assertEquals(expected.admissions().size(), after.admissions().size());
            for (var terminal : expected.terminalGenerations()) {
                assertArrayEquals(
                        terminal.canonicalBytes(),
                        TargetValueEnvelope.decode(
                                        store.get(ColumnFamily.TERMINAL, terminal.key()),
                                        TargetTerminalGenerationRecord.VALUE_TYPE)
                                .payload());
            }
            assertArrayEquals(
                    expected.payloadOwner(id).canonicalBytes(),
                    after.payloadOwner(id).canonicalBytes());
            for (var admission : expected.admissions()) {
                assertArrayEquals(
                        admission.attempt().canonicalBytes(),
                        after.admission(admission.attempt().publishAttemptId())
                                .attempt()
                                .canonicalBytes());
            }
            for (var result : expected.resultRecords()) {
                assertArrayEquals(
                        result.canonicalBytes(),
                        after.resultRecord(result.key()).canonicalBytes());
            }
            assertEquals(sequence, store.latestSequenceNumber());
            return after;
        }
    }

    private record ManagedResume(ManagedLog log, LocalActivation keys, TargetMigrationImporter.Limits limits) {
        void requireResumed(ShardStore store, PreparedImport check, TargetCheckpointDependencies before) {
            final var plan = check.plan;
            final var attempt = TargetMigrationStore.readAttemptNative(store, plan, importBudget());
            assertEquals(check.intent, attempt);
            final var importer = TargetMigrationImporter.resume(store, plan, limits, check, importBudget());
            try (var owner = log.ownerGuard(store)) {
                final var held = log.recoveryHistory(store, before, owner);
                final var missing = assertThrows(
                        IllegalStateException.class, () -> importer.resumeSealed(attempt.candidate(), importBudget()));
                assertTrue(missing.getMessage().contains("original signed Outcome history"));
                final var records = held.originals();
                final var denied = new TargetCheckpointOutcomeAuthority.Originals(
                        records.admissions(),
                        records.outcomes(),
                        records.maximumRecords(),
                        records.maximumBytes(),
                        records.admissionHistory(),
                        records.admissionAuthority(),
                        records.outcomeHistory(),
                        (scope, author, image, source) -> {
                            assertFalse(Thread.holdsLock(store));
                            if (source.equals(held.source())) {
                                assertEquals(SystemMutationType.EVIDENCE_RESOLUTION, image.type());
                                return null;
                            }
                            return records.outcomeAuthority().resolve(scope, author, image, source);
                        });
                final var revoked = new TargetStoreBootstrap.RecoveryHistory(
                        held.source(), held.sequence(), held.lineage(), denied, held.localProtection());
                assertEquals(
                        "original APPLIED Outcome is unauthorized: UNAUTHORIZED_SYSTEM_MUTATION",
                        assertThrows(
                                        IllegalArgumentException.class,
                                        () -> importer.resumeSealed(attempt.candidate(), importBudget(), revoked))
                                .getMessage());
                final var candidate = importer.resumeSealed(attempt.candidate(), importBudget(), held);
                assertEquals(check.settledCharges, candidate.summary());
                final var exact =
                        TargetMigrationControlMutationFactory.Prepared.restore(attempt.control(), attempt.input());
                final var at = before.migrationRoot().activatedAt().source();
                final var activated = TargetMigrationStore.resumeActivated(
                        candidate,
                        exact.control(),
                        exact.mutation(),
                        at,
                        keys.authority(check, at, keys.management.getPublic()),
                        importBudget());
                assertEquals(before.migrationRoot(), activated.migration());
                assertEquals(ApplyStatus.APPLIED, activated.result().applyStatus());
                activated.requireCurrent();
                held.localProtection().run();
                log.requireOwner();
                assertEquals(before.root().source(), store.appliedShardLogPosition());
                assertEquals(before.root().mutationSequence(), store.shardMutationSequence());
            }
        }
    }

    private static final class LocalActivation {
        private final java.security.KeyPair management;
        private final java.security.KeyPair control;
        private final java.security.KeyPair fence;
        private final byte[] deployment = bytes(32, 74);
        private final List<ProtocolTuple> purposes = List.of(ProtocolTuple.targetMigrationObjectPayloadReclaim());
        private final byte[] issuer;
        private final byte[] history;
        private final ControlAuthorizationContext actor;
        private final InMemoryControlTargetRegistrationAuthority registry =
                new InMemoryControlTargetRegistrationAuthority();

        LocalActivation(TargetQuotaScope scope) throws Exception {
            final var generator = KeyPairGenerator.getInstance("Ed25519");
            management = generator.generateKeyPair();
            control = generator.generateKeyPair();
            fence = generator.generateKeyPair();
            issuer = Bytes.sha256(management.getPublic().getEncoded());
            history = Bytes.concat(
                    deployment,
                    issuer,
                    Bytes.u32be(1),
                    Bytes.lp32(scope.canonicalBytes()),
                    Bytes.lp32(purposes.getFirst().canonicalBytes()),
                    Bytes.lp32(management.getPublic().getEncoded()));
            actor = new ControlAuthorizationContext(
                    bytes(32, 75),
                    ControlRoleSet.of(ControlRole.TENANT_POLICY_ADMINISTRATOR, ControlRole.PLATFORM_OPERATOR),
                    scope.tenantScope());
        }

        TargetMigrationControlMutationFactory.Prepared sign(
                TargetMigrationPlan plan, TargetMigrationObjectReference candidate) {
            final var statement = TargetMigrationRootIssuerAuthorization.signed(
                    plan, deployment, issuer, 1, purposes, history, management.getPrivate());
            final var request = new TargetMigrationActivateRequest(plan, candidate, statement);
            final var expires = plan.baseline().source().brokerPersistenceTimeEpochMs() + 30_000;
            return new TargetMigrationControlMutationFactory(1, control.getPrivate(), 1, 1 << 20)
                    .prepare(
                            bytes(32, 76),
                            request,
                            actor,
                            op -> op.request().equals(request.operationRequest()),
                            expires,
                            expires);
        }

        void requireIssuer(TargetMigrationRootIssuerAuthorization statement, TargetMigrationPlan plan) {
            assertEquals(1, statement.schemaVersion());
            assertEquals(1, statement.issuerKeyVersion());
            assertArrayEquals(deployment, statement.deploymentAuthority());
            assertArrayEquals(issuer, statement.issuerId());
            assertEquals(purposes, statement.allowedTuples());
            assertArrayEquals(history, statement.originalAuthorityHistory());
            assertArrayEquals(Bytes.sha256(history), plan.managementAuthorityDigest());
        }

        TargetMigrationStore.Authority authority(
                PreparedImport check, SourcePosition at, java.security.PublicKey pinnedIssuer) {
            final var plan = check.plan;
            final var policy = TargetMigrationStore.withRootIssuerPolicy(
                    (prepared, mutation, source, request) -> {
                        check.requireActivationAttempt(plan, prepared, mutation);
                        assertEquals(at, source);
                        assertEquals(check.candidate, ((TargetMigrationActivateRequest) request).candidate());
                        check.requireImage(check.candidate);
                        return check::requireLocalCurrent;
                    },
                    (statement, exact, prepared, mutation, source) -> {
                        assertEquals(plan, exact);
                        assertEquals(at, source);
                        requireIssuer(statement, plan);
                        return pinnedIssuer;
                    });
            return new TargetMigrationStore.Authority(
                    registry,
                    (version, source) -> {
                        assertEquals(1L, version);
                        assertEquals(at, source);
                        return control.getPublic();
                    },
                    actor,
                    op -> op.request().equals(check.exact.control().request()),
                    policy);
        }
    }

    private static SourcePosition nextPosition(SourcePosition previous) {
        if (previous instanceof PulsarSourcePosition p) {
            return new PulsarSourcePosition(
                    p.shardId(),
                    p.brokerResourceIncarnation(),
                    p.physicalTopic(),
                    p.ledgerId(),
                    p.entryId() + 1,
                    0,
                    1,
                    PulsarSourcePosition.EntryKind.NON_BATCH,
                    p.brokerPersistenceTimeEpochMs() + 1);
        }
        final var cut = (KafkaSourcePosition) previous;
        return new KafkaSourcePosition(
                cut.shardId(),
                cut.authenticatedClusterId(),
                cut.nativeTopicUuid(),
                cut.offset() + 1,
                null,
                cut.brokerLogAppendTimeEpochMs() + 1);
    }

    private static TargetQuotaAggregate aggregate(ShardStore store, TargetQuotaIncarnation owner) {
        final var key = TargetQuotaAggregate.genesis(
                        store.shardId(), owner.identity().accountingIncarnation())
                .key();
        return TargetQuotaAggregate.decode(
                TargetValueEnvelope.decode(store.get(ColumnFamily.META, key), TargetQuotaAggregate.VALUE_TYPE)
                        .payload());
    }

    private static void requireNoActivation(ShardStore store, SystemMutation mutation, SourcePosition at) {
        assertFalse(TargetMigrationStore.readRootNative(store, importBudget()).activated());
        assertNull(store.get(
                ColumnFamily.DEDUPE,
                Bytes.concat(
                        new byte[] {TargetKeyCodec.RESULT_SYSTEM_TAG, TargetKeyCodec.KEY_FORMAT},
                        mutation.systemMutationId())));
        assertNull(store.get(
                ColumnFamily.DEDUPE,
                Bytes.concat(
                        new byte[] {TargetKeyCodec.RESULT_POSITION_TAG, TargetKeyCodec.KEY_FORMAT},
                        at.canonicalBytes())));
    }

    private static com.nereusstream.delay.runtime.CommandResult requireLegacyCommit(
            LegacyLargeSchedule large, DelayShard old, ShardStore copy, SourcePosition at) {
        final var result = old.apply(large.commit(), at);
        assertEquals(ApplyStatus.APPLIED, result.applyStatus());
        assertEquals(StableCode.SCHEDULED, result.stableCode());
        final var message = old.getMessage(large.prepare().delayMessageId());
        assertEquals(MessageStatus.SCHEDULED, message.status());
        assertEquals(large.committedPayload(), message.payloadReference());
        assertEquals(result, old.getCommandResult(large.commit().commandId()));
        final long written = copy.latestSequenceNumber();
        assertEquals(result, old.apply(large.commit(), at));
        assertEquals(written, copy.latestSequenceNumber());
        large.requireCustody(old.getReservation(large.receipt().reservationId()), large.receipt());
        return result;
    }

    private static List<PublishedMigration> activateAfterRestart(
            ShardStore store,
            ShardStore.LegacyCheckpointReplayCopy copy,
            TargetMigrationImporter.Limits limits,
            PreparedImport check,
            LocalActivation keys,
            LegacyMigrationBundle.Limits bounds,
            MigrationLog log,
            SharedRocksDbResources resources,
            Service serviceKind,
            LegacyMigrationBundle.ImmutableObjects objects)
            throws Exception {
        final var plan = check.plan;
        final var importer = TargetMigrationImporter.resume(store, plan, limits, check, importBudget());
        final var candidate = importer.resumeSealed(check.candidate, importBudget());
        final var durable = importer.resumeStaged(candidate, importBudget());
        final var exact = TargetMigrationControlMutationFactory.Prepared.restore(durable.control(), durable.input());
        assertArrayEquals(check.exact.mutation().encodeFrame(), exact.mutation().encodeFrame());
        assertArrayEquals(
                check.exact.control().canonicalBytes(), exact.control().canonicalBytes());
        assertEquals(check.intent, durable.attempt());
        final var before = store.latestSequenceNumber();
        // An identical retry must reuse the durable intent without another charge or Source advance.
        final var retry =
                importer.stageActivation(candidate, exact.control(), exact.mutation(), importBudget(), check.commits());
        assertEquals(durable.attempt(), retry.attempt());
        assertEquals(before, store.latestSequenceNumber());
        assertEquals(
                check.intent.preparedAt(), aggregate(store, importer.root()).mutation());

        final var large = check.held.pending.large();
        final var cut = plan.baseline().source();
        final var old =
                large == null ? new DelayShard(copy.store(), DelayShardConfig.defaults()) : large.reopen(copy.store());
        final SourceReplayEntry entry;
        final SourceReplayOutcome outcome;
        final SourcePosition at;
        final byte[] digest;
        final byte[] frameDigest;
        final boolean prefixCommit = check.held.pending.reservedAtC() && !serviceKind.reservedAtActivation();
        final var publishing = check.held.pending.publishing();
        if (publishing != null) {
            at = nextPosition(cut);
            entry = new SourceReplayMutation(publishing.unknown(), at, null, null);
            outcome = SourceReplayOutcome.systemMutation(at, publishing.applyUnknown(copy.store(), old, large, at));
            digest = Bytes.sha256(publishing.unknown().canonicalEnvelope());
            frameDigest = Bytes.sha256(publishing.unknown().encodeFrame());
        } else if (!prefixCommit) {
            if (check.retained != null) {
                large.requireCanceled(copy.store(), check.held.pending.canceled(), cut);
            } else if (check.held.pending.drained() != null) {
                check.held.pending.drained().requireRestored(copy.store(), old);
            } else if (serviceKind == Service.OLD_RETRY) {
                assertEquals(
                        MessageStatus.SCHEDULED,
                        old.getMessage(large.prepare().delayMessageId()).status());
                large.requireCustody(old.getReservation(large.receipt().reservationId()), large.receipt());
            } else if (check.held.pending.committedAtC()) {
                large.requireStrictCommitted(copy.store());
            } else if (large != null) {
                large.requirePrepared(copy.store());
            }
            final var fence = signedFence(cut, DelayShardConfig.defaults(), keys.fence);
            at = log == null
                    ? nextPosition(cut)
                    : log instanceof SettlementLog managed
                            ? managed.appendManagement(fence, check::requireLocalCurrent)
                            : log.append(fence);
            entry = new SourceReplayMutation(fence, at, null, null);
            final var result = old.applySystemMutation(fence, at, keys.fence.getPublic());
            assertEquals(StableCode.OK, result.stableCode());
            outcome = SourceReplayOutcome.systemMutation(at, result);
            digest = Bytes.sha256(fence.canonicalEnvelope());
            frameDigest = Bytes.sha256(fence.encodeFrame());
            if (large != null) {
                Files.write(
                        check.image.resolveSibling("strict-prefix.frame"),
                        fence.encodeFrame(),
                        StandardOpenOption.CREATE_NEW);
            }
        } else {
            large.requirePrepared(copy.store());
            at = log == null ? nextPosition(cut) : log.append(large.commit());
            entry = new SourceReplayRecord(large.commit(), at, null, null);
            final var result = requireLegacyCommit(large, old, copy.store(), at);
            outcome = SourceReplayOutcome.command(at, result);
            digest = large.commit().canonicalFrameDigest();
            frameDigest = Bytes.sha256(CommandCodec.encodeFrame(large.commit()));
        }
        final SourceReplaySuccessor adjacent = cut instanceof PulsarSourcePosition
                ? (previous, current) -> nextPosition(previous).equals(current)
                : SourceReplaySuccessor.strictKafka();
        adjacent.validate(cut, at);
        check.held.prefixEntry = entry;
        final java.util.function.Supplier<LegacyMigrationBundle.TailProjection> project =
                () -> LegacyMigrationBundle.projectPrefix(
                        check.sealed,
                        check.held,
                        entry,
                        outcome,
                        copy.store(),
                        candidate,
                        objects,
                        new LegacyCheckpointStateInventory.ReadLimits(1024, 192 << 10, 60_000_000_000L),
                        bounds,
                        importBudget());
        if (check.held.pending.reservedAtC()) {
            final Path payload = payloadFile(check.held.pending);
            final var original = Files.readAllBytes(payload);
            assertArrayEquals(large.receipt().payloadSha256(), Bytes.sha256(original));
            final var changed = original.clone();
            changed[0] ^= 1;
            final long targetBefore = store.latestSequenceNumber();
            final long oldBefore = copy.store().latestSequenceNumber();
            try {
                Files.write(payload, changed, StandardOpenOption.TRUNCATE_EXISTING);
                assertEquals(
                        "original reservation object changed",
                        assertThrows(LegacyMigrationBundle.AuditUnavailable.class, project::get)
                                .getMessage());
                assertEquals(targetBefore, store.latestSequenceNumber());
                assertEquals(oldBefore, copy.store().latestSequenceNumber());
                check.requireStore(store);
            } finally {
                Files.write(payload, original, StandardOpenOption.TRUNCATE_EXISTING);
            }
        }
        if (serviceKind == Service.STRICT_COMMITTED) {
            // A matching Native reservation cannot be silently omitted (and then deleted) on proof loss.
            final long priorSequence = store.latestSequenceNumber();
            check.held.withholdReservationProof = true;
            try {
                assertEquals(
                        "converted Commit lost original receipt/object custody",
                        assertThrows(LegacyMigrationBundle.AuditUnavailable.class, project::get)
                                .getMessage());
            } finally {
                check.held.withholdReservationProof = false;
            }
            assertEquals(priorSequence, store.latestSequenceNumber());
            check.requireStore(store);
        }
        final var tail = project.get();
        if (check.retained != null) {
            assertTrue(check.held.prefixReservationVerified);
            assertEquals(
                    List.of(),
                    tail.desired().stream()
                            .map(r -> TargetValueEnvelope.decodeAny(r.value()).valueType())
                            .toList());
            assertTrue(tail.deletions().isEmpty());
            assertEquals(1, tail.retained().size());
            final var protectedId = tail.retained().getFirst();
            assertEquals(check.retained.messageId(), protectedId.messageId());
            assertEquals(check.retained.originalGeneration(), protectedId.generation());
            assertFalse(protectedId.identityOnly());
            assertEquals(check.retained.retainedLegacyCharge(), protectedId.retainedCharge());
        }
        if (objects instanceof MigrationMinioObjects) {
            final var again = new MigrationMinioObjects(
                    plan.migrationId(),
                    check.sealed.material().view().manifest(),
                    bounds,
                    S3CompatibleMinioRealSmokeTest.migrationAdapter(),
                    S3CompatibleMinioRealSmokeTest.migrationAdapter(),
                    check.held::requireCurrent);
            final var retryProjection = LegacyMigrationBundle.projectPrefix(
                    check.sealed,
                    check.held,
                    entry,
                    outcome,
                    copy.store(),
                    candidate,
                    again,
                    new LegacyCheckpointStateInventory.ReadLimits(1024, 192 << 10, 60_000_000_000L),
                    bounds,
                    importBudget());
            assertEquals(tail.tailEvidence(), retryProjection.tailEvidence());
            assertEquals(tail.projectionEvidence(), retryProjection.projectionEvidence());
            assertFalse(tail.tailEvidence()
                    .object()
                    .equals(tail.projectionEvidence().object()));
        }
        importer.applyLegacyPrefix(candidate, copy.store(), tail, importBudget(), check.commits());
        assertEquals(at, store.appliedShardLogPosition());
        assertEquals(at, copy.store().appliedShardLogPosition());
        assertEquals(copy.store().shardMutationSequence(), store.shardMutationSequence());
        final var prefix = TargetMigrationPrefixRecord.decode(TargetValueEnvelope.decode(
                        store.get(
                                ColumnFamily.META,
                                TargetMigrationPrefixRecord.keyFor(plan.migrationId(), store.shardMutationSequence())),
                        TargetMigrationPrefixRecord.VALUE_TYPE)
                .payload());
        assertEquals(plan.baseline(), prefix.prior());
        assertEquals(at, prefix.at().source());
        assertArrayEquals(digest, prefix.at().mutationDigest());
        assertArrayEquals(frameDigest, prefix.rawFrameDigest());
        assertEquals(tail.tailEvidence(), prefix.sourceRecord());
        assertEquals(tail.projectionEvidence().object(), prefix.projection());
        assertEquals(prefix.at(), aggregate(store, importer.root()).mutation());
        final var actualA = log == null
                ? nextPosition(at)
                : log instanceof SettlementLog managed
                        ? managed.appendManagement(exact.mutation(), check::requireLocalCurrent)
                        : log.append(exact.mutation());
        adjacent.validate(at, actualA);
        final long prefixSequence = store.latestSequenceNumber();
        assertEquals(
                "A2 Root issuer statement lacks original independent policy/signature/pin",
                assertThrows(
                                IllegalStateException.class,
                                () -> TargetMigrationStore.prepareActivation(
                                        candidate,
                                        limits,
                                        importBudget(),
                                        exact.control(),
                                        exact.mutation(),
                                        actualA,
                                        keys.authority(check, actualA, keys.control.getPublic())))
                        .getMessage());
        requireNoActivation(store, exact.mutation(), actualA);
        assertEquals(prefixSequence, store.latestSequenceNumber());
        assertEquals(at, store.appliedShardLogPosition());
        final var prepared = TargetMigrationStore.prepareActivation(
                candidate,
                limits,
                importBudget(),
                exact.control(),
                exact.mutation(),
                actualA,
                keys.authority(check, actualA, keys.management.getPublic()));
        final var activated = TargetMigrationStore.commitActivation(prepared, check.commits());
        final var root = TargetMigrationStore.readNative(store, importBudget());
        assertEquals(activated.migration(), root);
        assertEquals(2, root.schemaVersion());
        assertArrayEquals(exact.mutation().encodeFrame(), root.activation().encodeFrame());
        assertEquals(StableCode.OK, activated.result().stableCode());
        assertEquals(ApplyStatus.APPLIED, activated.result().applyStatus());
        assertEquals(plan.baseline().sequence() + 2, root.activatedAt().sequence());
        assertEquals(actualA, root.activatedAt().source());
        assertEquals(root.activatedAt(), aggregate(store, importer.root()).mutation());
        if (log != null) {
            // Exit after the Target commit, before the old interpreter has seen A.
            assertEquals(actualA, store.appliedShardLogPosition());
            assertEquals(at, copy.store().appliedShardLogPosition());
            assertNull(copy.store().get(ColumnFamily.META, TargetMigrationShadowProgress.keyFor(store.shardId())));
            return List.of();
        }
        if (prefixCommit) {
            check.requireCommitted(store, prefix);
        }
        final var dependencies = requireActivatedLedger(activated, check, prefix, bounds, objects);
        synchronizeShadow(
                activated,
                check,
                store,
                old,
                copy,
                new SourceReplayMutation(exact.mutation(), actualA, null, null),
                at);
        if (large != null) {
            return List.of();
        }
        if (serviceKind != Service.MINIO) {
            final var history = new OriginalMigration(
                    TargetMigrationRoot.decode(root.canonicalBytes()),
                    SystemMutationResult.decode(activated.result().encode()),
                    check,
                    keys,
                    prefix,
                    new TargetMigrationPayloadMaterials(check.sealed.material(), check.held, bounds, objects),
                    null);
            final var parent = formalCheckpoint(dependencies, activated, history, resources, serviceKind, null);
            if (serviceKind == Service.PULSAR) {
                return List.of(parent);
            }
            if (serviceKind == Service.OXIA) {
                final var later = duplicateAtNextPosition(dependencies, activated, check);
                return List.of(parent, formalCheckpoint(later, activated, history, resources, serviceKind, parent));
            }
        }
        return List.of();
    }

    private record HeldProfiles(LegacyMigrationBundle.Conversion spec) implements ProfileCatalog {
        public ProfileSemanticEnvelope resolve(ProfileRef ref) {
            return List.of(spec.destination(), spec.capability(), LocalCompanionObjects.OBJECT).stream()
                    .filter(value -> value.ref().equals(ref))
                    .findFirst()
                    .orElseThrow();
        }

        public CredentialBinding resolveBinding(ProfileRef ref, long generation) {
            throw new AssertionError("migration must use original semantics");
        }

        public CredentialBindingHead resolveHead(ProfileRef ref) {
            throw new AssertionError("migration must not follow a mutable head");
        }

        public CredentialBindingProtection resolveProtection(ProfileRef ref, long generation) {
            throw new AssertionError("migration already has held protection");
        }
    }

    private record SettlementHistory(
            LegacyCustodySettlement.Evidence evidence,
            TargetMigrationObjectReference control,
            TargetMigrationObjectReference frame,
            TargetMigrationCustodyGuard settled,
            SystemMutationResult result,
            Path proof,
            TargetQuotaAggregate aggregate) {
        TargetQuotaMutation stamp() {
            return settled.settledAt();
        }
    }

    private record OriginalMigration(
            TargetMigrationRoot originalRoot,
            SystemMutationResult firstResult,
            PreparedImport check,
            LocalActivation keys,
            TargetMigrationPrefixRecord prefix,
            TargetMigrationPayloadMaterials payloadMaterials,
            SettlementHistory settlement)
            implements TargetCheckpointControlAuthority.MigrationMaterials {
        OriginalMigration withSettlement(SettlementHistory original) {
            assertEquals(check.retained, original.evidence().prior());
            return new OriginalMigration(originalRoot, firstResult, check, keys, prefix, payloadMaterials, original);
        }

        private boolean isActivation(SourcePosition source) {
            if (originalRoot.activatedAt().source().equals(source)) {
                return true;
            }
            assertNotNull(settlement);
            assertEquals(settlement.stamp().source(), source);
            return false;
        }

        private TargetMigrationControlMutationFactory.Prepared prepared(SourcePosition source) {
            if (isActivation(source)) {
                return check.exact;
            }
            return restoreSettlement(
                    keys,
                    settlement.control(),
                    settlement.frame(),
                    (LocalCompanionObjects) payloadMaterials.objects(),
                    payloadMaterials.limits());
        }

        List<TargetCheckpointDependencies.ControlImage> images() {
            final var a = new TargetCheckpointDependencies.ControlImage(
                    originalRoot.activatedAt().source(), check.exact.mutation());
            if (settlement == null) {
                return List.of(a);
            }
            final var at = settlement.stamp().source();
            return List.of(
                    a,
                    new TargetCheckpointDependencies.ControlImage(
                            at, prepared(at).mutation()));
        }

        public void requireCurrent() {
            check.requireLocalCurrent();
            payloadMaterials.held().requireCurrent();
        }

        public java.security.PublicKey authenticateRootIssuerAuthorization(
                TargetMigrationRootIssuerAuthorization statement,
                TargetMigrationPlan plan,
                TargetMigrationActivationAttempt attempt,
                SourcePosition actualA) {
            assertEquals(check.plan, plan);
            assertEquals(check.intent, attempt);
            assertEquals(originalRoot.activatedAt().source(), actualA);
            keys.requireIssuer(statement, plan);
            return keys.management.getPublic();
        }

        public void requireHistorical(
                TargetCheckpointDependencies.ControlImage input,
                TargetResultRecord first,
                TargetMigrationRoot root,
                List<TargetMigrationOrigin> origins,
                List<TargetMigrationCustodyGuard> guards,
                List<TargetMigrationPrefixRecord> originalPrefix,
                TargetMigrationActivationAttempt attempt) {
            assertEquals(originalRoot, root);
            assertEquals(check.intent, attempt);
            assertEquals(check.origins.size(), origins.size());
            for (var origin : origins) {
                assertEquals(check.origins.get(Bytes.hex(origin.key())), origin);
            }
            if (check.retained == null) {
                assertTrue(guards.isEmpty());
            } else {
                final var pending = check.held.pending;
                final var held = check.retained;
                assertEquals(List.of(settlement == null ? held : settlement.settled()), guards);
                if (isActivation(input.source())) {
                    pending.settlement()
                            .requireHeldOrigin(
                                    held,
                                    check.plan,
                                    check.sealed,
                                    check.held,
                                    payloadMaterials.limits(),
                                    payloadMaterials.objects());
                } else {
                    pending.settlement()
                            .authenticateSealed(
                                    settlement.evidence(),
                                    check.plan,
                                    check.sealed,
                                    check.held,
                                    payloadMaterials.limits(),
                                    payloadMaterials.objects(),
                                    pending.large(),
                                    pending.canceled());
                    assertEquals(
                            settlement.settled(),
                            held.settle(input.image(), first.mutation(), settlement.evidence()::requireLocal));
                }
            }
            assertEquals(List.of(prefix), originalPrefix);
            check.requireImage(attempt.candidate());
        }

        RetryPolicyCatalog retries() {
            return (ref, source) -> {
                assertEquals(check.held.pending.cut(), source);
                assertEquals(RETRY.ref(), ref);
                return RETRY;
            };
        }

        TargetCheckpointControlAuthority controls() {
            return new TargetCheckpointControlAuthority(
                            keys.registry,
                            (version, source) -> {
                                assertEquals(1, version);
                                isActivation(source);
                                return keys.control.getPublic();
                            },
                            (input, first) -> {
                                final boolean activation = isActivation(input.source());
                                assertArrayEquals(
                                        prepared(input.source()).mutation().encodeFrame(),
                                        input.image().encodeFrame());
                                assertEquals(
                                        activation ? originalRoot.activatedAt() : settlement.stamp(), first.mutation());
                                assertArrayEquals(
                                        (activation ? firstResult : settlement.result()).encode(),
                                        first.typedPayload());
                            },
                            (registered, input) -> {
                                final var exact = prepared(input.source());
                                if (isActivation(input.source())) {
                                    check.requireActivationAttempt(check.plan, registered, input.image());
                                }
                                assertArrayEquals(exact.control().canonicalBytes(), registered.canonicalBytes());
                                return new TargetCheckpointControlAuthority.Authorization(keys.actor, op -> op.request()
                                        .equals(exact.control().request()));
                            },
                            importBudget(),
                            check::requireLocalCurrent)
                    .withMigrationMaterials(this);
        }
    }

    private static TargetCheckpointDependencies duplicateAtNextPosition(
            TargetCheckpointDependencies original, TargetMigrationStore.Activated activated, PreparedImport check) {
        final var root = activated.migration();
        final var mutation = check.exact.mutation();
        final var next = nextPosition((KafkaSourcePosition) root.activatedAt().source());
        assertTrue(next.brokerPersistenceTimeEpochMs() < mutation.retryUntilEpochMs());
        final var outcome = TargetMigrationStore.applyActivationDuplicate(
                activated, new SourceReplayMutation(mutation, next, null, null), importBudget(), check.commits());
        assertArrayEquals(activated.result().encode(), outcome.encode());
        final var backend = activated.backend();
        final var later =
                backend.guardedRead(importBudget(), reader -> reader.auditLedger(PreparedImport.LEDGER), check::guard);
        assertEquals(root, later.migrationRoot());
        assertEquals(3, later.resultRecords().size());
        for (var row : original.resultRecords()) {
            assertArrayEquals(
                    row.canonicalBytes(), later.resultRecord(row.key()).canonicalBytes());
        }
        final var stamp = new TargetQuotaMutation(
                TargetQuotaMutation.increment(root.activatedAt().sequence()),
                next,
                Bytes.sha256(mutation.canonicalEnvelope()));
        final var position = TargetResultRecord.position(
                root.owner(), original.controlResults().getFirst(), stamp, (row, first) -> row.requireFirst(first));
        assertArrayEquals(
                position.canonicalBytes(), later.resultRecord(position.key()).canonicalBytes());
        assertEquals(
                original.root().aggregate().usage().add(PreparedImport.resources(position.recordCharge())),
                later.root().aggregate().usage());
        return later;
    }

    private static PublishedMigration formalCheckpoint(
            TargetCheckpointDependencies dependencies,
            TargetMigrationStore.Activated activated,
            OriginalMigration history,
            SharedRocksDbResources resources,
            Service serviceKind,
            PublishedMigration parent)
            throws Exception {
        final var check = history.check();
        final var store = activated.candidate().store();
        final var controls = history.controls();
        final var semantic = CheckpointInputs.SEMANTIC;
        final var profiles = new HeldProfiles(check.held.spec);
        final RetryPolicyCatalog retries = history.retries();
        final var collected = TargetCheckpointSemanticSnapshot.collect(
                dependencies,
                List.of(),
                profiles,
                retries,
                ref -> {
                    throw new AssertionError("no Trust Set in this Schedule");
                },
                importBudget(),
                semantic,
                check::requireLocalCurrent);
        assertEquals(
                "migration checkpoint requires original Source A/settlement Control images",
                assertThrows(IllegalStateException.class, () -> collected.validateAgainst(dependencies, semantic))
                        .getMessage());
        assertEquals(
                "Target control closure requires finite bytes and every first result",
                assertThrows(
                                IllegalArgumentException.class,
                                () -> collected.withControlInputs(
                                        dependencies,
                                        List.of(),
                                        importBudget(),
                                        semantic,
                                        controls,
                                        check::requireLocalCurrent))
                        .getMessage());
        final var snapshot = collected.withControlInputs(
                dependencies, history.images(), importBudget(), semantic, controls, check::requireLocalCurrent);
        assertEquals(2, snapshot.schemaVersion());
        final var plan = check.plan;
        final var cut = dependencies.root().aggregate().mutation();
        final var token = Bytes.sha256(
                Bytes.utf8("nereus-delay-migration-formal-checkpoint\0"), plan.migrationId(), cut.canonicalBytes());
        final long now = System.currentTimeMillis();
        final var owner = new OwnerIdentity(history.keys().deployment, bytes(16, 81), 1, bytes(32, 82));
        final var pending = new CheckpointUploadIntent(
                new ShardSubject(store.shardId()),
                plan.newLineage(),
                Arrays.copyOf(token, 16),
                owner,
                plan.newStore(),
                token,
                parent == null ? 1 : 2,
                parent == null ? null : parent.pending().checkpointId(),
                parent == null ? null : parent.manifestDigest(),
                LocalCompanionObjects.PROFILE,
                new TrustedUtcIntervalEvidence(
                        now,
                        now,
                        TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                        Bytes.utf8("fixture-clock"),
                        1,
                        2,
                        2,
                        bytes(32, 83),
                        0,
                        null),
                now + 60_000,
                CheckpointUploadState.PENDING_UPLOAD,
                1,
                null,
                null);
        final var physical = finiteLimits();
        final var quota = PreparedImport.QUOTA;
        final var ledger = PreparedImport.LEDGER;
        activated.requireCurrent();
        store.recordOpenedOwnerEpoch(owner.ownerEpoch());
        final var image = store.createTargetSemanticCheckpointCandidate(
                check.image.resolveSibling(parent == null ? "formal-a" : "formal-child"),
                pending.checkpointId(),
                plan.newLineage(),
                physical,
                quota,
                ledger,
                snapshot,
                semantic);
        final var files = new ArrayList<CheckpointManifest.FileEntry>();
        for (var file : CheckpointFileInventory.collect(image, physical)) {
            files.add(new CheckpointManifest.FileEntry(
                    file.name(),
                    file.length(),
                    file.checksum(),
                    Bytes.utf8("fixture/" + Bytes.hex(pending.checkpointId()) + "/" + file.name()),
                    file.checksum(),
                    null));
        }
        final var inputs = new CheckpointInputs(history, store.metadata(), pending, cut, snapshot.snapshotDigest());
        final var authority = inputs.authority();
        final var authenticated =
                TargetCheckpointRootVerifier.authenticateCandidate(new TargetCheckpointRootVerifier.CandidateImage(
                        image,
                        pending,
                        parent == null ? 0 : 1,
                        files,
                        physical,
                        quota,
                        ledger,
                        semantic,
                        authority,
                        activated::requireCurrent));
        assertEquals(cut.source(), authenticated.manifest().appliedShardLogPosition());
        assertEquals(cut.sequence(), authenticated.manifest().shardMutationSequence());
        final var published = new PublishedMigration(
                inputs,
                authenticated.manifest().manifestSha256(),
                image.resolveSibling("published"),
                parent == null ? "migration-adoption/" + UUID.randomUUID() : parent.namespace(),
                serviceKind == Service.PULSAR ? MigrationOxiaAdoption.pulsarRoute(plan) : null);
        if (parent != null) {
            TargetCheckpointCandidateTestBridge.withManagedClient(resources, activated::requireCurrent, session -> {
                final var catalog = new OxiaSyncCheckpointPublicationBackend(session, published.namespace(), physical);
                final var receipt = new com.nereusstream.delay.ownership.OxiaSyncWorkerAssignmentBackend(
                                session, published.namespace())
                        .current(store.shardId())
                        .orElseThrow()
                        .migration();
                receipt.requireApplied(activated);
                catalog.requireMigration(
                        receipt, catalog.manifest(pending.parentCheckpointId()).orElseThrow());
                assertArrayEquals(receipt.manifestDigest(), pending.parentManifestSha256());
                assertEquals(pending, catalog.create(pending, activated::requireCurrent));
                final var result = new CheckpointPublicationCoordinator(resources, catalog, physical, catalog)
                        .publishTarget(
                                pending,
                                authenticated,
                                2,
                                now,
                                new FilesystemCheckpointUploadAdapter(published.objectRoot(), "fixture", physical));
                assertEquals(3, result.catalogPublication().catalogGeneration());
                assertArrayEquals(
                        published.manifestDigest(),
                        catalog.checkpointHead().latest().manifestSha256());
                return null;
            });
        } else if (serviceKind.usesOxia()) {
            MigrationOxiaAdoption.verify(
                    resources,
                    activated,
                    pending,
                    authenticated,
                    physical,
                    published.objectRoot(),
                    (copy, manifest) -> TargetCheckpointRootVerifier.authenticateImage(
                            copy, manifest, physical, quota, ledger, semantic, authority, activated::requireCurrent),
                    published.namespace(),
                    published.pulsarRoute());
        }
        if (check.retained == null) {
            check.requireSchedule(store);
        } else if (history.settlement() == null) {
            check.requireRetained(store);
        } else {
            assertEquals(history.settlement().settled(), dependencies.migrationGuard(check.retained.messageId()));
        }
        check.requireImage(check.candidate);
        return published;
    }

    /** Independently held material only. The original Store, Activated and candidate callbacks have ended. */
    private record CheckpointInputs(
            OriginalMigration history,
            StoreMetadata originalStore,
            CheckpointUploadIntent pending,
            TargetQuotaMutation cut,
            byte[] snapshotDigest) {
        private static final TargetCheckpointSemanticSnapshot.Limits SEMANTIC =
                new TargetCheckpointSemanticSnapshot.Limits(128, 1 << 20, 1 << 20);

        private TargetCheckpointRootVerifier.ImageAuthority authority() {
            final var check = history.check();
            final var plan = check.plan;
            final var profiles = new HeldProfiles(check.held.spec);
            final var retries = history.retries();
            final var controls = history.controls();
            return TargetCheckpointRootVerifier.withOriginalControlAuthority(
                    (manifest, proof, actual) -> {
                        final var d = proof.dependencies();
                        actual.requireCut(originalStore, cut.source(), cut.sequence(), plan.newLineage());
                        assertArrayEquals(pending.checkpointId(), manifest.checkpointId());
                        assertArrayEquals(snapshotDigest, actual.snapshotDigest());
                        assertTrue(actual.trustSets().isEmpty());
                        assertTrue(actual.admissions().isEmpty());
                        assertTrue(actual.outcomes().isEmpty());
                        assertEquals(
                                check.retained == null ? 3 : 0,
                                actual.profiles().size());
                        actual.authenticateProfiles(
                                d,
                                SEMANTIC,
                                importBudget(),
                                (ref, source) -> {
                                    assertEquals(check.held.pending.cut(), source);
                                    return profiles.resolve(ref);
                                },
                                check::requireLocalCurrent);
                        final var original =
                                d.resolveRetryPolicies(retries, importBudget(), check::requireLocalCurrent);
                        if (check.retained == null) {
                            assertEquals(1, original.size());
                            assertArrayEquals(
                                    original.getFirst().canonicalBytes(),
                                    actual.retryPolicies().getFirst().canonicalBytes());
                        } else {
                            assertTrue(original.isEmpty());
                            assertTrue(actual.retryPolicies().isEmpty());
                        }
                    },
                    controls,
                    LegacyCheckpointImageInspectorTest::importBudget,
                    SEMANTIC,
                    check::requireLocalCurrent);
        }
    }

    private record PublishedMigration(
            CheckpointInputs inputs,
            byte[] manifestDigest,
            Path objectRoot,
            String namespace,
            RouteSnapshot pulsarRoute) {
        CheckpointUploadIntent pending() {
            return inputs.pending();
        }

        void restore(ShardStoreConfig config, SharedRocksDbResources resources, TargetMigrationImporter.Limits limits)
                throws Exception {
            final var history = inputs.history();
            final var originalStore = inputs.originalStore();
            final var check = history.check();
            final var opens = new AtomicInteger();
            MigrationOxiaAdoption.restore(
                    resources,
                    namespace,
                    check.plan,
                    finiteLimits(),
                    objectRoot,
                    pending(),
                    (path, manifest) -> TargetCheckpointRootVerifier.authenticateImage(
                            path,
                            manifest,
                            finiteLimits(),
                            PreparedImport.QUOTA,
                            PreparedImport.LEDGER,
                            CheckpointInputs.SEMANTIC,
                            inputs.authority(),
                            history::requireCurrent),
                    (store, publication) -> {
                        final var actual = TargetMigrationStore.readNative(store, importBudget());
                        assertEquals(history.originalRoot(), actual);
                        assertEquals(
                                check.intent,
                                TargetMigrationStore.readAttemptNative(store, check.plan, importBudget()));
                        assertArrayEquals(
                                originalStore.dbIdentity(), store.metadata().dbIdentity());
                        assertFalse(Arrays.equals(
                                originalStore.storeIncarnation(),
                                store.metadata().storeIncarnation()));
                        assertEquals(inputs.cut().source(), store.appliedShardLogPosition());
                        assertEquals(inputs.cut().sequence(), store.shardMutationSequence());
                        assertArrayEquals(
                                manifestDigest,
                                store.recoveryMetadata().lineageBase().manifestSha256());
                        if (history.settlement() == null) {
                            check.requireSchedule(store);
                        } else {
                            requireInstalledSettlement(store, history);
                        }
                        assertThrows(
                                IllegalArgumentException.class,
                                () -> publication.requireMigration(store.metadata(), actual));
                        store.requireMigrationAdoption(publication, actual);
                        if (opens.incrementAndGet() == 2 && pending().parentCheckpointId() == null) {
                            recoverBindingAndShadow(store, actual, config, resources, limits);
                        }
                    },
                    pulsarRoute,
                    history.settlement() == null ? null : history.settlement().proof());
            assertEquals(2, opens.get());
        }

        private static void requireInstalledSettlement(ShardStore store, OriginalMigration history) {
            final long sequence = store.latestSequenceNumber();
            final var original = history.check();
            final var plan = original.plan;
            store.requireMigrationIdentity(plan);
            final var check = new PreparedImport(
                    plan,
                    original.sealed,
                    original.held,
                    original.target,
                    original.image,
                    store.metadata().storeIncarnation());
            final var installed = TargetStoreBootstrap.reopenForArchiveRecovery(
                    store,
                    plan.scope(),
                    new TargetStoreBackend.WriteLimits(128, 1 << 20),
                    importBudget(),
                    check::guard,
                    PreparedImport.LEDGER);
            final var d = installed.dependencies();
            final var exact = history.settlement();
            final var id = check.retained.messageId();
            assertEquals(history.originalRoot(), d.migrationRoot());
            assertEquals(original.intent, d.migrationAttempt());
            assertEquals(List.of(history.prefix()), d.migrationPrefixes());
            assertEquals(List.of(exact.settled()), d.migrationGuards());
            assertEquals(
                    check.retained.retainedLegacyCharge(), d.migrationGuard(id).retainedLegacyCharge());
            assertArrayEquals(
                    exact.aggregate().canonicalBytes(), d.root().aggregate().canonicalBytes());
            assertTrue(d.migrationOrigins().isEmpty());
            assertTrue(d.messageStates().isEmpty());
            assertTrue(d.admissions().isEmpty());
            assertTrue(d.payloadOwners().isEmpty());
            assertNull(store.get(
                    ColumnFamily.META,
                    TargetKeyCodec.state(check.target.identity().target())));
            assertEquals(4, d.resultRecords().size());
            final var activation = history.originalRoot().activatedAt();
            final var settled = history.prepared(exact.stamp().source());
            final var denial = assertThrows(IllegalStateException.class, () -> installed
                    .backend()
                    .guardedRead(
                            importBudget(),
                            reader -> {
                                TargetMigrationStore.requireApplied(
                                        reader,
                                        List.of(),
                                        history.originalRoot().owner(),
                                        original.exact.mutation(),
                                        activation,
                                        reader.aggregate().mutation());
                                TargetMigrationStore.requireApplied(
                                        reader,
                                        List.of(),
                                        exact.settled().owner(),
                                        settled.mutation(),
                                        exact.stamp(),
                                        reader.aggregate().mutation());
                                TargetMigrationStore.requireSendAllowed(
                                        reader, id, check.retained.originalGeneration());
                                return true;
                            },
                            check::guard));
            assertEquals("original legacy custody/terminal generation prohibits Target send", denial.getMessage());
            assertEquals(sequence, store.latestSequenceNumber());
        }

        private void recoverBindingAndShadow(
                ShardStore store,
                TargetMigrationRoot root,
                ShardStoreConfig config,
                SharedRocksDbResources resources,
                TargetMigrationImporter.Limits limits) {
            final long sequence = store.latestSequenceNumber();
            final var history = inputs.history();
            final var original = history.check();
            final var plan = root.plan();
            assertNull(TargetMigrationArchiveStore.peekTakeover(store, plan, importBudget()));
            final var held = original.held;
            final var pending = held.pending;
            final var keys = history.keys();
            final var materials = history.payloadMaterials();
            final var bounds = materials.limits();
            final var check = new PreparedImport(
                    plan,
                    original.sealed,
                    held,
                    original.target,
                    original.image,
                    store.metadata().storeIncarnation());
            final var importer = TargetMigrationImporter.resume(store, plan, limits, check, importBudget());
            final var projected = LegacyMigrationBundle.project(check.sealed, held, plan, bounds);
            final var inputs = LegacyMigrationBundle.baselineInputs(projected, check.sealed, importer.root(), held);
            for (var row : TargetMigrationImporter.importedRows(
                    plan, importer.root(), inputs, limits, held.retainedBytes() - projected.retainedBytes())) {
                check.requireRow(plan, row);
            }
            check.candidate = check.candidateReference(check.inventory());
            check.intent = TargetMigrationStore.readAttemptNative(store, plan, importBudget());
            check.recoveredRoot = root;
            check.recoveredPrefix = history.prefix();
            final var candidate = importer.resumeSealed(check.intent.candidate(), importBudget());
            check.exact = TargetMigrationControlMutationFactory.Prepared.restore(
                    check.intent.control(), check.intent.input());
            final var at = root.activatedAt().source();
            final var activated = TargetMigrationStore.resumeActivated(
                    candidate,
                    check.exact.control(),
                    check.exact.mutation(),
                    at,
                    keys.authority(check, at, keys.management.getPublic()),
                    importBudget());
            final var dependencies =
                    requireActivatedLedger(activated, check, history.prefix(), bounds, materials.objects());
            final var binding = dependencies.requireBinding(dependencies
                    .messageState(pending.command().delayMessageId())
                    .locator());
            assertTrue(binding.imported());
            final var backend = activated.backend();
            final var read = backend.prepareRead(importBudget(), reader -> {
                TargetMembershipStoreAuthority.requireImportedBinding(reader, plan.scope(), plan.newLineage(), binding);
                return Boolean.TRUE;
            });
            assertTrue(backend.completeRead(read, check::guard));
            try (var copy = ShardStore.openLegacyCheckpointReplayCopy(
                    config,
                    store.shardId(),
                    resources,
                    pending.image(),
                    pending.view().manifest(),
                    finiteLimits())) {
                final var old = new DelayShard(copy.store(), DelayShardConfig.defaults());
                final var fence = (SourceReplayMutation) held.prefixEntry;
                assertEquals(
                        StableCode.OK,
                        old.applySystemMutation(fence.mutation(), fence.position(), keys.fence.getPublic())
                                .stableCode());
                assertTrue(importer.replayPersistedPrefix(candidate, fence, copy.store(), importBudget()));
                synchronizeShadow(
                        activated,
                        check,
                        store,
                        old,
                        copy,
                        new SourceReplayMutation(check.exact.mutation(), at, null, null),
                        fence.position());
            }
            assertEquals(sequence, store.latestSequenceNumber());
        }
    }

    private static void synchronizeShadow(
            TargetMigrationStore.Activated activated,
            PreparedImport check,
            ShardStore store,
            DelayShard old,
            ShardStore.LegacyCheckpointReplayCopy copy,
            SourceReplayMutation delivered,
            SourcePosition at) {
        final var root = activated.migration();
        final var plan = root.plan();
        final var actualA = delivered.position();
        final var proof = TargetMigrationTargetApplied.read(
                copy, store, plan, delivered, importBudget(), check::requireLocalCurrent);
        assertArrayEquals(
                activated.result().encode(),
                proof.outcome().systemMutationResult().encode());
        old.applyMigrationTargetPosition(proof);
        assertEquals(actualA, copy.store().appliedShardLogPosition());
        assertEquals(actualA, store.appliedShardLogPosition());
        assertEquals(store.shardMutationSequence(), copy.store().shardMutationSequence());
        assertTrue(copy.store()
                .controlSnapshot()
                .protocolTuples()
                .contains(ProtocolTuple.targetMigrationShadowProgress()));
        final var progress = TargetMigrationShadowProgress.decode(TargetValueEnvelope.decode(
                        copy.store().get(ColumnFamily.META, TargetMigrationShadowProgress.keyFor(store.shardId())),
                        TargetMigrationShadowProgress.VALUE_TYPE)
                .payload());
        assertEquals(proof.progress(), progress);
        assertArrayEquals(root.digest(), progress.targetRootDigest());
        if (check.recoveredRoot != null) {
            assertArrayEquals(check.recoveredFirst.digest(), progress.targetFirstDigest());
            assertArrayEquals(check.recoveredPosition.digest(), progress.targetPositionDigest());
        }
        assertEquals(at, progress.prior());
        assertEquals(root.activatedAt(), progress.appliedAt());
        final long oldSequence = copy.store().latestSequenceNumber();
        final long newSequence = store.latestSequenceNumber();
        final var replayed =
                TargetMigrationStore.applyActivationDuplicate(activated, delivered, importBudget(), check.commits());
        assertArrayEquals(activated.result().encode(), replayed.encode());
        old.applyMigrationTargetPosition(TargetMigrationTargetApplied.read(
                copy, store, plan, delivered, importBudget(), check::requireLocalCurrent));
        assertEquals(newSequence, store.latestSequenceNumber());
        assertEquals(oldSequence, copy.store().latestSequenceNumber());
        if (check.retained != null) {
            check.requireRetained(store);
        } else if (check.held.pending.reservedAtC() && check.held.prefixEntry instanceof SourceReplayMutation) {
            check.requireReserved(store);
        } else {
            check.requireSchedule(store);
        }
    }

    private static TargetCheckpointDependencies requireActivatedLedger(
            TargetMigrationStore.Activated activated,
            PreparedImport check,
            TargetMigrationPrefixRecord prefix,
            LegacyMigrationBundle.Limits bounds,
            LegacyMigrationBundle.ImmutableObjects objects) {
        final var root = activated.migration();
        final var backend = activated.backend();
        final var read = backend.prepareRead(importBudget(), reader -> reader.auditLedger(PreparedImport.LEDGER));
        final var dependencies = backend.completeRead(read, check::guard);
        assertEquals(root, dependencies.migrationRoot());
        assertEquals(check.intent, dependencies.migrationAttempt());
        assertEquals(List.of(prefix), dependencies.migrationPrefixes());
        assertEquals(2, dependencies.resultRecords().size());
        assertEquals(check.origins.size(), dependencies.migrationOrigins().size());
        for (var origin : dependencies.migrationOrigins()) {
            assertEquals(check.origins.get(Bytes.hex(origin.key())), origin);
        }
        final var materials = new TargetMigrationPayloadMaterials(check.sealed.material(), check.held, bounds, objects);
        materials.requireComplete(dependencies);
        if (check.retained != null) {
            check.requireRetained(dependencies);
            return dependencies;
        }
        final boolean prefixCommit =
                check.held.pending.reservedAtC() && prefix.recordKind() == ProtocolTuple.CLIENT_COMMAND;
        final boolean reserved = check.held.pending.reservedAtC() && !prefixCommit;
        assertEquals(
                prefixCommit ? check.committedUsage : check.targetUsage,
                dependencies.quotaCounters().stream()
                        .filter(counter -> counter.identity().equals(check.target.identity()))
                        .findFirst()
                        .orElseThrow()
                        .usage());
        final var state = dependencies.messageState(check.held.pending.command().delayMessageId());
        if (reserved) {
            assertNull(state);
        }
        final var binding = dependencies.requireBinding(reserved ? check.reservationAtC.locator() : state.locator());
        final var large = check.held.pending.large();
        final var reservation = large == null ? null : dependencies.reservationProjection(check.reservationAtC.key());
        if (large != null) {
            reservation.requireBinding(binding);
            reservation.requireOwner(dependencies.payloadOwner(large.prepare().delayMessageId()));
            assertEquals(
                    reserved ? PayloadReservationStatus.RESERVED : PayloadReservationStatus.COMMITTED,
                    reservation.status());
            assertEquals(
                    check.reservationAtC.status(), reservation.migrationOrigin().originalStatus());
            assertEquals(check.reservationAtC.migrationOrigin(), reservation.migrationOrigin());
            assertEquals(check.reservationAtC.prepareAnchor(), reservation.prepareAnchor());
            assertEquals(
                    prefixCommit ? prefix.at() : TargetMigrationRoot.baselineFor(check.plan), reservation.mutation());
            assertEquals(reserved ? null : large.committedPayload(), reservation.committedPayload());
            assertEquals(large.receipt().appliedSourcePosition(), binding.bindingSource());
        }
        final var history = materials.collect(dependencies, binding, reservation);
        assertEquals(
                large == null ? 4 : check.held.pending.reservedAtC() ? 6 : 9,
                history.evidence().size());
        if (check.held.pending.committedAtC()) {
            check.requireOriginalCommand(
                    history,
                    large.prepare(),
                    binding.bindingSource(),
                    TargetMigrationPayloadHistory.Kind.PREPARE_SOURCE,
                    TargetMigrationPayloadHistory.Kind.PREPARE_FIRST,
                    TargetMigrationPayloadHistory.Kind.PREPARE_RESULT);
            check.requireOriginalCommand(
                    history,
                    large.commit(),
                    check.held.pending.cut(),
                    TargetMigrationPayloadHistory.Kind.COMMIT_SOURCE,
                    TargetMigrationPayloadHistory.Kind.COMMIT_FIRST,
                    TargetMigrationPayloadHistory.Kind.COMMIT_RESULT);
            final var prepareOnly = new TargetMigrationPayloadHistory(
                    history.rootDigest(),
                    history.bindingOrigin(),
                    history.evidence().subList(0, 6));
            final var incomplete = TargetMigrationPayloadHistory.decode(prepareOnly.canonicalBytes());
            assertEquals(
                    "complete migration payload material changed exact immutable bytes",
                    assertThrows(
                                    IllegalStateException.class,
                                    () -> materials.requireActual(dependencies, binding, reservation, incomplete))
                            .getMessage());
        }
        if (large != null) {
            assertArrayEquals(
                    large.receipt().frame(),
                    TargetMigrationPayloadHistory.external(history.get(TargetMigrationPayloadHistory.Kind.RECEIPT))
                            .originalBytes());
        }
        assertArrayEquals(
                CommandCodec.encodeFrame(check.held.pending.command()),
                TargetMigrationPayloadHistory.external(history.get(
                                large == null
                                        ? TargetMigrationPayloadHistory.Kind.SCHEDULE_SOURCE
                                        : TargetMigrationPayloadHistory.Kind.PREPARE_SOURCE))
                        .originalBytes());
        materials.requireActual(
                dependencies, binding, reservation, TargetMigrationPayloadHistory.decode(history.canonicalBytes()));
        return dependencies;
    }

    private static BoundedReadBudget importBudget() {
        return new BoundedReadBudget(8192, 16 << 20, 60_000_000_000L, System::nanoTime);
    }

    /** One paid Schedule and one specific locally registered A2. No deployment authority. */
    private static final class PreparedImport
            implements TargetMigrationImporter.Held, TargetMigrationImporter.CandidateSealer {
        private static final TargetCheckpointRootVerifier.QuotaAuditLimits QUOTA =
                new TargetCheckpointRootVerifier.QuotaAuditLimits(1024, 1 << 20);
        private static final TargetCheckpointRootVerifier.LedgerAuditLimits LEDGER =
                new TargetCheckpointRootVerifier.LedgerAuditLimits(1024, 1 << 20, 8192, 16 << 20);
        private final TargetMigrationPlan plan;
        private final LegacyMigrationBundle.Sealed sealed;
        private final ScheduleHold held;
        private final TargetQuotaIncarnation target;
        private final Path image;
        private final byte[] expectedStore;
        private final TargetMigrationCustodyGuard retained;
        private final Map<String, TargetMigrationOrigin> origins = new java.util.HashMap<>();
        private TargetQuotaUsage targetUsage = TargetQuotaUsage.empty();
        private TargetQuotaUsage committedUsage;
        private TargetReservationRecord reservationAtC;
        private TargetQuotaPayloadOwner ownerAtC;
        private TargetQueueState queueAtC;
        private TargetMigrationObjectReference candidate;
        private TargetMigrationImporter.ImportSummary expected;
        private TargetMigrationImporter.ImportSummary settledCharges;
        private TargetMigrationControlMutationFactory.Prepared exact;
        private TargetMigrationActivationAttempt intent;
        private TargetMigrationRoot recoveredRoot;
        private TargetMigrationPrefixRecord recoveredPrefix;
        private TargetResultRecord recoveredFirst;
        private TargetResultRecord recoveredPosition;

        private TargetQuotaUsage attemptCharge() {
            return resources(stateCharge(intent.key(), intent.canonicalBytes()));
        }

        private TargetStoreBackend.CommitAuthority commits() {
            return (metadata, scope, mutation) -> {
                assertEquals(scope, mutation.quota().shardScope());
                return guard(metadata, scope);
            };
        }

        private TargetStoreBackend.CommitGuard guard(StoreMetadata metadata, TargetQuotaScope scope) {
            assertEquals(plan.scope(), scope);
            assertArrayEquals(plan.newDbIdentity(), metadata.dbIdentity());
            assertArrayEquals(expectedStore, metadata.storeIncarnation());
            return new TargetStoreBackend.CommitGuard() {
                private boolean closed;

                public void requireCurrent() {
                    assertFalse(closed);
                    requireLocalCurrent();
                }

                public void close() {
                    closed = true;
                }
            };
        }

        PreparedImport(
                TargetMigrationPlan plan,
                LegacyMigrationBundle.Sealed sealed,
                ScheduleHold held,
                TargetQuotaIncarnation target,
                Path image) {
            this(plan, sealed, held, target, image, plan.newStore());
        }

        PreparedImport(
                TargetMigrationPlan plan,
                LegacyMigrationBundle.Sealed sealed,
                ScheduleHold held,
                TargetQuotaIncarnation target,
                Path image,
                byte[] expectedStore) {
            this.expectedStore = expectedStore;
            this.plan = plan;
            this.sealed = sealed;
            this.held = held;
            this.target = target;
            this.image = image;
            retained = held.pending.retainedAtC() ? expectedGuard() : null;
        }

        private TargetQuotaIncarnation originalRoot() {
            return TargetQuotaIncarnation.allocate(
                    plan.scope(),
                    target.accounting(),
                    plan.newLineage(),
                    TargetMigrationRoot.baselineFor(plan),
                    (prior, next) -> requireLocalCurrent());
        }

        private TargetMigrationCustodyGuard expectedGuard() {
            final var id = held.pending.command().delayMessageId();
            final var message = row(held.pending.view(), KeyCodec.idMessage(id), ColumnFamily.ID);
            final var entity = sealed.material().entities().stream()
                    .filter(e -> e.originalOrdinal() == message.ordinal())
                    .findFirst()
                    .orElseThrow();
            assertEquals(
                    held.pending.publishing() == null ? MessageStatus.CANCELED : MessageStatus.PUBLISHING,
                    entity.status());
            assertEquals(0, entity.generation());
            return TargetMigrationCustodyGuard.held(
                    plan.migrationId(),
                    plan.digest(),
                    id,
                    0,
                    reference(sealed.originalRow(message.ordinal())),
                    Bytes.sha256(
                            sealed.custody().manifest().canonicalBytes(),
                            entity.canonicalBytes(),
                            message.canonicalBytes()),
                    originalRoot(),
                    held.originalLaneCharge());
        }

        @Override
        public void requireExternalCurrent(TargetMigrationPlan exact, StoreMetadata metadata) {
            requireLocalCurrent();
            assertEquals(plan, exact);
            assertArrayEquals(expectedStore, metadata.storeIncarnation());
            assertArrayEquals(plan.newDbIdentity(), metadata.dbIdentity());
            plan.oldManifest().requireContent(held.pending.view().manifest().canonicalJsonBytes());
        }

        @Override
        public void requireLocalCurrent() {
            held.requireCurrent();
        }

        @Override
        public void requireRow(TargetMigrationPlan exact, TargetMigrationImporter.ImportedRow imported) {
            assertEquals(plan, exact);
            final var id = held.pending.command().delayMessageId();
            final var value = TargetValueEnvelope.decodeAny(imported.value());
            final var view = held.pending.view();
            final var large = held.pending.large();
            final var old =
                    switch (value.valueType()) {
                        case TargetMessageRecord.VALUE_TYPE,
                                TargetTimelineWorkRef.VALUE_TYPE,
                                TargetExpiryRef.VALUE_TYPE -> row(view, KeyCodec.idMessage(id), ColumnFamily.ID);
                        case TargetOrderState.VALUE_TYPE ->
                            row(view, KeyCodec.metaLane(held.pending.mapping().lane()), ColumnFamily.META);
                        case TargetReservationRecord.VALUE_TYPE ->
                            row(view, KeyCodec.idReservation(large.receipt().reservationId()), ColumnFamily.ID);
                        case TargetQuotaPayloadOwner.VALUE_TYPE ->
                            row(
                                    view,
                                    !held.pending.reservedAtC()
                                            ? KeyCodec.idMessage(id)
                                            : KeyCodec.idReservation(
                                                    large.receipt().reservationId()),
                                    ColumnFamily.ID);
                        case TargetScheduleBinding.VALUE_TYPE ->
                            row(view, KeyCodec.idScheduleBinding(id), ColumnFamily.ID);
                        default -> row(view, KeyCodec.metaFixed(2), ColumnFamily.META);
                    };
            final var origin = imported.origin();
            assertEquals(reference(sealed.originalRow(old.ordinal())), origin.oldRecord());
            assertEquals(old.family(), origin.oldFamily());
            assertArrayEquals(Bytes.sha256(old.key()), origin.oldKeyDigest());
            assertArrayEquals(Bytes.sha256(old.value()), origin.oldValueDigest());
            assertArrayEquals(target.canonicalBytes(), origin.owner().canonicalBytes());
            if (value.valueType() == TargetReservationRecord.VALUE_TYPE) {
                final var reservation = TargetReservationRecord.decode(value.payload());
                if (reservationAtC == null) {
                    reservationAtC = reservation;
                }
                assertArrayEquals(reservationAtC.canonicalBytes(), reservation.canonicalBytes());
            } else if (large != null && value.valueType() == TargetQuotaPayloadOwner.VALUE_TYPE) {
                ownerAtC = TargetQuotaPayloadOwner.decode(value.payload());
            } else if (large != null && value.valueType() == TargetQueueState.VALUE_TYPE) {
                queueAtC = TargetQueueState.decode(value.payload());
                if (held.pending.reservedAtC()) {
                    assertNull(queueAtC.domains().getFirst().ordinaryHead());
                }
            }
            if (value.valueType() == TargetMessageRecord.VALUE_TYPE
                    || value.valueType() == TargetReservationRecord.VALUE_TYPE
                            && Arrays.equals(imported.key(), reservationAtC.key())) {
                final var aggregate = row(view, KeyCodec.metaQuota(2), ColumnFamily.META);
                final var oldUsage = CapacityVector.decode(
                        ValueEnvelope.decode(aggregate.value(), 7).payload());
                assertEquals(1, oldUsage.amount(CapacityDimension.LANE_COUNT));
                requirePayloadCharge(oldUsage, held.pending.reservedAtC());
                // Two Native66 references can name the same original payer. Neither is another debit.
                assertEquals(oldUsage, origin.retainedLegacyCharge());
            } else {
                assertTrue(origin.retainedLegacyCharge().isZero());
            }
            final var charge = stateCharge(imported.key(), value.payload());
            final var usage =
                    switch (value.valueType()) {
                        case TargetQuotaIncarnation.VALUE_TYPE -> target.ownContribution();
                        case TargetQueueState.VALUE_TYPE -> new TargetQuotaUsage(charge, 1, 1, 0, 0);
                        case TargetOrderState.VALUE_TYPE -> new TargetQuotaUsage(charge, 0, 0, 1, 0);
                        case TargetQuotaPayloadOwner.VALUE_TYPE ->
                            resources(charge.add(
                                    !held.pending.reservedAtC()
                                            ? TargetQuotaAccounting.activePayload(7)
                                            : TargetQuotaAccounting.reservedPayload(
                                                    large.receipt().expectedLength())));
                        default -> resources(charge);
                    };
            assertEquals(usage, origin.contribution());
            assertNull(origins.putIfAbsent(Bytes.hex(origin.key()), origin));
            targetUsage = targetUsage.add(usage).add(resources(stateCharge(origin.key(), origin.canonicalBytes())));
        }

        private void requirePayloadCharge(CapacityVector usage, boolean reserved) {
            final long length = held.pending.large() == null
                    ? 7
                    : held.pending.large().receipt().expectedLength();
            assertEquals(reserved ? 1 : 0, usage.amount(CapacityDimension.RESERVATION_MESSAGES));
            assertEquals(reserved ? length : 0, usage.amount(CapacityDimension.RESERVATION_PAYLOAD_BYTES));
            assertEquals(reserved ? 0 : 1, usage.amount(CapacityDimension.ACTIVE_MESSAGES));
            assertEquals(reserved ? 0 : length, usage.amount(CapacityDimension.PENDING_PAYLOAD_BYTES));
        }

        private CapacityVector stateCharge(byte[] key, byte[] payload) {
            return target.accounting()
                    .recordCharge(TargetQuotaAccounting.RecordClass.STATE, key.length, payload.length);
        }

        private static TargetQuotaUsage resources(CapacityVector charge) {
            return new TargetQuotaUsage(charge, 0, 0, 0, 0);
        }

        // Freeze independently audited live charges before closing. Keep the original C proof for requireImage.
        private void captureSettledCharges(TargetCheckpointDependencies live) {
            assertEquals(recoveredRoot, live.migrationRoot());
            assertEquals(intent, live.migrationAttempt());
            assertEquals(List.of(recoveredPrefix), live.migrationPrefixes());
            assertEquals(origins.size(), live.migrationOrigins().size());
            assertTrue(live.migrationGuards().isEmpty());
            final var shard = live.root().root();
            final var charges = new java.util.HashMap<TargetQuotaIdentity, TargetQuotaUsage>();
            live.quotaCounters().forEach(counter -> charges.put(counter.identity(), counter.usage()));
            assertEquals(expected.actualCharges().keySet(), charges.keySet());
            final long business = live.ownerRecordCount(shard.identity()) + live.ownerRecordCount(target.identity());
            // This Store has exactly one activated root, original attempt and old-domain prefix.
            final long projected =
                    business - 3 - origins.size() - live.resultRecords().size();
            settledCharges = new TargetMigrationImporter.ImportSummary(
                    projected,
                    origins.size(),
                    0,
                    charges,
                    live.root().aggregate().usage());
        }

        @Override
        public void requireComplete(TargetMigrationPlan exact, TargetMigrationImporter.ImportSummary summary) {
            assertEquals(plan, exact);
            if (settledCharges != null) {
                assertEquals(settledCharges, summary);
                return;
            }
            final var root = originalRoot();
            final var marker = TargetMigrationRoot.prepared(plan, root);
            final var book = new TargetQuotaBookkeeping(
                    root.identity(),
                    root.tenantScope(),
                    root.accounting(),
                    retained == null
                            ? new TargetQuotaBookkeeping.Inventory(4, 1, 0)
                            : new TargetQuotaBookkeeping.Inventory(2, 0, 0),
                    1,
                    TargetMigrationRoot.baselineFor(plan));
            var rootUsage = root.ownContribution()
                    .add(resources(
                            stateCharge(marker.key(), marker.canonicalBytes()).add(book.charge())));
            if (retained != null) {
                assertTrue(origins.isEmpty());
                rootUsage = rootUsage.add(resources(stateCharge(retained.key(), retained.canonicalBytes())));
            } else {
                requirePayloadCharge(targetUsage.resources(), held.pending.reservedAtC());
            }
            if (retained == null && held.pending.committedAtC()) {
                final var payer = held.originalLaneCharge();
                assertEquals(
                        List.of(payer),
                        origins.values().stream()
                                .map(TargetMigrationOrigin::retainedLegacyCharge)
                                .filter(charge -> !charge.isZero())
                                .distinct()
                                .toList());
            }
            // The sealed image remains at C. The reopened live Store also pays for its later durable records.
            expected = summaryAt(root, rootUsage, false);
            var live = intent == null ? rootUsage : rootUsage.add(attemptCharge());
            if (recoveredRoot != null) {
                final var stamp = recoveredRoot.activatedAt();
                final var outcome = SystemMutationResult.from(
                        intent.input(),
                        ApplyStatus.APPLIED,
                        StableCode.OK,
                        stamp.source().canonicalBytes());
                recoveredFirst =
                        TargetResultRecord.system(root, outcome, stamp, null, (r, prior) -> r.requireOwner(root));
                recoveredPosition =
                        TargetResultRecord.position(root, recoveredFirst, stamp, (r, prior) -> r.requireFirst(prior));
                live = live.subtract(resources(stateCharge(marker.key(), marker.canonicalBytes())))
                        .add(resources(stateCharge(recoveredRoot.key(), recoveredRoot.canonicalBytes())))
                        .add(resources(stateCharge(recoveredPrefix.key(), recoveredPrefix.canonicalBytes())))
                        .add(resources(recoveredFirst.recordCharge()))
                        .add(resources(recoveredPosition.recordCharge()));
            }
            assertEquals(
                    summaryAt(
                            root,
                            live,
                            recoveredRoot != null
                                    && held.pending.reservedAtC()
                                    && recoveredPrefix.recordKind() == ProtocolTuple.CLIENT_COMMAND),
                    summary);
        }

        private TargetMigrationImporter.ImportSummary summaryAt(
                TargetQuotaIncarnation root, TargetQuotaUsage live, boolean committed) {
            if (retained != null) {
                return new TargetMigrationImporter.ImportSummary(
                        1,
                        0,
                        1,
                        Map.of(root.identity(), live, root.tenantIdentity(), resources(live.resources())),
                        live);
            }
            final var usage = committed ? committedUsage : targetUsage;
            final var charges = Map.of(
                    root.identity(),
                    live,
                    root.tenantIdentity(),
                    resources(live.resources()),
                    target.identity(),
                    usage,
                    target.tenantIdentity(),
                    resources(usage.resources()));
            // Two reservation indexes leave and Message, timeline and expiry enter after Commit.
            return new TargetMigrationImporter.ImportSummary(
                    origins.size() + (committed ? 2L : 1L), origins.size(), 0, charges, live.add(usage));
        }

        @Override
        public TargetMigrationObjectReference seal(
                TargetMigrationPlan exact, ShardStore store, ShardStore.ReadView cut) {
            requireExternalCurrent(exact, store.metadata());
            store.createMigrationPreparedCheckpoint(
                    image, cut, plan, finiteLimits(), QUOTA, LEDGER, held::requireCurrent);
            final var contents = inventory();
            try {
                Files.write(image.resolveSibling("prepared.pb"), contents, StandardOpenOption.CREATE_NEW);
            } catch (IOException error) {
                throw new UncheckedIOException(error);
            }
            candidate = candidateReference(contents);
            return candidate;
        }

        private TargetMigrationObjectReference candidateReference(byte[] contents) {
            final var hash = Bytes.sha256(contents);
            return new TargetMigrationObjectReference(new CheckpointResource(
                    plan.newLineage(),
                    Arrays.copyOf(hash, 16),
                    LocalCompanionObjects.PROFILE,
                    Bytes.utf8("fixture"),
                    Bytes.utf8("prepared.pb"),
                    hash,
                    contents.length,
                    hash));
        }

        private byte[] inventory() {
            return CanonicalProtobuf.message(out -> {
                CanonicalProtobuf.bytes(out, 1, plan.canonicalBytes());
                for (var file : CheckpointFileInventory.collect(image, finiteLimits())) {
                    CanonicalProtobuf.bytes(
                            out,
                            2,
                            Bytes.concat(
                                    Bytes.lp32(Bytes.utf8(file.name())), Bytes.u64be(file.length()), file.checksum()));
                }
            });
        }

        @Override
        public void requireCandidate(
                TargetMigrationPlan exact, TargetMigrationObjectReference actual, ShardStore.ReadView cut) {
            assertEquals(plan, exact);
            requireImage(actual);
        }

        private void requireImage(TargetMigrationObjectReference actual) {
            if (!candidate.equals(actual)) {
                throw new IllegalStateException("wrong prepared image");
            }
            try {
                actual.requireContent(Files.readAllBytes(image.resolveSibling("prepared.pb")));
            } catch (IOException error) {
                throw new UncheckedIOException(error);
            }
            actual.requireContent(inventory());
            final var proof = TargetCheckpointRootVerifier.auditMigrationPreparedImage(
                    image, plan, finiteLimits(), QUOTA, LEDGER);
            final var d = proof.dependencies();
            assertEquals(plan, d.migrationRoot().plan());
            assertFalse(d.migrationRoot().activated());
            assertEquals(plan.baseline().source(), proof.root().source());
            assertEquals(plan.baseline().sequence(), proof.root().mutationSequence());
            assertEquals(expected.primaryTotal(), proof.root().aggregate().usage());
            assertEquals(expected.actualCharges().size(), d.quotaCounters().size());
            d.quotaCounters()
                    .forEach(
                            counter -> assertEquals(expected.actualCharges().get(counter.identity()), counter.usage()));
            assertEquals(origins.size(), d.migrationOrigins().size());
            d.migrationOrigins().forEach(o -> assertEquals(origins.get(Bytes.hex(o.key())), o));
            assertTrue(d.resultRecords().isEmpty());
            if (retained != null) {
                requireRetained(d);
                return;
            }
            assertTrue(d.migrationGuards().isEmpty());
            final var id = held.pending.command().delayMessageId();
            final var message = d.messageState(id);
            final var large = held.pending.large();
            if (large != null) {
                final boolean reserved = held.pending.reservedAtC();
                assertEquals(reserved, message == null);
                final var status = reserved ? PayloadReservationStatus.RESERVED : PayloadReservationStatus.COMMITTED;
                assertEquals(status, reservationAtC.status());
                final var original = reservationAtC.migrationOrigin();
                assertEquals(status, original.originalStatus());
                assertEquals(held.pending.cut(), original.originalMutationSource());
                assertArrayEquals(
                        large.receipt().frame(), original.originalReceipt().frame());
                assertEquals(large.receipt().appliedSourcePosition(), original.receiptAnchorSource());
                assertEquals(large.receipt().stateVersion(), original.receiptAnchorStateVersion());
                assertEquals(held.pending.bindingSource(), original.originalPrepareSource());
                assertArrayEquals(large.receipt().reservationId(), reservationAtC.reservationId());
                assertArrayEquals(ownerAtC.canonicalBytes(), d.payloadOwner(id).canonicalBytes());
                reservationAtC.requireOwner(ownerAtC);
                assertEquals(
                        reserved ? TargetQuotaPayloadOwner.Phase.RESERVED : TargetQuotaPayloadOwner.Phase.ACTIVE,
                        ownerAtC.phase());
                assertEquals(reserved, d.reservationProjection(reservationAtC.targetIndexKey()) != null);
                for (var key : reserved
                        ? List.of(reservationAtC.key(), reservationAtC.lookupKey(), reservationAtC.targetIndexKey())
                        : List.of(reservationAtC.key(), reservationAtC.lookupKey())) {
                    assertArrayEquals(
                            reservationAtC.canonicalBytes(),
                            d.reservationProjection(key).canonicalBytes());
                }
            }
            final var binding = d.requireBinding(large == null ? message.locator() : reservationAtC.locator());
            assertArrayEquals(held.pending.command().canonicalBody(), binding.canonicalBody());
            assertEquals(held.pending.bindingSource(), binding.bindingSource());
            final var originalBinding = row(held.pending.view(), KeyCodec.idScheduleBinding(id), ColumnFamily.ID);
            assertEquals(reference(sealed.originalRow(originalBinding.ordinal())), binding.migrationRecord());
            if (large != null) {
                reservationAtC.requireBinding(binding);
                assertEquals(
                        held.pending.reservedAtC() ? null : large.committedPayload(),
                        d.payloadOwner(id).committedPayload());
                return;
            }
            assertEquals(
                    PayloadReference.fromDescriptor(binding.intent().committedPayload()),
                    d.payloadOwner(id).committedPayload());
            assertEquals(0, d.payloadOwner(id).unresolvedCount());
            assertEquals(
                    TargetQuotaPayloadOwner.SummaryOrigin.IMPORTED,
                    d.payloadOwner(id).summaryOrigin());
            assertEquals(
                    held.pending.command().delayMessageId(),
                    message.runtime().timeline().locator().messageId());
        }

        private void requireRetained(TargetCheckpointDependencies d) {
            assertEquals(List.of(retained), d.migrationGuards());
            assertTrue(d.migrationOrigins().isEmpty());
            assertTrue(d.messageStates().isEmpty());
            assertTrue(d.payloadOwners().isEmpty());
            assertNull(d.incarnation(target.key()));
            assertEquals(2, d.quotaCounters().size());
            assertNull(d.reservationProjection(Bytes.concat(
                    new byte[] {TargetKeyCodec.RESERVATION_TAG, TargetKeyCodec.KEY_FORMAT},
                    retained.messageId().bytes())));
            assertNull(d.reservationProjection(Bytes.concat(
                    new byte[] {TargetKeyCodec.RESERVATION_LOOKUP_TAG, TargetKeyCodec.KEY_FORMAT},
                    held.pending.large().receipt().reservationId())));
            final var actual = d.migrationGuard(retained.messageId());
            assertFalse(actual.settled());
            assertEquals(
                    "original legacy custody/terminal generation prohibits Target send",
                    assertThrows(IllegalStateException.class, () -> actual.requireSendAllowed(retained.messageId(), 0))
                            .getMessage());
        }

        private void requireRetained(ShardStore store) {
            assertArrayEquals(
                    retained.canonicalBytes(),
                    TargetValueEnvelope.decode(
                                    store.get(ColumnFamily.META, retained.key()),
                                    TargetMigrationCustodyGuard.VALUE_TYPE)
                            .payload());
            assertNull(store.get(ColumnFamily.ID, TargetKeyCodec.message(retained.messageId())));
            assertNull(store.get(
                    ColumnFamily.META, TargetKeyCodec.state(target.identity().target())));
        }

        private void requireStore(ShardStore store) {
            assertEquals(plan.baseline().source(), store.appliedShardLogPosition());
            assertEquals(plan.baseline().sequence(), store.shardMutationSequence());
            if (retained != null) {
                requireRetained(store);
            } else if (held.pending.reservedAtC()) {
                requireReserved(store);
            } else {
                requireSchedule(store);
            }
        }

        private void requireReserved(ShardStore store) {
            assertNull(store.get(
                    ColumnFamily.ID,
                    TargetKeyCodec.message(held.pending.command().delayMessageId())));
            for (var key : List.of(reservationAtC.key(), reservationAtC.lookupKey(), reservationAtC.targetIndexKey())) {
                assertArrayEquals(
                        reservationAtC.canonicalBytes(),
                        TargetValueEnvelope.decode(store.get(ColumnFamily.ID, key), TargetReservationRecord.VALUE_TYPE)
                                .payload());
            }
            assertArrayEquals(
                    reservationAtC.canonicalBytes(),
                    TargetValueEnvelope.decode(
                                    store.get(ColumnFamily.TIMELINE, reservationAtC.expiryKey()),
                                    TargetReservationRecord.VALUE_TYPE)
                            .payload());
            assertArrayEquals(
                    ownerAtC.canonicalBytes(),
                    TargetValueEnvelope.decode(
                                    store.get(ColumnFamily.META, ownerAtC.key()), TargetQuotaPayloadOwner.VALUE_TYPE)
                            .payload());
            assertArrayEquals(
                    queueAtC.canonicalBytes(),
                    TargetValueEnvelope.decode(
                                    store.get(
                                            ColumnFamily.META,
                                            TargetKeyCodec.state(
                                                    target.identity().target())),
                                    TargetQueueState.VALUE_TYPE)
                            .payload());
        }

        private void requireOriginalCommand(
                TargetMigrationPayloadHistory history,
                PreparedCommand command,
                SourcePosition at,
                TargetMigrationPayloadHistory.Kind source,
                TargetMigrationPayloadHistory.Kind first,
                TargetMigrationPayloadHistory.Kind result) {
            final var original = new LegacyMigrationBundle.ExternalRecord(
                    "SOURCE", command.commandId().bytes(), at, CommandCodec.encodeFrame(command));
            assertEquals(
                    reference(sealed.externalRecord(original)),
                    history.get(source).reference());
            assertArrayEquals(
                    original.canonicalBytes(),
                    TargetMigrationPayloadHistory.external(history.get(source)).canonicalBytes());
            for (var kind : List.of(first, result)) {
                final var key = kind == first
                        ? KeyCodec.dedupeCommand(command.commandId())
                        : KeyCodec.dedupeResult(command.commandId());
                final var record = row(held.pending.view(), key, ColumnFamily.DEDUPE);
                assertEquals(
                        reference(sealed.originalRow(record.ordinal())),
                        history.get(kind).reference());
                assertArrayEquals(
                        record.canonicalBytes(),
                        TargetMigrationPayloadHistory.raw(history.get(kind)).canonicalBytes());
            }
            final var position =
                    row(held.pending.view(), KeyCodec.dedupePosition(at.canonicalBytes()), ColumnFamily.DEDUPE);
            assertArrayEquals(
                    command.commandId().bytes(),
                    ValueEnvelope.decode(position.value(), 3).payload());
        }

        private void requireCommitted(ShardStore store, TargetMigrationPrefixRecord prefix) {
            final var large = held.pending.large();
            final var commit = large.commit();
            assertEquals(ProtocolTuple.CLIENT_COMMAND, prefix.recordKind());
            assertArrayEquals(commit.commandId().bytes(), prefix.originalIdentity());
            assertArrayEquals(commit.commandHash(), prefix.originalSemanticHash());
            assertArrayEquals(commit.canonicalFrameDigest(), prefix.rawFrameDigest());
            SourceReplaySuccessor.strictKafka()
                    .validate(held.pending.cut(), prefix.at().source());
            assertEquals(held.prefixEntry.position(), prefix.at().source());
            requireCommittedProjection(store, prefix.at());
        }

        private void requireCommittedProjection(ShardStore store, TargetQuotaMutation stamp) {
            final var large = held.pending.large();
            final var payload = large.committedPayload();
            final var reservation = reservationAtC.finish(PayloadReservationStatus.COMMITTED, stamp, payload);
            final var owner = ownerAtC.commit(payload, stamp, (before, next, floor) -> {
                requireLocalCurrent();
                assertEquals(TargetQuotaPayloadOwner.Phase.RESERVED, before.phase());
                assertEquals(TargetQuotaPayloadOwner.Phase.ACTIVE, next.phase());
            });
            reservation.requireOwner(owner);
            for (var key : List.of(reservation.key(), reservation.lookupKey())) {
                assertArrayEquals(
                        reservation.canonicalBytes(),
                        TargetValueEnvelope.decode(store.get(ColumnFamily.ID, key), TargetReservationRecord.VALUE_TYPE)
                                .payload());
            }
            assertNull(store.get(ColumnFamily.ID, reservation.targetIndexKey()));
            assertNull(store.get(ColumnFamily.TIMELINE, reservation.expiryKey()));
            assertArrayEquals(
                    owner.canonicalBytes(),
                    TargetValueEnvelope.decode(
                                    store.get(ColumnFamily.META, owner.key()), TargetQuotaPayloadOwner.VALUE_TYPE)
                            .payload());
            final var message = TargetMessageRecord.decode(TargetValueEnvelope.decode(
                            store.get(
                                    ColumnFamily.ID,
                                    TargetKeyCodec.message(large.prepare().delayMessageId())),
                            TargetMessageRecord.VALUE_TYPE)
                    .payload());
            assertEquals(payload, message.payloadReference());
            assertEquals(stamp.source(), message.scheduleSource());
            final var work = message.runtime().timeline();
            final var expiry = new TargetExpiryRef(message.locator(), message.expireAtEpochMs());
            final var key = TargetKeyCodec.state(target.identity().target());
            final var queue = TargetQueueState.decode(
                    TargetValueEnvelope.decode(store.get(ColumnFamily.META, key), TargetQueueState.VALUE_TYPE)
                            .payload());
            assertEquals(queueAtC.headRevision() + 1, queue.headRevision());
            // Keep C's origin costs. Remove four old physical copies, add two and the new dispatch work.
            var before = ownerAtC.recordCharge()
                    .add(TargetQuotaAccounting.reservedPayload(large.receipt().expectedLength()))
                    .add(stateCharge(key, queueAtC.canonicalBytes()));
            for (var old : List.of(
                    reservationAtC.key(),
                    reservationAtC.lookupKey(),
                    reservationAtC.targetIndexKey(),
                    reservationAtC.expiryKey())) {
                before = before.add(stateCharge(old, reservationAtC.canonicalBytes()));
            }
            final var after = owner.recordCharge()
                    .add(TargetQuotaAccounting.activePayload(large.receipt().expectedLength()))
                    .add(stateCharge(key, queue.canonicalBytes()))
                    .add(stateCharge(reservation.key(), reservation.canonicalBytes()))
                    .add(stateCharge(reservation.lookupKey(), reservation.canonicalBytes()))
                    .add(stateCharge(message.encodedKey(), message.canonicalBytes()))
                    .add(stateCharge(work.ordinaryKey(), work.canonicalBytes()))
                    .add(stateCharge(expiry.encodedKey(), expiry.canonicalBytes()));
            committedUsage = targetUsage.subtract(resources(before)).add(resources(after));
            requirePayloadCharge(committedUsage.resources(), false);
        }

        private void requireSchedule(ShardStore store) {
            requireSchedule(store, held.pending.reservedAtC() ? held.prefixEntry.position() : held.pending.cut());
        }

        private void requireSchedule(ShardStore store, SourcePosition expectedSource) {
            final var id = held.pending.command().delayMessageId();
            final var message = TargetMessageRecord.decode(TargetValueEnvelope.decode(
                            store.get(ColumnFamily.ID, TargetKeyCodec.message(id)), TargetMessageRecord.VALUE_TYPE)
                    .payload());
            assertEquals(expectedSource, message.scheduleSource());
            final var work = message.runtime().timeline();
            message.requireTimelineProjection(
                    work.ordinaryKey(),
                    TargetValueEnvelope.decode(
                                    store.get(ColumnFamily.TIMELINE, work.ordinaryKey()),
                                    TargetTimelineWorkRef.VALUE_TYPE)
                            .payload());
            final var expiry = new TargetExpiryRef(message.locator(), message.expireAtEpochMs());
            TargetExpiryRef.decodeForMessage(
                    expiry.encodedKey(),
                    TargetValueEnvelope.decode(
                                    store.get(ColumnFamily.TIMELINE, expiry.encodedKey()), TargetExpiryRef.VALUE_TYPE)
                            .payload(),
                    message);
            final var queue = TargetQueueState.decode(TargetValueEnvelope.decode(
                            store.get(
                                    ColumnFamily.META,
                                    TargetKeyCodec.state(target.identity().target())),
                            TargetQueueState.VALUE_TYPE)
                    .payload());
            final var head = queue.domains().getFirst().ordinaryHead();
            assertEquals(id, head.messageId());
            if (held.pending.committedAtC()
                    && held.pending.large().binding().intent().orderingMode() == OrderingMode.BEST_EFFORT) {
                final long revision = held.pending.drained() != null ? 3 : 1;
                assertEquals(revision, message.stateVersion());
                assertEquals(revision, work.runtimeRevision());
                assertEquals(1, work.candidateAttemptNo());
                assertEquals(1, reservationAtC.receiptAnchorStateVersion());
                assertEquals(2, reservationAtC.stateVersion());
                assertEquals(OrderingMode.BEST_EFFORT, message.locator().orderingMode());
                assertEquals(1, queue.domains().size());
                assertArrayEquals(work.ordinaryKey(), head.key());
                assertEquals(held.pending.large().committedPayload(), message.payloadReference());
            } else if (held.pending.committedAtC()) {
                final var domain = held.pending.mapping().lane().bytes();
                final var locator = message.locator();
                final var at = held.pending.cut();
                assertEquals(OrderingMode.DELIVERY_TIME_FIFO, locator.orderingMode());
                assertArrayEquals(domain, locator.orderingDomain());
                assertArrayEquals(
                        TargetKeyCodec.ordered(
                                locator.target(), domain, message.deliverAtEpochMs(), at.sourceOrderToken(), id, 0),
                        work.ordinaryKey());
                final var orderKey = TargetKeyCodec.orderState(locator.target(), domain);
                final var order = TargetOrderState.decodeForStore(
                        orderKey,
                        TargetValueEnvelope.decode(store.get(ColumnFamily.META, orderKey), TargetOrderState.VALUE_TYPE)
                                .payload(),
                        at.shardId(),
                        queue);
                final var original = row(
                        held.pending.view(),
                        KeyCodec.metaLane(held.pending.mapping().lane()),
                        ColumnFamily.META);
                final var lane = LaneRecordEnvelope.decode(
                                ValueEnvelope.decode(original.value(), 2).payload())
                        .activeState();
                assertEquals(lane.laneControlVersion(), order.controlVersion());
                assertEquals(TargetOrderState.OrderingContract.LEGACY_DELIVERY_TIME_FIFO, order.orderingContract());
                assertEquals(order.orderingContract(), reservationAtC.orderingContract());
                assertEquals(TargetOrderState.Gate.OPEN, order.gate());
                assertNull(order.barrier());
                assertNull(order.lastAdmittedOrder());
                assertEquals(1, queue.domains().size());
                assertEquals(head, order.serviceableHead());
                assertEquals(queueAtC, queue);
                assertArrayEquals(
                        TargetKeyCodec.orderedHead(
                                locator.target(), locator.domain(), work.ordinaryEligibilityAtEpochMs(), domain),
                        head.key());
                final var selected = order.requireServiceableProjection(
                        head.key(),
                        TargetValueEnvelope.decode(
                                        store.get(ColumnFamily.TIMELINE, head.key()), TargetTimelineWorkRef.VALUE_TYPE)
                                .payload(),
                        message);
                assertArrayEquals(work.canonicalBytes(), selected.canonicalBytes());
                assertNull(store.get(
                        ColumnFamily.TIMELINE,
                        TargetKeyCodec.candidate(
                                TargetKeyCodec.CandidateKind.DUE,
                                locator.target(),
                                locator.domain(),
                                work.ordinaryEligibilityAtEpochMs(),
                                at.sourceOrderToken(),
                                id,
                                0)));
                assertEquals(held.pending.large().committedPayload(), message.payloadReference());
                assertNull(store.get(ColumnFamily.ID, reservationAtC.targetIndexKey()));
                assertNull(store.get(ColumnFamily.TIMELINE, reservationAtC.expiryKey()));
            } else {
                assertArrayEquals(work.ordinaryKey(), head.key());
            }
            assertEquals(message.deliverAtEpochMs(), head.timeEpochMs());
        }

        @Override
        public void requireGuard(TargetMigrationPlan plan, TargetMigrationCustodyGuard guard) {
            assertEquals(this.plan, plan);
            assertNotNull(retained);
            assertEquals(retained, guard);
        }

        @Override
        public void requirePrefix(
                TargetMigrationPlan plan,
                SourceReplayEntry original,
                ShardStore legacyAfterApply,
                List<TargetStoreBackend.Edit> completeProjection) {
            requireLocalCurrent();
            assertEquals(this.plan, plan);
            assertEquals(held.prefixEntry, original);
            assertEquals(original.position(), legacyAfterApply.appliedShardLogPosition());
            if (retained != null) {
                assertEquals(1, completeProjection.size());
            }
            assertTrue(completeProjection.stream()
                    .anyMatch(edit -> Arrays.equals(
                            edit.key(),
                            TargetMigrationPrefixRecord.keyFor(
                                    plan.migrationId(), legacyAfterApply.shardMutationSequence()))));
        }

        @Override
        public void requireActivationAttempt(
                TargetMigrationPlan plan, PreparedControlOperation control, SystemMutation input) {
            requireLocalCurrent();
            assertEquals(this.plan, plan);
            assertArrayEquals(exact.control().canonicalBytes(), control.canonicalBytes());
            assertArrayEquals(exact.mutation().encodeFrame(), input.encodeFrame());
        }
    }

    private enum HistoryCase {
        ORIGINAL,
        CHANGED_UNRELATED_ROW,
        CONFLICTING_FIRST,
        TIGHT,
        ENVELOPE_AS_FRAME
    }

    @ParameterizedTest
    @EnumSource(HistoryCase.class)
    void readsOnlyOriginalScheduleHistoryAfterCheckingAllFixedMigrationRecords(HistoryCase scenario) throws Exception {
        final var fixture = objectSchedule(tempDir, null, Service.LOCAL);
        final var pending = fixture.pending();
        final var spec = fixture.spec();
        final var source = spec.originalCommand();
        final var profiles = fixture.external();
        final var mapped = fixture.mapping();
        final var target = fixture.target();
        final var scope = target.scope().shardScope();
        final var lineage = target.recoveryLineage();
        final var view = pending.view();
        final var command = pending.command();
        final var files = CheckpointFileInventory.collect(pending.image());
        final var objects = Files.createDirectory(tempDir.resolve("history"));
        final var writer = new LocalCompanionObjects(objects, view.manifest());
        final var limits = new LegacyMigrationBundle.Limits(1024, 1 << 20, 8192, 128);
        final var replay = ShardStoreConfig.defaults(tempDir.resolve("history-replay"));
        try (var held = new ScheduleHold(pending, mapped, spec, profiles, limits.maxRetainedBytes());
                var resources = new SharedRocksDbResources(replay);
                var copy = ShardStore.openLegacyCheckpointReplayCopy(
                        replay, scope.shard(), resources, pending.image(), view.manifest(), finiteLimits())) {
            final var material = LegacyMigrationBundle.prepare(view, held, limits);
            assertEquals("READY", material.summary(), () -> material.conflicts().toString());
            final var sealed = LegacyMigrationBundle.seal(material, held, limits, writer);
            final var original = row(view, KeyCodec.idScheduleBinding(command.delayMessageId()), ColumnFamily.ID);
            final var first = row(view, KeyCodec.dedupeCommand(command.commandId()), ColumnFamily.DEDUPE);
            final var result = row(view, KeyCodec.dedupeResult(command.commandId()), ColumnFamily.DEDUPE);
            final var oldSource = reference(sealed.externalRecord(source));
            var custody = sealed.custody();
            if (scenario == HistoryCase.CHANGED_UNRELATED_ROW) {
                // Give the substituted bytes a valid new chunk digest, manifest and signed plan.
                final var records = LegacyMigrationBundle.readCompanion(
                                custody.manifest(), custody.section(), material, held, limits, writer)
                        .records();
                final var unrelated = view.entries().stream()
                        .filter(r -> r.family() == ColumnFamily.TIMELINE)
                        .findFirst()
                        .orElseThrow();
                final var raw = records.get(Math.toIntExact(unrelated.ordinal()));
                raw[raw.length - 1] ^= 1;
                custody = putCompanion(
                        new LocalCompanionObjects(objects, view.manifest(), "ALTERED"),
                        material,
                        custody.section(),
                        records,
                        limits);
            }
            final var oldBinding = reference(custody.locate(original.ordinal()));
            assertFalse(oldBinding.object().equals(oldSource.object()));
            assertTrue(custody.chunks().size() >= 3);
            final var plan = migrationPlan(
                    sealed,
                    custody,
                    scope,
                    lineage,
                    writer,
                    new StoreMetadata(2, scope.shard(), bytes(16, 54), bytes(32, 55)),
                    bytes(32, 56),
                    null);
            final var prefix = fencePrefix(
                    copy.store(),
                    material,
                    held,
                    limits,
                    plan,
                    objects,
                    scenario == HistoryCase.CONFLICTING_FIRST ? first.key() : null,
                    scenario == HistoryCase.ENVELOPE_AS_FRAME);
            final long sequence = copy.store().latestSequenceNumber();
            final var binding = TargetScheduleBinding.imported(
                    plan,
                    oldBinding,
                    command.delayMessageId(),
                    command.type(),
                    command.canonicalBody(),
                    pending.cut(),
                    mapped.physicalTarget().id(),
                    mapped.domain(),
                    mapped.accountingIncarnation(),
                    spec.requiredDispatchRef(),
                    mapped.dispatchCompatibility(),
                    mapped.controlScope(),
                    null,
                    null);
            final var d = historyDependencies(plan, binding, target, original, prefix);
            final var reader = new LocalCompanionObjects(objects, view.manifest());
            final long budget = scenario == HistoryCase.TIGHT ? material.retainedBytes() : held.retainedBytes();
            try (var protection = new ScheduleHold(pending, mapped, spec, profiles, budget)) {
                final var materials = new TargetMigrationPayloadMaterials(material, protection, limits, reader);
                if (scenario != HistoryCase.ORIGINAL) {
                    final var error =
                            assertThrows(IllegalStateException.class, () -> materials.collect(d, binding, null));
                    switch (scenario) {
                        case TIGHT -> {
                            assertTrue(reader.reads.isEmpty());
                            assertEquals(0, reader.reservations);
                        }
                        case CHANGED_UNRELATED_ROW ->
                            assertEquals(
                                    "fixed migration companion differs from protected original C material",
                                    error.getMessage());
                        case ENVELOPE_AS_FRAME ->
                            assertEquals("migration prefix changed original System identity", error.getMessage());
                        case CONFLICTING_FIRST ->
                            assertEquals("original first changed across migration custody", error.getMessage());
                        default -> throw new AssertionError(scenario);
                    }
                } else {
                    materials.requireComplete(d);
                    final var complete = List.copyOf(reader.reads);
                    assertTrue(complete.contains(prefix.sourceRecord().object().resource()));
                    assertTrue(complete.contains(prefix.projection().resource()));
                    reader.reads.clear();
                    final var history = materials.collect(d, binding, null);
                    assertEquals(4, history.evidence().size());
                    final var expected = List.of(
                            oldBinding,
                            oldSource,
                            reference(sealed.originalRow(first.ordinal())),
                            reference(sealed.originalRow(result.ordinal())));
                    final var bytes = List.of(
                            Bytes.concat(Bytes.u8(1), original.canonicalBytes()),
                            Bytes.concat(Bytes.u8(4), source.canonicalBytes()),
                            Bytes.concat(Bytes.u8(1), first.canonicalBytes()),
                            Bytes.concat(Bytes.u8(1), result.canonicalBytes()));
                    for (int i = 0; i < expected.size(); i++) {
                        final var record = history.evidence().get(i);
                        assertEquals(expected.get(i), record.reference());
                        assertArrayEquals(bytes.get(i), record.record());
                    }
                    assertEquals(complete, reader.reads.subList(0, complete.size()));
                    final var frozen = TargetMigrationPayloadHistory.decode(history.canonicalBytes());
                    materials.requireActual(d, binding, null, frozen);
                    final var changed = new ArrayList<>(frozen.evidence());
                    final var last = changed.removeLast();
                    final var digest = last.recordDigest();
                    digest[0] ^= 1;
                    changed.add(
                            new TargetMigrationPayloadHistory.Evidence(last.kind(), last.reference(), digest, null));
                    final var stale =
                            new TargetMigrationPayloadHistory(frozen.rootDigest(), frozen.bindingOrigin(), changed);
                    assertThrows(IllegalStateException.class, () -> materials.requireActual(d, binding, null, stale));
                }
            }
            assertEquals(sequence, copy.store().latestSequenceNumber());
        }
        assertFileInventoriesEqual(files, CheckpointFileInventory.collect(pending.image()));
    }

    private static TargetMigrationPrefixRecord fencePrefix(
            ShardStore store,
            LegacyMigrationBundle.Material material,
            LegacyMigrationBundle.Held held,
            LegacyMigrationBundle.Limits limits,
            TargetMigrationPlan plan,
            Path objects,
            byte[] changedKey,
            boolean envelopeAsFrame)
            throws Exception {
        final var cut = (KafkaSourcePosition) plan.baseline().source();
        final var at = new KafkaSourcePosition(
                cut.shardId(),
                cut.authenticatedClusterId(),
                cut.nativeTopicUuid(),
                cut.offset() + 1,
                null,
                cut.brokerLogAppendTimeEpochMs() + 1);
        final var key = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        final var config = DelayShardConfig.defaults();
        final var fence = signedFence(at, config, key);
        final var outcome = new DelayShard(store, config).applySystemMutation(fence, at, key.getPublic());
        assertEquals(StableCode.OK, outcome.stableCode());
        final var live = LegacyCheckpointStateInventory.inspectLive(
                store,
                material.view(),
                at,
                new LegacyCheckpointStateInventory.ReadLimits(1024, 1 << 20, 60_000_000_000L),
                held::requireCurrent);
        final var frame = fence.canonicalEnvelope();
        final var records = new ArrayList<byte[]>();
        records.add(Bytes.concat(
                Bytes.u8(1),
                Bytes.lp32(cut.canonicalBytes()),
                Bytes.lp32(at.canonicalBytes()),
                Bytes.u64be(live.sequence()),
                Bytes.lp32(frame),
                Bytes.lp32(outcome.encode())));
        for (var row : live.entries()) {
            final var raw = Bytes.concat(Bytes.u8(2), row.canonicalBytes());
            if (changedKey != null && row.family() == ColumnFamily.DEDUPE && Arrays.equals(row.key(), changedKey)) {
                raw[raw.length - 1] ^= 1;
            }
            records.add(raw);
        }
        final var section = LegacyMigrationBundle.Section.CUSTODY;
        final var manifest = material.view().manifest();
        final var source = putCompanion(
                new LocalCompanionObjects(objects, manifest, "SOURCE"), material, section, records, limits);
        final var projection = putCompanion(
                new LocalCompanionObjects(objects, manifest, "PROJECTION"),
                material,
                section,
                List.of(Bytes.concat(Bytes.u8(1), at.canonicalBytes(), Bytes.sha256(frame), Bytes.u32be(0))),
                limits);
        return new TargetMigrationPrefixRecord(
                plan.migrationId(),
                plan.digest(),
                ProtocolTuple.SYSTEM_MUTATION,
                fence.systemMutationId(),
                fence.mutationHash(),
                new TargetMigrationRecordReference(new TargetMigrationObjectReference(source.manifest()), 0),
                envelopeAsFrame ? Bytes.sha256(frame) : Bytes.sha256(fence.encodeFrame()),
                plan.baseline(),
                new TargetQuotaMutation(live.sequence(), at, Bytes.sha256(frame)),
                new TargetMigrationObjectReference(projection.manifest()));
    }

    private static TargetMigrationRecordReference reference(LegacyMigrationBundle.RecordLocation row) {
        return new TargetMigrationRecordReference(new TargetMigrationObjectReference(row.object()), row.ordinal());
    }

    private static LegacyCheckpointStateInventory.RawEntry row(
            LegacyCheckpointStateInventory.CompleteView view, byte[] key, ColumnFamily family) {
        return view.entries().stream()
                .filter(r -> r.family() == family && Arrays.equals(key, r.key()))
                .findFirst()
                .orElseThrow();
    }

    private static TargetMigrationPlan migrationPlan(
            LegacyMigrationBundle.Sealed sealed,
            LegacyMigrationBundle.Companion custody,
            TargetQuotaScope scope,
            byte[] lineage,
            LocalCompanionObjects writer,
            StoreMetadata target,
            byte[] managementDigest,
            byte[] closedDomain) {
        final var view = sealed.material().view();
        final var old = view.inventory().physicalProof().metadata();
        final var manifest = new TargetMigrationObjectReference(writer.put(
                LegacyMigrationBundle.Section.CUSTODY,
                100,
                true,
                view.manifest().canonicalJsonBytes()));
        return new TargetMigrationPlan(
                scope,
                bytes(32, 53),
                1,
                null,
                old.storeIncarnation(),
                old.dbIdentity(),
                1,
                view.manifest().recoveryLineageId(),
                sealed.material().baseline(),
                manifest,
                target.storeIncarnation(),
                target.dbIdentity(),
                target.storeFormatVersion(),
                lineage,
                new TargetMigrationObjectReference(sealed.mapping().manifest()),
                new TargetMigrationObjectReference(custody.manifest()),
                new TargetMigrationObjectReference(sealed.conservation().manifest()),
                new TargetMigrationObjectReference(writer.put(
                        LegacyMigrationBundle.Section.MAPPING,
                        100,
                        true,
                        closedDomain == null ? Bytes.utf8("test-only-writer-domain") : closedDomain)),
                managementDigest,
                new TargetMigrationObjectReference(writer.put(
                        LegacyMigrationBundle.Section.CONSERVATION, 100, true, Bytes.utf8("test-only-reader"))));
    }

    // Exercise the actual checkpoint joins with a locally signed A and controlled, non-deployment authority.
    private static TargetCheckpointDependencies historyDependencies(
            TargetMigrationPlan plan,
            TargetScheduleBinding binding,
            TargetQuotaIncarnation target,
            LegacyCheckpointStateInventory.RawEntry old,
            TargetMigrationPrefixRecord prefix)
            throws Exception {
        final var scope = plan.scope();
        final var accounting = target.accounting();
        final var owner = TargetQuotaIncarnation.allocate(
                scope,
                accounting,
                plan.newLineage(),
                TargetMigrationRoot.baselineFor(plan),
                (prior, next) -> assertEquals(scope, next.scope()));
        final var candidate = new TargetMigrationObjectReference(new CheckpointResource(
                plan.newLineage(),
                bytes(16, 57),
                LocalCompanionObjects.PROFILE,
                Bytes.utf8("fixture"),
                Bytes.utf8("candidate"),
                Bytes.utf8("version"),
                1,
                Bytes.sha256(Bytes.u8(1))));
        final var key = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        final var cut = (KafkaSourcePosition) prefix.at().source();
        final long retry = cut.brokerLogAppendTimeEpochMs() + 30_000;
        final var input = new TargetMigrationControlMutationFactory(1, key.getPrivate(), 1, 1 << 20)
                .prepare(
                        bytes(32, 58),
                        new TargetMigrationActivateRequest(plan, candidate),
                        new ControlAuthorizationContext(
                                bytes(32, 59),
                                ControlRoleSet.of(
                                        ControlRole.TENANT_POLICY_ADMINISTRATOR, ControlRole.PLATFORM_OPERATOR),
                                scope.tenantScope()),
                        ignored -> true,
                        retry,
                        retry)
                .mutation();
        final var at = new KafkaSourcePosition(
                scope.shard(),
                cut.authenticatedClusterId(),
                cut.nativeTopicUuid(),
                cut.offset() + 1,
                null,
                cut.brokerLogAppendTimeEpochMs() + 1);
        final var stamp =
                new TargetQuotaMutation(prefix.at().sequence() + 1, at, Bytes.sha256(input.canonicalEnvelope()));
        final var root = TargetMigrationRoot.prepared(plan, owner).activate(input, stamp);
        final var first = TargetResultRecord.system(
                owner,
                SystemMutationResult.from(input, ApplyStatus.APPLIED, StableCode.OK, at.canonicalBytes()),
                stamp,
                null,
                (row, prior) -> row.requireOwner(owner));
        final var pos = TargetResultRecord.position(owner, first, stamp, (row, prior) -> row.requireFirst(prior));
        final var bookkeeping = new TargetQuotaBookkeeping(
                owner.identity(),
                scope.tenantScope(),
                accounting,
                new TargetQuotaBookkeeping.Inventory(4, 0, 0),
                1,
                stamp);
        final var proof = new TargetCheckpointRootVerifier.RootProof(
                new StoreMetadata(2, scope.shard(), plan.newStore(), plan.newDbIdentity()),
                at,
                stamp.sequence(),
                owner,
                bookkeeping,
                new TargetQuotaAggregate(
                        scope.shard(), owner.identity().accountingIncarnation(), TargetQuotaUsage.empty(), 1, stamp));
        final var builder = new TargetCheckpointDependencies.Builder(proof);
        builder.migrationRoot(root);
        builder.migrationPrefix(prefix);
        builder.payloadOwner(TargetQuotaPayloadOwner.importedScheduled(
                binding, plan, scope.tenantScope(), accounting, plan.newLineage()));
        builder.migrationOrigin(new TargetMigrationOrigin(
                plan.digest(),
                plan.migrationId(),
                plan.baseline(),
                binding.migrationRecord(),
                old.family(),
                Bytes.sha256(old.key()),
                Bytes.sha256(old.value()),
                ColumnFamily.ID,
                Bytes.sha256(binding.encodedKey()),
                Bytes.sha256(TargetValueEnvelope.encode(TargetScheduleBinding.VALUE_TYPE, binding.canonicalBytes())),
                target,
                TargetQuotaUsage.empty(),
                CapacityVector.empty()));
        builder.captureRetentionDecisions(List.of(first, pos).stream()
                .map(r ->
                        new TargetResultLedgerAudit.Stored(r.key(), TargetResultRecord.VALUE_TYPE, r.canonicalBytes()))
                .toList());
        return builder.finish(List.of());
    }

    private static final class ScheduleHold extends MissingMessageNoFuture {
        private final PendingImage pending;
        private final LegacyMigrationBundle.Conversion spec;
        private final List<LegacyMigrationBundle.ExternalRecord> external;
        private SourceReplayEntry prefixEntry;
        private boolean withholdReservationProof;
        private boolean prefixReservationVerified;

        @Override
        public void requirePrefixEvidence(
                SourceReplayEntry original,
                SourceReplayOutcome outcome,
                LegacyCheckpointStateInventory.LiveView actual) {
            requireCurrent();
            assertEquals(prefixEntry, original);
            assertEquals(original.position(), actual.applied());
            if (original instanceof SourceReplayRecord command) {
                if (pending.committedAtC()) {
                    final var retry = pending.large().commit();
                    assertArrayEquals(CommandCodec.encodeFrame(retry), CommandCodec.encodeFrame(command.command()));
                    final var result = CommandResult.decode(ValueEnvelope.decode(
                                    row(pending.view(), KeyCodec.dedupeResult(retry.commandId()), ColumnFamily.DEDUPE)
                                            .value(),
                                    2)
                            .payload());
                    final var expected = command.position().brokerPersistenceTimeEpochMs() > retry.retryUntilEpochMs()
                            ? new CommandResult(
                                    ApplyStatus.REJECTED,
                                    StableCode.COMMAND_RETRY_WINDOW_EXPIRED,
                                    -1,
                                    0,
                                    null,
                                    command.position().canonicalBytes())
                            : OldRetry.physical(result, command.position());
                    assertEquals(expected, outcome.commandResult());
                    return;
                }
                assertTrue(pending.reservedAtC());
                final var commit = pending.large().commit();
                assertArrayEquals(CommandCodec.encodeFrame(commit), CommandCodec.encodeFrame(command.command()));
                final var first = actual.entries().stream()
                        .filter(r -> r.family() == ColumnFamily.DEDUPE
                                && Arrays.equals(r.key(), KeyCodec.dedupeResult(commit.commandId())))
                        .findFirst()
                        .orElseThrow();
                assertArrayEquals(
                        outcome.commandResult().encode(),
                        ValueEnvelope.decode(first.value(), 2).payload());
                return;
            }
            final var system = (SourceReplayMutation) original;
            if (pending.publishing() != null) {
                pending.publishing().requirePrefix(actual.entries(), original.position(), system.mutation());
                assertEquals(
                        StableCode.RECOVERY_FIRST_SEND_UNCERTAIN,
                        outcome.systemMutationResult().stableCode());
            } else {
                assertEquals(StableCode.OK, outcome.systemMutationResult().stableCode());
            }
            final var key = KeyCodec.dedupeSystemMutation(system.mutation().systemMutationId());
            final var first = actual.entries().stream()
                    .filter(row -> row.family() == ColumnFamily.DEDUPE && Arrays.equals(row.key(), key))
                    .findFirst()
                    .orElseThrow();
            assertArrayEquals(
                    outcome.systemMutationResult().encode(),
                    ValueEnvelope.decode(first.value(), SystemMutationResult.VALUE_TYPE)
                            .payload());
        }

        ScheduleHold(
                PendingImage pending,
                LegacyMigrationBundle.LaneMapping mapping,
                LegacyMigrationBundle.Conversion spec,
                List<LegacyMigrationBundle.ExternalRecord> external,
                long retained) {
            super(
                    pending.view(),
                    pending.command(),
                    pending.cut(),
                    pending.lastFrameDigest(),
                    List.of(mapping),
                    retained);
            this.pending = pending;
            this.spec = spec;
            this.external = external;
        }

        @Override
        public void requireCurrent() {
            super.requireCurrent();
            if (pending.settlement() != null) {
                pending.settlement().requireFenced();
            }
            if (pending.drained() != null) {
                pending.drained().requireOwner(ShardLifecycleState.FENCED);
            }
            if (pending.publishing() != null) {
                pending.publishing().requireWriterFenced();
            }
        }

        @Override
        public void requireClosedWriterDomain(
                LegacyCheckpointStateInventory.CompleteView actual, List<LegacyMigrationBundle.LaneMapping> mappings) {
            super.requireClosedWriterDomain(actual, mappings);
            if (pending.publishing() != null) {
                pending.publishing().requireFrozen();
            }
        }

        @Override
        public List<LegacyMigrationBundle.ExternalRecord> externalRecords() {
            return external;
        }

        @Override
        public void requireLegacyCustody(
                LegacyCheckpointStateInventory.CompleteView actual,
                List<LegacyMigrationBundle.ExternalRecord> records) {
            assertEquals(pending.view(), actual);
            assertEquals(external, records);
            if (pending.publishing() != null) {
                pending.publishing().requireOriginal(actual.entries(), records);
            }
            if (pending.retainedAtC()) {
                final var large = pending.large();
                final var reservation =
                        row(actual, KeyCodec.idReservation(large.receipt().reservationId()), ColumnFamily.ID);
                requireReservationCustody(
                        PayloadReservation.decode(
                                ValueEnvelope.decodeAny(reservation.value()).payload()),
                        large.receipt());
            }
            assertArrayEquals(
                    CommandCodec.encodeFrame(pending.command()),
                    spec.originalCommand().originalBytes());
        }

        @Override
        public boolean noFuture(DelayMessageId id, MessageRecord message, ScheduleBinding binding) {
            assertEquals(pending.command().delayMessageId(), id);
            assertEquals(MessageStatus.SCHEDULED, message.status());
            if (pending.drained() != null) {
                requireCurrent();
                final var claim = pending.drained().record();
                assertEquals(claim.delayMessageId(), id);
                assertEquals(3, message.stateVersion());
                assertEquals(0, message.runtimeIndex().admissionsUsed());
                assertTrue(message.runtimeIndex().attemptObligations().isEmpty());
                assertTrue(pending.view().entries().stream().noneMatch(r -> r.family() == ColumnFamily.INFLIGHT));
                assertArrayEquals(
                        claim.timelineKey(), message.runtimeIndex().timeline().encodedTimelineKey());
            }
            assertArrayEquals(pending.command().canonicalBody(), binding.canonicalBody());
            return true;
        }

        @Override
        public LegacyMigrationBundle.Conversion conversion(
                DelayMessageId id,
                MessageRecord message,
                ScheduleBinding binding,
                LegacyMigrationBundle.LaneMapping mapping) {
            assertEquals(mappings().getFirst(), mapping);
            return spec;
        }

        @Override
        public LegacyMigrationBundle.ReservationConversion reservation(
                PayloadReservation original, ScheduleBinding binding, LegacyMigrationBundle.LaneMapping mapping) {
            assertEquals(mappings().getFirst(), mapping);
            assertArrayEquals(pending.command().canonicalBody(), binding.canonicalBody());
            if (withholdReservationProof) {
                return null;
            }
            final var receipt = external.stream()
                    .filter(e -> e.kind().equals("RECEIPT"))
                    .findFirst()
                    .orElseThrow();
            requireReservationCustody(original, PayloadReservationReceipt.decodeFrame(receipt.originalBytes()));
            if (prefixEntry != null) {
                prefixReservationVerified = true;
            }
            return new LegacyMigrationBundle.ReservationConversion(spec, receipt);
        }

        @Override
        public void requireReservationCustody(PayloadReservation original, PayloadReservationReceipt exactReceipt) {
            requireCurrent();
            pending.large().requireCustody(original, exactReceipt);
        }

        @Override
        public CapacityVector retainedLegacyCharge(DelayMessageId id, LegacyCheckpointStateInventory.LiveView actual) {
            requireCurrent();
            assertEquals(pending.command().delayMessageId(), id);
            if (pending.retainedAtC() && prefixEntry != null) {
                assertEquals(prefixEntry.position(), actual.applied());
                for (int type : List.of(2, 3)) {
                    final var key = KeyCodec.metaQuota(type);
                    final var current = actual.entries().stream()
                            .filter(r -> r.family() == ColumnFamily.META && Arrays.equals(key, r.key()))
                            .findFirst()
                            .orElseThrow();
                    assertArrayEquals(
                            row(pending.view(), key, ColumnFamily.META).value(), current.value());
                }
            } else {
                assertEquals(pending.cut(), actual.applied());
            }
            return originalLaneCharge();
        }

        private CapacityVector originalLaneCharge() {
            // The only pending owner occupies the sole Lane in this checkpoint.
            final var perLane = row(pending.view(), KeyCodec.metaQuota(3), ColumnFamily.META);
            final var lanes = LaneQuotaUsageMap.decode(
                            ValueEnvelope.decode(perLane.value(), 7).payload())
                    .entries();
            assertEquals(1, lanes.size());
            assertEquals(mappings().getFirst().lane(), lanes.getFirst().laneId());
            final var lane = lanes.getFirst().usage().toCapacityVector();
            return pending.publishing() == null ? lane : pending.publishing().requireCharge(lane);
        }

        @Override
        public void requireConservation(LegacyMigrationBundle.Material material) {
            final var totals = material.conservation();
            assertEquals(pending.view().entries().size(), totals.originalRows());
            final var large = pending.large();
            if (pending.retainedAtC()) {
                assertEquals(
                        pending.publishing() == null ? 3 : 2,
                        material.entities().size());
                for (var entity : material.entities()) {
                    assertEquals(pending.command().delayMessageId(), entity.messageId());
                    assertEquals(LegacyMigrationBundle.Disposition.RETAINED_LEGACY, entity.disposition());
                }
                assertEquals(0, totals.convertedRows());
                assertEquals(1, totals.legacyReservations());
                assertEquals(1, totals.legacyMessages());
                assertEquals(large.receipt().expectedLength(), totals.legacyPayloadBytes());
                assertEquals(0, totals.reservedBytes());
                assertTrue(material.targetRows().isEmpty());
                return;
            }
            assertEquals(pending.reservedAtC() ? 0 : 1, totals.convertedMessages());
            assertEquals(pending.reservedAtC() ? 0 : 7, totals.convertedPayloadBytes());
            assertEquals(large == null ? 0 : 1, totals.convertedReservations());
            assertEquals(pending.reservedAtC() ? large.receipt().expectedLength() : 0, totals.convertedReservedBytes());
            assertEquals(0, totals.legacyReservations());
            assertEquals(0, totals.legacyMessages());
        }
    }

    private static LegacyMigrationBundle.Companion putCompanion(
            LocalCompanionObjects writer,
            LegacyMigrationBundle.Material material,
            LegacyMigrationBundle.Section section,
            List<byte[]> records,
            LegacyMigrationBundle.Limits limits) {
        final var chunks = new ArrayList<LegacyMigrationBundle.Chunk>();
        for (var chunk : LegacyMigrationBundle.encodeChunks(section, records, limits)) {
            final var resource = writer.put(section, chunks.size(), false, chunk.bytes());
            chunks.add(new LegacyMigrationBundle.Chunk(chunk.first(), chunk.records(), resource));
        }
        final var index = LegacyMigrationBundle.encodeCompanionManifest(material, section, records.size(), chunks);
        assertTrue(index.length <= limits.maxChunkBytes());
        final var manifest = writer.put(section, chunks.size(), true, index);
        return new LegacyMigrationBundle.Companion(section, records.size(), manifest, chunks);
    }

    private PendingImage pendingImage(PendingLane control, byte[] payload) throws Exception {
        final var destination =
                new ProfileRef(Bytes.utf8("pending-destination"), 1, bytes(32, 22), ProfileKind.DESTINATION);
        final var capability =
                new ProfileRef(Bytes.utf8("pending-capability"), 1, bytes(32, 23), ProfileKind.DELIVERY_CAPABILITY);
        return pendingImage(tempDir, control, payload, null, destination, capability, null, false);
    }

    private static PendingImage pendingImage(
            Path tempDir,
            PendingLane control,
            byte[] payload,
            CommittedPayloadDescriptor object,
            ProfileRef destination,
            ProfileRef capability,
            MigrationLog log,
            boolean pulsar)
            throws Exception {
        final var shard = log == null ? new ShardId(RouteIncarnation.random(), 0) : log.shard();
        final var config = ShardStoreConfig.defaults(tempDir.resolve("pending-store"));
        final var image = tempDir.resolve("pending-checkpoint");
        final var checkpointId = bytes(16, 21);
        final var tuple =
                ProtocolTestFixtures.canonicalKafkaLaneTuple(destination, capability, OrderingMode.BEST_EFFORT);
        final var lane = DestinationLaneId.derive(tuple);
        final long now = System.currentTimeMillis();
        final var intent = CanonicalScheduleIntent.create(
                destination,
                RETRY.ref(),
                now + 1_000,
                now + 10_000,
                DeliveryMode.MANAGED,
                OrderingMode.BEST_EFFORT,
                new byte[0],
                payload,
                object,
                AdapterMetadata.kafka(new KafkaMetadata(null, List.of())),
                null,
                null);
        final var command = PreparedCommand.schedule(shard, intent, now + 20_000);
        final SourcePosition source = pulsar
                ? MigrationOxiaAdoption.pulsarPosition(shard, now)
                : log == null
                        ? new KafkaSourcePosition(shard, "pending-origin", UUID.randomUUID(), 1, null, now)
                        : log.append(command);
        final var resolver = new ScheduleResolver() {
            @Override
            public ResolvedSchedule resolveSchedule(
                    ShardId actualShard,
                    DelayMessageId actualMessage,
                    CanonicalScheduleIntent actualIntent,
                    SourcePosition actualSource) {
                assertEquals(shard, actualShard);
                assertEquals(command.delayMessageId(), actualMessage);
                assertEquals(destination, actualIntent.profile());
                assertArrayEquals(source.canonicalBytes(), actualSource.canonicalBytes());
                return actualIntent.hasInlinePayload()
                        ? new ResolvedSchedule(lane, tuple, actualIntent.inlinePayload(), null)
                        : new ResolvedSchedule(
                                lane, tuple, null, PayloadReference.fromDescriptor(actualIntent.committedPayload()));
            }

            @Override
            public ResolvedPrepare resolvePrepare(
                    ShardId actualShard,
                    DelayMessageId actualMessage,
                    PrepareLargeScheduleBody body,
                    SourcePosition actualSource) {
                throw new AssertionError("fixture only applies a Schedule");
            }
        };
        final CheckpointManifest manifest;
        final SourcePosition cut;
        final byte[] lastFrame;
        try (var resources = new SharedRocksDbResources(config);
                var store = ShardStore.open(config, shard, resources)) {
            if (object != null) {
                store.recordControlSnapshot(new CompatibleControlSnapshot(
                        new ShardSubject(shard),
                        List.of(command.protocolTuple(), new ProtocolTuple(1, 1, ProtocolTuple.SYSTEM_MUTATION, 1, 1)),
                        List.of(destination, capability, object.objectStoreProfile()),
                        new QuotaGrantRef(
                                bytes(32, 78),
                                1,
                                new PublishAdmissionBody.ChargeVector(
                                        10, 65536, 1048576, 0, 0, 0, 0, 0, 10, 65536, 10, 65536, 0, 0, 0, 1, 0))));
            }
            final var applier = new DelayShard(store, DelayShardConfig.defaults(), null, null, resolver);
            assertEquals(StableCode.SCHEDULED, applier.apply(command, source).stableCode());
            assertEquals(
                    MessageStatus.SCHEDULED,
                    applier.getMessage(command.delayMessageId()).status());
            assertArrayEquals(
                    tuple, applier.getScheduleBinding(command.delayMessageId()).canonicalLaneTuple());
            assertEquals(AdmissionGate.OPEN, applier.getLane(lane).admissionGate());
            if (control == PendingLane.PAUSED) {
                // Exercise signed Pause on the supported legacy Lane representation with the same persisted identity.
                final var legacyLane = applier.getLane(lane);
                store.write(batch -> batch.putValue(
                        ColumnFamily.META,
                        2,
                        KeyCodec.metaLane(lane),
                        LaneRecordEnvelope.active(legacyLane.encode()).canonicalBytes()));
                cut = nextPosition(source);
                lastFrame = pauseLane(applier, lane, (KafkaSourcePosition) cut, now + 20_000);
                assertEquals(AdmissionGate.ADMIN_PAUSED, applier.getLane(lane).admissionGate());
                assertEquals(
                        MessageStatus.SCHEDULED,
                        applier.getMessage(command.delayMessageId()).status());
            } else {
                cut = source;
                lastFrame = CommandCodec.encodeFrame(command);
            }
            if (control == PendingLane.MISSING) {
                store.write(batch -> batch.delete(ColumnFamily.META, KeyCodec.metaLane(lane)));
            }
            store.createCheckpoint(image, checkpointId);
            manifest = manifestFor(image, shard, store, checkpointId, cut);
        }
        final var view = LegacyCheckpointStateInventory.inspectComplete(
                image,
                shard,
                manifest,
                finiteLimits(),
                new LegacyCheckpointStateInventory.ReadLimits(1_024, 1 << 20, 60_000_000_000L));
        return new PendingImage(
                image, view, command, cut, Bytes.sha256(lastFrame), legacyMapping(tuple), null, null, null, null, null);
    }

    private static LegacyMigrationBundle.LaneMapping legacyMapping(byte[] tuple) {
        return new LegacyMigrationBundle.LaneMapping(
                tuple, bytes(32, 25), bytes(32, 26), new TargetKeyCodec.Domain(0, 1), bytes(16, 27), bytes(32, 28));
    }

    private static void requireMissingProof(PendingLane control, PendingImage pending) {
        final var view = pending.view();
        final var command = pending.command();
        final var limits = new LegacyMigrationBundle.Limits(1_024, 1 << 20, 1 << 16, 128);
        try (var held = pending.hold()) {
            final var material = LegacyMigrationBundle.prepare(view, held, limits);
            final var entity = material.entities().getFirst();
            assertEquals(command.delayMessageId(), entity.messageId());
            assertEquals(MessageStatus.SCHEDULED, entity.status());
            assertEquals(LegacyMigrationBundle.Disposition.RETAINED_LEGACY, entity.disposition());
            assertEquals(1, material.conservation().legacyMessages());
            assertTrue(material.targetRows().isEmpty());
            final String reason = control == PendingLane.OPEN
                    ? "SCHEDULED_NO_FUTURE_PROOF_REQUIRED"
                    : "SCHEDULED_ORIGINAL_LANE_CONTROL_MAPPING_REQUIRED";
            final String expectedConflict =
                    reason + ":" + Bytes.hex(Bytes.sha256(KeyCodec.idMessage(command.delayMessageId())));
            assertTrue(material.conflicts().contains(expectedConflict), () -> material.conflicts()
                    .toString());
            assertEquals(control == PendingLane.OPEN ? 1 : 0, held.messageChecks);
            assertEquals(reason, entity.reason());
            assertEquals(
                    new LegacyMigrationBundle.RowDisposition(entity.originalOrdinal(), entity.disposition(), reason),
                    material.dispositions().get(Math.toIntExact(entity.originalOrdinal())));
            assertEquals("BLOCKED", material.summary());
            assertTrue(material.blockers().contains(LegacyMigrationBundle.Audit.COMPLETE_STATE_MAPPING_NOT_AUDITED));
            assertTrue(
                    material.blockers().contains(LegacyMigrationBundle.Audit.EXTERNAL_LEGACY_OBLIGATIONS_NOT_AUDITED));
            assertTrue(material.blockers().contains(LegacyMigrationBundle.Audit.CONSERVATION_NOT_AUDITED));
            final var unavailableObjects = new LegacyMigrationBundle.ImmutableObjects() {
                @Override
                public void requireReserved(long maximumEncodedBytes, int maximumObjects) {
                    throw new AssertionError("blocked material reached object reservation");
                }

                @Override
                public CheckpointResource put(
                        LegacyMigrationBundle.Section section, int chunk, boolean isManifest, byte[] exactBytes) {
                    throw new AssertionError("blocked material reached object publication");
                }

                @Override
                public byte[] readExact(CheckpointResource object, int maximumBytes) {
                    throw new AssertionError("blocked material reached object readback");
                }
            };
            assertEquals(
                    "blocked material cannot be sealed for migration",
                    assertThrows(
                                    IllegalStateException.class,
                                    () -> LegacyMigrationBundle.seal(material, held, limits, unavailableObjects))
                            .getMessage());
        }
    }

    private enum PendingLane {
        OPEN,
        PAUSED,
        MISSING
    }

    private record PendingImage(
            Path image,
            LegacyCheckpointStateInventory.CompleteView view,
            PreparedCommand command,
            SourcePosition cut,
            byte[] lastFrameDigest,
            LegacyMigrationBundle.LaneMapping mapping,
            LegacyLargeSchedule large,
            PreparedCommand canceled,
            LegacyPendingPublish publishing,
            LegacyPendingPublish.Claimed drained,
            LegacyCustodySettlement settlement) {
        SourcePosition originalCommit() {
            final var reservation =
                    row(view, KeyCodec.idReservation(large.receipt().reservationId()), ColumnFamily.ID);
            return SourcePositionCodec.decode(PayloadReservation.decode(
                            ValueEnvelope.decodeAny(reservation.value()).payload())
                    .sourcePosition());
        }

        boolean retainedAtC() {
            return canceled != null || publishing != null;
        }

        SourcePosition bindingSource() {
            return large == null ? cut : large.receipt().appliedSourcePosition();
        }

        boolean committedAtC() {
            return large != null && !bindingSource().equals(cut);
        }

        boolean reservedAtC() {
            return large != null && !committedAtC();
        }

        MissingMessageNoFuture hold() {
            return hold(1 << 20);
        }

        MissingMessageNoFuture hold(long retainedBytes) {
            return new MissingMessageNoFuture(view, command, cut, lastFrameDigest, List.of(mapping), retainedBytes);
        }
    }

    /** Fixed objects on disk; a reopened reader has no writer's maps or bytes. */
    private static final TerminalPolicySemantic ABANDON_TERMINAL = new TerminalPolicySemantic(
            10,
            TerminalPolicySemantic.TerminalTimeBasis.RETAINED_OWNER_SOURCE_PERSISTENCE,
            TerminalPolicySemantic.PostTerminalPrimaryPayloadRead.METADATA_ONLY,
            TerminalPolicySemantic.ReplayMode.DISABLED);

    private static final RetryPolicySemantic ABANDON_RETRY =
            pendingRetry("pending-reservation-retry", ABANDON_TERMINAL.digest());
    private static final RetryPolicySemantic RETRY = pendingRetry("pending-retry", bytes(32, 24));

    private static RetryPolicySemantic pendingRetry(String id, byte[] terminalDigest) {
        return new RetryPolicySemantic(
                Bytes.utf8(id),
                1,
                10,
                100,
                3,
                60_000,
                UncertainPolicy.HOLD_FOR_EVIDENCE,
                0,
                DlqExportMode.NOT_CONFIGURED,
                0,
                0,
                0,
                0,
                false,
                terminalDigest);
    }

    private static final class LocalCompanionObjects implements LegacyMigrationBundle.ImmutableObjects {
        private static final ProfileSemanticEnvelope OBJECT = new ProfileSemanticEnvelope(
                ProfileKind.OBJECT_STORE,
                Bytes.utf8("companion-fixture"),
                1,
                new ObjectStoreProfileSemantic(
                        ObjectStoreProviderKind.S3_COMPATIBLE,
                        bytes(32, 35),
                        bytes(32, 36),
                        1,
                        true,
                        true,
                        true,
                        true,
                        bytes(32, 37),
                        1 << 20,
                        ObjectStoreProfileSemantic.SINGLE_PUT,
                        1,
                        bytes(32, 38)));
        private static final ProfileRef PROFILE = OBJECT.ref();
        private final Path root;
        private final CheckpointManifest legacy;
        private final List<CheckpointResource> reads = new ArrayList<>();
        private int reservations;
        private int writtenManifests;

        private final String prefix;

        LocalCompanionObjects(Path root, CheckpointManifest legacy) {
            this(root, legacy, "");
        }

        LocalCompanionObjects(Path root, CheckpointManifest legacy, String prefix) {
            this.prefix = prefix;
            this.root = root;
            this.legacy = legacy;
        }

        @Override
        public void requireReserved(long maximumEncodedBytes, int maximumObjects) {
            assertTrue(maximumEncodedBytes > 0 && maximumObjects > 0);
            reservations++;
        }

        @Override
        public CheckpointResource put(
                LegacyMigrationBundle.Section section, int chunk, boolean manifest, byte[] exact) {
            // A single retained-result reservation covers both independently numbered inventories.
            final String name =
                    prefix + section.name() + (manifest ? "-index-" : "-chunk-") + writtenManifests + "-" + chunk;
            if (manifest) {
                writtenManifests++;
            }
            final byte[] digest = Bytes.sha256(exact);
            try {
                Files.write(root.resolve(name), exact, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
            return new CheckpointResource(
                    legacy.recoveryLineageId(),
                    legacy.checkpointId(),
                    PROFILE,
                    Bytes.utf8("fixture"),
                    Bytes.utf8(name),
                    digest,
                    exact.length,
                    digest);
        }

        @Override
        public byte[] readExact(CheckpointResource object, int maximumBytes) {
            reads.add(object);
            assertArrayEquals(legacy.checkpointId(), object.checkpointId());
            assertArrayEquals(legacy.recoveryLineageId(), object.recoveryLineageId());
            return readFile(root, object, maximumBytes);
        }

        private static byte[] readFile(Path root, CheckpointResource object, int maximumBytes) {
            assertEquals(PROFILE, object.objectStoreProfile());
            assertArrayEquals(object.manifestSha256(), object.immutableVersion());
            final String name = new String(object.objectKey(), java.nio.charset.StandardCharsets.UTF_8);
            assertTrue(name.matches("[A-Z]+-(index|chunk)-[0-9]+-[0-9]+"));
            try {
                final Path file = root.resolve(name);
                assertTrue(Files.size(file) <= maximumBytes);
                return Files.readAllBytes(file);
            } catch (IOException failure) {
                throw new UncheckedIOException(failure);
            }
        }
    }

    private static byte[] pauseLane(
            DelayShard applier, DestinationLaneId lane, KafkaSourcePosition position, long retryUntil)
            throws Exception {
        final var before = applier.getLane(lane);
        final var target = new LaneControlTarget(lane.bytes(), before.laneIncarnation(), before.laneControlVersion());
        final var ref = new ControlRef(bytes(32, 29), bytes(32, 30), 1);
        final var author = AuthorIdentity.control(bytes(32, 31), bytes(32, 32), bytes(32, 33));
        final var reason = new ControlReason(ControlReasonKind.OPERATOR_REQUEST, null, null);
        final int pause = 8;
        final byte[] branch = CanonicalProtobuf.message(out -> {
            CanonicalProtobuf.bytes(out, 1, target.canonicalBytes());
            CanonicalProtobuf.bytes(out, 2, reason.canonicalBytes());
        });
        final byte[] body = CanonicalProtobuf.message(out -> {
            CanonicalProtobuf.bytes(out, 1, new ShardSubject(position.shardId()).canonicalBytes());
            CanonicalProtobuf.uint32(out, 2, SystemMutationType.APPLY_SHARD_CONTROL.wireValue());
            CanonicalProtobuf.int64(out, 3, retryUntil);
            CanonicalProtobuf.bytes(out, 10, ref.canonicalBytes());
            CanonicalProtobuf.uint32(out, 11, pause);
            CanonicalProtobuf.uint32(out, 12, 1);
            CanonicalProtobuf.bytes(out, 13, bytes(32, 34));
            CanonicalProtobuf.int64(out, 14, before.laneControlVersion());
            CanonicalProtobuf.bytes(
                    out, 15, CanonicalProtobuf.message(payload -> CanonicalProtobuf.bytes(payload, pause, branch)));
        });
        final var key = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        final var command = SystemMutation.signed(
                position.shardId(),
                SystemMutationType.APPLY_SHARD_CONTROL,
                retryUntil,
                ref.logicalOperationIdentity(pause),
                body,
                author.canonicalBytes(),
                1,
                key.getPrivate());
        assertEquals(
                StableCode.OK,
                applier.applySystemMutation(command, position, key.getPublic()).stableCode());
        return command.encodeFrame();
    }

    /** Supplies only this test's exact view and Lane mapping. External custody and conservation remain unavailable. */
    private static class MissingMessageNoFuture implements LegacyMigrationBundle.Held {
        private final LegacyCheckpointStateInventory.CompleteView view;
        private final PreparedCommand command;
        private final SourcePosition source;
        private final byte[] frameSha256;
        private final List<LegacyMigrationBundle.LaneMapping> mappings;
        private final long retained;
        private boolean open = true;
        private int messageChecks;

        private MissingMessageNoFuture(
                LegacyCheckpointStateInventory.CompleteView view,
                PreparedCommand command,
                SourcePosition source,
                byte[] frameSha256,
                List<LegacyMigrationBundle.LaneMapping> mappings,
                long retained) {
            this.view = view;
            this.command = command;
            this.source = source;
            this.frameSha256 = frameSha256;
            this.mappings = List.copyOf(mappings);
            this.retained = retained;
        }

        @Override
        public void requireCurrent() {
            assertTrue(open);
        }

        @Override
        public long retainedBytes() {
            return retained;
        }

        @Override
        public TargetQuotaMutation baseline(LegacyCheckpointStateInventory.CompleteView actual) {
            assertTrue(view == actual);
            return new TargetQuotaMutation(view.manifest().shardMutationSequence(), source, frameSha256);
        }

        @Override
        public List<LegacyMigrationBundle.LaneMapping> mappings() {
            return mappings;
        }

        @Override
        public List<LegacyMigrationBundle.ExternalRecord> externalRecords() {
            return List.of();
        }

        @Override
        public void requireClosedWriterDomain(
                LegacyCheckpointStateInventory.CompleteView actual,
                List<LegacyMigrationBundle.LaneMapping> actualMappings) {
            // Model a successful domain-level audit so that the real planner reaches the separate message check.
            assertTrue(view == actual);
            assertEquals(mappings, actualMappings);
        }

        @Override
        public void requireLegacyCustody(
                LegacyCheckpointStateInventory.CompleteView actual,
                List<LegacyMigrationBundle.ExternalRecord> records) {
            throw new LegacyMigrationBundle.AuditUnavailable("no original external custody in this test");
        }

        @Override
        public boolean noFuture(DelayMessageId id, MessageRecord message, ScheduleBinding binding) {
            assertEquals(command.delayMessageId(), id);
            assertEquals(MessageStatus.SCHEDULED, message.status());
            assertArrayEquals(command.canonicalBody(), binding.canonicalBody());
            messageChecks++;
            return false;
        }

        @Override
        public LegacyMigrationBundle.Conversion conversion(
                DelayMessageId id,
                MessageRecord message,
                ScheduleBinding binding,
                LegacyMigrationBundle.LaneMapping candidateMapping) {
            throw new AssertionError("conversion preceded the message noFuture proof");
        }

        @Override
        public LegacyMigrationBundle.ReservationConversion reservation(
                PayloadReservation original,
                ScheduleBinding binding,
                LegacyMigrationBundle.LaneMapping candidateMapping) {
            throw new AssertionError("fixture has no reservation");
        }

        @Override
        public void requireReservationCustody(PayloadReservation original, PayloadReservationReceipt exactReceipt) {
            throw new AssertionError("fixture has no reservation");
        }

        @Override
        public void requireConservation(LegacyMigrationBundle.Material material) {
            throw new LegacyMigrationBundle.AuditUnavailable("no independent conservation proof in this test");
        }

        @Override
        public void requirePrefixEvidence(
                SourceReplayEntry original,
                SourceReplayOutcome outcome,
                LegacyCheckpointStateInventory.LiveView actualAfter) {
            throw new AssertionError("fixture only prepares baseline material");
        }

        @Override
        public CapacityVector retainedLegacyCharge(
                DelayMessageId id, LegacyCheckpointStateInventory.LiveView actualAfter) {
            throw new AssertionError("fixture only prepares baseline material");
        }

        @Override
        public void close() {
            open = false;
        }
    }

    @Test
    void verifiesFormatOneCheckpointIdentityAndLeavesTheImageUnchanged() throws Exception {
        final ShardId shard = new ShardId(RouteIncarnation.random(), 4);
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("store"));
        final Path image = tempDir.resolve("legacy-checkpoint");
        final byte[] checkpointId = bytes(16, 1);
        final KafkaSourcePosition source =
                new KafkaSourcePosition(shard, "legacy-cluster", UUID.randomUUID(), 31, null, 4_000);
        final DelayMessageId retiredMessageId = DelayMessageId.random(shard);
        final RetiredMessageIdentityRecord retired = new RetiredMessageIdentityRecord(
                retiredMessageId, retiredMessageId.routingId().logicalTimestampEpochMs(), 17, source.canonicalBytes());
        final CheckpointManifest manifest;
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shard, resources)) {
            store.write(batch -> {
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_APPLIED_SOURCE_POSITION),
                        source.canonicalBytes());
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_MUTATION_SEQUENCE),
                        Bytes.u64beBits(17));
                final ScheduledFixture scheduled = scheduledFixture(shard, source, "legacy-inventory-lane");
                batch.putValue(
                        ColumnFamily.ID,
                        1,
                        KeyCodec.idMessage(scheduled.messageId()),
                        scheduled.message().encode());
                batch.putValue(
                        ColumnFamily.TIMELINE,
                        1,
                        scheduled.timelineKey(),
                        scheduled.work().canonicalBytes());
                batch.putValue(
                        ColumnFamily.TIMELINE,
                        1,
                        scheduled.expiryKey(),
                        scheduled.work().canonicalBytes());
                batch.putValue(ColumnFamily.ID, 1, KeyCodec.idMessage(retiredMessageId), retired.encode());
            });
            store.createCheckpoint(image, checkpointId);
            manifest = manifestFor(image, shard, store, checkpointId, source);
        }

        final List<CheckpointFileInventory> before = CheckpointFileInventory.collect(image, finiteLimits());
        final LegacyCheckpointImageInspector.ImageProof proof =
                LegacyCheckpointImageInspector.inspect(image, shard, manifest, finiteLimits());
        final List<CheckpointFileInventory> after = CheckpointFileInventory.collect(image, finiteLimits());

        assertEquals(1, proof.metadata().storeFormatVersion());
        assertEquals(shard, proof.metadata().shardId());
        assertEquals(manifest.sourceStoreIncarnation(), proof.metadata().storeIncarnationUuid());
        assertEquals(17, proof.mutationSequence());
        assertEquals(source, proof.appliedSourcePosition());
        assertTrue(Bytes.constantTimeEquals(checkpointId, proof.checkpointId()));
        assertEquals(
                proof.physicalBytes(),
                before.stream().mapToLong(CheckpointFileInventory::length).sum());
        assertFileInventoriesEqual(before, after);

        final LegacyCheckpointStateInventory.Inventory state = LegacyCheckpointStateInventory.inspect(
                image,
                shard,
                manifest,
                finiteLimits(),
                new LegacyCheckpointStateInventory.ReadLimits(1_000, 1 << 20, 60_000_000_000L));
        assertEquals(1, state.messageStatuses().get(MessageStatus.SCHEDULED));
        assertRecoveryInstallIsOnlyNonRuntimeBlocker(state, source);
        assertEquals(1, state.retiredMessageIdentities());
        assertEquals(
                1,
                state.messageDispositions()
                        .get(LegacyCheckpointStateInventory.MessageDisposition.CANDIDATE_PENDING_FULL_AUDIT));
        assertTrue(state.recordsByFamily().get(ColumnFamily.ID) > 0);
        assertEquals(
                state.scannedRecords(),
                state.recordsByFamily().values().stream()
                        .mapToLong(Long::longValue)
                        .sum());
        assertTrue(state.scannedBytes() > 0);
        assertTrue(state.chargedBytes() >= state.scannedBytes());
        assertThrows(
                ReadIncompleteException.class,
                () -> LegacyCheckpointStateInventory.inspect(
                        image,
                        shard,
                        manifest,
                        finiteLimits(),
                        new LegacyCheckpointStateInventory.ReadLimits(1, 1 << 20, 60_000_000_000L)));
    }

    @Test
    void opensWritableReplayOnlyOnAnIsolatedCopyAndRemovesItAfterNativeClose() throws Exception {
        final ShardId shard = new ShardId(RouteIncarnation.random(), 14);
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("replay-copy-store"));
        final Path image = tempDir.resolve("replay-copy-checkpoint");
        final byte[] checkpointId = bytes(16, 16);
        final KafkaSourcePosition source =
                new KafkaSourcePosition(shard, "legacy-cluster", UUID.randomUUID(), 31, null, 4_000);
        final CheckpointManifest manifest;
        final Path activePointer = config.rootPath()
                .resolve("shards")
                .resolve(shard.routeIncarnation().uuid().toString())
                .resolve(Integer.toUnsignedString(shard.partition()))
                .resolve("ACTIVE");
        final List<CheckpointFileInventory> sourceFiles;
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shard, resources)) {
            store.write(batch -> {
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_APPLIED_SOURCE_POSITION),
                        source.canonicalBytes());
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_MUTATION_SEQUENCE),
                        Bytes.u64beBits(3));
            });
            store.createCheckpoint(image, checkpointId);
            manifest = manifestFor(image, shard, store, checkpointId, source);
            sourceFiles = CheckpointFileInventory.collect(image, finiteLimits());
            final byte[] activeBefore = Files.readAllBytes(activePointer);
            final int registeredStores = resources.registeredPhysicalUsageSources();
            Path workspace;
            try (ShardStore.LegacyCheckpointReplayCopy replayCopy = ShardStore.openLegacyCheckpointReplayCopy(
                    config, shard, resources, image, manifest, finiteLimits())) {
                final ShardStore copy = replayCopy.store();
                workspace = copy.dbPath().getParent();
                assertEquals(shard, copy.shardId());
                assertArrayEquals(store.metadata().dbIdentity(), copy.metadata().dbIdentity());
                assertEquals(
                        store.metadata().storeIncarnationUuid(), copy.metadata().storeIncarnationUuid());
                assertEquals(manifest.sourceStoreIncarnation(), copy.metadata().storeIncarnationUuid());
                assertEquals(source, copy.appliedShardLogPosition());
                assertFalse(Files.exists(workspace.resolve("ACTIVE")));
                assertEquals(
                        registeredStores + 1,
                        resources.registeredPhysicalUsageSources(),
                        "the private replay DB must remain included in physical resource accounting");

                final byte[] scratchKey = KeyCodec.idMessage(DelayMessageId.random(shard));
                final byte[] scratchPayload = Bytes.utf8("private replay mutation");
                copy.write(batch -> batch.putValue(ColumnFamily.ID, 1, scratchKey, scratchPayload));
                assertArrayEquals(
                        scratchPayload,
                        copy.getValue(ColumnFamily.ID, scratchKey, 1).payload());
                assertArrayEquals(activeBefore, Files.readAllBytes(activePointer));
            }
            assertFalse(Files.exists(workspace));
            assertEquals(registeredStores, resources.registeredPhysicalUsageSources());
            assertFileInventoriesEqual(sourceFiles, CheckpointFileInventory.collect(image, finiteLimits()));
        }
    }

    @Test
    void replaysLegacyTailOnlyThroughTheProtectedCutAndBlocksWhenBudgetStopsEarly() throws Exception {
        final ShardId shard = new ShardId(RouteIncarnation.random(), 15);
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("tail-replay-store"));
        final Path image = tempDir.resolve("tail-replay-checkpoint");
        final byte[] checkpointId = bytes(16, 17);
        final UUID topicId = UUID.randomUUID();
        final KafkaSourcePosition checkpointPosition =
                new KafkaSourcePosition(shard, "legacy-tail-cluster", topicId, 31, null, 4_000);
        final KafkaSourcePosition firstTail =
                new KafkaSourcePosition(shard, "legacy-tail-cluster", topicId, 32, null, 4_100);
        final KafkaSourcePosition cutPosition =
                new KafkaSourcePosition(shard, "legacy-tail-cluster", topicId, 33, null, 4_200);
        final KafkaSourcePosition afterCut =
                new KafkaSourcePosition(shard, "legacy-tail-cluster", topicId, 34, null, 4_300);
        final CheckpointManifest manifest;
        final Path activePointer = config.rootPath()
                .resolve("shards")
                .resolve(shard.routeIncarnation().uuid().toString())
                .resolve(Integer.toUnsignedString(shard.partition()))
                .resolve("ACTIVE");
        final SourceAssignment assignment = new SourceAssignment(
                shard, bytes(32, 61), 1, new KafkaActivationBarrier(shard, "legacy-tail-cluster", topicId, 0));
        final SourceRecordConsumer.CheckpointCut protectedCut = new SourceRecordConsumer.CheckpointCut() {
            @Override
            public com.nereusstream.delay.protocol.SourcePosition position() {
                return cutPosition;
            }

            @Override
            public void requireCurrent() {
                // This fixture represents a still-valid source-side cut capability.
            }
        };
        final List<SourceReplayEntry> sourceEntries = List.of(
                new SourceReplayRecord(
                        PreparedCommand.cancel(shard, DelayMessageId.random(shard), 0, 10_000), firstTail, null, null),
                new SourceReplayRecord(
                        PreparedCommand.cancel(shard, DelayMessageId.random(shard), 0, 10_000),
                        cutPosition,
                        null,
                        null),
                new SourceReplayRecord(
                        PreparedCommand.cancel(shard, DelayMessageId.random(shard), 0, 10_000), afterCut, null, null));
        final var verificationKeys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        final List<CheckpointFileInventory> filesBefore;
        final byte[] activeBefore;

        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore original = ShardStore.open(config, shard, resources)) {
            original.write(batch -> {
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_APPLIED_SOURCE_POSITION),
                        checkpointPosition.canonicalBytes());
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_MUTATION_SEQUENCE),
                        Bytes.u64beBits(0));
            });
            original.createCheckpoint(image, checkpointId);
            manifest = manifestFor(image, shard, original, checkpointId, checkpointPosition);
            filesBefore = CheckpointFileInventory.collect(image, finiteLimits());
            activeBefore = Files.readAllBytes(activePointer);

            final AtomicInteger exactIteratorReads = new AtomicInteger();
            final Iterator<SourceReplayEntry> exactCursor = trackedCursor(sourceEntries, exactIteratorReads);
            try (ShardStore.LegacyCheckpointReplayCopy replayCopy = ShardStore.openLegacyCheckpointReplayCopy(
                    config, shard, resources, image, manifest, finiteLimits())) {
                final LegacyCheckpointTailReplayer.Result result = LegacyCheckpointTailReplayer.replay(
                        replayCopy,
                        assignment,
                        SourceReplaySuccessor.strictKafka(),
                        protectedCut,
                        exactCursor,
                        store -> new DelayShard(store, DelayShardConfig.defaults()),
                        verificationKeys.getPublic(),
                        () -> 5_000,
                        new ReplayTurnBudget(8, 1 << 20, 60_000_000_000L));
                assertEquals(LegacyCheckpointTailReplayer.Status.EXACT_CUT_REACHED, result.status());
                assertEquals(LegacyCheckpointTailReplayer.BlockReason.NONE, result.blockReason());
                assertEquals(2, result.recordsApplied());
                assertEquals(2, result.commandsApplied());
                assertEquals(0, result.systemMutationsApplied());
                assertEquals(cutPosition, result.appliedThrough());
                assertEquals(2, exactIteratorReads.get());
                assertEquals(checkpointPosition, original.appliedShardLogPosition());
            }

            final AtomicInteger boundedIteratorReads = new AtomicInteger();
            final Iterator<SourceReplayEntry> boundedCursor = trackedCursor(sourceEntries, boundedIteratorReads);
            try (ShardStore.LegacyCheckpointReplayCopy replayCopy = ShardStore.openLegacyCheckpointReplayCopy(
                    config, shard, resources, image, manifest, finiteLimits())) {
                final LegacyCheckpointTailReplayer.Result result = LegacyCheckpointTailReplayer.replay(
                        replayCopy,
                        assignment,
                        SourceReplaySuccessor.strictKafka(),
                        protectedCut,
                        boundedCursor,
                        store -> new DelayShard(store, DelayShardConfig.defaults()),
                        verificationKeys.getPublic(),
                        () -> 5_000,
                        new ReplayTurnBudget(1, 1 << 20, 60_000_000_000L));
                assertEquals(LegacyCheckpointTailReplayer.Status.BLOCKED, result.status());
                assertEquals(LegacyCheckpointTailReplayer.BlockReason.REPLAY_BUDGET_EXHAUSTED, result.blockReason());
                assertEquals(1, result.recordsApplied());
                assertEquals(firstTail, result.appliedThrough());
                assertTrue(boundedIteratorReads.get() <= 2);
            }

            assertEquals(checkpointPosition, original.appliedShardLogPosition());
            assertArrayEquals(activeBefore, Files.readAllBytes(activePointer));
            assertFileInventoriesEqual(filesBefore, CheckpointFileInventory.collect(image, finiteLimits()));
        }
    }

    private static Iterator<SourceReplayEntry> trackedCursor(
            final List<SourceReplayEntry> entries, final AtomicInteger nextCalls) {
        final Iterator<SourceReplayEntry> iterator = new Iterator<>() {
            private int index;

            @Override
            public boolean hasNext() {
                return index < entries.size();
            }

            @Override
            public SourceReplayEntry next() {
                nextCalls.incrementAndGet();
                return entries.get(index++);
            }
        };
        return iterator;
    }

    @Test
    void rejectsAnImageThatChangesAfterItsManifestWasCaptured() throws Exception {
        final ShardId shard = new ShardId(RouteIncarnation.random(), 5);
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("changed-store"));
        final Path image = tempDir.resolve("changed-checkpoint");
        final byte[] checkpointId = bytes(16, 2);
        final KafkaSourcePosition source =
                new KafkaSourcePosition(shard, "legacy-cluster", UUID.randomUUID(), 31, null, 4_000);
        final CheckpointManifest manifest;
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shard, resources)) {
            store.write(batch -> batch.putValue(
                    ColumnFamily.META,
                    ShardStore.META_FIXED_VALUE_TYPE,
                    KeyCodec.metaFixed(ShardStore.META_APPLIED_SOURCE_POSITION),
                    source.canonicalBytes()));
            store.createCheckpoint(image, checkpointId);
            manifest = manifestFor(image, shard, store, checkpointId, source);
        }

        Files.writeString(image.resolve("unexpected-migration-input"), "changed");
        final IllegalArgumentException failure = assertThrows(
                IllegalArgumentException.class,
                () -> LegacyCheckpointImageInspector.inspect(image, shard, manifest, finiteLimits()));
        assertTrue(failure.getMessage().contains("physical files"));
    }

    @Test
    void rejectsMalformedMessageStateWithoutChangingTheCheckpoint() throws Exception {
        final ShardId shard = new ShardId(RouteIncarnation.random(), 6);
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("malformed-store"));
        final Path image = tempDir.resolve("malformed-checkpoint");
        final byte[] checkpointId = bytes(16, 3);
        final KafkaSourcePosition source =
                new KafkaSourcePosition(shard, "legacy-cluster", UUID.randomUUID(), 31, null, 4_000);
        final CheckpointManifest manifest;
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shard, resources)) {
            store.write(batch -> {
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_APPLIED_SOURCE_POSITION),
                        source.canonicalBytes());
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_MUTATION_SEQUENCE),
                        Bytes.u64beBits(1));
                batch.putValue(
                        ColumnFamily.ID,
                        1,
                        KeyCodec.idMessage(DelayMessageId.random(shard)),
                        Bytes.utf8("malformed-message-record"));
            });
            store.createCheckpoint(image, checkpointId);
            manifest = manifestFor(image, shard, store, checkpointId, source);
        }

        final List<CheckpointFileInventory> before = CheckpointFileInventory.collect(image, finiteLimits());
        final IllegalArgumentException malformed = assertThrows(
                IllegalArgumentException.class,
                () -> LegacyCheckpointStateInventory.inspect(
                        image,
                        shard,
                        manifest,
                        finiteLimits(),
                        new LegacyCheckpointStateInventory.ReadLimits(1_000, 1 << 20, 60_000_000_000L)));
        assertTrue(malformed.getMessage().contains("unsupported message record version"));
        final List<CheckpointFileInventory> after = CheckpointFileInventory.collect(image, finiteLimits());
        assertFileInventoriesEqual(before, after);
    }

    @Test
    void reportsMissingScheduledExpiryIndexAsAStableSourceBoundConflict() throws Exception {
        final ShardId shard = new ShardId(RouteIncarnation.random(), 7);
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("missing-index-store"));
        final Path image = tempDir.resolve("missing-index-checkpoint");
        final byte[] checkpointId = bytes(16, 4);
        final KafkaSourcePosition source =
                new KafkaSourcePosition(shard, "legacy-cluster", UUID.randomUUID(), 31, null, 4_000);
        final ScheduledFixture scheduled = scheduledFixture(shard, source, "missing-index-lane");
        final CheckpointManifest manifest;
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shard, resources)) {
            store.write(batch -> {
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_APPLIED_SOURCE_POSITION),
                        source.canonicalBytes());
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_MUTATION_SEQUENCE),
                        Bytes.u64beBits(1));
                batch.putValue(
                        ColumnFamily.ID,
                        1,
                        KeyCodec.idMessage(scheduled.messageId()),
                        scheduled.message().encode());
                batch.putValue(
                        ColumnFamily.TIMELINE,
                        1,
                        scheduled.timelineKey(),
                        scheduled.work().canonicalBytes());
            });
            store.createCheckpoint(image, checkpointId);
            manifest = manifestFor(image, shard, store, checkpointId, source);
        }

        final LegacyCheckpointStateInventory.Inventory inventory = LegacyCheckpointStateInventory.inspect(
                image,
                shard,
                manifest,
                finiteLimits(),
                new LegacyCheckpointStateInventory.ReadLimits(1_000, 1 << 20, 60_000_000_000L));
        assertConflictCountExcludingRuntimeMetadata(inventory, 2);
        final LegacyCheckpointStateInventory.Conflict conflict = inventory.conflicts().stream()
                .filter(item -> item.reason() == LegacyCheckpointStateInventory.ConflictReason.EXPIRY_INDEX_MISSING)
                .findFirst()
                .orElseThrow();
        assertEquals(LegacyCheckpointStateInventory.ConflictReason.EXPIRY_INDEX_MISSING, conflict.reason());
        assertEquals("MESSAGE", conflict.recordKind());
        assertTrue(Bytes.constantTimeEquals(
                Bytes.sha256(KeyCodec.idMessage(scheduled.messageId())), conflict.oldKeyDigest()));
        assertTrue(Bytes.constantTimeEquals(source.canonicalBytes(), conflict.sourcePosition()));
    }

    @Test
    void reportsMalformedTerminalGenerationKeyAsAStableConflict() throws Exception {
        final ShardId shard = new ShardId(RouteIncarnation.random(), 7);
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("malformed-terminal-key-store"));
        final Path image = tempDir.resolve("malformed-terminal-key-checkpoint");
        final byte[] checkpointId = bytes(16, 24);
        final KafkaSourcePosition source =
                new KafkaSourcePosition(shard, "legacy-cluster", UUID.randomUUID(), 31, null, 4_000);
        final ScheduledFixture scheduled = scheduledFixture(shard, source, "malformed-terminal-key-lane");
        final byte[] malformedKey = new byte[] {1, 1, 1};
        final CheckpointManifest manifest;
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shard, resources)) {
            store.write(batch -> {
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_APPLIED_SOURCE_POSITION),
                        source.canonicalBytes());
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_MUTATION_SEQUENCE),
                        Bytes.u64beBits(1));
                batch.putValue(
                        ColumnFamily.ID,
                        1,
                        KeyCodec.idMessage(scheduled.messageId()),
                        scheduled.message().encode());
                batch.putValue(
                        ColumnFamily.TIMELINE,
                        1,
                        scheduled.timelineKey(),
                        scheduled.work().canonicalBytes());
                batch.putValue(
                        ColumnFamily.TIMELINE,
                        1,
                        scheduled.expiryKey(),
                        scheduled.work().canonicalBytes());
                batch.put(ColumnFamily.TERMINAL, malformedKey, Bytes.utf8("malformed terminal key"));
            });
            store.createCheckpoint(image, checkpointId);
            manifest = manifestFor(image, shard, store, checkpointId, source);
        }

        final LegacyCheckpointStateInventory.Inventory inventory = LegacyCheckpointStateInventory.inspect(
                image,
                shard,
                manifest,
                finiteLimits(),
                new LegacyCheckpointStateInventory.ReadLimits(1_000, 1 << 20, 60_000_000_000L));
        assertConflictCountExcludingRuntimeMetadata(inventory, 2);
        final LegacyCheckpointStateInventory.Conflict conflict = inventory.conflicts().stream()
                .filter(item -> item.reason()
                        == LegacyCheckpointStateInventory.ConflictReason.TERMINAL_GENERATION_KEY_MALFORMED)
                .findFirst()
                .orElseThrow();
        assertEquals(
                LegacyCheckpointStateInventory.ConflictReason.TERMINAL_GENERATION_KEY_MALFORMED, conflict.reason());
        assertEquals("TERMINAL", conflict.recordKind());
        assertTrue(Bytes.constantTimeEquals(Bytes.sha256(malformedKey), conflict.oldKeyDigest()));
        assertTrue(Bytes.constantTimeEquals(source.canonicalBytes(), conflict.sourcePosition()));
    }

    @Test
    void reportsMalformedMessageKeysAsStableConflictsAndContinuesInventory() throws Exception {
        final ShardId shard = new ShardId(RouteIncarnation.random(), 8);
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("malformed-message-key-store"));
        final Path image = tempDir.resolve("malformed-message-key-checkpoint");
        final byte[] checkpointId = bytes(16, 25);
        final KafkaSourcePosition source =
                new KafkaSourcePosition(shard, "legacy-cluster", UUID.randomUUID(), 31, null, 4_000);
        final ScheduledFixture scheduled = scheduledFixture(shard, source, "malformed-message-key-lane");
        final byte[] malformedLengthKey = new byte[] {1, 1, 1};
        final byte[] malformedIdentityKey = new byte[2 + DelayMessageId.LENGTH];
        malformedIdentityKey[0] = 1;
        malformedIdentityKey[1] = 1;
        final CheckpointManifest manifest;
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shard, resources)) {
            store.write(batch -> {
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_APPLIED_SOURCE_POSITION),
                        source.canonicalBytes());
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_MUTATION_SEQUENCE),
                        Bytes.u64beBits(1));
                batch.putValue(
                        ColumnFamily.ID,
                        1,
                        KeyCodec.idMessage(scheduled.messageId()),
                        scheduled.message().encode());
                batch.putValue(
                        ColumnFamily.TIMELINE,
                        1,
                        scheduled.timelineKey(),
                        scheduled.work().canonicalBytes());
                batch.putValue(
                        ColumnFamily.TIMELINE,
                        1,
                        scheduled.expiryKey(),
                        scheduled.work().canonicalBytes());
                batch.put(ColumnFamily.ID, malformedLengthKey, Bytes.utf8("malformed message key length"));
                batch.put(ColumnFamily.ID, malformedIdentityKey, Bytes.utf8("malformed message identity"));
            });
            store.createCheckpoint(image, checkpointId);
            manifest = manifestFor(image, shard, store, checkpointId, source);
        }

        final LegacyCheckpointStateInventory.Inventory inventory = LegacyCheckpointStateInventory.inspect(
                image,
                shard,
                manifest,
                finiteLimits(),
                new LegacyCheckpointStateInventory.ReadLimits(1_000, 1 << 20, 60_000_000_000L));
        assertEquals(1, inventory.messageStatuses().get(MessageStatus.SCHEDULED));
        assertConflictCountExcludingRuntimeMetadata(inventory, 3);
        for (byte[] malformedKey : List.of(malformedLengthKey, malformedIdentityKey)) {
            final LegacyCheckpointStateInventory.Conflict conflict = inventory.conflicts().stream()
                    .filter(item -> Bytes.constantTimeEquals(Bytes.sha256(malformedKey), item.oldKeyDigest()))
                    .findFirst()
                    .orElseThrow();
            assertEquals(LegacyCheckpointStateInventory.ConflictReason.MESSAGE_KEY_MALFORMED, conflict.reason());
            assertEquals("MESSAGE", conflict.recordKind());
            assertTrue(Bytes.constantTimeEquals(source.canonicalBytes(), conflict.sourcePosition()));
        }
    }

    @Test
    void reportsMalformedLaneKeysAndValuesAsStableConflictsAndContinuesInventory() throws Exception {
        final ShardId shard = new ShardId(RouteIncarnation.random(), 9);
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("malformed-lane-store"));
        final Path image = tempDir.resolve("malformed-lane-checkpoint");
        final byte[] checkpointId = bytes(16, 26);
        final KafkaSourcePosition source =
                new KafkaSourcePosition(shard, "legacy-cluster", UUID.randomUUID(), 31, null, 4_000);
        final ScheduledFixture scheduled = scheduledFixture(shard, source, "malformed-lane-value");
        final byte[] malformedKey = new byte[] {2, 1, 1};
        final byte[] malformedRecordKey = KeyCodec.metaLane(scheduled.message().laneId());
        final CheckpointManifest manifest;
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shard, resources)) {
            store.write(batch -> {
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_APPLIED_SOURCE_POSITION),
                        source.canonicalBytes());
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_MUTATION_SEQUENCE),
                        Bytes.u64beBits(1));
                batch.putValue(
                        ColumnFamily.ID,
                        1,
                        KeyCodec.idMessage(scheduled.messageId()),
                        scheduled.message().encode());
                batch.putValue(
                        ColumnFamily.TIMELINE,
                        1,
                        scheduled.timelineKey(),
                        scheduled.work().canonicalBytes());
                batch.putValue(
                        ColumnFamily.TIMELINE,
                        1,
                        scheduled.expiryKey(),
                        scheduled.work().canonicalBytes());
                batch.put(ColumnFamily.META, malformedKey, Bytes.utf8("malformed Lane key"));
                batch.put(ColumnFamily.META, malformedRecordKey, Bytes.utf8("malformed Lane envelope"));
            });
            store.createCheckpoint(image, checkpointId);
            manifest = manifestFor(image, shard, store, checkpointId, source);
        }

        final LegacyCheckpointStateInventory.Inventory inventory = LegacyCheckpointStateInventory.inspect(
                image,
                shard,
                manifest,
                finiteLimits(),
                new LegacyCheckpointStateInventory.ReadLimits(1_000, 1 << 20, 60_000_000_000L));
        assertEquals(1, inventory.messageStatuses().get(MessageStatus.SCHEDULED));
        assertConflictCountExcludingRuntimeMetadata(inventory, 3);
        final LegacyCheckpointStateInventory.Conflict malformedKeyConflict = inventory.conflicts().stream()
                .filter(item -> Bytes.constantTimeEquals(Bytes.sha256(malformedKey), item.oldKeyDigest()))
                .findFirst()
                .orElseThrow();
        assertEquals(LegacyCheckpointStateInventory.ConflictReason.LANE_KEY_MALFORMED, malformedKeyConflict.reason());
        assertEquals("LANE", malformedKeyConflict.recordKind());
        assertTrue(Bytes.constantTimeEquals(source.canonicalBytes(), malformedKeyConflict.sourcePosition()));
        final LegacyCheckpointStateInventory.Conflict malformedRecordConflict = inventory.conflicts().stream()
                .filter(item -> Bytes.constantTimeEquals(Bytes.sha256(malformedRecordKey), item.oldKeyDigest()))
                .findFirst()
                .orElseThrow();
        assertEquals(
                LegacyCheckpointStateInventory.ConflictReason.LANE_RECORD_MALFORMED, malformedRecordConflict.reason());
        assertEquals("LANE", malformedRecordConflict.recordKind());
        assertTrue(Bytes.constantTimeEquals(source.canonicalBytes(), malformedRecordConflict.sourcePosition()));
    }

    @Test
    void reportsMalformedClaimSequenceMetadataAndContinuesInventory() throws Exception {
        final ShardId shard = new ShardId(RouteIncarnation.random(), 10);
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("malformed-claim-sequence-store"));
        final Path malformedEnvelopeImage = tempDir.resolve("malformed-claim-sequence-envelope-checkpoint");
        final Path malformedPayloadImage = tempDir.resolve("malformed-claim-sequence-payload-checkpoint");
        final byte[] checkpointId = bytes(16, 28);
        final byte[] secondCheckpointId = bytes(16, 29);
        final byte[] claimSequenceKey = KeyCodec.metaFixed(ShardStore.META_CLAIM_SEQUENCE);
        final KafkaSourcePosition source =
                new KafkaSourcePosition(shard, "legacy-cluster", UUID.randomUUID(), 31, null, 4_000);
        final ScheduledFixture scheduled = scheduledFixture(shard, source, "malformed-claim-sequence-lane");
        final CheckpointManifest malformedEnvelopeManifest;
        final CheckpointManifest malformedPayloadManifest;
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shard, resources)) {
            store.write(batch -> {
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_APPLIED_SOURCE_POSITION),
                        source.canonicalBytes());
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_MUTATION_SEQUENCE),
                        Bytes.u64beBits(1));
                batch.putValue(
                        ColumnFamily.ID,
                        1,
                        KeyCodec.idMessage(scheduled.messageId()),
                        scheduled.message().encode());
                batch.putValue(
                        ColumnFamily.TIMELINE,
                        1,
                        scheduled.timelineKey(),
                        scheduled.work().canonicalBytes());
                batch.putValue(
                        ColumnFamily.TIMELINE,
                        1,
                        scheduled.expiryKey(),
                        scheduled.work().canonicalBytes());
                batch.put(ColumnFamily.META, claimSequenceKey, Bytes.utf8("malformed sequence envelope"));
            });
            store.createCheckpoint(malformedEnvelopeImage, checkpointId);
            malformedEnvelopeManifest = manifestFor(malformedEnvelopeImage, shard, store, checkpointId, source);
            store.write(batch -> {
                batch.putValue(ColumnFamily.META, 1, claimSequenceKey, Bytes.u32be(7));
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_MUTATION_SEQUENCE),
                        Bytes.u64beBits(2));
            });
            store.createCheckpoint(malformedPayloadImage, secondCheckpointId);
            malformedPayloadManifest = manifestFor(malformedPayloadImage, shard, store, secondCheckpointId, source);
        }

        for (ExpectedCheckpoint checkpoint : List.of(
                new ExpectedCheckpoint(malformedEnvelopeImage, malformedEnvelopeManifest),
                new ExpectedCheckpoint(malformedPayloadImage, malformedPayloadManifest))) {
            final LegacyCheckpointStateInventory.Inventory inventory = LegacyCheckpointStateInventory.inspect(
                    checkpoint.image(),
                    shard,
                    checkpoint.manifest(),
                    finiteLimits(),
                    new LegacyCheckpointStateInventory.ReadLimits(1_000, 1 << 20, 60_000_000_000L));
            assertEquals(1, inventory.messageStatuses().get(MessageStatus.SCHEDULED));
            assertConflictCountExcludingRuntimeMetadata(inventory, 2);
            final LegacyCheckpointStateInventory.Conflict malformedSequence = inventory.conflicts().stream()
                    .filter(item -> Bytes.constantTimeEquals(Bytes.sha256(claimSequenceKey), item.oldKeyDigest()))
                    .findFirst()
                    .orElseThrow();
            assertEquals("CLAIM_SEQUENCE", malformedSequence.recordKind());
            assertEquals(
                    LegacyCheckpointStateInventory.ConflictReason.CLAIM_SEQUENCE_METADATA_MALFORMED,
                    malformedSequence.reason());
            assertTrue(Bytes.constantTimeEquals(source.canonicalBytes(), malformedSequence.sourcePosition()));
            assertTrue(inventory.conflicts().stream()
                    .anyMatch(item ->
                            item.reason() == LegacyCheckpointStateInventory.ConflictReason.LEGACY_NAMESPACE_UNAUDITED));
            assertFalse(inventory.conflicts().stream()
                    .anyMatch(item -> item.reason()
                            == LegacyCheckpointStateInventory.ConflictReason
                                    .CLAIM_SEQUENCE_AFTER_CHECKPOINT_HIGH_WATER));
        }
    }

    @Test
    void reportsUnauditedLegacyNamespacesAndUnknownKeysAndContinuesInventory() throws Exception {
        final ShardId shard = new ShardId(RouteIncarnation.random(), 10);
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("unaudited-namespace-store"));
        final Path image = tempDir.resolve("unaudited-namespace-checkpoint");
        final byte[] checkpointId = bytes(16, 27);
        final KafkaSourcePosition source =
                new KafkaSourcePosition(shard, "legacy-cluster", UUID.randomUUID(), 31, null, 4_000);
        final ScheduledFixture scheduled = scheduledFixture(shard, source, "unaudited-namespace-lane");
        final byte[] reservationKey = KeyCodec.idReservation(bytes(32, 31));
        final byte[] bindingKey = KeyCodec.idScheduleBinding(scheduled.messageId());
        final byte[] readyKey =
                KeyCodec.timelineReady(5_000, scheduled.message().laneId(), 1);
        final byte[] dedupeKey = KeyCodec.dedupeSystemMutation(bytes(32, 32));
        final byte[] unknownDedupeKey = new byte[] {(byte) 0x7f, 1};
        final byte[] dlqExportKey = KeyCodec.terminalDlqExport(bytes(32, 33));
        final byte[] gcKey = KeyCodec.gcTask(6_000, (byte) 1, bytes(32, 34), 1);
        final byte[] quotaKey = KeyCodec.metaQuota(1);
        final byte[] schedulerKey = KeyCodec.metaScheduler(1);
        final byte[] controlMetadataKey = KeyCodec.metaFixed(10);
        final CheckpointManifest manifest;
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shard, resources)) {
            store.write(batch -> {
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_APPLIED_SOURCE_POSITION),
                        source.canonicalBytes());
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_MUTATION_SEQUENCE),
                        Bytes.u64beBits(1));
                batch.putValue(
                        ColumnFamily.ID,
                        1,
                        KeyCodec.idMessage(scheduled.messageId()),
                        scheduled.message().encode());
                batch.putValue(
                        ColumnFamily.TIMELINE,
                        1,
                        scheduled.timelineKey(),
                        scheduled.work().canonicalBytes());
                batch.putValue(
                        ColumnFamily.TIMELINE,
                        1,
                        scheduled.expiryKey(),
                        scheduled.work().canonicalBytes());
                batch.put(ColumnFamily.ID, reservationKey, Bytes.utf8("opaque reservation"));
                batch.put(ColumnFamily.ID, bindingKey, Bytes.utf8("opaque binding"));
                batch.put(ColumnFamily.TIMELINE, readyKey, Bytes.utf8("opaque READY projection"));
                batch.put(ColumnFamily.DEDUPE, dedupeKey, Bytes.utf8("opaque dedupe record"));
                batch.put(ColumnFamily.DEDUPE, unknownDedupeKey, Bytes.utf8("unknown dedupe key"));
                batch.put(ColumnFamily.TERMINAL, dlqExportKey, Bytes.utf8("opaque DLQ export"));
                batch.put(ColumnFamily.GC, gcKey, Bytes.utf8("opaque GC task"));
                batch.put(ColumnFamily.META, quotaKey, Bytes.utf8("opaque quota projection"));
                batch.put(ColumnFamily.META, schedulerKey, Bytes.utf8("opaque scheduler state"));
                batch.putValue(ColumnFamily.META, 1, controlMetadataKey, Bytes.utf8("opaque control snapshot"));
            });
            store.recordLastIngressFenceProofId(bytes(32, 40));
            store.createCheckpoint(image, checkpointId);
            manifest = manifestFor(image, shard, store, checkpointId, source);
        }

        final LegacyCheckpointStateInventory.Inventory inventory = LegacyCheckpointStateInventory.inspect(
                image,
                shard,
                manifest,
                finiteLimits(),
                new LegacyCheckpointStateInventory.ReadLimits(1_000, 1 << 20, 60_000_000_000L));
        assertEquals(1, inventory.messageStatuses().get(MessageStatus.SCHEDULED));
        final List<ExpectedLegacyBlocker> expected = List.of(
                new ExpectedLegacyBlocker(
                        reservationKey,
                        "RESERVATION",
                        LegacyCheckpointStateInventory.ConflictReason.LEGACY_NAMESPACE_UNAUDITED),
                new ExpectedLegacyBlocker(
                        bindingKey,
                        "SCHEDULE_BINDING",
                        LegacyCheckpointStateInventory.ConflictReason.LEGACY_NAMESPACE_UNAUDITED),
                new ExpectedLegacyBlocker(
                        readyKey, "READY", LegacyCheckpointStateInventory.ConflictReason.LEGACY_NAMESPACE_UNAUDITED),
                new ExpectedLegacyBlocker(
                        dedupeKey, "DEDUPE", LegacyCheckpointStateInventory.ConflictReason.LEGACY_NAMESPACE_UNAUDITED),
                new ExpectedLegacyBlocker(
                        unknownDedupeKey,
                        "LEGACY_DEDUPE_KEY",
                        LegacyCheckpointStateInventory.ConflictReason.LEGACY_KEY_KIND_UNRECOGNIZED),
                new ExpectedLegacyBlocker(
                        dlqExportKey,
                        "DLQ_EXPORT",
                        LegacyCheckpointStateInventory.ConflictReason.LEGACY_NAMESPACE_UNAUDITED),
                new ExpectedLegacyBlocker(
                        gcKey, "GC", LegacyCheckpointStateInventory.ConflictReason.LEGACY_NAMESPACE_UNAUDITED),
                new ExpectedLegacyBlocker(
                        quotaKey, "QUOTA", LegacyCheckpointStateInventory.ConflictReason.LEGACY_NAMESPACE_UNAUDITED),
                new ExpectedLegacyBlocker(
                        schedulerKey,
                        "SCHEDULER",
                        LegacyCheckpointStateInventory.ConflictReason.LEGACY_NAMESPACE_UNAUDITED),
                new ExpectedLegacyBlocker(
                        controlMetadataKey,
                        "CONTROL_METADATA",
                        LegacyCheckpointStateInventory.ConflictReason.LEGACY_CONTROL_METADATA_UNAUDITED),
                new ExpectedLegacyBlocker(
                        KeyCodec.metaRecovery(4),
                        "RECOVERY_METADATA",
                        LegacyCheckpointStateInventory.ConflictReason.LEGACY_NAMESPACE_UNAUDITED),
                new ExpectedLegacyBlocker(
                        KeyCodec.metaFixed(6),
                        "RUNTIME_METADATA",
                        LegacyCheckpointStateInventory.ConflictReason.LEGACY_NAMESPACE_UNAUDITED),
                new ExpectedLegacyBlocker(
                        KeyCodec.metaFixed(4),
                        "RUNTIME_METADATA",
                        LegacyCheckpointStateInventory.ConflictReason.LEGACY_NAMESPACE_UNAUDITED),
                new ExpectedLegacyBlocker(
                        KeyCodec.metaFixed(8),
                        "RUNTIME_METADATA",
                        LegacyCheckpointStateInventory.ConflictReason.LEGACY_NAMESPACE_UNAUDITED),
                new ExpectedLegacyBlocker(
                        KeyCodec.metaFixed(9),
                        "RUNTIME_METADATA",
                        LegacyCheckpointStateInventory.ConflictReason.LEGACY_NAMESPACE_UNAUDITED));
        assertEquals(expected.size(), inventory.conflicts().size());
        for (ExpectedLegacyBlocker blocker : expected) {
            final LegacyCheckpointStateInventory.Conflict actual = inventory.conflicts().stream()
                    .filter(item -> Bytes.constantTimeEquals(Bytes.sha256(blocker.key()), item.oldKeyDigest()))
                    .findFirst()
                    .orElseThrow();
            assertEquals(blocker.recordKind(), actual.recordKind());
            assertEquals(blocker.reason(), actual.reason());
            assertTrue(Bytes.constantTimeEquals(source.canonicalBytes(), actual.sourcePosition()));
        }
    }

    @Test
    void reportsMalformedFixedRuntimeMetadataAndContinuesInventory() throws Exception {
        final ShardId shard = new ShardId(RouteIncarnation.random(), 11);
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("malformed-runtime-inventory"));
        final Path image = tempDir.resolve("malformed-runtime-inventory-checkpoint");
        final byte[] checkpointId = bytes(16, 41);
        final KafkaSourcePosition source =
                new KafkaSourcePosition(shard, "legacy-cluster", UUID.randomUUID(), 31, null, 4_000);
        final ScheduledFixture scheduled = scheduledFixture(shard, source, "malformed-runtime-inventory-lane");
        final CheckpointManifest manifest;
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shard, resources)) {
            store.write(batch -> {
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_APPLIED_SOURCE_POSITION),
                        source.canonicalBytes());
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_MUTATION_SEQUENCE),
                        Bytes.u64beBits(1));
                batch.putValue(
                        ColumnFamily.ID,
                        1,
                        KeyCodec.idMessage(scheduled.messageId()),
                        scheduled.message().encode());
                batch.putValue(
                        ColumnFamily.TIMELINE,
                        1,
                        scheduled.timelineKey(),
                        scheduled.work().canonicalBytes());
                batch.putValue(
                        ColumnFamily.TIMELINE,
                        1,
                        scheduled.expiryKey(),
                        scheduled.work().canonicalBytes());
            });
            store.createCheckpoint(image, checkpointId);
            overwriteCheckpointMetadata(
                    image,
                    Map.of(
                            4, ValueEnvelope.encode(1, new byte[] {(byte) 0x80}),
                            6, ValueEnvelope.encode(1, new byte[] {0x0a, 0}),
                            8, ValueEnvelope.encode(1, new byte[Long.BYTES - 1]),
                            9, ValueEnvelope.encode(1, new byte[] {2})));
            manifest = manifestFor(image, shard, store, checkpointId, source);
        }

        final LegacyCheckpointStateInventory.Inventory inventory = LegacyCheckpointStateInventory.inspect(
                image,
                shard,
                manifest,
                finiteLimits(),
                new LegacyCheckpointStateInventory.ReadLimits(1_000, 1 << 20, 60_000_000_000L));
        assertEquals(1, inventory.messageStatuses().get(MessageStatus.SCHEDULED));
        for (int fixedKind : List.of(4, 6, 8, 9)) {
            final byte[] key = KeyCodec.metaFixed(fixedKind);
            final List<LegacyCheckpointStateInventory.Conflict> matching = inventory.conflicts().stream()
                    .filter(item -> Bytes.constantTimeEquals(Bytes.sha256(key), item.oldKeyDigest()))
                    .toList();
            assertEquals(1, matching.size(), "one conflict for fixed META kind " + fixedKind);
            assertEquals("RUNTIME_METADATA", matching.get(0).recordKind());
            assertEquals(
                    LegacyCheckpointStateInventory.ConflictReason.RUNTIME_METADATA_MALFORMED,
                    matching.get(0).reason());
            assertTrue(Bytes.constantTimeEquals(
                    source.canonicalBytes(), matching.get(0).sourcePosition()));
        }
    }

    @Test
    void acceptsLegacyTimelinePointersForScheduledCheckpointMessages() throws Exception {
        final ShardId shard = new ShardId(RouteIncarnation.random(), 7);
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("legacy-timeline-store"));
        final Path image = tempDir.resolve("legacy-timeline-checkpoint");
        final byte[] checkpointId = bytes(16, 6);
        final KafkaSourcePosition source =
                new KafkaSourcePosition(shard, "legacy-cluster", UUID.randomUUID(), 31, null, 4_000);
        final ScheduledFixture scheduled = scheduledFixture(shard, source, "legacy-timeline-lane");
        final byte[] legacyPointer =
                new TimelineEntry(scheduled.messageId(), scheduled.message().generation()).encode();
        final CheckpointManifest manifest;
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shard, resources)) {
            store.write(batch -> {
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_APPLIED_SOURCE_POSITION),
                        source.canonicalBytes());
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_MUTATION_SEQUENCE),
                        Bytes.u64beBits(1));
                batch.putValue(
                        ColumnFamily.ID,
                        1,
                        KeyCodec.idMessage(scheduled.messageId()),
                        scheduled.message().encode());
                batch.putValue(ColumnFamily.TIMELINE, 1, scheduled.timelineKey(), legacyPointer);
                batch.putValue(ColumnFamily.TIMELINE, 1, scheduled.expiryKey(), legacyPointer);
            });
            store.createCheckpoint(image, checkpointId);
            manifest = manifestFor(image, shard, store, checkpointId, source);
        }

        final LegacyCheckpointStateInventory.Inventory inventory = LegacyCheckpointStateInventory.inspect(
                image,
                shard,
                manifest,
                finiteLimits(),
                new LegacyCheckpointStateInventory.ReadLimits(1_000, 1 << 20, 60_000_000_000L));
        assertRecoveryInstallIsOnlyNonRuntimeBlocker(inventory, source);
        assertEquals(1, inventory.messageStatuses().get(MessageStatus.SCHEDULED));
    }

    @Test
    void reportsOrphanedTimelineIndexForCurrentScheduledMessage() throws Exception {
        final ShardId shard = new ShardId(RouteIncarnation.random(), 10);
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("orphan-timeline-store"));
        final Path image = tempDir.resolve("orphan-timeline-checkpoint");
        final byte[] checkpointId = bytes(16, 21);
        final KafkaSourcePosition source =
                new KafkaSourcePosition(shard, "legacy-cluster", UUID.randomUUID(), 31, null, 4_000);
        final ScheduledFixture scheduled = scheduledFixture(shard, source, "orphan-timeline-lane");
        final byte[] orphanKey = KeyCodec.timelineDue(
                scheduled.message().laneId(),
                5_001,
                source.sourceOrderToken(),
                scheduled.messageId(),
                scheduled.message().generation());
        final CheckpointManifest manifest;
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shard, resources)) {
            store.write(batch -> {
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_APPLIED_SOURCE_POSITION),
                        source.canonicalBytes());
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_MUTATION_SEQUENCE),
                        Bytes.u64beBits(1));
                batch.putValue(
                        ColumnFamily.ID,
                        1,
                        KeyCodec.idMessage(scheduled.messageId()),
                        scheduled.message().encode());
                batch.putValue(
                        ColumnFamily.TIMELINE,
                        1,
                        scheduled.timelineKey(),
                        scheduled.work().canonicalBytes());
                batch.putValue(
                        ColumnFamily.TIMELINE,
                        1,
                        scheduled.expiryKey(),
                        scheduled.work().canonicalBytes());
                batch.putValue(
                        ColumnFamily.TIMELINE, 1, orphanKey, scheduled.work().canonicalBytes());
            });
            store.createCheckpoint(image, checkpointId);
            manifest = manifestFor(image, shard, store, checkpointId, source);
        }

        final LegacyCheckpointStateInventory.Inventory inventory = LegacyCheckpointStateInventory.inspect(
                image,
                shard,
                manifest,
                finiteLimits(),
                new LegacyCheckpointStateInventory.ReadLimits(1_000, 1 << 20, 60_000_000_000L));
        assertConflictCountExcludingRuntimeMetadata(inventory, 2);
        final LegacyCheckpointStateInventory.Conflict conflict = inventory.conflicts().stream()
                .filter(item ->
                        item.reason() == LegacyCheckpointStateInventory.ConflictReason.TIMELINE_INDEX_ORPHANED_OR_STALE)
                .findFirst()
                .orElseThrow();
        assertEquals(LegacyCheckpointStateInventory.ConflictReason.TIMELINE_INDEX_ORPHANED_OR_STALE, conflict.reason());
        assertEquals("TIMELINE", conflict.recordKind());
        assertTrue(Bytes.constantTimeEquals(Bytes.sha256(orphanKey), conflict.oldKeyDigest()));
        assertTrue(Bytes.constantTimeEquals(source.canonicalBytes(), conflict.sourcePosition()));
    }

    @Test
    void checksAttemptObligationsAndFindsOnlyUnreferencedInflightLedgers() throws Exception {
        final ShardId shard = new ShardId(RouteIncarnation.random(), 8);
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("uncertain-retry-store"));
        final Path image = tempDir.resolve("uncertain-retry-checkpoint");
        final byte[] checkpointId = bytes(16, 5);
        final KafkaSourcePosition source =
                new KafkaSourcePosition(shard, "legacy-cluster", UUID.randomUUID(), 31, null, 4_000);
        final UncertainRetryFixture present = uncertainRetryFixture(shard, source, "uncertain-retry-present", 40);
        final KafkaSourcePosition missingSource =
                new KafkaSourcePosition(shard, "legacy-cluster", source.nativeTopicUuid(), 32, null, 4_001);
        final UncertainRetryFixture missing =
                uncertainRetryFixture(shard, missingSource, "uncertain-retry-missing", 60);
        final KafkaSourcePosition terminalSource =
                new KafkaSourcePosition(shard, "legacy-cluster", source.nativeTopicUuid(), 33, null, 4_002);
        final UncertainRetryFixture terminal =
                uncertainRetryFixture(shard, terminalSource, "uncertain-retry-terminal", 80);
        final KafkaSourcePosition orphanSource =
                new KafkaSourcePosition(shard, "legacy-cluster", source.nativeTopicUuid(), 37, null, 4_006);
        final UncertainRetryFixture orphan = uncertainRetryFixture(shard, orphanSource, "uncertain-retry-orphan", 100);
        final KafkaSourcePosition missingTerminalSource =
                new KafkaSourcePosition(shard, "legacy-cluster", source.nativeTopicUuid(), 35, null, 4_004);
        final ScheduledFixture missingTerminal =
                scheduledFixture(shard, missingTerminalSource, "terminal-without-summary");
        final GenerationRuntimeIndex publishedRuntime = GenerationRuntimeIndex.none(
                GenerationAggregateState.PUBLISHED, List.of(terminal.attempt().obligationRef()), 1, 0, false, 2);
        final MessageRecord terminalMessage = MessageRecord.current(
                MessageStatus.PUBLISHED,
                1,
                2,
                terminal.scheduled().message().deliverAtEpochMs(),
                terminal.scheduled().message().expireAtEpochMs(),
                terminal.scheduled().message().retryEligibilityAtEpochMs(),
                terminal.scheduled().message().laneId(),
                OrderingMode.BEST_EFFORT,
                NativeDeliveryPolicy.FORBID,
                Bytes.utf8("terminal-payload"),
                terminalSource.canonicalBytes(),
                null,
                terminal.scheduled().message().earliestNativeCandidateAtEpochMs(),
                publishedRuntime);
        final GenerationRuntimeIndex canceledRuntime =
                GenerationRuntimeIndex.none(GenerationAggregateState.CANCELED, List.of(), 1, 0, false, 2);
        final MessageRecord canceledWithoutSummary = MessageRecord.current(
                MessageStatus.CANCELED,
                1,
                2,
                missingTerminal.message().deliverAtEpochMs(),
                missingTerminal.message().expireAtEpochMs(),
                missingTerminal.message().retryEligibilityAtEpochMs(),
                missingTerminal.message().laneId(),
                OrderingMode.BEST_EFFORT,
                NativeDeliveryPolicy.FORBID,
                Bytes.utf8("canceled-payload"),
                missingTerminalSource.canonicalBytes(),
                null,
                missingTerminal.message().earliestNativeCandidateAtEpochMs(),
                canceledRuntime);
        final KafkaSourcePosition mismatchedTerminalSource =
                new KafkaSourcePosition(shard, "legacy-cluster", source.nativeTopicUuid(), 36, null, 4_005);
        final KafkaSourcePosition futureRetiredSource = orphanSource;
        final DelayMessageId futureRetiredMessageId = DelayMessageId.random(shard);
        final RetiredMessageIdentityRecord futureRetired = new RetiredMessageIdentityRecord(
                futureRetiredMessageId,
                futureRetiredMessageId.routingId().logicalTimestampEpochMs(),
                3,
                futureRetiredSource.canonicalBytes());
        final DelayMessageId terminalBeyondCutMessageId = DelayMessageId.random(shard);
        final TerminalGenerationRecord terminalBeyondCut = new TerminalGenerationRecord(
                terminalBeyondCutMessageId,
                0,
                MessageStatus.CANCELED,
                StableCode.CANCELED,
                1,
                futureRetiredSource.canonicalBytes(),
                false,
                List.of());
        final ScheduledFixture mismatchedTerminal =
                scheduledFixture(shard, mismatchedTerminalSource, "terminal-summary-mismatch");
        final GenerationRuntimeIndex mismatchedPublishedRuntime =
                GenerationRuntimeIndex.none(GenerationAggregateState.PUBLISHED, List.of(), 1, 0, false, 2);
        final MessageRecord mismatchedPublishedMessage = MessageRecord.current(
                MessageStatus.PUBLISHED,
                1,
                2,
                mismatchedTerminal.message().deliverAtEpochMs(),
                mismatchedTerminal.message().expireAtEpochMs(),
                mismatchedTerminal.message().retryEligibilityAtEpochMs(),
                mismatchedTerminal.message().laneId(),
                OrderingMode.BEST_EFFORT,
                NativeDeliveryPolicy.FORBID,
                Bytes.utf8("mismatched-terminal-payload"),
                mismatchedTerminalSource.canonicalBytes(),
                null,
                mismatchedTerminal.message().earliestNativeCandidateAtEpochMs(),
                mismatchedPublishedRuntime);
        final TerminalGenerationRecord mismatchedTerminalSummary = new TerminalGenerationRecord(
                mismatchedTerminal.messageId(),
                1,
                MessageStatus.PUBLISHED,
                StableCode.ALREADY_PUBLISHED,
                2,
                mismatchedTerminalSource.canonicalBytes(),
                true,
                List.of());
        final TerminalGenerationRecord terminalSummary = new TerminalGenerationRecord(
                terminal.scheduled().messageId(),
                1,
                MessageStatus.PUBLISHED,
                StableCode.ALREADY_PUBLISHED,
                2,
                terminalSource.canonicalBytes(),
                false,
                List.of(terminal.attempt().obligationRef()));
        final CheckpointManifest manifest;
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shard, resources)) {
            store.write(batch -> {
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_APPLIED_SOURCE_POSITION),
                        mismatchedTerminalSource.canonicalBytes());
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_MUTATION_SEQUENCE),
                        Bytes.u64beBits(2));
                putUncertainRetry(batch, present);
                putUncertainRetry(batch, missing);
                batch.putValue(
                        ColumnFamily.ID,
                        1,
                        KeyCodec.idMessage(terminal.scheduled().messageId()),
                        terminalMessage.encode());
                batch.putValue(
                        ColumnFamily.ID,
                        1,
                        KeyCodec.idMessage(missingTerminal.messageId()),
                        canceledWithoutSummary.encode());
                batch.putValue(
                        ColumnFamily.ID,
                        1,
                        KeyCodec.idMessage(mismatchedTerminal.messageId()),
                        mismatchedPublishedMessage.encode());
                batch.putValue(ColumnFamily.ID, 1, KeyCodec.idMessage(futureRetiredMessageId), futureRetired.encode());
                batch.putValue(
                        ColumnFamily.TERMINAL,
                        1,
                        KeyCodec.terminalGeneration(terminal.scheduled().messageId(), 1),
                        terminalSummary.encode());
                batch.putValue(
                        ColumnFamily.TERMINAL,
                        1,
                        KeyCodec.terminalGeneration(mismatchedTerminal.messageId(), 1),
                        mismatchedTerminalSummary.encode());
                batch.putValue(
                        ColumnFamily.TERMINAL,
                        1,
                        KeyCodec.terminalGeneration(terminalBeyondCutMessageId, 0),
                        terminalBeyondCut.encode());
                batch.putValue(
                        ColumnFamily.INFLIGHT,
                        PublishAttemptLedger.VALUE_TYPE,
                        present.attempt().encodedKey(),
                        present.attempt().encode());
                batch.putValue(
                        ColumnFamily.INFLIGHT,
                        PublishAttemptLedger.VALUE_TYPE,
                        terminal.attempt().encodedKey(),
                        terminal.attempt().encode());
                batch.putValue(
                        ColumnFamily.INFLIGHT,
                        PublishAttemptLedger.VALUE_TYPE,
                        orphan.attempt().encodedKey(),
                        orphan.attempt().encode());
            });
            store.createCheckpoint(image, checkpointId);
            manifest = manifestFor(image, shard, store, checkpointId, mismatchedTerminalSource);
        }

        final LegacyCheckpointStateInventory.Inventory inventory = LegacyCheckpointStateInventory.inspect(
                image,
                shard,
                manifest,
                finiteLimits(),
                new LegacyCheckpointStateInventory.ReadLimits(1_000, 1 << 20, 60_000_000_000L));

        assertEquals(
                2,
                inventory
                        .messageDispositions()
                        .get(LegacyCheckpointStateInventory.MessageDisposition.BLOCKED_PENDING_OLD_SEND_RECOVERY));
        assertEquals(
                2,
                inventory.conflicts().stream()
                        .filter(conflict -> conflict.reason()
                                == LegacyCheckpointStateInventory.ConflictReason.SCHEDULED_REQUIRES_OLD_SEND_RECOVERY)
                        .count());
        final LegacyCheckpointStateInventory.Conflict missingLedger = inventory.conflicts().stream()
                .filter(conflict ->
                        conflict.reason() == LegacyCheckpointStateInventory.ConflictReason.ATTEMPT_OBLIGATION_MISSING)
                .findFirst()
                .orElseThrow();
        assertTrue(Bytes.constantTimeEquals(
                Bytes.sha256(KeyCodec.idMessage(missing.scheduled().messageId())), missingLedger.oldKeyDigest()));
        assertEquals("MESSAGE", missingLedger.recordKind());
        assertTrue(Bytes.constantTimeEquals(missingSource.canonicalBytes(), missingLedger.sourcePosition()));
        final LegacyCheckpointStateInventory.Conflict orphanLedger = inventory.conflicts().stream()
                .filter(conflict ->
                        conflict.reason() == LegacyCheckpointStateInventory.ConflictReason.ATTEMPT_LEDGER_UNREFERENCED)
                .findFirst()
                .orElseThrow();
        assertEquals("ATTEMPT", orphanLedger.recordKind());
        assertTrue(Bytes.constantTimeEquals(Bytes.sha256(orphan.attempt().encodedKey()), orphanLedger.oldKeyDigest()));
        assertTrue(Bytes.constantTimeEquals(orphanSource.canonicalBytes(), orphanLedger.sourcePosition()));
        final LegacyCheckpointStateInventory.Conflict futureAttemptConflict = inventory.conflicts().stream()
                .filter(conflict -> conflict.reason()
                        == LegacyCheckpointStateInventory.ConflictReason.ATTEMPT_SOURCE_AFTER_CHECKPOINT)
                .findFirst()
                .orElseThrow();
        assertEquals("ATTEMPT", futureAttemptConflict.recordKind());
        assertTrue(Bytes.constantTimeEquals(
                Bytes.sha256(orphan.attempt().encodedKey()), futureAttemptConflict.oldKeyDigest()));
        assertTrue(Bytes.constantTimeEquals(orphanSource.canonicalBytes(), futureAttemptConflict.sourcePosition()));
        final LegacyCheckpointStateInventory.Conflict missingTerminalSummary = inventory.conflicts().stream()
                .filter(conflict ->
                        conflict.reason() == LegacyCheckpointStateInventory.ConflictReason.TERMINAL_SUMMARY_MISSING)
                .findFirst()
                .orElseThrow();
        assertEquals("MESSAGE", missingTerminalSummary.recordKind());
        assertTrue(Bytes.constantTimeEquals(
                Bytes.sha256(KeyCodec.idMessage(missingTerminal.messageId())), missingTerminalSummary.oldKeyDigest()));
        assertTrue(Bytes.constantTimeEquals(
                missingTerminalSource.canonicalBytes(), missingTerminalSummary.sourcePosition()));
        final LegacyCheckpointStateInventory.Conflict terminalMismatch = inventory.conflicts().stream()
                .filter(conflict -> conflict.reason()
                        == LegacyCheckpointStateInventory.ConflictReason.TERMINAL_SUMMARY_VALUE_MISMATCH)
                .findFirst()
                .orElseThrow();
        assertEquals("TERMINAL", terminalMismatch.recordKind());
        assertTrue(Bytes.constantTimeEquals(
                Bytes.sha256(KeyCodec.terminalGeneration(mismatchedTerminal.messageId(), 1)),
                terminalMismatch.oldKeyDigest()));
        assertTrue(
                Bytes.constantTimeEquals(mismatchedTerminalSource.canonicalBytes(), terminalMismatch.sourcePosition()));
        assertEquals(1, inventory.retiredMessageIdentities());
        final LegacyCheckpointStateInventory.Conflict futureRetiredSourceConflict = inventory.conflicts().stream()
                .filter(conflict -> conflict.reason()
                        == LegacyCheckpointStateInventory.ConflictReason.RETIRED_IDENTITY_SOURCE_AFTER_CHECKPOINT)
                .findFirst()
                .orElseThrow();
        final LegacyCheckpointStateInventory.Conflict futureRetiredSequenceConflict = inventory.conflicts().stream()
                .filter(conflict -> conflict.reason()
                        == LegacyCheckpointStateInventory.ConflictReason.RETIRED_IDENTITY_SEQUENCE_AFTER_CHECKPOINT)
                .findFirst()
                .orElseThrow();
        assertEquals("MESSAGE", futureRetiredSourceConflict.recordKind());
        assertTrue(Bytes.constantTimeEquals(
                Bytes.sha256(KeyCodec.idMessage(futureRetiredMessageId)), futureRetiredSourceConflict.oldKeyDigest()));
        assertTrue(Bytes.constantTimeEquals(
                futureRetiredSource.canonicalBytes(), futureRetiredSourceConflict.sourcePosition()));
        assertEquals("MESSAGE", futureRetiredSequenceConflict.recordKind());
        assertTrue(Bytes.constantTimeEquals(
                Bytes.sha256(KeyCodec.idMessage(futureRetiredMessageId)),
                futureRetiredSequenceConflict.oldKeyDigest()));
        assertTrue(Bytes.constantTimeEquals(
                futureRetiredSource.canonicalBytes(), futureRetiredSequenceConflict.sourcePosition()));
        final LegacyCheckpointStateInventory.Conflict terminalSourceConflict = inventory.conflicts().stream()
                .filter(conflict -> conflict.reason()
                        == LegacyCheckpointStateInventory.ConflictReason.TERMINAL_SOURCE_AFTER_CHECKPOINT)
                .findFirst()
                .orElseThrow();
        assertEquals("TERMINAL", terminalSourceConflict.recordKind());
        assertTrue(Bytes.constantTimeEquals(
                Bytes.sha256(KeyCodec.terminalGeneration(terminalBeyondCutMessageId, 0)),
                terminalSourceConflict.oldKeyDigest()));
        assertTrue(Bytes.constantTimeEquals(
                futureRetiredSource.canonicalBytes(), terminalSourceConflict.sourcePosition()));
        assertConflictCountExcludingRuntimeMetadata(inventory, 14);
    }

    @Test
    void messageDispositionsKeepUnresolvedAndTerminalObligationsInTheLegacyDomain() {
        assertEquals(
                LegacyCheckpointStateInventory.MessageDisposition.BLOCKED_PENDING_CLAIM_RECONCILIATION,
                LegacyCheckpointStateInventory.dispositionForStatus(MessageStatus.CLAIMED));
        assertEquals(
                LegacyCheckpointStateInventory.MessageDisposition.PRESERVE_OLD_SEND_RECOVERY,
                LegacyCheckpointStateInventory.dispositionForStatus(MessageStatus.UNCERTAIN));
        assertEquals(
                LegacyCheckpointStateInventory.MessageDisposition.PRESERVE_BROKER_RESPONSIBILITY,
                LegacyCheckpointStateInventory.dispositionForStatus(MessageStatus.HANDED_OFF));
        assertEquals(
                LegacyCheckpointStateInventory.MessageDisposition.PRESERVE_TERMINAL_AND_REFERENCES,
                LegacyCheckpointStateInventory.dispositionForStatus(MessageStatus.PUBLISHED));
    }

    @Test
    void reportsCanonicalAdmissionAttemptIdentityMismatch() throws Exception {
        final ShardId shard = new ShardId(RouteIncarnation.random(), 9);
        final ShardStoreConfig config = ShardStoreConfig.defaults(tempDir.resolve("admission-join-store"));
        final Path matchingImage = tempDir.resolve("admission-join-matching-checkpoint");
        final Path mismatchedImage = tempDir.resolve("admission-join-mismatched-checkpoint");
        final byte[] matchingCheckpointId = bytes(16, 6);
        final byte[] mismatchedCheckpointId = bytes(16, 7);
        final UUID sourceTopic = UUID.randomUUID();
        final KafkaSourcePosition source =
                new KafkaSourcePosition(shard, "legacy-cluster", sourceTopic, 41, null, 4_010);
        final KafkaSourcePosition malformedSource =
                new KafkaSourcePosition(shard, "legacy-cluster", sourceTopic, 42, null, 4_011);
        final UncertainRetryFixture matching =
                canonicalUncertainRetryFixture(shard, source, "canonical-admission-join", 120);
        final UncertainRetryFixture opaqueMalformedBase =
                uncertainRetryFixture(shard, malformedSource, "malformed-admission-join", 124);
        final PublishAttemptLedger malformedAttempt = PublishAttemptLedger.publishing(
                        opaqueMalformedBase.attempt().delayMessageId(),
                        opaqueMalformedBase.attempt().generation(),
                        opaqueMalformedBase.attempt().publishAttemptId(),
                        opaqueMalformedBase.attempt().claimId(),
                        opaqueMalformedBase.attempt().ownerEpoch(),
                        opaqueMalformedBase.attempt().attemptNo(),
                        opaqueMalformedBase.attempt().laneId(),
                        opaqueMalformedBase.attempt().laneIncarnation(),
                        opaqueMalformedBase.attempt().ownerIdentity(),
                        opaqueMalformedBase.attempt().storeIncarnation(),
                        opaqueMalformedBase.attempt().preparedPublishHash(),
                        new byte[] {0x0a},
                        opaqueMalformedBase.attempt().sourcePosition())
                .withUnknownOutcome(
                        opaqueMalformedBase.attempt().outcomeBytes(),
                        opaqueMalformedBase.attempt().evidenceBytes(),
                        opaqueMalformedBase.attempt().sourcePosition());
        final UncertainRetryFixture malformed = new UncertainRetryFixture(
                opaqueMalformedBase.scheduled(),
                opaqueMalformedBase.message(),
                opaqueMalformedBase.work(),
                malformedAttempt);
        final PublishAttemptLedger original = matching.attempt();
        final PublishAttemptLedger mismatchedAttempt = PublishAttemptLedger.publishing(
                        original.delayMessageId(),
                        original.generation(),
                        original.publishAttemptId(),
                        bytes(32, 240),
                        original.ownerEpoch(),
                        original.attemptNo(),
                        original.laneId(),
                        original.laneIncarnation(),
                        original.ownerIdentity(),
                        original.storeIncarnation(),
                        original.preparedPublishHash(),
                        original.admissionBytes(),
                        original.sourcePosition())
                .withUnknownOutcome(original.outcomeBytes(), original.evidenceBytes(), original.sourcePosition());
        assertTrue(Bytes.constantTimeEquals(
                original.obligationRef().canonicalBytes(),
                mismatchedAttempt.obligationRef().canonicalBytes()));
        final UncertainRetryFixture mismatched =
                new UncertainRetryFixture(matching.scheduled(), matching.message(), matching.work(), mismatchedAttempt);
        final CheckpointManifest matchingManifest;
        final CheckpointManifest mismatchedManifest;
        try (SharedRocksDbResources resources = new SharedRocksDbResources(config);
                ShardStore store = ShardStore.open(config, shard, resources)) {
            store.write(batch -> {
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_APPLIED_SOURCE_POSITION),
                        malformedSource.canonicalBytes());
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_MUTATION_SEQUENCE),
                        Bytes.u64beBits(1));
                putUncertainRetry(batch, mismatched);
                putUncertainRetry(batch, malformed);
                batch.putValue(
                        ColumnFamily.INFLIGHT,
                        PublishAttemptLedger.VALUE_TYPE,
                        original.encodedKey(),
                        original.encode());
                batch.putValue(
                        ColumnFamily.INFLIGHT,
                        PublishAttemptLedger.VALUE_TYPE,
                        malformedAttempt.encodedKey(),
                        malformedAttempt.encode());
            });
            store.createCheckpoint(matchingImage, matchingCheckpointId);
            matchingManifest = manifestFor(matchingImage, shard, store, matchingCheckpointId, malformedSource);
            store.write(batch -> {
                batch.putValue(
                        ColumnFamily.META,
                        ShardStore.META_FIXED_VALUE_TYPE,
                        KeyCodec.metaFixed(ShardStore.META_MUTATION_SEQUENCE),
                        Bytes.u64beBits(2));
                batch.putValue(
                        ColumnFamily.INFLIGHT,
                        PublishAttemptLedger.VALUE_TYPE,
                        mismatchedAttempt.encodedKey(),
                        mismatchedAttempt.encode());
            });
            store.createCheckpoint(mismatchedImage, mismatchedCheckpointId);
            mismatchedManifest = manifestFor(mismatchedImage, shard, store, mismatchedCheckpointId, malformedSource);
        }

        final LegacyCheckpointStateInventory.Inventory matchingInventory = LegacyCheckpointStateInventory.inspect(
                matchingImage,
                shard,
                matchingManifest,
                finiteLimits(),
                new LegacyCheckpointStateInventory.ReadLimits(1_000, 1 << 20, 60_000_000_000L));
        assertEquals(
                0,
                matchingInventory.conflicts().stream()
                        .filter(conflict -> conflict.reason()
                                == LegacyCheckpointStateInventory.ConflictReason.ATTEMPT_ADMISSION_LEDGER_MISMATCH)
                        .count());
        assertEquals(
                1,
                matchingInventory.conflicts().stream()
                        .filter(conflict -> conflict.reason()
                                == LegacyCheckpointStateInventory.ConflictReason.ATTEMPT_ADMISSION_MALFORMED)
                        .count());

        final LegacyCheckpointStateInventory.Inventory mismatchedInventory = LegacyCheckpointStateInventory.inspect(
                mismatchedImage,
                shard,
                mismatchedManifest,
                finiteLimits(),
                new LegacyCheckpointStateInventory.ReadLimits(1_000, 1 << 20, 60_000_000_000L));

        final LegacyCheckpointStateInventory.Conflict mismatch = mismatchedInventory.conflicts().stream()
                .filter(conflict -> conflict.reason()
                        == LegacyCheckpointStateInventory.ConflictReason.ATTEMPT_ADMISSION_LEDGER_MISMATCH)
                .findFirst()
                .orElseThrow();
        assertEquals("ATTEMPT", mismatch.recordKind());
        assertTrue(Bytes.constantTimeEquals(Bytes.sha256(mismatchedAttempt.encodedKey()), mismatch.oldKeyDigest()));
        assertTrue(Bytes.constantTimeEquals(source.canonicalBytes(), mismatch.sourcePosition()));
        assertEquals(
                0,
                mismatchedInventory.conflicts().stream()
                        .filter(conflict -> conflict.reason()
                                == LegacyCheckpointStateInventory.ConflictReason.ATTEMPT_OBLIGATION_VALUE_MISMATCH)
                        .count());
        assertEquals(
                1,
                mismatchedInventory.conflicts().stream()
                        .filter(conflict -> conflict.reason()
                                == LegacyCheckpointStateInventory.ConflictReason.ATTEMPT_ADMISSION_MALFORMED)
                        .count());
    }

    private static CheckpointManifest manifestFor(
            final Path image,
            final ShardId shard,
            final ShardStore store,
            final byte[] checkpointId,
            final SourcePosition source) {
        final List<CheckpointManifest.FileEntry> files = CheckpointFileInventory.collect(image).stream()
                .map(file -> new CheckpointManifest.FileEntry(
                        file.name(),
                        file.length(),
                        file.checksum(),
                        Bytes.utf8("legacy/" + file.name()),
                        Bytes.utf8("version-1"),
                        null))
                .toList();
        return new CheckpointManifest(
                checkpointId,
                bytes(16, 11),
                1,
                null,
                null,
                new CheckpointManifest.CreatedBy(bytes(8, 12), bytes(8, 13), 1),
                new CheckpointManifest.CreatedAt(
                        900,
                        1_000,
                        "CERTIFIED_HOST_CLOCK",
                        bytes(8, 14),
                        1,
                        2,
                        3,
                        Bytes.sha256(Bytes.utf8("migration-time")),
                        0,
                        null),
                shard,
                store.metadata().dbIdentity(),
                store.metadata().storeIncarnationUuid(),
                1,
                store.shardMutationSequence(),
                source,
                store.controlSnapshot() == null
                        ? new byte[32]
                        : store.controlSnapshot().snapshotDigest(),
                bytes(32, 15),
                List.of(),
                files);
    }

    private static void overwriteCheckpointMetadata(final Path image, final Map<Integer, byte[]> values)
            throws Exception {
        RocksDB.loadLibrary();
        final List<byte[]> names;
        try (Options listOptions = new Options()) {
            names = RocksDB.listColumnFamilies(listOptions, image.toString());
        }
        final List<ColumnFamilyOptions> columnFamilyOptions =
                names.stream().map(ignored -> new ColumnFamilyOptions()).toList();
        final List<ColumnFamilyDescriptor> descriptors = new ArrayList<>();
        for (int index = 0; index < names.size(); index++) {
            descriptors.add(new ColumnFamilyDescriptor(names.get(index), columnFamilyOptions.get(index)));
        }
        final List<ColumnFamilyHandle> handles = new ArrayList<>();
        try (DBOptions dbOptions = new DBOptions().setCreateIfMissing(false).setCreateMissingColumnFamilies(false);
                RocksDB db = RocksDB.open(dbOptions, image.toString(), descriptors, handles)) {
            final List<String> familyNames = names.stream()
                    .map(name -> new String(name, java.nio.charset.StandardCharsets.UTF_8))
                    .toList();
            final int metaIndex = familyNames.indexOf(ColumnFamily.META.rocksName());
            if (metaIndex < 0) {
                throw new AssertionError("legacy checkpoint is missing the META column family");
            }
            for (Map.Entry<Integer, byte[]> entry : values.entrySet()) {
                db.put(handles.get(metaIndex), KeyCodec.metaFixed(entry.getKey()), entry.getValue());
            }
            try (FlushOptions flushOptions = new FlushOptions().setWaitForFlush(true)) {
                db.flush(flushOptions);
            }
        } finally {
            handles.forEach(ColumnFamilyHandle::close);
            columnFamilyOptions.forEach(ColumnFamilyOptions::close);
        }
    }

    private static CheckpointManifestLimits finiteLimits() {
        return new CheckpointManifestLimits(1_024, 1L << 30, 1L << 28, 4_096, 1 << 20, 256, 4_096);
    }

    private static ScheduledFixture scheduledFixture(
            final ShardId shard, final KafkaSourcePosition source, final String laneTuple) {
        return scheduledFixture(shard, source, laneTuple, 1);
    }

    private static ScheduledFixture scheduledFixture(
            final ShardId shard, final KafkaSourcePosition source, final String laneTuple, final int generation) {
        final DelayMessageId messageId = DelayMessageId.random(shard);
        final DestinationLaneId lane = DestinationLaneId.derive(Bytes.utf8(laneTuple));
        final byte[] timelineKey = KeyCodec.timelineDue(lane, 5_000, source.sourceOrderToken(), messageId, generation);
        final TimelineWorkRef work = TimelineWorkRef.initial(timelineKey, 5_000, 1);
        final GenerationRuntimeIndex runtime =
                GenerationRuntimeIndex.timeline(GenerationAggregateState.SCHEDULED, work, 1);
        final MessageRecord message = MessageRecord.current(
                MessageStatus.SCHEDULED,
                generation,
                1,
                5_000,
                8_000,
                5_000,
                lane,
                OrderingMode.BEST_EFFORT,
                NativeDeliveryPolicy.FORBID,
                Bytes.utf8("payload"),
                source.canonicalBytes(),
                null,
                5_000,
                runtime);
        final byte[] expiryKey = KeyCodec.timelineExpiry(8_000, lane, messageId, generation);
        return new ScheduledFixture(messageId, message, work, timelineKey, expiryKey);
    }

    private static UncertainRetryFixture uncertainRetryFixture(
            final ShardId shard, final KafkaSourcePosition source, final String laneTuple, final int attemptSeed) {
        final ScheduledFixture scheduled = scheduledFixture(shard, source, laneTuple);
        final byte[] attemptId = bytes(32, attemptSeed);
        final PublishAttemptLedger attempt = PublishAttemptLedger.publishing(
                        scheduled.messageId(),
                        1,
                        attemptId,
                        bytes(32, attemptSeed + 1),
                        9,
                        1,
                        scheduled.message().laneId(),
                        bytes(16, attemptSeed + 2),
                        new byte[] {(byte) attemptSeed},
                        bytes(16, attemptSeed + 3),
                        bytes(32, attemptSeed + 4),
                        new byte[] {(byte) (attemptSeed + 5)},
                        source.canonicalBytes())
                .withUnknownOutcome(Bytes.utf8("unknown"), Bytes.utf8("evidence"), source.canonicalBytes());
        return uncertainRetryFixture(scheduled, attempt, source);
    }

    private static UncertainRetryFixture canonicalUncertainRetryFixture(
            final ShardId shard, final KafkaSourcePosition source, final String laneTuple, final int attemptSeed) {
        final ScheduledFixture scheduled = scheduledFixture(shard, source, laneTuple, 0);
        final byte[] laneIncarnation = bytes(16, attemptSeed + 2);
        final PublishAdmissionBodyTest.Fixture bodyFixture = PublishAdmissionBodyTest.Fixture.createForSourceWithLane(
                shard,
                scheduled.messageId(),
                laneIncarnation,
                scheduled.timelineKey(),
                TimelineWorkKind.UNCERTAIN_RETRY.wireValue(),
                2,
                2,
                Bytes.sha256(Bytes.utf8("canonical-admission-obligations")),
                Bytes.sha256(Bytes.utf8("canonical-admission-semantics")),
                scheduled.message().laneId().bytes());
        final PublishAdmissionBody admission = PublishAdmissionBody.decode(bodyFixture.body());
        final PublishAttemptLedger attempt = PublishAttemptLedger.publishing(
                        scheduled.messageId(),
                        admission.generation(),
                        admission.publishAttemptId(),
                        admission.claimId(),
                        OwnerIdentity.decode(admission.ownerIdentity()).ownerEpoch(),
                        admission.descriptor().attemptNo(),
                        new DestinationLaneId(admission.laneId()),
                        admission.laneIncarnation(),
                        admission.ownerIdentity(),
                        admission.storeIncarnation(),
                        admission.preparedPublishHash(),
                        bodyFixture.body(),
                        source.canonicalBytes())
                .withUnknownOutcome(
                        Bytes.utf8("canonical-unknown"), Bytes.utf8("canonical-evidence"), source.canonicalBytes());
        return uncertainRetryFixture(scheduled, attempt, source);
    }

    private static UncertainRetryFixture uncertainRetryFixture(
            final ScheduledFixture scheduled, final PublishAttemptLedger attempt, final KafkaSourcePosition source) {
        final TimelineWorkRef retryWork = new TimelineWorkRef(
                TimelineWorkKind.UNCERTAIN_RETRY,
                scheduled.timelineKey(),
                5_000,
                5_000,
                2,
                2,
                false,
                UncertainRetryAuthority.PINNED_POLICY,
                null,
                null);
        final GenerationRuntimeIndex runtime = GenerationRuntimeIndex.timeline(
                GenerationAggregateState.UNCERTAIN, retryWork, List.of(attempt.obligationRef()), 1, 0, false, 2);
        final MessageRecord message = MessageRecord.current(
                MessageStatus.SCHEDULED,
                scheduled.message().generation(),
                2,
                5_000,
                8_000,
                scheduled.message().laneId(),
                OrderingMode.BEST_EFFORT,
                Bytes.utf8("payload"),
                source.canonicalBytes(),
                null,
                5_000,
                runtime);
        return new UncertainRetryFixture(scheduled, message, retryWork, attempt);
    }

    private static void putUncertainRetry(final ShardStore.Batch batch, final UncertainRetryFixture fixture)
            throws RocksDBException {
        batch.putValue(
                ColumnFamily.ID,
                1,
                KeyCodec.idMessage(fixture.scheduled().messageId()),
                fixture.message().encode());
        batch.putValue(
                ColumnFamily.TIMELINE,
                1,
                fixture.scheduled().timelineKey(),
                fixture.work().canonicalBytes());
        batch.putValue(
                ColumnFamily.TIMELINE,
                1,
                fixture.scheduled().expiryKey(),
                fixture.work().canonicalBytes());
    }

    private record ScheduledFixture(
            DelayMessageId messageId,
            MessageRecord message,
            TimelineWorkRef work,
            byte[] timelineKey,
            byte[] expiryKey) {}

    private record ExpectedLegacyBlocker(
            byte[] key, String recordKind, LegacyCheckpointStateInventory.ConflictReason reason) {}

    private record ExpectedCheckpoint(Path image, CheckpointManifest manifest) {}

    private record UncertainRetryFixture(
            ScheduledFixture scheduled, MessageRecord message, TimelineWorkRef work, PublishAttemptLedger attempt) {}

    private static void assertFileInventoriesEqual(
            final List<CheckpointFileInventory> expected, final List<CheckpointFileInventory> actual) {
        assertEquals(expected.size(), actual.size());
        for (int index = 0; index < expected.size(); index++) {
            assertEquals(expected.get(index).name(), actual.get(index).name());
            assertEquals(expected.get(index).length(), actual.get(index).length());
            assertTrue(Bytes.constantTimeEquals(
                    expected.get(index).checksum(), actual.get(index).checksum()));
        }
    }

    private static void assertRecoveryInstallIsOnlyNonRuntimeBlocker(
            final LegacyCheckpointStateInventory.Inventory inventory, final KafkaSourcePosition source) {
        assertConflictCountExcludingRuntimeMetadata(inventory, 1);
        final LegacyCheckpointStateInventory.Conflict conflict = inventory.conflicts().stream()
                .filter(item -> item.recordKind().equals("RECOVERY_METADATA"))
                .findFirst()
                .orElseThrow();
        assertEquals("RECOVERY_METADATA", conflict.recordKind());
        assertEquals(LegacyCheckpointStateInventory.ConflictReason.LEGACY_NAMESPACE_UNAUDITED, conflict.reason());
        assertTrue(Bytes.constantTimeEquals(Bytes.sha256(KeyCodec.metaRecovery(4)), conflict.oldKeyDigest()));
        assertTrue(Bytes.constantTimeEquals(source.canonicalBytes(), conflict.sourcePosition()));
    }

    private static void assertConflictCountExcludingRuntimeMetadata(
            final LegacyCheckpointStateInventory.Inventory inventory, final long expected) {
        assertEquals(
                expected,
                inventory.conflicts().stream()
                        .filter(conflict -> !conflict.recordKind().equals("RUNTIME_METADATA"))
                        .count());
    }

    private static byte[] bytes(final int length, final int seed) {
        final byte[] value = new byte[length];
        for (int index = 0; index < length; index++) {
            value[index] = (byte) (seed + index);
        }
        return value;
    }
}
