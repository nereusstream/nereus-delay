package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.assertSystemResult;
import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.vector;
import static com.nereusstream.delay.runtime.TargetBaselinePublicationRealKafkaTest.required;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.budget;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.bytes;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.guard;
import static com.nereusstream.delay.runtime.TargetRootCheckpointIntegrationTest.LEDGER;
import static com.nereusstream.delay.runtime.TargetRootCheckpointIntegrationTest.PHYSICAL;
import static com.nereusstream.delay.runtime.TargetRootCheckpointIntegrationTest.QUOTA;
import static com.nereusstream.delay.runtime.TargetRootCheckpointIntegrationTest.SEMANTIC;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.ownership.InMemoryOwnerLeaseStore;
import com.nereusstream.delay.ownership.OxiaOwnerLeaseStore;
import com.nereusstream.delay.ownership.ShardLifecycleState;
import com.nereusstream.delay.ownership.SourceAssignment;
import com.nereusstream.delay.protocol.ArtifactGenerationSet;
import com.nereusstream.delay.protocol.AuthorIdentity;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CanonicalTargetPartition;
import com.nereusstream.delay.protocol.CapacityDimension;
import com.nereusstream.delay.protocol.CheckpointUploadIntent;
import com.nereusstream.delay.protocol.CheckpointUploadState;
import com.nereusstream.delay.protocol.KafkaActivationBarrier;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.OwnerIdentity;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.ProfileKind;
import com.nereusstream.delay.protocol.ProfileRef;
import com.nereusstream.delay.protocol.PulsarSourceLock;
import com.nereusstream.delay.protocol.RecoveryInstallPhase;
import com.nereusstream.delay.protocol.ShardSubject;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.SystemMutationType;
import com.nereusstream.delay.protocol.TargetDispatchCompatibility;
import com.nereusstream.delay.protocol.TargetPublishAdmissionBody;
import com.nereusstream.delay.protocol.TargetQueueState;
import com.nereusstream.delay.protocol.TargetQuotaAttemptBudget;
import com.nereusstream.delay.protocol.TrustedUtcIntervalEvidence;
import com.nereusstream.delay.scheduler.SchedulerBudget;
import com.nereusstream.delay.store.BoundedReadBudget;
import com.nereusstream.delay.store.CheckpointFileInventory;
import com.nereusstream.delay.store.CheckpointManifest;
import com.nereusstream.delay.store.CheckpointUploadIntentStore;
import com.nereusstream.delay.store.ColumnFamily;
import com.nereusstream.delay.store.S3CompatibleCheckpointObjectStoreAdapter;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.TargetCheckpointCandidateTestBridge;
import com.nereusstream.delay.store.TargetCheckpointCandidateWorkClassExecutor;
import com.nereusstream.delay.store.TargetCheckpointControlAuthority;
import com.nereusstream.delay.store.TargetCheckpointDependencies;
import com.nereusstream.delay.store.TargetCheckpointOutcomeAuthority;
import com.nereusstream.delay.store.TargetCheckpointRootVerifier;
import com.nereusstream.delay.store.TargetCheckpointSemanticSnapshot;
import com.nereusstream.delay.store.TargetKeyCodec;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.store.TargetValueEnvelope;
import com.nereusstream.delay.transport.TargetBaselineKafkaBroker;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** One actual delivery and its nonempty archive; deployment/history permissions are explicit test inputs. */
class TargetBaselineCheckpointRealKafkaTest {
    private static final TargetStoreBackend.WriteLimits WRITES = new TargetStoreBackend.WriteLimits(128, 4 << 20);

    @TempDir
    Path directory;

    @Test
    @Tag("real-service")
    void deliveredBaselineMessageRestoresFromRealPublishedNonemptyCheckpoint() throws Exception {
        exerciseCheckpoint(false, false);
    }

    @Test
    @Tag("real-service")
    void pendingNativeAdmissionRestoresWithoutFirstSendAuthority() throws Exception {
        exerciseCheckpoint(true, false);
    }

    @Test
    @Tag("real-service")
    void completedBaselineBudgetBindsManagedFloorAndPin() throws Exception {
        exerciseCheckpoint(false, true);
    }

    private void exerciseCheckpoint(boolean pendingNative, boolean reclaimProtection) throws Exception {
        // Recovery tests require the real object service. The managed Catalog test explicitly uses local objects.
        for (var name : reclaimProtection
                ? List.of("NEREUS_DELAY_OXIA_ENDPOINT")
                : List.of(
                        "NEREUS_DELAY_OXIA_ENDPOINT",
                        "NEREUS_DELAY_MINIO_ENDPOINT",
                        "NEREUS_DELAY_MINIO_BUCKET",
                        "NEREUS_DELAY_MINIO_ACCESS_KEY",
                        "NEREUS_DELAY_MINIO_SECRET_KEY")) {
            if (System.getenv(name) == null || System.getenv(name).isBlank()) {
                throw new IllegalStateException("missing real checkpoint backend " + name);
            }
        }
        TargetBaselinePublicationRealKafkaTest.requireSdk();
        final var identity = new TargetProtocolStoreTestFixture();
        try (var broker = new TargetBaselineKafkaBroker(
                        required("kafkaBootstrap"),
                        required("kafkaSourceTopic"),
                        required("kafkaTargetTopic"),
                        identity.scope.shard());
                var policy = pendingNative
                        ? new TargetNativePublicationTestPolicy(
                                nativeArtifacts(),
                                System.getenv("NEREUS_DELAY_OXIA_ENDPOINT"),
                                System.getenv().getOrDefault("NEREUS_DELAY_OXIA_NAMESPACE", "default"))
                        : null;
                var state = openState(broker, policy)) {
            final var delivered = pendingNative ? null : TargetBaselinePublicationRealKafkaTest.deliver(broker, state);
            if (pendingNative) {
                final var applied = state.admit(System.currentTimeMillis());
                assertEquals(5, applied.body().bodyVersion());
                assertEquals(
                        CurrentSendWorkKind.PUBLISHING,
                        applied.message().runtime().currentWorkKind());
                assertEquals(
                        TargetQuotaAttemptBudget.Phase.ADMITTED,
                        state.attemptBudget().phase());
                assertEquals(1, state.attemptBudget().effectiveCharge().amount(CapacityDimension.INFLIGHT_MESSAGES));
                assertNull(state.outcome());
                policy.closeCurrentHeadReader();
            }
            final var cut = pendingNative ? state.admissionSource() : state.outcomeSource();
            broker.requireOriginal(state.schedule(), state.scheduleSource());
            final var registry = TargetRootCheckpointIntegrationTest.workClasses();
            final var leases = new OxiaOwnerLeaseStore(new InMemoryOwnerLeaseStore());
            final var assignment = new SourceAssignment(
                    state.fixture().scope.shard(),
                    bytes(32, 0xe1),
                    1,
                    new KafkaActivationBarrier(
                            state.fixture().scope.shard(),
                            cut.authenticatedClusterId(),
                            cut.nativeTopicUuid(),
                            cut.offset() + 1));
            final long now = System.currentTimeMillis();
            final var acquiring = leases.acquire(assignment, "nonempty-checkpoint", bytes(32, 0xe2), now, 120_000)
                    .orElseThrow();
            final var owner = leases.transition(acquiring, ShardLifecycleState.ACTIVE_FOR_COMMANDS)
                    .orElseThrow();
            state.store().recordOpenedOwnerEpoch(owner.ownerEpoch());
            final var fold = TargetStoreBootstrap.reopenForArchiveRecovery(
                    state.store(), state.fixture().scope, WRITES, budget(), (view, read) -> guard(), LEDGER);
            final var dependencies = fold.dependencies().withAdmissionImages(state.admissionInputs(), 4L << 20);
            final Runnable protection = broker::requireOpen;
            final TargetCheckpointDependencies.OutcomeImageAuthority outcomes = pendingNative
                    ? (input, first) -> {
                        throw new AssertionError("pending Native cut has no Outcome");
                    }
                    : outcomes(dependencies, state, broker, delivered);
            final var snapshot = TargetCheckpointSemanticSnapshot.collect(
                            dependencies,
                            state.admissionInputs(),
                            state.profileCatalog(protection),
                            state.retryPolicies(protection),
                            state.trustSets(protection),
                            budget(),
                            SEMANTIC,
                            protection)
                    .withControlInputs(
                            dependencies,
                            state.controlInputs(),
                            budget(),
                            SEMANTIC,
                            controls(state, broker),
                            protection)
                    .withOutcomeInputs(
                            dependencies,
                            pendingNative ? List.of() : state.outcomeInputs(),
                            budget(),
                            SEMANTIC,
                            outcomes,
                            protection);
            final var objectProfile = reclaimProtection ? null : TargetRootCheckpointIntegrationTest.minioProfile();
            final var profile = reclaimProtection
                    ? new ProfileRef(
                            Bytes.utf8("local-reclaim-checkpoint"),
                            1,
                            Bytes.sha256(Bytes.utf8("local-reclaim-checkpoint")),
                            ProfileKind.OBJECT_STORE)
                    : objectProfile.ref();
            final var pending = new CheckpointUploadIntent(
                    new ShardSubject(state.fixture().scope.shard()),
                    state.fixture().lineage,
                    bytes(16, 0xe3),
                    new OwnerIdentity(bytes(16, 0xe4), bytes(16, 0xe5), owner.ownerEpoch(), owner.leaseToken()),
                    state.store().metadata().storeIncarnation(),
                    bytes(32, 0xe6),
                    1,
                    null,
                    null,
                    profile,
                    new TrustedUtcIntervalEvidence(
                            now,
                            now + 1,
                            TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                            bytes(8, 0xe7),
                            1,
                            1,
                            1,
                            bytes(32, 0xe8),
                            0,
                            null),
                    now + 120_000,
                    CheckpointUploadState.PENDING_UPLOAD,
                    1,
                    null,
                    null);
            final var intents = new CheckpointUploadIntentStore();
            intents.create(pending);
            final var candidates = new TargetCheckpointCandidateWorkClassExecutor(
                    registry, state.store(), leases, intents, System::currentTimeMillis);
            final var attempt =
                    candidates.submitSemantic(new TargetCheckpointCandidateWorkClassExecutor.SemanticRequest(
                            new TargetCheckpointCandidateWorkClassExecutor.Request(
                                    directory.resolve("candidate"), pending, owner, PHYSICAL, QUOTA, LEDGER),
                            snapshot,
                            SEMANTIC,
                            protection));
            registry.runTurn(new SchedulerBudget(1, attempt.task().bytes(), 60_000_000_000L));
            final var result = attempt.outcome().orElseThrow();
            if (result.failure() != null) {
                throw new AssertionError("nonempty candidate creation failed", result.failure());
            }
            final var files = CheckpointFileInventory.collect(result.checkpointPath(), PHYSICAL).stream()
                    .map(file -> new CheckpointManifest.FileEntry(
                            file.name(), file.length(), file.checksum(), file.checksum(), file.checksum(), null))
                    .toList();
            final TargetCheckpointRootVerifier.ImageAuthority imageAuthority = (manifest, ledger, companion) -> {
                assertArrayEquals(
                        fold.root().canonicalBytes(), ledger.root().root().canonicalBytes());
                assertEquals(cut, ledger.root().source());
                assertEquals(
                        pendingNative ? 7 : 4,
                        ledger.dependencies().controlResults().size());
                assertEquals(1, ledger.dependencies().admissions().size());
                assertEquals(
                        pendingNative ? 0 : 1,
                        ledger.dependencies().outcomeReferences().size());
                controls(state, broker)
                        .authenticateSnapshot(
                                ledger.dependencies(), companion, SEMANTIC, state.initialControlAuthority(protection));
                final var authenticated = ledger.dependencies()
                        .authenticateAdmissionImages(
                                companion.admissions(),
                                4L << 20,
                                budget(),
                                (input, first) -> {
                                    assertArrayEquals(
                                            input.source().canonicalBytes(),
                                            first.mutation().source().canonicalBytes());
                                    original(broker, input.image(), (KafkaSourcePosition) input.source());
                                },
                                state.originalAdmissionAuthority(protection),
                                protection);
                if (pendingNative) {
                    assertTrue(authenticated.artifactDigests().stream()
                            .anyMatch(digest ->
                                    Arrays.equals(digest, state.artifacts().setDigest())));
                    assertTrue(authenticated.artifactDigests().stream()
                            .anyMatch(digest -> Arrays.equals(
                                    digest, policy.scope().artifacts().digest())));
                }
                companion.authenticateProfiles(
                        ledger.dependencies(), SEMANTIC, budget(), state.profileAuthority(protection), protection);
                final var retry = ledger.dependencies()
                        .resolveRetryPolicies(state.retryPolicies(protection), budget(), protection);
                assertEquals(1, retry.size());
                assertEquals(1, companion.retryPolicies().size());
                assertArrayEquals(
                        retry.getFirst().canonicalBytes(),
                        companion.retryPolicies().getFirst().canonicalBytes());
                originalSchedule(broker, state);
                companion.authenticateOutcomes(ledger.dependencies(), SEMANTIC, budget(), outcomes, protection);
            };
            final var image =
                    TargetCheckpointRootVerifier.authenticateCandidate(new TargetCheckpointRootVerifier.CandidateImage(
                            result.checkpointPath(),
                            pending,
                            0,
                            files,
                            PHYSICAL,
                            QUOTA,
                            LEDGER,
                            SEMANTIC,
                            imageAuthority,
                            protection));
            assertEquals(2, image.manifest().storeFormatVersion());
            assertEquals(cut, image.manifest().appliedShardLogPosition());
            if (reclaimProtection) {
                final var expected = state.attemptBudget();
                final long rocksSequence = state.store().latestSequenceNumber();
                final long shardSequence = state.store().shardMutationSequence();
                final var before = state.store().operationStatistics();
                TargetCheckpointCandidateTestBridge.withManagedTargetFloor(
                        state.resources(),
                        registry,
                        image,
                        PHYSICAL,
                        directory.resolve("reclaim-objects"),
                        profile,
                        floor -> verifyManagedFloor(
                                floor, image.manifest(), imageAuthority, protection, state, expected));
                assertArrayEquals(
                        expected.canonicalBytes(), state.attemptBudget().canonicalBytes());
                assertEquals(rocksSequence, state.store().latestSequenceNumber());
                assertEquals(shardSequence, state.store().shardMutationSequence());
                assertEquals(cut, state.store().appliedShardLogPosition());
                assertEquals(
                        before.successfulWriteCalls(),
                        state.store().operationStatistics().successfulWriteCalls());
                assertEquals(
                        before.nativeWriteCalls(),
                        state.store().operationStatistics().nativeWriteCalls());
                return;
            }
            final var expected = retainedRows(state);
            final var metadata = state.store().metadata();
            final long sequence = state.store().shardMutationSequence();
            // From this point every history resolver uses the originally captured material and Broker, never this
            // Store.
            state.store().close();
            assertTrue(state.store().isClosed());
            try (var http = HttpClient.newBuilder()
                    .connectTimeout(Duration.ofSeconds(5))
                    .build()) {
                final var adapter = new S3CompatibleCheckpointObjectStoreAdapter(
                        objectProfile,
                        URI.create(System.getenv("NEREUS_DELAY_MINIO_ENDPOINT")),
                        TargetRootCheckpointIntegrationTest.region(),
                        System.getenv("NEREUS_DELAY_MINIO_BUCKET"),
                        System.getenv("NEREUS_DELAY_MINIO_ACCESS_KEY"),
                        System.getenv("NEREUS_DELAY_MINIO_SECRET_KEY"),
                        null,
                        PHYSICAL,
                        http,
                        Clock.systemUTC(),
                        Duration.ofSeconds(30));
                TargetCheckpointCandidateTestBridge.publishTargetFixture(
                        state.resources(),
                        registry,
                        image,
                        PHYSICAL,
                        directory.resolve("published-objects"),
                        (installed, recovery) -> {
                            assertTrue(state.store().isClosed());
                            final var reopened = TargetStoreBootstrap.reopen(
                                    installed,
                                    state.fixture().scope,
                                    WRITES,
                                    budget(),
                                    (view, read) -> guard(),
                                    LEDGER);
                            for (var row : expected) {
                                assertArrayEquals(row.value(), installed.get(row.family(), row.key()));
                            }
                            assertEquals(cut, installed.appliedShardLogPosition());
                            assertEquals(sequence, installed.shardMutationSequence());
                            assertArrayEquals(
                                    metadata.dbIdentity(), installed.metadata().dbIdentity());
                            assertNotEquals(
                                    metadata.storeIncarnationUuid(),
                                    installed.metadata().storeIncarnationUuid());
                            assertEquals(
                                    RecoveryInstallPhase.INSTALLED,
                                    installed.recoveryMetadata().installState().phase());
                            if (pendingNative) {
                                requirePendingNative(installed, reopened.backend(), state);
                                return;
                            }
                            requirePublishedState(installed, state);
                            try {
                                broker.requirePublished(delivered.request(), delivered.actualResult());
                            } catch (Exception failure) {
                                throw new AssertionError(
                                        "restored message no longer correlates to original Broker ACK/payload",
                                        failure);
                            }
                            System.out.println("C5 nonempty format-2 installed after original Store close: Source="
                                    + state.outcomeSource().offset()
                                    + "; Message=PUBLISHED; no queue head/obligation; "
                                    + "budget=RESOLVED_AWAITING_FLOOR/inflight=0; "
                                    + "original Admission/Outcome firsts retained.");
                        },
                        objectProfile.ref(),
                        adapter,
                        adapter);
                adapter.beginProviderQuiescence();
                assertEquals(0, adapter.requireProviderQuiescence().activeOperationCount());
            }
        }
    }

    private static void verifyManagedFloor(
            TargetCheckpointCandidateTestBridge.ManagedFloor opening,
            CheckpointManifest published,
            TargetCheckpointRootVerifier.ImageAuthority history,
            Runnable originalInputs,
            TargetBaselinePublicationFixture state,
            TargetQuotaAttemptBudget expected) {
        assertEquals(TargetQuotaAttemptBudget.Phase.RESOLVED_AWAITING_FLOOR, expected.phase());
        assertEquals(0, expected.effectiveCharge().amount(CapacityDimension.INFLIGHT_MESSAGES));
        assertTrue(expected.effectiveCharge().amount(CapacityDimension.RESULT_BYTES)
                > expected.allocated().amount(CapacityDimension.RESULT_BYTES));
        assertSystemResult(state.store(), state.admission(), state.admissionSource());
        assertSystemResult(state.store(), state.outcome(), state.outcomeSource());
        final var image = TargetCheckpointRootVerifier.authenticateImage(
                opening.downloadedImage(), published, PHYSICAL, QUOTA, LEDGER, SEMANTIC, history, originalInputs);
        final var catalog = opening.catalog();
        final var floor = opening.pin().observedFloor();
        final var selected = catalog.selectNativeReclaimBody(
                state.fixture().scope,
                state.fixture().lineage,
                bytes(32, 0x39),
                System.currentTimeMillis() + 120_000,
                List.of(expected),
                recoveryReads(),
                originalInputs);
        assertEquals(floor, selected.floor());
        assertEquals(state.outcomeSource(), floor.appliedSourcePosition());
        assertArrayEquals(published.manifestSha256(), floor.manifestSha256());
        assertEquals(1, selected.operations().size());
        final SystemMutation draft;
        try {
            final var signing = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
            final var signed = SystemMutation.signed(
                    selected.shard(),
                    SystemMutationType.TARGET_RESOURCE_RECLAIM,
                    selected.retryUntil(),
                    selected.logicalOperationIdentity(),
                    selected.canonicalBytes(),
                    AuthorIdentity.service(bytes(16, 0x37), bytes(16, 0x38), 1).canonicalBytes(),
                    1,
                    signing.getPrivate());
            final byte[] frame = signed.encodeFrame();
            draft = SystemMutation.decodeTargetFrame(frame);
            assertArrayEquals(frame, draft.encodeFrame());
            assertTrue(draft.verifySignature(signing.getPublic()));
        } catch (java.security.GeneralSecurityException failure) {
            throw new AssertionError("isolated candidate signing", failure);
        }
        final var copies = List.of(image);
        final var captured = catalog.captureNewNativeRecoveryProtection(draft, copies, recoveryReads(), originalInputs);
        assertEquals(1, captured.writers().size());
        final var writer = captured.writers().getFirst();
        assertArrayEquals(expected.canonicalBytes(), writer.expected().canonicalBytes());
        assertArrayEquals(state.admission().encodeFrame(), writer.admission().encodeFrame());
        assertArrayEquals(state.outcome().encodeFrame(), writer.outcome().encodeFrame());
        assertEquals(state.admissionSource(), writer.admissionSource());
        assertEquals(state.outcomeSource(), writer.outcomeSource());
        assertTrue(writer.admission().verifySignature(state.fixture().keys.getPublic()));
        assertTrue(writer.outcome().verifySignature(state.fixture().keys.getPublic()));
        TargetResourceReclaimStore.requireUnusedReserveWriter(expected, writer);
        captured.requireHeldFor(catalog, draft);
        captured.requireCurrent(recoveryReads(), originalInputs);
        assertNoReclaimFirst(state.store(), draft);

        catalog.releaseRecoveryPin(opening.pin());
        assertEquals(floor, opening.observer().currentFloorRef().orElseThrow());
        assertTrue(opening.observer().activeRecoveryPin().isEmpty());
        assertArrayEquals(
                published.canonicalJsonBytes(),
                opening.observer()
                        .manifest(published.checkpointId())
                        .orElseThrow()
                        .canonicalJsonBytes());
        final var invalidated = assertThrows(
                IllegalStateException.class, () -> captured.requireCurrent(recoveryReads(), originalInputs));
        assertEquals("Native protected Catalog/Floor/Pin changed", invalidated.getMessage());
        assertNoReclaimFirst(state.store(), draft);
        System.out.printf(
                "Managed Oxia reclaim proof: Admission offset=%d, Outcome/Floor offset=%d, "
                        + "Floor catalog generation=%d, exact writers=1; independent Pin release invalidated receipt%n",
                state.admissionSource().offset(), state.outcomeSource().offset(), floor.catalogGeneration());
    }

    private static void assertNoReclaimFirst(ShardStore store, SystemMutation draft) {
        final byte[] key = Bytes.concat(
                new byte[] {TargetKeyCodec.RESULT_SYSTEM_TAG, TargetKeyCodec.KEY_FORMAT}, draft.systemMutationId());
        assertNull(store.get(ColumnFamily.DEDUPE, key));
    }

    private static BoundedReadBudget recoveryReads() {
        return new BoundedReadBudget(64, 512L << 20, 60_000_000_000L, System::nanoTime);
    }

    private TargetBaselinePublicationFixture openState(
            TargetBaselineKafkaBroker broker, TargetNativePublicationTestPolicy policy) throws Exception {
        final var source = new TargetBaselinePublicationFixture.Source() {
            @Override
            public KafkaSourcePosition append(SystemMutation mutation) throws Exception {
                return broker.append(mutation);
            }

            @Override
            public KafkaSourcePosition append(PreparedCommand command) throws Exception {
                return broker.append(command);
            }
        };
        if (policy == null) {
            return TargetBaselinePublicationFixture.open(
                    directory.resolve("original"),
                    broker.target(),
                    TargetBaselinePublicationRealKafkaTest.artifacts(),
                    source);
        }
        return TargetBaselinePublicationFixture.openNative(
                directory.resolve("original"),
                CanonicalTargetPartition.decode(vector("target-compatibility", "pulsar.target")),
                nativeArtifacts(),
                source,
                TargetDispatchCompatibility.decode(vector("target-compatibility", "pulsar.journal.dispatch"))
                        .capability(),
                policy);
    }

    private static ArtifactGenerationSet nativeArtifacts() {
        return ArtifactGenerationSet.current(1, PulsarSourceLock.digest(), bytes(32, 0x7e));
    }

    private static TargetCheckpointControlAuthority controls(
            TargetBaselinePublicationFixture state, TargetBaselineKafkaBroker broker) {
        return new TargetCheckpointControlAuthority(
                state.fixture().registrations,
                state.originalControlKeys(broker::requireOpen),
                (input, first) -> {
                    assertArrayEquals(
                            input.source().canonicalBytes(),
                            first.mutation().source().canonicalBytes());
                    original(broker, input.image(), (KafkaSourcePosition) input.source());
                },
                state.originalControlAuthority(broker::requireOpen),
                budget(),
                broker::requireOpen);
    }

    private static TargetCheckpointOutcomeAuthority outcomes(
            TargetCheckpointDependencies dependencies,
            TargetBaselinePublicationFixture state,
            TargetBaselineKafkaBroker broker,
            TargetBaselinePublicationRealKafkaTest.Delivered delivered) {
        return new TargetCheckpointOutcomeAuthority(
                dependencies,
                state.admissionInputs(),
                state.outcomeInputs(),
                4L << 20,
                (input, first) -> {
                    assertArrayEquals(
                            input.source().canonicalBytes(),
                            first.mutation().source().canonicalBytes());
                    original(broker, input.image(), (KafkaSourcePosition) input.source());
                    try {
                        broker.requirePublished(delivered.request(), delivered.actualResult());
                    } catch (Exception failure) {
                        throw new AssertionError("Outcome lacks its original Broker record", failure);
                    }
                },
                state.originalOutcomeAuthority(broker::requireOpen),
                budget(),
                broker::requireOpen);
    }

    private static void original(TargetBaselineKafkaBroker broker, SystemMutation image, KafkaSourcePosition source) {
        try {
            broker.requireOriginal(image, source);
        } catch (Exception failure) {
            throw new AssertionError("checkpoint original Source frame unavailable", failure);
        }
    }

    private static void originalSchedule(TargetBaselineKafkaBroker broker, TargetBaselinePublicationFixture state) {
        try {
            broker.requireOriginal(state.schedule(), state.scheduleSource());
        } catch (Exception failure) {
            throw new AssertionError("checkpoint original Schedule frame unavailable", failure);
        }
    }

    private record Row(ColumnFamily family, byte[] key, byte[] value) {}

    private static List<Row> retainedRows(TargetBaselinePublicationFixture state) {
        final var rows = new ArrayList<Row>();
        retain(
                rows,
                state.store(),
                ColumnFamily.ID,
                TargetKeyCodec.message(state.schedule().delayMessageId()));
        retain(
                rows,
                state.store(),
                ColumnFamily.META,
                TargetKeyCodec.state(state.channel().context().target()));
        final var admission =
                TargetPublishAdmissionBody.decode(state.admission().canonicalBody());
        retain(
                rows,
                state.store(),
                ColumnFamily.META,
                Bytes.concat(
                        new byte[] {TargetKeyCodec.QUOTA_ATTEMPT_BUDGET_TAG, TargetKeyCodec.KEY_FORMAT},
                        admission.publishAttemptId()));
        for (var input : state.controlInputs()) {
            retainFirst(rows, state.store(), input.image(), (KafkaSourcePosition) input.source());
        }
        retainFirst(rows, state.store(), state.admission(), state.admissionSource());
        if (state.outcome() != null) {
            retainFirst(rows, state.store(), state.outcome(), state.outcomeSource());
        }
        retain(
                rows,
                state.store(),
                ColumnFamily.DEDUPE,
                Bytes.concat(
                        new byte[] {TargetKeyCodec.RESULT_COMMAND_TAG, TargetKeyCodec.KEY_FORMAT},
                        state.schedule().commandId().bytes()));
        retain(
                rows,
                state.store(),
                ColumnFamily.DEDUPE,
                Bytes.concat(
                        new byte[] {TargetKeyCodec.RESULT_POSITION_TAG, TargetKeyCodec.KEY_FORMAT},
                        state.scheduleSource().canonicalBytes()));
        return List.copyOf(rows);
    }

    private static void retainFirst(
            List<Row> rows, ShardStore store, SystemMutation image, KafkaSourcePosition source) {
        retain(
                rows,
                store,
                ColumnFamily.DEDUPE,
                Bytes.concat(
                        new byte[] {TargetKeyCodec.RESULT_SYSTEM_TAG, TargetKeyCodec.KEY_FORMAT},
                        image.systemMutationId()));
        retain(
                rows,
                store,
                ColumnFamily.DEDUPE,
                Bytes.concat(
                        new byte[] {TargetKeyCodec.RESULT_POSITION_TAG, TargetKeyCodec.KEY_FORMAT},
                        source.canonicalBytes()));
    }

    private static void retain(List<Row> rows, ShardStore store, ColumnFamily family, byte[] key) {
        final byte[] value = store.get(family, key);
        assertNotNull(value);
        rows.add(new Row(family, key, value));
    }

    private static void requirePendingNative(
            ShardStore installed, TargetStoreBackend backend, TargetBaselinePublicationFixture state) {
        final var image = state.admission();
        final var admission = TargetPublishAdmissionBody.decode(image.canonicalBody());
        final var admissions =
                new TargetPublishAdmissionStore(backend, state.fixture().scope, state.fixture().lineage, 16, 1, 1);
        final TargetStoreBackend.ReadAuthority reads = (view, scope) -> guard();
        final long sequence = installed.latestSequenceNumber();
        final var recovery = admissions.readRecovery(budget(), image, reads);
        assertArrayEquals(image.encodeFrame(), recovery.image().encodeFrame());
        assertEquals(state.admissionSource(), recovery.source());
        assertEquals(5, recovery.body().bodyVersion());
        assertArrayEquals(admission.canonicalBytes(), recovery.body().canonicalBytes());
        assertEquals(
                admission.nativePublication().policyHead(),
                recovery.body().nativePublication().policyHead());
        assertEquals(
                admission.nativePublication().policyScope(),
                recovery.body().nativePublication().policyScope());
        assertEquals(
                admission.nativePublication().policySnapshot(),
                recovery.body().nativePublication().policySnapshot());
        assertEquals(CurrentSendWorkKind.PUBLISHING, recovery.runtime().currentWorkKind());
        assertEquals(List.of(admission.obligation()), recovery.runtime().attemptObligations());
        assertTrue(recovery.terminal().isEmpty());
        final var budget = attemptBudget(installed, admission);
        assertEquals(TargetQuotaAttemptBudget.Phase.ADMITTED, budget.phase());
        assertEquals(1, budget.effectiveCharge().amount(CapacityDimension.INFLIGHT_MESSAGES));
        final var rejection =
                assertThrows(IllegalStateException.class, () -> admissions.readApplied(budget(), image, reads));
        assertEquals("Target first send belongs to another Store incarnation", rejection.getMessage());
        assertEquals(sequence, installed.latestSequenceNumber());
        System.out.printf(
                "C5 Native v5 installed at Kafka offset %d: PUBLISHING, ADMITTED, inflight=%d, "
                        + "policy revision=%d, old first SEND rejected, recovery writes=0%n",
                state.admissionSource().offset(),
                budget.effectiveCharge().amount(CapacityDimension.INFLIGHT_MESSAGES),
                admission.nativePublication().policyHead().oxiaVersion());
    }

    private static void requirePublishedState(ShardStore installed, TargetBaselinePublicationFixture state) {
        final var message = TargetMessageRecord.decode(TargetValueEnvelope.decode(
                        installed.get(
                                ColumnFamily.ID,
                                TargetKeyCodec.message(state.schedule().delayMessageId())),
                        TargetMessageRecord.VALUE_TYPE)
                .payload());
        assertEquals(GenerationAggregateState.PUBLISHED, message.aggregateState());
        assertEquals(CurrentSendWorkKind.NONE, message.runtime().currentWorkKind());
        assertTrue(message.runtime().attemptObligations().isEmpty());
        final var queue = TargetQueueState.decode(TargetValueEnvelope.decode(
                        installed.get(
                                ColumnFamily.META,
                                TargetKeyCodec.state(state.channel().context().target())),
                        TargetQueueState.VALUE_TYPE)
                .payload());
        assertFalse(queue.domains().isEmpty());
        queue.domains().forEach(domain -> {
            assertNull(domain.ordinaryHead());
            assertNull(domain.nativeHead());
        });
        final var admission =
                TargetPublishAdmissionBody.decode(state.admission().canonicalBody());
        final var budget = attemptBudget(installed, admission);
        assertEquals(TargetQuotaAttemptBudget.Phase.RESOLVED_AWAITING_FLOOR, budget.phase());
        assertEquals(0, budget.effectiveCharge().amount(CapacityDimension.INFLIGHT_MESSAGES));
        assertFalse(budget.effectiveCharge().isZero());
    }

    private static TargetQuotaAttemptBudget attemptBudget(ShardStore installed, TargetPublishAdmissionBody admission) {
        return TargetQuotaAttemptBudget.decode(TargetValueEnvelope.decode(
                        installed.get(
                                ColumnFamily.META,
                                Bytes.concat(
                                        new byte[] {TargetKeyCodec.QUOTA_ATTEMPT_BUDGET_TAG, TargetKeyCodec.KEY_FORMAT},
                                        admission.publishAttemptId())),
                        TargetQuotaAttemptBudget.VALUE_TYPE)
                .payload());
    }
}
