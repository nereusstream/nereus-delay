package com.nereusstream.delay.runtime;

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
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.ownership.InMemoryOwnerLeaseStore;
import com.nereusstream.delay.ownership.OxiaOwnerLeaseStore;
import com.nereusstream.delay.ownership.ShardLifecycleState;
import com.nereusstream.delay.ownership.SourceAssignment;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CapacityDimension;
import com.nereusstream.delay.protocol.CheckpointUploadIntent;
import com.nereusstream.delay.protocol.CheckpointUploadState;
import com.nereusstream.delay.protocol.KafkaActivationBarrier;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.OwnerIdentity;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.RecoveryInstallPhase;
import com.nereusstream.delay.protocol.ShardSubject;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.TargetPublishAdmissionBody;
import com.nereusstream.delay.protocol.TargetQueueState;
import com.nereusstream.delay.protocol.TargetQuotaAttemptBudget;
import com.nereusstream.delay.protocol.TrustedUtcIntervalEvidence;
import com.nereusstream.delay.scheduler.SchedulerBudget;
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
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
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
        // This entry must never silently substitute local metadata or object storage.
        for (var name : List.of(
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
                var state = TargetBaselinePublicationFixture.open(
                        directory.resolve("original"),
                        broker.target(),
                        TargetBaselinePublicationRealKafkaTest.artifacts(),
                        new TargetBaselinePublicationFixture.Source() {
                            @Override
                            public KafkaSourcePosition append(SystemMutation mutation) throws Exception {
                                return broker.append(mutation);
                            }

                            @Override
                            public KafkaSourcePosition append(PreparedCommand command) throws Exception {
                                return broker.append(command);
                            }
                        })) {
            final var delivered = TargetBaselinePublicationRealKafkaTest.deliver(broker, state);
            broker.requireOriginal(state.schedule(), state.scheduleSource());
            final var registry = TargetRootCheckpointIntegrationTest.workClasses();
            final var leases = new OxiaOwnerLeaseStore(new InMemoryOwnerLeaseStore());
            final var assignment = new SourceAssignment(
                    state.fixture().scope.shard(),
                    bytes(32, 0xe1),
                    1,
                    new KafkaActivationBarrier(
                            state.fixture().scope.shard(),
                            state.outcomeSource().authenticatedClusterId(),
                            state.outcomeSource().nativeTopicUuid(),
                            state.outcomeSource().offset() + 1));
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
                            state.outcomeInputs(),
                            budget(),
                            SEMANTIC,
                            outcomes(dependencies, state, broker, delivered),
                            protection);
            final var objectProfile = TargetRootCheckpointIntegrationTest.minioProfile();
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
                    objectProfile.ref(),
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
                            (manifest, ledger, companion) -> {
                                assertArrayEquals(
                                        fold.root().canonicalBytes(),
                                        ledger.root().root().canonicalBytes());
                                assertEquals(
                                        state.outcomeSource(), ledger.root().source());
                                assertEquals(
                                        4,
                                        ledger.dependencies().controlResults().size());
                                assertEquals(
                                        1, ledger.dependencies().admissions().size());
                                assertEquals(
                                        1,
                                        ledger.dependencies()
                                                .outcomeReferences()
                                                .size());
                                controls(state, broker)
                                        .authenticateSnapshot(
                                                ledger.dependencies(),
                                                companion,
                                                SEMANTIC,
                                                state.initialControlAuthority(protection));
                                ledger.dependencies()
                                        .authenticateAdmissionImages(
                                                companion.admissions(),
                                                4L << 20,
                                                budget(),
                                                (input, first) -> {
                                                    assertArrayEquals(
                                                            input.source().canonicalBytes(),
                                                            first.mutation()
                                                                    .source()
                                                                    .canonicalBytes());
                                                    original(broker, input.image(), (KafkaSourcePosition)
                                                            input.source());
                                                },
                                                state.originalAdmissionAuthority(protection),
                                                protection);
                                companion.authenticateProfiles(
                                        ledger.dependencies(),
                                        SEMANTIC,
                                        budget(),
                                        state.profileAuthority(protection),
                                        protection);
                                final var retry = ledger.dependencies()
                                        .resolveRetryPolicies(state.retryPolicies(protection), budget(), protection);
                                assertEquals(1, retry.size());
                                assertEquals(1, companion.retryPolicies().size());
                                assertArrayEquals(
                                        retry.getFirst().canonicalBytes(),
                                        companion.retryPolicies().getFirst().canonicalBytes());
                                originalSchedule(broker, state);
                                companion.authenticateOutcomes(
                                        ledger.dependencies(),
                                        SEMANTIC,
                                        budget(),
                                        outcomes(ledger.dependencies(), state, broker, delivered),
                                        protection);
                            },
                            protection));
            assertEquals(2, image.manifest().storeFormatVersion());
            assertEquals(state.outcomeSource(), image.manifest().appliedShardLogPosition());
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
                            TargetStoreBootstrap.reopen(
                                    installed,
                                    state.fixture().scope,
                                    WRITES,
                                    budget(),
                                    (view, read) -> guard(),
                                    LEDGER);
                            for (var row : expected) {
                                assertArrayEquals(row.value(), installed.get(row.family(), row.key()));
                            }
                            assertEquals(state.outcomeSource(), installed.appliedShardLogPosition());
                            assertEquals(sequence, installed.shardMutationSequence());
                            assertArrayEquals(
                                    metadata.dbIdentity(), installed.metadata().dbIdentity());
                            assertNotEquals(
                                    metadata.storeIncarnationUuid(),
                                    installed.metadata().storeIncarnationUuid());
                            assertEquals(
                                    RecoveryInstallPhase.INSTALLED,
                                    installed.recoveryMetadata().installState().phase());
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
        retainFirst(rows, state.store(), state.outcome(), state.outcomeSource());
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
        final var budget = TargetQuotaAttemptBudget.decode(TargetValueEnvelope.decode(
                        installed.get(
                                ColumnFamily.META,
                                Bytes.concat(
                                        new byte[] {TargetKeyCodec.QUOTA_ATTEMPT_BUDGET_TAG, TargetKeyCodec.KEY_FORMAT},
                                        admission.publishAttemptId())),
                        TargetQuotaAttemptBudget.VALUE_TYPE)
                .payload());
        assertEquals(TargetQuotaAttemptBudget.Phase.RESOLVED_AWAITING_FLOOR, budget.phase());
        assertEquals(0, budget.effectiveCharge().amount(CapacityDimension.INFLIGHT_MESSAGES));
        assertFalse(budget.effectiveCharge().isZero());
    }
}
