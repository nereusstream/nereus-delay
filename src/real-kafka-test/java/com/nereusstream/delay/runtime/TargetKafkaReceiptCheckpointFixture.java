package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.runtime.TargetBaselinePublicationFixture.assertSystemResult;
import static com.nereusstream.delay.runtime.TargetNativeRecoveryRealKafkaTest.requireCurrent;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.budget;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.guard;
import static com.nereusstream.delay.runtime.TargetRootCheckpointIntegrationTest.LEDGER;
import static com.nereusstream.delay.runtime.TargetRootCheckpointIntegrationTest.PHYSICAL;
import static com.nereusstream.delay.runtime.TargetRootCheckpointIntegrationTest.QUOTA;
import static com.nereusstream.delay.runtime.TargetRootCheckpointIntegrationTest.SEMANTIC;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.ownership.OwnerLease;
import com.nereusstream.delay.ownership.OxiaOwnerLeaseStore;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CapacityDimension;
import com.nereusstream.delay.protocol.CheckpointUploadIntent;
import com.nereusstream.delay.protocol.CheckpointUploadState;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.ProfileKind;
import com.nereusstream.delay.protocol.ProfileRef;
import com.nereusstream.delay.protocol.PublishEvidence;
import com.nereusstream.delay.protocol.PublishOutcomeBody;
import com.nereusstream.delay.protocol.RecoveryInstallPhase;
import com.nereusstream.delay.protocol.ScheduleCommandBody;
import com.nereusstream.delay.protocol.ShardSubject;
import com.nereusstream.delay.protocol.SourcePosition;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.TargetQuotaAttemptBudget;
import com.nereusstream.delay.scheduler.SchedulerBudget;
import com.nereusstream.delay.store.CheckpointFileInventory;
import com.nereusstream.delay.store.CheckpointManifest;
import com.nereusstream.delay.store.CheckpointUploadIntentStore;
import com.nereusstream.delay.store.ColumnFamily;
import com.nereusstream.delay.store.FilesystemCheckpointDownloadAdapter;
import com.nereusstream.delay.store.FilesystemCheckpointUploadAdapter;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.TargetCheckpointCandidateTestBridge;
import com.nereusstream.delay.store.TargetCheckpointCandidateWorkClassExecutor;
import com.nereusstream.delay.store.TargetCheckpointDependencies;
import com.nereusstream.delay.store.TargetCheckpointOutcomeAuthority;
import com.nereusstream.delay.store.TargetCheckpointRootVerifier;
import com.nereusstream.delay.store.TargetCheckpointSemanticSnapshot;
import com.nereusstream.delay.store.TargetKeyCodec;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.store.TargetValueEnvelope;
import com.nereusstream.delay.transport.TargetBaselineKafkaBroker;
import java.nio.file.Path;
import java.util.List;

/** The shared K2 protection and both original mappings survive a single nonempty format-2 installation. */
final class TargetKafkaReceiptCheckpointFixture {
    private static final TargetStoreBackend.WriteLimits WRITES = new TargetStoreBackend.WriteLimits(128, 4 << 20);

    private TargetKafkaReceiptCheckpointFixture() {}

    static boolean enabled() {
        return "1".equals(System.getenv("NEREUS_DELAY_K2_VERIFY_CHECKPOINT"));
    }

    record Attempt(
            PreparedCommand schedule,
            KafkaSourcePosition scheduleAt,
            TargetCheckpointDependencies.AdmissionImage admission,
            TargetPublishAdmissionVerifier.Authority authority,
            TargetExternalEvidenceStore.Adoption adoption,
            TargetQuotaAttemptBudget attemptBudget,
            TargetMessageRecord message) {}

    record First(
            Attempt attempt,
            TargetCheckpointDependencies.OutcomeImage outcome,
            TargetPublishOutcomeVerifier.Authority authority,
            PublishEvidence receipt) {}

    static First captureFirst(
            TargetBaselinePublicationFixture state,
            TargetExternalEvidenceStore.Adoption adoption,
            TargetBaselineKafkaBroker broker)
            throws Exception {
        final var attempt = capture(state, adoption, broker);
        final var outcome = state.outcomeInputs().getFirst();
        final var receipt = PublishEvidence.decode(
                PublishOutcomeBody.decode(outcome.image().canonicalBody()).evidence());
        return new First(attempt, outcome, state.originalOutcomeAuthority(broker::requireOpen), receipt);
    }

    private static Attempt capture(
            TargetBaselinePublicationFixture state,
            TargetExternalEvidenceStore.Adoption adoption,
            TargetBaselineKafkaBroker broker)
            throws Exception {
        broker.requireOriginal(state.schedule(), state.scheduleSource());
        broker.requireOriginal(state.admission(), state.admissionSource());
        return new Attempt(
                state.schedule(),
                state.scheduleSource(),
                state.admissionInputs().getFirst(),
                state.originalAdmissionAuthority(broker::requireOpen),
                adoption,
                state.attemptBudget(),
                state.message());
    }

    static void verify(
            Path directory,
            TargetBaselinePublicationFixture state,
            First first,
            TargetExternalEvidenceStore.Adoption secondAdoption,
            OxiaSyncTargetKafkaReceiptProtectionCatalog catalog,
            TargetBaselineKafkaBroker broker,
            OxiaOwnerLeaseStore leases,
            OwnerLease lease)
            throws Exception {
        final var second = capture(state, secondAdoption, broker);
        assertNull(state.outcome());
        assertEquals(2, second.adoption().mapping().logicalSequence());
        final var cut = state.admissionSource();
        assertEquals(cut, state.store().appliedShardLogPosition());
        assertEquals(
                cut.offset() + 1,
                broker.requireOriginalAndCaptureBarrier(second.admission().image(), cut)
                        .exclusiveOffset());
        final var metadata = state.store().metadata();
        final long sequence = state.store().shardMutationSequence();
        final Runnable protection = () -> {
            broker.requireOpen();
            requireCurrent(leases, lease);
        };
        final var scope = state.fixture().scope;
        final byte[] lineage = state.fixture().lineage;
        final var outcomeStore = new TargetPublishOutcomeStore(state.backend(), scope, lineage, 16, 1, 1);
        final var oldPending = outcomeStore.readKafkaRecoveryPending(
                budget(),
                second.admission().image(),
                second.adoption().mapping(),
                (view, requested) -> TargetNativeRecoveryRealKafkaTest.leaseGuard(leases, lease, state.store(), true));
        assertEquals(TargetQuotaAttemptBudget.Phase.ADMITTED, oldPending.phase());
        final var fold = TargetStoreBootstrap.reopenForArchiveRecovery(
                state.store(), scope, WRITES, budget(), (view, requested) -> guard(), LEDGER);
        final var admissions = List.of(first.attempt().admission(), second.admission());
        final var outcomes = List.of(first.outcome());
        final var dependencies =
                fold.dependencies().withAdmissionImages(admissions, SEMANTIC.maximumAdmissionFrameBytes());
        final var controls = TargetBaselineCheckpointRealKafkaTest.controls(state, broker);
        final var outcomeAuthority = new TargetCheckpointOutcomeAuthority(
                dependencies,
                admissions,
                outcomes,
                SEMANTIC.maximumAdmissionFrameBytes(),
                (input, result) -> {
                    requireOriginal(broker, input.image(), input.source());
                    broker.requireRecoveredTransaction(
                            first.attempt().adoption().mapping(), first.receipt());
                },
                first.authority(),
                budget(),
                protection);
        final TargetCheckpointDependencies.ExternalEvidenceAuthority external =
                owner -> catalog.retainedObject(owner.exactKey(), owner.artifactDigest());
        final RetryPolicyCatalog retries = (reference, at) -> {
            final var original = List.of(first.attempt(), second).stream()
                    .filter(value -> value.scheduleAt().equals(at))
                    .findFirst()
                    .orElseThrow();
            final var intent = ScheduleCommandBody.decode(original.schedule().canonicalBody())
                    .intent();
            assertEquals(reference, intent.retryPolicy());
            assertTrue(reference.matches(state.retryPolicy()));
            requireOriginalSchedule(broker, original);
            return state.retryPolicy();
        };
        final var snapshot = TargetCheckpointSemanticSnapshot.collect(
                        dependencies,
                        admissions,
                        state.profileCatalog(protection),
                        retries,
                        state.trustSets(protection),
                        budget(),
                        SEMANTIC,
                        protection)
                .withControlInputs(dependencies, state.controlInputs(), budget(), SEMANTIC, controls, protection)
                .withOutcomeInputs(dependencies, outcomes, budget(), SEMANTIC, outcomeAuthority, protection)
                .withExternalEvidence(dependencies, external, budget(), SEMANTIC, protection);
        final var expectedOwners = List.of(
                first.attempt().adoption().protection(),
                first.attempt().adoption().anchor(),
                second.adoption().anchor());
        assertEquals(3, dependencies.externalEvidence().size());
        assertEquals(3, snapshot.externalEvidence().size());
        assertTrue(dependencies.recoveryEvidence().isEmpty());
        assertArrayEquals(
                first.attempt().adoption().protection().canonicalBytes(),
                second.adoption().protection().canonicalBytes());
        assertEquals(
                first.attempt().adoption().mapping().mutation(),
                expectedOwners.getFirst().createdAt());
        for (var original : List.of(first.attempt(), second)) {
            final var adoption = original.adoption();
            assertEquals(adoption.mapping().mutation(), adoption.anchor().createdAt());
            assertArrayEquals(
                    adoption.mapping().admission().publishAttemptId(),
                    adoption.anchor().creatorAttemptId());
        }
        for (var expected : expectedOwners) {
            final var recorded = dependencies.externalEvidence().stream()
                    .filter(owner -> expected.exactKey().equals(owner.exactKey()))
                    .findFirst()
                    .orElseThrow();
            assertArrayEquals(expected.canonicalBytes(), recorded.canonicalBytes());
            assertFalse(recorded.blobCharge().isZero());
        }
        final TargetCheckpointRootVerifier.ImageAuthority history = (manifest, ledger, companion) -> {
            protection.run();
            assertEquals(cut, ledger.root().source());
            assertArrayEquals(fold.root().canonicalBytes(), ledger.root().root().canonicalBytes());
            assertEquals(2, ledger.dependencies().admissions().size());
            assertEquals(1, ledger.dependencies().outcomeReferences().size());
            assertEquals(3, ledger.dependencies().externalEvidence().size());
            assertTrue(ledger.dependencies().recoveryEvidence().isEmpty());
            controls.authenticateSnapshot(
                    ledger.dependencies(), companion, SEMANTIC, state.initialControlAuthority(protection));
            ledger.dependencies()
                    .authenticateAdmissionImages(
                            companion.admissions(),
                            SEMANTIC.maximumAdmissionFrameBytes(),
                            budget(),
                            (input, result) -> {
                                assertEquals(input.source(), result.mutation().source());
                                requireOriginal(broker, input.image(), input.source());
                            },
                            (requested, writer, image, at) -> {
                                final var original =
                                        at.equals(first.attempt().admission().source()) ? first.attempt() : second;
                                final var adoption = original.adoption();
                                catalog.requirePrepared(
                                        external.resolve(adoption.protection()),
                                        external.resolve(adoption.anchor()),
                                        image);
                                return original.authority().resolve(requested, writer, image, at);
                            },
                            protection);
            companion.authenticateProfiles(
                    ledger.dependencies(), SEMANTIC, budget(), state.profileAuthority(protection), protection);
            final var policy = ledger.dependencies().resolveRetryPolicies(retries, budget(), protection);
            assertEquals(1, policy.size());
            assertArrayEquals(
                    policy.getFirst().canonicalBytes(),
                    companion.retryPolicies().getFirst().canonicalBytes());
            companion.authenticateOutcomes(ledger.dependencies(), SEMANTIC, budget(), outcomeAuthority, protection);
            companion.authenticateExternalEvidence(ledger.dependencies(), SEMANTIC, external, budget(), protection);
        };
        final var profileId = Bytes.utf8("k2-shared-checkpoint-files");
        final var profile = new ProfileRef(profileId, 1, Bytes.sha256(profileId), ProfileKind.OBJECT_STORE);
        final long now = System.currentTimeMillis();
        final var intent = new CheckpointUploadIntent(
                new ShardSubject(scope.shard()),
                lineage,
                TargetProtocolStoreTestFixture.bytes(16, 0xc3),
                state.owner(),
                metadata.storeIncarnation(),
                Bytes.sha256(Bytes.utf8(directory.toString())),
                1,
                null,
                null,
                profile,
                TargetBaselinePublicationFixture.clock(now),
                now + 120_000,
                CheckpointUploadState.PENDING_UPLOAD,
                1,
                null,
                null);
        final var intents = new CheckpointUploadIntentStore();
        intents.create(intent);
        final var registry = TargetRootCheckpointIntegrationTest.workClasses();
        final var candidate = new TargetCheckpointCandidateWorkClassExecutor(
                registry, state.store(), leases, intents, System::currentTimeMillis);
        final var attempt = candidate.submitSemantic(new TargetCheckpointCandidateWorkClassExecutor.SemanticRequest(
                new TargetCheckpointCandidateWorkClassExecutor.Request(
                        directory.resolve("candidate"), intent, lease, PHYSICAL, QUOTA, LEDGER),
                snapshot,
                SEMANTIC,
                protection));
        registry.runTurn(new SchedulerBudget(1, attempt.task().bytes(), 60_000_000_000L));
        final var outcome = attempt.outcome().orElseThrow();
        if (outcome.failure() != null) {
            throw new AssertionError("K2 shared checkpoint candidate", outcome.failure());
        }
        final var files = CheckpointFileInventory.collect(outcome.checkpointPath(), PHYSICAL).stream()
                .map(file -> new CheckpointManifest.FileEntry(
                        file.name(), file.length(), file.checksum(), file.checksum(), file.checksum(), null))
                .toList();
        final var image =
                TargetCheckpointRootVerifier.authenticateCandidate(new TargetCheckpointRootVerifier.CandidateImage(
                        outcome.checkpointPath(),
                        intent,
                        0,
                        files,
                        PHYSICAL,
                        QUOTA,
                        LEDGER,
                        SEMANTIC,
                        history,
                        protection));
        assertEquals(2, image.manifest().storeFormatVersion());
        assertEquals(cut, image.manifest().appliedShardLogPosition());
        state.store().close();
        assertTrue(state.store().isClosed());
        final Path objectRoot = directory.resolve("objects");
        TargetCheckpointCandidateTestBridge.publishTargetFixture(
                state.resources(),
                registry,
                image,
                PHYSICAL,
                objectRoot,
                (installed, recovery) -> {
                    assertTrue(state.store().isClosed());
                    assertEquals(
                            recovery.pin(),
                            recovery.catalog().activeRecoveryPin().orElseThrow());
                    assertArrayEquals(
                            metadata.dbIdentity(), installed.metadata().dbIdentity());
                    assertNotEquals(
                            metadata.storeIncarnationUuid(),
                            installed.metadata().storeIncarnationUuid());
                    assertEquals(
                            RecoveryInstallPhase.INSTALLED,
                            installed.recoveryMetadata().installState().phase());
                    assertEquals(cut, installed.appliedShardLogPosition());
                    assertEquals(sequence, installed.shardMutationSequence());
                    final var backend = TargetStoreBootstrap.reopen(
                                    installed, scope, WRITES, budget(), (view, read) -> guard(), LEDGER)
                            .backend();
                    final TargetStoreBackend.ReadAuthority reads =
                            (view, requested) -> TargetNativeRecoveryRealKafkaTest.leaseGuard(
                                    recovery.leases(), recovery.acquiring(), installed, false);
                    final long rocksSequence = installed.latestSequenceNumber();
                    assertRestored(installed, backend, state, first, second, oldPending, reads);
                    assertEquals(rocksSequence, installed.latestSequenceNumber());
                    assertEquals(cut.offset() + 1, barrier(broker, second));
                    broker.requireRecoveredTransaction(
                            first.attempt().adoption().mapping(), first.receipt());
                    System.out.println("C5 shared K2 checkpoint installed: resolved/pending attempts, one protection "
                            + "and two anchors retained; second read only in new incarnation; "
                            + "no new SEND or Source append.");
                },
                profile,
                new FilesystemCheckpointUploadAdapter(objectRoot, "fixture", PHYSICAL),
                new FilesystemCheckpointDownloadAdapter(objectRoot, PHYSICAL));
    }

    private static void assertRestored(
            ShardStore installed,
            TargetStoreBackend backend,
            TargetBaselinePublicationFixture state,
            First first,
            Attempt second,
            TargetPublishOutcomeStore.KafkaRecoveryPending oldPending,
            TargetStoreBackend.ReadAuthority reads) {
        final var scope = state.fixture().scope;
        final var lineage = state.fixture().lineage;
        for (var attempt : List.of(first.attempt(), second)) {
            final var original = attempt.admission();
            assertSystemResult(installed, original.image(), (KafkaSourcePosition) original.source());
            final var mapping = attempt.adoption().mapping();
            final var actual =
                    TargetExternalEvidenceStore.readAdoption(backend, budget(), mapping, scope, lineage, reads);
            assertArrayEquals(mapping.canonicalBytes(), actual.mapping().canonicalBytes());
            assertArrayEquals(
                    attempt.adoption().protection().canonicalBytes(),
                    actual.protection().canonicalBytes());
            assertArrayEquals(
                    attempt.adoption().anchor().canonicalBytes(),
                    actual.anchor().canonicalBytes());
            final byte[] attemptKey = Bytes.concat(
                    new byte[] {TargetKeyCodec.QUOTA_ATTEMPT_BUDGET_TAG, TargetKeyCodec.KEY_FORMAT},
                    mapping.admission().publishAttemptId());
            final var actualBudget = TargetQuotaAttemptBudget.decode(TargetValueEnvelope.decode(
                            installed.get(ColumnFamily.META, attemptKey), TargetQuotaAttemptBudget.VALUE_TYPE)
                    .payload());
            assertArrayEquals(attempt.attemptBudget().canonicalBytes(), actualBudget.canonicalBytes());
            final var message = TargetMessageRecord.decode(TargetValueEnvelope.decode(
                            installed.get(
                                    ColumnFamily.ID,
                                    TargetKeyCodec.message(attempt.schedule().delayMessageId())),
                            TargetMessageRecord.VALUE_TYPE)
                    .payload());
            assertArrayEquals(attempt.message().canonicalBytes(), message.canonicalBytes());
        }
        assertSystemResult(installed, first.outcome().image(), (KafkaSourcePosition)
                first.outcome().source());
        assertEquals(
                TargetQuotaAttemptBudget.Phase.RESOLVED_AWAITING_FLOOR,
                first.attempt().attemptBudget().phase());
        assertEquals(0, first.attempt().attemptBudget().effectiveCharge().amount(CapacityDimension.INFLIGHT_MESSAGES));
        assertEquals(
                TargetQuotaAttemptBudget.Phase.ADMITTED, second.attemptBudget().phase());
        assertEquals(1, second.attemptBudget().effectiveCharge().amount(CapacityDimension.INFLIGHT_MESSAGES));
        final var outcomeStore = new TargetPublishOutcomeStore(backend, scope, lineage, 16, 1, 1);
        final var image = second.admission().image();
        final var mapping = second.adoption().mapping();
        final var current = outcomeStore.readKafkaRecoveryPending(budget(), image, mapping, reads);
        assertEquals(TargetQuotaAttemptBudget.Phase.ADMITTED, current.phase());
        assertThrows(IllegalStateException.class, () -> oldPending.requireContinuation(current));
        final var admissions = new TargetPublishAdmissionStore(backend, scope, lineage, 16, 1, 1);
        final var recovered = admissions.readRecovery(budget(), image, reads);
        assertEquals(second.admission().source(), recovered.source());
        assertArrayEquals(mapping.canonicalBytes(), recovered.kafkaMapping().canonicalBytes());
        assertThrows(IllegalStateException.class, () -> admissions.readApplied(budget(), image, reads));
    }

    private static long barrier(TargetBaselineKafkaBroker broker, Attempt attempt) {
        try {
            return broker.requireOriginalAndCaptureBarrier(attempt.admission().image(), (KafkaSourcePosition)
                            attempt.admission().source())
                    .exclusiveOffset();
        } catch (Exception failure) {
            throw new AssertionError("K2 checkpoint Source barrier", failure);
        }
    }

    private static void requireOriginalSchedule(TargetBaselineKafkaBroker broker, Attempt attempt) {
        try {
            broker.requireOriginal(attempt.schedule(), attempt.scheduleAt());
        } catch (Exception failure) {
            throw new AssertionError("K2 checkpoint original Schedule", failure);
        }
    }

    private static void requireOriginal(TargetBaselineKafkaBroker broker, SystemMutation image, SourcePosition at) {
        try {
            broker.requireOriginal(image, (KafkaSourcePosition) at);
        } catch (Exception failure) {
            throw new AssertionError("K2 checkpoint original Source frame", failure);
        }
    }
}
