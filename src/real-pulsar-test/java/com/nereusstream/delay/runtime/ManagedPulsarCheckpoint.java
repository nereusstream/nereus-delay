package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.runtime.TargetBaselinePublicationRealKafkaTest.required;
import static com.nereusstream.delay.runtime.TargetNativeRecoveryRealKafkaTest.identity;
import static com.nereusstream.delay.runtime.TargetNativeRecoveryRealKafkaTest.leaseGuard;
import static com.nereusstream.delay.runtime.TargetNativeRecoveryRealKafkaTest.requireCurrent;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.budget;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.bytes;
import static com.nereusstream.delay.runtime.TargetRootCheckpointIntegrationTest.LEDGER;
import static com.nereusstream.delay.runtime.TargetRootCheckpointIntegrationTest.PHYSICAL;
import static com.nereusstream.delay.runtime.TargetRootCheckpointIntegrationTest.QUOTA;
import static com.nereusstream.delay.runtime.TargetRootCheckpointIntegrationTest.SEMANTIC;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.adapter.PulsarAttemptJournal;
import com.nereusstream.delay.ownership.CheckpointHistoryTestBridge;
import com.nereusstream.delay.ownership.OwnerLease;
import com.nereusstream.delay.ownership.OxiaOwnerLeaseStore;
import com.nereusstream.delay.ownership.SourceReplayMutation;
import com.nereusstream.delay.ownership.SourceReplayRecord;
import com.nereusstream.delay.ownership.TargetSourceApplyRuntime;
import com.nereusstream.delay.ownership.TargetSourceRecoveryInputs;
import com.nereusstream.delay.protocol.AuthorIdentity;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CheckpointUploadIntent;
import com.nereusstream.delay.protocol.CheckpointUploadState;
import com.nereusstream.delay.protocol.CommandCodec;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.ProfileKind;
import com.nereusstream.delay.protocol.ProfileRef;
import com.nereusstream.delay.protocol.PublishEvidence;
import com.nereusstream.delay.protocol.PublishOutcomeBody;
import com.nereusstream.delay.protocol.RecoveryInstallPhase;
import com.nereusstream.delay.protocol.ShardSubject;
import com.nereusstream.delay.protocol.SourcePosition;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.TargetPublishAdmissionBody;
import com.nereusstream.delay.protocol.TargetQuotaAttemptBudget;
import com.nereusstream.delay.scheduler.SchedulerBudget;
import com.nereusstream.delay.store.CheckpointDownloadRequest;
import com.nereusstream.delay.store.CheckpointFileInventory;
import com.nereusstream.delay.store.CheckpointManifest;
import com.nereusstream.delay.store.CheckpointRestoreCoordinator;
import com.nereusstream.delay.store.CheckpointRestoreWorkClassExecutor;
import com.nereusstream.delay.store.CheckpointUploadIntentStore;
import com.nereusstream.delay.store.FilesystemCheckpointDownloadAdapter;
import com.nereusstream.delay.store.FilesystemCheckpointUploadAdapter;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.ShardStoreConfig;
import com.nereusstream.delay.store.SharedRocksDbResources;
import com.nereusstream.delay.store.TargetCheckpointCandidateTestBridge;
import com.nereusstream.delay.store.TargetCheckpointCandidateWorkClassExecutor;
import com.nereusstream.delay.store.TargetCheckpointControlAuthority;
import com.nereusstream.delay.store.TargetCheckpointDependencies;
import com.nereusstream.delay.store.TargetCheckpointDependencies.OutcomeImage;
import com.nereusstream.delay.store.TargetCheckpointOutcomeAuthority;
import com.nereusstream.delay.store.TargetCheckpointRootVerifier;
import com.nereusstream.delay.store.TargetCheckpointSemanticSnapshot;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.transport.TargetBaselineKafkaBroker;
import com.nereusstream.delay.transport.TargetManagedPulsarJournal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

/** The first writer has exited. All history comes from protected inputs and independent Broker readers. */
final class ManagedPulsarCheckpoint {
    private ManagedPulsarCheckpoint() {}

    static void verify(
            Path directory,
            TargetBaselinePublicationFixture history,
            SharedRocksDbResources resources,
            ShardStore store,
            TargetStoreBackend backend,
            OxiaOwnerLeaseStore leases,
            OwnerLease owner,
            TargetBaselineKafkaBroker source,
            TargetManagedPulsarJournal journal,
            long retention,
            TargetManagedPulsarRecoveryRealTest.Abandoned old,
            TargetNativeRecoveryRealKafkaTest.RecoveryHold unknown,
            TargetManagedPulsarRecoveryRealTest.Settlement settlement,
            TargetManagedPulsarRecoveryRealTest.Service service,
            Runnable release,
            TargetSourceApplyRuntime runtime)
            throws Exception {
        final var prior = old.prior();
        final var at = (KafkaSourcePosition) store.appliedShardLogPosition();
        final var end = at.offset() + 1;
        assertTrue(history.store().isClosed());
        assertEquals(unknown.source().offset() + 2, at.offset());
        final long before = store.latestSequenceNumber();
        final var body = PublishOutcomeBody.decodeEvidenceResolution(
                settlement.mutation().canonicalBody());
        final var admission =
                TargetPublishAdmissionBody.decode(prior.admission().canonicalBody());
        final Runnable current = () -> {
            journal.requireOpen();
            service.requireCurrent(service.identity());
        };
        final Runnable external = () -> {
            assertFalse(Thread.holdsLock(store));
            current.run();
        };
        journal.requireResolutionRetention(retention);
        try (var replay = journal.open(external)) {
            assertEquals(3, replay.replayedRecords());
            final var actual = replay.journal();
            final var mapping = actual.targetMapping(body.publishAttemptId()).orElseThrow();
            assertArrayEquals(old.mapping().canonicalBytes(), mapping.canonicalBytes());
            assertEquals(PulsarAttemptJournal.AttemptState.PUBLISHED, actual.state(mapping.mappingId()));
            final var captured = runtime == null
                    ? null
                    : CheckpointHistoryTestBridge.capture(
                            runtime,
                            store,
                            TargetProtocolStoreTestFixture::budget,
                            LEDGER,
                            SEMANTIC,
                            required("kafkaBootstrap"),
                            required("kafkaSourceTopic"),
                            external);
            final List<OutcomeImage> inputs;
            if (captured == null) {
                final var rejected = (SourceReplayMutation) source.fetchSourceAfterWriterExit(at.offset() - 1, end);
                inputs = List.of(
                        new OutcomeImage(unknown.source(), unknown.mutation()),
                        new OutcomeImage(rejected.position(), rejected.mutation()),
                        new OutcomeImage(at, settlement.mutation()));
            } else {
                inputs = captured.outcomes();
            }
            final var permission = new AtomicReference<>(settlement.authorization());
            final var deniedAt = new AtomicReference<SourcePosition>();
            final var originals = new TargetCheckpointOutcomeAuthority.Originals(
                    captured == null ? history.admissionInputs() : captured.admissions(),
                    inputs,
                    4,
                    SEMANTIC.maximumBytes(),
                    (input, first) -> original(source, input.image(), input.source(), end, external),
                    history.originalAdmissionAuthority(current),
                    (input, first) -> {
                        original(source, input.image(), input.source(), end, external);
                        if (at.equals(input.source())) {
                            actual.requireTargetPublishedEvidence(
                                    mapping,
                                    admission.publication(),
                                    prior.source(),
                                    body.evidenceCursor(),
                                    PublishEvidence.decode(body.evidence()));
                        }
                    },
                    (scope, writer, image, position) -> {
                        assertEquals(prior.scope(), scope);
                        if (position.equals(unknown.source())) {
                            assertArrayEquals(unknown.mutation().encodeFrame(), image.encodeFrame());
                            return unknown.authorization();
                        }
                        // A durable rejection is verified against its Source frame and never granted a key.
                        assertEquals(at, position);
                        assertArrayEquals(settlement.mutation().encodeFrame(), image.encodeFrame());
                        service.requireCurrent(writer);
                        final var authorized = permission.get();
                        if (authorized == null) {
                            assertTrue(deniedAt.compareAndSet(null, position));
                        }
                        return authorized;
                    });
            final var deps = captured != null
                    ? captured.dependencies()
                    : backend.guardedRead(
                            budget(),
                            reader -> reader.auditLedger(LEDGER, originals),
                            (metadata, scope) -> leaseGuard(leases, owner, store, true));
            final var complete = deps.authenticateAdmissionImages(
                    originals.admissions(),
                    SEMANTIC.maximumAdmissionFrameBytes(),
                    budget(),
                    originals.admissionHistory(),
                    originals.admissionAuthority(),
                    current);
            final var outcomeAuthority = new TargetCheckpointOutcomeAuthority(
                    complete,
                    originals.admissions(),
                    inputs,
                    SEMANTIC.maximumBytes(),
                    originals.outcomeHistory(),
                    originals.outcomeAuthority(),
                    budget(),
                    current);
            final var controls = new TargetCheckpointControlAuthority(
                    history.fixture().registrations,
                    history.originalControlKeys(current),
                    (input, first) -> original(source, input.image(), input.source(), end, external),
                    history.originalControlAuthority(current),
                    budget(),
                    current);
            final var snapshot = TargetCheckpointSemanticSnapshot.collect(
                            complete,
                            originals.admissions(),
                            history.profileCatalog(current),
                            history.retryPolicies(current),
                            history.trustSets(current),
                            budget(),
                            SEMANTIC,
                            current)
                    .withControlInputs(
                            complete,
                            captured == null ? history.controlInputs() : captured.controls(),
                            budget(),
                            SEMANTIC,
                            controls,
                            current)
                    .withOutcomeInputs(complete, inputs, budget(), SEMANTIC, outcomeAuthority, current);
            assertEquals(3, snapshot.outcomes().size());
            if (captured != null) {
                captured.requireCurrent().run();
                assertEquals(4, snapshot.controls().size());
                assertEquals(1, snapshot.admissions().size());
                assertEquals(
                        List.of(body.evidenceCursor()), store.runtimeMetadata().evidenceCursors());
                assertEquals(before, store.latestSequenceNumber());
                final var originalSequence = store.shardMutationSequence();
                store.recordOpenedOwnerEpoch(owner.ownerEpoch());
                final var changed = store.latestSequenceNumber();
                assertTrue(changed > before);
                captured.requireStale().run();
                assertEquals(originalSequence, store.shardMutationSequence());
                assertEquals(at, store.appliedShardLogPosition());
                assertEquals(changed, store.latestSequenceNumber());
                release.run();
                final var unavailable = assertThrows(IllegalStateException.class, captured.requireCurrent()::run);
                assertTrue(unavailable.getMessage().contains("authoritative lease"));
                System.out.println("Checkpoint capture: retained Admission=1, original Outcomes=3, Controls=4, "
                        + "missing frame, changed Native cut at original Source and released Owner rejected");
                return;
            }
            final var registry = TargetRootCheckpointIntegrationTest.workClasses();
            final var profile = new ProfileRef(
                    Bytes.utf8("managed-pulsar-objects"),
                    1,
                    Bytes.sha256(Bytes.utf8("managed-pulsar-objects")),
                    ProfileKind.OBJECT_STORE);
            final long now = System.currentTimeMillis();
            final var pending = new CheckpointUploadIntent(
                    new ShardSubject(prior.scope().shard()),
                    prior.lineage(),
                    bytes(16, 0xe3),
                    identity(owner, 0xbd, admission.owner().deploymentId()),
                    store.metadata().storeIncarnation(),
                    bytes(32, 0xe6),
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
            intents.create(pending);
            final var candidates = new TargetCheckpointCandidateWorkClassExecutor(
                    registry, store, leases, intents, System::currentTimeMillis);
            final var attempt =
                    candidates.submitSemantic(new TargetCheckpointCandidateWorkClassExecutor.SemanticRequest(
                            new TargetCheckpointCandidateWorkClassExecutor.Request(
                                    directory.resolve("candidate"), pending, owner, PHYSICAL, QUOTA, LEDGER),
                            snapshot,
                            SEMANTIC,
                            current));
            registry.runTurn(new SchedulerBudget(1, attempt.task().bytes(), 60_000_000_000L));
            final var result = attempt.outcome().orElseThrow();
            if (result.failure() != null) {
                throw new AssertionError("P1 settled checkpoint candidate failed", result.failure());
            }
            final var files = CheckpointFileInventory.collect(result.checkpointPath(), PHYSICAL).stream()
                    .map(file -> new CheckpointManifest.FileEntry(
                            file.name(), file.length(), file.checksum(), file.checksum(), file.checksum(), null))
                    .toList();
            final TargetCheckpointRootVerifier.ImageAuthority authority = (manifest, ledger, companion) -> {
                external.run();
                assertEquals(at, ledger.root().source());
                final var real = ledger.dependencies();
                assertEquals(4, real.controlResults().size());
                assertEquals(1, real.admissions().size());
                assertEquals(3, real.outcomeReferences().size());
                controls.authenticateSnapshot(real, companion, SEMANTIC, history.initialControlAuthority(current));
                new TargetCheckpointOutcomeAuthority.Originals(
                                companion.admissions(),
                                companion.outcomes(),
                                originals.maximumRecords(),
                                originals.maximumBytes(),
                                originals.admissionHistory(),
                                originals.admissionAuthority(),
                                originals.outcomeHistory(),
                                originals.outcomeAuthority())
                        .authenticate(real, budget(), current);
                final var bound =
                        real.withAdmissionImages(companion.admissions(), SEMANTIC.maximumAdmissionFrameBytes());
                assertTrue(bound.artifactDigests().stream()
                        .anyMatch(d -> Arrays.equals(d, history.artifacts().setDigest())));
                companion.authenticateProfiles(real, SEMANTIC, budget(), history.profileAuthority(current), current);
                final var retries = real.resolveRetryPolicies(history.retryPolicies(current), budget(), current);
                assertEquals(1, retries.size());
                assertEquals(1, companion.retryPolicies().size());
                assertArrayEquals(
                        retries.getFirst().canonicalBytes(),
                        companion.retryPolicies().getFirst().canonicalBytes());
                try {
                    final var record = (SourceReplayRecord) source.fetchSourceAfterWriterExit(
                            history.scheduleSource().offset(), end);
                    assertEquals(history.scheduleSource(), record.position());
                    assertArrayEquals(
                            CommandCodec.encodeFrame(history.schedule()), CommandCodec.encodeFrame(record.command()));
                    journal.requireResolutionRetention(retention);
                } catch (Exception failure) {
                    throw new IllegalStateException("original P1 checkpoint history unavailable", failure);
                }
                external.run();
            };
            requireCurrent(leases, owner);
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
                            authority,
                            current));
            final var metadata = store.metadata();
            final var cut = store.shardMutationSequence();
            final var root = directory.resolve("objects");
            requireCurrent(leases, owner);
            store.close();
            assertTrue(store.isClosed());
            release.run();
            assertTrue(leases.current(owner.shardId()).isEmpty());
            final var download = new FilesystemCheckpointDownloadAdapter(root, PHYSICAL);
            final var published = new AtomicReference<CheckpointDownloadRequest>();
            TargetCheckpointCandidateTestBridge.publishTargetFixture(
                    resources,
                    registry,
                    image,
                    PHYSICAL,
                    root,
                    (installed, recovery) -> {
                        assertEquals(
                                RecoveryInstallPhase.INSTALLED,
                                installed.recoveryMetadata().installState().phase());
                        assertEquals(at, installed.appliedShardLogPosition());
                        assertEquals(cut, installed.shardMutationSequence());
                        assertNotEquals(
                                metadata.storeIncarnationUuid(),
                                installed.metadata().storeIncarnationUuid());
                        assertArrayEquals(
                                metadata.dbIdentity(), installed.metadata().dbIdentity());
                        assertEquals(
                                List.of(body.evidenceCursor()),
                                installed.runtimeMetadata().evidenceCursors());
                        final var sequence = installed.latestSequenceNumber();
                        final TargetStoreBackend.ReadAuthority reads =
                                (m, s) -> leaseGuard(recovery.leases(), recovery.acquiring(), installed, false);
                        final var writes = new TargetStoreBackend.WriteLimits(128, 4 << 20);
                        final var missing = assertThrows(
                                IllegalStateException.class,
                                () -> TargetStoreBootstrap.reopen(
                                        installed, prior.scope(), writes, budget(), reads, LEDGER));
                        assertEquals("payload summary requires original signed Outcome history", missing.getMessage());
                        final Runnable local = () -> {
                            assertFalse(Thread.holdsLock(installed));
                            current.run();
                            if (permission.get() != settlement.authorization()) {
                                throw new IllegalStateException("held SERVICE history withdrawn");
                            }
                        };
                        final var held = CheckpointHistoryTestBridge.recoveryHistory(
                                installed,
                                recovery,
                                identity(recovery.acquiring(), 0xc1),
                                owner,
                                deps,
                                SEMANTIC,
                                TargetProtocolStoreTestFixture::budget,
                                local,
                                () -> {
                                    local.run();
                                    requireCurrent(recovery.leases(), recovery.acquiring());
                                    final var frozen = loadHistory(originals, deps);
                                    assertEquals(3, frozen.outcomes().size());
                                    for (var row : frozen.outcomes()) {
                                        assertEquals(
                                                ((KafkaSourcePosition) row.original()
                                                                        .source())
                                                                .offset()
                                                        == 7,
                                                row.authority() == null);
                                    }
                                    requireCurrent(recovery.leases(), recovery.acquiring());
                                    return frozen;
                                });
                        final var completeHistory = held.originals();
                        final var incomplete = new TargetCheckpointOutcomeAuthority.Originals(
                                completeHistory.admissions(),
                                completeHistory.outcomes().stream()
                                        .filter(input -> !at.equals(input.source()))
                                        .toList(),
                                completeHistory.maximumRecords(),
                                completeHistory.maximumBytes(),
                                completeHistory.admissionHistory(),
                                completeHistory.admissionAuthority(),
                                completeHistory.outcomeHistory(),
                                completeHistory.outcomeAuthority());
                        assertEquals(2, incomplete.outcomes().size());
                        final var absent =
                                new TargetStoreBootstrap.RecoveryHistory(at, cut, held.lineage(), incomplete, local);
                        assertEquals(
                                "Target Outcome closure needs finite bytes and every original input",
                                assertThrows(
                                                IllegalArgumentException.class,
                                                () -> TargetStoreBootstrap.reopenForRecovery(
                                                        installed,
                                                        prior.scope(),
                                                        writes,
                                                        budget(),
                                                        reads,
                                                        LEDGER,
                                                        absent))
                                        .getMessage());
                        final var opened = TargetStoreBootstrap.reopenForRecovery(
                                installed, prior.scope(), writes, budget(), reads, LEDGER, held);
                        final var slo = TargetStoreBootstrap.reopenForSloRecovery(
                                installed, prior.scope(), writes, budget(), reads, LEDGER, 4 << 20, held);
                        assertTrue(slo.generations().isEmpty());
                        assertTrue(slo.writers().isEmpty());
                        assertEquals(at, slo.cut().source());
                        assertEquals(cut, slo.cut().sequence());
                        final var wrong = new TargetStoreBootstrap.RecoveryHistory(
                                at, cut - 1, held.lineage(), held.originals(), local);
                        assertEquals(
                                "recovery history changed its exact Source cut or lineage",
                                assertThrows(
                                                IllegalStateException.class,
                                                () -> TargetStoreBootstrap.reopenForRecovery(
                                                        installed,
                                                        prior.scope(),
                                                        writes,
                                                        budget(),
                                                        reads,
                                                        LEDGER,
                                                        wrong))
                                        .getMessage());
                        final var audited = TargetStoreBootstrap.reopenForRecovery(
                                installed, prior.scope(), writes, budget(), reads, LEDGER, held);
                        installed.withReadView(opened.view(), () -> null);
                        installed.withReadView(slo.reopened().view(), () -> null);
                        final var after = audited.backend()
                                .guardedRead(
                                        budget(),
                                        reader -> reader.auditLedger(LEDGER, originals),
                                        (m, s) ->
                                                leaseGuard(recovery.leases(), recovery.acquiring(), installed, false));
                        requireSame(deps, after);
                        assertEquals(sequence, installed.latestSequenceNumber());
                        // Repeat the same published download while its Pin and all physical data are still held.
                        // Withdraw only the historical SERVICE authorization for the signed resolution.
                        assertSame(settlement.authorization(), permission.getAndSet(null));
                        assertEquals(
                                "held SERVICE history withdrawn",
                                assertThrows(
                                                IllegalStateException.class,
                                                () -> TargetStoreBootstrap.reopenForRecovery(
                                                        installed,
                                                        prior.scope(),
                                                        writes,
                                                        budget(),
                                                        reads,
                                                        LEDGER,
                                                        held))
                                        .getMessage());
                        requireDenied(directory.resolve("denied"), image, recovery, published.get(), download);
                        assertEquals(at, deniedAt.get());
                        assertEquals(sequence, installed.latestSequenceNumber());
                        assertEquals(
                                RecoveryInstallPhase.INSTALLED,
                                installed.recoveryMetadata().installState().phase());
                        assertEquals(at, installed.appliedShardLogPosition());
                        requireSame(
                                deps,
                                opened.backend()
                                        .guardedRead(
                                                budget(),
                                                reader -> reader.auditLedger(LEDGER, originals),
                                                (m, s) -> leaseGuard(
                                                        recovery.leases(), recovery.acquiring(), installed, false)));
                        assertEquals(
                                recovery.pin(),
                                recovery.catalog().activeRecoveryPin().orElseThrow());
                        System.out.printf(
                                "P1 checkpoint installed under new Store at K1 offset %d, "
                                        + "bound recovery and empty SLO audit verified, retired Owner, wrong cut, "
                                        + "short hold and missing settlement refused, "
                                        + "UNKNOWN, rejected and resolved first/POS retained, "
                                        + "second install without SERVICE history refused before ACTIVE%n",
                                at.offset());
                    },
                    profile,
                    new FilesystemCheckpointUploadAdapter(root, "managed", PHYSICAL),
                    (request, path) -> {
                        final var downloaded = download.download(request, path);
                        published.set(request);
                        return downloaded;
                    });
        }
    }

    static TargetSourceRecoveryInputs.OutcomeCut loadHistory(
            TargetCheckpointOutcomeAuthority.Originals originals, TargetCheckpointDependencies deps) {
        final var scope = deps.root().root().scope();
        final var admitted = originals.admissions().getFirst();
        final var first = deps.admissions().getFirst().first();
        deps.requireSystemPosition(first);
        originals.admissionHistory().requireOriginal(admitted, first);
        final var authorization = originals
                .admissionAuthority()
                .resolve(
                        scope,
                        AuthorIdentity.decode(admitted.image().authorIdentity()),
                        admitted.image(),
                        admitted.source());
        final var outcomes = new java.util.ArrayList<TargetSourceRecoveryInputs.OriginalOutcome>();
        for (final var ref : deps.outcomeReferences()) {
            final var input = originals.outcomes().stream()
                    .filter(value -> value.source().equals(ref.source()))
                    .findFirst()
                    .orElseThrow();
            ref.requireImage(input.image(), input.source());
            deps.requireSystemPosition(ref.first());
            originals.outcomeHistory().requireOriginal(input, ref.first());
            final var applied =
                    SystemMutationResult.decode(ref.first().typedPayload()).applyStatus() == ApplyStatus.APPLIED;
            final var resolved = applied
                    ? originals
                            .outcomeAuthority()
                            .resolve(
                                    scope,
                                    AuthorIdentity.decode(input.image().authorIdentity()),
                                    input.image(),
                                    input.source())
                    : null;
            outcomes.add(new TargetSourceRecoveryInputs.OriginalOutcome(input, resolved));
        }
        // The controlled hold reserves one MiB for the local verifier snapshots and physical receipts.
        long retained = (1L << 20) + admitted.canonicalBytes().length;
        for (final var outcome : outcomes) {
            retained += outcome.original().canonicalBytes().length;
        }
        return new TargetSourceRecoveryInputs.OutcomeCut(
                deps.root().source(),
                deps.root().mutationSequence(),
                retained,
                List.of(new TargetSourceRecoveryInputs.OriginalAdmission(admitted, authorization)),
                outcomes);
    }

    private static void requireDenied(
            Path directory,
            TargetCheckpointRootVerifier.AuthenticatedImage image,
            TargetCheckpointCandidateTestBridge.PublishedRecovery recovery,
            CheckpointDownloadRequest request,
            FilesystemCheckpointDownloadAdapter download) {
        final var config = ShardStoreConfig.defaults(directory);
        final var shard = image.manifest().shardId();
        final var registry = TargetCheckpointCandidateTestBridge.restorationWorkClasses();
        try (var resources = new SharedRocksDbResources(config)) {
            final var fetched = new AtomicReference<Path>();
            final var restore = new CheckpointRestoreCoordinator(
                    config,
                    shard,
                    resources,
                    (exact, path) -> {
                        assertEquals(request, exact);
                        final var downloaded = download.download(exact, path);
                        assertTrue(fetched.compareAndSet(null, downloaded));
                        return downloaded;
                    },
                    recovery.catalog(),
                    PHYSICAL);
            final var attempt = new CheckpointRestoreWorkClassExecutor(registry, restore)
                    .submit(new CheckpointRestoreWorkClassExecutor.RestoreRequest(
                            request, recovery.pin(), image.restoreAuthentication(budget())));
            registry.runTurn(new SchedulerBudget(1, attempt.task().bytes(), 60_000_000_000L));
            final var result = attempt.outcome().orElseThrow();
            assertNull(result.restored());
            final var failure = assertInstanceOf(IllegalStateException.class, result.failure());
            assertEquals("cannot restore shard checkpoint", failure.getMessage());
            final var error = assertInstanceOf(IllegalArgumentException.class, failure.getCause());
            assertEquals("original APPLIED Outcome is unauthorized: UNAUTHORIZED_SYSTEM_MUTATION", error.getMessage());
            assertTrue(Files.notExists(fetched.get()));
            assertEquals(0, resources.registeredPhysicalUsageSources());
            final var shardRoot = directory
                    .resolve("shards")
                    .resolve(shard.routeIncarnation().uuid().toString())
                    .resolve(Integer.toUnsignedString(shard.partition()));
            assertTrue(Files.notExists(shardRoot.resolve("ACTIVE")));
            assertTrue(Files.notExists(shardRoot.resolve("install-intents")));
        }
    }

    private static void requireSame(TargetCheckpointDependencies before, TargetCheckpointDependencies after) {
        assertArrayEquals(
                before.root().aggregate().canonicalBytes(),
                after.root().aggregate().canonicalBytes());
        final var original = before.admissions().getFirst().attempt();
        final var actual = after.admission(original.publishAttemptId()).attempt();
        assertArrayEquals(original.canonicalBytes(), actual.canonicalBytes());
        assertEquals(TargetQuotaAttemptBudget.Phase.RESOLVED_AWAITING_FLOOR, actual.phase());
        final var id = actual.locator().messageId();
        assertArrayEquals(
                before.payloadOwner(id).canonicalBytes(), after.payloadOwner(id).canonicalBytes());
        assertEquals(
                GenerationAggregateState.PUBLISHED,
                after.messageState(id).runtime().aggregateState());
        assertTrue(after.messageState(id).runtime().attemptObligations().isEmpty());
        assertEquals(before.resultRecords().size(), after.resultRecords().size());
        for (var first : before.resultRecords()) {
            assertArrayEquals(
                    first.canonicalBytes(), after.resultRecord(first.key()).canonicalBytes());
        }
    }

    private static void original(
            TargetBaselineKafkaBroker source, SystemMutation expected, SourcePosition at, long end, Runnable current) {
        current.run();
        try {
            assertEquals(
                    end,
                    source.requireOriginalAndCaptureBarrier(expected, (KafkaSourcePosition) at)
                            .exclusiveOffset());
        } catch (Exception failure) {
            throw new IllegalStateException("signed K1 frame unavailable", failure);
        }
        current.run();
    }
}
