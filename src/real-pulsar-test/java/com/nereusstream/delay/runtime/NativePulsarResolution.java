package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.runtime.TargetNativeRecoveryRealKafkaTest.connect;
import static com.nereusstream.delay.runtime.TargetNativeRecoveryRealKafkaTest.leaseGuard;
import static com.nereusstream.delay.runtime.TargetNativeRecoveryRealKafkaTest.requireCurrent;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.budget;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.bytes;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.adapter.PulsarAttemptJournal;
import com.nereusstream.delay.ownership.OwnerLease;
import com.nereusstream.delay.ownership.OxiaOwnerLeaseStore;
import com.nereusstream.delay.ownership.SourceAssignment;
import com.nereusstream.delay.ownership.TargetPublishOutcomeMutationFactory;
import com.nereusstream.delay.ownership.TargetPublishRecoveryMaintenance;
import com.nereusstream.delay.ownership.TargetWorkerHostTestBridge;
import com.nereusstream.delay.ownership.TargetWorkerOwnerActivation;
import com.nereusstream.delay.protocol.AuthorIdentity;
import com.nereusstream.delay.protocol.DeliveryContract;
import com.nereusstream.delay.protocol.ProtocolTuple;
import com.nereusstream.delay.protocol.PublishEvidence;
import com.nereusstream.delay.protocol.PublishOutcomeBody;
import com.nereusstream.delay.protocol.RecoveryInstallPhase;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.TargetPublishAdmissionBody;
import com.nereusstream.delay.protocol.TargetQueueState;
import com.nereusstream.delay.store.ColumnFamily;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.ShardStoreConfig;
import com.nereusstream.delay.store.TargetCheckpointRootVerifier;
import com.nereusstream.delay.store.TargetKeyCodec;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.store.TargetValueEnvelope;
import com.nereusstream.delay.store.WorkerRuntimeTestSupport;
import com.nereusstream.delay.transport.TargetBaselineKafkaBroker;
import com.nereusstream.delay.transport.TargetPulsarMtlsRealTest.PublishingCredential;
import com.nereusstream.delay.transport.TargetPulsarMtlsRealTest.PublishingTls;
import java.nio.file.Path;
import java.security.KeyPairGenerator;
import java.util.Optional;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

/** The successor gets the signed Source history and the protected Journal, never the old SEND callback. */
final class NativePulsarResolution {
    private NativePulsarResolution() {}

    static void recover(
            Path directory,
            String endpoint,
            String namespace,
            String prefix,
            TargetBaselineKafkaBroker source,
            PublishingTls tls,
            PublishingCredential credential,
            TargetNativeRecoveryRealKafkaTest.PriorAdmission prior,
            long minimumRetentionMs,
            AtomicInteger sends)
            throws Exception {
        final var config = ShardStoreConfig.defaults(directory);
        final var shard = prior.scope().shard();
        try (var session = connect(endpoint, namespace, "native-resolution", prefix);
                var resources = WorkerRuntimeTestSupport.openWithSyntheticObservation(config);
                var store = ShardStore.openTarget(config, shard, resources)) {
            final var leases = new OxiaOwnerLeaseStore(session.backend());
            assertFalse(java.util.Arrays.equals(prior.lease().sessionIdentity(), session.sessionIdentity()));
            assertTrue(leases.current(shard).isEmpty());
            assertEquals(
                    RecoveryInstallPhase.OPEN,
                    store.recoveryMetadata().installState().phase());
            assertEquals(prior.source(), store.appliedShardLogPosition());
            assertArrayEquals(prior.storeIncarnation(), store.metadata().storeIncarnation());
            final var barrier = source.requireOriginalAndCaptureBarrier(prior.admission(), prior.source());
            assertEquals(prior.source().offset() + 1, barrier.exclusiveOffset());
            final var assignment = new SourceAssignment(shard, bytes(32, 0xa8), 2, barrier);
            final var acquiring = leases.acquire(
                            assignment,
                            "native-successor",
                            session.sessionIdentity(),
                            System.currentTimeMillis(),
                            120_000)
                    .orElseThrow();
            assertEquals(prior.lease().ownerEpoch() + 1, acquiring.ownerEpoch());
            final var reopened = TargetStoreBootstrap.reopen(
                    store,
                    prior.scope(),
                    new TargetStoreBackend.WriteLimits(128, 4 << 20),
                    budget(),
                    (metadata, scope) -> leaseGuard(leases, acquiring, store, false),
                    new TargetCheckpointRootVerifier.LedgerAuditLimits(8192, 32L << 20, 32_768, 64L << 20));
            final var active = TargetWorkerOwnerActivation.activate(
                    reopened, store, assignment, acquiring, leases, System::currentTimeMillis);
            try {
                final var backend = reopened.backend();
                final var hold = TargetNativeRecoveryRealKafkaTest.appendRecoveryUnknown(
                        source, store, backend, prior, leases, active);
                final var admission =
                        TargetPublishAdmissionBody.decode(prior.admission().canonicalBody());
                final var publication = admission.nativePublication();
                credential.channel().requireExactFrozenIdentity(publication.channel());
                final var outcomes = new TargetPublishOutcomeStore(backend, prior.scope(), prior.lineage(), 16, 1, 1);
                final TargetStoreBackend.ReadAuthority reads =
                        (metadata, scope) -> leaseGuard(leases, active, store, true);
                final Runnable protectedJournal = () -> {
                    requireCurrent(leases, active);
                    credential.requireActive();
                };
                tls.requireJournalRetention(minimumRetentionMs);
                try (var client = credential.openClient();
                        var replay = TargetNativePulsarPublicationRealTest.openJournal(
                                client, tls, publication, protectedJournal)) {
                    assertEquals(3, replay.replayedRecords());
                    final var journal = replay.journal();
                    final var mapping =
                            journal.targetMapping(admission.publishAttemptId()).orElseThrow();
                    assertEquals(PulsarAttemptJournal.AttemptState.PUBLISHED, journal.state(mapping.mappingId()));
                    assertEquals(1, sends.get());
                    System.out.println("Native P1 PUBLISHED replay, Admission="
                            + prior.source().offset() + ", UNKNOWN="
                            + hold.source().offset() + ", Owner epoch=" + active.ownerEpoch());
                    final var unknown = outcomes.readPulsarUnknown(budget(), prior.admission(), reads);
                    assertEquals(hold.source(), unknown.unknownSource());
                    assertEquals(prior.source(), unknown.admissionSource());
                    assertEquals(DeliveryContract.PULSAR_NATIVE_DELIVERY, mapping.deliveryContract());
                    settle(
                            source,
                            tls,
                            minimumRetentionMs,
                            prior,
                            hold,
                            store,
                            backend,
                            leases,
                            active,
                            outcomes,
                            reads,
                            unknown,
                            journal,
                            protectedJournal);
                    assertEquals(1, sends.get());
                }
            } finally {
                assertTrue(leases.release(active));
            }
        }
    }

    private static void settle(
            TargetBaselineKafkaBroker source,
            PublishingTls tls,
            long minimumRetentionMs,
            TargetNativeRecoveryRealKafkaTest.PriorAdmission prior,
            TargetNativeRecoveryRealKafkaTest.RecoveryHold hold,
            ShardStore store,
            TargetStoreBackend backend,
            OxiaOwnerLeaseStore leases,
            OwnerLease active,
            TargetPublishOutcomeStore outcomes,
            TargetStoreBackend.ReadAuthority reads,
            TargetPublishOutcomeStore.PulsarUnknown unknown,
            PulsarAttemptJournal journal,
            Runnable protectedJournal)
            throws Exception {
        final var admission =
                TargetPublishAdmissionBody.decode(prior.admission().canonicalBody());
        final var publication = admission.nativePublication();
        final var mapping = journal.targetMapping(admission.publishAttemptId()).orElseThrow();
        final var cursor = journal.evidenceCursor(
                        mapping.producer(), publication.channel().context().evidenceGeneration())
                .orElseThrow();
        final var resource = tls.journalResource();
        assertTrue(cursor.isTarget());
        assertArrayEquals(resource.resourceIncarnation(), cursor.evidenceResourceIncarnation());
        assertEquals(resource.physicalTopic(), cursor.physicalTopic());
        assertEquals(resource.partition(), cursor.physicalPartition());
        assertEquals(resource.physicalTopicCreationTimestamp(), cursor.physicalTopicCreationTimestamp());
        final var expected = journal.publishedEvidence(mapping, cursor.evidenceGeneration(), null);
        journal.requireTargetPublishedEvidence(mapping, publication, prior.source(), cursor, expected);
        final var discovery = new TargetPublishRecoveryDiscovery(backend, prior.scope(), prior.lineage());
        final long before = store.latestSequenceNumber();
        final var page = discovery.scanPulsarUnknown(budget(), null, 1, reads);
        assertEquals(1, page.entries().size());
        final var reference = page.entries().getFirst();
        assertTrue(discovery
                .scanPulsarUnknown(budget(), page.continuation(), 1, reads)
                .complete());
        final var replay = new TargetSystemReplayStore(backend, prior.scope(), prior.lineage(), 16, 1);
        final var service = new TargetManagedPulsarRecoveryRealTest.Service(
                AuthorIdentity.service(bytes(16, 0xe5), bytes(16, 0xe6), 1),
                KeyPairGenerator.getInstance("Ed25519").generateKeyPair(),
                System.currentTimeMillis() + 120_000);
        final var context =
                TargetManagedPulsarRecoveryRealTest.publishedContext(admission, prior.policy(), service.validUntil());
        final var signed = new AtomicInteger();
        final var signer =
                new TargetPublishOutcomeMutationFactory(3, service.keys().getPrivate(), time -> {
                    assertEquals(context.observedAt(), time);
                    service.requireCurrent(service.identity());
                    protectedJournal.run();
                    signed.incrementAndGet();
                });
        final SystemMutation proposal;
        try (var io = new ThreadPoolExecutor(
                1, 1, 0, TimeUnit.SECONDS, new ArrayBlockingQueue<>(1), new ThreadPoolExecutor.AbortPolicy())) {
            final var caller = Thread.currentThread();
            final var retained = new AtomicReference<SystemMutation>();
            class Preparation {
                Optional<SystemMutation> run(TargetPublishRecoveryMaintenance.PulsarHistory history) throws Exception {
                    return TargetWorkerHostTestBridge.preparePulsarRecovery(
                                    journal,
                                    protectedJournal,
                                    history,
                                    io,
                                    reference,
                                    image -> outcomes.readPulsarUnknown(budget(), image, reads),
                                    image -> replay.appliedResult(budget(), image, reads),
                                    () -> requireCurrent(leases, active))
                            .get(30, TimeUnit.SECONDS);
                }
            }
            final var prepare = new Preparation();
            final TargetPublishRecoveryMaintenance.PulsarHistory ordinary = (ref, member) -> {
                throw new AssertionError("ordinary history cannot authorize Native delivery");
            };
            assertTrue(prepare.run(ordinary).isEmpty());
            final var denied = assertThrows(
                    IllegalStateException.class,
                    () -> signer.createPulsarResolution(
                            unknown, journal, service.identity(), context, (u, writer, m, c, e) -> {
                                throw new AssertionError("ordinary authority reached Native");
                            }));
            assertEquals("Native Pulsar settlement requires independent Native SERVICE authority", denied.getMessage());
            assertEquals(0, signed.get());
            unknown.requireSame(outcomes.readPulsarUnknown(budget(), prior.admission(), reads));
            assertEquals(before, store.latestSequenceNumber());
            final TargetPublishOutcomeMutationFactory.NativePulsarResolutionAuthority authority =
                    (u, p, writer, m, c, e) -> {
                        protectedJournal.run();
                        service.requireCurrent(writer);
                        unknown.requireSame(u);
                        assertEquals(publication, p);
                        assertArrayEquals(mapping.canonicalBytes(), m.canonicalBytes());
                        assertEquals(cursor, c);
                        assertArrayEquals(expected.canonicalBytes(), e.canonicalBytes());
                    };
            final var history = new TargetPublishRecoveryMaintenance.PulsarHistory() {
                @Override
                public Optional<TargetPublishRecoveryMaintenance.PulsarInput> load(
                        TargetPublishRecoveryDiscovery.Reference ref, PulsarAttemptJournal.Mapping member) {
                    return ordinary.load(ref, member);
                }

                @Override
                public Optional<TargetPublishRecoveryMaintenance.PulsarInput> loadNative(
                        TargetPublishRecoveryDiscovery.Reference ref, PulsarAttemptJournal.Mapping member) {
                    assertFalse(Thread.holdsLock(store));
                    assertFalse(Thread.currentThread() == caller);
                    assertArrayEquals(mapping.canonicalBytes(), member.canonicalBytes());
                    ref.requireImage(prior.admission(), prior.source());
                    assertTrue(prior.admission().verifySignature(prior.admissionKey()));
                    try {
                        tls.requireJournalRetention(minimumRetentionMs);
                        final long end = hold.source().offset() + 1;
                        assertEquals(
                                end,
                                source.requireOriginalAndCaptureBarrier(prior.admission(), prior.source())
                                        .exclusiveOffset());
                        assertEquals(
                                end,
                                source.requireOriginalAndCaptureBarrier(hold.mutation(), hold.source())
                                        .exclusiveOffset());
                    } catch (Exception failed) {
                        throw new IllegalStateException("Native P1 original recovery inputs unavailable", failed);
                    }
                    return Optional.of(new TargetPublishRecoveryMaintenance.PulsarInput(
                            prior.admission(),
                            service.identity(),
                            context,
                            signer,
                            service.keys().getPublic(),
                            authority,
                            (sign, first) -> {
                                if (retained.get() == null) {
                                    retained.set(sign.get());
                                } else {
                                    assertTrue(first.apply(retained.get()).isEmpty());
                                }
                                return Optional.of(retained.get());
                            }));
                }
            };
            proposal = prepare.run(history).orElseThrow();
            final int checks = signed.get();
            assertTrue(checks > 0);
            assertArrayEquals(
                    proposal.encodeFrame(), prepare.run(history).orElseThrow().encodeFrame());
            assertEquals(checks, signed.get());
        } finally {
            signer.invalidate();
        }
        assertEquals(before, store.latestSequenceNumber());
        final var resolved = SystemMutation.decodeTargetFrame(proposal.encodeFrame());
        final var result = PublishOutcomeBody.decodeEvidenceResolution(resolved.canonicalBody());
        final var evidence = PublishEvidence.decode(result.evidence());
        assertArrayEquals(expected.canonicalBytes(), evidence.canonicalBytes());
        assertEquals(cursor, result.evidenceCursor());
        journal.requireTargetPublishedEvidence(mapping, publication, prior.source(), cursor, evidence);
        unknown.requireSame(outcomes.readPulsarUnknown(budget(), prior.admission(), reads));
        final var at = source.appendRecovery(resolved, () -> {
            protectedJournal.run();
            service.requireCurrent(AuthorIdentity.decode(resolved.authorIdentity()));
            assertTrue(resolved.verifySignature(service.keys().getPublic()));
        });
        assertEquals(hold.source().offset() + 1, at.offset());
        assertEquals(
                at.offset() + 1,
                source.requireOriginalAndCaptureBarrier(resolved, at).exclusiveOffset());
        final var evidenceContext = TargetPublishOutcomeVerifier.EvidenceContext.nativeContext(
                prior.admission(),
                (p, e, a, r) -> {
                    throw new AssertionError("no initial ACK available");
                },
                (p, e, c, a, u, r) -> {
                    service.requireCurrent(service.identity());
                    assertEquals(publication, p);
                    assertArrayEquals(expected.canonicalBytes(), e.canonicalBytes());
                    assertEquals(cursor, c);
                    assertEquals(prior.source(), a);
                    assertEquals(hold.source(), u);
                    assertEquals(at, r);
                });
        final var authorization = new TargetPublishOutcomeVerifier.Authorization(
                service.keys().getPublic(),
                ProtocolTuple.currentSystemMutation(),
                TargetNativeRecoveryRealKafkaTest.identity(
                        active, 0xbd, admission.owner().deploymentId()),
                1,
                1000,
                30_000,
                (s, w, p, t) -> prior.scope().equals(s)
                        && service.identity().equals(w)
                        && at.equals(p)
                        && context.observedAt().equals(t),
                new TargetPublishOutcomeVerifier.RetryContext(prior.admission(), prior.admission(), prior.policy()),
                evidenceContext);
        TargetManagedPulsarRecoveryRealTest.commitAndVerify(
                store,
                leases,
                active,
                prior,
                hold,
                unknown,
                outcomes,
                replay,
                reads,
                resolved,
                at,
                cursor,
                service,
                authorization,
                GenerationAggregateState.HANDED_OFF);
        assertTrue(
                discovery.scanPulsarUnknown(budget(), null, 1, reads).entries().isEmpty());
        final var queue = TargetQueueState.decode(TargetValueEnvelope.decode(
                        store.get(
                                ColumnFamily.META,
                                TargetKeyCodec.state(prior.attempt().locator().target())),
                        TargetQueueState.VALUE_TYPE)
                .payload());
        for (final var domain : queue.domains()) {
            assertNull(domain.ordinaryHead());
            assertNull(domain.nativeHead());
        }
        assertEquals(3, journal.records().size());
        System.out.println("Native SERVICE HANDED_OFF at " + at.offset() + ", Journal sequence=" + mapping.sequenceId()
                + ", original UNKNOWN=" + hold.source().offset() + ", policy="
                + publication.policyHead().oxiaVersion());
    }
}
