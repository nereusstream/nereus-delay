package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.runtime.TargetBaselinePublicationRealKafkaTest.required;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.adapter.BoundedDestinationPublishAdapter;
import com.nereusstream.delay.adapter.DestinationPhysicalAdmission;
import com.nereusstream.delay.adapter.DestinationPublishResult;
import com.nereusstream.delay.adapter.PinnedPulsarDestinationAdapter;
import com.nereusstream.delay.adapter.PulsarAttemptJournal;
import com.nereusstream.delay.adapter.PulsarDestinationTimingPolicy;
import com.nereusstream.delay.adapter.PulsarPreparedRecordFactory;
import com.nereusstream.delay.adapter.PulsarSendAckEvidence;
import com.nereusstream.delay.adapter.PulsarTargetResource;
import com.nereusstream.delay.ownership.OwnerLease;
import com.nereusstream.delay.ownership.OxiaOwnerLeaseStore;
import com.nereusstream.delay.ownership.SourceAssignment;
import com.nereusstream.delay.ownership.TargetPublishOutcomeMutationFactory;
import com.nereusstream.delay.ownership.TargetPulsarPublishExecutor;
import com.nereusstream.delay.ownership.TargetWorkerOwnerActivation;
import com.nereusstream.delay.protocol.ArtifactGenerationSet;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CapacityDimension;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.PayloadForPublish;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.PublishEvidence;
import com.nereusstream.delay.protocol.PulsarPreparedRecord;
import com.nereusstream.delay.protocol.PulsarSourceLock;
import com.nereusstream.delay.protocol.QueryCodecSupport;
import com.nereusstream.delay.protocol.ResolvedPayload;
import com.nereusstream.delay.protocol.StableCode;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.SystemMutationType;
import com.nereusstream.delay.protocol.TargetNativePublicationBinding;
import com.nereusstream.delay.protocol.TargetQuotaAttemptBudget;
import com.nereusstream.delay.protocol.TrustedUtcIntervalEvidence;
import com.nereusstream.delay.transport.PulsarClientArtifactAttemptJournal;
import com.nereusstream.delay.transport.PulsarClientArtifactDestinationTransport;
import com.nereusstream.delay.transport.PulsarClientArtifactProducerFactory;
import com.nereusstream.delay.transport.PulsarClientArtifactSourceConsumerFactory;
import com.nereusstream.delay.transport.PulsarClientArtifactSourceRecordConsumer;
import com.nereusstream.delay.transport.TargetBaselineKafkaBroker;
import com.nereusstream.delay.transport.TargetBaselinePulsarBroker;
import com.nereusstream.delay.transport.TargetPulsarMtlsRealTest.PublishingCredential;
import com.nereusstream.delay.transport.TargetPulsarMtlsRealTest.PublishingTls;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.pulsar.client.api.GuardedConsumer;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.TopicResourceGuard;
import org.apache.pulsar.client.impl.MessageImpl;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Positive Native handoff using real K1, Oxia and a separately authorized P1 component producer. */
class TargetNativePulsarPublicationRealTest {
    @TempDir
    Path directory;

    @Test
    @Tag("real-service")
    void sourceAppliedNativeAdmissionHandsOffThroughAuthenticatedPulsar() throws Exception {
        exercise(false);
    }

    @Test
    @Tag("real-service")
    void successorSettlesNativeHandoffFromReopenedJournal() throws Exception {
        exercise(true);
    }

    private void exercise(boolean interruptHandoff) throws Exception {
        TargetBaselinePublicationRealKafkaTest.requireSdk();
        TargetBaselinePulsarPublicationRealTest.requirePulsarSdk();
        final var shard = new TargetProtocolStoreTestFixture().scope.shard();
        final var tls = new PublishingTls(shard.partition());
        final var artifacts = ArtifactGenerationSet.current(
                1, PulsarSourceLock.digest(), TargetProtocolStoreTestFixture.bytes(32, 0x7e));
        final var journalResource = tls.journalResource();
        final var capability = TargetManagedPulsarCompletionRealTest.managedCapability(
                tls.journalBrokerResource(), journalResource.partition(), artifacts);
        final var endpoint =
                Objects.requireNonNull(System.getenv("NEREUS_DELAY_OXIA_ENDPOINT"), "actual Oxia endpoint");
        final var namespace = "default";
        final String prefix = "target-native-positive/" + UUID.randomUUID();
        if (interruptHandoff) {
            tls.requireJournalRetention(capability.minimumEvidenceRetentionMs());
        }
        final var sends = new AtomicInteger();
        final var activated = new AtomicReference<OwnerLease>();
        final var loaded = new AtomicReference<PublishingCredential>();
        try (var source = new TargetBaselineKafkaBroker(
                required("kafkaBootstrap"), required("kafkaSourceTopic"), required("kafkaTargetTopic"), shard)) {
            final TargetNativeRecoveryRealKafkaTest.PriorAdmission prior;
            try (var session =
                            TargetNativeRecoveryRealKafkaTest.connect(endpoint, namespace, "native-positive", prefix);
                    var policy = new TargetNativePublicationTestPolicy(artifacts, endpoint, namespace)) {
                final var owners = new OxiaOwnerLeaseStore(session.backend());
                final var originalSource = new TargetBaselinePublicationFixture.Source() {
                    @Override
                    public KafkaSourcePosition append(SystemMutation mutation) throws Exception {
                        final var lease = activated.get();
                        if (mutation.type() == SystemMutationType.TARGET_PUBLISH_ADMISSION
                                || mutation.type() == SystemMutationType.PUBLISH_OUTCOME) {
                            TargetNativeRecoveryRealKafkaTest.requirePublishWriter(owners, lease, mutation);
                        } else if (lease != null) {
                            TargetNativeRecoveryRealKafkaTest.requireCurrent(owners, lease);
                        }
                        return source.append(mutation);
                    }

                    @Override
                    public KafkaSourcePosition append(PreparedCommand command) throws Exception {
                        TargetNativeRecoveryRealKafkaTest.requireCurrent(owners, activated.get());
                        return source.append(command);
                    }
                };
                try (var state = TargetBaselinePublicationFixture.open(
                        directory,
                        tls.physical(),
                        artifacts,
                        originalSource,
                        capability,
                        policy,
                        (store, root, image, at) -> {
                            final var barrier = source.requireOriginalAndCaptureBarrier(image, at);
                            assertEquals(at.offset() + 1, barrier.exclusiveOffset());
                            final var assignment = new SourceAssignment(
                                    shard, TargetProtocolStoreTestFixture.bytes(32, 0xa7), 1, barrier);
                            final var lease = owners.acquire(
                                            assignment,
                                            "native-positive",
                                            session.sessionIdentity(),
                                            System.currentTimeMillis(),
                                            150_000)
                                    .orElseThrow();
                            activated.set(TargetWorkerOwnerActivation.activate(
                                    root, store, assignment, lease, owners, System::currentTimeMillis));
                            return TargetNativeRecoveryRealKafkaTest.identity(activated.get(), 0xbc);
                        },
                        (channel, profile, until) -> {
                            final var actual = tls.authorize(channel, profile, until);
                            loaded.set(actual);
                            return actual.channel();
                        })) {
                    final Runnable currentOwner = () -> {
                        TargetNativeRecoveryRealKafkaTest.requireCurrent(owners, activated.get());
                        source.requireOpen();
                    };
                    try {
                        publish(state, source, tls, loaded.get(), artifacts, currentOwner, sends, interruptHandoff);
                        if (!interruptHandoff) {
                            return;
                        }
                        currentOwner.run();
                        source.closeSourceWriter();
                        prior = new TargetNativeRecoveryRealKafkaTest.Prior(
                                        state.fixture(),
                                        state.retryPolicy(),
                                        state.admission(),
                                        state.admissionSource(),
                                        state.attemptBudget(),
                                        activated.get(),
                                        state.store().metadata().storeIncarnation())
                                .evidence();
                    } finally {
                        assertTrue(owners.release(activated.get()));
                    }
                }
            }
            NativePulsarResolution.recover(
                    directory,
                    endpoint,
                    namespace,
                    prefix,
                    source,
                    tls,
                    loaded.get(),
                    prior,
                    capability.minimumEvidenceRetentionMs(),
                    sends);
        }
    }

    private static void publish(
            TargetBaselinePublicationFixture state,
            TargetBaselineKafkaBroker source,
            PublishingTls tls,
            PublishingCredential credential,
            ArtifactGenerationSet artifacts,
            Runnable currentOwner,
            AtomicInteger sends,
            boolean interruptHandoff)
            throws Exception {
        final var admitted = state.admit(System.currentTimeMillis());
        assertEquals(5, admitted.body().bodyVersion());
        final var publication = admitted.body().nativePublication();
        assertNotNull(publication);
        credential.channel().requireExactFrozenIdentity(publication.channel());
        final var initial = state.attemptBudget();
        final var target = tls.physical().resource().pulsar();
        final String producerName =
                new String(credential.channel().context().producerIdentity(), StandardCharsets.UTF_8);
        final var resource = new PulsarTargetResource(
                target.authenticatedClusterId(),
                target.resourceIncarnation(),
                target.physicalTopic(),
                target.physicalTopicCreationTimestamp(),
                0);
        final var guard = new TopicResourceGuard(
                target.authenticatedClusterId(), target.resourceIncarnation(), target.physicalTopicCreationTimestamp());
        final var io = new ThreadPoolExecutor(
                1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(4), new ThreadPoolExecutor.AbortPolicy());
        final var physical = new DestinationPhysicalAdmission(1, 1 << 20);
        physical.registerTargetCluster(target.authenticatedClusterId(), 1, 1 << 20);
        physical.registerTargetChannel(new DestinationPhysicalAdmission.TargetChannelSpec(
                credential.channel(), tls.physical(), 1, 1 << 20, 1, 1 << 20));
        physical.openTargetReady(credential.channel());
        final var interrupted = new IllegalStateException("stopped between Journal PUBLISHED and Source handoff");
        final var branch = new CompletableFuture<SystemMutation>();
        final var started = new CompletableFuture<TargetPulsarPublishExecutor.Submission>();
        final var actual = new AtomicReference<DestinationPublishResult>();
        final var sdkFailure = new AtomicReference<Throwable>();
        final Runnable journalAuthority = () -> {
            currentOwner.run();
            credential.requireActive();
        };
        List<PulsarAttemptJournal.JournalRecord> records;
        try (var client = credential.openClient();
                var readerClient = credential.openClient();
                var reader = PulsarClientArtifactSourceConsumerFactory.create(
                        readerClient,
                        guard,
                        target.physicalTopic(),
                        "native-actual-delivery",
                        SubscriptionType.Shared);
                var journal = openJournal(client, tls, publication, journalAuthority);
                var producer = PulsarClientArtifactProducerFactory.create(
                        client,
                        target.authenticatedClusterId(),
                        target.resourceIncarnation(),
                        target.physicalTopic(),
                        target.physicalTopicCreationTimestamp(),
                        producerName);
                var bounded = new BoundedDestinationPublishAdapter(
                        new PinnedPulsarDestinationAdapter(
                                resource,
                                new PulsarClientArtifactDestinationTransport(
                                        client,
                                        TargetBaselinePulsarBroker.countSends(producer, sends, sdkFailure::set),
                                        target.authenticatedClusterId(),
                                        target.resourceIncarnation(),
                                        target.physicalTopic(),
                                        target.physicalTopicCreationTimestamp(),
                                        0,
                                        Bytes.sha256(Bytes.utf8(producerName)),
                                        null,
                                        true,
                                        Duration.ofSeconds(10),
                                        null),
                                PulsarDestinationTimingPolicy.ordinaryManaged(),
                                true),
                        physical,
                        TargetBaselinePublicationRealKafkaTest.workClasses(),
                        io)) {
            assertEquals(0, journal.replayedRecords());
            final var engine = new TargetPulsarPublishExecutor(
                    journal.journal(),
                    bounded,
                    artifacts,
                    state::currentApplied,
                    (p, r, a) -> {
                        throw new IllegalStateException("expected the Native preflight");
                    },
                    (p, record, a) -> {
                        final var clock = approvedClock();
                        final var lease = p.channel().credentialLease();
                        final var window = clock.localTime()
                                .beginCredentialAuthorization(
                                        lease.issuedAt().latestEpochMs(),
                                        lease.validUntilEpochMs(),
                                        TimeUnit.SECONDS.toNanos(2));
                        currentOwner.run();
                        credential.requireActive();
                        state.requireNativeCurrent(admitted);
                        credential.channel().requireExactFrozenIdentity(p.channel());
                        assertEquals(producerName, producer.getProducerName());
                        assertEquals(p.physical(), tls.physical());
                        assertEquals(artifacts, a);
                        PulsarPreparedRecordFactory.requireTargetBinding(p, record, a);
                        return window.allowsHandoff()
                                ? null
                                : DestinationPublishResult.unknown(StableCode.CAPABILITY_UNAVAILABLE, null);
                    },
                    first -> {
                        currentOwner.run();
                        assertTrue(state.owner().equals(first.body().owner()));
                        credential.requireActive();
                        state.requireNativeOwnership(
                                first, TargetBaselinePublicationFixture.clock(System.currentTimeMillis()));
                        currentOwner.run();
                    },
                    (p, record, result) -> {
                        try {
                            admitted.requireSame(p);
                            if (result.disposition() != DestinationPublishResult.Disposition.PUBLISHED) {
                                final var originalFailure =
                                        started.join().failure().orElse(sdkFailure.get());
                                throw new IllegalStateException(
                                        "Native P1 " + result.stableCode() + ", sends=" + sends.get() + ", Journal="
                                                + journal.journal().records().stream()
                                                        .map(PulsarAttemptJournal.JournalRecord::kind)
                                                        .toList(),
                                        originalFailure);
                            }
                            verifyDelivery(reader, producerName, publication, record, artifacts, result);
                            actual.set(result);
                            return state.nativeOutcomeContext(p, result);
                        } catch (Exception | AssertionError failure) {
                            branch.completeExceptionally(failure);
                            throw new IllegalStateException(
                                    "Native P1 result failed independent verification", failure);
                        }
                    },
                    new TargetPublishOutcomeMutationFactory(
                            1, state.fixture().keys.getPrivate()),
                    proposal -> {
                        branch.complete(proposal);
                        if (interruptHandoff) {
                            throw interrupted;
                        }
                    },
                    io);
            final var bytes = state.message().inlinePayload();
            final var submission = engine.submit(PayloadForPublish.inline(bytes), ResolvedPayload.of(bytes));
            started.complete(submission);
            final var outcome = branch.get(60, TimeUnit.SECONDS);
            io.submit(() -> {}).get(10, TimeUnit.SECONDS);
            assertEquals(outcome, submission.mutation().orElseThrow());
            assertNull(sdkFailure.get());
            assertEquals(1, sends.get());
            records = journal.journal().records();
            assertEquals(
                    List.of(
                            PulsarAttemptJournal.RecordKind.MAPPED,
                            PulsarAttemptJournal.RecordKind.OWNERSHIP_STARTED,
                            PulsarAttemptJournal.RecordKind.PUBLISHED),
                    records.stream()
                            .map(PulsarAttemptJournal.JournalRecord::kind)
                            .toList());
            if (interruptHandoff) {
                assertSame(interrupted, submission.failure().orElseThrow());
                assertFalse(submission.handedOff());
                assertNull(state.outcome());
                assertEquals(
                        TargetQuotaAttemptBudget.Phase.ADMITTED,
                        state.attemptBudget().phase());
                assertArrayEquals(
                        initial.canonicalBytes(), state.attemptBudget().canonicalBytes());
                assertEquals(
                        state.admissionSource().offset() + 1,
                        source.requireOriginalAndCaptureBarrier(state.admission(), state.admissionSource())
                                .exclusiveOffset());
                return;
            }
            final var applied = state.applyOutcome(outcome, actual.get());
            assertEquals(StableCode.OK, applied.stableCode());
            assertEquals(
                    state.admissionSource().offset() + 1, state.outcomeSource().offset());
            assertEquals(
                    state.outcomeSource().offset() + 1,
                    source.requireOriginalAndCaptureBarrier(outcome, state.outcomeSource())
                            .exclusiveOffset());
            final var resolved = state.attemptBudget();
            assertEquals(GenerationAggregateState.HANDED_OFF, state.message().aggregateState());
            assertEquals(TargetQuotaAttemptBudget.Phase.RESOLVED_AWAITING_FLOOR, resolved.phase());
            assertEquals(initial.allocated(), resolved.allocated());
            assertEquals(0, resolved.effectiveCharge().amount(CapacityDimension.INFLIGHT_MESSAGES));
            assertNull(resolved.floorDigest());
        } finally {
            io.shutdown();
            assertTrue(io.awaitTermination(10, TimeUnit.SECONDS));
        }
        try (var replayClient = credential.openClient();
                var replay = openJournal(replayClient, tls, publication, journalAuthority)) {
            assertEquals(3, replay.replayedRecords());
            final var readBack = replay.journal().records();
            for (int index = 0; index < records.size(); index++) {
                assertArrayEquals(
                        records.get(index).canonicalBytes(), readBack.get(index).canonicalBytes());
            }
        }
        System.out.printf(
                "Native P1 Source Admission offset=%d, Outcome offset=%d, original policy revision=%d: "
                        + "HANDED_OFF, inflight=0, retained allocation awaiting Floor; Journal replayed %d records%n",
                state.admissionSource().offset(),
                state.outcomeSource().offset(),
                publication.policyHead().oxiaVersion(),
                records.size());
    }

    static PulsarClientArtifactAttemptJournal openJournal(
            PulsarClient client, PublishingTls tls, TargetNativePublicationBinding publication, Runnable currentOwner)
            throws Exception {
        final var resource = tls.journalResource();
        return PulsarClientArtifactAttemptJournal.openTarget(
                client,
                publication.channel().context().sourceShard(),
                resource,
                "native-attempt-journal",
                "native-attempt-replay",
                Duration.ofSeconds(10),
                16,
                4L << 20,
                (shard, physical) -> {
                    assertEquals(publication.channel().context().sourceShard(), shard);
                    assertTrue(resource.sameIdentity(physical));
                    currentOwner.run();
                });
    }

    private static void verifyDelivery(
            GuardedConsumer<byte[]> reader,
            String producerName,
            TargetNativePublicationBinding publication,
            PulsarPreparedRecord record,
            ArtifactGenerationSet artifacts,
            DestinationPublishResult result)
            throws Exception {
        assertEquals(DestinationPublishResult.Disposition.PUBLISHED, result.disposition());
        final var evidence = PublishEvidence.decode(result.evidence());
        evidence.requireNativeTargetPublishedBinding(publication);
        PulsarSendAckEvidence.requireRecordBinding(evidence, record, artifacts);
        final var fields = QueryCodecSupport.read(evidence.branch(), "Native P1 ACK");
        final long ackAt = result.brokerPersistenceTimeEpochMs();
        final long deliverAt = publication.deliverAtEpochMs();
        assertTrue(ackAt < deliverAt);
        final var attestation = reader.resourceGuardAttestation().orElseThrow();
        assertArrayEquals(
                publication.channel().context().resourceGuardAttestationDigest(),
                PulsarClientArtifactSourceRecordConsumer.attestationDigest(attestation));
        final long generation = reader.connectionGeneration();
        assertTrue(generation > 0);
        final long remaining = deliverAt - System.currentTimeMillis();
        assertTrue(remaining > 150, "Native ACK must allow a bounded pre-delivery observation");
        assertNull(reader.receive(100, TimeUnit.MILLISECONDS));
        final var message = reader.receive(45, TimeUnit.SECONDS);
        final long received = System.currentTimeMillis();
        assertNotNull(message);
        assertEquals(generation, reader.connectionGeneration());
        assertEquals(attestation, reader.resourceGuardAttestation().orElseThrow());
        assertEquals(reader.getTopic(), message.getTopicName());
        final var actualId = (MessageIdAdv) message.getMessageId();
        assertEquals(0, Math.max(0, actualId.getPartitionIndex()));
        assertEquals(number(fields, 4), actualId.getLedgerId());
        assertEquals(number(fields, 5), actualId.getEntryId());
        assertEquals(number(fields, 6), Math.max(0, actualId.getBatchIndex()));
        assertEquals(number(fields, 13), message.getSequenceId());
        assertEquals(ackAt, message.getBrokerPublishTime().orElseThrow());
        assertEquals(producerName, message.getProducerName());
        assertArrayEquals(
                Bytes.sha256(Bytes.utf8(producerName)),
                QueryCodecSupport.fixed(QueryCodecSupport.field(fields, 9), 9, 32));
        assertArrayEquals(record.resolvedPayload().bytes(), message.getData());
        for (var property : record.finalReservedProperties()) {
            assertEquals(property.value(), message.getProperty(property.key()));
        }
        assertEquals(deliverAt, ((MessageImpl<?>) message).getDeliverAtTime());
        assertTrue(received >= deliverAt);
        System.out.printf(
                "Native P1 guarded ACK ledger=%d entry=%d sequence=%d ackAt=%d deliverAt=%d consumerAt=%d%n",
                actualId.getLedgerId(), actualId.getEntryId(), message.getSequenceId(), ackAt, deliverAt, received);
    }

    private static long number(List<com.nereusstream.delay.protocol.CanonicalProtobuf.Reader.Field> fields, int field) {
        return QueryCodecSupport.uint(QueryCodecSupport.field(fields, field), field);
    }

    private static TrustedUtcClock approvedClock() {
        final var clock = TrustedUtcClock.forProcessMonotonicTime(new TrustedUtcClock.Config(1_000, 3_000, 300, 0));
        final long now = System.currentTimeMillis();
        assertTrue(clock.observe(new TrustedUtcIntervalEvidence(
                        now - 1,
                        now + 1,
                        TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                        Bytes.utf8("native-component-utc"),
                        1,
                        1,
                        System.nanoTime(),
                        Bytes.sha256(Bytes.utf8("test clock")),
                        0,
                        null))
                .qualified());
        return clock;
    }
}
