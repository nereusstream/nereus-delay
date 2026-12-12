package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.runtime.TargetBaselinePublicationRealKafkaTest.required;
import static com.nereusstream.delay.runtime.TargetSourceHistoryMtlsRealKafkaTest.prepareAccess;
import static com.nereusstream.delay.runtime.TargetSourceHistoryMtlsRealKafkaTest.probeAccess;
import static com.nereusstream.delay.runtime.TargetSourceHistoryMtlsRealKafkaTest.probeEvidence;
import static com.nereusstream.delay.runtime.TargetSourceHistoryMtlsRealKafkaTest.requireRetention;
import static com.nereusstream.delay.runtime.TargetSourceHistoryMtlsRealKafkaTest.retain;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.ownership.OwnerLease;
import com.nereusstream.delay.ownership.OxiaOwnerLeaseStore;
import com.nereusstream.delay.ownership.SourceAssignment;
import com.nereusstream.delay.ownership.SourceBacklogTestBridge;
import com.nereusstream.delay.ownership.SourceReplaySuccessor;
import com.nereusstream.delay.ownership.SourceTransportCredentialAuthorization.Operation;
import com.nereusstream.delay.ownership.TargetSourceApplyRuntime;
import com.nereusstream.delay.ownership.TargetSourceBacklog;
import com.nereusstream.delay.ownership.TargetSourceBacklogAdmission;
import com.nereusstream.delay.ownership.TargetSourceBacklogCache;
import com.nereusstream.delay.ownership.TargetWorkerOwnerActivation;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CommandCodec;
import com.nereusstream.delay.protocol.DelayMessageId;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.MessagePrecondition;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.RouteLifecycle;
import com.nereusstream.delay.protocol.ShardId;
import com.nereusstream.delay.protocol.StableCode;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.ShardStoreConfig;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.store.WorkerRuntimeTestSupport;
import com.nereusstream.delay.submission.SubmissionPlanException;
import com.nereusstream.delay.transport.KafkaClientArtifactTargetSourceBacklog;
import com.nereusstream.delay.transport.TargetBaselineKafkaBroker;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** An independent, read-only observer of an initialized K1 Shard. No Worker or ingress writer is started. */
class TargetSourceObservationMtlsRealKafkaTest {
    private static final long FRESH_NANOS = TimeUnit.SECONDS.toNanos(60);
    private static final TargetSourceBacklog.Limits READ =
            new TargetSourceBacklog.Limits(3, 3L << 20, 1 << 20, TimeUnit.SECONDS.toNanos(30));

    @Test
    @Tag("real-service")
    void blocksAtTwoPendingFramesThenRejectsFreshObservationAfterOwnerRelease(@TempDir Path directory)
            throws Exception {
        final var bootstrap = required("kafkaBootstrap");
        final var topic = required("kafkaSourceTopic");
        final var target = required("kafkaTargetTopic");
        final var sdk = Path.of(required("kafkaClientJar"));
        TargetBaselineKafkaBroker.requireSourceSdk(sdk);
        final byte[] sdkHash = Bytes.sha256(Files.readAllBytes(sdk));
        final var clients =
                Path.of(System.getenv("NEREUS_DELAY_K2_TLS_DIRECTORY")).resolve("clients");
        final var reader = TargetKafkaReceiptMtlsFixture.configuration(clients, bootstrap, "history");
        final var writer = TargetKafkaReceiptMtlsFixture.configuration(clients, bootstrap, "worker");
        final long until = System.currentTimeMillis() + 240_000;
        final var fixture = new TargetProtocolStoreTestFixture(until, until);
        final var shard = fixture.scope.shard();
        final var config = ShardStoreConfig.defaults(directory.resolve("store"));
        final String prefix = "k1-observe/" + UUID.randomUUID();
        try (var setup = Admin.create(TargetKafkaReceiptMtlsFixture.configuration(clients, bootstrap, "bootstrap"))) {
            final var grants = prepareAccess(setup, topic, target);
            try (var broker = new TargetBaselineKafkaBroker(bootstrap, topic, target, shard, writer);
                    var resources = WorkerRuntimeTestSupport.openWithSyntheticObservation(config);
                    var store = ShardStore.createTarget(config, shard, resources);
                    var session = TargetNativeRecoveryRealKafkaTest.connect(
                            required("oxiaServiceAddress"), "default", "k1-observe", prefix)) {
                final var resource = retain(setup, topic);
                final Runnable protect = () -> {
                    broker.requireOpen();
                    requireRetention(setup, resource);
                };
                final var root = fixture.rootOperation.mutation();
                assertTrue(root.verifySignature(fixture.keys.getPublic()));
                final var at = broker.append(root);
                final var initialized = fixture.bootstrap(store, new TargetStoreBackend.WriteLimits(128, 4 << 20), at);
                final var barrier = broker.requireOriginalAndCaptureBarrier(root, at);
                assertEquals(at.offset() + 1, barrier.exclusiveOffset());
                final var assignment = new SourceAssignment(shard, Bytes.sha256(Bytes.utf8(prefix)), 1, barrier);
                final var leases = new OxiaOwnerLeaseStore(session.backend());
                final var acquired = leases.acquire(
                                assignment,
                                "k1-observe",
                                session.sessionIdentity(),
                                System.currentTimeMillis(),
                                180_000)
                        .orElseThrow();
                final var lease = TargetWorkerOwnerActivation.activate(
                        initialized, store, assignment, acquired, leases, System::currentTimeMillis);
                final long sequence = store.latestSequenceNumber();
                final var source = new TargetSourceApplyRuntime(
                        initialized,
                        store,
                        assignment,
                        lease,
                        readOnly(leases, lease, store),
                        new TargetSourceApplyRuntime.Limits(2048, 32L << 20, FRESH_NANOS, 16, 1),
                        System::nanoTime);
                final var pool = new ThreadPoolExecutor(
                        1,
                        1,
                        0,
                        TimeUnit.MILLISECONDS,
                        new ArrayBlockingQueue<>(2),
                        new ThreadPoolExecutor.AbortPolicy());
                final var cache = new TargetSourceBacklogCache(1, FRESH_NANOS, pool, System::nanoTime);
                try {
                    final Map<String, Object> operational = Map.of(
                            "bootstrap.servers",
                            bootstrap,
                            "key.deserializer",
                            ByteArrayDeserializer.class,
                            "value.deserializer",
                            ByteArrayDeserializer.class,
                            "enable.metrics.push",
                            false,
                            "allow.auto.create.topics",
                            false);
                    // Before issuing OBSERVATION, check effective permissions and read the retained anchor
                    // with the same leaf, resource guard and isolation the observation will use.
                    final var fingerprint = probeAccess(clients, setup, reader, topic, grants, at);
                    final var raw = new HashMap<>(reader);
                    raw.putAll(operational);
                    raw.put("client.id", "k1-observe.probe");
                    final var empty = refresh(
                            source,
                            cache,
                            cut -> KafkaClientArtifactTargetSourceBacklog.open(raw, topic, cut, READ, protect));
                    requireSnapshot(empty, at, at, 0, 0, null);
                    final var evidence = probeEvidence(
                            fingerprint,
                            topic,
                            at,
                            Bytes.sha256(Bytes.utf8("OBSERVATION"), empty.tail().canonicalBytes(), root.encodeFrame()));
                    final var verifier = SourceHistoryMtlsVerifier.observe(
                            directory.resolve("credentials"), clients, bootstrap, topic, at, evidence);
                    try {
                        final var receipt = verifier.receipt();
                        for (var role : Operation.values()) {
                            assertEquals(
                                    role == Operation.OBSERVATION || role == Operation.LOOKUP,
                                    receipt.authorization().allows(role));
                        }
                        final var last = exerciseGate(
                                broker,
                                source,
                                cache,
                                at,
                                verifier,
                                protect,
                                cut -> KafkaClientArtifactTargetSourceBacklog.openVerified(
                                        operational,
                                        topic,
                                        cut,
                                        READ,
                                        protect,
                                        receipt,
                                        SourceHistoryMtlsVerifier::now,
                                        sdkHash));
                        assertEquals(
                                last.offset() + 1,
                                broker.requireOriginalAndCaptureBarrier(root, at)
                                        .exclusiveOffset());
                        final var full = cache.get(shard);
                        assertEquals(2, full.records());
                        TargetNativeRecoveryRealKafkaTest.requireCurrent(leases, lease);
                        assertTrue(leases.release(lease));
                        assertTrue(leases.current(shard).isEmpty());
                        assertEquals(
                                "Target source authoritative lease/time changed",
                                assertThrows(IllegalStateException.class, () -> cache.get(shard))
                                        .getMessage());
                        assertFresh(full);
                        assertTrue(lease.validAt(System.currentTimeMillis()));
                        assertEquals(sequence, store.latestSequenceNumber());
                        assertEquals(at, store.appliedShardLogPosition());
                    } finally {
                        verifier.invalidate();
                    }
                } finally {
                    cache.stop();
                    pool.shutdown();
                    assertTrue(pool.awaitTermination(45, TimeUnit.SECONDS));
                    assertTrue(cache.cleanupComplete());
                }
            }
        }
    }

    private static KafkaSourcePosition exerciseGate(
            TargetBaselineKafkaBroker broker,
            TargetSourceApplyRuntime source,
            TargetSourceBacklogCache cache,
            KafkaSourcePosition at,
            SourceHistoryMtlsVerifier verifier,
            Runnable protect,
            Function<TargetSourceBacklog.Cut, KafkaClientArtifactTargetSourceBacklog.Query> open)
            throws Exception {
        final var shard = at.shardId();
        final var route = verifier.route();
        assertEquals(RouteLifecycle.CONTROL_ONLY, route.lifecycle());
        assertEquals(0, route.newScheduleAcceptUntilEpochMs());
        final var proposal = reschedule(shard);
        final int length = CommandCodec.encodeManagedFrame(proposal).length;
        assertTrue(length <= route.maxCommandBytes());
        final var limits = new TargetSourceBacklogAdmission.Limits(2, 1 << 20, 60_000, FRESH_NANOS);
        final var gate = new TargetSourceBacklogAdmission(
                limits, cache::get, System::currentTimeMillis, System::nanoTime, (snapshot, bytes) -> {
                    assertEquals(at, snapshot.cut().applied());
                    assertEquals(length, bytes);
                    protect.run();
                });
        final var first = reschedule(shard);
        final var one = broker.append(first);
        assertEquals(at.offset() + 1, one.offset());
        final long bytes = CommandCodec.encodeManagedFrame(first).length;
        requireSnapshot(refresh(source, cache, open), at, one, 1, bytes, one.brokerPersistenceTimeEpochMs());
        gate.requireAllowed(proposal, route, length);

        final var second = reschedule(shard);
        final var two = broker.append(second);
        assertEquals(one.offset() + 1, two.offset());
        final var full = refresh(source, cache, open);
        requireSnapshot(
                full,
                at,
                two,
                2,
                bytes + CommandCodec.encodeManagedFrame(second).length,
                Math.min(one.brokerPersistenceTimeEpochMs(), two.brokerPersistenceTimeEpochMs()));
        assertTrue(full.bytes() + length < limits.bytes());
        final var blocked =
                assertThrows(SubmissionPlanException.class, () -> gate.requireAllowed(proposal, route, length));
        assertEquals(StableCode.SDK_BACKPRESSURE_NOT_SUBMITTED, blocked.code());
        assertEquals(
                "Source backlog growth/freshness boundary reached",
                blocked.getCause().getMessage());
        assertFresh(full);
        broker.requireOriginal(first, one);
        broker.requireOriginal(second, two);
        return two;
    }

    private static PreparedCommand reschedule(ShardId shard) {
        final long now = System.currentTimeMillis();
        return PreparedCommand.reschedule(
                shard,
                DelayMessageId.random(shard),
                new MessagePrecondition(null, null),
                now + 120_000,
                now + 240_000,
                now + 60_000);
    }

    private static void assertFresh(TargetSourceBacklog.Snapshot snapshot) {
        final long age = System.nanoTime() - snapshot.observedAtNanos();
        final long oldest = System.currentTimeMillis() - snapshot.oldestBrokerPersistenceTimeEpochMs();
        assertTrue(age >= 0 && age < FRESH_NANOS);
        assertTrue(oldest >= 0 && oldest < 60_000);
    }

    private static void requireSnapshot(
            TargetSourceBacklog.Snapshot snapshot,
            KafkaSourcePosition at,
            KafkaSourcePosition tail,
            long records,
            long bytes,
            Long oldest) {
        assertArrayEquals(at.canonicalBytes(), snapshot.cut().applied().canonicalBytes());
        assertArrayEquals(tail.canonicalBytes(), snapshot.tail().canonicalBytes());
        assertEquals(records, snapshot.records());
        assertEquals(bytes, snapshot.bytes());
        assertEquals(oldest, snapshot.oldestBrokerPersistenceTimeEpochMs());
    }

    private static TargetSourceBacklog.Snapshot refresh(
            TargetSourceApplyRuntime source,
            TargetSourceBacklogCache cache,
            Function<TargetSourceBacklog.Cut, KafkaClientArtifactTargetSourceBacklog.Query> open)
            throws Exception {
        final var shard = source.acceptedAssignment().shardId();
        final var query = new AtomicReference<KafkaClientArtifactTargetSourceBacklog.Query>();
        assertTrue(SourceBacklogTestBridge.refresh(source, cache, cut -> {
            final var operation = open.apply(cut);
            query.set(operation);
            return operation;
        }));
        final long started = System.nanoTime();
        while (!cache.state(shard).cleanupComplete()) {
            assertTrue(System.nanoTime() - started < TimeUnit.SECONDS.toNanos(45), "K1 cursor still outstanding");
            TimeUnit.MILLISECONDS.sleep(10);
        }
        final var state = cache.state(shard);
        if (state.failure() != null) {
            throw new AssertionError("K1 Source observation failed", state.failure());
        }
        assertEquals(TargetSourceBacklogCache.Status.READY, state.status());
        assertTrue(query.get().cleanupComplete());
        assertNull(query.get().cleanupFailure());
        return cache.get(shard);
    }

    private static TargetSourceApplyRuntime.Authorities readOnly(
            OxiaOwnerLeaseStore leases, OwnerLease lease, ShardStore store) {
        return new TargetSourceApplyRuntime.Authorities(
                leases,
                SourceReplaySuccessor.strictKafka(),
                entry -> {
                    throw new AssertionError("observer cannot grant");
                },
                entry -> {
                    throw new AssertionError("observer cannot fence");
                },
                entry -> {
                    throw new AssertionError("observer cannot expire");
                },
                entry -> {
                    throw new AssertionError("observer cannot close");
                },
                entry -> {
                    throw new AssertionError("observer cannot change membership");
                },
                (metadata, scope, operation) -> {
                    throw new AssertionError("observer cannot write");
                },
                (metadata, scope) -> TargetNativeRecoveryRealKafkaTest.leaseGuard(leases, lease, store, true),
                entry -> {
                    throw new AssertionError("observer cannot apply commands");
                });
    }
}
