package com.nereusstream.delay.runtime;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.adapter.BoundedDestinationPublishAdapter;
import com.nereusstream.delay.adapter.DestinationPhysicalAdmission;
import com.nereusstream.delay.adapter.DestinationPublishAdapter;
import com.nereusstream.delay.adapter.DestinationPublishResult;
import com.nereusstream.delay.adapter.TargetOrdinaryPublishRequest;
import com.nereusstream.delay.ownership.TargetOrdinaryPublishExecutor;
import com.nereusstream.delay.ownership.TargetPublishOutcomeMutationFactory;
import com.nereusstream.delay.ownership.TargetSdkArtifactIdentity;
import com.nereusstream.delay.protocol.ArtifactGenerationSet;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CanonicalTargetPartition;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.PayloadForPublish;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.PulsarSourceLock;
import com.nereusstream.delay.protocol.ResolvedPayload;
import com.nereusstream.delay.protocol.StableCode;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.scheduler.WorkClass;
import com.nereusstream.delay.scheduler.WorkClassExecutionRegistry;
import com.nereusstream.delay.scheduler.WorkClassPolicy;
import com.nereusstream.delay.scheduler.WorkClassRuntimeConfig;
import com.nereusstream.delay.transport.TargetBaselineKafkaBroker;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.EnumMap;
import java.util.HexFormat;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.kafka.clients.producer.GuardedProducer;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Actual Source and Target I/O; registration, Owner, clock, capacity, credential and schema grants are test inputs. */
class TargetBaselinePublicationRealKafkaTest {
    @TempDir
    Path directory;

    @Test
    @Tag("real-service")
    void sourceAppliedBaselineAdmissionPublishesOnceAndAppliesItsOriginalOutcome() throws Exception {
        final var identity = new TargetProtocolStoreTestFixture();
        requireSdk();
        try (var broker = new TargetBaselineKafkaBroker(
                        required("kafkaBootstrap"),
                        required("kafkaSourceTopic"),
                        required("kafkaTargetTopic"),
                        identity.scope.shard());
                var state = TargetBaselinePublicationFixture.open(
                        directory, broker.target(), artifacts(), new TargetBaselinePublicationFixture.Source() {
                            @Override
                            public KafkaSourcePosition append(SystemMutation mutation) throws Exception {
                                return broker.append(mutation);
                            }

                            @Override
                            public KafkaSourcePosition append(PreparedCommand command) throws Exception {
                                return broker.append(command);
                            }
                        })) {
            deliver(broker, state);
        }
    }

    @Test
    @Tag("real-service")
    void publishesSecondDomainWhileFirstChannelIsFull() throws Exception {
        requireSdk();
        TwoDomainKafkaPublication.run(directory);
    }

    record Delivered(TargetOrdinaryPublishRequest request, DestinationPublishResult actualResult) {
        Delivered {
            java.util.Objects.requireNonNull(request, "original actual SDK request");
            java.util.Objects.requireNonNull(actualResult, "original actual SDK result");
        }
    }

    static Delivered deliver(TargetBaselineKafkaBroker broker, TargetBaselinePublicationFixture state)
            throws Exception {
        return deliver(state, broker.target(), () -> broker.adapter(state.channel()), broker::requirePublished);
    }

    @FunctionalInterface
    interface PublishedRecord {
        void require(TargetOrdinaryPublishRequest request, DestinationPublishResult result) throws Exception;
    }

    static Delivered deliver(
            TargetBaselinePublicationFixture state,
            CanonicalTargetPartition target,
            Callable<DestinationPublishAdapter> opening,
            PublishedRecord record)
            throws Exception {
        final long wait = state.deliverAtEpochMs() - System.currentTimeMillis();
        if (wait > 0) {
            if (wait > 5000) {
                throw new IllegalStateException("fixture due time exceeds this bounded scenario");
            }
            TimeUnit.MILLISECONDS.sleep(wait);
        }
        final var applied = state.admit(System.currentTimeMillis());
        assertEquals(4, applied.body().bodyVersion());
        assertArrayEquals(
                state.admissionSource().canonicalBytes(), applied.source().canonicalBytes());
        return deliverApplied(state, target, opening, record, () -> {});
    }

    static Delivered deliverApplied(
            TargetBaselinePublicationFixture state,
            CanonicalTargetPartition target,
            Callable<DestinationPublishAdapter> opening,
            PublishedRecord record,
            Runnable requireOwner)
            throws Exception {
        return completePublication(state, target, opening, record, requireOwner, true);
    }

    static Delivered stopBeforeSource(
            TargetBaselinePublicationFixture state,
            CanonicalTargetPartition target,
            Callable<DestinationPublishAdapter> opening,
            PublishedRecord record,
            Runnable requireOwner)
            throws Exception {
        return completePublication(state, target, opening, record, requireOwner, false);
    }

    private static Delivered completePublication(
            TargetBaselinePublicationFixture state,
            CanonicalTargetPartition target,
            Callable<DestinationPublishAdapter> opening,
            PublishedRecord record,
            Runnable requireOwner,
            boolean appendOutcome)
            throws Exception {
        final var physical = new DestinationPhysicalAdmission(1, 1 << 20);
        final String cluster =
                switch (target.resource().kind()) {
                    case KAFKA -> target.resource().kafka().authenticatedClusterId();
                    case PULSAR -> target.resource().pulsar().authenticatedClusterId();
                };
        physical.registerTargetCluster(cluster, 1, 1 << 20);
        physical.registerTargetChannel(
                new DestinationPhysicalAdmission.TargetChannelSpec(state.channel(), target, 1, 1 << 20, 1, 1 << 20));
        physical.openTargetReady(state.channel());
        return completePublication(state, opening, record, requireOwner, appendOutcome, physical);
    }

    static Delivered completePublication(
            TargetBaselinePublicationFixture state,
            Callable<DestinationPublishAdapter> opening,
            PublishedRecord record,
            Runnable requireOwner,
            boolean appendOutcome,
            DestinationPhysicalAdmission physical)
            throws Exception {
        return completePublication(state, opening, record, requireOwner, appendOutcome, physical, workClasses());
    }

    static Delivered completePublication(
            TargetBaselinePublicationFixture state,
            Callable<DestinationPublishAdapter> opening,
            PublishedRecord record,
            Runnable requireOwner,
            boolean appendOutcome,
            DestinationPhysicalAdmission physical,
            WorkClassExecutionRegistry classes)
            throws Exception {
        final var initial = physical.workerSnapshot();
        final var io = new ThreadPoolExecutor(
                1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(4), new ThreadPoolExecutor.AbortPolicy());
        final var first = new CompletableFuture<SystemMutationResult>();
        final var result = new AtomicReference<DestinationPublishResult>();
        final var originalRequest = new AtomicReference<TargetOrdinaryPublishRequest>();
        final var stopped = new IllegalStateException("test interruption before original Source append");
        try (var bounded = new BoundedDestinationPublishAdapter(opening.call(), physical, classes, io)) {
            final var sender = new TargetOrdinaryPublishExecutor(
                    bounded,
                    state.artifacts(),
                    state::currentApplied,
                    request -> {
                        requireOwner.run();
                        state.requireCurrent(request);
                        final var active = physical.targetChannelSnapshot(state.channel());
                        assertEquals(1, active.activeRequests());
                        assertEquals(request.physicalByteCharge(), active.activeBytes());
                        assertEquals(
                                initial.activeRequests() + 1,
                                physical.workerSnapshot().activeRequests());
                        assertEquals(
                                initial.activeBytes() + request.physicalByteCharge(),
                                physical.workerSnapshot().activeBytes());
                        return null;
                    },
                    (request, observed) -> {
                        try {
                            record.require(request, observed);
                            originalRequest.set(request);
                            result.set(observed);
                            return state.outcomeContext(request, observed);
                        } catch (Exception | AssertionError failure) {
                            first.completeExceptionally(failure);
                            throw new IllegalStateException("actual Target record verification failed", failure);
                        }
                    },
                    new TargetPublishOutcomeMutationFactory(
                            1, state.fixture().keys.getPrivate(), at -> requireOwner.run()),
                    mutation -> {
                        if (!appendOutcome) {
                            first.completeExceptionally(stopped);
                            throw stopped;
                        }
                        try {
                            requireOwner.run();
                            first.complete(state.applyOutcome(mutation, result.get()));
                        } catch (Exception | AssertionError failure) {
                            first.completeExceptionally(failure);
                            throw new IllegalStateException("actual Source Outcome application failed", failure);
                        }
                    },
                    io);
            final var payload = state.message().inlinePayload();
            final var submitted = sender.submit(PayloadForPublish.inline(payload), ResolvedPayload.of(payload));
            try {
                final var appliedOutcome = first.get(60, TimeUnit.SECONDS);
                assertTrue(appendOutcome);
                assertEquals(ApplyStatus.APPLIED, appliedOutcome.applyStatus());
                assertEquals(StableCode.OK, appliedOutcome.stableCode());
            } catch (java.util.concurrent.ExecutionException failure) {
                if (appendOutcome || failure.getCause() != stopped) {
                    throw failure;
                }
            }
            // The handoff completes its original callback after recording the exact Source first.
            io.submit(() -> {}).get(10, TimeUnit.SECONDS);
            assertEquals(appendOutcome, submitted.handedOff());
            assertNotNull(submitted.mutation().orElseThrow());
            assertEquals(
                    DestinationPublishResult.Disposition.PUBLISHED,
                    submitted.result().orElseThrow().disposition());
            if (appendOutcome) {
                assertTrue(submitted.failure().isEmpty());
                state.assertPublished();
            } else {
                assertEquals(stopped, submitted.failure().orElseThrow());
                assertTrue(submitted
                        .mutation()
                        .orElseThrow()
                        .verifySignature(state.fixture().keys.getPublic()));
                assertNull(state.outcome());
            }
            assertEquals(initial, physical.workerSnapshot());
            assertEquals(0, physical.targetChannelSnapshot(state.channel()).activeRequests());
            if (appendOutcome) {
                System.out.println("Target real Source outcome APPLIED: Admission="
                        + state.admissionSource().offset() + " Outcome="
                        + state.outcomeSource().offset()
                        + "; exact Message/attempt terminal and retained budget verified.");
            }
            return new Delivered(originalRequest.get(), result.get());
        } finally {
            io.shutdown();
            if (!io.awaitTermination(30, TimeUnit.SECONDS)) {
                throw new IllegalStateException("the original bounded completion executor has not exited");
            }
        }
    }

    static void requireSdk() throws Exception {
        final byte[] sdk = Bytes.sha256(Files.readAllBytes(Path.of(required("kafkaClientJar"))));
        TargetSdkArtifactIdentity.requireExact(GuardedProducer.class, sdk);
        System.out.println("Target BASELINE guarded SDK: " + HexFormat.of().formatHex(sdk) + " from "
                + GuardedProducer.class.getProtectionDomain().getCodeSource().getLocation());
    }

    static ArtifactGenerationSet artifacts() {
        return ArtifactGenerationSet.current(
                1, PulsarSourceLock.digest(), Bytes.sha256(Bytes.utf8("target-baseline-component-schema-fixture")));
    }

    static String required(String key) {
        final String value = System.getProperty("nereus.delay." + key);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("missing real-service property " + key);
        }
        return value;
    }

    static WorkClassExecutionRegistry workClasses() {
        final var policies = new EnumMap<WorkClass, WorkClassPolicy>(WorkClass.class);
        for (var work : WorkClass.values()) {
            final boolean protectedClass = work != WorkClass.QUERY && work != WorkClass.CHECKPOINT;
            policies.put(
                    work,
                    new WorkClassPolicy(
                            1,
                            2,
                            2L << 20,
                            1,
                            2L << 20,
                            30_000_000_000L,
                            protectedClass ? 1 : 0,
                            protectedClass ? 1 : 0,
                            work == WorkClass.LEASE_FENCE));
        }
        return new WorkClassExecutionRegistry(
                new WorkClassRuntimeConfig(
                        policies, TimeUnit.SECONDS.toNanos(1), TimeUnit.SECONDS.toNanos(60), 16, 4L << 20),
                System::nanoTime);
    }
}
