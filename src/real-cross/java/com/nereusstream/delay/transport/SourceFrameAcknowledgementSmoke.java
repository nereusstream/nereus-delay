package com.nereusstream.delay.transport;

import com.nereusstream.delay.ownership.SourceAcknowledgement;
import com.nereusstream.delay.ownership.SourceRecordConsumer;
import com.nereusstream.delay.ownership.SourceReplayEntry;
import com.nereusstream.delay.ownership.SourceReplayRecord;
import com.nereusstream.delay.ownership.TargetWorkerSourceRuntimeFactory;
import com.nereusstream.delay.ownership.TargetWorkerSourceStartup;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.DestinationLaneId;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.OrderingMode;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.PulsarSourcePosition;
import com.nereusstream.delay.protocol.RouteIncarnation;
import com.nereusstream.delay.protocol.ScheduleIntent;
import com.nereusstream.delay.protocol.ShardId;
import com.nereusstream.delay.protocol.SourcePosition;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.Arrays;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerResourceGuard;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.TopicResourceGuard;
import org.apache.pulsar.client.api.TopicResourceGuardAttestation;

/** Deterministic adapter ACK/cleanup regression using the locked SDK APIs and controlled native results. */
public final class SourceFrameAcknowledgementSmoke {
    private static final String TOPIC = "source-frame-ack";
    private static final String CLUSTER = "source-frame-ack-cluster";
    private static final ShardId SHARD = new ShardId(RouteIncarnation.random(), 0);

    private SourceFrameAcknowledgementSmoke() {}

    public static void main(String[] arguments) throws Exception {
        for (boolean pulsar : new boolean[] {false, true}) {
            if (arguments.length > 0 && !arguments[0].equals(pulsar ? "pulsar" : "kafka")) {
                continue;
            }
            verifyPendingCleanup(pulsar, false);
            verifyPendingCleanup(pulsar, true);
            verifyUncertainAck(pulsar, 0);
            if (pulsar) {
                verifyUncertainAck(true, 1);
                verifyUncertainAck(true, 2);
            }
            System.out.println((pulsar ? "Pulsar" : "Kafka") + " frame ACK/cleanup regression passed");
        }
    }

    private static void verifyPendingCleanup(boolean pulsar, boolean close) throws Exception {
        final var fixture = new Fixture(pulsar);
        require(
                fixture.ack().disposition() == SourceAcknowledgement.Disposition.ACKED,
                "confirmed ACK was lost while read cleanup remained pending");
        require(fixture.ackCalls == 1 && fixture.releases == 0, "confirmed ACK released original capacity");
        require(
                fixture.ack().disposition() == SourceAcknowledgement.Disposition.ACKED && fixture.ackCalls == 1,
                "cleanup pending repeated the native ACK");
        require(read(fixture.source, "acknowledgedFrame") == fixture.raw, "confirmed raw frame was discarded");
        if (close) {
            for (int attempt = 0; attempt < 2; attempt++) {
                try {
                    fixture.source.close();
                    throw new AssertionError("close completed with a live read loan");
                } catch (TargetWorkerSourceStartup.FrameCapacityUnavailable expected) {
                    require(fixture.releases == 0, "pending close returned original capacity");
                }
            }
            require(fixture.closeCalls == 1, "close repeated the native shutdown");
        } else {
            require(
                    fixture.source.poll().isEmpty() && fixture.source.poll().isEmpty(),
                    "pending cleanup admitted another frame");
            require(fixture.readCalls == 0 && fixture.releases == 0, "pending cleanup entered native receive");
            fixture.cleanupFailure = true;
            try {
                fixture.source.poll();
                throw new AssertionError("cleanup failure was hidden");
            } catch (IllegalStateException expected) {
                require(
                        fixture.releases == 0 && read(fixture.source, "acknowledgedFrame") == fixture.raw,
                        "cleanup failure dropped original responsibility");
            }
            fixture.cleanupFailure = false;
            require(
                    fixture.ack().disposition() == SourceAcknowledgement.Disposition.ACKED && fixture.ackCalls == 1,
                    "cleanup failure changed the confirmed ACK");
        }
        fixture.exited = true;
        if (close) {
            fixture.source.close();
            fixture.source.close();
            require(fixture.closeCalls == 1, "idempotent close repeated native shutdown");
        } else {
            if (pulsar) {
                require(fixture.source.poll().isEmpty(), "empty native receive produced a frame");
            } else {
                try {
                    fixture.source.poll();
                    throw new AssertionError("next native poll was not reached");
                } catch (NextKafkaPoll expected) {
                    // Stop at the next native poll without fabricating a new qualified Target frame.
                }
            }
            require(fixture.readCalls == 1, "cleanup exit did not reopen native receive");
            fixture.source.close();
        }
        require(fixture.releaseRequested && fixture.releases == 1, "original capacity was not released exactly once");
        require(
                read(fixture.source, "acknowledgedFrame") == null && read(fixture.source, "frameDecode") == null,
                "completed cleanup retained the acknowledged frame");
    }

    private static void verifyUncertainAck(boolean pulsar, int generationChange) throws Exception {
        final var fixture = new Fixture(pulsar);
        fixture.failAck = generationChange == 0;
        if (generationChange == 1) {
            fixture.generation++;
        }
        fixture.changeGenerationOnAck = generationChange == 2;
        require(
                fixture.ack().disposition() == SourceAcknowledgement.Disposition.UNKNOWN,
                "failed ACK or changed connection became confirmed");
        require(
                read(fixture.source, "inFlight") == fixture.raw && fixture.releases == 0 && !fixture.releaseRequested,
                "uncertain ACK released the original frame");
        require(fixture.ackCalls == (generationChange == 1 ? 0 : 1), "unexpected native ACK submission");
    }

    private static final class Fixture implements TargetWorkerSourceRuntimeFactory.FrameReadLoan {
        private final boolean pulsar;
        private final SourceRecordConsumer source;
        private final SourceReplayEntry entry;
        private final Object raw;
        private long generation = 1;
        private int ackCalls, readCalls, closeCalls, releases;
        private boolean exited, releaseRequested, cleanupFailure, failAck, changeGenerationOnAck;

        @SuppressWarnings("unchecked")
        private Fixture(boolean pulsar) throws Exception {
            this.pulsar = pulsar;
            final SourcePosition position;
            if (pulsar) {
                final var incarnation = Bytes.sha256(Bytes.utf8(TOPIC));
                final var guard = new TopicResourceGuard(CLUSTER, incarnation, 1);
                final var attestation = new TopicResourceGuardAttestation(guard, TOPIC, 0);
                final var consumer = (org.apache.pulsar.client.api.GuardedConsumer<byte[]>) Proxy.newProxyInstance(
                        getClass().getClassLoader(),
                        new Class<?>[] {org.apache.pulsar.client.api.GuardedConsumer.class},
                        (proxy, method, args) -> switch (method.getName()) {
                            case "resourceGuard" -> guard;
                            case "resourceGuardAttestation" -> Optional.of(attestation);
                            case "connectionGeneration" -> generation;
                            case "getTopic" -> TOPIC;
                            case "acknowledge" -> nativeAck();
                            case "receive" -> nativeRead();
                            case "closeAsync" -> nativeClose();
                            default -> throw new AssertionError(method.getName());
                        });
                source = PulsarClientArtifactSourceRecordConsumer.forTarget(
                        consumer, guard, SHARD, TOPIC, Duration.ofMillis(10));
                position = new PulsarSourcePosition(
                        SHARD, incarnation, TOPIC, 1, 2, 0, 1, PulsarSourcePosition.EntryKind.NON_BATCH, 3);
                raw = Proxy.newProxyInstance(
                        getClass().getClassLoader(), new Class<?>[] {Message.class}, (proxy, method, args) -> {
                            throw new AssertionError(method.getName());
                        });
                write(source, "inFlightProof", invoke(source, "requireProof"));
            } else {
                final var topicId = UUID.randomUUID();
                final var guard = new ConsumerResourceGuard(
                        CLUSTER,
                        TOPIC,
                        new org.apache.kafka.common.Uuid(
                                topicId.getMostSignificantBits(), topicId.getLeastSignificantBits()),
                        0);
                final var consumer =
                        (org.apache.kafka.clients.consumer.GuardedConsumer<byte[], byte[]>) Proxy.newProxyInstance(
                                getClass().getClassLoader(),
                                new Class<?>[] {org.apache.kafka.clients.consumer.GuardedConsumer.class},
                                (proxy, method, args) -> switch (method.getName()) {
                                    case "resourceGuard" -> guard;
                                    case "assign" -> null;
                                    case "commitSync" -> nativeAck();
                                    case "pollGuarded" -> nativeRead();
                                    case "close" -> nativeClose();
                                    default -> throw new AssertionError(method.getName());
                                });
                source = KafkaClientArtifactSourceRecordConsumer.forTarget(
                        consumer, CLUSTER, topicId, SHARD, TOPIC, Duration.ofMillis(10));
                position = new KafkaSourcePosition(SHARD, CLUSTER, topicId, 2, null, 3);
                final var type = Arrays.stream(source.getClass().getDeclaredClasses())
                        .filter(candidate -> candidate.getSimpleName().equals("BufferedRecord"))
                        .findFirst()
                        .orElseThrow();
                final var constructor = type.getDeclaredConstructors()[0];
                constructor.setAccessible(true);
                raw = constructor.newInstance(
                        new ConsumerRecord<byte[], byte[]>(TOPIC, 0, 2, null, new byte[] {1}), null);
            }
            final var command = PreparedCommand.schedule(
                    SHARD,
                    new ScheduleIntent(
                            DestinationLaneId.derive(Bytes.utf8(TOPIC)), 10, 20, OrderingMode.BEST_EFFORT, new byte[] {1
                            }),
                    30);
            final byte[] attestation = pulsar
                    ? PulsarClientArtifactSourceRecordConsumer.attestationDigest(new TopicResourceGuardAttestation(
                            new TopicResourceGuard(CLUSTER, Bytes.sha256(Bytes.utf8(TOPIC)), 1), TOPIC, 0))
                    : null;
            entry = new SourceReplayRecord(command, position, pulsar ? generation : null, attestation);
            // Reflection models an already delivered frame and its existing loan, without minting Source/M authority.
            final var constructor = TargetWorkerSourceStartup.FrameDecodeLoan.class.getDeclaredConstructor(
                    TargetWorkerSourceRuntimeFactory.SourceFrameContract.class,
                    Runnable.class,
                    Consumer.class,
                    SourcePosition.class,
                    long.class,
                    long.class,
                    Long.class,
                    byte[].class);
            constructor.setAccessible(true);
            final var loan = constructor.newInstance(
                    null,
                    (Runnable) () -> releases++,
                    (Consumer<TargetWorkerSourceStartup.FrameDecodeLoan>) ignored -> {},
                    position,
                    1L,
                    1L,
                    pulsar ? generation : null,
                    attestation);
            write(loan, "physical", this);
            write(loan, "physicalPending", false);
            write(loan, "decoded", entry);
            write(source, "inFlight", raw);
            write(source, "frameDecode", loan);
            write(source, "decodedFrameEntry", entry);
        }

        private SourceAcknowledgement.AcknowledgementResult ack() throws Exception {
            return (SourceAcknowledgement.AcknowledgementResult) invoke(source, "acknowledge", raw, entry, entry);
        }

        private Object nativeAck() {
            ackCalls++;
            if (failAck) {
                throw new IllegalStateException("native ACK response lost");
            }
            if (changeGenerationOnAck) {
                generation++;
            }
            return null;
        }

        private Object nativeRead() {
            readCalls++;
            if (!pulsar) {
                throw new NextKafkaPoll();
            }
            return null;
        }

        private CompletableFuture<Void> nativeClose() {
            closeCalls++;
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void requireCurrent() {
            throw new AssertionError("this fixture only exercises already delivered frame cleanup");
        }

        @Override
        public void requestRelease() {
            releaseRequested = true;
            if (cleanupFailure) {
                throw new IllegalStateException("original cleanup failed");
            }
        }

        @Override
        public boolean cleanupComplete() {
            return releaseRequested && exited;
        }
    }

    private static Object read(Object target, String name) throws Exception {
        final var field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(target);
    }

    private static void write(Object target, String name, Object value) throws Exception {
        final var field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        field.set(target, value);
    }

    private static Object invoke(Object target, String name, Object... arguments) throws Exception {
        final var method = Arrays.stream(target.getClass().getDeclaredMethods())
                .filter(candidate -> candidate.getName().equals(name))
                .findFirst()
                .orElseThrow();
        method.setAccessible(true);
        try {
            return method.invoke(target, arguments);
        } catch (InvocationTargetException failure) {
            if (failure.getCause() instanceof RuntimeException runtime) {
                throw runtime;
            }
            if (failure.getCause() instanceof Error error) {
                throw error;
            }
            throw failure;
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    private static final class NextKafkaPoll extends RuntimeException {
        private static final long serialVersionUID = 1L;
    }
}
