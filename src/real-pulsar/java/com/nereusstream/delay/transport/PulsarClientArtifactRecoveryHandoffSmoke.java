package com.nereusstream.delay.transport;

import com.google.gson.JsonParser;
import com.nereusstream.delay.ownership.SourceReplayRecord;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CommandCodec;
import com.nereusstream.delay.protocol.DelayMessageId;
import com.nereusstream.delay.protocol.MessagePrecondition;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.PulsarActivationBarrier;
import com.nereusstream.delay.protocol.PulsarSourcePosition;
import com.nereusstream.delay.protocol.RouteIncarnation;
import com.nereusstream.delay.protocol.ShardId;
import com.nereusstream.delay.transport.PulsarClientArtifactRecoverySourcePositioner.PositionedGuardProof;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.Arrays;
import java.util.Base64;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.api.GuardedConsumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionMode;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.TopicResourceGuard;

/** Isolated P1 SDK handoff from an independent recovery reader to a durable business subscription. */
public final class PulsarClientArtifactRecoveryHandoffSmoke {
    private static final Duration TIMEOUT = Duration.ofSeconds(12);
    private final String name = System.getenv("PULSAR_TOPIC");
    private final String topic = System.getenv("PULSAR_PHYSICAL_TOPIC");
    private final String subscription = name + "-business";
    private final String path = System.getenv("PULSAR_ADMIN_URL") + "/admin/v2/persistent/public/default/" + name;
    private final String cluster = PulsarClientArtifactClientBuilder.clusterId();
    private final long created = System.currentTimeMillis();
    private final byte[] resource = Bytes.sha256(Bytes.utf8(name));
    private final TopicResourceGuard guard = new TopicResourceGuard(cluster, resource, created);
    private final ShardId shard = new ShardId(RouteIncarnation.random(), 0);

    private PulsarClientArtifactRecoveryHandoffSmoke() {}

    public static void main(String[] args) throws Exception {
        new PulsarClientArtifactRecoveryHandoffSmoke().run();
    }

    private void run() throws Exception {
        require(
                name.matches("[a-zA-Z0-9-]+") && ("persistent://public/default/" + name).equals(topic),
                "expected an isolated physical topic");
        try (var admin = HttpClient.newHttpClient()) {
            createTopic(admin);
            try (var client = PulsarClientArtifactClientBuilder.builder(System.getenv("PULSAR_SERVICE_URL"))
                    .build()) {
                final Sent fourth = handoff(client, admin);
                // The original consumer and its prefetch queue are gone. Never seek this subscription again.
                try (var reopened = PulsarClientArtifactSourceConsumerFactory.createPreparedSource(
                                client, guard, topic, subscription);
                        var first = receive(reopened, current(reopened), fourth)) {
                    System.out.println("P1 recovery handoff passed, first after reopen="
                            + first.message().getMessageId());
                }
            } finally {
                final var deleted =
                        PulsarClientArtifactAdminHttp.request(admin, path + "?force=true", "DELETE", "", TIMEOUT);
                require(
                        deleted.statusCode() / 100 == 2 || deleted.statusCode() == 404,
                        "topic cleanup HTTP " + deleted.statusCode());
            }
        }
    }

    private Sent handoff(PulsarClient client, HttpClient admin) throws Exception {
        try (var business = PulsarClientArtifactSourceConsumerFactory.createPreparedSource(
                        client, guard, topic, subscription);
                var reader = (GuardedConsumer<byte[]>) client.newConsumer(Schema.BYTES)
                        .topic(topic)
                        .subscriptionName(name + "-reader")
                        .subscriptionType(SubscriptionType.Exclusive)
                        .subscriptionMode(SubscriptionMode.NonDurable)
                        .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                        .receiverQueueSize(1)
                        .autoUpdatePartitions(false)
                        .resourceGuard(guard)
                        .subscribe();
                var producer = PulsarClientArtifactProducerFactory.create(
                        client, cluster, resource, topic, created, name + "-issuer")) {
            final PulsarSourcePosition cut;
            try (var original = receive(reader, current(reader), send(producer))) {
                cut = original.position();
            }
            final var active = PulsarClientArtifactRecoverySourcePositioner.seekAfter(
                    business, guard, topic, shard, Optional.of(cut), TIMEOUT);
            final var independent = PulsarClientArtifactRecoverySourcePositioner.seekAfter(
                    reader, guard, topic, shard, Optional.of(cut), TIMEOUT);
            verifyConnections(cut, active, independent);

            final var second = send(producer);
            final var third = send(producer);
            final var start = PulsarRecoveryPrefix.start(cut);
            final PulsarRecoveryPrefix recovered;
            final PulsarSourcePosition through;
            try (var first = receive(reader, independent, second);
                    var last = receive(reader, independent, third)) {
                recovered = last.appendTo(first.appendTo(start));
                through = last.position();
                recovered.requireComplete(through);
            }
            final var fourth = send(producer);
            final String before = markDelete(admin);
            require(!recovered.matchesThrough(start), "empty delivery reached the recovery cut");
            final PulsarRecoveryPrefix partial;
            try (var first = receive(business, active, second)) {
                partial = first.appendTo(start);
                require(!recovered.matchesThrough(partial), "partial delivery reached the recovery cut");
            }
            try (var last = receive(business, active, third)) {
                final var skipped = last.appendTo(start);
                try {
                    recovered.matchesThrough(skipped);
                    throw new AssertionError("accepted the terminal delivery with a missing predecessor");
                } catch (IllegalStateException expected) {
                    System.out.println("P1 rejected missing delivery before C-prime");
                }
                final var changed = third.frame().clone();
                changed[changed.length - 1] ^= 1;
                try {
                    recovered.matchesThrough(partial.append(through, changed.length, Bytes.sha256(changed)));
                    throw new AssertionError("accepted changed wire bytes at the exact terminal position");
                } catch (IllegalStateException expected) {
                    System.out.println("P1 rejected changed wire bytes at C-prime");
                }
                require(before.equals(markDelete(admin)), "subscription advanced before prefix verification");
                require(recovered.matchesThrough(last.appendTo(partial)), "incomplete handoff");
                require(current(business).equals(active) && current(reader).equals(independent), "guard changed");
                try {
                    PulsarClientArtifactSourceConsumerFactory.acknowledgePreparedCumulative(
                            business, last.message(), through, barrier(cut, independent));
                    throw new AssertionError("accepted a different SUBSCRIBE generation at ACK submission");
                } catch (IllegalArgumentException expected) {
                    require(before.equals(markDelete(admin)), "wrong generation advanced the subscription");
                    System.out.println("P1 wrong ACK generation refused before send, mark-delete=" + before);
                }
                PulsarClientArtifactSourceConsumerFactory.acknowledgePreparedCumulative(
                                business, last.message(), through, barrier(cut, active))
                        .get(TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                require(current(business).equals(active), "business generation changed during ACK");
                System.out.println("P1 mark-delete before ACK=" + before + ", cumulative receipt through="
                        + last.message().getMessageId() + ", pending=" + fourth.id());
            }
            return fourth;
        }
    }

    private void verifyConnections(PulsarSourcePosition cut, PositionedGuardProof active, PositionedGuardProof reader) {
        require(
                active.connectionGeneration() != reader.connectionGeneration()
                        && active.attestation().equals(reader.attestation())
                        && Arrays.equals(active.attestationDigest(), reader.attestationDigest()),
                "expected independent connections to the same guarded resource");
        final var barrier = barrier(cut, active);
        barrier.validateSourceConnection(active.connectionGeneration(), active.attestationDigest());
        try {
            barrier.validateSourceConnection(reader.connectionGeneration(), reader.attestationDigest());
            throw new AssertionError("reader generation passed the business barrier");
        } catch (IllegalArgumentException expected) {
            System.out.println("P1 business generation=" + active.connectionGeneration()
                    + ", independent generation rejected by business barrier=" + reader.connectionGeneration());
        }
    }

    private PulsarActivationBarrier barrier(PulsarSourcePosition cut, PositionedGuardProof proof) {
        return new PulsarActivationBarrier(
                shard,
                resource,
                topic,
                cut.ledgerId(),
                cut.entryId(),
                cut.normalizedBatchIndex(),
                cut.batchSize(),
                proof.connectionGeneration(),
                proof.attestationDigest(),
                false);
    }

    private PositionedGuardProof current(GuardedConsumer<byte[]> consumer) {
        return PulsarClientArtifactRecoverySourcePositioner.requireCurrentProof(
                consumer, guard, topic, shard.partition());
    }

    private Sent send(Producer<byte[]> producer) throws Exception {
        final var command = PreparedCommand.cancel(
                shard,
                DelayMessageId.random(shard),
                new MessagePrecondition(null, null),
                System.currentTimeMillis() + 600_000);
        final byte[] frame = CommandCodec.encodeManagedFrame(command);
        final var id = (MessageIdAdv) producer.newMessage().value(frame).send();
        require(
                id.getFirstChunkMessageId() == null && id.getLedgerId() >= 0 && id.getEntryId() >= 0,
                "expected a single physical entry");
        return new Sent(id, frame);
    }

    private Delivery receive(GuardedConsumer<byte[]> consumer, PositionedGuardProof proof, Sent expected)
            throws Exception {
        require(current(consumer).equals(proof), "guard changed before receive");
        final var message = consumer.receive((int) TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        require(message != null, "timed out receiving " + expected.id());
        try {
            require(current(consumer).equals(proof), "guard changed during receive");
            final var replay = (SourceReplayRecord) PulsarClientArtifactSourceRecordConsumer.decodeTargetReplayRecord(
                    message,
                    shard,
                    topic,
                    proof.attestation(),
                    proof.connectionGeneration(),
                    proof.attestationDigest());
            final var position = (PulsarSourcePosition) replay.position();
            require(
                    replay.sourceConnectionGeneration() == proof.connectionGeneration()
                            && Arrays.equals(replay.guardAttestationDigest(), proof.attestationDigest())
                            && position.ledgerId() == expected.id().getLedgerId()
                            && position.entryId() == expected.id().getEntryId()
                            && Arrays.equals(message.getData(), expected.frame())
                            && Arrays.equals(CommandCodec.encodeManagedFrame(replay.command()), expected.frame()),
                    "unexpected guarded delivery for " + expected.id());
            return new Delivery(message, position);
        } catch (RuntimeException | Error failure) {
            message.release();
            throw failure;
        }
    }

    private String markDelete(HttpClient admin) throws Exception {
        final var response = PulsarClientArtifactAdminHttp.request(
                admin, path + "/internalStats?metadata=false", "GET", "", TIMEOUT);
        require(response.statusCode() == 200, "subscription stats HTTP " + response.statusCode());
        return JsonParser.parseString(response.body())
                .getAsJsonObject()
                .getAsJsonObject("cursors")
                .getAsJsonObject(subscription)
                .get("markDeletePosition")
                .getAsString();
    }

    private void createTopic(HttpClient admin) throws Exception {
        final String body = "{\"nereus.resource.guard.version\":\"1\",\"nereus.resource.incarnation\":\""
                + Base64.getUrlEncoder().withoutPadding().encodeToString(resource)
                + "\",\"nereus.resource.created-at\":\"" + created + "\"}";
        for (int attempt = 0; ; attempt++) {
            final var response = PulsarClientArtifactAdminHttp.request(admin, path, "PUT", body, TIMEOUT);
            final int status = response.statusCode();
            if (status / 100 == 2) {
                return;
            }
            if (attempt >= 39 || (status != 409 && status != 412 && status != 503)) {
                throw new IllegalStateException("topic creation HTTP " + status + " " + response.body());
            }
            Thread.sleep(250);
        }
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    private record Sent(MessageIdAdv id, byte[] frame) {}

    private record Delivery(Message<byte[]> message, PulsarSourcePosition position) implements AutoCloseable {
        PulsarRecoveryPrefix appendTo(PulsarRecoveryPrefix prefix) {
            final byte[] raw = message.getData();
            return prefix.append(position, raw.length, Bytes.sha256(raw));
        }

        @Override
        public void close() {
            message.release();
        }
    }
}
