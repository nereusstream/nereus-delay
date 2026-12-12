package com.nereusstream.delay.transport;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.nereusstream.delay.adapter.DestinationPublishResult;
import com.nereusstream.delay.adapter.PinnedPulsarDestinationAdapter;
import com.nereusstream.delay.adapter.PulsarSendAckEvidence;
import com.nereusstream.delay.adapter.PulsarTargetResource;
import com.nereusstream.delay.adapter.TargetOrdinaryPublishRequest;
import com.nereusstream.delay.protocol.ArtifactGenerationSet;
import com.nereusstream.delay.protocol.BrokerResourceIdentity;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CanonicalProtobuf;
import com.nereusstream.delay.protocol.CanonicalTargetPartition;
import com.nereusstream.delay.protocol.PublishEvidence;
import com.nereusstream.delay.protocol.PublishEvidenceKind;
import com.nereusstream.delay.protocol.PulsarBrokerResourceIdentity;
import com.nereusstream.delay.protocol.PulsarMetadata;
import com.nereusstream.delay.protocol.PulsarPreparedRecord;
import com.nereusstream.delay.protocol.PulsarReservedProperties;
import com.nereusstream.delay.protocol.QueryCodecSupport;
import com.nereusstream.delay.protocol.TargetChannelIdentity;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.http.HttpClient;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import org.apache.pulsar.client.api.GuardedConsumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.MessageIdAdv;
import org.apache.pulsar.client.api.Producer;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.TopicResourceGuard;
import org.apache.pulsar.client.api.TopicResourceGuardAttestation;
import org.apache.pulsar.client.api.TypedMessageBuilder;

/** One disposable P1 Target; Source, Store and deployment authority remain independent fixture inputs. */
public final class TargetBaselinePulsarBroker implements AutoCloseable {
    private static final Duration IO_TIMEOUT = Duration.ofSeconds(15);
    private final String cluster = PulsarClientArtifactClientBuilder.clusterId();
    private final byte[] incarnation = new byte[32];
    private final long createdAt = System.currentTimeMillis();
    private final String physicalTopic;
    private final String adminPath;
    private final TopicResourceGuard guard;
    private final HttpClient admin;
    private final PulsarClient client;
    private boolean topicCreated;
    private boolean closing;
    private String producerName;
    private byte[] producerNameHash;
    private CompletableFuture<Void> clientClose;

    public TargetBaselinePulsarBroker(String serviceUrl, String adminUrl, String topic) throws Exception {
        if (topic == null || !topic.matches("[A-Za-z0-9._-]+")) {
            throw new IllegalArgumentException("component Target requires one explicit local topic name");
        }
        new SecureRandom().nextBytes(incarnation);
        physicalTopic = "persistent://public/default/" + topic;
        adminPath = (adminUrl.endsWith("/") ? adminUrl.substring(0, adminUrl.length() - 1) : adminUrl)
                + "/admin/v2/persistent/public/default/" + topic;
        guard = new TopicResourceGuard(cluster, incarnation, createdAt);
        admin = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
        try {
            createTopic();
            requireTopicProperties();
            client = PulsarClientArtifactClientBuilder.builder(serviceUrl).build();
        } catch (Exception | Error failure) {
            if (topicCreated) {
                try {
                    deleteTopic();
                } catch (Exception | Error cleanup) {
                    failure.addSuppressed(cleanup);
                }
            }
            admin.close();
            throw failure;
        }
    }

    public CanonicalTargetPartition target() {
        return new CanonicalTargetPartition(
                BrokerResourceIdentity.pulsar(
                        new PulsarBrokerResourceIdentity(cluster, incarnation, physicalTopic, createdAt)),
                0);
    }

    public PulsarTargetResource resource() {
        return new PulsarTargetResource(cluster, incarnation, physicalTopic, createdAt, 0);
    }

    /** Producer name and ACK hash come from the same actual named producer opened by the original P1 factory. */
    public PinnedPulsarDestinationAdapter adapter(TargetChannelIdentity channel) throws Exception {
        return adapter(channel, null);
    }

    /** Observes the real SDK builder call while forwarding every operation to the same original producer. */
    public PinnedPulsarDestinationAdapter adapter(TargetChannelIdentity channel, AtomicInteger sendCalls)
            throws Exception {
        return adapter(channel, sendCalls, null);
    }

    /** Observes an original SDK failure without replacing its future, exception, or transport result. */
    public PinnedPulsarDestinationAdapter adapter(
            TargetChannelIdentity channel, AtomicInteger sendCalls, Consumer<Throwable> sdkFailure) throws Exception {
        requireOpen();
        if (producerName != null) {
            throw new IllegalStateException("component Target already opened its one original producer");
        }
        assertEquals(target().id(), channel.context().target());
        final String expectedName = new String(channel.context().producerIdentity(), StandardCharsets.UTF_8);
        assertArrayEquals(channel.context().producerIdentity(), expectedName.getBytes(StandardCharsets.UTF_8));
        final var producer = PulsarClientArtifactProducerFactory.create(
                client, cluster, incarnation, physicalTopic, createdAt, expectedName);
        try {
            assertEquals(expectedName, producer.getProducerName());
            producerName = producer.getProducerName();
            producerNameHash = Bytes.sha256(producerName.getBytes(StandardCharsets.UTF_8));
            return new PinnedPulsarDestinationAdapter(
                    resource(),
                    new PulsarClientArtifactDestinationTransport(
                            sendCalls == null ? producer : countSends(producer, sendCalls, sdkFailure),
                            cluster,
                            incarnation,
                            physicalTopic,
                            createdAt,
                            0,
                            producerNameHash));
        } catch (RuntimeException | Error failure) {
            PulsarClientArtifactProducerClose.afterFailedCreation(client, producer, IO_TIMEOUT, failure);
            throw failure;
        }
    }

    /** The disposable business topic is configured before the managed Profile/channel is first used. */
    public void enableManagedDedup() throws Exception {
        requireOpen();
        final var configured = request(adminPath + "/deduplicationEnabled", "POST", "true");
        requireStatus(configured, "enable original managed dedup");
        final var actual = request(adminPath + "/deduplicationEnabled", "GET", "");
        requireStatus(actual, "read original managed dedup");
        assertTrue(JsonParser.parseString(actual.body()).getAsBoolean());
    }

    /** Only this disposable business topic receives the fault policy; Source and Journal retain their limits. */
    public void limitMessageSize(int maximumBytes) throws Exception {
        requireOpen();
        if (maximumBytes <= 0) {
            throw new IllegalArgumentException("topic message limit must be positive");
        }
        final var configured = request(adminPath + "/maxMessageSize", "POST", Integer.toString(maximumBytes));
        requireStatus(configured, "set this business topic's message limit");
        for (int attempt = 0; attempt < 60; attempt++) {
            final var actual = request(adminPath + "/maxMessageSize?applied=true", "GET", "");
            requireStatus(actual, "read this business topic's applied message limit");
            final var value = JsonParser.parseString(actual.body());
            if (!value.isJsonNull() && value.getAsInt() == maximumBytes) {
                System.out.println("Actual P1 business-topic maxMessageSize=" + maximumBytes + ": " + physicalTopic);
                return;
            }
            TimeUnit.MILLISECONDS.sleep(100);
        }
        throw new IllegalStateException("original business-topic message limit did not become effective");
    }

    @SuppressWarnings("unchecked")
    public static Producer<byte[]> countSends(
            Producer<byte[]> original, AtomicInteger count, Consumer<Throwable> sdkFailure) {
        return (Producer<byte[]>) Proxy.newProxyInstance(
                Producer.class.getClassLoader(), new Class<?>[] {Producer.class}, (proxy, method, arguments) -> {
                    try {
                        final Object result = method.invoke(original, arguments);
                        if (method.getName().equals("newMessage") && result instanceof TypedMessageBuilder<?> builder) {
                            return countBuilder((TypedMessageBuilder<byte[]>) builder, count, sdkFailure);
                        }
                        return result;
                    } catch (InvocationTargetException failure) {
                        throw failure.getCause();
                    }
                });
    }

    @SuppressWarnings("unchecked")
    private static TypedMessageBuilder<byte[]> countBuilder(
            TypedMessageBuilder<byte[]> original, AtomicInteger count, Consumer<Throwable> sdkFailure) {
        return (TypedMessageBuilder<byte[]>) Proxy.newProxyInstance(
                TypedMessageBuilder.class.getClassLoader(),
                new Class<?>[] {TypedMessageBuilder.class},
                (proxy, method, arguments) -> {
                    if (method.getName().equals("sendAsync") || method.getName().equals("send")) {
                        count.incrementAndGet();
                    }
                    try {
                        final Object result = method.invoke(original, arguments);
                        if (sdkFailure != null
                                && method.getName().equals("sendAsync")
                                && result instanceof CompletableFuture<?> future) {
                            future.whenComplete((ignored, failure) -> {
                                if (failure != null) {
                                    sdkFailure.accept(failure);
                                }
                            });
                        }
                        return result == original ? proxy : result;
                    } catch (InvocationTargetException failure) {
                        throw failure.getCause();
                    }
                });
    }

    /** A fresh guarded subscription independently reads the actual ACK's record; no response DTO is read evidence. */
    public void requirePublished(TargetOrdinaryPublishRequest request, DestinationPublishResult result)
            throws Exception {
        requireOpen();
        assertEquals(DestinationPublishResult.Disposition.PUBLISHED, result.disposition());
        assertEquals(target(), request.publication().physical());
        assertEquals(target().resource(), result.brokerResource());
        assertEquals(0, result.brokerPartition());
        final var evidence = PublishEvidence.decode(result.evidence());
        assertEquals(PublishEvidenceKind.PULSAR_SEND_ACK, evidence.evidenceKind());
        evidence.requireOrdinaryTargetPublishedBinding(request.publication());
        final var fields = QueryCodecSupport.read(evidence.branch(), "ordinary P1 ACK");
        assertArrayEquals(producerNameHash, QueryCodecSupport.fixed(QueryCodecSupport.field(fields, 7), 7, 32));
        final long ledger = number(fields, 3), entry = number(fields, 4), batch = number(fields, 5);
        final long timestamp = number(fields, 6), sequence = number(fields, 8);
        assertEquals(result.brokerPersistenceTimeEpochMs(), timestamp);
        requireRecord(request, result, ledger, entry, batch, timestamp, sequence);
    }

    /** Generation-2 ACK and the real Journal-owned sequence remain bound to the same independently read record. */
    public void requireManagedPublished(
            TargetOrdinaryPublishRequest request,
            PulsarPreparedRecord record,
            ArtifactGenerationSet artifacts,
            DestinationPublishResult result)
            throws Exception {
        requireOpen();
        final var evidence = PublishEvidence.decode(result.evidence());
        evidence.requireOrdinaryTargetPublishedBinding(request.publication());
        PulsarSendAckEvidence.requireRecordBinding(evidence, record, artifacts);
        final var fields = QueryCodecSupport.read(evidence.branch(), "managed P1 ACK");
        assertArrayEquals(producerNameHash, QueryCodecSupport.fixed(QueryCodecSupport.field(fields, 9), 9, 32));
        requireRecord(
                request,
                result,
                number(fields, 4),
                number(fields, 5),
                number(fields, 6),
                number(fields, 8),
                number(fields, 13));
    }

    private void requireRecord(
            TargetOrdinaryPublishRequest request,
            DestinationPublishResult result,
            long ledger,
            long entry,
            long batch,
            long timestamp,
            long sequence)
            throws Exception {
        assertEquals(DestinationPublishResult.Disposition.PUBLISHED, result.disposition());
        assertEquals(target(), request.publication().physical());
        assertEquals(target().resource(), result.brokerResource());
        assertEquals(0, result.brokerPartition());
        assertEquals(result.brokerPersistenceTimeEpochMs(), timestamp);
        final var consumer = PulsarClientArtifactSourceConsumerFactory.create(
                client, guard, physicalTopic, "baseline-independent-" + UUID.randomUUID());
        try {
            final var before = connection(consumer);
            final var message = consumer.receive(15, TimeUnit.SECONDS);
            assertNotNull(message, "original P1 Target record was not independently received");
            assertEquals(before, connection(consumer));
            assertEquals(physicalTopic, message.getTopicName());
            assertTrue(message.getMessageId() instanceof MessageIdAdv);
            final var id = (MessageIdAdv) message.getMessageId();
            assertEquals(0, Math.max(0, id.getPartitionIndex()));
            assertEquals(ledger, id.getLedgerId());
            assertEquals(entry, id.getEntryId());
            assertEquals(batch, Math.max(0, id.getBatchIndex()));
            if (id.getBatchIndex() >= 0) {
                assertTrue(id.getBatchSize() > id.getBatchIndex());
            }
            assertEquals(timestamp, message.getBrokerPublishTime().orElseThrow());
            assertEquals(sequence, message.getSequenceId());
            assertEquals(producerName, message.getProducerName());
            assertArrayEquals(request.resolved().bytes(), message.getData());
            requireMetadata(request, message);
            assertEquals(before, connection(consumer));
            System.out.println("Target real PULSAR_SEND_ACK independently read: topic=" + physicalTopic
                    + " partition=0 ledger=" + ledger + " entry=" + entry + " batch=" + batch
                    + " sequence=" + sequence + " connectionGeneration=" + before.generation());
        } finally {
            await(consumer.closeAsync(), "original independent P1 consumer close");
        }
    }

    private record Connection(long generation, TopicResourceGuardAttestation attestation) {}

    private Connection connection(GuardedConsumer<byte[]> consumer) {
        assertEquals(guard, consumer.resourceGuard());
        assertEquals(physicalTopic, consumer.getTopic());
        final var attestation = consumer.resourceGuardAttestation().orElseThrow();
        assertEquals(new TopicResourceGuardAttestation(guard, physicalTopic, 0), attestation);
        assertTrue(consumer.connectionGeneration() > 0);
        return new Connection(consumer.connectionGeneration(), attestation);
    }

    private static void requireMetadata(TargetOrdinaryPublishRequest request, Message<byte[]> message) {
        final var publication = request.publication();
        final var metadata = publication.adapterMetadata().pulsar();
        if (metadata.partitionKey() == null) {
            assertFalse(message.hasKey());
        } else {
            assertTrue(message.hasKey());
            assertArrayEquals(metadata.partitionKey(), message.getKeyBytes());
            assertEquals(
                    metadata.keyEncoding() == PulsarMetadata.KeyEncoding.BASE64_BYTES, message.hasBase64EncodedKey());
        }
        if (metadata.orderingKey() == null) {
            assertFalse(message.hasOrderingKey());
        } else {
            assertTrue(message.hasOrderingKey());
            assertArrayEquals(metadata.orderingKey(), message.getOrderingKey());
        }
        final var expected = new LinkedHashMap<String, String>();
        for (var property : metadata.properties()) {
            assertEquals(null, expected.put(property.key(), property.value()));
        }
        for (var property : PulsarReservedProperties.all(
                publication.reservedMetadata(), publication.publishAttemptId(), publication.preparedPublishHash())) {
            assertEquals(null, expected.put(property.key(), property.value()));
        }
        assertEquals(expected, message.getProperties());
        assertEquals(
                PulsarReservedProperties.encode(publication.publishAttemptId()),
                message.getProperty("nereus.delay.attempt_id"));
        assertEquals(
                PulsarReservedProperties.encode(publication.preparedPublishHash()),
                message.getProperty("nereus.delay.prepared_hash"));
    }

    private void createTopic() throws Exception {
        final var properties = new JsonObject();
        properties.addProperty("nereus.resource.guard.version", "1");
        properties.addProperty(
                "nereus.resource.incarnation",
                Base64.getUrlEncoder().withoutPadding().encodeToString(incarnation));
        properties.addProperty("nereus.resource.created-at", Long.toUnsignedString(createdAt));
        for (int attempt = 0; attempt < 40; attempt++) {
            final var response = request(adminPath, "PUT", properties.toString());
            if (response.statusCode() >= 200 && response.statusCode() < 300) {
                topicCreated = true;
                return;
            }
            if (response.statusCode() != 412 && response.statusCode() != 503) {
                throw failure("create this unique Target topic", response);
            }
            TimeUnit.MILLISECONDS.sleep(250);
        }
        throw new IllegalStateException("original P1 Target topic creation did not converge");
    }

    /** No destination adapter or business producer is opened for an unadmitted Claim. */
    public void requireUnpublished() throws Exception {
        requireOpen();
        requireTopicProperties();
        org.junit.jupiter.api.Assertions.assertNull(producerName);
        final var response = request(adminPath + "/stats", "GET", "");
        requireStatus(response, "read business topic counters");
        final var stats = JsonParser.parseString(response.body()).getAsJsonObject();
        assertEquals(0L, stats.get("msgInCounter").getAsLong());
        assertEquals(0, stats.getAsJsonArray("publishers").size());
    }

    private void requireTopicProperties() throws Exception {
        final var response = request(adminPath + "/properties", "GET", "");
        if (response.statusCode() != 200) {
            throw failure("read original Target properties", response);
        }
        final var properties = JsonParser.parseString(response.body()).getAsJsonObject();
        assertEquals("1", properties.get("nereus.resource.guard.version").getAsString());
        assertEquals(
                Base64.getUrlEncoder().withoutPadding().encodeToString(incarnation),
                properties.get("nereus.resource.incarnation").getAsString());
        assertEquals(
                Long.toUnsignedString(createdAt),
                properties.get("nereus.resource.created-at").getAsString());
    }

    private HttpResponse<String> request(String path, String method, String body) throws Exception {
        return PulsarClientArtifactAdminHttp.request(admin, path, method, body, IO_TIMEOUT);
    }

    private void deleteTopic() throws Exception {
        requireTopicProperties();
        final var response = request(adminPath + "?force=true", "DELETE", "");
        if (response.statusCode() >= 300 && response.statusCode() != 404) {
            throw failure("delete original Target topic", response);
        }
        topicCreated = false;
    }

    private static IllegalStateException failure(String operation, HttpResponse<String> response) {
        return new IllegalStateException(
                operation + " failed with HTTP " + response.statusCode() + ": " + response.body());
    }

    private static void requireStatus(HttpResponse<String> response, String operation) {
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw failure(operation, response);
        }
    }

    private static long number(java.util.List<CanonicalProtobuf.Reader.Field> fields, int number) {
        return QueryCodecSupport.uint(QueryCodecSupport.field(fields, number), number);
    }

    private void requireOpen() {
        if (closing || client.isClosed()) {
            throw new IllegalStateException("original P1 Target fixture is closing");
        }
    }

    private static void await(CompletableFuture<Void> original, String operation) {
        try {
            original.get(30, TimeUnit.SECONDS);
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(operation + " was interrupted before actual completion", failure);
        } catch (ExecutionException | TimeoutException failure) {
            throw new IllegalStateException(operation + " has not completed successfully", failure);
        }
    }

    @Override
    public void close() {
        closing = true;
        if (clientClose == null) {
            clientClose = client.closeAsync();
        }
        await(clientClose, "original dedicated P1 client close");
        try {
            if (topicCreated) {
                try {
                    deleteTopic();
                } catch (Exception failure) {
                    throw new IllegalStateException("original P1 topic cleanup failed", failure);
                }
            }
        } finally {
            admin.close();
        }
    }
}
