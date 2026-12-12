package com.nereusstream.delay.transport;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.adapter.DestinationPublishResult;
import com.nereusstream.delay.adapter.KafkaTargetResource;
import com.nereusstream.delay.adapter.PinnedKafkaDestinationAdapter;
import com.nereusstream.delay.adapter.TargetOrdinaryPublishRequest;
import com.nereusstream.delay.ownership.ShardLogMutationAppender;
import com.nereusstream.delay.ownership.SourceReplayEntry;
import com.nereusstream.delay.ownership.TargetSdkArtifactIdentity;
import com.nereusstream.delay.protocol.BrokerResourceIdentity;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CanonicalProtobuf;
import com.nereusstream.delay.protocol.CanonicalTargetPartition;
import com.nereusstream.delay.protocol.CommandCodec;
import com.nereusstream.delay.protocol.KafkaActivationBarrier;
import com.nereusstream.delay.protocol.KafkaBrokerResourceIdentity;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.PublishEvidence;
import com.nereusstream.delay.protocol.PublishEvidenceKind;
import com.nereusstream.delay.protocol.ShardId;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.TargetKafkaReceiptMapping;
import com.nereusstream.delay.protocol.TargetKafkaReceiptWire;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TransactionState;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerResourceGuard;
import org.apache.kafka.clients.consumer.GuardedConsumer;
import org.apache.kafka.clients.producer.GuardedProducer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.ProducerResourceGuard;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.Uuid;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.record.TimestampType;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/** Disposable Broker I/O only; Store/Owner/credential permissions remain explicit integration-test inputs. */
public final class TargetBaselineKafkaBroker implements AutoCloseable {
    private final String bootstrap;
    private final Map<String, Object> connection;
    private final String sourceTopic;
    private final String targetTopic;
    private final ShardId shard;
    private final Admin admin;
    private final String cluster;
    private final UUID sourceId;
    private final UUID targetId;
    private final KafkaProducer<byte[], byte[]> sourceProducer;
    private final KafkaClientArtifactShardLogMutationAppender mutations;
    private long sourceRecords;
    private volatile boolean closeStarted;

    public TargetBaselineKafkaBroker(String bootstrap, String sourceTopic, String targetTopic, ShardId shard)
            throws Exception {
        this(bootstrap, sourceTopic, targetTopic, shard, Map.of());
    }

    public TargetBaselineKafkaBroker(
            String bootstrap, String sourceTopic, String targetTopic, ShardId shard, Map<String, Object> connection)
            throws Exception {
        this(bootstrap, sourceTopic, targetTopic, shard, connection, null);
    }

    /** An independent writer for a different pre-created partition of this exact Source, targeting the same T. */
    public TargetBaselineKafkaBroker sibling(ShardId other) throws Exception {
        requireOpen();
        if (!shard.routeIncarnation().equals(other.routeIncarnation()) || shard.partition() == other.partition()) {
            throw new IllegalArgumentException("expected a sibling Source Shard");
        }
        return new TargetBaselineKafkaBroker(bootstrap, sourceTopic, targetTopic, other, connection, this);
    }

    private TargetBaselineKafkaBroker(
            String bootstrap,
            String sourceTopic,
            String targetTopic,
            ShardId shard,
            Map<String, Object> connection,
            TargetBaselineKafkaBroker original)
            throws Exception {
        this.bootstrap = bootstrap;
        this.connection = Map.copyOf(connection);
        this.sourceTopic = sourceTopic;
        this.targetTopic = targetTopic;
        this.shard = shard;
        final var adminConfiguration = new HashMap<>(this.connection);
        adminConfiguration.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        adminConfiguration.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 10_000);
        admin = Admin.create(adminConfiguration);
        KafkaProducer<byte[], byte[]> opened = null;
        try {
            if (original == null) {
                final var configs = Map.of(
                        "cleanup.policy",
                        "delete",
                        "message.timestamp.type",
                        "LogAppendTime",
                        "min.insync.replicas",
                        "2");
                admin.createTopics(List.of(
                                new NewTopic(sourceTopic, Math.addExact(shard.partition(), 1), (short) 3)
                                        .configs(configs),
                                new NewTopic(targetTopic, 1, (short) 3).configs(configs)))
                        .all()
                        .get(20, TimeUnit.SECONDS);
            }
            cluster = admin.describeCluster().clusterId().get(10, TimeUnit.SECONDS);
            final var topics = admin.describeTopics(List.of(sourceTopic, targetTopic))
                    .allTopicNames()
                    .get(10, TimeUnit.SECONDS);
            sourceId = uuid(topics.get(sourceTopic).topicId());
            targetId = uuid(topics.get(targetTopic).topicId());
            if (original != null) {
                assertEquals(original.cluster, cluster);
                assertEquals(original.sourceId, sourceId);
                assertEquals(original.targetId, targetId);
                assertTrue(topics.get(sourceTopic).partitions().stream()
                        .anyMatch(partition -> partition.partition() == shard.partition()));
            }
            opened = producer(original == null ? "target-baseline-source" : "target-sibling-source");
            mutations = new KafkaClientArtifactShardLogMutationAppender(
                    opened, shard, cluster, sourceTopic, sourceId, Duration.ofSeconds(10));
            sourceProducer = opened;
        } catch (Exception | Error failure) {
            if (opened != null) {
                try {
                    KafkaClientArtifactProducerCleanup.close(opened, Duration.ofSeconds(10));
                } catch (RuntimeException | Error cleanup) {
                    failure.addSuppressed(cleanup);
                }
            }
            admin.close(Duration.ofSeconds(10));
            throw failure;
        }
    }

    public CanonicalTargetPartition target() {
        return new CanonicalTargetPartition(
                BrokerResourceIdentity.kafka(new KafkaBrokerResourceIdentity(cluster, targetId)), 0);
    }

    /** Local lifecycle only; original Source producer ownership stays here until its actual native exit. */
    public void requireOpen() {
        if (closeStarted || sourceProducer.guardedResourcesTerminated()) {
            throw new IllegalStateException("original Broker fixture Source resources are not open");
        }
    }

    /** Rechecks the exact original signed frame against a fresh guarded READ, including its canonical position. */
    public void requireOriginal(SystemMutation mutation, KafkaSourcePosition expected) throws Exception {
        requireOpen();
        requireOriginalAndCaptureBarrier(mutation, expected);
        requireOpen();
    }

    /** A fresh guarded read authenticates both the original frame and the Broker's exclusive read-committed cut. */
    public KafkaActivationBarrier requireOriginalAndCaptureBarrier(
            SystemMutation mutation, KafkaSourcePosition expected) throws Exception {
        if (closeStarted) {
            throw new IllegalStateException("Source history fixture is closed");
        }
        assertEquals(shard, mutation.shardId());
        requireSource(expected);
        final var observed = readGuarded(sourceTopic, sourceId, shard.partition(), expected.offset());
        assertArrayEquals(mutation.encodeFrame(), observed.record().value());
        assertArrayEquals(
                expected.canonicalBytes(), sourcePosition(observed.record()).canonicalBytes());
        return new KafkaActivationBarrier(shard, cluster, sourceId, observed.lastStableOffset());
    }

    /** The original business frame receives the same independent Source-history check as signed controls. */
    public void requireOriginal(PreparedCommand command, KafkaSourcePosition expected) throws Exception {
        requireOpen();
        assertEquals(shard, command.shardId());
        requireSource(expected);
        final var original = read(sourceTopic, sourceId, shard.partition(), expected.offset());
        assertArrayEquals(CommandCodec.encodeFrame(command), original.value());
        assertArrayEquals(expected.canonicalBytes(), sourcePosition(original).canonicalBytes());
        requireOpen();
    }

    private void requireSource(KafkaSourcePosition expected) {
        assertEquals(shard, expected.shardId());
        assertEquals(cluster, expected.authenticatedClusterId());
        assertEquals(sourceId, expected.nativeTopicUuid());
    }

    public KafkaSourcePosition append(SystemMutation mutation) throws Exception {
        return append(mutation, mutations);
    }

    /** The old producer must have reported actual native exit before the successor can append. */
    public KafkaSourcePosition appendRecovery(SystemMutation mutation, Runnable requireCurrentOwner) throws Exception {
        if (closeStarted || !sourceProducer.guardedResourcesTerminated()) {
            throw new IllegalStateException("successor Source append requires old writer exit");
        }
        final var successor = producer("target-native-successor-source");
        final var writer = new KafkaClientArtifactShardLogMutationAppender(
                successor, shard, cluster, sourceTopic, sourceId, Duration.ofSeconds(10), null, requireCurrentOwner);
        try {
            return append(mutation, writer);
        } finally {
            closeWriter(successor, writer);
        }
    }

    public void closeSourceWriter() {
        closeWriter(sourceProducer, mutations);
    }

    public static void requireSourceSdk(Path configuredJar) throws java.io.IOException {
        final var loaded = KafkaClientArtifactTargetReceiptReader.requireSdkIdentity();
        assertArrayEquals(Bytes.sha256(Files.readAllBytes(configuredJar)), loaded);
        TargetSdkArtifactIdentity.requireExact(GuardedProducer.class, loaded);
        System.out.println("Guarded K1 source " + KafkaClientArtifactTargetReceiptReader.REQUIRED_K1_SOURCE_COMMIT
                + " SDK SHA-256 " + Bytes.hex(loaded));
    }

    /** A fresh read-committed Fetch after the writer's native exit, bounded by the original exclusive cut. */
    public SourceReplayEntry fetchSourceAfterWriterExit(long offset, long exclusiveCut) throws Exception {
        if (closeStarted || !sourceProducer.guardedResourcesTerminated()) {
            throw new IllegalStateException("cold Source replay requires an open fixture and a terminated writer");
        }
        final var observed = readGuarded(sourceTopic, sourceId, shard.partition(), offset);
        assertEquals(exclusiveCut, observed.lastStableOffset());
        final var record = observed.record();
        return KafkaClientArtifactSourceRecordDecoder.decodeTarget(
                record.value(), shard, sourcePosition(record), null, null);
    }

    private static void closeWriter(
            KafkaProducer<byte[], byte[]> producer, KafkaClientArtifactShardLogMutationAppender writer) {
        KafkaClientArtifactProducerCleanup.close(producer, Duration.ofSeconds(10));
        writer.producerNativeClosed();
        writer.retryExposureCleanup().join();
    }

    private KafkaSourcePosition append(SystemMutation mutation, KafkaClientArtifactShardLogMutationAppender writer)
            throws Exception {
        final var appended = writer.append(mutation);
        assertEquals(ShardLogMutationAppender.AppendDisposition.PERSISTED, appended.disposition());
        final var position = (KafkaSourcePosition) appended.sourcePosition();
        final var read = read(sourceTopic, sourceId, shard.partition(), position.offset());
        assertArrayEquals(mutation.encodeFrame(), read.value());
        final var independent = sourcePosition(read);
        assertTrue(position.sameSourceIdentity(independent));
        assertEquals(position.offset(), independent.offset());
        assertEquals(position.brokerPersistenceTimeEpochMs(), independent.brokerPersistenceTimeEpochMs());
        if (position.leaderEpoch() != null) {
            assertEquals(position.leaderEpoch(), independent.leaderEpoch());
        }
        sourceRecords++;
        return independent;
    }

    public KafkaSourcePosition append(PreparedCommand command) throws Exception {
        return append(command, sourceProducer);
    }

    /** An independently guarded command after the original Source writer has actually exited. */
    public KafkaSourcePosition appendRecovery(PreparedCommand command, Runnable requireCurrentOwner) throws Exception {
        if (closeStarted || !sourceProducer.guardedResourcesTerminated()) {
            throw new IllegalStateException("successor Command requires old writer exit");
        }
        final var writer = producer("target-successor-command");
        try {
            requireCurrentOwner.run();
            final var at = append(command, writer);
            requireCurrentOwner.run();
            return at;
        } finally {
            KafkaClientArtifactProducerCleanup.close(writer, Duration.ofSeconds(10));
        }
    }

    private KafkaSourcePosition append(PreparedCommand command, KafkaProducer<byte[], byte[]> writer) throws Exception {
        assertEquals(shard, command.shardId());
        final byte[] frame = CommandCodec.encodeFrame(command);
        final var guard = new ProducerResourceGuard(cluster, sourceTopic, kafkaUuid(sourceId), shard.partition());
        final var sent = writer.sendGuarded(
                        new ProducerRecord<byte[], byte[]>(sourceTopic, shard.partition(), null, frame), guard)
                .get(10, TimeUnit.SECONDS);
        assertNotNull(sent.responseEvidence());
        assertEquals(cluster, sent.responseEvidence().authenticatedClusterId());
        assertEquals(kafkaUuid(sourceId), sent.responseEvidence().expectedTopicId());
        assertEquals(sourceTopic, sent.responseEvidence().canonicalTopic());
        assertEquals(shard.partition(), sent.responseEvidence().partition());
        assertEquals(0, sent.responseEvidence().errorCode());
        assertEquals(sourceTopic, sent.recordMetadata().topic());
        assertEquals(shard.partition(), sent.recordMetadata().partition());
        assertEquals(
                sent.responseEvidence().baseOffset() + sent.responseEvidence().selectedBatchRecordIndex(),
                sent.recordMetadata().offset());
        assertArrayEquals(Bytes.sha256(frame), sent.responseEvidence().selectedRecordValueSha256());
        final var read = read(
                sourceTopic, sourceId, shard.partition(), sent.recordMetadata().offset());
        assertArrayEquals(frame, read.value());
        assertEquals(sent.responseEvidence().logAppendTimeMs(), read.timestamp());
        sourceRecords++;
        return sourcePosition(read);
    }

    public PinnedKafkaDestinationAdapter adapter(com.nereusstream.delay.protocol.TargetChannelIdentity channel) {
        final var producer = producer("target-baseline-destination");
        try {
            final var resource = new KafkaTargetResource(cluster, targetId, 0);
            return new PinnedKafkaDestinationAdapter(
                    resource,
                    new KafkaClientArtifactTargetDestinationTransport(
                            producer, resource, targetTopic, channel.context(), Duration.ofSeconds(10), null));
        } catch (RuntimeException | Error failure) {
            try {
                KafkaClientArtifactProducerCleanup.close(producer, Duration.ofSeconds(10));
            } catch (RuntimeException | Error cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    /** New guarded consumer reads the ACK's exact offset; no producer callback payload is used as read evidence. */
    public void requirePublished(TargetOrdinaryPublishRequest request, DestinationPublishResult result)
            throws Exception {
        assertEquals(DestinationPublishResult.Disposition.PUBLISHED, result.disposition());
        final var evidence = PublishEvidence.decode(result.evidence());
        assertEquals(PublishEvidenceKind.KAFKA_PRODUCE_ACK, evidence.evidenceKind());
        evidence.requireOrdinaryTargetPublishedBinding(request.publication());
        final long offset = number(evidence, 3);
        final var read = read(targetTopic, targetId, 0, offset);
        requireBusinessRecord(request, read);
        assertEquals(number(evidence, 5), read.timestamp());
        System.out.println("Target BASELINE real KAFKA_PRODUCE_ACK independently read: targetId=" + targetId
                + " partition=0 offset=" + offset + " sourceRecords=" + sourceRecords);
    }

    /** Checks the isolated original business partition in addition to the retained writer's closure proof. */
    public void requireUnusedTarget() throws Exception {
        final var partition = new TopicPartition(targetTopic, 0);
        final var topic = admin.describeTopics(List.of(targetTopic))
                .allTopicNames()
                .get(5, TimeUnit.SECONDS)
                .get(targetTopic);
        assertEquals(targetId, uuid(topic.topicId()));
        assertEquals(cluster, admin.describeCluster().clusterId().get(5, TimeUnit.SECONDS));
        assertEquals(
                0,
                admin.listOffsets(Map.of(partition, org.apache.kafka.clients.admin.OffsetSpec.latest()))
                        .all()
                        .get(5, TimeUnit.SECONDS)
                        .get(partition)
                        .offset());
        assertTrue(admin.describeProducers(List.of(partition))
                .all()
                .get(5, TimeUnit.SECONDS)
                .get(partition)
                .activeProducers()
                .isEmpty());
    }

    public void requirePublishedPair(TargetOrdinaryPublishRequest first, TargetOrdinaryPublishRequest second)
            throws Exception {
        long offset = 0;
        for (var expected : List.of(first, second)) {
            final var actual = readGuarded(targetTopic, targetId, 0, offset++);
            assertEquals(2, actual.lastStableOffset());
            requireBusinessRecord(expected, actual.record());
        }
    }

    public void requireOnlyPublished(TargetOrdinaryPublishRequest request) {
        requireBusinessRecord(request, requireSingleCommitted(targetTopic, targetId, 0, 0));
    }

    public void requireCommittedTransaction(
            TargetOrdinaryPublishRequest request, KafkaClientArtifactTargetReceiptReader.Observation observation)
            throws Exception {
        final var mapping = request.applied().kafkaMapping();
        assertArrayEquals(mapping.canonicalBytes(), observation.mapping().canonicalBytes());
        final var business = requireSingleCommitted(targetTopic, targetId, 0, 0);
        requireBusinessRecord(request, business);
        final var receipt = requireCommittedReceipt(mapping, observation.evidence());
        assertEquals(observation.brokerPersistenceTime(), receipt.timestamp());
        final var binding = mapping.admission().kafkaReceipt();
        final String transaction =
                new String(mapping.admission().channel().context().producerIdentity(), StandardCharsets.US_ASCII);
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        var transactionState = admin.describeTransactions(List.of(transaction))
                .description(transaction)
                .get(5, TimeUnit.SECONDS);
        while (transactionState.state() == TransactionState.PREPARE_COMMIT && System.nanoTime() < deadline) {
            transactionState = admin.describeTransactions(List.of(transaction))
                    .description(transaction)
                    .get(5, TimeUnit.SECONDS);
        }
        assertEquals(TransactionState.COMPLETE_COMMIT, transactionState.state());
        final long producer = transactionState.producerId();
        final var partitions = List.of(
                new TopicPartition(targetTopic, 0),
                new TopicPartition(binding.receiptPhysicalTopic(), binding.receiptPartition()));
        final var producers = admin.describeProducers(partitions).all().get(5, TimeUnit.SECONDS);
        for (var partition : partitions) {
            final var matching = producers.get(partition).activeProducers().stream()
                    .filter(candidate -> candidate.producerId() == producer)
                    .toList();
            assertEquals(1, matching.size(), "both records must belong to the exact committed transactional producer");
            // A transaction marker can advance the producer epoch and reset the partition's sequence state.
            assertTrue(matching.getFirst().currentTransactionStartOffset().isEmpty());
        }
    }

    public void requireRecoveredTransaction(TargetKafkaReceiptMapping mapping, PublishEvidence evidence) {
        final var publication = mapping.admission().publication();
        assertEquals(target(), publication.physical());
        final var business = requireSingleCommitted(targetTopic, targetId, 0, 0);
        assertArrayEquals(publication.payloadSha256(), Bytes.sha256(business.value()));
        assertArrayEquals(
                publication.publishAttemptId(),
                business.headers().lastHeader("nereus.delay.attempt_id").value());
        assertArrayEquals(
                publication.preparedPublishHash(),
                business.headers().lastHeader("nereus.delay.prepared_hash").value());
        requireCommittedReceipt(mapping, evidence);
    }

    private ConsumerRecord<byte[], byte[]> requireCommittedReceipt(
            TargetKafkaReceiptMapping mapping, PublishEvidence evidence) {
        TargetKafkaReceiptWire.requirePublished(mapping, evidence);
        final var binding = mapping.admission().kafkaReceipt();
        final var record = requireSingleCommitted(
                binding.receiptPhysicalTopic(),
                binding.receiptResource().receiptTopicUuid(),
                binding.receiptPartition(),
                binding.scanStartOffset());
        TargetKafkaReceiptWire.requireRecord(mapping, record.key(), record.value());
        assertEquals(number(evidence, 2), record.offset());
        return record;
    }

    private void requireBusinessRecord(TargetOrdinaryPublishRequest request, ConsumerRecord<byte[], byte[]> read) {
        final var expected = KafkaClientArtifactTargetRecordEncoder.configure(targetTopic, request);
        assertArrayEquals(expected.key(), read.key());
        assertArrayEquals(expected.value(), read.value());
        final var headers = new ArrayList<Header>();
        expected.headers().forEach(headers::add);
        final var actual = read.headers().toArray();
        assertEquals(headers.size(), actual.length);
        for (int i = 0; i < actual.length; i++) {
            assertEquals(headers.get(i).key(), actual[i].key());
            assertArrayEquals(headers.get(i).value(), actual[i].value());
        }
        assertArrayEquals(
                request.publication().publishAttemptId(),
                read.headers().lastHeader("nereus.delay.attempt_id").value());
    }

    private KafkaSourcePosition sourcePosition(ConsumerRecord<byte[], byte[]> read) {
        return new KafkaSourcePosition(
                shard, cluster, sourceId, read.offset(), read.leaderEpoch().orElse(null), read.timestamp());
    }

    private ConsumerRecord<byte[], byte[]> read(String topic, UUID id, int partition, long offset) throws Exception {
        return readGuarded(topic, id, partition, offset).record();
    }

    private record GuardedRead(ConsumerRecord<byte[], byte[]> record, long lastStableOffset) {}

    private GuardedRead readGuarded(String topic, UUID id, int partition, long offset) throws Exception {
        final var guard = new ConsumerResourceGuard(cluster, topic, kafkaUuid(id), partition);
        final var consumer = openReader(topic, id, partition);
        try {
            final var selected = new TopicPartition(topic, partition);
            consumer.assign(List.of(selected));
            consumer.seek(selected, offset);
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (System.nanoTime() < deadline) {
                final var records = consumer.pollGuarded(Duration.ofMillis(250));
                final var proof = KafkaClientArtifactFetchEvidence.requireBatch(records, guard);
                if (proof == null) {
                    continue;
                }
                for (var record : records.records(selected)) {
                    KafkaClientArtifactFetchEvidence.requireRecord(record, proof, guard);
                    assertEquals(offset, record.offset());
                    assertEquals(TimestampType.LOG_APPEND_TIME, record.timestampType());
                    if (proof.lastStableOffset() <= offset) {
                        throw new IllegalStateException("read_committed does not cover the expected record");
                    }
                    return new GuardedRead(record, proof.lastStableOffset());
                }
            }
        } finally {
            closeReader(consumer);
        }
        throw new IllegalStateException(
                "independent guarded read did not find " + topic + '/' + partition + '@' + offset);
    }

    private ConsumerRecord<byte[], byte[]> requireSingleCommitted(String topic, UUID id, int partition, long start) {
        final var guard = new ConsumerResourceGuard(cluster, topic, kafkaUuid(id), partition);
        final var consumer = openReader(topic, id, partition);
        try {
            final var selected = guard.topicPartition();
            consumer.assign(List.of(selected));
            final long bound = consumer.endOffsets(List.of(selected), Duration.ofSeconds(5))
                    .get(selected);
            assertTrue(bound > start && bound - start <= 16, "isolated transaction range must be closed and finite");
            consumer.seek(selected, start);
            final var matches = new ArrayList<ConsumerRecord<byte[], byte[]>>(1);
            long next = start;
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (next < bound && System.nanoTime() < deadline) {
                final var records = consumer.pollGuarded(Duration.ofMillis(250));
                final var proof = KafkaClientArtifactFetchEvidence.requireResponse(records, guard);
                if (proof == null) {
                    continue;
                }
                assertEquals(bound, proof.lastStableOffset());
                assertTrue(proof.logStartOffset() <= start);
                // A later poll can process control batches buffered from the same earlier Fetch.
                assertTrue(proof.fetchOffset() <= next);
                final var advance = records.nextOffsets().get(selected);
                assertNotNull(advance, "guarded response must attest the processed continuation");
                for (var record : records.records(selected)) {
                    KafkaClientArtifactFetchEvidence.requireRecord(record, proof, guard);
                    assertTrue(record.offset() >= next && record.offset() < bound);
                    assertEquals(TimestampType.LOG_APPEND_TIME, record.timestampType());
                    assertTrue(matches.isEmpty(), "more than one committed record in the isolated range");
                    matches.add(record);
                    next = Math.addExact(record.offset(), 1);
                }
                assertTrue(next <= advance.offset() && advance.offset() <= bound);
                next = advance.offset();
            }
            assertEquals(bound, next, "guarded read did not reach the captured exclusive bound");
            assertEquals(1, matches.size(), "isolated transaction must expose exactly one committed record");
            return matches.getFirst();
        } finally {
            closeReader(consumer);
        }
    }

    private GuardedConsumer<byte[], byte[]> openReader(String topic, UUID id, int partition) {
        final var config = new HashMap<>(connection);
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        config.put(ConsumerConfig.GROUP_ID_CONFIG, "target-baseline-independent-" + UUID.randomUUID());
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "none");
        config.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false);
        config.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1);
        config.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, 1 << 20);
        config.put(ConsumerConfig.FETCH_MAX_BYTES_CONFIG, 1 << 20);
        config.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 10_000);
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        return KafkaClientArtifactSourceConsumerFactory.create(
                config, cluster, topic, id, partition, Duration.ofSeconds(10));
    }

    private static void closeReader(GuardedConsumer<byte[], byte[]> consumer) {
        consumer.closeGuardedResources(Duration.ofSeconds(10));
        assertTrue(consumer.guardedResourcesTerminated(), "independent reader native exit");
    }

    private KafkaProducer<byte[], byte[]> producer(String label) {
        final var config = new HashMap<>(connection);
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        config.put(ProducerConfig.CLIENT_ID_CONFIG, label);
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        config.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 1);
        config.put(ProducerConfig.LINGER_MS_CONFIG, 0);
        config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, 10_000L);
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 10_000);
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 30_000);
        config.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 2L << 20);
        config.put(ProducerConfig.MAX_REQUEST_SIZE_CONFIG, 1 << 20);
        return new KafkaProducer<>(config, new ByteArraySerializer(), new ByteArraySerializer());
    }

    private static long number(PublishEvidence evidence, int number) {
        final var reader = new CanonicalProtobuf.Reader(evidence.branch());
        while (reader.hasRemaining()) {
            final var field = reader.next();
            if (field.number() == number) {
                return field.unsignedValue();
            }
        }
        throw new IllegalStateException("missing ACK field " + number);
    }

    private static UUID uuid(Uuid id) {
        return new UUID(id.getMostSignificantBits(), id.getLeastSignificantBits());
    }

    private static Uuid kafkaUuid(UUID id) {
        return new Uuid(id.getMostSignificantBits(), id.getLeastSignificantBits());
    }

    @Override
    public void close() {
        closeStarted = true;
        try {
            if (!sourceProducer.guardedResourcesTerminated()) {
                mutations.close();
            }
        } finally {
            admin.close(Duration.ofSeconds(10));
        }
    }
}
