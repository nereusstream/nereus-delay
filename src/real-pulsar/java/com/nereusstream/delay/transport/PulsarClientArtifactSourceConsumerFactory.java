package com.nereusstream.delay.transport;

import com.nereusstream.delay.protocol.PulsarActivationBarrier;
import com.nereusstream.delay.protocol.PulsarSourcePosition;
import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.pulsar.client.api.Consumer;
import org.apache.pulsar.client.api.GuardedConsumer;
import org.apache.pulsar.client.api.Message;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.Schema;
import org.apache.pulsar.client.api.SubscriptionInitialPosition;
import org.apache.pulsar.client.api.SubscriptionMode;
import org.apache.pulsar.client.api.SubscriptionType;
import org.apache.pulsar.client.api.TopicResourceGuard;
import org.apache.pulsar.client.impl.BatchMessageIdImpl;
import org.apache.pulsar.client.impl.ConsumerImpl;
import org.apache.pulsar.client.impl.MessageImpl;
import org.apache.pulsar.client.util.TimedCompletableFuture;

/** Creates the single-topic, receipt-enabled P1 source consumer shape. */
public final class PulsarClientArtifactSourceConsumerFactory {
    // The public P1 Consumer API does not expose its ACK receipt setting. Track
    // only the exact consumers built below with receipt mode enabled; a direct
    // adapter constructor may still process source records, but cannot attest
    // a checkpoint cut without this construction evidence.
    private record ReceiptConsumer(WeakReference<GuardedConsumer<?>> consumer, boolean prepared) {}

    private static final List<ReceiptConsumer> RECEIPT_ENABLED = new ArrayList<>();

    private PulsarClientArtifactSourceConsumerFactory() {}

    public static GuardedConsumer<byte[]> createVerifiedSource(
            PulsarClientArtifactOwnedBackendGroup group,
            com.nereusstream.delay.ownership.LocalBrokerMtlsResolver.SourceReceipt receipt,
            TopicResourceGuard guard,
            String physicalTopic,
            String subscriptionName,
            java.util.function.Supplier<com.nereusstream.delay.protocol.TrustedUtcIntervalEvidence> time)
            throws PulsarClientException {
        return createVerifiedSource(group, receipt, guard, physicalTopic, subscriptionName, time, false);
    }

    static GuardedConsumer<byte[]> createVerifiedPreparedSource(
            PulsarClientArtifactOwnedBackendGroup group,
            com.nereusstream.delay.ownership.LocalBrokerMtlsResolver.SourceReceipt receipt,
            TopicResourceGuard guard,
            String physicalTopic,
            String subscriptionName,
            java.util.function.Supplier<com.nereusstream.delay.protocol.TrustedUtcIntervalEvidence> time)
            throws PulsarClientException {
        return createVerifiedSource(group, receipt, guard, physicalTopic, subscriptionName, time, true);
    }

    private static GuardedConsumer<byte[]> createVerifiedSource(
            PulsarClientArtifactOwnedBackendGroup group,
            com.nereusstream.delay.ownership.LocalBrokerMtlsResolver.SourceReceipt receipt,
            TopicResourceGuard guard,
            String physicalTopic,
            String subscriptionName,
            java.util.function.Supplier<com.nereusstream.delay.protocol.TrustedUtcIntervalEvidence> time,
            boolean prepared)
            throws PulsarClientException {
        group.addSourceAuthorization(receipt);
        final var authorization = receipt.authorization();
        final var resource = authorization.resource().pulsar();
        if (!physicalTopic.equals(authorization.physicalTopic())
                || !guard.authenticatedClusterId().equals(resource.authenticatedClusterId())
                || !java.util.Arrays.equals(guard.resourceIncarnation(), resource.resourceIncarnation())
                || guard.topicCreationTimestamp() != resource.physicalTopicCreationTimestamp()) {
            throw new IllegalStateException("P1 Source subscribe differs from its signed resource");
        }
        authorization.requireName(
                com.nereusstream.delay.ownership.SourceTransportCredentialAuthorization.Operation.CONSUME,
                subscriptionName);
        receipt.requireOperation(
                com.nereusstream.delay.ownership.SourceTransportCredentialAuthorization.Operation.LOOKUP, time.get());
        receipt.requireOperation(
                com.nereusstream.delay.ownership.SourceTransportCredentialAuthorization.Operation.CONSUME, time.get());
        receipt.requireOperation(
                com.nereusstream.delay.ownership.SourceTransportCredentialAuthorization.Operation.ACK, time.get());
        final var consumer = prepared
                ? createPreparedSource(group.nativeClientForFactory(), guard, physicalTopic, subscriptionName)
                : create(group, guard, physicalTopic, subscriptionName);
        try {
            receipt.requireActive(time.get());
            return consumer;
        } catch (RuntimeException | Error failure) {
            try {
                PulsarClientArtifactOwnedBackendGroup.closeConsumer(consumer)
                        .get(group.operationTimeoutMs(), TimeUnit.MILLISECONDS);
            } catch (Exception cleanup) {
                if (cleanup instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    static boolean isReceiptEnabled(final GuardedConsumer<?> consumer) {
        return isReceiptEnabled(consumer, false);
    }

    private static synchronized boolean isReceiptEnabled(GuardedConsumer<?> consumer, boolean prepared) {
        boolean found = false;
        final var references = RECEIPT_ENABLED.iterator();
        while (references.hasNext()) {
            final var reference = references.next();
            final var current = reference.consumer().get();
            if (current == null) {
                references.remove();
            } else if (current == consumer && (!prepared || reference.prepared())) {
                found = true;
            }
        }
        return found;
    }

    public static GuardedConsumer<byte[]> create(
            final PulsarClient client,
            final TopicResourceGuard guard,
            final String physicalTopic,
            final String subscriptionName)
            throws PulsarClientException {
        return create(client, guard, physicalTopic, subscriptionName, SubscriptionType.Exclusive);
    }

    /** Creates a guarded consumer with an explicit subscription risk profile. */
    public static GuardedConsumer<byte[]> create(
            final PulsarClient client,
            final TopicResourceGuard guard,
            final String physicalTopic,
            final String subscriptionName,
            final SubscriptionType subscriptionType)
            throws PulsarClientException {
        return create(client, guard, physicalTopic, subscriptionName, subscriptionType, false);
    }

    static GuardedConsumer<byte[]> createPreparedSource(
            PulsarClient client, TopicResourceGuard guard, String physicalTopic, String subscriptionName)
            throws PulsarClientException {
        if (!physicalTopic.startsWith("persistent://")) {
            throw new IllegalArgumentException("prepared P1 receipt requires a persistent topic");
        }
        return create(client, guard, physicalTopic, subscriptionName, SubscriptionType.Exclusive, true);
    }

    private static GuardedConsumer<byte[]> create(
            PulsarClient client,
            TopicResourceGuard guard,
            String physicalTopic,
            String subscriptionName,
            SubscriptionType subscriptionType,
            boolean prepared)
            throws PulsarClientException {
        Objects.requireNonNull(client, "client");
        final var actualGroup = PulsarClientArtifactOwnedBackendGroup.find(client);
        if (actualGroup != null) {
            actualGroup.requireSourceSubscription(guard, physicalTopic, subscriptionName, subscriptionType);
        }
        final var builder = client.newConsumer(Schema.BYTES)
                .topic(Objects.requireNonNull(physicalTopic, "physicalTopic"))
                .subscriptionName(Objects.requireNonNull(subscriptionName, "subscriptionName"))
                .subscriptionType(Objects.requireNonNull(subscriptionType, "subscriptionType"))
                .subscriptionInitialPosition(SubscriptionInitialPosition.Earliest)
                .receiverQueueSize(1)
                .isAckReceiptEnabled(true)
                .autoUpdatePartitions(false)
                .resourceGuard(Objects.requireNonNull(guard, "guard"));
        if (prepared) {
            builder.subscriptionMode(SubscriptionMode.Durable).acknowledgmentGroupTime(0, TimeUnit.MICROSECONDS);
        } else if (actualGroup != null && actualGroup.sourceCredentialReceipt() != null) {
            builder.subscriptionMode(SubscriptionMode.Durable);
        }
        final Consumer<byte[]> consumer;
        final var owned = PulsarClientArtifactOwnedBackendGroup.find(client);
        if (owned == null) {
            consumer = builder.subscribe();
        } else {
            try {
                consumer = PulsarClientArtifactOwnedBackendGroup.subscribe(client, builder)
                        .get(owned.operationTimeoutMs(), TimeUnit.MILLISECONDS);
            } catch (Exception failure) {
                if (failure instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                throw PulsarClientException.unwrap(failure);
            }
        }
        if (!(consumer instanceof GuardedConsumer<?> guarded)) {
            try {
                if (owned == null) {
                    consumer.close();
                } else {
                    owned.closeNative(consumer).get(owned.operationTimeoutMs(), TimeUnit.MILLISECONDS);
                }
            } catch (Exception failure) {
                if (failure instanceof InterruptedException) {
                    Thread.currentThread().interrupt();
                }
                throw new IllegalStateException("P1 guarded consumer did not implement the proof API", failure);
            }
            throw new IllegalStateException("P1 guarded consumer did not implement the proof API");
        }
        @SuppressWarnings("unchecked")
        final GuardedConsumer<byte[]> result = (GuardedConsumer<byte[]>) guarded;
        synchronized (PulsarClientArtifactSourceConsumerFactory.class) {
            isReceiptEnabled(result);
            RECEIPT_ENABLED.add(new ReceiptConsumer(new WeakReference<>(result), prepared));
        }
        return result;
    }

    /** The caller holds the original in-flight Message and Source authority across the native send. */
    static CompletableFuture<Void> acknowledgePreparedCumulative(
            GuardedConsumer<byte[]> consumer,
            Message<byte[]> message,
            PulsarSourcePosition expected,
            PulsarActivationBarrier prepared) {
        if (!isReceiptEnabled(consumer, true)
                || consumer.getClass() != ConsumerImpl.class
                || message.getClass() != MessageImpl.class
                || !consumer.getTopic().equals(message.getTopicName())) {
            throw new IllegalArgumentException("prepared P1 ACK requires its native consumer and physical message");
        }
        final var original = (ConsumerImpl<?>) consumer;
        final var connection = original.getClientCnx();
        prepared.validatePosition(expected);
        final var actual = PulsarClientArtifactSourceRecordConsumer.position(
                message,
                expected.shardId(),
                consumer.getTopic(),
                consumer.resourceGuardAttestation().orElseThrow());
        if (!actual.equals(expected)
                || actual.normalizedBatchIndex() != actual.batchSize() - 1
                || ((MessageImpl<?>) message).getCnx() != connection) {
            throw new IllegalArgumentException("prepared P1 ACK lost the exact final member or delivery connection");
        }
        if (actual.entryKind() == PulsarSourcePosition.EntryKind.BATCH) {
            if (!(message.getMessageId() instanceof BatchMessageIdImpl id) || id.getAckSet() == null) {
                throw new IllegalArgumentException("prepared P1 batch lacks the original SDK ACK set");
            }
            synchronized (id.getAckSet()) {
                // A retry can see the empty set left by the original immediate cumulative send.
                if (id.getAckSet().length() > actual.batchSize()) {
                    throw new IllegalArgumentException("prepared P1 batch ACK set exceeds the original entry");
                }
            }
        }
        final Runnable requireConnection = () -> {
            final var config = sdkGetter(original, "getConf");
            if (connection == null
                    || original.getClientCnx() != connection
                    || (int) sdkGetter(connection, "getRemoteEndpointProtocolVersion") < 18
                    || sdkGetter(config, "getSubscriptionType") != SubscriptionType.Exclusive
                    || sdkGetter(config, "getSubscriptionMode") != SubscriptionMode.Durable
                    || (long) sdkGetter(config, "getAcknowledgementsGroupTimeMicros") != 0
                    || !(boolean) sdkGetter(config, "isAckReceiptEnabled")) {
                throw new IllegalStateException("prepared P1 ACK lost its immediate receipt mode or connection");
            }
            // Re-subscription can reuse ClientCnx. Require the original post-seek generation at the send gate.
            final var current = PulsarClientArtifactRecoverySourcePositioner.requireCurrentProof(
                    consumer,
                    consumer.resourceGuard(),
                    expected.physicalTopic(),
                    expected.shardId().partition());
            prepared.validateSourceConnection(current.connectionGeneration(), current.attestationDigest());
        };
        requireConnection.run();
        final var receipt = consumer.acknowledgeCumulativeAsync(message);
        return receipt.thenRun(() -> {
            // In the locked P1 client the immediate path returns ClientCnx.newAckForReceipt directly.
            // Grouping and unsupported-peer fallbacks can instead return a plain completedFuture.
            if (!(receipt instanceof TimedCompletableFuture<?>)) {
                throw new IllegalStateException("prepared P1 cumulative ACK did not return an SDK receipt request");
            }
            requireConnection.run();
        });
    }

    // The locked compile artifacts omit Netty's handler superclass and the annotations on the SDK config.
    // Read only public getters on the actual P1 objects and reject any incompatible runtime.
    private static Object sdkGetter(Object instance, String name) {
        try {
            return instance.getClass().getMethod(name).invoke(instance);
        } catch (ReflectiveOperationException failure) {
            throw new IllegalStateException("P1 receipt requires the original SDK getter " + name, failure);
        }
    }

    public static GuardedConsumer<byte[]> create(
            PulsarClientArtifactOwnedBackendGroup group,
            TopicResourceGuard guard,
            String physicalTopic,
            String subscriptionName)
            throws PulsarClientException {
        return create(group.nativeClientForFactory(), guard, physicalTopic, subscriptionName);
    }
}
