package com.nereusstream.delay.protocol;

import java.util.UUID;

/** Small canonical protocol fixtures shared by codec and runtime regression tests. */
public final class ProtocolTestFixtures {
    private ProtocolTestFixtures() {}

    public static byte[] baselineKafkaChannel() {
        final byte[] lane = Bytes.sha256(Bytes.utf8("fixture-channel-lane"));
        final byte[] laneIncarnation = new byte[16];
        final BrokerResourceIdentity target = BrokerResourceIdentity.kafka(new KafkaBrokerResourceIdentity(
                "fixture-cluster", UUID.nameUUIDFromBytes(Bytes.utf8("fixture-channel-topic"))));
        final ProfileRef profile = new ProfileRef(
                Bytes.utf8("fixture-destination"),
                1,
                Bytes.sha256(Bytes.utf8("fixture-destination-semantic")),
                ProfileKind.DESTINATION);
        final byte[] bindingDigest = Bytes.sha256(Bytes.utf8("fixture-binding"));
        final byte[] fingerprint = Bytes.sha256(Bytes.utf8("fixture-fingerprint"));
        final byte[] prefix = channelFieldsThrough13(
                AdapterKind.KAFKA,
                ChannelKind.BASELINE_PRODUCER,
                lane,
                laneIncarnation,
                target,
                0,
                1,
                0,
                Bytes.utf8("fixture-producer"),
                Bytes.sha256(Bytes.utf8("fixture-guard")));
        final TrustedUtcIntervalEvidence issuedAt = new TrustedUtcIntervalEvidence(
                1_000,
                1_001,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("fixture-clock"),
                1,
                1,
                1,
                Bytes.sha256(Bytes.utf8("fixture-time")),
                0,
                null);
        final CredentialUseLease lease = new CredentialUseLease(
                profile,
                CredentialUseKind.DESTINATION_CHANNEL,
                CredentialUseLease.destinationChannelHolderScope(prefix),
                1,
                bindingDigest,
                fingerprint,
                issuedAt,
                9_000,
                1);
        return new ChannelResourceIdentity(
                        AdapterKind.KAFKA,
                        ChannelKind.BASELINE_PRODUCER,
                        lane,
                        laneIncarnation,
                        target,
                        0,
                        1,
                        0,
                        Bytes.utf8("fixture-producer"),
                        Bytes.sha256(Bytes.utf8("fixture-producer")),
                        null,
                        null,
                        Bytes.sha256(Bytes.utf8("fixture-guard")),
                        1,
                        bindingDigest,
                        fingerprint,
                        lease)
                .canonicalBytes();
    }

    /** Builds the Registry-shaped Kafka Lane tuple used by typed Lane tests. */
    public static byte[] canonicalKafkaLaneTuple(final ProfileRef destination, final ProfileRef capability) {
        return canonicalKafkaLaneTuple(destination, capability, OrderingMode.DELIVERY_TIME_FIFO);
    }

    public static byte[] canonicalKafkaLaneTuple(
            final ProfileRef destination, final ProfileRef capability, final OrderingMode ordering) {
        final var resource = BrokerResourceIdentity.kafka(new KafkaBrokerResourceIdentity(
                "fixture-target-cluster", UUID.nameUUIDFromBytes(Bytes.utf8("fixture-lane-topic"))));
        return canonicalKafkaLaneTuple(destination, capability, ordering, new CanonicalTargetPartition(resource, 3));
    }

    public static byte[] canonicalKafkaLaneTuple(
            final ProfileRef destination,
            final ProfileRef capability,
            final OrderingMode ordering,
            final CanonicalTargetPartition physical) {
        final var resource = physical.resource().kafka();
        final byte[] topicUuid = uuidBytes(resource.nativeTopicUuid());
        return canonicalLaneTuple(
                destination,
                capability,
                ordering,
                physical,
                Bytes.concat(
                        Bytes.u8(AdapterKind.KAFKA.wireValue()),
                        Bytes.lp32(Bytes.utf8(resource.authenticatedClusterId())),
                        Bytes.u8(1),
                        topicUuid,
                        Bytes.lp32(topicUuid)));
    }

    public static byte[] canonicalPulsarLaneTuple(
            ProfileRef destination, ProfileRef capability, OrderingMode ordering, CanonicalTargetPartition physical) {
        final var resource = physical.resource().pulsar();
        return canonicalLaneTuple(
                destination,
                capability,
                ordering,
                physical,
                Bytes.concat(
                        Bytes.u8(AdapterKind.PULSAR.wireValue()),
                        Bytes.lp32(Bytes.utf8(resource.authenticatedClusterId())),
                        Bytes.u8(2),
                        resource.resourceIncarnation(),
                        Bytes.u64beBits(resource.physicalTopicCreationTimestamp()),
                        Bytes.lp32(Bytes.utf8(resource.physicalTopic()))));
    }

    private static byte[] canonicalLaneTuple(
            ProfileRef destination,
            ProfileRef capability,
            OrderingMode ordering,
            CanonicalTargetPartition physical,
            byte[] identity) {
        return Bytes.concat(
                Bytes.sha256(Bytes.utf8("fixture-tenant-routing-scope")),
                identity,
                Bytes.u32be(physical.physicalPartition()),
                Bytes.lp32(destination.profileId()),
                Bytes.u64beBits(destination.version()),
                destination.semanticHash(),
                Bytes.lp32(capability.profileId()),
                Bytes.u64beBits(capability.version()),
                capability.semanticHash(),
                ordering == OrderingMode.DELIVERY_TIME_FIFO
                        ? Bytes.concat(Bytes.u8(1), Bytes.sha256(Bytes.utf8("fixture-ordering-domain")))
                        : Bytes.concat(Bytes.u8(2), Bytes.u32be(0)));
    }

    private static byte[] channelFieldsThrough13(
            final AdapterKind adapterKind,
            final ChannelKind channelKind,
            final byte[] lane,
            final byte[] laneIncarnation,
            final BrokerResourceIdentity target,
            final long partition,
            final long generation,
            final long slot,
            final byte[] producer,
            final byte[] guardDigest) {
        return CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.uint32(output, 1, adapterKind.wireValue());
            CanonicalProtobuf.uint32(output, 2, channelKind.wireValue());
            CanonicalProtobuf.bytes(output, 3, lane);
            CanonicalProtobuf.bytes(output, 4, laneIncarnation);
            CanonicalProtobuf.bytes(output, 5, target.canonicalBytes());
            CanonicalProtobuf.uint32(output, 6, partition);
            CanonicalProtobuf.uint64(output, 7, generation);
            CanonicalProtobuf.uint32(output, 8, slot);
            CanonicalProtobuf.bytes(output, 9, producer);
            CanonicalProtobuf.bytes(output, 10, Bytes.sha256(producer));
            CanonicalProtobuf.bytes(output, 13, guardDigest);
        });
    }

    private static byte[] uuidBytes(final UUID value) {
        return java.nio.ByteBuffer.allocate(16)
                .putLong(value.getMostSignificantBits())
                .putLong(value.getLeastSignificantBits())
                .array();
    }
}
