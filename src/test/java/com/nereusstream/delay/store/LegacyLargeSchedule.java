package com.nereusstream.delay.store;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.adapter.FilesystemPayloadObjectStore;
import com.nereusstream.delay.ownership.SourceReplaySuccessor;
import com.nereusstream.delay.protocol.ActiveLaneState;
import com.nereusstream.delay.protocol.AdapterKind;
import com.nereusstream.delay.protocol.AdapterMetadata;
import com.nereusstream.delay.protocol.AuthorIdentity;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CanonicalLaneTuple;
import com.nereusstream.delay.protocol.CanonicalPayloadCommitProof;
import com.nereusstream.delay.protocol.CanonicalProtobuf;
import com.nereusstream.delay.protocol.CanonicalScheduleIntent;
import com.nereusstream.delay.protocol.CanonicalTargetPartition;
import com.nereusstream.delay.protocol.CapacityDimension;
import com.nereusstream.delay.protocol.CapacityVector;
import com.nereusstream.delay.protocol.CommandId;
import com.nereusstream.delay.protocol.CommandType;
import com.nereusstream.delay.protocol.CommitLargeScheduleBody;
import com.nereusstream.delay.protocol.CompatibleControlSnapshot;
import com.nereusstream.delay.protocol.ControlRef;
import com.nereusstream.delay.protocol.DelayMessageId;
import com.nereusstream.delay.protocol.DeliveryMode;
import com.nereusstream.delay.protocol.DestinationLaneId;
import com.nereusstream.delay.protocol.DestinationProfileSemantic;
import com.nereusstream.delay.protocol.KafkaMetadata;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.OpaquePayloadUploadHandle;
import com.nereusstream.delay.protocol.OrderingMode;
import com.nereusstream.delay.protocol.PayloadAttestationOutcome;
import com.nereusstream.delay.protocol.PayloadProofTrustSet;
import com.nereusstream.delay.protocol.PayloadProofTrustSetActivatePayload;
import com.nereusstream.delay.protocol.PayloadProofTrustSetSemantic;
import com.nereusstream.delay.protocol.PayloadProofVerifierKey;
import com.nereusstream.delay.protocol.PayloadReference;
import com.nereusstream.delay.protocol.PayloadReservationReceipt;
import com.nereusstream.delay.protocol.PayloadUploadHandleOutcome;
import com.nereusstream.delay.protocol.PrepareLargeScheduleBody;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.ProfileSemanticEnvelope;
import com.nereusstream.delay.protocol.ProtocolTuple;
import com.nereusstream.delay.protocol.PublishAdmissionBody;
import com.nereusstream.delay.protocol.PulsarMetadata;
import com.nereusstream.delay.protocol.QuotaGrantRef;
import com.nereusstream.delay.protocol.RetryPolicyRef;
import com.nereusstream.delay.protocol.RetryPolicySemantic;
import com.nereusstream.delay.protocol.ScheduleBinding;
import com.nereusstream.delay.protocol.SelfRoutingId;
import com.nereusstream.delay.protocol.ShardId;
import com.nereusstream.delay.protocol.ShardSubject;
import com.nereusstream.delay.protocol.SourcePosition;
import com.nereusstream.delay.protocol.SourcePositionCodec;
import com.nereusstream.delay.protocol.StableCode;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.SystemMutationType;
import com.nereusstream.delay.protocol.TargetDispatchCompatibility;
import com.nereusstream.delay.protocol.TargetPartitionPolicy;
import com.nereusstream.delay.protocol.TargetScheduleBinding;
import com.nereusstream.delay.protocol.UploadHandleKind;
import com.nereusstream.delay.runtime.AdmissionGate;
import com.nereusstream.delay.runtime.ApplyStatus;
import com.nereusstream.delay.runtime.CommandResult;
import com.nereusstream.delay.runtime.DelayShard;
import com.nereusstream.delay.runtime.DelayShardConfig;
import com.nereusstream.delay.runtime.GenerationAggregateState;
import com.nereusstream.delay.runtime.GenerationRuntimeIndex;
import com.nereusstream.delay.runtime.InMemoryPayloadProofTrustSetCatalog;
import com.nereusstream.delay.runtime.InMemoryRetryPolicyCatalog;
import com.nereusstream.delay.runtime.LaneRecord;
import com.nereusstream.delay.runtime.MessageStatus;
import com.nereusstream.delay.runtime.PayloadReservation;
import com.nereusstream.delay.runtime.PayloadReservationStatus;
import com.nereusstream.delay.runtime.RuntimeReadiness;
import com.nereusstream.delay.runtime.ScheduleResolver;
import com.nereusstream.delay.runtime.SystemMutationResult;
import com.nereusstream.delay.runtime.TargetCommandStore;
import com.nereusstream.delay.runtime.TerminalGenerationRecord;
import com.nereusstream.delay.runtime.TimelineWorkRef;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PrivateKey;
import java.security.PublicKey;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;

/** Original Registry Prepare and immutable object evidence. The caller chooses the checkpoint cut around Commit. */
record LegacyLargeSchedule(
        PreparedCommand prepare,
        PreparedCommand commit,
        PayloadReservationReceipt receipt,
        PayloadReservation reserved,
        ScheduleBinding binding,
        PayloadProofTrustSetSemantic trust,
        SystemMutation activation,
        KafkaSourcePosition activationSource,
        PublicKey controlKey,
        FilesystemPayloadObjectStore objects,
        OpaquePayloadUploadHandle handle,
        DifferentAddressProof differentAddress,
        boolean physicalLog,
        InMemoryRetryPolicyCatalog policies) {
    private interface DifferentAddressProof {
        CanonicalPayloadCommitProof sign();
    }

    // A seven-byte object takes the real large-payload path with this local three-byte inline limit.
    private static final DelayShardConfig CONFIG =
            new DelayShardConfig(10_000, 1, 20_000, 10, 65_536, 1, 3, 65_536, 10_000);
    private static final DelayShardConfig BROKER_CONFIG =
            new DelayShardConfig(10_000, 1, 60_000, 10, 65_536, 1, 3, 65_536, 45_000);

    static LegacyLargeSchedule prepare(
            Path dir,
            ShardStore store,
            KafkaSourcePosition fixedCut,
            ProfileSemanticEnvelope destination,
            ProfileSemanticEnvelope capability,
            ProfileSemanticEnvelope objectStore,
            RetryPolicyRef retry,
            byte[] tuple,
            byte[] tenant,
            OrderingMode order,
            LegacyCheckpointImageInspectorTest.MigrationLog log,
            RetryPolicySemantic publishing,
            boolean retryDuringClaim)
            throws Exception {
        final var shard = store.shardId();
        final boolean physicalLog = log != null;
        if (physicalLog) {
            assertNull(fixedCut);
            assertEquals(shard, log.shard());
            assertEquals(
                    TargetPartitionPolicy.EXPLICIT_ONLY,
                    ((DestinationProfileSemantic) destination.body()).targetPartitionPolicy());
            TargetDispatchCompatibility.fromProfiles(
                    CanonicalTargetPartition.fromLaneTuple(tuple), destination, capability);
        }
        final var projection = CanonicalLaneTuple.project(tuple);
        assertEquals(destination.ref(), projection.destinationProfile());
        assertEquals(capability.ref(), projection.capabilityProfile());
        assertArrayEquals(tenant, projection.tenantRouteScopeDigest());
        final var ordering = CanonicalLaneTuple.orderingProjection(tuple);
        assertEquals(order, ordering.orderingMode());
        final byte[] orderingKey =
                order == OrderingMode.DELIVERY_TIME_FIFO ? Bytes.utf8("fixture-ordering-domain") : new byte[0];
        if (order == OrderingMode.DELIVERY_TIME_FIFO) {
            assertArrayEquals(Bytes.sha256(orderingKey), ordering.orderingDomainHash());
        }
        final long now = physicalLog ? System.currentTimeMillis() : fixedCut.brokerLogAppendTimeEpochMs();
        final long deadline = now + (physicalLog ? BROKER_CONFIG : CONFIG).maxMessageLifetimeMs();
        final var generator = KeyPairGenerator.getInstance("Ed25519");
        final var signing = generator.generateKeyPair();
        final var control = generator.generateKeyPair();
        final var trust = new PayloadProofTrustSetSemantic(
                4,
                List.of(PayloadProofVerifierKey.fromPublicKey(
                        7, signing.getPublic(), now - (physicalLog ? 1_000 : 1), deadline)));
        final var activation = activate(shard, trust, control, deadline, tenant);
        final var before = physicalLog
                ? log.append(activation)
                : new KafkaSourcePosition(
                        shard, fixedCut.authenticatedClusterId(), fixedCut.nativeTopicUuid(), 0, null, now - 1);
        assertEquals(0, before.offset());
        final long scheduleTime = physicalLog ? System.currentTimeMillis() : now;
        final var intent = CanonicalScheduleIntent.forPrepare(
                destination.ref(),
                retry,
                scheduleTime + 1_000,
                scheduleTime + (physicalLog ? 50_000 : 10_000),
                DeliveryMode.MANAGED,
                order,
                orderingKey,
                ((DestinationProfileSemantic) destination.body()).adapterKind() == AdapterKind.PULSAR
                        ? AdapterMetadata.pulsar(new PulsarMetadata(null, null, null, List.of()))
                        : AdapterMetadata.kafka(new KafkaMetadata(null, List.of())),
                null,
                null);
        final var payload = Bytes.utf8("payload");
        final var prepare = PreparedCommand.prepareLarge(
                shard,
                intent,
                payload.length,
                Bytes.sha256(payload),
                physicalLog ? BROKER_CONFIG.maxReservationTtlMs() : 5_000,
                trust.ref(),
                objectStore.ref(),
                deadline);
        final var binding = ScheduleBinding.fromCommand(prepare, DestinationLaneId.derive(tuple), tuple);
        final var cut = physicalLog ? log.append(prepare) : fixedCut;
        assertEquals(shard, cut.shardId());
        assertEquals(1, cut.offset());
        SourceReplaySuccessor.strictKafka().validate(before, cut);
        final var policies = publishing == null ? null : new InMemoryRetryPolicyCatalog();
        if (policies != null) {
            assertEquals(publishing.ref(), retry);
            policies.publish(publishing, before);
        }
        store.recordControlSnapshot(new CompatibleControlSnapshot(
                new ShardSubject(shard),
                List.of(prepare.protocolTuple(), new ProtocolTuple(1, 1, ProtocolTuple.SYSTEM_MUTATION, 1, 1)),
                List.of(destination.ref(), capability.ref(), objectStore.ref()),
                new QuotaGrantRef(
                        Bytes.sha256(Bytes.utf8("legacy-large-grant"), tenant),
                        1,
                        new PublishAdmissionBody.ChargeVector(
                                10,
                                65_536,
                                1 << 20,
                                0,
                                10,
                                65_536,
                                publishing == null ? 0 : 1,
                                publishing == null ? 0 : payload.length,
                                10,
                                65_536,
                                10,
                                65_536,
                                0,
                                0,
                                0,
                                1,
                                0))));
        final var resolver = new ScheduleResolver() {
            @Override
            public ResolvedSchedule resolveSchedule(
                    ShardId id, DelayMessageId message, CanonicalScheduleIntent request, SourcePosition source) {
                throw new AssertionError("only Prepare selects a Lane in this history");
            }

            @Override
            public ResolvedPrepare resolvePrepare(
                    ShardId id, DelayMessageId message, PrepareLargeScheduleBody body, SourcePosition source) {
                assertEquals(shard, id);
                assertEquals(prepare.delayMessageId(), message);
                assertEquals(cut, source);
                assertArrayEquals(prepare.canonicalBody(), body.canonicalBytes());
                return new ResolvedPrepare(binding.laneId(), binding.canonicalLaneTuple());
            }
        };
        final var applier = applier(store, resolver, trust, physicalLog, policies);
        assertEquals(
                StableCode.OK,
                applier.applySystemMutation(activation, before, control.getPublic())
                        .stableCode());
        assertEquals(StableCode.OK, applier.apply(prepare, cut).stableCode());
        final var id = Bytes.sha256(
                Bytes.utf8("nereus-delay-reservation-id\0"),
                prepare.commandId().bytes(),
                prepare.delayMessageId().bytes(),
                prepare.commandHash());
        final var reserved = applier.getReservation(id);
        final var objects = new FilesystemPayloadObjectStore(dir, objectStore, tenant, trust, 7, signing.getPrivate());
        objects.register(reserved, trust.ref(), objectStore.ref());
        final var receipt = objects.reservationReceipt(reserved);
        final long preparedAt = cut.brokerLogAppendTimeEpochMs();
        final var response = objects.issueUploadHandle(receipt, UploadHandleKind.OPAQUE_SINGLE_PUT, preparedAt);
        assertEquals(PayloadUploadHandleOutcome.ISSUED, response.outcome());
        objects.upload(receipt, response.issued(), payload, preparedAt);
        final var attestation = objects.attest(receipt, response.issued(), preparedAt);
        assertEquals(PayloadAttestationOutcome.ATTESTED, attestation.outcome());
        final var commit = PreparedCommand.commitLarge(
                shard,
                prepare.delayMessageId(),
                id,
                attestation.proof(),
                retryDuringClaim ? preparedAt + 3_000 : deadline);
        assertEquals(prepare.protocolTuple(), commit.protocolTuple());
        return new LegacyLargeSchedule(
                prepare,
                commit,
                receipt,
                reserved,
                binding,
                trust,
                activation,
                before,
                control.getPublic(),
                objects,
                response.issued(),
                () -> signDifferentAddress(attestation.proof(), signing.getPrivate()),
                physicalLog,
                policies);
    }

    private static CanonicalPayloadCommitProof signDifferentAddress(CanonicalPayloadCommitProof proof, PrivateKey key) {
        final byte[] otherKey = proof.objectKey();
        final int last = otherKey.length - 1;
        otherKey[last] = (byte) (otherKey[last] == '0' ? '1' : '0');
        return CanonicalPayloadCommitProof.signed(
                proof.reservationId(),
                proof.tenantRoutingScope(),
                proof.routeIncarnationUuid(),
                proof.partition(),
                proof.delayMessageId(),
                proof.objectStoreProfile(),
                proof.trustSetVersion(),
                proof.proofKeyVersion(),
                proof.container(),
                otherKey,
                proof.immutableObjectVersion(),
                proof.etag(),
                proof.length(),
                proof.payloadSha256(),
                proof.notAfterEpochMs(),
                key);
    }

    private static SystemMutation activate(
            ShardId shard, PayloadProofTrustSetSemantic trust, KeyPair control, long deadline, byte[] tenant) {
        final var payload = new PayloadProofTrustSetActivatePayload(trust.ref()).canonicalBytes();
        final var ref =
                new ControlRef(Bytes.sha256(Bytes.utf8("legacy-large-trust"), tenant), Bytes.sha256(payload), 1);
        final var type = SystemMutationType.APPLY_SHARD_CONTROL;
        final var body = CanonicalProtobuf.message(out -> {
            CanonicalProtobuf.bytes(out, 1, new ShardSubject(shard).canonicalBytes());
            CanonicalProtobuf.uint32(out, 2, type.wireValue());
            CanonicalProtobuf.int64(out, 3, deadline);
            CanonicalProtobuf.bytes(out, 10, ref.canonicalBytes());
            CanonicalProtobuf.uint32(out, 11, 12);
            CanonicalProtobuf.uint64Bits(out, 12, trust.version());
            CanonicalProtobuf.bytes(out, 13, trust.semanticHash());
            CanonicalProtobuf.bytes(
                    out, 15, CanonicalProtobuf.message(branch -> CanonicalProtobuf.bytes(branch, 12, payload)));
        });
        final var actor = AuthorIdentity.control(
                Bytes.sha256(control.getPublic().getEncoded()), Bytes.sha256(Bytes.utf8("trust-control")), tenant);
        return SystemMutation.signed(
                shard,
                type,
                deadline,
                ref.logicalOperationIdentity(12),
                body,
                actor.canonicalBytes(),
                1,
                control.getPrivate());
    }

    private static DelayShard applier(
            ShardStore store,
            ScheduleResolver resolver,
            PayloadProofTrustSetSemantic trust,
            boolean physicalLog,
            InMemoryRetryPolicyCatalog policies) {
        final var catalog = new InMemoryPayloadProofTrustSetCatalog();
        catalog.publish(trust);
        return new DelayShard(store, physicalLog ? BROKER_CONFIG : CONFIG, null, null, resolver, catalog, policies);
    }

    DelayShard reopen(ShardStore copy) {
        return applier(copy, null, trust, physicalLog, policies);
    }

    private void requireTrustActivation(DelayShard shard) {
        assertTrue(activation.verifySignature(controlKey));
        assertEquals(
                SystemMutationResult.from(
                        activation, ApplyStatus.APPLIED, StableCode.OK, activationSource.canonicalBytes()),
                shard.getSystemMutationResult(activation.systemMutationId()));
        assertEquals(
                activationSource,
                shard.payloadProofTrustSetControlState()
                        .activeTrustSetPosition()
                        .orElseThrow());
        assertTrue(shard.payloadProofTrustSetControlState().activatedAt(trust.ref(), receipt.appliedSourcePosition()));
    }

    PreparedCommand targetCommit(DelayShard old, SourcePosition at) {
        return targetCommit(old, at, false);
    }

    PreparedCommand differentAddressCommit(DelayShard old, SourcePosition at) {
        return targetCommit(old, at, true);
    }

    /** Read the still-reserved old identity and the immutable upload before entering Target preparation. */
    private PreparedCommand targetCommit(DelayShard old, SourcePosition at, boolean wrongAddress) {
        final var prior = old.lastAppliedSourcePosition();
        SourceReplaySuccessor.strictKafka().validate(prior, at);
        assertTrue(at.compareTo(prior) > 0);
        final var cut = receipt.appliedSourcePosition();
        requireTrustActivation(old);
        assertTrue(old.matchesCommandHash(prepare.commandId(), prepare.commandHash()));
        assertTrue(old.matchesCommandPosition(prepare.commandId(), cut));
        assertEquals(
                new CommandResult(ApplyStatus.APPLIED, StableCode.OK, -1, 0, null, cut.canonicalBytes()),
                old.getCommandResult(prepare.commandId()));
        assertEquals(binding, old.getScheduleBinding(prepare.delayMessageId()));
        assertNull(old.getMessage(prepare.delayMessageId()));
        assertArrayEquals(
                reserved.encode(), old.getReservation(receipt.reservationId()).encode());
        final long now = at.brokerPersistenceTimeEpochMs();
        final var original = verifiedProof(now);
        final var proof = wrongAddress ? differentAddress.sign() : original;
        if (wrongAddress) {
            assertFalse(Arrays.equals(receipt.objectKey(), proof.objectKey()));
            assertTrue(PayloadProofTrustSet.fromSemantic(trust).verifies(proof, now));
        }
        assertTrue(
                old.payloadProofTrustSetControlState().firstSeenIssuanceOpen(trust.ref(), proof.proofKeyVersion(), at));
        final int suffix = wrongAddress ? 3 : 2;
        final var id = new CommandId(SelfRoutingId.fromLogicalUuid(
                        at.shardId(), new UUID((now << 16) | 0x7000L | suffix, 0x8000000000000000L | suffix))
                .bytes());
        assertNull(old.getCommandResult(id));
        return PreparedCommand.commitLarge(
                at.shardId(), id, prepare.delayMessageId(), receipt.reservationId(), proof, Math.addExact(now, 1000));
    }

    TargetCommandStore.PayloadProofAuthority targetProofs(
            DelayShard old, TargetScheduleBinding target, SourcePosition at) {
        assertTrue(target.imported());
        assertEquals(prepare.delayMessageId(), target.messageId());
        assertEquals(prepare.type(), target.commandType());
        assertArrayEquals(prepare.canonicalBody(), target.canonicalBody());
        assertEquals(receipt.appliedSourcePosition(), target.bindingSource());
        final var controls = old.payloadProofTrustSetControlState();
        assertEquals(activationSource, controls.activeTrustSetPosition().orElseThrow());
        assertTrue(controls.activatedAt(trust.ref(), target.bindingSource()));
        final var proof = CommitLargeScheduleBody.decode(commit.canonicalBody()).proof();
        assertTrue(controls.firstSeenIssuanceOpen(trust.ref(), proof.proofKeyVersion(), at));
        return new TargetCommandStore.PayloadProofAuthority(trust, controls);
    }

    void requirePrepared(ShardStore store) {
        final var shard = reopen(store);
        final var cut = receipt.appliedSourcePosition();
        assertEquals(cut, store.appliedShardLogPosition());
        assertEquals(2, store.shardMutationSequence());
        requireTrustActivation(shard);
        // Same-position replay checks the original first record, hash, tuple and POSITION without a new write.
        final long sequence = store.latestSequenceNumber();
        final var first = shard.apply(prepare, cut);
        assertEquals(new CommandResult(ApplyStatus.APPLIED, StableCode.OK, -1, 0, null, cut.canonicalBytes()), first);
        assertEquals(first, shard.getCommandResult(prepare.commandId()));
        assertEquals(sequence, store.latestSequenceNumber());
        assertNull(shard.getCommandResult(commit.commandId()));
        assertNull(shard.getMessage(prepare.delayMessageId()));
        assertEquals(binding, shard.getScheduleBinding(prepare.delayMessageId()));
        assertEquals(PayloadReservationStatus.RESERVED, reserved.status());
        assertEquals(1, reserved.stateVersion());
        assertArrayEquals(cut.canonicalBytes(), reserved.sourcePosition());
        assertEquals(1, shard.quota().reservationMessages());
        assertEquals(7, shard.quota().reservationBytes());
        final var id = reserved.reservationId();
        assertArrayEquals(
                reserved.encode(),
                store.getValue(ColumnFamily.ID, KeyCodec.idReservation(id), 2).payload());
        final var expiry = KeyCodec.reservationExpiry(reserved.reservationExpiryEpochMs(), id);
        assertArrayEquals(
                reserved.encode(),
                store.getValue(ColumnFamily.TIMELINE, expiry, 5).payload());
        requireCustody(reserved, receipt);
    }

    /** Verify the old canceled generation and its original proof without replaying any of the three commands. */
    void requireCanceled(ShardStore store, PreparedCommand canceled, SourcePosition at) {
        assertEquals(at, store.appliedShardLogPosition());
        assertEquals(4, store.shardMutationSequence());
        requireCanceledHistory(store, canceled, at);
    }

    void requireCanceledHistory(ShardStore store, PreparedCommand canceled, SourcePosition at) {
        final long sequence = store.latestSequenceNumber();
        final var shard = reopen(store);
        requireTrustActivation(shard);
        final var id = prepare.delayMessageId();
        assertEquals(CommandType.CANCEL, canceled.type());
        assertEquals(id, canceled.delayMessageId());
        final var preparedAt = receipt.appliedSourcePosition();
        final var reservation = shard.getReservation(receipt.reservationId());
        assertEquals(PayloadReservationStatus.COMMITTED, reservation.status());
        final var committedAt = commitPosition(reservation);
        assertEquals(1, ((KafkaSourcePosition) preparedAt).offset());
        assertEquals(2, committedAt.offset());
        assertEquals(3, ((KafkaSourcePosition) at).offset());
        SourceReplaySuccessor.strictKafka().validate(preparedAt, committedAt);
        SourceReplaySuccessor.strictKafka().validate(committedAt, at);
        requireCommand(store, shard, prepare, preparedAt, StableCode.OK, null, 0);
        requireCommand(store, shard, commit, committedAt, StableCode.SCHEDULED, MessageStatus.SCHEDULED, 1);
        requireCommand(store, shard, canceled, at, StableCode.CANCELED, MessageStatus.CANCELED, 2);

        requireCustody(reservation, receipt);
        assertEquals(binding, shard.getScheduleBinding(id));
        assertNull(store.get(
                ColumnFamily.TIMELINE,
                KeyCodec.reservationExpiry(receipt.reservationExpiryEpochMs(), receipt.reservationId())));
        final var message = shard.getMessage(id);
        assertEquals(MessageStatus.CANCELED, message.status());
        assertEquals(0, message.generation());
        assertEquals(2, message.stateVersion());
        assertEquals(OrderingMode.BEST_EFFORT, message.orderingMode());
        assertEquals(binding.laneId(), message.laneId());
        assertEquals(binding.intent().deliverAtEpochMs(), message.deliverAtEpochMs());
        assertEquals(binding.intent().expireAtEpochMs(), message.expireAtEpochMs());
        assertEquals(committedPayload(), message.payloadReference());
        assertArrayEquals(committedAt.canonicalBytes(), message.scheduleSourcePosition());
        assertEquals(
                GenerationRuntimeIndex.none(GenerationAggregateState.CANCELED, List.of(), 0, 0, false, 2),
                message.runtimeIndex());
        final var terminal = new TerminalGenerationRecord(
                id, 0, MessageStatus.CANCELED, StableCode.CANCELED, 2, at.canonicalBytes(), false);
        assertArrayEquals(terminal.encode(), shard.getTerminalGeneration(id, 0).encode());
        assertNull(store.get(
                ColumnFamily.TIMELINE,
                KeyCodec.timelineDue(
                        binding.laneId(), message.deliverAtEpochMs(), committedAt.sourceOrderToken(), id, 0)));
        assertNull(store.get(
                ColumnFamily.TIMELINE, KeyCodec.timelineExpiry(message.expireAtEpochMs(), binding.laneId(), id, 0)));

        // The canceled object stays protected, while only the Lane slot remains on the old usage ledgers.
        final var lanes = shard.laneQuotaUsage();
        assertArrayEquals(
                lanes.canonicalBytes(),
                store.getValue(ColumnFamily.META, KeyCodec.metaQuota(3), 7).payload());
        assertEquals(1, lanes.entries().size());
        final var lane = lanes.entries().getFirst();
        assertEquals(binding.laneId(), lane.laneId());
        assertArrayEquals(LaneRecord.initial(binding.laneId(), preparedAt).laneIncarnation(), lane.laneIncarnation());
        final long[] amounts = new long[CapacityDimension.COUNT];
        amounts[CapacityDimension.LANE_COUNT.wireValue() - 1] = 1;
        final var expected = new CapacityVector(amounts);
        assertEquals(expected, lane.usage().toCapacityVector());
        assertArrayEquals(
                expected.canonicalBytes(),
                store.getValue(ColumnFamily.META, KeyCodec.metaQuota(2), 7).payload());
        assertEquals(sequence, store.latestSequenceNumber());
    }

    private static void requireCommand(
            ShardStore store,
            DelayShard shard,
            PreparedCommand command,
            SourcePosition at,
            StableCode code,
            MessageStatus status,
            long stateVersion) {
        final var id = command.commandId();
        final var result = new CommandResult(
                ApplyStatus.APPLIED, code, status == null ? -1 : 0, stateVersion, status, at.canonicalBytes());
        final var first = Bytes.concat(
                Bytes.u32be(2),
                Bytes.lp32(command.protocolTuple().canonicalBytes()),
                command.commandHash(),
                Bytes.lp32(result.encode()));
        assertArrayEquals(
                first,
                store.getValue(ColumnFamily.DEDUPE, KeyCodec.dedupeCommand(id), 1)
                        .payload());
        assertEquals(result, shard.getCommandResult(id));
        assertTrue(shard.matchesCommandPosition(id, at));
    }

    /** The Lane retains its Prepare incarnation, while the first ORDERED work uses the actual Commit position. */
    ActiveLaneState requireStrictCommitted(ShardStore store) {
        final var shard = reopen(store);
        final var id = prepare.delayMessageId();
        final var lane = binding.laneId();
        final var initial = LaneRecord.initial(lane, receipt.appliedSourcePosition());
        final var active = shard.getActiveLaneState(lane);
        assertNotNull(active);
        assertEquals(lane, active.laneId());
        assertArrayEquals(initial.laneIncarnation(), active.laneIncarnation());
        assertEquals(initial.laneControlVersion(), active.laneControlVersion());
        assertEquals(AdmissionGate.OPEN, active.admissionGate());
        assertEquals(RuntimeReadiness.RECOVERING_EVIDENCE, active.runtimeReadiness());
        assertNull(active.readyCertificate());
        assertArrayEquals(binding.canonicalLaneTuple(), active.canonicalLaneTuple());
        assertEquals(binding, shard.getScheduleBinding(id));
        assertEquals(OrderingMode.DELIVERY_TIME_FIFO, binding.intent().orderingMode());
        assertEquals(1, active.laneUsage().activeMessages());
        assertEquals(0, active.laneUsage().reservationMessages());

        final var at = commitPosition(shard.getReservation(receipt.reservationId()));
        assertEquals(at, store.appliedShardLogPosition());
        assertTrue(shard.matchesCommandPosition(commit.commandId(), at));
        final var message = shard.getMessage(id);
        assertEquals(MessageStatus.SCHEDULED, message.status());
        assertEquals(lane, message.laneId());
        assertEquals(OrderingMode.DELIVERY_TIME_FIFO, message.orderingMode());
        assertEquals(0, message.generation());
        assertArrayEquals(at.canonicalBytes(), message.scheduleSourcePosition());
        final long due = binding.intent().deliverAtEpochMs();
        assertEquals(due, active.earliestActionAtEpochMs());
        assertEquals(due, active.nextEligibleAtEpochMs());
        final var key = KeyCodec.timelineOrdered(lane, due, at.sourceOrderToken(), id, 0);
        final var expected = TimelineWorkRef.initial(key, due, 1);
        assertEquals(
                GenerationRuntimeIndex.timeline(GenerationAggregateState.SCHEDULED, expected, 1),
                message.runtimeIndex());
        final var expiry = KeyCodec.timelineExpiry(binding.intent().expireAtEpochMs(), lane, id, 0);
        assertArrayEquals(
                expected.canonicalBytes(),
                store.getValue(ColumnFamily.TIMELINE, key, 1).payload());
        assertArrayEquals(
                expected.canonicalBytes(),
                store.getValue(ColumnFamily.TIMELINE, expiry, 1).payload());
        assertNull(store.get(ColumnFamily.TIMELINE, KeyCodec.timelineDue(lane, due, at.sourceOrderToken(), id, 0)));
        return active;
    }

    KafkaSourcePosition commitPosition(PayloadReservation original) {
        final var cut = (KafkaSourcePosition) receipt.appliedSourcePosition();
        if (physicalLog) {
            assertEquals(PayloadReservationStatus.COMMITTED, original.status());
            final var committed = (KafkaSourcePosition) SourcePositionCodec.decode(original.sourcePosition());
            assertEquals(2, committed.offset());
            SourceReplaySuccessor.strictKafka().validate(cut, committed);
            return committed;
        }
        return new KafkaSourcePosition(
                cut.shardId(),
                cut.authenticatedClusterId(),
                cut.nativeTopicUuid(),
                cut.offset() + 1,
                null,
                cut.brokerLogAppendTimeEpochMs() + 1);
    }

    void requireCustody(PayloadReservation original, PayloadReservationReceipt actualReceipt) {
        assertArrayEquals(receipt.frame(), actualReceipt.frame());
        assertArrayEquals(reserved.encode(), original.receiptAnchor().encode());
        final var position = physicalLog && original.status() == PayloadReservationStatus.RESERVED
                ? (KafkaSourcePosition) receipt.appliedSourcePosition()
                : commitPosition(original);
        verifiedProof(position.brokerLogAppendTimeEpochMs());
        if (original.status() == PayloadReservationStatus.RESERVED) {
            assertArrayEquals(reserved.encode(), original.encode());
            return;
        }
        final var reference = committedPayload();
        final var expected = reserved.withLifecycle(
                PayloadReservationStatus.COMMITTED, reserved.stateVersion() + 1, position.canonicalBytes(), reference);
        assertArrayEquals(expected.encode(), original.encode());
    }

    private CanonicalPayloadCommitProof verifiedProof(long now) {
        assertEquals(receipt, objects.reservationReceipt(reserved));
        // The filesystem adapter re-reads and hashes the immutable object before returning its cached signature.
        final var observed = objects.attest(receipt, handle, now);
        if (observed.outcome() == PayloadAttestationOutcome.OBJECT_IDENTITY_CONFLICT) {
            throw new LegacyMigrationBundle.AuditUnavailable("original reservation object changed");
        }
        assertEquals(PayloadAttestationOutcome.ATTESTED, observed.outcome());
        final var proof = CommitLargeScheduleBody.decode(commit.canonicalBody()).proof();
        assertEquals(proof, observed.proof());
        assertTrue(PayloadProofTrustSet.fromSemantic(trust).verifies(proof, now));
        assertEquals(receipt.objectStoreProfile(), proof.objectStoreProfile());
        assertEquals(receipt.trustSet(), trust.ref());
        assertEquals(receipt.expectedLength(), proof.length());
        assertEquals(receipt.reservationExpiryEpochMs(), proof.notAfterEpochMs());
        assertArrayEquals(receipt.reservationId(), proof.reservationId());
        assertArrayEquals(receipt.container(), proof.container());
        assertArrayEquals(receipt.objectKey(), proof.objectKey());
        assertArrayEquals(receipt.payloadSha256(), proof.payloadSha256());
        assertArrayEquals(
                CanonicalLaneTuple.project(binding.canonicalLaneTuple()).tenantRouteScopeDigest(),
                proof.tenantRoutingScope());
        return observed.proof();
    }

    PayloadReference committedPayload() {
        final var proof = CommitLargeScheduleBody.decode(commit.canonicalBody()).proof();
        return new PayloadReference(
                proof.objectStoreProfileHash(),
                proof.container(),
                proof.objectKey(),
                proof.immutableObjectVersion(),
                proof.etag(),
                proof.length(),
                proof.payloadSha256(),
                proof.reservationId(),
                proof.proofId());
    }
}
