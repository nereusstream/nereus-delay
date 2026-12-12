package com.nereusstream.delay.store;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.adapter.FilesystemPayloadObjectStore;
import com.nereusstream.delay.protocol.AdapterMetadata;
import com.nereusstream.delay.protocol.AuthorIdentity;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CanonicalLaneTuple;
import com.nereusstream.delay.protocol.CanonicalProtobuf;
import com.nereusstream.delay.protocol.CanonicalScheduleIntent;
import com.nereusstream.delay.protocol.CommitLargeScheduleBody;
import com.nereusstream.delay.protocol.CompatibleControlSnapshot;
import com.nereusstream.delay.protocol.ControlRef;
import com.nereusstream.delay.protocol.DelayMessageId;
import com.nereusstream.delay.protocol.DeliveryMode;
import com.nereusstream.delay.protocol.DestinationLaneId;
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
import com.nereusstream.delay.protocol.QuotaGrantRef;
import com.nereusstream.delay.protocol.RetryPolicyRef;
import com.nereusstream.delay.protocol.ScheduleBinding;
import com.nereusstream.delay.protocol.ShardId;
import com.nereusstream.delay.protocol.ShardSubject;
import com.nereusstream.delay.protocol.SourcePosition;
import com.nereusstream.delay.protocol.StableCode;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.SystemMutationType;
import com.nereusstream.delay.protocol.UploadHandleKind;
import com.nereusstream.delay.runtime.ApplyStatus;
import com.nereusstream.delay.runtime.CommandResult;
import com.nereusstream.delay.runtime.DelayShard;
import com.nereusstream.delay.runtime.DelayShardConfig;
import com.nereusstream.delay.runtime.InMemoryPayloadProofTrustSetCatalog;
import com.nereusstream.delay.runtime.PayloadReservation;
import com.nereusstream.delay.runtime.PayloadReservationStatus;
import com.nereusstream.delay.runtime.ScheduleResolver;
import com.nereusstream.delay.runtime.SystemMutationResult;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.security.PublicKey;
import java.util.List;

/** Original Registry Prepare and immutable object evidence. Only a subsequent replay copy receives the Commit. */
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
        OpaquePayloadUploadHandle handle) {
    // A seven-byte object takes the real large-payload path with this local three-byte inline limit.
    private static final DelayShardConfig CONFIG =
            new DelayShardConfig(10_000, 1, 20_000, 10, 65_536, 1, 3, 65_536, 10_000);

    static LegacyLargeSchedule prepare(
            Path dir,
            ShardStore store,
            KafkaSourcePosition cut,
            ProfileSemanticEnvelope destination,
            ProfileSemanticEnvelope capability,
            ProfileSemanticEnvelope objectStore,
            RetryPolicyRef retry,
            byte[] tuple,
            byte[] tenant)
            throws GeneralSecurityException {
        final var shard = store.shardId();
        assertEquals(shard, cut.shardId());
        assertEquals(1, cut.offset());
        final var projection = CanonicalLaneTuple.project(tuple);
        assertEquals(destination.ref(), projection.destinationProfile());
        assertEquals(capability.ref(), projection.capabilityProfile());
        assertArrayEquals(tenant, projection.tenantRouteScopeDigest());
        final long now = cut.brokerLogAppendTimeEpochMs();
        final long deadline = now + 20_000;
        final var generator = KeyPairGenerator.getInstance("Ed25519");
        final var signing = generator.generateKeyPair();
        final var control = generator.generateKeyPair();
        final var trust = new PayloadProofTrustSetSemantic(
                4, List.of(PayloadProofVerifierKey.fromPublicKey(7, signing.getPublic(), now - 1, deadline)));
        final var before =
                new KafkaSourcePosition(shard, cut.authenticatedClusterId(), cut.nativeTopicUuid(), 0, null, now - 1);
        final var activation = activate(shard, trust, control, deadline, tenant);
        final var intent = CanonicalScheduleIntent.forPrepare(
                destination.ref(),
                retry,
                now + 1_000,
                now + 10_000,
                DeliveryMode.MANAGED,
                OrderingMode.BEST_EFFORT,
                new byte[0],
                AdapterMetadata.kafka(new KafkaMetadata(null, List.of())),
                null,
                null);
        final var payload = Bytes.utf8("payload");
        final var prepare = PreparedCommand.prepareLarge(
                shard, intent, payload.length, Bytes.sha256(payload), 5_000, trust.ref(), objectStore.ref(), deadline);
        final var binding = ScheduleBinding.fromCommand(prepare, DestinationLaneId.derive(tuple), tuple);
        store.recordControlSnapshot(new CompatibleControlSnapshot(
                new ShardSubject(shard),
                List.of(prepare.protocolTuple(), new ProtocolTuple(1, 1, ProtocolTuple.SYSTEM_MUTATION, 1, 1)),
                List.of(destination.ref(), capability.ref(), objectStore.ref()),
                new QuotaGrantRef(
                        Bytes.sha256(Bytes.utf8("legacy-large-grant"), tenant),
                        1,
                        new PublishAdmissionBody.ChargeVector(
                                10, 65_536, 1 << 20, 0, 10, 65_536, 0, 0, 10, 65_536, 10, 65_536, 0, 0, 0, 1, 0))));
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
        final var applier = applier(store, resolver, trust);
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
        final var response = objects.issueUploadHandle(receipt, UploadHandleKind.OPAQUE_SINGLE_PUT, now);
        assertEquals(PayloadUploadHandleOutcome.ISSUED, response.outcome());
        objects.upload(receipt, response.issued(), payload, now);
        final var attestation = objects.attest(receipt, response.issued(), now);
        assertEquals(PayloadAttestationOutcome.ATTESTED, attestation.outcome());
        final var commit =
                PreparedCommand.commitLarge(shard, prepare.delayMessageId(), id, attestation.proof(), deadline);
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
                response.issued());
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

    private static DelayShard applier(ShardStore store, ScheduleResolver resolver, PayloadProofTrustSetSemantic trust) {
        final var catalog = new InMemoryPayloadProofTrustSetCatalog();
        catalog.publish(trust);
        return new DelayShard(store, CONFIG, null, null, resolver, catalog);
    }

    DelayShard reopen(ShardStore copy) {
        return applier(copy, null, trust);
    }

    void requirePrepared(ShardStore store) {
        final var shard = reopen(store);
        final var cut = receipt.appliedSourcePosition();
        assertEquals(cut, store.appliedShardLogPosition());
        assertEquals(2, store.shardMutationSequence());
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
        assertTrue(shard.payloadProofTrustSetControlState().activatedAt(trust.ref(), cut));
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

    void requireCustody(PayloadReservation original, PayloadReservationReceipt actualReceipt) {
        assertArrayEquals(receipt.frame(), actualReceipt.frame());
        assertEquals(receipt, objects.reservationReceipt(reserved));
        assertArrayEquals(reserved.encode(), original.receiptAnchor().encode());
        final var cut = (KafkaSourcePosition) receipt.appliedSourcePosition();
        final long now = cut.brokerLogAppendTimeEpochMs() + 1;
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
        if (original.status() == PayloadReservationStatus.RESERVED) {
            assertArrayEquals(reserved.encode(), original.encode());
            return;
        }
        final var position = new KafkaSourcePosition(
                cut.shardId(), cut.authenticatedClusterId(), cut.nativeTopicUuid(), cut.offset() + 1, null, now);
        final var reference = committedPayload();
        final var expected = reserved.withLifecycle(
                PayloadReservationStatus.COMMITTED, reserved.stateVersion() + 1, position.canonicalBytes(), reference);
        assertArrayEquals(expected.encode(), original.encode());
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
