package com.nereusstream.delay.store;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.ownership.InMemoryOwnerLeaseStore;
import com.nereusstream.delay.ownership.OwnerLease;
import com.nereusstream.delay.ownership.ShardLifecycleState;
import com.nereusstream.delay.protocol.AdapterKind;
import com.nereusstream.delay.protocol.AuthorIdentity;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CanonicalProtobuf;
import com.nereusstream.delay.protocol.CapacityDimension;
import com.nereusstream.delay.protocol.CapacityVector;
import com.nereusstream.delay.protocol.ChannelResourceIdentity;
import com.nereusstream.delay.protocol.ClaimMaterialization;
import com.nereusstream.delay.protocol.DeliveryMode;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.OwnerIdentity;
import com.nereusstream.delay.protocol.PreparedPublishDescriptor;
import com.nereusstream.delay.protocol.PublishAdmissionBody;
import com.nereusstream.delay.protocol.PublishOutcomeBody;
import com.nereusstream.delay.protocol.ReadyCertificate;
import com.nereusstream.delay.protocol.ReservedPublishMetadata;
import com.nereusstream.delay.protocol.RetryJitter;
import com.nereusstream.delay.protocol.SourcePosition;
import com.nereusstream.delay.protocol.StableCode;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.SystemMutationType;
import com.nereusstream.delay.protocol.TrustedUtcIntervalEvidence;
import com.nereusstream.delay.runtime.ApplyStatus;
import com.nereusstream.delay.runtime.AttemptLedgerState;
import com.nereusstream.delay.runtime.ClaimRecord;
import com.nereusstream.delay.runtime.DelayShard;
import com.nereusstream.delay.runtime.DelayShardTestSupport;
import com.nereusstream.delay.runtime.MessageStatus;
import com.nereusstream.delay.runtime.OutcomeReserveUsage;
import com.nereusstream.delay.runtime.PublishAttemptLedger;
import com.nereusstream.delay.runtime.SystemMutationResult;
import com.nereusstream.delay.runtime.TimelineWorkRef;
import com.nereusstream.delay.scheduler.PersistentLaneScheduler;
import com.nereusstream.delay.scheduler.SchedulerBudget;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.KeyPairGenerator;
import java.security.PublicKey;
import java.util.Arrays;
import java.util.List;

/** One isolated format-1 writer. Its signed UNKNOWN is frozen before C and applied only to replay copies. */
record LegacyPendingPublish(
        InMemoryOwnerLeaseStore leases,
        OwnerLease fenced,
        PublicKey authorKey,
        KafkaSourcePosition at,
        SystemMutation admission,
        SystemMutation unknown,
        PreparedPublishDescriptor descriptor) {
    private static final StableCode UNKNOWN = StableCode.RECOVERY_FIRST_SEND_UNCERTAIN;

    record Claimed(
            InMemoryOwnerLeaseStore leases,
            OwnerLease active,
            ClaimRecord record,
            ClaimMaterialization material,
            PublishAdmissionBody.ChargeVector charge) {
        void requireOwner(ShardLifecycleState state) {
            final var current = leases.current(active.shardId()).orElseThrow();
            assertEquals(state, current.state());
            assertTrue(active.sameIdentity(current));
            assertTrue(current.validAt(material.actionAtEpochMs() + 1));
            assertTrue(active.matchesTargetPublishOwner(OwnerIdentity.decode(record.ownerIdentity())));
        }

        void drain(ShardStore store, DelayShard old) {
            requireOwner(ShardLifecycleState.ACTIVE_FOR_COMMANDS);
            assertArrayEquals(store.metadata().storeIncarnation(), record.storeIncarnation());
            assertArrayEquals(
                    record.encode(),
                    old.findClaimForMessage(record.delayMessageId()).encode());
            assertTrue(old.listOpenPublishAttempts().isEmpty());
            final var draining =
                    leases.transition(active, ShardLifecycleState.DRAINING).orElseThrow();
            requireOwner(ShardLifecycleState.DRAINING);
            final var cut = store.appliedShardLogPosition();
            assertEquals(1, old.revokeClaimsForOwner(draining.ownerEpoch()));
            assertEquals(0, old.revokeClaimsForOwner(draining.ownerEpoch()));
            assertEquals(cut, store.appliedShardLogPosition());
            leases.transition(draining, ShardLifecycleState.FENCED).orElseThrow();
            store.flushAndSync();
            requireRestored(store, old);
        }

        void requireRestored(ShardStore store, DelayShard old) {
            requireOwner(ShardLifecycleState.FENCED);
            assertEquals(3, store.shardMutationSequence());
            assertEquals(record.claimSequence(), old.claimSequence());
            final var id = record.delayMessageId();
            assertNull(old.findClaimForMessage(id));
            assertTrue(old.listOpenPublishAttempts().isEmpty());
            final var current = old.getMessage(id);
            assertEquals(MessageStatus.SCHEDULED, current.status());
            assertEquals(3, current.stateVersion());
            final var before = TimelineWorkRef.decode(record.sourceTimelineWork());
            final var after = current.runtimeIndex().timeline();
            assertEquals(1, before.runtimeRevision());
            assertEquals(3, after.runtimeRevision());
            assertArrayEquals(before.semanticWorkDigest(), after.semanticWorkDigest());
            assertFalse(Arrays.equals(before.workInstanceDigest(), after.workInstanceDigest()));
            assertArrayEquals(record.timelineKey(), after.encodedTimelineKey());
            for (var key : List.of(
                    record.timelineKey(),
                    KeyCodec.timelineExpiry(current.expireAtEpochMs(), current.laneId(), id, current.generation()))) {
                assertArrayEquals(
                        after.canonicalBytes(),
                        store.getValue(ColumnFamily.TIMELINE, key, 1).payload());
            }
            assertEquals(0, old.quotaAggregateUsage().amount(CapacityDimension.INFLIGHT_MESSAGES));
            assertEquals(0, old.quotaAggregateUsage().amount(CapacityDimension.INFLIGHT_BYTES));
            assertTrue(old.outcomeReserveVector().isZero());
        }
    }

    static Claimed claim(LegacyLargeSchedule large, ShardStore store, DelayShard old) {
        final var id = large.prepare().delayMessageId();
        final var lane = large.binding().laneId();
        final var commit = (KafkaSourcePosition) store.appliedShardLogPosition();
        final long start = commit.brokerPersistenceTimeEpochMs() + 1;
        final var leases = new InMemoryOwnerLeaseStore();
        final var active = leases.transition(
                        leases.acquire(store.shardId(), "legacy", start, 20_000).orElseThrow(),
                        ShardLifecycleState.ACTIVE_FOR_COMMANDS)
                .orElseThrow();
        final var owner = new OwnerIdentity(
                Bytes.utf8("local"), Bytes.utf8(active.ownerId()), active.ownerEpoch(), active.leaseToken());
        final var author = AuthorIdentity.owner(
                owner.deploymentId(), owner.workerRunId(), owner.ownerEpoch(), owner.leaseFencingDigest());
        store.recordOpenedOwnerEpoch(active.ownerEpoch());
        final var ready = DelayShardTestSupport.activateTypedLaneReadinessForTest(old, lane, owner, start);
        final var material = old.resolveClaimMaterialization(id);
        final long due = material.actionAtEpochMs();
        final var clock = clock(due, 1);
        final var scheduler = PersistentLaneScheduler.forActiveOwner(store, owner, List.of(ready));
        final var budget = new SchedulerBudget(1, 1 << 20, 1_000_000_000L);
        scheduler.discoverReady(clock, budget);
        final var item = scheduler.poll(due, budget).getFirst();
        scheduler.requireClaimCandidate(item, clock);
        assertEquals(id, item.messageId());
        assertEquals(large.receipt().expectedLength(), item.accountedBytes());
        final var charge = new PublishAdmissionBody.ChargeVector(
                0, 0, 0, 0, 0, 0, 1, item.accountedBytes(), 1, 256, 1, 256, 0, 0, 0, 0, 0);
        final var claim = old.claimForPublish(id, author, due + 4_000, material, charge.canonicalBytes());
        scheduler.completeClaim(item);
        assertEquals(MessageStatus.CLAIMED, old.getMessage(id).status());
        assertEquals(commit, store.appliedShardLogPosition());
        return new Claimed(leases, active, claim, material, charge);
    }

    static LegacyPendingPublish freeze(Path dir, LegacyLargeSchedule large, ShardStore store, DelayShard old)
            throws Exception {
        final var selected = claim(large, store, old);
        final var leases = selected.leases();
        final var active = selected.active();
        final var claim = selected.record();
        final var charge = selected.charge();
        final var material = selected.material();
        final var commit = (KafkaSourcePosition) store.appliedShardLogPosition();
        final var id = claim.delayMessageId();
        final var lane = claim.laneId();
        final var due = material.actionAtEpochMs();
        final var clock = clock(due, 1);
        final var owner = OwnerIdentity.decode(claim.ownerIdentity());
        final var author = AuthorIdentity.owner(
                owner.deploymentId(), owner.workerRunId(), owner.ownerEpoch(), owner.leaseFencingDigest());
        final var pair = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        final var certificate =
                ReadyCertificate.decode(old.getActiveLaneState(lane).readyCertificate());
        final var attempt = SystemMutation.computePublishAttemptLogicalIdentity(claim.claimId(), id, 0, 1);
        final var reserved = new ReservedPublishMetadata(
                store.shardId().routeIncarnation(),
                store.shardId().partition(),
                id,
                0,
                attempt,
                material.destinationProfile().semanticHash(),
                material.capabilityProfile().semanticHash(),
                material.deliverAtEpochMs(),
                DeliveryMode.MANAGED);
        final var descriptor = new PreparedPublishDescriptor(
                AdapterKind.KAFKA,
                lane,
                claim.laneIncarnation(),
                material.destinationProfile(),
                material.capabilityProfile(),
                material.targetResource(),
                material.physicalPartition(),
                ChannelResourceIdentity.decode(certificate.channel()),
                id,
                0,
                attempt,
                1,
                material.payload(),
                material.businessMetadata(),
                reserved,
                material.deliverAtEpochMs(),
                material.expireAtEpochMs(),
                due);
        final long until = due + 3_000;
        final var body = PublishAdmissionBody.canonicalBytes(
                store.shardId(),
                until,
                owner,
                claim.storeIncarnation(),
                claim.claimId(),
                lane,
                claim.laneIncarnation(),
                id,
                0,
                attempt,
                descriptor,
                charge,
                certificate,
                clock,
                claim.preconditionBytes());
        final var admission = SystemMutation.signed(
                store.shardId(),
                SystemMutationType.PUBLISH_ADMISSION,
                until,
                attempt,
                body,
                author.canonicalBytes(),
                1,
                pair.getPrivate());
        final var at = new KafkaSourcePosition(
                store.shardId(),
                commit.authenticatedClusterId(),
                commit.nativeTopicUuid(),
                commit.offset() + 1,
                null,
                due + 1);
        assertTrue(active.validAt(at.brokerPersistenceTimeEpochMs()));
        final var result = old.applySystemMutation(admission, at, pair.getPublic());
        assertEquals(ApplyStatus.APPLIED, result.applyStatus());
        assertEquals(StableCode.OK, result.stableCode());
        assertNull(old.findClaimForMessage(id));
        final var ledger = old.findOpenPublishAttempt(attempt);
        assertEquals(AttemptLedgerState.PUBLISHING, ledger.state());
        assertArrayEquals(claim.claimId(), ledger.claimId());
        assertEquals(clock.latestEpochMs(), ledger.firstAttemptAtEpochMs());
        assertEquals(material.expireAtEpochMs(), ledger.retryDeadlineEpochMs());
        final var retry = CanonicalProtobuf.message(out -> {
            CanonicalProtobuf.uint32(out, 1, 5);
            CanonicalProtobuf.bytes(
                    out, 2, large.binding().intent().retryPolicy().canonicalBytes());
            CanonicalProtobuf.uint32(out, 3, ledger.attemptNo());
            CanonicalProtobuf.int64(out, 4, ledger.firstAttemptAtEpochMs());
            CanonicalProtobuf.int64(out, 5, ledger.retryDeadlineEpochMs());
            CanonicalProtobuf.uint32(out, 7, 1);
            CanonicalProtobuf.uint32(out, 8, UNKNOWN.wireValue());
            CanonicalProtobuf.uint32(out, 9, RetryJitter.MESSAGE_PUBLISH);
        });
        final var outcome = PublishOutcomeBody.encodeInitial(
                store.shardId(),
                until,
                attempt,
                3,
                4,
                UNKNOWN,
                null,
                new PublishAdmissionBody.ChargeVector(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)
                        .canonicalBytes(),
                clock(due + 2, 2),
                retry);
        final var unknown = SystemMutation.signed(
                store.shardId(),
                SystemMutationType.PUBLISH_OUTCOME,
                until,
                attempt,
                outcome,
                author.canonicalBytes(),
                1,
                pair.getPrivate());
        Files.write(dir.resolve("admission.frame"), admission.encodeFrame(), StandardOpenOption.CREATE_NEW);
        Files.write(dir.resolve("unknown.frame"), unknown.encodeFrame(), StandardOpenOption.CREATE_NEW);
        Files.write(dir.resolve("prepared-descriptor.pb"), descriptor.canonicalBytes(), StandardOpenOption.CREATE_NEW);
        final var fenced = leases.transition(active, ShardLifecycleState.FENCED).orElseThrow();
        final var pending =
                new LegacyPendingPublish(leases, fenced, pair.getPublic(), at, admission, unknown, descriptor);
        pending.requirePublishing(store, old, large);
        return pending;
    }

    private static TrustedUtcIntervalEvidence clock(long at, long sequence) {
        return new TrustedUtcIntervalEvidence(
                at,
                at,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("legacy-test-clock"),
                1,
                sequence,
                1,
                Bytes.sha256(Bytes.u64be(at)),
                0,
                null);
    }

    LegacyPendingPublish reload(Path dir, SourcePosition cut) throws IOException {
        final var loaded = new LegacyPendingPublish(
                leases,
                fenced,
                authorKey,
                (KafkaSourcePosition) cut,
                SystemMutation.decodeFrame(Files.readAllBytes(dir.resolve("admission.frame"))),
                SystemMutation.decodeFrame(Files.readAllBytes(dir.resolve("unknown.frame"))),
                PreparedPublishDescriptor.decode(Files.readAllBytes(dir.resolve("prepared-descriptor.pb"))));
        loaded.requireFrozen();
        return loaded;
    }

    void requireWriterFenced() {
        final var current = leases.current(at.shardId()).orElseThrow();
        assertEquals(ShardLifecycleState.FENCED, current.state());
        assertTrue(fenced.sameIdentity(current));
    }

    void requireFrozen() {
        requireWriterFenced();
        assertTrue(admission.verifySignature(authorKey));
        assertTrue(unknown.verifySignature(authorKey));
        assertArrayEquals(admission.authorIdentity(), unknown.authorIdentity());
        final var body = PublishAdmissionBody.decode(admission.canonicalBody());
        final var owner = OwnerIdentity.decode(body.ownerIdentity());
        assertTrue(fenced.matchesTargetPublishOwner(owner));
        assertArrayEquals(
                AuthorIdentity.owner(
                                owner.deploymentId(),
                                owner.workerRunId(),
                                owner.ownerEpoch(),
                                owner.leaseFencingDigest())
                        .canonicalBytes(),
                admission.authorIdentity());
        assertArrayEquals(descriptor.publishAttemptId(), body.publishAttemptId());
        assertArrayEquals(
                descriptor.channel().canonicalBytes(), body.readyCertificate().channel());
        assertArrayEquals(body.storeIncarnation(), body.readyCertificate().storeIncarnation());
        assertArrayEquals(owner.canonicalBytes(), body.readyCertificate().ownerIdentity());
        assertArrayEquals(descriptor.preparedPublishHash(), body.preparedPublishHash());
        assertArrayEquals(descriptor.publishAttemptId(), unknown.logicalOperationIdentity());
    }

    List<LegacyMigrationBundle.ExternalRecord> evidence() {
        return List.of(
                new LegacyMigrationBundle.ExternalRecord(
                        "ADMISSION", descriptor.publishAttemptId(), at, admission.encodeFrame()),
                new LegacyMigrationBundle.ExternalRecord(
                        "PRODUCER", descriptor.publishAttemptId(), at, descriptor.canonicalBytes()),
                new LegacyMigrationBundle.ExternalRecord(
                        "PROTECTION", admission.systemMutationId(), at, authorKey.getEncoded()));
    }

    private PublishAttemptLedger original() {
        final var body = PublishAdmissionBody.decode(admission.canonicalBody());
        return PublishAttemptLedger.publishingWithRetryWindow(
                descriptor.messageId(),
                body.generation(),
                body.publishAttemptId(),
                body.claimId(),
                fenced.ownerEpoch(),
                1,
                descriptor.destinationLaneId(),
                body.laneIncarnation(),
                body.ownerIdentity(),
                body.storeIncarnation(),
                descriptor.preparedPublishHash(),
                admission.canonicalBody(),
                body.decisionTime().latestEpochMs(),
                descriptor.expireAtEpochMs(),
                at.canonicalBytes());
    }

    private CapacityVector expectedUsage() {
        final var charge =
                PublishAdmissionBody.decode(admission.canonicalBody()).chargeVector();
        final var amounts = charge.toCapacityVector().amounts();
        amounts[CapacityDimension.ACTIVE_MESSAGES.wireValue() - 1] = 1;
        amounts[CapacityDimension.PENDING_PAYLOAD_BYTES.wireValue() - 1] =
                descriptor.payload().length();
        amounts[CapacityDimension.LANE_COUNT.wireValue() - 1] = 1;
        return new CapacityVector(amounts);
    }

    void requirePublishing(ShardStore store, DelayShard old, LegacyLargeSchedule large) {
        requireFrozen();
        assertEquals(3, at.offset());
        assertEquals(4, store.shardMutationSequence());
        assertEquals(at, store.appliedShardLogPosition());
        assertArrayEquals(store.metadata().storeIncarnation(), original().storeIncarnation());
        requireState(old, original(), large);
        final long before = store.latestSequenceNumber();
        final var first = SystemMutationResult.from(admission, ApplyStatus.APPLIED, StableCode.OK, at.canonicalBytes());
        assertEquals(first, old.getSystemMutationResult(admission.systemMutationId()));
        assertEquals(first, old.applySystemMutation(admission, at, authorKey));
        assertEquals(before, store.latestSequenceNumber());
    }

    SystemMutationResult applyUnknown(
            ShardStore store, DelayShard old, LegacyLargeSchedule large, SourcePosition position) {
        requirePublishing(store, old, large);
        final var result = old.applySystemMutation(unknown, position, authorKey);
        assertEquals(ApplyStatus.APPLIED, result.applyStatus());
        assertEquals(UNKNOWN, result.stableCode());
        assertEquals(position, store.appliedShardLogPosition());
        assertEquals(5, store.shardMutationSequence());
        requireUncertain(old, large, position);
        final long before = store.latestSequenceNumber();
        assertEquals(result, old.applySystemMutation(unknown, position, authorKey));
        assertEquals(before, store.latestSequenceNumber());
        return result;
    }

    void requireUncertain(DelayShard old, LegacyLargeSchedule large, SourcePosition position) {
        requireState(
                old,
                original().withUnknownOutcome(unknown.canonicalBody(), new byte[0], position.canonicalBytes()),
                large);
        assertEquals(
                SystemMutationResult.from(unknown, ApplyStatus.APPLIED, UNKNOWN, position.canonicalBytes()),
                old.getSystemMutationResult(unknown.systemMutationId()));
    }

    private void requireState(DelayShard old, PublishAttemptLedger ledger, LegacyLargeSchedule large) {
        final var message = old.getMessage(descriptor.messageId());
        assertEquals(
                ledger.state() == AttemptLedgerState.PUBLISHING ? MessageStatus.PUBLISHING : MessageStatus.UNCERTAIN,
                message.status());
        assertEquals(large.committedPayload(), message.payloadReference());
        final var object = descriptor.payload().object();
        assertArrayEquals(message.payloadReference().reservationId(), object.reservationId());
        assertArrayEquals(message.payloadReference().proofId(), object.proofId());
        assertArrayEquals(large.receipt().payloadSha256(), object.payloadSha256());
        assertNull(message.runtimeIndex().timeline());
        assertEquals(List.of(ledger.obligationRef()), message.runtimeIndex().attemptObligations());
        final var open = old.listOpenPublishAttempts();
        assertEquals(1, open.size());
        assertArrayEquals(ledger.encode(), open.getFirst().encode());
        assertFalse(ledger.hasAllocatedJournalSequence());
        assertFalse(ledger.hasJournalPosition());
        assertFalse(ledger.mappingDurable());
        assertFalse(ledger.retirementPending());
        final var charge =
                PublishAdmissionBody.decode(admission.canonicalBody()).chargeVector();
        assertEquals(OutcomeReserveUsage.from(charge), old.outcomeReserve());
        assertEquals(charge.toCapacityVector(), old.outcomeReserveVector());
        assertEquals(expectedUsage(), old.quotaAggregateUsage());
        large.requireCustody(old.getReservation(large.receipt().reservationId()), large.receipt());
    }

    void requireOriginal(
            List<LegacyCheckpointStateInventory.RawEntry> rows, List<LegacyMigrationBundle.ExternalRecord> records) {
        requireFrozen();
        for (var required : evidence()) {
            if (records.stream()
                    .noneMatch(record -> Arrays.equals(record.canonicalBytes(), required.canonicalBytes()))) {
                throw new LegacyMigrationBundle.AuditUnavailable("missing original publish " + required.kind());
            }
        }
        requireRows(rows, original(), admission, at, StableCode.OK);
    }

    void requirePrefix(
            List<LegacyCheckpointStateInventory.RawEntry> rows, SourcePosition position, SystemMutation input) {
        requireFrozen();
        assertArrayEquals(unknown.encodeFrame(), input.encodeFrame());
        requireRows(
                rows,
                original().withUnknownOutcome(input.canonicalBody(), new byte[0], position.canonicalBytes()),
                unknown,
                position,
                UNKNOWN);
    }

    private void requireRows(
            List<LegacyCheckpointStateInventory.RawEntry> rows,
            PublishAttemptLedger expected,
            SystemMutation input,
            SourcePosition position,
            StableCode code) {
        final var attempts =
                rows.stream().filter(r -> r.family() == ColumnFamily.INFLIGHT).toList();
        assertEquals(1, attempts.size());
        assertArrayEquals(expected.encodedKey(), attempts.getFirst().key());
        assertArrayEquals(
                expected.encode(),
                ValueEnvelope.decode(attempts.getFirst().value(), PublishAttemptLedger.VALUE_TYPE)
                        .payload());
        final var message = com.nereusstream.delay.runtime.MessageRecord.decode(
                payload(rows, ColumnFamily.ID, KeyCodec.idMessage(expected.delayMessageId()), 1));
        assertEquals(
                expected.state() == AttemptLedgerState.PUBLISHING ? MessageStatus.PUBLISHING : MessageStatus.UNCERTAIN,
                message.status());
        assertEquals(List.of(expected.obligationRef()), message.runtimeIndex().attemptObligations());
        assertArrayEquals(
                input.systemMutationId(),
                payload(rows, ColumnFamily.DEDUPE, KeyCodec.dedupePosition(position.canonicalBytes()), 3));
        assertArrayEquals(
                SystemMutationResult.from(input, ApplyStatus.APPLIED, code, position.canonicalBytes())
                        .encode(),
                payload(
                        rows,
                        ColumnFamily.DEDUPE,
                        KeyCodec.dedupeSystemMutation(input.systemMutationId()),
                        SystemMutationResult.VALUE_TYPE));
        assertArrayEquals(expectedUsage().canonicalBytes(), payload(rows, ColumnFamily.META, KeyCodec.metaQuota(2), 7));
    }

    CapacityVector requireCharge(CapacityVector lane) {
        final var amounts = expectedUsage().amounts();
        Arrays.fill(
                amounts,
                CapacityDimension.RESULT_RECORDS.wireValue() - 1,
                CapacityDimension.EVIDENCE_BYTES.wireValue(),
                0);
        assertEquals(new CapacityVector(amounts), lane);
        return expectedUsage();
    }

    private static byte[] payload(
            List<LegacyCheckpointStateInventory.RawEntry> rows, ColumnFamily family, byte[] key, int type) {
        final var row = rows.stream()
                .filter(r -> r.family() == family && Arrays.equals(r.key(), key))
                .findFirst()
                .orElseThrow();
        return ValueEnvelope.decode(row.value(), type).payload();
    }
}
