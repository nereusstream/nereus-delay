package com.nereusstream.delay.store;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.ownership.InMemoryOwnerLeaseStore;
import com.nereusstream.delay.ownership.OwnerLease;
import com.nereusstream.delay.ownership.ShardLifecycleState;
import com.nereusstream.delay.ownership.SourceReplayMutation;
import com.nereusstream.delay.ownership.SourceReplayRecord;
import com.nereusstream.delay.ownership.SourceReplaySuccessor;
import com.nereusstream.delay.ownership.TargetMigrationMaintenanceInputs;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CommandCodec;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.SourcePosition;
import com.nereusstream.delay.protocol.StableCode;
import com.nereusstream.delay.protocol.TargetMigrationCustodyGuard;
import com.nereusstream.delay.protocol.TargetMigrationObjectReference;
import com.nereusstream.delay.protocol.TargetMigrationPayloadHistory;
import com.nereusstream.delay.protocol.TargetMigrationPlan;
import com.nereusstream.delay.protocol.TargetMigrationRecordReference;
import com.nereusstream.delay.protocol.TargetMigrationSettlementRequest;
import com.nereusstream.delay.protocol.TargetQuotaMutation;
import com.nereusstream.delay.runtime.ApplyStatus;
import com.nereusstream.delay.runtime.CommandResult;
import com.nereusstream.delay.runtime.DelayShard;
import com.nereusstream.delay.runtime.MessageStatus;
import com.nereusstream.delay.runtime.TerminalGenerationRecord;
import com.nereusstream.delay.store.LegacyCheckpointImageInspectorTest.SettlementLog;
import java.util.Arrays;
import java.util.List;

/** Closed local writer for the single canceled generation. No destination producer or dispatch worker is opened. */
final class LegacyCustodySettlement {
    private final InMemoryOwnerLeaseStore leases = new InMemoryOwnerLeaseStore();
    private final OwnerLease active;
    private final byte[] storeId;
    private final byte[] db;
    private SourcePosition cause;
    private SourcePosition commit;
    private byte[] writerDomain;

    LegacyCustodySettlement(ShardStore store) {
        active = leases.transition(
                        leases.acquire(store.shardId(), "isolated-retained", System.currentTimeMillis(), 120_000)
                                .orElseThrow(),
                        ShardLifecycleState.ACTIVE_FOR_COMMANDS)
                .orElseThrow();
        store.recordOpenedOwnerEpoch(active.ownerEpoch());
        storeId = store.metadata().storeIncarnation();
        db = store.metadata().dbIdentity();
    }

    void freeze(
            ShardStore store,
            DelayShard old,
            LegacyLargeSchedule large,
            PreparedCommand cancel,
            SourcePosition source,
            SettlementLog log)
            throws Exception {
        assertEquals(active.ownerEpoch(), store.localOpenedOwnerEpoch());
        assertEquals(
                ShardLifecycleState.ACTIVE_FOR_COMMANDS,
                leases.current(store.shardId()).orElseThrow().state());
        final var draining =
                leases.transition(active, ShardLifecycleState.DRAINING).orElseThrow();
        requireNoWork(old, cancel);
        assertEquals(0, old.revokeClaimsForOwner(draining.ownerEpoch()));
        leases.transition(draining, ShardLifecycleState.FENCED).orElseThrow();
        cause = source;
        commit = large.commitPosition(old.getReservation(large.receipt().reservationId()));
        if (log != null) {
            log.closeWriter();
            log.requireUnusedTarget();
            final var trust = (SourceReplayMutation) log.fetch(0);
            assertArrayEquals(large.activation().encodeFrame(), trust.mutation().encodeFrame());
            assertEquals(large.activationSource(), trust.position());
            requireCommand(log, large.prepare(), large.receipt().appliedSourcePosition());
        }
        requireOriginal(large, cancel, source, log);
        store.flushAndSync();
        writerDomain = Bytes.concat(
                Bytes.utf8("isolated-legacy-owner-v1"),
                storeId,
                db,
                Bytes.u64beBits(active.ownerEpoch()),
                Bytes.sha256(active.leaseToken()),
                Bytes.lp32(cause.canonicalBytes()),
                Bytes.sha256(large.activation().encodeFrame()),
                large.prepare().canonicalFrameDigest(),
                large.commit().canonicalFrameDigest(),
                cancel.canonicalFrameDigest());
    }

    private static void requireNoWork(DelayShard old, PreparedCommand cancel) {
        assertEquals(0, old.claimSequence());
        assertNull(old.findClaimForMessage(cancel.delayMessageId()));
        assertTrue(old.listOpenPublishAttempts().isEmpty());
        final var actual = old.getMessage(cancel.delayMessageId()).runtimeIndex();
        assertEquals(0, actual.admissionsUsed());
        assertTrue(actual.attemptObligations().isEmpty());
    }

    private static void requireCommand(SettlementLog log, PreparedCommand command, SourcePosition source)
            throws Exception {
        final var entry = (SourceReplayRecord) log.fetch(((KafkaSourcePosition) source).offset());
        assertArrayEquals(CommandCodec.encodeFrame(command), CommandCodec.encodeFrame(entry.command()));
        assertEquals(source, entry.position());
    }

    void requireOriginal(LegacyLargeSchedule large, PreparedCommand canceled, SourcePosition cut, SettlementLog log)
            throws Exception {
        requireFenced();
        assertEquals(cause, cut);
        SourceReplaySuccessor.strictKafka().validate(large.receipt().appliedSourcePosition(), commit);
        SourceReplaySuccessor.strictKafka().validate(commit, cut);
        if (log != null) {
            requireCommand(log, large.commit(), commit);
            requireCommand(log, canceled, cut);
        }
    }

    void requireFenced() {
        final var current = leases.current(active.shardId()).orElseThrow();
        assertTrue(active.sameIdentity(current));
        assertEquals(ShardLifecycleState.FENCED, current.state());
    }

    byte[] closedDomain() {
        requireFenced();
        return Bytes.copy(writerDomain);
    }

    private static LegacyCheckpointStateInventory.RawEntry terminal(
            LegacyMigrationBundle.Sealed sealed, TargetMigrationCustodyGuard prior) {
        final var key = KeyCodec.terminalGeneration(prior.messageId(), prior.originalGeneration());
        return sealed.material().view().entries().stream()
                .filter(row -> row.family() == ColumnFamily.TERMINAL && Arrays.equals(key, row.key()))
                .findFirst()
                .orElseThrow();
    }

    private static byte[] original(
            LegacyMigrationBundle.Sealed sealed,
            LegacyMigrationBundle.Held held,
            LegacyMigrationBundle.Limits bounds,
            LegacyMigrationBundle.ImmutableObjects files,
            TargetMigrationRecordReference reference,
            LegacyCheckpointStateInventory.RawEntry row) {
        final var at = sealed.originalRow(row.ordinal());
        assertEquals(at.object(), reference.object().resource());
        assertEquals(at.ordinal(), reference.ordinal());
        final var chunks = sealed.custody().chunks();
        for (int i = 0; i < chunks.size(); i++) {
            if (chunks.get(i).object().equals(at.object())) {
                final var records = LegacyMigrationBundle.readCompanionChunk(sealed.custody(), i, held, bounds, files);
                final var raw = records.get(Math.toIntExact(at.ordinal()));
                assertEquals(1, raw[0]);
                assertArrayEquals(
                        row.canonicalBytes(),
                        TargetMigrationPayloadHistory.decodeRaw(raw).canonicalBytes());
                return raw;
            }
        }
        throw new IllegalStateException("original row outside the fixed custody inventory");
    }

    private byte[] noFuture(
            TargetMigrationPlan plan,
            TargetMigrationCustodyGuard prior,
            LegacyMigrationBundle.Sealed sealed,
            LegacyLargeSchedule large,
            PreparedCommand canceled) {
        requireFenced();
        assertArrayEquals(storeId, plan.oldStore());
        assertArrayEquals(db, plan.oldDbIdentity());
        assertEquals(plan.baseline().source(), cause);
        assertEquals(plan.custody().resource(), sealed.custody().manifest());
        assertEquals(TargetMigrationCustodyGuard.Kind.GENERATION, prior.kind());
        assertEquals(0, prior.originalGeneration());
        assertFalse(prior.settled());
        assertEquals(prior.messageId(), canceled.delayMessageId());
        assertArrayEquals(prior.planDigest(), plan.digest());
        final var raw = sealed.material().view().entries();
        assertTrue(raw.stream()
                .noneMatch(r ->
                        r.family() == ColumnFamily.INFLIGHT || r.family() == ColumnFamily.META && r.key()[0] == 4));
        final var external = sealed.material().externalRecords();
        assertTrue(external.stream().noneMatch(e -> List.of("ADMISSION", "PRODUCER", "JOURNAL", "SEQUENCE")
                .contains(e.kind())));
        assertEquals(3, external.stream().filter(e -> e.kind().equals("SOURCE")).count());
        final var originalTerminal = terminal(sealed, prior);
        final var first = dedupe(sealed, KeyCodec.dedupeCommand(canceled.commandId()));
        final var result = dedupe(sealed, KeyCodec.dedupeResult(canceled.commandId()));
        final var position = dedupe(sealed, KeyCodec.dedupePosition(cause.canonicalBytes()));
        final var canceledResult = new CommandResult(
                ApplyStatus.APPLIED, StableCode.CANCELED, 0, 2, MessageStatus.CANCELED, cause.canonicalBytes());
        assertArrayEquals(
                Bytes.concat(
                        Bytes.u32be(2),
                        Bytes.lp32(canceled.protocolTuple().canonicalBytes()),
                        canceled.commandHash(),
                        Bytes.lp32(canceledResult.encode())),
                ValueEnvelope.decode(first, 1).payload());
        assertArrayEquals(
                canceledResult.encode(), ValueEnvelope.decode(result, 2).payload());
        assertArrayEquals(
                canceled.commandId().bytes(), ValueEnvelope.decode(position, 3).payload());
        assertArrayEquals(
                new TerminalGenerationRecord(
                                prior.messageId(),
                                0,
                                MessageStatus.CANCELED,
                                StableCode.CANCELED,
                                2,
                                cause.canonicalBytes(),
                                false)
                        .encode(),
                ValueEnvelope.decodeAny(originalTerminal.value()).payload());
        return Bytes.concat(
                Bytes.utf8("isolated-canceled-generation-v1"),
                closedDomain(),
                plan.digest(),
                prior.digest(),
                prior.retainedLegacyCharge().canonicalBytes(),
                Bytes.lp32(first),
                Bytes.lp32(result),
                Bytes.lp32(position),
                Bytes.lp32(large.receipt().frame()),
                Bytes.lp32(originalTerminal.canonicalBytes()));
    }

    private static byte[] dedupe(LegacyMigrationBundle.Sealed sealed, byte[] key) {
        return sealed.material().view().entries().stream()
                .filter(r -> r.family() == ColumnFamily.DEDUPE && Arrays.equals(key, r.key()))
                .findFirst()
                .orElseThrow()
                .value();
    }

    private void requireShadow(
            ShardStore shadow,
            LegacyMigrationBundle.Sealed sealed,
            LegacyLargeSchedule large,
            PreparedCommand canceled,
            TargetMigrationCustodyGuard prior) {
        assertFalse(Thread.holdsLock(shadow));
        large.requireCanceledHistory(shadow, canceled, cause);
        requireNoWork(large.reopen(shadow), canceled);
        final var raw = terminal(sealed, prior);
        assertArrayEquals(raw.value(), shadow.get(ColumnFamily.TERMINAL, raw.key()));
        for (var key : List.of(
                KeyCodec.dedupeCommand(canceled.commandId()),
                KeyCodec.dedupeResult(canceled.commandId()),
                KeyCodec.dedupePosition(cause.canonicalBytes()))) {
            assertArrayEquals(dedupe(sealed, key), shadow.get(ColumnFamily.DEDUPE, key));
        }
    }

    record Evidence(TargetMigrationMaintenanceInputs.Settlement proof, TargetMigrationCustodyGuard prior) {
        void requireLocal(
                TargetMigrationCustodyGuard held, TargetMigrationSettlementRequest request, TargetQuotaMutation stamp) {
            assertArrayEquals(prior.canonicalBytes(), held.canonicalBytes());
            assertArrayEquals(proof.request().canonicalBytes(), request.canonicalBytes());
            assertTrue(request.originalTerminalSource().compareTo(stamp.source()) < 0);
        }
    }

    Evidence seal(
            TargetMigrationPlan plan,
            TargetMigrationCustodyGuard prior,
            LegacyMigrationBundle.Sealed sealed,
            LegacyMigrationBundle.Held held,
            LegacyMigrationBundle.Limits bounds,
            LegacyMigrationBundle.ImmutableObjects files,
            LegacyLargeSchedule large,
            PreparedCommand canceled,
            ShardStore shadow) {
        final var terminal = terminal(sealed, prior);
        final var location = sealed.originalRow(terminal.ordinal());
        final var record = new TargetMigrationRecordReference(
                new TargetMigrationObjectReference(location.object()), location.ordinal());
        final var raw = original(sealed, held, bounds, files, record, terminal);
        requireShadow(shadow, sealed, large, canceled, prior);
        final var proof = noFuture(plan, prior, sealed, large, canceled);
        assertTrue(proof.length <= bounds.maxChunkBytes());
        files.requireReserved(proof.length, 1);
        final var ref =
                new TargetMigrationObjectReference(files.put(LegacyMigrationBundle.Section.CUSTODY, 0, false, proof));
        final var request = new TargetMigrationSettlementRequest(
                plan.scope(),
                plan.migrationId(),
                plan.digest(),
                prior.messageId(),
                prior.originalGeneration(),
                prior.digest(),
                record,
                cause,
                Bytes.sha256(raw),
                ref,
                prior.kind());
        return new Evidence(new TargetMigrationMaintenanceInputs.Settlement(request, raw, proof), prior);
    }

    void authenticate(
            Evidence evidence,
            TargetMigrationPlan plan,
            LegacyMigrationBundle.Sealed sealed,
            LegacyMigrationBundle.Held held,
            LegacyMigrationBundle.Limits bounds,
            LegacyMigrationBundle.ImmutableObjects files,
            LegacyLargeSchedule large,
            PreparedCommand canceled,
            ShardStore shadow) {
        requireShadow(shadow, sealed, large, canceled, evidence.prior());
        authenticateSealed(evidence, plan, sealed, held, bounds, files, large, canceled);
    }

    void requireHeldOrigin(
            TargetMigrationCustodyGuard prior,
            TargetMigrationPlan plan,
            LegacyMigrationBundle.Sealed sealed,
            LegacyMigrationBundle.Held held,
            LegacyMigrationBundle.Limits bounds,
            LegacyMigrationBundle.ImmutableObjects files) {
        held.requireCurrent();
        final var closure = files.readExact(plan.closedWriterDomain().resource(), bounds.maxChunkBytes());
        plan.closedWriterDomain().requireContent(closure);
        assertArrayEquals(closedDomain(), closure);
        final var message = sealed.material().view().entries().stream()
                .filter(r ->
                        r.family() == ColumnFamily.ID && Arrays.equals(r.key(), KeyCodec.idMessage(prior.messageId())))
                .findFirst()
                .orElseThrow();
        original(sealed, held, bounds, files, prior.legacyRecord(), message);
        held.requireLegacyCustody(sealed.material().view(), sealed.material().externalRecords());
    }

    void authenticateSealed(
            Evidence evidence,
            TargetMigrationPlan plan,
            LegacyMigrationBundle.Sealed sealed,
            LegacyMigrationBundle.Held held,
            LegacyMigrationBundle.Limits bounds,
            LegacyMigrationBundle.ImmutableObjects files,
            LegacyLargeSchedule large,
            PreparedCommand canceled) {
        final var request = evidence.proof().request();
        final var prior = evidence.prior();
        requireHeldOrigin(prior, plan, sealed, held, bounds, files);
        final var raw = original(sealed, held, bounds, files, request.originalTerminal(), terminal(sealed, prior));
        assertArrayEquals(evidence.proof().terminalRaw(), raw);
        final var proof = files.readExact(request.noFutureProof().resource(), bounds.maxChunkBytes());
        request.noFutureProof().requireContent(proof);
        assertArrayEquals(evidence.proof().noFutureRaw(), proof);
        assertArrayEquals(noFuture(plan, prior, sealed, large, canceled), proof);
        held.requireCurrent();
    }
}
