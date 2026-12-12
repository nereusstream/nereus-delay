package com.nereusstream.delay.store;

import com.nereusstream.delay.protocol.ActiveLaneState;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.ClaimResultBody;
import com.nereusstream.delay.protocol.DelayMessageId;
import com.nereusstream.delay.protocol.DestinationLaneId;
import com.nereusstream.delay.protocol.LaneRecordEnvelope;
import com.nereusstream.delay.protocol.LaneTerminalGuard;
import com.nereusstream.delay.protocol.OrderingMode;
import com.nereusstream.delay.protocol.OwnerIdentity;
import com.nereusstream.delay.protocol.PublishAdmissionBody;
import com.nereusstream.delay.protocol.ShardId;
import com.nereusstream.delay.protocol.SourcePosition;
import com.nereusstream.delay.protocol.SourcePositionCodec;
import com.nereusstream.delay.runtime.AttemptObligationRef;
import com.nereusstream.delay.runtime.ClaimRecord;
import com.nereusstream.delay.runtime.CurrentSendWorkKind;
import com.nereusstream.delay.runtime.GenerationAggregateState;
import com.nereusstream.delay.runtime.GenerationRuntimeIndex;
import com.nereusstream.delay.runtime.LaneRecord;
import com.nereusstream.delay.runtime.MessageRecord;
import com.nereusstream.delay.runtime.MessageStatus;
import com.nereusstream.delay.runtime.PublishAttemptLedger;
import com.nereusstream.delay.runtime.RetiredMessageIdentityRecord;
import com.nereusstream.delay.runtime.TerminalGenerationRecord;
import com.nereusstream.delay.runtime.TimelineEntry;
import com.nereusstream.delay.runtime.TimelineWorkRef;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.DBOptions;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;

/** Bounded, read-only record inventory for one already-identified legacy format-1 checkpoint. */
public final class LegacyCheckpointStateInventory {
    private static final int MESSAGE_KEY_TAG = 1;
    private static final int MESSAGE_KEY_FORMAT = 1;
    private static final int MESSAGE_VALUE_TYPE = 1;
    private static final int META_FIXED_VALUE_TYPE = 1;
    private static final int META_INGRESS_FENCE_STATE = 4;
    private static final int META_EVIDENCE_CURSORS = 6;
    private static final int META_OWNER_EPOCH = 8;
    private static final int META_CLEAN_CLOSE_MARKER = 9;

    private LegacyCheckpointStateInventory() {}

    /**
     * Inventories every registered Column Family and decodes the old Message status projection.
     * This deliberately does not audit cross-record relationships, replay source bytes, or decide
     * whether the image can be converted or activated.
     */
    public static Inventory inspect(
            final Path image,
            final ShardId expectedShard,
            final CheckpointManifest manifest,
            final CheckpointManifestLimits fileLimits,
            final ReadLimits readLimits) {
        Objects.requireNonNull(readLimits, "readLimits");
        final LegacyCheckpointImageInspector.ImageProof before =
                LegacyCheckpointImageInspector.inspect(image, expectedShard, manifest, fileLimits);
        final Inventory inventory = scan(image, before, readLimits, null);
        // Re-validate the manifest-bound image after the logical read to detect concurrent changes.
        final LegacyCheckpointImageInspector.ImageProof after =
                LegacyCheckpointImageInspector.inspect(image, expectedShard, manifest, fileLimits);
        if (!samePhysicalProof(before, after)) {
            throw new IllegalArgumentException("legacy checkpoint changed during state inventory");
        }
        return inventory;
    }

    /**
     * Captures the complete finite image, including namespaces whose semantics remain under legacy custody.
     * Unlike a caller-created inventory, this view can only originate from the manifest-bound read below.
     * The caller must reserve its original operation's memory for at least {@code maxBytes} before opening it.
     */
    public static CompleteView inspectComplete(
            final Path image,
            final ShardId expectedShard,
            final CheckpointManifest manifest,
            final CheckpointManifestLimits fileLimits,
            final ReadLimits readLimits) {
        Objects.requireNonNull(readLimits, "readLimits");
        if (readLimits.maxRecords() == Integer.MAX_VALUE
                || readLimits.maxBytes() == Long.MAX_VALUE
                || readLimits.maxElapsedNanos() == Long.MAX_VALUE) {
            throw new IllegalArgumentException("complete legacy view requires finite read limits");
        }
        final var before = LegacyCheckpointImageInspector.inspect(image, expectedShard, manifest, fileLimits);
        final List<RawEntry> entries = new ArrayList<>();
        final Inventory inventory = scan(image, before, readLimits, entries);
        final var after = LegacyCheckpointImageInspector.inspect(image, expectedShard, manifest, fileLimits);
        if (!samePhysicalProof(before, after)) {
            throw new IllegalArgumentException("legacy checkpoint changed during complete state read");
        }
        return new CompleteView(manifest, inventory, entries);
    }

    private static Inventory scan(
            final Path image,
            final LegacyCheckpointImageInspector.ImageProof proof,
            final ReadLimits limits,
            final List<RawEntry> captured) {
        RocksDB.loadLibrary();
        final BoundedReadBudget budget = new BoundedReadBudget(
                limits.maxRecords(), limits.maxBytes(), limits.maxElapsedNanos(), System::nanoTime);
        final EnumMap<ColumnFamily, Long> recordsByFamily = new EnumMap<>(ColumnFamily.class);
        for (ColumnFamily family : ColumnFamily.values()) {
            recordsByFamily.put(family, 0L);
        }
        final TreeMap<String, Long> keyKinds = new TreeMap<>();
        final EnumMap<MessageStatus, Long> messageStatuses = new EnumMap<>(MessageStatus.class);
        for (MessageStatus status : MessageStatus.values()) {
            messageStatuses.put(status, 0L);
        }
        final EnumMap<MessageDisposition, Long> messageDispositions = new EnumMap<>(MessageDisposition.class);
        for (MessageDisposition disposition : MessageDisposition.values()) {
            messageDispositions.put(disposition, 0L);
        }
        long retiredMessageIdentities = 0;
        long claimSequenceHighWater = 0;
        boolean claimSequenceHighWaterReadable = true;
        long scannedRecords = 0;
        long totalBytes = 0;
        final List<Conflict> conflicts = new ArrayList<>();
        final Set<String> referencedAttemptKeys = new HashSet<>();
        final TreeMap<String, PublishAttemptLedger> attemptLedgers = new TreeMap<>();
        final TreeMap<String, CurrentMessageState> messages = new TreeMap<>();
        final TreeMap<String, LaneStateSnapshot> laneStates = new TreeMap<>();
        final TreeMap<String, TerminalSummaryEntry> terminalSummaries = new TreeMap<>();
        final List<ClaimRecordEntry> claimRecords = new ArrayList<>();
        final List<TimelineIndexEntry> timelineIndexes = new ArrayList<>();
        try (Options listOptions = new Options()) {
            final List<byte[]> familyNames = RocksDB.listColumnFamilies(listOptions, image.toString());
            LegacyCheckpointImageInspector.requireExactColumnFamilies(familyNames);
            final List<ColumnFamilyOptions> familyOptions = new ArrayList<>();
            final List<ColumnFamilyHandle> handles = new ArrayList<>();
            DBOptions dbOptions = null;
            RocksDB db = null;
            try {
                final List<ColumnFamilyDescriptor> descriptors = new ArrayList<>();
                for (byte[] name : familyNames) {
                    final ColumnFamilyOptions options = new ColumnFamilyOptions();
                    familyOptions.add(options);
                    descriptors.add(new ColumnFamilyDescriptor(name, options));
                }
                dbOptions = new DBOptions().setCreateIfMissing(false).setCreateMissingColumnFamilies(false);
                db = RocksDB.openReadOnly(dbOptions, image.toString(), descriptors, handles);
                final Map<String, ColumnFamilyHandle> byName =
                        LegacyCheckpointImageInspector.indexHandles(familyNames, handles);
                final ColumnFamilyHandle timeline = byName.get(ColumnFamily.TIMELINE.rocksName());
                final ColumnFamilyHandle inflight = byName.get(ColumnFamily.INFLIGHT.rocksName());
                for (ColumnFamily family : ColumnFamily.values()) {
                    final ColumnFamilyHandle handle = byName.get(family.rocksName());
                    try (RocksIterator iterator =
                            db.newIterator(Objects.requireNonNull(handle, "columnFamilyHandle"))) {
                        iterator.seekToFirst();
                        while (iterator.isValid()) {
                            if (!budget.beforeRead()) {
                                throw budget.incomplete();
                            }
                            final byte[] key = iterator.key();
                            final byte[] value = iterator.value();
                            if (!budget.tryCharge(key.length, value.length)) {
                                throw budget.incomplete();
                            }
                            recordsByFamily.compute(family, (ignored, count) -> Math.addExact(count, 1));
                            scannedRecords = Math.addExact(scannedRecords, 1);
                            totalBytes = Math.addExact(totalBytes, (long) key.length + value.length);
                            if (captured != null) {
                                captured.add(new RawEntry(captured.size(), family, key, value));
                            }
                            final String keyKind = keyKind(family, key);
                            keyKinds.merge(keyKind, 1L, Math::addExact);
                            boolean claimRecordKey = false;
                            boolean attemptLedgerKey = false;
                            boolean messageKey = false;
                            boolean malformedMessageKey = false;
                            boolean laneRecordKey = false;
                            boolean malformedLaneRecordKey = false;
                            boolean malformedInflightKey = false;
                            boolean terminalGenerationKey = false;
                            boolean malformedTerminalGenerationKey = false;
                            if (family == ColumnFamily.ID) {
                                try {
                                    messageKey = isMessageKey(key);
                                } catch (IllegalArgumentException malformedKey) {
                                    malformedMessageKey = true;
                                }
                            }
                            if (family == ColumnFamily.META) {
                                try {
                                    laneRecordKey = isLaneKey(key);
                                } catch (IllegalArgumentException malformedKey) {
                                    malformedLaneRecordKey = true;
                                }
                            }
                            if (family == ColumnFamily.INFLIGHT) {
                                try {
                                    claimRecordKey = isClaimRecordKey(key);
                                    if (!claimRecordKey) {
                                        attemptLedgerKey = isAttemptLedgerKey(key);
                                    }
                                } catch (IllegalArgumentException malformedKey) {
                                    malformedInflightKey = true;
                                }
                            }
                            if (family == ColumnFamily.TERMINAL) {
                                try {
                                    terminalGenerationKey = isTerminalGenerationKey(key);
                                } catch (IllegalArgumentException malformedKey) {
                                    malformedTerminalGenerationKey = true;
                                }
                            }
                            if (family == ColumnFamily.TIMELINE && hasMessageTimelineIndexTag(key)) {
                                try {
                                    final TimelineIndexIdentity identity = decodeMessageTimelineIndexIdentity(key);
                                    timelineIndexes.add(new TimelineIndexEntry(
                                            key, identity.kind(), identity.messageId(), identity.generation()));
                                } catch (IllegalArgumentException malformedKey) {
                                    conflicts.add(conflict(
                                            key,
                                            "TIMELINE",
                                            proof.appliedSourcePosition(),
                                            ConflictReason.TIMELINE_INDEX_KEY_MALFORMED));
                                }
                            }
                            if (malformedMessageKey) {
                                conflicts.add(conflict(
                                        key,
                                        "MESSAGE",
                                        proof.appliedSourcePosition(),
                                        ConflictReason.MESSAGE_KEY_MALFORMED));
                            } else if (family == ColumnFamily.ID && messageKey) {
                                final DelayMessageId messageId = messageId(key);
                                if (!messageId
                                        .routingId()
                                        .shardId()
                                        .equals(proof.metadata().shardId())) {
                                    throw new IllegalArgumentException("legacy Message key belongs to another Shard");
                                }
                                final byte[] payload = ValueEnvelope.decode(value, MESSAGE_VALUE_TYPE)
                                        .payload();
                                if (RetiredMessageIdentityRecord.isEncoded(payload)) {
                                    final RetiredMessageIdentityRecord retired =
                                            RetiredMessageIdentityRecord.decode(payload);
                                    if (!messageId.equals(retired.messageId())) {
                                        throw new IllegalArgumentException(
                                                "legacy retired Message value identity differs from its key");
                                    }
                                    final SourcePosition retirementPosition =
                                            SourcePositionCodec.decode(retired.appliedSourcePosition());
                                    if (!retirementPosition.sameSourceIdentity(proof.appliedSourcePosition())
                                            || retirementPosition.compareTo(proof.appliedSourcePosition()) > 0) {
                                        conflicts.add(conflict(
                                                key,
                                                "MESSAGE",
                                                retirementPosition,
                                                ConflictReason.RETIRED_IDENTITY_SOURCE_AFTER_CHECKPOINT));
                                    }
                                    if (Long.compareUnsigned(
                                                    retired.retirementMutationSequence(), proof.mutationSequence())
                                            > 0) {
                                        conflicts.add(conflict(
                                                key,
                                                "MESSAGE",
                                                retirementPosition,
                                                ConflictReason.RETIRED_IDENTITY_SEQUENCE_AFTER_CHECKPOINT));
                                    }
                                    retiredMessageIdentities = Math.addExact(retiredMessageIdentities, 1);
                                } else {
                                    final MessageRecord message = MessageRecord.decode(payload);
                                    final SourcePosition schedulePosition =
                                            SourcePositionCodec.decode(message.scheduleSourcePosition());
                                    if (!schedulePosition
                                            .shardId()
                                            .equals(proof.metadata().shardId())) {
                                        throw new IllegalArgumentException(
                                                "legacy Message source position belongs to another Shard");
                                    }
                                    final byte[] oldMessageKey = KeyCodec.idMessage(messageId);
                                    if (!schedulePosition.sameSourceIdentity(proof.appliedSourcePosition())
                                            || schedulePosition.compareTo(proof.appliedSourcePosition()) > 0
                                            || (schedulePosition.compareTo(proof.appliedSourcePosition()) == 0
                                                    && !Arrays.equals(
                                                            schedulePosition.canonicalBytes(),
                                                            proof.appliedSourcePosition()
                                                                    .canonicalBytes()))) {
                                        conflicts.add(conflict(
                                                oldMessageKey,
                                                schedulePosition,
                                                ConflictReason.MESSAGE_SCHEDULE_SOURCE_OUTSIDE_CHECKPOINT));
                                    }
                                    final TimelineWorkRef timelineWork =
                                            message.runtimeIndex().timeline();
                                    final byte[] currentTimelineKey =
                                            message.status() == MessageStatus.SCHEDULED && timelineWork != null
                                                    ? timelineWork.encodedTimelineKey()
                                                    : null;
                                    final byte[] currentExpiryKey = message.status() == MessageStatus.SCHEDULED
                                            ? KeyCodec.timelineExpiry(
                                                    message.expireAtEpochMs(),
                                                    message.laneId(),
                                                    messageId,
                                                    message.generation())
                                            : null;
                                    messages.put(
                                            Bytes.hex(messageId.bytes()),
                                            new CurrentMessageState(
                                                    messageId,
                                                    oldMessageKey,
                                                    message.generation(),
                                                    message.stateVersion(),
                                                    message.expireAtEpochMs(),
                                                    message.status(),
                                                    message.laneId(),
                                                    message.deliverAtEpochMs(),
                                                    message.retryEligibilityAtEpochMs(),
                                                    message.orderingMode(),
                                                    message.runtimeIndex().currentWorkKind(),
                                                    message.runtimeIndex().claimId(),
                                                    message.runtimeIndex().admissionsUsed(),
                                                    message.runtimeIndex().uncertainRetryAdmissionsUsed(),
                                                    message.runtimeIndex().attemptObligations(),
                                                    message.runtimeIndex().possibleDestinationDuplicate(),
                                                    schedulePosition,
                                                    currentTimelineKey,
                                                    currentExpiryKey));
                                    messageStatuses.compute(
                                            message.status(), (ignored, count) -> Math.addExact(count, 1));
                                    final MessageDisposition disposition = dispositionFor(message);
                                    messageDispositions.compute(
                                            disposition, (ignored, count) -> Math.addExact(count, 1));
                                    auditAttemptObligations(
                                            db,
                                            inflight,
                                            messageId,
                                            message.generation(),
                                            schedulePosition,
                                            message.runtimeIndex().attemptObligations(),
                                            oldMessageKey,
                                            "MESSAGE",
                                            budget,
                                            conflicts,
                                            referencedAttemptKeys);
                                    final ConflictReason blocker = blockerFor(message);
                                    if (blocker != null) {
                                        conflicts.add(conflict(oldMessageKey, schedulePosition, blocker));
                                    }
                                    if (message.status() == MessageStatus.SCHEDULED) {
                                        auditScheduledIndexes(
                                                db, timeline, messageId, message, schedulePosition, budget, conflicts);
                                    }
                                }
                            }
                            if (family == ColumnFamily.META
                                    && Arrays.equals(key, KeyCodec.metaFixed(ShardStore.META_CLAIM_SEQUENCE))) {
                                try {
                                    final byte[] sequence =
                                            ValueEnvelope.decode(value, 1).payload();
                                    if (sequence.length != Long.BYTES) {
                                        throw new IllegalArgumentException("invalid persisted Claim sequence");
                                    }
                                    claimSequenceHighWater =
                                            java.nio.ByteBuffer.wrap(sequence).getLong();
                                } catch (IllegalArgumentException malformedSequence) {
                                    claimSequenceHighWaterReadable = false;
                                    conflicts.add(conflict(
                                            key,
                                            "CLAIM_SEQUENCE",
                                            proof.appliedSourcePosition(),
                                            ConflictReason.CLAIM_SEQUENCE_METADATA_MALFORMED));
                                }
                            }
                            if (malformedLaneRecordKey) {
                                conflicts.add(conflict(
                                        key, "LANE", proof.appliedSourcePosition(), ConflictReason.LANE_KEY_MALFORMED));
                            } else if (family == ColumnFamily.META && laneRecordKey) {
                                final DestinationLaneId keyLaneId = laneId(key);
                                LaneStateSnapshot lane = null;
                                try {
                                    final byte[] payload =
                                            ValueEnvelope.decode(value, 2).payload();
                                    lane = decodeLaneState(payload);
                                } catch (IllegalArgumentException malformedRecord) {
                                    conflicts.add(conflict(
                                            key,
                                            "LANE",
                                            proof.appliedSourcePosition(),
                                            ConflictReason.LANE_RECORD_MALFORMED));
                                }
                                if (lane != null) {
                                    if (!keyLaneId.equals(lane.laneId())) {
                                        conflicts.add(conflict(
                                                key,
                                                "LANE",
                                                proof.appliedSourcePosition(),
                                                ConflictReason.LANE_RECORD_KEY_VALUE_MISMATCH));
                                    } else if (laneStates.put(Bytes.hex(keyLaneId.bytes()), lane) != null) {
                                        throw new IllegalArgumentException("duplicate legacy Lane identity");
                                    }
                                }
                            }
                            if (malformedTerminalGenerationKey) {
                                conflicts.add(conflict(
                                        key,
                                        "TERMINAL",
                                        proof.appliedSourcePosition(),
                                        ConflictReason.TERMINAL_GENERATION_KEY_MALFORMED));
                            }
                            if (terminalGenerationKey) {
                                final DelayMessageId terminalMessageId = terminalMessageId(key);
                                if (!terminalMessageId
                                        .routingId()
                                        .shardId()
                                        .equals(proof.metadata().shardId())) {
                                    throw new IllegalArgumentException(
                                            "legacy terminal summary belongs to another Shard");
                                }
                                final byte[] payload =
                                        ValueEnvelope.decode(value, 1).payload();
                                final TerminalGenerationRecord terminal = TerminalGenerationRecord.decode(payload);
                                if (!terminal.messageId().equals(terminalMessageId)
                                        || !Arrays.equals(
                                                key,
                                                KeyCodec.terminalGeneration(
                                                        terminal.messageId(), terminal.generation()))) {
                                    throw new IllegalArgumentException(
                                            "legacy terminal summary identity differs from its key");
                                }
                                final SourcePosition terminalPosition =
                                        SourcePositionCodec.decode(terminal.appliedSourcePosition());
                                if (!terminalPosition.sameSourceIdentity(proof.appliedSourcePosition())
                                        || terminalPosition.compareTo(proof.appliedSourcePosition()) > 0) {
                                    conflicts.add(conflict(
                                            key,
                                            "TERMINAL",
                                            terminalPosition,
                                            ConflictReason.TERMINAL_SOURCE_AFTER_CHECKPOINT));
                                }
                                if (terminalSummaries.put(
                                                terminalIdentityKey(terminal.messageId(), terminal.generation()),
                                                new TerminalSummaryEntry(key, terminal))
                                        != null) {
                                    throw new IllegalArgumentException("duplicate legacy terminal generation key");
                                }
                                auditAttemptObligations(
                                        db,
                                        inflight,
                                        terminal.messageId(),
                                        terminal.generation(),
                                        terminalPosition,
                                        terminal.openObligations(),
                                        key,
                                        "TERMINAL",
                                        budget,
                                        conflicts,
                                        referencedAttemptKeys);
                            }
                            if (claimRecordKey) {
                                ClaimRecord claim = null;
                                try {
                                    final byte[] payload = ValueEnvelope.decode(value, ClaimRecord.VALUE_TYPE)
                                            .payload();
                                    claim = ClaimRecord.decode(payload);
                                } catch (IllegalArgumentException malformedRecord) {
                                    conflicts.add(conflict(
                                            key,
                                            "CLAIM",
                                            proof.appliedSourcePosition(),
                                            ConflictReason.CLAIM_RECORD_MALFORMED));
                                }
                                if (claim != null) {
                                    if (!claim.delayMessageId()
                                            .routingId()
                                            .shardId()
                                            .equals(proof.metadata().shardId())) {
                                        throw new IllegalArgumentException("legacy Claim belongs to another Shard");
                                    }
                                    claimRecords.add(
                                            new ClaimRecordEntry(key, claim, Arrays.equals(key, claim.encodedKey())));
                                }
                            }
                            if (attemptLedgerKey) {
                                PublishAttemptLedger ledger = null;
                                SourcePosition attemptPosition = null;
                                try {
                                    final byte[] payload = ValueEnvelope.decode(value, PublishAttemptLedger.VALUE_TYPE)
                                            .payload();
                                    ledger = PublishAttemptLedger.decode(payload);
                                    attemptPosition = SourcePositionCodec.decode(ledger.sourcePosition());
                                } catch (IllegalArgumentException malformedRecord) {
                                    conflicts.add(conflict(
                                            key,
                                            "ATTEMPT",
                                            proof.appliedSourcePosition(),
                                            ConflictReason.ATTEMPT_LEDGER_MALFORMED));
                                }
                                if (ledger != null && attemptPosition != null) {
                                    if (!ledger.delayMessageId()
                                                    .routingId()
                                                    .shardId()
                                                    .equals(proof.metadata().shardId())
                                            || !attemptPosition
                                                    .shardId()
                                                    .equals(proof.metadata().shardId())) {
                                        throw new IllegalArgumentException(
                                                "legacy publish attempt belongs to another Shard");
                                    }
                                    if (!attemptPosition.sameSourceIdentity(proof.appliedSourcePosition())
                                            || attemptPosition.compareTo(proof.appliedSourcePosition()) > 0) {
                                        conflicts.add(conflict(
                                                key,
                                                "ATTEMPT",
                                                attemptPosition,
                                                ConflictReason.ATTEMPT_SOURCE_AFTER_CHECKPOINT));
                                    }
                                    if (!Arrays.equals(key, ledger.encodedKey())) {
                                        conflicts.add(conflict(
                                                key,
                                                "ATTEMPT",
                                                attemptPosition,
                                                ConflictReason.ATTEMPT_LEDGER_KEY_VALUE_MISMATCH));
                                    } else if (attemptLedgers.put(Bytes.hex(key), ledger) != null) {
                                        throw new IllegalArgumentException("duplicate legacy publish attempt key");
                                    }
                                }
                            }
                            if (malformedInflightKey) {
                                conflicts.add(conflict(
                                        key,
                                        "INFLIGHT",
                                        proof.appliedSourcePosition(),
                                        ConflictReason.INFLIGHT_KEY_KIND_MALFORMED));
                            } else if (family == ColumnFamily.INFLIGHT && !claimRecordKey && !attemptLedgerKey) {
                                conflicts.add(conflict(
                                        key,
                                        "INFLIGHT",
                                        proof.appliedSourcePosition(),
                                        ConflictReason.INFLIGHT_KEY_KIND_UNRECOGNIZED));
                            }
                            final LegacyNamespaceBlocker namespaceBlocker = uninspectedNamespace(family, key, value);
                            if (namespaceBlocker != null) {
                                conflicts.add(conflict(
                                        key,
                                        namespaceBlocker.recordKind(),
                                        proof.appliedSourcePosition(),
                                        namespaceBlocker.reason()));
                            }
                            iterator.next();
                        }
                        iterator.status();
                    }
                }
                final var claimedExpiries = auditClaimRecords(
                        db,
                        timeline,
                        budget,
                        messages,
                        laneStates,
                        claimRecords,
                        proof.metadata().storeIncarnation(),
                        claimSequenceHighWater,
                        claimSequenceHighWaterReadable,
                        proof.appliedSourcePosition(),
                        conflicts);
                auditTimelineIndexes(
                        timelineIndexes, messages, claimedExpiries, proof.appliedSourcePosition(), budget, conflicts);
                auditTerminalSummaries(messages, terminalSummaries, conflicts);
                if (!budget.beforeTimedWork()) {
                    throw budget.incomplete();
                }
            } catch (RocksDBException failure) {
                throw new IllegalArgumentException("cannot inventory legacy checkpoint records read-only", failure);
            } finally {
                if (db != null) {
                    db.close();
                }
                for (ColumnFamilyHandle handle : handles) {
                    handle.close();
                }
                for (ColumnFamilyOptions options : familyOptions) {
                    options.close();
                }
                if (dbOptions != null) {
                    dbOptions.close();
                }
            }
        } catch (RocksDBException failure) {
            throw new IllegalArgumentException("cannot enumerate legacy checkpoint column families", failure);
        }
        for (Map.Entry<String, PublishAttemptLedger> attemptEntry : attemptLedgers.entrySet()) {
            if (!budget.beforeTimedWork()) {
                throw budget.incomplete();
            }
            auditAttemptAdmission(attemptEntry.getValue(), conflicts);
            if (!referencedAttemptKeys.contains(attemptEntry.getKey())) {
                final PublishAttemptLedger ledger = attemptEntry.getValue();
                conflicts.add(conflict(
                        ledger.encodedKey(),
                        "ATTEMPT",
                        SourcePositionCodec.decode(ledger.sourcePosition()),
                        ConflictReason.ATTEMPT_LEDGER_UNREFERENCED));
            }
        }
        return new Inventory(
                proof,
                recordsByFamily,
                keyKinds,
                messageStatuses,
                messageDispositions,
                retiredMessageIdentities,
                scannedRecords,
                totalBytes,
                budget.chargedBytes(),
                conflicts);
    }

    private static void auditAttemptAdmission(final PublishAttemptLedger ledger, final List<Conflict> conflicts) {
        final byte[] admissionBytes = ledger.admissionBytes();
        // Older embedded ledgers may retain opaque tokens. Only bytes with the canonical current
        // PUBLISH_ADMISSION protobuf marker are interpreted; other bytes remain untouched.
        if (admissionBytes.length == 0 || Byte.toUnsignedInt(admissionBytes[0]) != 0x0a) {
            return;
        }
        final SourcePosition sourcePosition = SourcePositionCodec.decode(ledger.sourcePosition());
        final PublishAdmissionBody admission;
        try {
            admission = PublishAdmissionBody.decode(admissionBytes);
        } catch (IllegalArgumentException malformed) {
            conflicts.add(conflict(
                    ledger.encodedKey(), "ATTEMPT", sourcePosition, ConflictReason.ATTEMPT_ADMISSION_MALFORMED));
            return;
        }
        final OwnerIdentity owner = OwnerIdentity.decode(admission.ownerIdentity());
        if (!ledger.delayMessageId().equals(new DelayMessageId(admission.messageId()))
                || ledger.generation() != admission.generation()
                || !Arrays.equals(ledger.publishAttemptId(), admission.publishAttemptId())
                || !Arrays.equals(ledger.claimId(), admission.claimId())
                || ledger.ownerEpoch() != owner.ownerEpoch()
                || !Arrays.equals(ledger.laneId().bytes(), admission.laneId())
                || !Arrays.equals(ledger.laneIncarnation(), admission.laneIncarnation())
                || !Arrays.equals(ledger.ownerIdentity(), admission.ownerIdentity())
                || !Arrays.equals(ledger.storeIncarnation(), admission.storeIncarnation())
                || !Arrays.equals(ledger.preparedPublishHash(), admission.preparedPublishHash())
                || ledger.attemptNo() != admission.descriptor().attemptNo()) {
            conflicts.add(conflict(
                    ledger.encodedKey(), "ATTEMPT", sourcePosition, ConflictReason.ATTEMPT_ADMISSION_LEDGER_MISMATCH));
        }
    }

    private static void auditScheduledIndexes(
            final RocksDB db,
            final ColumnFamilyHandle timeline,
            final DelayMessageId messageId,
            final MessageRecord message,
            final SourcePosition schedulePosition,
            final BoundedReadBudget budget,
            final List<Conflict> conflicts)
            throws RocksDBException {
        final TimelineWorkRef work = message.runtimeIndex().timeline();
        final byte[] messageKey = KeyCodec.idMessage(messageId);
        if (work == null) {
            conflicts.add(conflict(messageKey, schedulePosition, ConflictReason.SCHEDULED_WORK_REFERENCE_MISSING));
            return;
        }
        final boolean ordered = message.orderingMode() == OrderingMode.DELIVERY_TIME_FIFO;
        if (work.orderedHeadBlocking() != ordered
                || work.retryEligibilityAtEpochMs() != message.retryEligibilityAtEpochMs()
                || work.actionAtEpochMs() > message.deliverAtEpochMs()) {
            conflicts.add(conflict(messageKey, schedulePosition, ConflictReason.SCHEDULED_WORK_FIELDS_DISAGREE));
            return;
        }
        final long eligibleAt = ordered
                ? message.deliverAtEpochMs()
                : Math.max(work.actionAtEpochMs(), work.retryEligibilityAtEpochMs());
        final byte[] expectedTimelineKey = ordered
                ? KeyCodec.timelineOrdered(
                        message.laneId(),
                        eligibleAt,
                        schedulePosition.sourceOrderToken(),
                        messageId,
                        message.generation())
                : KeyCodec.timelineDue(
                        message.laneId(),
                        eligibleAt,
                        schedulePosition.sourceOrderToken(),
                        messageId,
                        message.generation());
        if (!Arrays.equals(expectedTimelineKey, work.encodedTimelineKey())) {
            conflicts.add(
                    conflict(messageKey, schedulePosition, ConflictReason.SCHEDULED_WORK_KEY_DISAGREES_WITH_MESSAGE));
            return;
        }
        final byte[] timelineValue = readPoint(db, timeline, expectedTimelineKey, budget);
        if (timelineValue == null) {
            conflicts.add(conflict(messageKey, schedulePosition, ConflictReason.DUE_INDEX_MISSING));
        } else if (!matchesTimelineValue(timelineValue, messageId, message, work)) {
            conflicts.add(conflict(messageKey, schedulePosition, ConflictReason.DUE_INDEX_VALUE_MISMATCH));
        }
        final byte[] expiryKey =
                KeyCodec.timelineExpiry(message.expireAtEpochMs(), message.laneId(), messageId, message.generation());
        final byte[] expiryValue = readPoint(db, timeline, expiryKey, budget);
        if (expiryValue == null) {
            conflicts.add(conflict(messageKey, schedulePosition, ConflictReason.EXPIRY_INDEX_MISSING));
        } else if (!matchesTimelineValue(expiryValue, messageId, message, work)) {
            conflicts.add(conflict(messageKey, schedulePosition, ConflictReason.EXPIRY_INDEX_VALUE_MISMATCH));
        }
    }

    private static byte[] readPoint(
            final RocksDB db, final ColumnFamilyHandle family, final byte[] key, final BoundedReadBudget budget)
            throws RocksDBException {
        if (!budget.beforeRead()) {
            throw budget.incomplete();
        }
        final byte[] value = db.get(family, key);
        if (!budget.tryCharge(key.length, value == null ? 0 : value.length)) {
            throw budget.incomplete();
        }
        return value;
    }

    private static void auditAttemptObligations(
            final RocksDB db,
            final ColumnFamilyHandle inflight,
            final DelayMessageId messageId,
            final int generation,
            final SourcePosition sourcePosition,
            final List<AttemptObligationRef> obligations,
            final byte[] conflictKey,
            final String recordKind,
            final BoundedReadBudget budget,
            final List<Conflict> conflicts,
            final Set<String> referencedAttemptKeys)
            throws RocksDBException {
        for (AttemptObligationRef obligation : obligations) {
            final byte[] encodedKey = obligation.encodedInflightKey();
            referencedAttemptKeys.add(Bytes.hex(encodedKey));
            final byte[] encodedLedger = readPoint(db, inflight, encodedKey, budget);
            if (encodedLedger == null) {
                conflicts.add(
                        conflict(conflictKey, recordKind, sourcePosition, ConflictReason.ATTEMPT_OBLIGATION_MISSING));
            } else if (!matchesAttemptObligation(encodedLedger, messageId, generation, obligation)) {
                conflicts.add(conflict(
                        conflictKey, recordKind, sourcePosition, ConflictReason.ATTEMPT_OBLIGATION_VALUE_MISMATCH));
            }
        }
    }

    private static Map<String, byte[]> auditClaimRecords(
            final RocksDB db,
            final ColumnFamilyHandle timeline,
            final BoundedReadBudget budget,
            final Map<String, CurrentMessageState> messages,
            final Map<String, LaneStateSnapshot> laneStates,
            final List<ClaimRecordEntry> claimRecords,
            final byte[] storeIncarnation,
            final long claimSequenceHighWater,
            final boolean claimSequenceHighWaterReadable,
            final SourcePosition appliedSourcePosition,
            final List<Conflict> conflicts)
            throws RocksDBException {
        final Map<String, byte[]> claimedExpiries = new TreeMap<>();
        final TreeMap<String, List<ClaimRecordEntry>> claimsByMessage = new TreeMap<>();
        for (ClaimRecordEntry entry : claimRecords) {
            final ClaimRecord claim = entry.claim();
            final String messageId = Bytes.hex(claim.delayMessageId().bytes());
            claimsByMessage
                    .computeIfAbsent(messageId, ignored -> new ArrayList<>())
                    .add(entry);
            final CurrentMessageState message = messages.get(messageId);
            final LaneStateSnapshot lane =
                    laneStates.get(Bytes.hex(claim.laneId().bytes()));
            final SourcePosition sourcePosition = message == null ? appliedSourcePosition : message.sourcePosition();
            if (!entry.keyMatches()) {
                conflicts.add(
                        conflict(entry.key(), "CLAIM", sourcePosition, ConflictReason.CLAIM_RECORD_KEY_VALUE_MISMATCH));
            }
            if (!Arrays.equals(claim.storeIncarnation(), storeIncarnation)) {
                conflicts.add(conflict(
                        entry.key(), "CLAIM", sourcePosition, ConflictReason.CLAIM_RECORD_STORE_INCARNATION_MISMATCH));
            }
            if (!matchesClaimIdDerivation(claim)) {
                conflicts.add(
                        conflict(entry.key(), "CLAIM", sourcePosition, ConflictReason.CLAIM_ID_DERIVATION_MISMATCH));
            }
            if (claimSequenceHighWaterReadable
                    && Long.compareUnsigned(claim.claimSequence(), claimSequenceHighWater) > 0) {
                conflicts.add(conflict(
                        entry.key(),
                        "CLAIM",
                        sourcePosition,
                        ConflictReason.CLAIM_SEQUENCE_AFTER_CHECKPOINT_HIGH_WATER));
            }
            if (!matchesClaimLane(claim, lane)) {
                final ConflictReason reason = matchesClaimLaneIdentity(claim, lane)
                        ? ConflictReason.CLAIM_LANE_RUNTIME_VERSION_AFTER_CURRENT
                        : ConflictReason.CLAIM_LANE_STATE_MISMATCH;
                conflicts.add(conflict(entry.key(), "CLAIM", sourcePosition, reason));
            }
            if (message != null
                    && message.generation() == claim.generation()
                    && message.status() == MessageStatus.CLAIMED
                    && Arrays.equals(message.claimId(), claim.claimId())
                    && !claimDeadlineWithinMessageExpiry(message, claim)) {
                conflicts.add(conflict(
                        entry.key(), "CLAIM", sourcePosition, ConflictReason.CLAIM_DEADLINE_AFTER_MESSAGE_EXPIRY));
            }
            if (message != null && !matchesClaimSourceTimeline(message, claim)) {
                conflicts.add(
                        conflict(entry.key(), "CLAIM", sourcePosition, ConflictReason.CLAIM_SOURCE_TIMELINE_MISMATCH));
            }
            if (message == null || !representsCurrentClaim(message, claim, lane) || !entry.keyMatches()) {
                conflicts.add(conflict(
                        entry.key(), "CLAIM", sourcePosition, ConflictReason.CLAIM_NOT_REPRESENTED_BY_CURRENT_MESSAGE));
            }
        }
        for (Map.Entry<String, CurrentMessageState> messageEntry : messages.entrySet()) {
            final CurrentMessageState message = messageEntry.getValue();
            if (message.status() != MessageStatus.CLAIMED && message.workKind() != CurrentSendWorkKind.CLAIMED) {
                continue;
            }
            final List<ClaimRecordEntry> claims = claimsByMessage.getOrDefault(messageEntry.getKey(), List.of());
            if (claims.size() > 1) {
                conflicts.add(
                        conflict(message.key(), message.sourcePosition(), ConflictReason.CLAIM_MULTIPLE_FOR_MESSAGE));
            }
            final boolean represented = claims.stream()
                    .anyMatch(entry -> entry.keyMatches()
                            && representsCurrentClaim(
                                    message,
                                    entry.claim(),
                                    laneStates.get(
                                            Bytes.hex(entry.claim().laneId().bytes()))));
            if (!represented) {
                conflicts.add(conflict(message.key(), message.sourcePosition(), ConflictReason.CLAIM_RECORD_MISSING));
            } else if (claims.size() == 1 && claimSequenceHighWaterReadable) {
                final ClaimRecord claim = claims.getFirst().claim();
                final byte[] source = claim.sourceTimelineWork();
                // A v1 Claim has no retained work and cannot justify accepting another index.
                if (source.length == 0
                        || !Arrays.equals(storeIncarnation, claim.storeIncarnation())
                        || Long.compareUnsigned(claim.claimSequence(), claimSequenceHighWater) > 0) {
                    continue;
                }
                // Claim removes the send index, but leaves EXPIRY at the exact pre-Claim work revision.
                final byte[] key = KeyCodec.timelineExpiry(
                        message.expireAtEpochMs(), message.laneId(), message.messageId(), message.generation());
                claimedExpiries.put(messageEntry.getKey(), key);
                final byte[] expiry = readPoint(db, timeline, key, budget);
                if (expiry == null) {
                    conflicts.add(
                            conflict(message.key(), message.sourcePosition(), ConflictReason.EXPIRY_INDEX_MISSING));
                } else if (!Arrays.equals(expiry, ValueEnvelope.encode(1, source))) {
                    conflicts.add(conflict(
                            message.key(), message.sourcePosition(), ConflictReason.EXPIRY_INDEX_VALUE_MISMATCH));
                }
            }
        }
        return claimedExpiries;
    }

    private static boolean representsCurrentClaim(
            final CurrentMessageState message, final ClaimRecord claim, final LaneStateSnapshot lane) {
        final ClaimResultBody.ClaimPrecondition precondition =
                ClaimResultBody.decodePrecondition(claim.preconditionBytes());
        return message.status() == MessageStatus.CLAIMED
                && message.workKind() == CurrentSendWorkKind.CLAIMED
                && message.generation() == claim.generation()
                && message.laneId().equals(claim.laneId())
                && matchesClaimIdDerivation(claim)
                && matchesClaimLane(claim, lane)
                && Arrays.equals(message.claimId(), claim.claimId())
                && message.stateVersion() == claim.runtimeRevision()
                && precondition.stateVersion() != Long.MAX_VALUE
                && precondition.stateVersion() + 1 == message.stateVersion()
                && precondition.claimDeadline() <= message.expireAtEpochMs()
                && precondition.expectedAdmissionsUsed() == message.admissionsUsed()
                && precondition.expectedUncertainRetryAdmissionsUsed() == message.uncertainRetryAdmissionsUsed()
                && Bytes.constantTimeEquals(
                        precondition.expectedObligationSetDigest(),
                        GenerationRuntimeIndex.obligationSetDigest(message.attemptObligations()))
                && matchesClaimSourceTimeline(message, claim);
    }

    private static boolean matchesClaimIdDerivation(final ClaimRecord claim) {
        final byte[] expectedClaimId = Bytes.sha256(
                Bytes.utf8("nereus-delay-claim-id\0"),
                claim.storeIncarnation(),
                Bytes.u64beBits(claim.ownerEpoch()),
                Bytes.u64beBits(claim.claimSequence()),
                claim.delayMessageId().bytes(),
                Bytes.u32beBits(claim.generation()),
                Bytes.u64be(claim.runtimeLaneVersion()));
        return Bytes.constantTimeEquals(expectedClaimId, claim.claimId());
    }

    private static boolean claimDeadlineWithinMessageExpiry(
            final CurrentMessageState message, final ClaimRecord claim) {
        return ClaimResultBody.decodePrecondition(claim.preconditionBytes()).claimDeadline()
                <= message.expireAtEpochMs();
    }

    private static boolean matchesClaimSourceTimeline(final CurrentMessageState message, final ClaimRecord claim) {
        final byte[] encodedSourceWork = claim.sourceTimelineWork();
        if (encodedSourceWork.length == 0) {
            // Claim v1 did not retain the original typed work projection; leave it for
            // source-cut reconciliation instead of reconstructing authority from Message.
            return true;
        }
        final TimelineWorkRef sourceWork = TimelineWorkRef.decode(encodedSourceWork);
        final ClaimResultBody.ClaimPrecondition precondition =
                ClaimResultBody.decodePrecondition(claim.preconditionBytes());
        if (sourceWork.runtimeRevision() != precondition.stateVersion()
                || sourceWork.retryEligibilityAtEpochMs() != message.retryEligibilityAtEpochMs()
                || sourceWork.orderedHeadBlocking() != (message.orderingMode() == OrderingMode.DELIVERY_TIME_FIFO)
                || sourceWork.actionAtEpochMs() > message.deliverAtEpochMs()
                || precondition.expectedAdmissionsUsed() == Integer.MAX_VALUE
                || sourceWork.candidateAttemptNo() != precondition.expectedAdmissionsUsed() + 1) {
            return false;
        }
        final boolean ordered = message.orderingMode() == OrderingMode.DELIVERY_TIME_FIFO;
        final long eligibleAt = ordered
                ? message.deliverAtEpochMs()
                : Math.max(sourceWork.actionAtEpochMs(), sourceWork.retryEligibilityAtEpochMs());
        final byte[] expectedTimelineKey = ordered
                ? KeyCodec.timelineOrdered(
                        message.laneId(),
                        eligibleAt,
                        message.sourcePosition().sourceOrderToken(),
                        message.messageId(),
                        message.generation())
                : KeyCodec.timelineDue(
                        message.laneId(),
                        eligibleAt,
                        message.sourcePosition().sourceOrderToken(),
                        message.messageId(),
                        message.generation());
        return Arrays.equals(expectedTimelineKey, claim.timelineKey())
                && Arrays.equals(expectedTimelineKey, sourceWork.encodedTimelineKey());
    }

    private static boolean matchesClaimLane(final ClaimRecord claim, final LaneStateSnapshot lane) {
        return matchesClaimLaneIdentity(claim, lane) && claim.runtimeLaneVersion() <= lane.laneVersion();
    }

    private static boolean matchesClaimLaneIdentity(final ClaimRecord claim, final LaneStateSnapshot lane) {
        return lane != null
                && lane.active()
                && lane.laneId().equals(claim.laneId())
                && Arrays.equals(lane.laneIncarnation(), claim.laneIncarnation())
                && lane.laneControlVersion() == claim.laneControlVersion();
    }

    private static LaneStateSnapshot decodeLaneState(final byte[] encoded) {
        final LaneRecordEnvelope envelope = LaneRecordEnvelope.decode(encoded);
        if (!envelope.isActive()) {
            final LaneTerminalGuard guard = envelope.terminalGuard();
            return new LaneStateSnapshot(guard.laneId(), guard.laneIncarnation(), guard.laneControlVersion(), 0, false);
        }
        final ActiveLaneState typed = envelope.typedActiveState().orElse(null);
        if (typed != null) {
            return new LaneStateSnapshot(
                    typed.laneId(), typed.laneIncarnation(), typed.laneControlVersion(), typed.laneVersion(), true);
        }
        final LaneRecord adapter = LaneRecord.decode(envelope.activeStateBytes());
        return new LaneStateSnapshot(
                adapter.laneId(), adapter.laneIncarnation(), adapter.laneControlVersion(), adapter.laneVersion(), true);
    }

    private static void auditTerminalSummaries(
            final Map<String, CurrentMessageState> messages,
            final Map<String, TerminalSummaryEntry> terminalSummaries,
            final List<Conflict> conflicts) {
        for (TerminalSummaryEntry entry : terminalSummaries.values()) {
            final TerminalGenerationRecord summary = entry.summary();
            final CurrentMessageState message =
                    messages.get(Bytes.hex(summary.messageId().bytes()));
            if (message != null
                    && message.generation() == summary.generation()
                    && (message.status() != summary.status()
                            || !message.attemptObligations().equals(summary.openObligations())
                            || message.possibleDestinationDuplicate() != summary.possibleDestinationDuplicate())) {
                conflicts.add(conflict(
                        entry.key(),
                        "TERMINAL",
                        message.sourcePosition(),
                        ConflictReason.TERMINAL_SUMMARY_VALUE_MISMATCH));
            }
        }
        for (CurrentMessageState message : messages.values()) {
            if (isTerminalStatus(message.status())
                    && !terminalSummaries.containsKey(terminalIdentityKey(message.messageId(), message.generation()))) {
                conflicts.add(
                        conflict(message.key(), message.sourcePosition(), ConflictReason.TERMINAL_SUMMARY_MISSING));
            }
        }
    }

    private static void auditTimelineIndexes(
            final List<TimelineIndexEntry> timelineIndexes,
            final Map<String, CurrentMessageState> messages,
            final Map<String, byte[]> claimedExpiries,
            final SourcePosition appliedSourcePosition,
            final BoundedReadBudget budget,
            final List<Conflict> conflicts) {
        for (TimelineIndexEntry index : timelineIndexes) {
            if (!budget.beforeTimedWork()) {
                throw budget.incomplete();
            }
            final String id = Bytes.hex(index.messageId().bytes());
            if (index.kind() == 4 && Arrays.equals(claimedExpiries.get(id), index.key())) {
                continue;
            }
            final CurrentMessageState message = messages.get(id);
            final SourcePosition sourcePosition = message == null ? appliedSourcePosition : message.sourcePosition();
            if (message == null
                    || message.status() != MessageStatus.SCHEDULED
                    || message.generation() != index.generation()) {
                conflicts.add(conflict(
                        index.key(), "TIMELINE", sourcePosition, ConflictReason.TIMELINE_INDEX_ORPHANED_OR_STALE));
                continue;
            }
            final byte[] expectedKey = index.kind() == 4 ? message.expiryKey() : message.timelineKey();
            if (expectedKey != null && !Arrays.equals(expectedKey, index.key())) {
                conflicts.add(conflict(
                        index.key(), "TIMELINE", sourcePosition, ConflictReason.TIMELINE_INDEX_ORPHANED_OR_STALE));
            }
        }
    }

    private static boolean hasMessageTimelineIndexTag(final byte[] key) {
        if (key.length < 2 || key[1] != 1) {
            return false;
        }
        final int tag = Byte.toUnsignedInt(key[0]);
        return tag == 1 || tag == 2 || tag == 4;
    }

    private static TimelineIndexIdentity decodeMessageTimelineIndexIdentity(final byte[] key) {
        final int tag = Byte.toUnsignedInt(key[0]);
        if (tag == 4) {
            final int expectedLength =
                    2 + Long.BYTES + DestinationLaneId.LENGTH + DelayMessageId.LENGTH + Integer.BYTES;
            if (key.length != expectedLength
                    || java.nio.ByteBuffer.wrap(key, 2, Long.BYTES).getLong() < 0) {
                throw new IllegalArgumentException("malformed expiry index key");
            }
            final int messageOffset = 2 + Long.BYTES + DestinationLaneId.LENGTH;
            return new TimelineIndexIdentity(
                    tag,
                    new DelayMessageId(Arrays.copyOfRange(key, messageOffset, messageOffset + DelayMessageId.LENGTH)),
                    java.nio.ByteBuffer.wrap(key, messageOffset + DelayMessageId.LENGTH, Integer.BYTES)
                            .getInt());
        }
        final int tokenOffset = 2 + DestinationLaneId.LENGTH + Long.BYTES;
        if (key.length <= tokenOffset) {
            throw new IllegalArgumentException("truncated due/ordered index key");
        }
        final int tokenLength =
                switch (Byte.toUnsignedInt(key[tokenOffset])) {
                    case 1 -> 9;
                    case 2 -> 21;
                    default -> throw new IllegalArgumentException("unknown timeline source-order token");
                };
        final int messageOffset = tokenOffset + tokenLength;
        final int expectedLength = messageOffset + DelayMessageId.LENGTH + Integer.BYTES;
        if (key.length != expectedLength
                || java.nio.ByteBuffer.wrap(key, 2 + DestinationLaneId.LENGTH, Long.BYTES)
                                .getLong()
                        < 0) {
            throw new IllegalArgumentException("malformed due/ordered index key");
        }
        return new TimelineIndexIdentity(
                tag,
                new DelayMessageId(Arrays.copyOfRange(key, messageOffset, messageOffset + DelayMessageId.LENGTH)),
                java.nio.ByteBuffer.wrap(key, messageOffset + DelayMessageId.LENGTH, Integer.BYTES)
                        .getInt());
    }

    private static boolean isTerminalStatus(final MessageStatus status) {
        return status == MessageStatus.CANCELED
                || status == MessageStatus.SUPERSEDED
                || status == MessageStatus.PUBLISHED
                || status == MessageStatus.HANDED_OFF
                || status == MessageStatus.EXPIRED
                || status == MessageStatus.DEAD_LETTER;
    }

    private static String terminalIdentityKey(final DelayMessageId messageId, final int generation) {
        return Bytes.hex(messageId.bytes()) + ":" + Integer.toUnsignedString(generation);
    }

    private static boolean matchesAttemptObligation(
            final byte[] encodedLedger,
            final DelayMessageId messageId,
            final int generation,
            final AttemptObligationRef expected) {
        try {
            final byte[] payload = ValueEnvelope.decode(encodedLedger, PublishAttemptLedger.VALUE_TYPE)
                    .payload();
            final PublishAttemptLedger ledger = PublishAttemptLedger.decode(payload);
            return ledger.delayMessageId().equals(messageId)
                    && ledger.generation() == generation
                    && Arrays.equals(ledger.obligationRef().canonicalBytes(), expected.canonicalBytes());
        } catch (IllegalArgumentException malformed) {
            return false;
        }
    }

    private static boolean matchesTimelineValue(
            final byte[] encoded,
            final DelayMessageId messageId,
            final MessageRecord message,
            final TimelineWorkRef expectedWork) {
        try {
            final byte[] payload = ValueEnvelope.decode(encoded, 1).payload();
            if (isLegacyTimelineEntry(payload)) {
                final TimelineEntry entry = TimelineEntry.decode(payload);
                return entry.messageId().equals(messageId) && entry.generation() == message.generation();
            }
            final TimelineWorkRef work = TimelineWorkRef.decode(payload);
            return Arrays.equals(work.canonicalBytes(), expectedWork.canonicalBytes());
        } catch (IllegalArgumentException malformed) {
            return false;
        }
    }

    private static boolean isLegacyTimelineEntry(final byte[] encoded) {
        return encoded.length >= Integer.BYTES
                && java.nio.ByteBuffer.wrap(encoded, 0, Integer.BYTES).getInt() == 1;
    }

    private static Conflict conflict(
            final byte[] messageKey, final SourcePosition sourcePosition, final ConflictReason reason) {
        return conflict(messageKey, "MESSAGE", sourcePosition, reason);
    }

    private static Conflict conflict(
            final byte[] key,
            final String recordKind,
            final SourcePosition sourcePosition,
            final ConflictReason reason) {
        return new Conflict(Bytes.sha256(key), recordKind, sourcePosition.canonicalBytes(), reason);
    }

    static MessageDisposition dispositionForStatus(final MessageStatus status) {
        return switch (Objects.requireNonNull(status, "status")) {
            case SCHEDULED -> MessageDisposition.CANDIDATE_PENDING_FULL_AUDIT;
            case CLAIMED -> MessageDisposition.BLOCKED_PENDING_CLAIM_RECONCILIATION;
            case PUBLISHING, UNCERTAIN -> MessageDisposition.PRESERVE_OLD_SEND_RECOVERY;
            case HANDED_OFF -> MessageDisposition.PRESERVE_BROKER_RESPONSIBILITY;
            case CANCELED, SUPERSEDED, PUBLISHED, EXPIRED, DEAD_LETTER ->
                MessageDisposition.PRESERVE_TERMINAL_AND_REFERENCES;
        };
    }

    private static ConflictReason blockerFor(final MessageStatus status) {
        return switch (status) {
            case SCHEDULED -> null;
            case CLAIMED -> ConflictReason.CLAIM_REQUIRES_SOURCE_CUT_RECONCILIATION;
            case PUBLISHING, UNCERTAIN -> ConflictReason.UNRESOLVED_SEND_REQUIRES_OLD_RECOVERY;
            case HANDED_OFF -> ConflictReason.HANDOFF_REQUIRES_OLD_BROKER_RESPONSIBILITY;
            case CANCELED, SUPERSEDED, PUBLISHED, EXPIRED, DEAD_LETTER ->
                ConflictReason.TERMINAL_REQUIRES_FLOOR_AND_REFERENCE_CLOSURE;
        };
    }

    private static MessageDisposition dispositionFor(final MessageRecord message) {
        if (message.status() == MessageStatus.SCHEDULED && hasOpenAttemptObligation(message)) {
            return MessageDisposition.BLOCKED_PENDING_OLD_SEND_RECOVERY;
        }
        return dispositionForStatus(message.status());
    }

    private static ConflictReason blockerFor(final MessageRecord message) {
        if (message.status() == MessageStatus.SCHEDULED && hasOpenAttemptObligation(message)) {
            return ConflictReason.SCHEDULED_REQUIRES_OLD_SEND_RECOVERY;
        }
        return blockerFor(message.status());
    }

    private static boolean hasOpenAttemptObligation(final MessageRecord message) {
        final var runtime = message.runtimeIndex();
        return runtime.aggregateState() == GenerationAggregateState.UNCERTAIN
                || !runtime.attemptObligations().isEmpty();
    }

    private static boolean isMessageKey(final byte[] key) {
        if (key.length < 2
                || Byte.toUnsignedInt(key[0]) != MESSAGE_KEY_TAG
                || Byte.toUnsignedInt(key[1]) != MESSAGE_KEY_FORMAT) {
            return false;
        }
        if (key.length != 2 + DelayMessageId.LENGTH) {
            throw new IllegalArgumentException("legacy Message key has an invalid length");
        }
        messageId(key);
        return true;
    }

    private static boolean isLaneKey(final byte[] key) {
        if (key.length < 2 || key[0] != 2 || key[1] != 1) {
            return false;
        }
        if (key.length != 2 + DestinationLaneId.LENGTH) {
            throw new IllegalArgumentException("legacy Lane key has an invalid length");
        }
        return true;
    }

    private static DestinationLaneId laneId(final byte[] key) {
        return new DestinationLaneId(Arrays.copyOfRange(key, 2, key.length));
    }

    private static DelayMessageId messageId(final byte[] key) {
        return new DelayMessageId(java.util.Arrays.copyOfRange(key, 2, key.length));
    }

    private static boolean isTerminalGenerationKey(final byte[] key) {
        if (key.length < 2 || key[0] != 1 || key[1] != 1) {
            return false;
        }
        if (key.length != 2 + DelayMessageId.LENGTH + Integer.BYTES) {
            throw new IllegalArgumentException("legacy terminal generation key has an invalid length");
        }
        return true;
    }

    private static boolean isClaimRecordKey(final byte[] key) {
        if (key.length < 2 || key[0] != 1 || key[1] != 1) {
            return false;
        }
        if (key.length != 2 + Long.BYTES + Integer.BYTES + ClaimRecord.HASH_LENGTH) {
            throw new IllegalArgumentException("legacy Claim key has an invalid length");
        }
        return true;
    }

    private static DelayMessageId terminalMessageId(final byte[] key) {
        return new DelayMessageId(java.util.Arrays.copyOfRange(key, 2, 2 + DelayMessageId.LENGTH));
    }

    private static boolean isAttemptLedgerKey(final byte[] key) {
        if (key.length < 2 || key[1] != 1 || (key[0] != 2 && key[0] != 3)) {
            return false;
        }
        if (key.length != 2 + Long.BYTES + Integer.BYTES + PublishAttemptLedger.HASH_LENGTH) {
            throw new IllegalArgumentException("legacy publish-attempt key has an invalid length");
        }
        return true;
    }

    private static String keyKind(final ColumnFamily family, final byte[] key) {
        final String tag = key.length == 0 ? "none" : String.format("%02x", Byte.toUnsignedInt(key[0]));
        final String format = key.length < 2 ? "none" : String.format("%02x", Byte.toUnsignedInt(key[1]));
        return family.rocksName() + ":" + tag + ":" + format;
    }

    private static LegacyNamespaceBlocker uninspectedNamespace(
            final ColumnFamily family, final byte[] key, final byte[] value) {
        if (family == ColumnFamily.INFLIGHT) {
            return null;
        }
        if (key.length >= 2 && key[1] == 1) {
            final int tag = Byte.toUnsignedInt(key[0]);
            switch (family) {
                case ID -> {
                    if (tag == 1) {
                        return null;
                    }
                    return switch (tag) {
                        case 2 -> namespaceBlocker("RESERVATION");
                        case 3 -> namespaceBlocker("PAYLOAD_REFERENCE");
                        case 4 -> namespaceBlocker("SCHEDULE_BINDING");
                        default -> unknownKeyBlocker("LEGACY_ID_KEY");
                    };
                }
                case TIMELINE -> {
                    return switch (tag) {
                        case 1, 2, 4 -> null;
                        case 3 -> namespaceBlocker("READY");
                        case 5 -> namespaceBlocker("RESERVATION_EXPIRY");
                        case 6 -> namespaceBlocker("SYSTEM_WORK");
                        case 7 -> namespaceBlocker("NATIVE_CANDIDATE");
                        default -> unknownKeyBlocker("LEGACY_TIMELINE_KEY");
                    };
                }
                case DEDUPE -> {
                    if (tag >= 1 && tag <= 5) {
                        return namespaceBlocker("DEDUPE");
                    }
                    return unknownKeyBlocker("LEGACY_DEDUPE_KEY");
                }
                case TERMINAL -> {
                    return switch (tag) {
                        case 1 -> null;
                        case 2 -> namespaceBlocker("DLQ_EXPORT");
                        default -> unknownKeyBlocker("LEGACY_TERMINAL_KEY");
                    };
                }
                case GC -> {
                    if (tag == 1 || tag == 2) {
                        return namespaceBlocker("GC");
                    }
                    return unknownKeyBlocker("LEGACY_GC_KEY");
                }
                case META -> {
                    if (tag == 1) {
                        if (key.length != 3) {
                            return unknownKeyBlocker("LEGACY_META_KEY");
                        }
                        final int fixedKind = Byte.toUnsignedInt(key[2]);
                        if (fixedKind < 1 || fixedKind > 14) {
                            return unknownKeyBlocker("LEGACY_META_KEY");
                        }
                        if (fixedKind == META_INGRESS_FENCE_STATE
                                || fixedKind == META_EVIDENCE_CURSORS
                                || fixedKind == META_OWNER_EPOCH
                                || fixedKind == META_CLEAN_CLOSE_MARKER) {
                            return runtimeMetadataBlocker(fixedKind, value);
                        }
                        return fixedKind == 10 || fixedKind >= 12
                                ? new LegacyNamespaceBlocker(
                                        "CONTROL_METADATA", ConflictReason.LEGACY_CONTROL_METADATA_UNAUDITED)
                                : null;
                    }
                    return switch (tag) {
                        case 2 -> null;
                        case 3 -> namespaceBlocker("QUOTA");
                        case 4 -> namespaceBlocker("PRODUCER");
                        case 5 -> namespaceBlocker("SCHEDULER");
                        case 6 -> namespaceBlocker("CONTROL_RESERVE");
                        case 7 -> namespaceBlocker("RECOVERY_METADATA");
                        case 8 -> namespaceBlocker("SLO_OUTBOX");
                        default -> unknownKeyBlocker("LEGACY_META_KEY");
                    };
                }
                case INFLIGHT -> throw new AssertionError("handled before namespace classification");
            }
        }
        return unknownKeyBlocker("LEGACY_KEY");
    }

    private static LegacyNamespaceBlocker runtimeMetadataBlocker(final int fixedKind, final byte[] encodedValue) {
        try {
            final byte[] payload =
                    ValueEnvelope.decode(encodedValue, META_FIXED_VALUE_TYPE).payload();
            switch (fixedKind) {
                case META_INGRESS_FENCE_STATE -> IngressFenceState.decode(payload);
                case META_EVIDENCE_CURSORS -> StoreRuntimeMetadata.decodeEvidenceCursors(payload);
                case META_OWNER_EPOCH -> {
                    if (payload.length != Long.BYTES) {
                        throw new IllegalArgumentException("legacy Owner epoch has an invalid length");
                    }
                    Bytes.readU64be(payload, 0);
                }
                case META_CLEAN_CLOSE_MARKER -> {
                    if (payload.length != 1 || (payload[0] != 0 && payload[0] != 1)) {
                        throw new IllegalArgumentException("legacy clean-close marker is invalid");
                    }
                }
                default -> throw new IllegalArgumentException("legacy runtime metadata kind is not registered");
            }
            return namespaceBlocker("RUNTIME_METADATA");
        } catch (IllegalArgumentException malformed) {
            return new LegacyNamespaceBlocker("RUNTIME_METADATA", ConflictReason.RUNTIME_METADATA_MALFORMED);
        }
    }

    private static LegacyNamespaceBlocker namespaceBlocker(final String recordKind) {
        return new LegacyNamespaceBlocker(recordKind, ConflictReason.LEGACY_NAMESPACE_UNAUDITED);
    }

    private static LegacyNamespaceBlocker unknownKeyBlocker(final String recordKind) {
        return new LegacyNamespaceBlocker(recordKind, ConflictReason.LEGACY_KEY_KIND_UNRECOGNIZED);
    }

    private static boolean samePhysicalProof(
            final LegacyCheckpointImageInspector.ImageProof left,
            final LegacyCheckpointImageInspector.ImageProof right) {
        if (!left.metadata().shardId().equals(right.metadata().shardId())
                || !Bytes.constantTimeEquals(
                        left.metadata().dbIdentity(), right.metadata().dbIdentity())
                || !left.metadata()
                        .storeIncarnationUuid()
                        .equals(right.metadata().storeIncarnationUuid())
                || !Bytes.constantTimeEquals(left.checkpointId(), right.checkpointId())
                || !Bytes.constantTimeEquals(
                        left.appliedSourcePosition().canonicalBytes(),
                        right.appliedSourcePosition().canonicalBytes())
                || left.mutationSequence() != right.mutationSequence()
                || left.physicalBytes() != right.physicalBytes()
                || left.files().size() != right.files().size()) {
            return false;
        }
        for (int index = 0; index < left.files().size(); index++) {
            final CheckpointFileInventory leftFile = left.files().get(index);
            final CheckpointFileInventory rightFile = right.files().get(index);
            if (!leftFile.name().equals(rightFile.name())
                    || leftFile.length() != rightFile.length()
                    || !Bytes.constantTimeEquals(leftFile.checksum(), rightFile.checksum())) {
                return false;
            }
        }
        return true;
    }

    public record ReadLimits(int maxRecords, long maxBytes, long maxElapsedNanos) {
        public ReadLimits {
            if (maxRecords <= 0 || maxBytes <= 0 || maxElapsedNanos <= 0) {
                throw new IllegalArgumentException("legacy checkpoint read limits must be finite and positive");
            }
        }
    }

    /** Exact original bytes, in fixed ColumnFamily order and unsigned RocksDB key order. */
    public record RawEntry(long ordinal, ColumnFamily family, byte[] key, byte[] value) {
        public RawEntry {
            if (ordinal < 0) {
                throw new IllegalArgumentException("negative legacy record ordinal");
            }
            Objects.requireNonNull(family, "family");
            key = Bytes.copy(Objects.requireNonNull(key, "key"));
            value = Bytes.copy(Objects.requireNonNull(value, "value"));
        }

        @Override
        public byte[] key() {
            return Bytes.copy(key);
        }

        @Override
        public byte[] value() {
            return Bytes.copy(value);
        }

        public byte[] canonicalBytes() {
            return Bytes.concat(Bytes.u64be(ordinal), Bytes.u8(family.ordinal()), Bytes.lp32(key), Bytes.lp32(value));
        }

        int canonicalLength() {
            return Math.addExact(Long.BYTES + 1 + 2 * Integer.BYTES, Math.addExact(key.length, value.length));
        }
    }

    public static final class CompleteView {
        private final CheckpointManifest manifest;
        private final Inventory inventory;
        private final List<RawEntry> entries;

        private CompleteView(
                final CheckpointManifest manifest, final Inventory inventory, final List<RawEntry> entries) {
            this.manifest = manifest;
            this.inventory = inventory;
            this.entries = List.copyOf(entries);
            if (entries.size() != inventory.scannedRecords()) {
                throw new IllegalStateException("complete legacy view lost a scanned row");
            }
        }

        public CheckpointManifest manifest() {
            return manifest;
        }

        public Inventory inventory() {
            return inventory;
        }

        public List<RawEntry> entries() {
            return entries;
        }
    }

    /** Actual source-applied old Store snapshot; unlike CompleteView this is not certified by the C Manifest. */
    public static final class LiveView {
        private final StoreMetadata metadata;
        private final SourcePosition applied;
        private final long sequence;
        private final List<RawEntry> entries;
        private final ShardStore.ReadView readView;

        private LiveView(
                StoreMetadata metadata,
                SourcePosition applied,
                long sequence,
                List<RawEntry> entries,
                ShardStore.ReadView readView) {
            this.metadata = metadata;
            this.applied = applied;
            this.sequence = sequence;
            this.entries = List.copyOf(entries);
            this.readView = readView;
        }

        public StoreMetadata metadata() {
            return metadata;
        }

        public SourcePosition applied() {
            return applied;
        }

        public long sequence() {
            return sequence;
        }

        public List<RawEntry> entries() {
            return entries;
        }

        public ShardStore.ReadView readView() {
            return readView;
        }
    }

    public static LiveView baselineView(CompleteView complete) {
        final var proof = complete.inventory().physicalProof();
        return new LiveView(
                proof.metadata(), proof.appliedSourcePosition(), proof.mutationSequence(), complete.entries(), null);
    }

    /**
     * Reads every CF under one original Store monitor and one shared finite read budget, after the real old applier.
     */
    public static LiveView inspectLive(
            ShardStore store,
            CompleteView baseline,
            SourcePosition expectedApplied,
            ReadLimits limits,
            Runnable originalGuard) {
        return inspectLive(store, baseline, expectedApplied, limits, originalGuard, null);
    }

    public static LiveView inspectLive(
            ShardStore store,
            CompleteView baseline,
            SourcePosition expectedApplied,
            ReadLimits limits,
            Runnable originalGuard,
            com.nereusstream.delay.protocol.TargetMigrationPlan migration) {
        Objects.requireNonNull(store, "store");
        Objects.requireNonNull(baseline, "baseline");
        Objects.requireNonNull(expectedApplied, "expectedApplied");
        Objects.requireNonNull(originalGuard, "originalGuard");
        if (limits.maxRecords() == Integer.MAX_VALUE
                || limits.maxBytes() == Long.MAX_VALUE
                || limits.maxElapsedNanos() == Long.MAX_VALUE) {
            throw new IllegalArgumentException("live migration view requires finite limits");
        }
        originalGuard.run();
        if (store.metadata().storeFormatVersion() != 1
                || !Arrays.equals(
                        store.metadata().storeIncarnation(),
                        baseline.inventory().physicalProof().metadata().storeIncarnation())
                || !Arrays.equals(
                        store.metadata().dbIdentity(), baseline.manifest().dbIdentity())) {
            throw new IllegalArgumentException("live legacy view changed original Store identity");
        }
        final var budget = new BoundedReadBudget(
                limits.maxRecords(), limits.maxBytes(), limits.maxElapsedNanos(), System::nanoTime);
        final var read = store.readWithBudget(budget, () -> {
            originalGuard.run();
            final SourcePosition actual = store.appliedShardLogPosition();
            if (actual == null || !Arrays.equals(actual.canonicalBytes(), expectedApplied.canonicalBytes())) {
                throw new IllegalArgumentException("old applier has not materialized the exact requested Source entry");
            }
            final List<RawEntry> rows = new ArrayList<>();
            for (var family : ColumnFamily.values()) {
                final var result =
                        store.visitResult(family, new byte[0], null, limits.maxRecords(), budget, (row, shared) -> {
                            if (rows.size() >= limits.maxRecords()) {
                                throw new IllegalStateException("live legacy complete view exceeds record bound");
                            }
                            final boolean progressKey = family == ColumnFamily.META
                                    && Arrays.equals(
                                            row.key(),
                                            com.nereusstream.delay.protocol.TargetMigrationShadowProgress.keyFor(
                                                    expectedApplied.shardId()));
                            if (progressKey) {
                                if (migration == null) {
                                    throw new IllegalArgumentException(
                                            "migration shadow progress has no original Plan");
                                }
                                final var progress =
                                        com.nereusstream.delay.protocol.TargetMigrationShadowProgress.decode(
                                                TargetValueEnvelope.decode(
                                                                row.value(),
                                                                com.nereusstream.delay.protocol
                                                                        .TargetMigrationShadowProgress.VALUE_TYPE)
                                                        .payload());
                                progress.requirePlan(migration);
                                if (!progress.appliedAt().source().sameSourceIdentity(expectedApplied)
                                        || progress.appliedAt().source().compareTo(expectedApplied) > 0
                                        || Long.compareUnsigned(
                                                        progress.appliedAt().sequence(), store.shardMutationSequence())
                                                > 0) {
                                    throw new IllegalArgumentException(
                                            "migration shadow progress exceeds actual old Source/sequence");
                                }
                            } else {
                                ValueEnvelope.decodeAny(row.value());
                                final var unknown = uninspectedNamespace(family, row.key(), row.value());
                                if (unknown != null
                                        && unknown.reason() == ConflictReason.LEGACY_KEY_KIND_UNRECOGNIZED) {
                                    throw new IllegalArgumentException(
                                            "unknown legacy namespace in actual Source prefix");
                                }
                            }
                            rows.add(new RawEntry(rows.size(), family, row.key(), row.value()));
                            return true;
                        });
                if (result.stop() != ShardStore.VisitStop.RANGE_END) {
                    throw new IllegalStateException("live legacy complete view did not exhaust its fixed CF range");
                }
            }
            originalGuard.run();
            return new LiveView(store.metadata(), actual, store.shardMutationSequence(), rows, null);
        });
        originalGuard.run();
        return new LiveView(
                read.value().metadata(),
                read.value().applied(),
                read.value().sequence(),
                read.value().entries(),
                read.view());
    }

    public record Inventory(
            LegacyCheckpointImageInspector.ImageProof physicalProof,
            Map<ColumnFamily, Long> recordsByFamily,
            Map<String, Long> keyKinds,
            Map<MessageStatus, Long> messageStatuses,
            Map<MessageDisposition, Long> messageDispositions,
            long retiredMessageIdentities,
            long scannedRecords,
            long scannedBytes,
            long chargedBytes,
            List<Conflict> conflicts) {
        public Inventory {
            Objects.requireNonNull(physicalProof, "physicalProof");
            final EnumMap<ColumnFamily, Long> familyCopy = new EnumMap<>(ColumnFamily.class);
            familyCopy.putAll(Objects.requireNonNull(recordsByFamily, "recordsByFamily"));
            recordsByFamily = Collections.unmodifiableMap(familyCopy);
            keyKinds = Collections.unmodifiableMap(new TreeMap<>(Objects.requireNonNull(keyKinds, "keyKinds")));
            final EnumMap<MessageStatus, Long> statusCopy = new EnumMap<>(MessageStatus.class);
            statusCopy.putAll(Objects.requireNonNull(messageStatuses, "messageStatuses"));
            messageStatuses = Collections.unmodifiableMap(statusCopy);
            final EnumMap<MessageDisposition, Long> dispositionCopy = new EnumMap<>(MessageDisposition.class);
            dispositionCopy.putAll(Objects.requireNonNull(messageDispositions, "messageDispositions"));
            messageDispositions = Collections.unmodifiableMap(dispositionCopy);
            conflicts = List.copyOf(Objects.requireNonNull(conflicts, "conflicts"));
            if (retiredMessageIdentities < 0 || scannedRecords < 0 || scannedBytes < 0 || chargedBytes < 0) {
                throw new IllegalArgumentException("legacy checkpoint inventory has a negative count");
            }
        }
    }

    public enum MessageDisposition {
        CANDIDATE_PENDING_FULL_AUDIT,
        BLOCKED_PENDING_CLAIM_RECONCILIATION,
        BLOCKED_PENDING_OLD_SEND_RECOVERY,
        PRESERVE_OLD_SEND_RECOVERY,
        PRESERVE_BROKER_RESPONSIBILITY,
        PRESERVE_TERMINAL_AND_REFERENCES
    }

    public enum ConflictReason {
        SCHEDULED_WORK_REFERENCE_MISSING,
        SCHEDULED_WORK_FIELDS_DISAGREE,
        SCHEDULED_WORK_KEY_DISAGREES_WITH_MESSAGE,
        DUE_INDEX_MISSING,
        DUE_INDEX_VALUE_MISMATCH,
        EXPIRY_INDEX_MISSING,
        EXPIRY_INDEX_VALUE_MISMATCH,
        TIMELINE_INDEX_KEY_MALFORMED,
        TIMELINE_INDEX_ORPHANED_OR_STALE,
        MESSAGE_KEY_MALFORMED,
        MESSAGE_SCHEDULE_SOURCE_OUTSIDE_CHECKPOINT,
        ATTEMPT_OBLIGATION_MISSING,
        ATTEMPT_OBLIGATION_VALUE_MISMATCH,
        ATTEMPT_LEDGER_KEY_VALUE_MISMATCH,
        ATTEMPT_LEDGER_MALFORMED,
        ATTEMPT_LEDGER_UNREFERENCED,
        ATTEMPT_ADMISSION_MALFORMED,
        ATTEMPT_ADMISSION_LEDGER_MISMATCH,
        ATTEMPT_SOURCE_AFTER_CHECKPOINT,
        RETIRED_IDENTITY_SOURCE_AFTER_CHECKPOINT,
        RETIRED_IDENTITY_SEQUENCE_AFTER_CHECKPOINT,
        TERMINAL_SOURCE_AFTER_CHECKPOINT,
        TERMINAL_SUMMARY_VALUE_MISMATCH,
        TERMINAL_SUMMARY_MISSING,
        CLAIM_RECORD_KEY_VALUE_MISMATCH,
        CLAIM_RECORD_MALFORMED,
        CLAIM_RECORD_STORE_INCARNATION_MISMATCH,
        CLAIM_ID_DERIVATION_MISMATCH,
        CLAIM_SEQUENCE_AFTER_CHECKPOINT_HIGH_WATER,
        CLAIM_SEQUENCE_METADATA_MALFORMED,
        INFLIGHT_KEY_KIND_UNRECOGNIZED,
        INFLIGHT_KEY_KIND_MALFORMED,
        CLAIM_LANE_STATE_MISMATCH,
        CLAIM_LANE_RUNTIME_VERSION_AFTER_CURRENT,
        CLAIM_DEADLINE_AFTER_MESSAGE_EXPIRY,
        CLAIM_SOURCE_TIMELINE_MISMATCH,
        LANE_KEY_MALFORMED,
        LANE_RECORD_MALFORMED,
        LANE_RECORD_KEY_VALUE_MISMATCH,
        LEGACY_NAMESPACE_UNAUDITED,
        RUNTIME_METADATA_MALFORMED,
        LEGACY_KEY_KIND_UNRECOGNIZED,
        LEGACY_CONTROL_METADATA_UNAUDITED,
        CLAIM_NOT_REPRESENTED_BY_CURRENT_MESSAGE,
        CLAIM_RECORD_MISSING,
        CLAIM_MULTIPLE_FOR_MESSAGE,
        CLAIM_REQUIRES_SOURCE_CUT_RECONCILIATION,
        TERMINAL_GENERATION_KEY_MALFORMED,
        SCHEDULED_REQUIRES_OLD_SEND_RECOVERY,
        UNRESOLVED_SEND_REQUIRES_OLD_RECOVERY,
        HANDOFF_REQUIRES_OLD_BROKER_RESPONSIBILITY,
        TERMINAL_REQUIRES_FLOOR_AND_REFERENCE_CLOSURE
    }

    public record Conflict(byte[] oldKeyDigest, String recordKind, byte[] sourcePosition, ConflictReason reason) {
        public Conflict {
            Bytes.requireLength(oldKeyDigest, 32, "oldKeyDigest");
            oldKeyDigest = Bytes.copy(oldKeyDigest);
            final String checkedRecordKind = Objects.requireNonNull(recordKind, "recordKind");
            if (!checkedRecordKind.equals("MESSAGE")
                    && !checkedRecordKind.equals("TERMINAL")
                    && !checkedRecordKind.equals("CLAIM")
                    && !checkedRecordKind.equals("LANE")
                    && !checkedRecordKind.equals("TIMELINE")
                    && !checkedRecordKind.equals("INFLIGHT")
                    && !checkedRecordKind.equals("ATTEMPT")
                    && !checkedRecordKind.equals("CLAIM_SEQUENCE")
                    && !checkedRecordKind.equals("RESERVATION")
                    && !checkedRecordKind.equals("PAYLOAD_REFERENCE")
                    && !checkedRecordKind.equals("SCHEDULE_BINDING")
                    && !checkedRecordKind.equals("READY")
                    && !checkedRecordKind.equals("RESERVATION_EXPIRY")
                    && !checkedRecordKind.equals("SYSTEM_WORK")
                    && !checkedRecordKind.equals("NATIVE_CANDIDATE")
                    && !checkedRecordKind.equals("DEDUPE")
                    && !checkedRecordKind.equals("DLQ_EXPORT")
                    && !checkedRecordKind.equals("GC")
                    && !checkedRecordKind.equals("CONTROL_METADATA")
                    && !checkedRecordKind.equals("RUNTIME_METADATA")
                    && !checkedRecordKind.equals("QUOTA")
                    && !checkedRecordKind.equals("PRODUCER")
                    && !checkedRecordKind.equals("SCHEDULER")
                    && !checkedRecordKind.equals("CONTROL_RESERVE")
                    && !checkedRecordKind.equals("RECOVERY_METADATA")
                    && !checkedRecordKind.equals("SLO_OUTBOX")
                    && !checkedRecordKind.equals("LEGACY_ID_KEY")
                    && !checkedRecordKind.equals("LEGACY_TIMELINE_KEY")
                    && !checkedRecordKind.equals("LEGACY_DEDUPE_KEY")
                    && !checkedRecordKind.equals("LEGACY_TERMINAL_KEY")
                    && !checkedRecordKind.equals("LEGACY_GC_KEY")
                    && !checkedRecordKind.equals("LEGACY_META_KEY")
                    && !checkedRecordKind.equals("LEGACY_KEY")) {
                throw new IllegalArgumentException("legacy index conflict record kind is not registered");
            }
            sourcePosition = SourcePositionCodec.decode(sourcePosition).canonicalBytes();
            Objects.requireNonNull(reason, "reason");
        }

        @Override
        public byte[] oldKeyDigest() {
            return Bytes.copy(oldKeyDigest);
        }

        @Override
        public byte[] sourcePosition() {
            return Bytes.copy(sourcePosition);
        }
    }

    private record CurrentMessageState(
            DelayMessageId messageId,
            byte[] key,
            int generation,
            long stateVersion,
            long expireAtEpochMs,
            MessageStatus status,
            DestinationLaneId laneId,
            long deliverAtEpochMs,
            long retryEligibilityAtEpochMs,
            OrderingMode orderingMode,
            CurrentSendWorkKind workKind,
            byte[] claimId,
            int admissionsUsed,
            int uncertainRetryAdmissionsUsed,
            List<AttemptObligationRef> attemptObligations,
            boolean possibleDestinationDuplicate,
            SourcePosition sourcePosition,
            byte[] timelineKey,
            byte[] expiryKey) {}

    private record LaneStateSnapshot(
            DestinationLaneId laneId,
            byte[] laneIncarnation,
            long laneControlVersion,
            long laneVersion,
            boolean active) {
        private LaneStateSnapshot {
            Objects.requireNonNull(laneId, "laneId");
            laneIncarnation = Bytes.copy(Objects.requireNonNull(laneIncarnation, "laneIncarnation"));
        }

        @Override
        public byte[] laneIncarnation() {
            return Bytes.copy(laneIncarnation);
        }
    }

    private record ClaimRecordEntry(byte[] key, ClaimRecord claim, boolean keyMatches) {}

    private record TimelineIndexEntry(byte[] key, int kind, DelayMessageId messageId, int generation) {
        private TimelineIndexEntry {
            key = Bytes.copy(Objects.requireNonNull(key, "key"));
            Objects.requireNonNull(messageId, "messageId");
        }

        @Override
        public byte[] key() {
            return Bytes.copy(key);
        }
    }

    private record TimelineIndexIdentity(int kind, DelayMessageId messageId, int generation) {}

    private record LegacyNamespaceBlocker(String recordKind, ConflictReason reason) {}

    private record TerminalSummaryEntry(byte[] key, TerminalGenerationRecord summary) {}
}
