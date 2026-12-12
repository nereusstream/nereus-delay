package com.nereusstream.delay.store;

import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CheckpointResource;
import com.nereusstream.delay.protocol.CommandCodec;
import com.nereusstream.delay.protocol.CommandId;
import com.nereusstream.delay.protocol.ProtocolTuple;
import com.nereusstream.delay.protocol.SourcePosition;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.TargetMigrationObjectReference;
import com.nereusstream.delay.protocol.TargetMigrationOrigin;
import com.nereusstream.delay.protocol.TargetMigrationPayloadHistory;
import com.nereusstream.delay.protocol.TargetMigrationPayloadHistory.Evidence;
import com.nereusstream.delay.protocol.TargetMigrationPayloadHistory.Kind;
import com.nereusstream.delay.protocol.TargetMigrationPlan;
import com.nereusstream.delay.protocol.TargetMigrationPrefixRecord;
import com.nereusstream.delay.protocol.TargetMigrationRecordReference;
import com.nereusstream.delay.protocol.TargetMigrationRoot;
import com.nereusstream.delay.protocol.TargetQuotaBookkeeping;
import com.nereusstream.delay.protocol.TargetScheduleBinding;
import com.nereusstream.delay.protocol.TargetSourcePosition;
import com.nereusstream.delay.runtime.CommandResult;
import com.nereusstream.delay.runtime.PayloadReservation;
import com.nereusstream.delay.runtime.PayloadReservationStatus;
import com.nereusstream.delay.runtime.SystemMutationResult;
import com.nereusstream.delay.runtime.TargetMigrationPayloadJoins;
import com.nereusstream.delay.runtime.TargetReservationRecord;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Objects;

/**
 * Original protected migration material, read in full outside Store locks before freezing or authenticating a reclaim.
 */
public record TargetMigrationPayloadMaterials(
        LegacyMigrationBundle.Material material,
        LegacyMigrationBundle.Held held,
        LegacyMigrationBundle.Limits limits,
        LegacyMigrationBundle.ImmutableObjects objects) {
    private static final long ORIGIN_INDEX_ENTRY_BYTES = 160;
    // Includes nested frame/envelope decoders, re-encoding the System frame with its CRC, and raw key/value copies.
    private static final long RECORD_DECODE_COPIES = 16;
    private static final long RECORD_SCRATCH_BYTES = 1024;
    private static final long EVIDENCE_OVERHEAD_BYTES = TargetMigrationRecordReference.MAX_CANONICAL_BYTES + 512L;
    private static final byte[] SOURCE_KIND = Bytes.utf8("SOURCE");

    public TargetMigrationPayloadMaterials {
        Objects.requireNonNull(material);
        Objects.requireNonNull(held);
        Objects.requireNonNull(limits);
        Objects.requireNonNull(objects);
    }

    public TargetMigrationPayloadHistory collect(
            TargetCheckpointDependencies d, TargetScheduleBinding binding, TargetReservationRecord reservation) {
        return collect(d, binding, reservation, null);
    }

    private TargetMigrationPayloadHistory collect(
            TargetCheckpointDependencies d,
            TargetScheduleBinding binding,
            TargetReservationRecord reservation,
            TargetMigrationPayloadHistory frozen) {
        final var root = requireOriginalMaterial(d);
        final var plan = root.plan();
        TargetMigrationPayloadJoins.require(
                TargetMigrationPayloadJoins.checkpoint(d),
                Objects.requireNonNull(d.payloadOwner(binding.messageId()), "actual payload owner"),
                binding,
                reservation,
                null,
                d.root().aggregate().mutation());
        final var selection = new HistorySelection(binding.migrationRecord());
        if (reservation == null) {
            selection.source(Kind.SCHEDULE_SOURCE, binding.bindingSource(), null);
        } else {
            final var origin = Objects.requireNonNull(reservation.migrationOrigin(), "migration reservation origin");
            origin.requirePlan(plan, binding);
            selection.reference(Kind.RESERVATION, origin.originalReservation());
            selection.reference(Kind.RECEIPT, origin.receiptRecord());
            selection.source(Kind.PREPARE_SOURCE, origin.originalPrepareSource(), reservation.prepareCommandId());
            if (origin.originalStatus() == PayloadReservationStatus.COMMITTED) {
                selection.source(Kind.COMMIT_SOURCE, origin.originalMutationSource(), null);
            }
        }
        final var read = new ReadFlight(d.migrationPrefixes().size(), true, frozen);
        readOriginals(plan, d.migrationPrefixes(), d.migrationOrigins(), selection, read);
        final var selected = selection.evidence();
        final var bindingOrigin = Objects.requireNonNull(
                d.migrationOrigin(TargetMigrationOrigin.keyFor(ColumnFamily.ID, Bytes.sha256(binding.encodedKey()))));
        // Reconstructed bytes, decoder scratch and both canonical histories coexist during authentication.
        final long originBytes = Math.max(
                originEncodingBound(bindingOrigin), frozen == null ? 0 : originEncodingBound(frozen.bindingOrigin()));
        read.requireBytes(Math.addExact(
                material.retainedBytes(),
                Math.addExact(Math.multiplyExact(8, read.evidenceBytes), Math.multiplyExact(8, originBytes))));
        final var history = new TargetMigrationPayloadHistory(root.digest(), bindingOrigin, selected);
        history.require(root, binding, reservation);
        if (reservation != null) {
            final var origin = reservation.migrationOrigin();
            final var old = PayloadReservation.decode(ValueEnvelope.decode(
                            TargetMigrationPayloadHistory.raw(history.get(Kind.RESERVATION))
                                    .value(),
                            2)
                    .payload());
            held.requireReservationCustody(old, origin.originalReceipt());
        }
        if (frozen != null && !Arrays.equals(frozen.canonicalBytes(), history.canonicalBytes())) {
            throw new IllegalStateException("complete migration payload material changed exact immutable bytes");
        }
        held.requireCurrent();
        return history;
    }

    private static long originEncodingBound(TargetMigrationOrigin origin) {
        // Native66 contains one baseline and up to two owner stamps. Use their actual bounded Source shapes.
        return TargetMigrationOrigin.MAX_CANONICAL_BYTES
                - 3L * TargetSourcePosition.MAX_CANONICAL_BYTES
                + TargetQuotaBookkeeping.maximumSourceBytes(origin.baseline().source())
                + TargetQuotaBookkeeping.maximumSourceBytes(
                        origin.owner().allocation().source())
                + TargetQuotaBookkeeping.maximumSourceBytes(
                        origin.owner().latestMutation().source());
    }

    /** Full original image/bundle authentication also for a migration with no payload rows. */
    public void requireComplete(TargetCheckpointDependencies dependencies) {
        final var plan = requireOriginalMaterial(dependencies).plan();
        readOriginals(
                plan,
                dependencies.migrationPrefixes(),
                dependencies.migrationOrigins(),
                null,
                new ReadFlight(dependencies.migrationPrefixes().size(), false, null));
    }

    private TargetMigrationRoot requireOriginalMaterial(TargetCheckpointDependencies d) {
        final var root = Objects.requireNonNull(d.migrationRoot(), "actual migration A");
        final var plan = root.plan();
        held.requireCurrent();
        TargetMigrationPayloadJoins.requireActivation(
                TargetMigrationPayloadJoins.checkpoint(d),
                root,
                d.root().aggregate().mutation());
        plan.oldManifest().requireContent(material.view().manifest().canonicalJsonBytes());
        if (!material.summary().equals("READY")
                || !material.baseline().equals(plan.baseline())
                || !Arrays.equals(
                        material.view().manifest().manifestSha256(),
                        plan.oldManifest().resource().manifestSha256())
                || !Arrays.equals(material.view().manifest().recoveryLineageId(), plan.oldLineage())) {
            throw new IllegalStateException("payload history changed actual original complete C image");
        }
        held.requireClosedWriterDomain(material.view(), material.mappings());
        held.requireLegacyCustody(material.view(), material.externalRecords());
        held.requireConservation(material);
        return root;
    }

    private void readOriginals(
            TargetMigrationPlan plan,
            List<TargetMigrationPrefixRecord> prefixes,
            List<TargetMigrationOrigin> origins,
            HistorySelection selection,
            ReadFlight read) {
        final var baseline = verifyOriginals(plan, prefixes, origins, selection, read);
        if (selection != null) {
            // The Source can follow its DEDUPE rows. Revisit only custody, including later copies of each first.
            selection.requireIdentities();
            read.visit(baseline, 0, (object, ordinal, overall, record, buffers) -> {
                if (record[0] == 1) {
                    selection.matchResult(object, ordinal, record, buffers, read);
                }
            });
            for (var prefix : prefixes) {
                final var source = read.index(prefix.sourceRecord().object().resource());
                read.visit(source, read.indexBytes(source), (object, ordinal, overall, record, buffers) -> {
                    if (record[0] == 2) {
                        selection.matchResult(object, ordinal, record, buffers, read);
                    }
                });
            }
        }
        held.requireCurrent();
    }

    private LegacyMigrationBundle.Companion verifyOriginals(
            TargetMigrationPlan plan,
            List<TargetMigrationPrefixRecord> prefixes,
            List<TargetMigrationOrigin> origins,
            HistorySelection selection,
            ReadFlight read) {
        read.originBytes = Math.multiplyExact(ORIGIN_INDEX_ENTRY_BYTES, origins.size());
        read.requireBytes(material.retainedBytes());
        final var pending = new HashMap<TargetMigrationRecordReference, TargetMigrationOrigin>();
        for (var origin : origins) {
            origin.requirePlan(plan);
            final var sameRecord = pending.putIfAbsent(origin.oldRecord(), origin);
            if (sameRecord != null) {
                requireOriginalRow(
                        origin, sameRecord.oldFamily(), sameRecord.oldKeyDigest(), sameRecord.oldValueDigest());
            }
        }
        final LegacyMigrationBundle.VerifiedCustodyRecord verify = (object, ordinal, record, buffers) -> {
            final var reference = new TargetMigrationRecordReference(object, ordinal);
            final var origin = pending.remove(reference);
            if (origin != null) {
                read.requireRecordScratch(buffers, record.length);
                final var raw = TargetMigrationPayloadHistory.decodeRaw(record);
                requireOriginalRow(origin, raw.family(), Bytes.sha256(raw.key()), Bytes.sha256(raw.value()));
            }
            if (selection != null) {
                selection.matchIdentity(reference, record, buffers, read);
            }
        };
        final var baseline = LegacyMigrationBundle.verifyRecoveredCompanions(
                        material,
                        held,
                        limits,
                        read,
                        read::availableBytes,
                        plan.mapping().resource(),
                        plan.custody().resource(),
                        plan.conservation().resource(),
                        selection != null || !pending.isEmpty() ? verify : null)
                .custody();
        read.baselineIndexBytes = read.indexBytes(baseline);
        for (var prefix : prefixes) {
            prefix.requirePlan(plan);
            if (prefix.sourceRecord().ordinal() != 0) {
                throw new IllegalStateException("migration prefix lost complete original Source/projection closure");
            }
            verifyPrefixSource(prefix, read, verify);
            final var projection = read.index(prefix.projection().resource());
            read.visit(projection, read.indexBytes(projection), (object, ordinal, overall, record, buffers) -> {
                if (overall == 0) {
                    read.requireRecordScratch(buffers, record.length);
                    requirePrefixProjection(prefix, record, projection.records());
                }
            });
        }
        if (!pending.isEmpty()) {
            throw new IllegalStateException("Native66 original row is outside complete sealed custody");
        }
        read.originBytes = 0;
        return baseline;
    }

    private static void verifyPrefixSource(
            TargetMigrationPrefixRecord prefix, ReadFlight read, LegacyMigrationBundle.VerifiedCustodyRecord verify) {
        final var source = read.index(prefix.sourceRecord().object().resource());
        read.visit(source, read.indexBytes(source), (object, ordinal, overall, record, buffers) -> {
            if (overall == 0) {
                read.requireRecordScratch(buffers, record.length);
                requirePrefixSource(prefix, record);
            } else {
                verify.accept(object, ordinal, record, buffers);
            }
        });
    }

    private static void requireOriginalRow(
            TargetMigrationOrigin origin, ColumnFamily family, byte[] key, byte[] value) {
        if (family != origin.oldFamily()
                || !Arrays.equals(key, origin.oldKeyDigest())
                || !Arrays.equals(value, origin.oldValueDigest())) {
            throw new IllegalStateException("Native66 changed complete original raw family/key/value");
        }
    }

    private static void requirePrefixSource(TargetMigrationPrefixRecord prefix, byte[] header) {
        final var in = java.nio.ByteBuffer.wrap(header);
        if (!in.hasRemaining() || in.get() != 1) {
            throw new IllegalArgumentException("unknown original migration prefix frame record");
        }
        final byte[] prior = lp(in), at = lp(in);
        if (in.remaining() < 8) {
            throw new IllegalArgumentException("truncated original prefix sequence");
        }
        final long sequence = in.getLong();
        final byte[] original = lp(in), outcome = lp(in);
        // A command is stored as a frame. A System mutation is stored as the canonical envelope only.
        if (in.hasRemaining()
                || sequence != prefix.at().sequence()
                || !Arrays.equals(prior, prefix.prior().source().canonicalBytes())
                || !Arrays.equals(at, prefix.at().source().canonicalBytes())
                || !Arrays.equals(Bytes.sha256(original), prefix.at().mutationDigest())) {
            throw new IllegalStateException("migration prefix changed actual original predecessor/Source/frame");
        }
        if (prefix.recordKind() == ProtocolTuple.CLIENT_COMMAND) {
            final var command = CommandCodec.decodeFrame(original);
            CommandResult.decode(outcome);
            if (!Arrays.equals(command.canonicalFrameDigest(), prefix.rawFrameDigest())
                    || !Arrays.equals(command.commandId().bytes(), prefix.originalIdentity())
                    || !Arrays.equals(command.commandHash(), prefix.originalSemanticHash())) {
                throw new IllegalStateException("migration prefix changed original Command identity");
            }
        } else {
            final var mutation = SystemMutation.decodeEnvelope(original);
            SystemMutationResult.decode(outcome);
            if (!Arrays.equals(Bytes.sha256(mutation.encodeFrame()), prefix.rawFrameDigest())
                    || !Arrays.equals(mutation.systemMutationId(), prefix.originalIdentity())
                    || !Arrays.equals(mutation.mutationHash(), prefix.originalSemanticHash())) {
                throw new IllegalStateException("migration prefix changed original System identity");
            }
        }
    }

    private static void requirePrefixProjection(TargetMigrationPrefixRecord prefix, byte[] header, long records) {
        final byte[] expected = Bytes.concat(
                Bytes.u8(1), prefix.at().source().canonicalBytes(), prefix.at().mutationDigest());
        if (!Arrays.equals(header, expected)
                && !(records == 1 && Arrays.equals(header, Bytes.concat(expected, Bytes.u32be(0))))) {
            throw new IllegalStateException("migration projection changed original actual Source/frame closure");
        }
    }

    private static byte[] lp(java.nio.ByteBuffer in) {
        if (in.remaining() < 4) {
            throw new IllegalArgumentException("truncated original prefix length");
        }
        final int n = in.getInt();
        if (n < 0 || n > in.remaining()) {
            throw new IllegalArgumentException("invalid original prefix length");
        }
        final byte[] value = new byte[n];
        in.get(value);
        return value;
    }

    public void requireActual(
            TargetCheckpointDependencies d,
            TargetScheduleBinding binding,
            TargetReservationRecord reservation,
            TargetMigrationPayloadHistory frozen) {
        collect(d, binding, reservation, Objects.requireNonNull(frozen));
    }

    @FunctionalInterface
    private interface CustodyRecord {
        void accept(TargetMigrationObjectReference object, int ordinal, long overall, byte[] record, long buffers);
    }

    private final class ReadFlight implements LegacyMigrationBundle.ImmutableObjects {
        private final long maximumReads;
        private final long maximumReadBytes;
        private long reads;
        private long readBytes;
        private long originBytes;
        private long evidenceBytes;
        private final long frozenBytes;
        private long baselineIndexBytes;

        private ReadFlight(int prefixes, boolean select, TargetMigrationPayloadHistory frozen) {
            long retained = 0;
            if (frozen != null) {
                for (var entry : frozen.evidence()) {
                    retained = Math.addExact(retained, EVIDENCE_OVERHEAD_BYTES);
                    if (entry.loaded()) {
                        retained = Math.addExact(retained, entry.recordLength());
                    }
                }
            }
            frozenBytes = retained;
            // Three C companions, two per prefix, and at most one further custody pass.
            final long companions = 3 + 2L * prefixes + (select ? 1L + prefixes : 0);
            maximumReads = Math.multiplyExact(companions, 1L + limits.maxChunks());
            maximumReadBytes =
                    Math.multiplyExact(companions, Math.addExact(limits.maxRetainedBytes(), limits.maxChunkBytes()));
        }

        private long availableBytes() {
            return Math.subtractExact(
                    Math.min(limits.maxRetainedBytes(), held.retainedBytes()),
                    Math.addExact(frozenBytes, Math.addExact(originBytes, evidenceBytes)));
        }

        private void requireBytes(long buffers) {
            held.requireCurrent();
            if (buffers > availableBytes()) {
                throw new IllegalStateException("migration payload history exceeds its original retained buffers");
            }
        }

        private void requireRecordScratch(long buffers, int recordLength) {
            requireBytes(recordScratch(buffers, recordLength));
        }

        private long withBaselineIndex() {
            return Math.addExact(material.retainedBytes(), baselineIndexBytes);
        }

        private LegacyMigrationBundle.Companion index(CheckpointResource manifest) {
            requireBytes(Math.addExact(withBaselineIndex(), LegacyMigrationBundle.companionIndexParseBytes(manifest)));
            final var result = LegacyMigrationBundle.readCompanionIndex(
                    manifest, LegacyMigrationBundle.Section.CUSTODY, material, held, limits, this);
            if (result.records() == 0) {
                throw new IllegalStateException("migration prefix lost complete original Source/projection closure");
            }
            return result;
        }

        private long indexBytes(LegacyMigrationBundle.Companion index) {
            return LegacyMigrationBundle.companionIndexRetainedBytes(index.manifest());
        }

        private void visit(LegacyMigrationBundle.Companion index, long extraIndex, CustodyRecord visitor) {
            final long retained = Math.addExact(withBaselineIndex(), extraIndex);
            for (int i = 0; i < index.chunks().size(); i++) {
                final var chunk = index.chunks().get(i);
                final long buffers = Math.addExact(retained, LegacyMigrationBundle.companionChunkReadBytes(chunk));
                requireBytes(buffers);
                final var records = LegacyMigrationBundle.readCompanionChunk(index, i, held, limits, this);
                final var object = new TargetMigrationObjectReference(chunk.object());
                for (int ordinal = 0; ordinal < records.size(); ordinal++) {
                    requireBytes(buffers);
                    visitor.accept(object, ordinal, chunk.firstOrdinal() + ordinal, records.get(ordinal), buffers);
                }
            }
            held.requireCurrent();
        }

        private Evidence keep(Kind kind, TargetMigrationRecordReference ref, byte[] raw, long buffers) {
            final long bytes = Math.addExact(EVIDENCE_OVERHEAD_BYTES, raw.length);
            requireBytes(Math.addExact(buffers, bytes));
            evidenceBytes = Math.addExact(evidenceBytes, bytes);
            return new Evidence(kind, ref, raw);
        }

        @Override
        public void requireReserved(long maximumEncodedBytes, int maximumObjects) {
            held.requireCurrent();
            objects.requireReserved(maximumEncodedBytes, maximumObjects);
            held.requireCurrent();
        }

        @Override
        public CheckpointResource put(LegacyMigrationBundle.Section section, int chunk, boolean manifest, byte[] raw) {
            throw new UnsupportedOperationException("migration payload history is a read-only flight");
        }

        @Override
        public byte[] readExact(CheckpointResource object, int maximumBytes) {
            held.requireCurrent();
            final long length = object.manifestLength();
            if (length <= 0
                    || length > maximumBytes
                    || reads == maximumReads
                    || length > maximumReadBytes - readBytes) {
                throw new IllegalStateException("migration payload history exceeds its bounded exact object reads");
            }
            reads++;
            readBytes = Math.addExact(readBytes, length);
            final var bytes = objects.readExact(object, Math.toIntExact(length));
            held.requireCurrent();
            return bytes;
        }
    }

    private static long recordScratch(long buffers, int recordLength) {
        return Math.addExact(
                buffers, Math.addExact(RECORD_SCRATCH_BYTES, Math.multiplyExact(RECORD_DECODE_COPIES, recordLength)));
    }

    private record OriginalSource(SourcePosition at, CommandId id) {}

    private static final class HistorySelection {
        private final EnumMap<Kind, TargetMigrationRecordReference> references = new EnumMap<>(Kind.class);
        private final EnumMap<Kind, OriginalSource> sources = new EnumMap<>(Kind.class);
        private final EnumMap<Kind, byte[]> firstKeys = new EnumMap<>(Kind.class);
        private final EnumMap<Kind, Evidence> selected = new EnumMap<>(Kind.class);

        private HistorySelection(TargetMigrationRecordReference binding) {
            reference(Kind.BINDING, binding);
        }

        private void reference(Kind kind, TargetMigrationRecordReference ref) {
            references.put(kind, Objects.requireNonNull(ref, "original migration record reference"));
        }

        private void source(Kind kind, SourcePosition at, CommandId id) {
            sources.put(kind, new OriginalSource(at, id));
        }

        private void matchIdentity(TargetMigrationRecordReference ref, byte[] record, long buffers, ReadFlight read) {
            for (var wanted : references.entrySet()) {
                if (wanted.getValue().equals(ref) && !selected.containsKey(wanted.getKey())) {
                    selected.put(wanted.getKey(), read.keep(wanted.getKey(), ref, record, buffers));
                }
            }
            if (selected.keySet().containsAll(sources.keySet()) || !isExternalSource(record)) {
                return;
            }
            read.requireRecordScratch(buffers, record.length);
            final var external = TargetMigrationPayloadHistory.decodeExternal(record);
            for (var wanted : sources.entrySet()) {
                final var key = wanted.getKey();
                final var original = wanted.getValue();
                if (selected.containsKey(key)
                        || !Arrays.equals(
                                external.source().canonicalBytes(),
                                original.at().canonicalBytes())) {
                    continue;
                }
                final var command = CommandCodec.decodeFrame(external.originalBytes());
                if (original.id() != null && !original.id().equals(command.commandId())) {
                    continue;
                }
                selected.put(key, read.keep(key, ref, record, recordScratch(buffers, record.length)));
                registerFirstKeys(key, command.commandId());
            }
        }

        private static boolean isExternalSource(byte[] record) {
            return record.length >= 1 + Integer.BYTES + SOURCE_KIND.length
                    && (record[0] == 3 || record[0] == 4)
                    && java.nio.ByteBuffer.wrap(record).getInt(1) == SOURCE_KIND.length
                    && Arrays.equals(
                            record,
                            1 + Integer.BYTES,
                            1 + Integer.BYTES + SOURCE_KIND.length,
                            SOURCE_KIND,
                            0,
                            SOURCE_KIND.length);
        }

        private void registerFirstKeys(Kind source, CommandId id) {
            final var first =
                    switch (source) {
                        case SCHEDULE_SOURCE -> Kind.SCHEDULE_FIRST;
                        case PREPARE_SOURCE -> Kind.PREPARE_FIRST;
                        case COMMIT_SOURCE -> Kind.COMMIT_FIRST;
                        default -> throw new IllegalArgumentException("expected an original command Source");
                    };
            // The persisted history pairs each first immediately with its result.
            final var result = Kind.values()[first.ordinal() + 1];
            firstKeys.put(first, KeyCodec.dedupeCommand(id));
            firstKeys.put(result, KeyCodec.dedupeResult(id));
        }

        private void requireIdentities() {
            if (!selected.keySet().containsAll(references.keySet())) {
                throw new IllegalStateException("original migration record outside complete fixed custody");
            }
            if (!selected.keySet().containsAll(sources.keySet())) {
                throw new IllegalStateException("complete migration custody lost actual original Source Command");
            }
        }

        private void matchResult(
                TargetMigrationObjectReference object, int ordinal, byte[] record, long buffers, ReadFlight read) {
            if (record.length <= 1 + Long.BYTES
                    || Byte.toUnsignedInt(record[1 + Long.BYTES]) != ColumnFamily.DEDUPE.ordinal()) {
                return;
            }
            read.requireRecordScratch(buffers, record.length);
            final var raw = TargetMigrationPayloadHistory.decodeRaw(record);
            for (var wanted : firstKeys.entrySet()) {
                if (!Arrays.equals(raw.key(), wanted.getValue())) {
                    continue;
                }
                final var key = wanted.getKey();
                final var previous = selected.get(key);
                final long decoded = recordScratch(buffers, record.length);
                if (previous == null) {
                    selected.put(
                            key, read.keep(key, new TargetMigrationRecordReference(object, ordinal), record, decoded));
                } else {
                    read.requireRecordScratch(decoded, previous.recordLength());
                    if (!Arrays.equals(
                            TargetMigrationPayloadHistory.raw(previous).value(), raw.value())) {
                        throw new IllegalStateException("original first changed across migration custody");
                    }
                }
            }
        }

        private List<Evidence> evidence() {
            if (!selected.keySet().containsAll(firstKeys.keySet())) {
                throw new IllegalStateException("complete migration custody lost original first/result");
            }
            return List.copyOf(selected.values());
        }
    }
}
