package com.nereusstream.delay.store;

import com.nereusstream.delay.ownership.OwnerLease;
import com.nereusstream.delay.ownership.OxiaSyncOwnerLeaseBackend;
import com.nereusstream.delay.ownership.OxiaSyncWorkerAssignmentBackend;
import com.nereusstream.delay.ownership.ShardLifecycleState;
import com.nereusstream.delay.ownership.WorkerAssignmentAuthority;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CanonicalProtobuf;
import com.nereusstream.delay.protocol.CheckpointResource;
import com.nereusstream.delay.protocol.CheckpointUploadIntent;
import com.nereusstream.delay.protocol.CheckpointUploadState;
import com.nereusstream.delay.protocol.EvidenceCursor;
import com.nereusstream.delay.protocol.RecoveryCandidateRef;
import com.nereusstream.delay.protocol.RecoveryFloorRef;
import com.nereusstream.delay.protocol.RecoveryPin;
import com.nereusstream.delay.protocol.ShardId;
import com.nereusstream.delay.protocol.ShardSubject;
import com.nereusstream.delay.protocol.SourcePosition;
import com.nereusstream.delay.protocol.TargetCheckpointInstallIntent;
import com.nereusstream.delay.protocol.TargetMigrationCatalogBarrierReceipt;
import com.nereusstream.delay.protocol.TargetMigrationRetirementInventory;
import com.nereusstream.delay.protocol.TargetMigrationRoot;
import com.nereusstream.delay.protocol.TrustedUtcIntervalEvidence;
import com.nereusstream.delay.runtime.TargetMigrationRetirementStore;
import io.oxia.client.api.GetResult;
import io.oxia.client.api.PutResult;
import io.oxia.client.api.SyncOxiaClient;
import io.oxia.client.api.exceptions.KeyAlreadyExistsException;
import io.oxia.client.api.exceptions.UnexpectedVersionIdException;
import io.oxia.client.api.options.DeleteOption;
import io.oxia.client.api.options.PutOption;
import java.nio.charset.StandardCharsets;
import java.text.Normalizer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Function;

/**
 * Single-record Oxia authority for checkpoint upload publication.
 *
 * <p>Oxia client 0.9 exposes conditional single-record CAS, not a multi-record
 * transaction. This backend therefore stores the Recovery Catalog snapshot and
 * the shard's upload-intent projections in one canonical record. The provider
 * upload remains an external immutable side effect, while the final
 * PUBLISHED-intent plus catalog-manifest binding is one Oxia version CAS. The
 * session-bound Recovery Pin is a separate ephemeral sibling record and is
 * never encoded into this publication snapshot. The
 * existing separate catalog and upload-intent backends remain available for
 * narrow authority tests and fail closed when asked to claim this boundary.</p>
 *
 * <p>The record is scoped to one shard. All reads validate the exact record
 * key, version, canonical bytes and cross-projection identities before a
 * caller can observe a success.</p>
 */
public final class OxiaSyncCheckpointPublicationBackend implements CheckpointAtomicPublicationAuthority {
    private static final int RECORD_VERSION = 1;
    private static final int MIGRATION_RECORD_VERSION = 2;
    private static final int RETIREMENT_RECORD_VERSION = 3;
    private static final int LEGACY_MAX_STATE_BYTES = 64 * 1024 * 1024;
    private static final int MAX_STATE_BYTES = 128 * 1024 * 1024;
    private static final int MAX_INTENTS = 100_000;
    private static final int MAX_CAS_ATTEMPTS = 32;
    private static final byte[] DIGEST_DOMAIN = Bytes.utf8("nereus-delay-oxia-checkpoint-publication\0");
    private static final String RECORD_SUFFIX = "/publication";
    private static final String PIN_SUFFIX = "/recovery-pin";

    private final RecordClient client;
    private final String recordKey;
    private final OxiaSessionBoundRecoveryPinStore pinStore;
    private final CheckpointManifestLimits manifestLimits;
    private final java.util.function.Supplier<byte[]> evidenceStorageNamespace;
    private final OxiaSyncOwnerLeaseBackend originalManagedOwner;

    /** Creates an authority over an already configured Oxia client. */
    public OxiaSyncCheckpointPublicationBackend(
            final SyncOxiaClient client, final String keyPrefix, final CheckpointManifestLimits manifestLimits) {
        this(new SyncRecordClient(client, null), keyPrefix, manifestLimits);
    }

    /** Creates a publication authority fenced to the exact ephemeral session of a handle. */
    public OxiaSyncCheckpointPublicationBackend(
            final OxiaSyncOwnerLeaseBackend.ClientHandle handle,
            final String keyPrefix,
            final CheckpointManifestLimits manifestLimits) {
        this(
                new SyncRecordClient(Objects.requireNonNull(handle, "handle").client(), handle.sessionIdentity()),
                keyPrefix,
                manifestLimits,
                handle.backend()::assertConnectedSession,
                () -> handle.backend().requireOriginalStorageNamespaceBinding(handle.client()),
                handle.backend());
    }

    /**
     * Creates an authority whose Recovery Pin operations use the exact
     * session identity supplied by the connected Oxia client owner.
     */
    public OxiaSyncCheckpointPublicationBackend(
            final SyncOxiaClient client,
            final String keyPrefix,
            final CheckpointManifestLimits manifestLimits,
            final byte[] sessionIdentity) {
        this(new SyncRecordClient(client, sessionIdentity), keyPrefix, manifestLimits);
    }

    /** Package-private constructor used by deterministic CAS tests. */
    OxiaSyncCheckpointPublicationBackend(
            final RecordClient client, final String keyPrefix, final CheckpointManifestLimits manifestLimits) {
        this(client, keyPrefix, manifestLimits, () -> {});
    }

    /** Package-private constructor used to exercise the session fence. */
    OxiaSyncCheckpointPublicationBackend(
            final RecordClient client,
            final String keyPrefix,
            final CheckpointManifestLimits manifestLimits,
            final Runnable sessionCheck) {
        this(client, keyPrefix, manifestLimits, sessionCheck, null, null);
    }

    private OxiaSyncCheckpointPublicationBackend(
            RecordClient client,
            String keyPrefix,
            CheckpointManifestLimits manifestLimits,
            Runnable sessionCheck,
            java.util.function.Supplier<byte[]> evidenceStorageNamespace,
            OxiaSyncOwnerLeaseBackend originalManagedOwner) {
        this.client = new SessionBoundRecordClient(
                Objects.requireNonNull(client, "client"), Objects.requireNonNull(sessionCheck, "sessionCheck"));
        final String canonicalPrefix = canonicalKeyPrefix(keyPrefix);
        this.recordKey = canonicalPrefix + RECORD_SUFFIX;
        this.pinStore = new OxiaSessionBoundRecoveryPinStore(this.client, canonicalPrefix + PIN_SUFFIX);
        this.manifestLimits = Objects.requireNonNull(manifestLimits, "manifestLimits");
        this.evidenceStorageNamespace = evidenceStorageNamespace;
        this.originalManagedOwner = originalManagedOwner;
    }

    @Override
    public RecoveryCatalog.Initialization initializeTargetCatalog(
            CheckpointUploadIntent pending,
            TargetCheckpointRootVerifier.AuthenticatedImage image,
            CatalogInitializationAuthority authority) {
        if (client.sessionIdentity() == null) {
            throw new IllegalStateException("Target Catalog initialization requires a connected ephemeral session");
        }
        Objects.requireNonNull(image, "image").authenticate();
        final var marker = CatalogInitialization.from(pending, image.manifest());
        try (var guard = Objects.requireNonNull(
                Objects.requireNonNull(authority, "authority").acquire(marker, image), "initialization guard")) {
            final Runnable protection = () -> {
                image.requireCurrent();
                guard.requireCurrent();
            };
            return mutate(
                    state -> {
                        validateScope(state, pending.shard().shardId());
                        requireDomainOpen(state, pending.recoveryLineageId(), pending.sourceStoreIncarnation());
                        requireExactPendingOrPublished(state, pending);
                        final var catalog = RecoveryCatalog.fromSnapshot(state.catalog());
                        final var result = catalog.initializeAuthenticated(marker, protection);
                        return changed(result, state.withCatalog(catalog.snapshot()));
                    },
                    protection);
        }
    }

    @Override
    public Optional<CatalogInitialization> currentInitialization() {
        return Optional.ofNullable(read().state().catalog().initialization());
    }

    /** One actual record read for a caller preparing a later local checkpoint cut. */
    public record CheckpointHead(
            long catalogGeneration, CatalogInitialization initialization, CheckpointManifest latest) {}

    public CheckpointHead checkpointHead() {
        final var state = read().state();
        final var snapshot = state.catalog();
        final var latest = snapshot.manifests().stream()
                .filter(manifest -> !domainClosed(
                        state, manifest.recoveryLineageId(), uuidBytes(manifest.sourceStoreIncarnation())))
                .max((left, right) -> Long.compareUnsigned(left.lineageGeneration(), right.lineageGeneration()))
                .orElse(null);
        return new CheckpointHead(snapshot.catalogGeneration(), snapshot.initialization(), latest);
    }

    /** Complete old-domain inventory under the original admission epoch, before preparing its Source intent. */
    public CheckpointRetirementCut captureRetirementCut(
            TargetMigrationRoot migration, CheckpointRetirementAdmissions admissions, BoundedReadBudget reads) {
        Objects.requireNonNull(migration);
        Objects.requireNonNull(admissions);
        if (!migration.activated()) {
            throw new IllegalArgumentException("Catalog retirement requires actual Source A");
        }
        final String namespace = Bytes.hex(originalEvidenceNamespace());
        admissions.requirePrepared(migration, namespace, recordKey);
        admissions.requireCurrent();
        final var before = readEvidenceState(reads);
        requireDomainOpen(
                before.state(), migration.plan().oldLineage(), migration.plan().oldStore());
        final var pin = pinStore.readForProtection(reads);
        final byte[] members = retirementMembers(before.state(), pin, migration, admissions.originalAdmissionClosure());
        final var after = readEvidenceState(reads);
        if (!Objects.equals(before.versionId(), after.versionId())
                || !Arrays.equals(before.encoded(), after.encoded())) {
            throw new IllegalStateException("Catalog members changed while the complete retirement cut was captured");
        }
        admissions.requireCurrent();
        return new CheckpointRetirementCut(
                this,
                migration,
                new TargetMigrationRetirementInventory.CatalogDomain(
                        namespace, recordKey, before.versionId(), Bytes.sha256(before.encoded()), members),
                admissions);
    }

    void requireRetirementCut(CheckpointRetirementCut cut) {
        if (cut.owner != this) {
            throw new IllegalArgumentException("retirement cut belongs to another original Catalog");
        }
        cut.admissions.requirePrepared(cut.migration, Bytes.hex(originalEvidenceNamespace()), recordKey);
        cut.admissions.requireCurrent();
        final var state = read();
        if (state.versionId() == null
                || state.versionId() != cut.domain.originalVersion()
                || !Arrays.equals(Bytes.sha256(state.encoded()), cut.domain.publicationDigest())
                || !Arrays.equals(
                        retirementMembers(
                                state.state(),
                                pinStore.currentRecord(),
                                cut.migration,
                                cut.admissions.originalAdmissionClosure()),
                        cut.domain.memberCut())) {
            throw new IllegalStateException("the original complete Catalog retirement cut changed");
        }
    }

    /** Adopts only a real Native Source RETIRING fact, then anchors the actual metadata CAS for restart. */
    public CheckpointRetirementBarrier adoptRetirement(
            TargetMigrationRetirementStore.AppliedIntent intent, CheckpointRetirementCut cut) {
        Objects.requireNonNull(intent).requireCurrent();
        cut.requireMigration(intent.migration());
        if (cut.owner != this || !intent.intention().inventory().catalog().equals(cut.domain)) {
            throw new IllegalArgumentException("Source retirement changed its exact original Catalog cut");
        }
        cut.admissions.adoptIntent(intent);
        cut.admissions.requireCurrent();
        return adoptRetirement(intent, cut.admissions);
    }

    /** Same Source/intent after a lost response or Process restart; absence is never interpreted as retired. */
    public CheckpointRetirementBarrier resumeRetirement(
            TargetMigrationRetirementStore.AppliedIntent intent, CheckpointRetirementAdmissions admissions) {
        Objects.requireNonNull(intent).requireCurrent();
        admissions.requirePrepared(intent.migration(), Bytes.hex(originalEvidenceNamespace()), recordKey);
        admissions.adoptIntent(intent);
        admissions.requireCurrent();
        return adoptRetirement(intent, admissions);
    }

    private CheckpointRetirementBarrier adoptRetirement(
            TargetMigrationRetirementStore.AppliedIntent intent, CheckpointRetirementAdmissions admissions) {
        final var request = intent.intention();
        final var domain = request.inventory().catalog();
        final var migration = intent.migration();
        final var plan = migration.plan();
        if (!domain.namespace().equals(Bytes.hex(originalEvidenceNamespace()))
                || !domain.rootKey().equals(recordKey)) {
            throw new IllegalArgumentException("retirement changed original managed Catalog namespace/key");
        }
        final byte[] closure = admissions.originalAdmissionClosure();
        for (int attempt = 0; attempt < MAX_CAS_ATTEMPTS; attempt++) {
            intent.requireCurrent();
            admissions.requireCurrent();
            final var before = read();
            var marker = retirement(before.state(), plan.oldLineage());
            if (marker == null) {
                if (before.versionId() == null
                        || before.versionId() != domain.originalVersion()
                        || !Arrays.equals(Bytes.sha256(before.encoded()), domain.publicationDigest())
                        || !Arrays.equals(
                                retirementMembers(before.state(), pinStore.currentRecord(), migration, closure),
                                domain.memberCut())) {
                    throw new IllegalStateException(
                            "Source-frozen Catalog members/version changed; a Source successor is required");
                }
                marker = new CheckpointCatalogRetirementState(
                        plan.oldLineage(),
                        plan.oldStore(),
                        plan.oldDbIdentity(),
                        request.digest(),
                        intent.intentAt(),
                        Bytes.sha256(domain.canonicalBytes()),
                        closure,
                        -1,
                        null,
                        null,
                        null);
                final byte[] next = encode(before.state().withRetirement(marker));
                if (!retirementCas(next, before.versionId())) {
                    continue;
                }
                continue;
            }
            requireRetirementMarker(marker, intent, closure);
            if (!marker.anchored()) {
                // Ordinary record writers reject an unanchored barrier, so its exact first CAS survives restart.
                final var anchored = marker.anchor(before.versionId(), Bytes.sha256(before.encoded()));
                if (!retirementCas(encode(before.state().withRetirement(anchored)), before.versionId())) {
                    continue;
                }
                continue;
            }
            final var receipt = new TargetMigrationCatalogBarrierReceipt(
                    request.digest(),
                    intent.intentAt(),
                    domain,
                    marker.barrierVersion(),
                    marker.barrierDigest(),
                    marker.admissionClosure());
            final var barrier = new CheckpointRetirementBarrier(this, intent, admissions, receipt);
            barrier.requireCurrent();
            return barrier;
        }
        throw new IllegalStateException(
                "Catalog retirement adoption did not converge; original Source intent stays RETIRING");
    }

    /**
     * Only the original owner may discharge an exact stopped admission; missing ephemeral state alone is insufficient.
     */
    public void reconcileRetiringPinAdmission(CheckpointRetirementBarrier barrier, RecoveryPin exact) {
        barrier.requireCurrent();
        barrier.admissions.requirePinAttemptExited(exact);
        final var active = pinStore.currentRecord();
        if (active != null && active.pin().equals(exact)) {
            throw new IllegalStateException("original RecoveryPin is still active");
        }
        mutate(state -> changed(exact, state.withoutAdmission(exact)), barrier.admissions::requireCurrent);
    }

    void requireRetirementBarrier(CheckpointRetirementBarrier barrier, boolean drained) {
        if (barrier.owner != this) {
            throw new IllegalArgumentException("retirement barrier belongs to another original Catalog");
        }
        barrier.intent.requireCurrent();
        barrier.admissions.requireCurrent();
        final var state = read().state();
        final var marker = retirement(state, barrier.intent.migration().plan().oldLineage());
        requireRetirementMarker(marker, barrier.intent, barrier.receipt.originalAdmissionClosure());
        if (!marker.anchored()
                || marker.barrierVersion() != barrier.receipt.barrierVersion()
                || !Arrays.equals(marker.barrierDigest(), barrier.receipt.barrierRecordDigest())) {
            throw new IllegalStateException("actual Catalog barrier differs from the retained exact CAS receipt");
        }
        if (drained) {
            barrier.admissions.requireDrained(barrier.intent);
            final var active = pinStore.currentRecord();
            if (state.pinAdmissions().stream().anyMatch(pin -> pinMatches(pin, marker.lineage()))
                    || active != null && pinMatches(active.pin(), marker.lineage())) {
                throw new IllegalStateException("old Catalog still retains an admitted or active RecoveryPin");
            }
        }
        barrier.admissions.requireCurrent();
    }

    public void adoptRetired(
            TargetMigrationRetirementStore.AppliedConfirmation confirmation, CheckpointRetirementBarrier barrier) {
        Objects.requireNonNull(confirmation).requireCurrent();
        barrier.requireDrained();
        if (!confirmation.intent().intention().equals(barrier.intent.intention())) {
            throw new IllegalArgumentException("Catalog confirmation changed its original Source intent");
        }
        if (!confirmation.confirmation().catalogBarrier().equals(barrier.receipt)) {
            throw new IllegalArgumentException("Source confirmation changed the actual original Catalog CAS receipt");
        }
        mutate(
                state -> {
                    final var marker =
                            retirement(state, barrier.intent.migration().plan().oldLineage());
                    requireRetirementMarker(marker, barrier.intent, barrier.receipt.originalAdmissionClosure());
                    return changed(
                            marker,
                            state.withRetirement(marker.confirmed(
                                    Bytes.sha256(confirmation.confirmation().canonicalBytes()),
                                    confirmation.confirmedAt())));
                },
                () -> {
                    confirmation.requireCurrent();
                    barrier.admissions.requireCurrent();
                });
        barrier.requireCurrent();
    }

    /** Metadata for the original delete contract, never a restore/candidate/read admission after the barrier. */
    public CheckpointDeleteRequest retiringPublishedCheckpoint(
            CheckpointRetirementBarrier barrier, com.nereusstream.delay.protocol.CheckpointResource resource) {
        if (barrier.owner != this) {
            throw new IllegalArgumentException("checkpoint belongs to another original Catalog");
        }
        barrier.requireDrained();
        if (!Arrays.equals(
                resource.recoveryLineageId(), barrier.intent.migration().plan().oldLineage())) {
            throw new IllegalArgumentException("retirement selected a different recovery domain");
        }
        final var state = read().state();
        final var manifest = state.catalog().manifests().stream()
                .filter(m -> Arrays.equals(m.checkpointId(), resource.checkpointId()))
                .findFirst()
                .orElseThrow(() -> new IllegalStateException("original published checkpoint header is unavailable"));
        final var bound = state.catalog().manifestResources().get(Bytes.hex(resource.checkpointId()));
        if (bound == null || !Arrays.equals(bound.canonicalBytes(), resource.canonicalBytes())) {
            throw new IllegalStateException("published checkpoint has no exact original immutable provider binding");
        }
        return new CheckpointDeleteRequest(manifest, resource);
    }

    public void requireRetired(TargetMigrationRetirementStore.AppliedConfirmation actual) {
        actual.requireCurrent();
        final var marker = retirement(read().state(), actual.migration().plan().oldLineage());
        if (marker == null
                || marker.confirmedAt() == null
                || !marker.confirmedAt().equals(actual.confirmedAt())
                || !Arrays.equals(
                        marker.confirmationDigest(),
                        Bytes.sha256(actual.confirmation().canonicalBytes()))
                || !Arrays.equals(marker.intentDigest(), actual.intention().digest())) {
            throw new IllegalStateException(
                    "Catalog has not adopted the exact permanent Source retirement confirmation");
        }
    }

    /** Cold authentication reads the real permanent metadata; it grants no live deletion or reader capability. */
    public void requireHistoricalRetirement(
            com.nereusstream.delay.protocol.TargetMigrationRetirementRecord record, TargetMigrationRoot root) {
        record.requireRoot(root);
        if (!record.retired()) {
            return;
        } // Source RETIRING may legitimately precede metadata adoption.
        final var receipt = record.confirmation().catalogBarrier();
        if (!receipt.domain().namespace().equals(Bytes.hex(originalEvidenceNamespace()))
                || !receipt.domain().rootKey().equals(recordKey)) {
            throw new IllegalStateException("cold retirement changed its original actual Catalog namespace/key");
        }
        final var marker = retirement(read().state(), root.plan().oldLineage());
        if (marker == null
                || !marker.anchored()
                || !Arrays.equals(marker.intentDigest(), record.intention().digest())
                || !marker.intentAt().equals(record.intentAt())
                || marker.barrierVersion() != receipt.barrierVersion()
                || !Arrays.equals(marker.barrierDigest(), receipt.barrierRecordDigest())
                || !Arrays.equals(
                        marker.domainDigest(), Bytes.sha256(receipt.domain().canonicalBytes()))
                || !Arrays.equals(marker.admissionClosure(), receipt.originalAdmissionClosure())
                || marker.confirmedAt() != null
                        && (!marker.confirmedAt().equals(record.confirmedAt())
                                || !Arrays.equals(
                                        marker.confirmationDigest(),
                                        Bytes.sha256(record.confirmation().canonicalBytes())))) {
            throw new IllegalStateException("cold retirement has no matching original permanent Catalog adoption");
        }
    }

    private boolean retirementCas(byte[] value, Long expected) {
        try {
            putExact(value, expected);
            return true;
        } catch (KeyAlreadyExistsException | UnexpectedVersionIdException conflict) {
            return false;
        } catch (RuntimeException unknown) {
            if (Arrays.equals(read().encoded(), value)) {
                return true;
            }
            throw unknown;
        }
    }

    private static void requireRetirementMarker(
            CheckpointCatalogRetirementState marker,
            TargetMigrationRetirementStore.AppliedIntent intent,
            byte[] closure) {
        if (marker == null
                || !Arrays.equals(marker.intentDigest(), intent.intention().digest())
                || !marker.intentAt().equals(intent.intentAt())
                || !Arrays.equals(
                        marker.domainDigest(),
                        Bytes.sha256(intent.intention().inventory().catalog().canonicalBytes()))
                || !Arrays.equals(marker.admissionClosure(), closure)) {
            throw new IllegalStateException("Catalog marker is not adoption of the exact Source retirement/closure");
        }
    }

    private static byte[] retirementMembers(
            PublicationState state,
            OxiaSessionBoundRecoveryPinStore.PinRecord pin,
            TargetMigrationRoot migration,
            byte[] originalAdmissionClosure) {
        final byte[] lineage = migration.plan().oldLineage();
        if (originalAdmissionClosure == null
                || originalAdmissionClosure.length == 0
                || originalAdmissionClosure.length > TargetMigrationCatalogBarrierReceipt.MAX_CLOSURE_BYTES) {
            throw new IllegalArgumentException(
                    "complete original admission/member history is unavailable or exceeds the operation capacity");
        }
        final byte[] encoded = CanonicalProtobuf.message(out -> {
            CanonicalProtobuf.uint32(out, 1, 1);
            CanonicalProtobuf.bytes(out, 2, migration.plan().digest());
            CanonicalProtobuf.bytes(out, 3, migration.activatedAt().canonicalBytes());
            for (var manifest : state.catalog().manifests().stream()
                    .filter(m -> Arrays.equals(m.recoveryLineageId(), lineage))
                    .sorted(Comparator.comparing(m -> Bytes.hex(m.checkpointId())))
                    .toList()) {
                CanonicalProtobuf.bytes(out, 4, CanonicalProtobuf.message(entry -> {
                    CanonicalProtobuf.bytes(entry, 1, manifest.checkpointId());
                    CanonicalProtobuf.bytes(entry, 2, manifest.manifestSha256());
                    CanonicalProtobuf.bytes(entry, 3, uuidBytes(manifest.sourceStoreIncarnation()));
                    CanonicalProtobuf.bytes(entry, 4, manifest.dbIdentity());
                    final var resource = state.catalog().manifestResources().get(Bytes.hex(manifest.checkpointId()));
                    if (resource != null) {
                        CanonicalProtobuf.bytes(entry, 5, resource.canonicalBytes());
                    }
                }));
            }
            for (var upload : state.intents().stream()
                    .filter(i -> Arrays.equals(i.recoveryLineageId(), lineage))
                    .sorted(Comparator.comparing(OxiaSyncCheckpointPublicationBackend::intentIdentity))
                    .toList()) {
                CanonicalProtobuf.bytes(out, 5, upload.canonicalBytes());
            }
            for (var admission : state.pinAdmissions().stream()
                    .filter(p -> pinMatches(p, lineage))
                    .sorted(Comparator.comparing(p -> Bytes.hex(p.pinId())))
                    .toList()) {
                CanonicalProtobuf.bytes(out, 6, admission.canonicalBytes());
            }
            if (pin != null && pinMatches(pin.pin(), lineage)) {
                CanonicalProtobuf.bytes(out, 7, CanonicalProtobuf.message(entry -> {
                    CanonicalProtobuf.bytes(entry, 1, pin.pin().canonicalBytes());
                    CanonicalProtobuf.uint64(entry, 2, pin.version().versionId());
                }));
            }
            CanonicalProtobuf.bytes(out, 8, originalAdmissionClosure);
        });
        if (encoded.length > TargetMigrationRetirementInventory.CatalogDomain.MAX_MEMBER_CUT_BYTES) {
            throw new IllegalStateException(
                    "the complete old Catalog inventory exceeds this Source operation's finite capacity");
        }
        return encoded;
    }

    private static boolean pinMatches(RecoveryPin pin, byte[] lineage) {
        return Arrays.equals(pin.candidate().recoveryLineageId(), lineage)
                || Arrays.equals(pin.observedFloor().recoveryLineageId(), lineage);
    }

    private static byte[] uuidBytes(java.util.UUID value) {
        return java.nio.ByteBuffer.allocate(16)
                .putLong(value.getMostSignificantBits())
                .putLong(value.getLeastSignificantBits())
                .array();
    }

    private static CheckpointCatalogRetirementState retirement(PublicationState state, byte[] lineage) {
        return state.retirements().stream()
                .filter(r -> Arrays.equals(r.lineage(), lineage))
                .findFirst()
                .orElse(null);
    }

    private static boolean domainClosed(PublicationState state, byte[] lineage, byte[] store) {
        return state.retirements().stream().anyMatch(r -> r.matches(lineage, store));
    }

    private static void requireDomainOpen(PublicationState state, byte[] lineage, byte[] store) {
        if (domainClosed(state, lineage, store)) {
            throw new IllegalStateException("the exact old Catalog domain is irreversibly RETIRING/RETIRED");
        }
    }

    /** Original SDK namespace and exact Catalog key, independently bound from the legacy Catalog. */
    public byte[] migrationNamespace() {
        if (originalManagedOwner == null) {
            throw new IllegalStateException("migration requires the original managed Catalog SDK");
        }
        return Bytes.sha256(
                Bytes.utf8("nereus-delay-migration-publication-namespace\0"),
                originalEvidenceNamespace(),
                Bytes.lp32(Bytes.utf8(recordKey)));
    }

    /** Durable roll-forward metadata after the original authenticated image was actually published. */
    public void adoptMigration(
            com.nereusstream.delay.runtime.TargetMigrationStore.Activated applied,
            TargetCheckpointRootVerifier.AuthenticatedImage image,
            com.nereusstream.delay.ownership.TargetMigrationAssignmentReceipt receipt,
            Runnable protection) {
        receipt.requireApplied(applied);
        receipt.requireManifest(image.manifest());
        image.authenticate();
        if (!Arrays.equals(receipt.catalogNamespace(), migrationNamespace())) {
            throw new IllegalArgumentException("migration adoption changed original Catalog namespace");
        }
        final Runnable current = () -> {
            protection.run();
            applied.requireCurrent();
            image.requireCurrent();
        };
        mutate(
                state -> {
                    final var catalog = RecoveryCatalog.fromSnapshot(state.catalog());
                    final var published =
                            catalog.manifest(image.manifest().checkpointId()).orElseThrow();
                    if (!Arrays.equals(
                            published.canonicalJsonBytes(), image.manifest().canonicalJsonBytes())) {
                        throw new IllegalStateException("migration post-A image is not the exact published Manifest");
                    }
                    catalog.validatePublishedRestoreCandidate(published);
                    if (state.migration() != null
                            && !Arrays.equals(state.migration().canonicalBytes(), receipt.canonicalBytes())) {
                        throw new IllegalStateException("Catalog already adopted another exact migration fact");
                    }
                    return changed(receipt, state.withMigration(receipt));
                },
                current);
        requireMigration(receipt, image.manifest());
        current.run();
    }

    /** Exact durable reread also used after a lost metadata response and before Source service. */
    public void requireMigration(
            com.nereusstream.delay.ownership.TargetMigrationAssignmentReceipt receipt, CheckpointManifest expected) {
        if (!Arrays.equals(receipt.catalogNamespace(), migrationNamespace())) {
            throw new IllegalStateException("migration metadata uses another SDK namespace");
        }
        final var state = read().state();
        if (state.migration() == null || !Arrays.equals(state.migration().canonicalBytes(), receipt.canonicalBytes())) {
            throw new IllegalStateException("original Catalog has not adopted the exact Source A");
        }
        receipt.requireManifest(expected);
        final var catalog = RecoveryCatalog.fromSnapshot(state.catalog());
        final var actual = catalog.manifest(expected.checkpointId()).orElseThrow();
        if (!Arrays.equals(actual.canonicalJsonBytes(), expected.canonicalJsonBytes())) {
            throw new IllegalStateException("migration adopted Manifest changed");
        }
        catalog.validatePublishedRestoreCandidate(actual);
    }

    record MigrationVersions(long catalog, long pin) {}

    /** The durable Catalog and the ephemeral Pin can change independently, including same-value Pin recreation. */
    MigrationVersions requireMigrationRecovery(
            TargetCheckpointInstallIntent install,
            RecoveryCandidateRef base,
            RecoveryPin pin,
            OxiaSyncWorkerAssignmentBackend assignments,
            WorkerAssignmentAuthority.Publication expected,
            OwnerLease lease,
            long now,
            com.nereusstream.delay.protocol.TargetQuotaMutation frontier) {
        final var namespace = migrationNamespace();
        final var current = assignments.requireMigrationAssignment(originalManagedOwner, expected);
        final var receipt = current.migration();
        final var source = current.assignment().sourceAssignment();
        source.activationBarrier().validatePosition(receipt.activation().source());
        final var stored = readPersistentState();
        final var state = stored.state();
        if (!Arrays.equals(namespace, receipt.catalogNamespace())
                || state.migration() == null
                || !Arrays.equals(state.migration().canonicalBytes(), receipt.canonicalBytes())) {
            throw new IllegalStateException("migration recovery lost its exact original Catalog adoption");
        }
        requirePinAdmission(state, pin);
        requireDomainOpen(state, base.recoveryLineageId(), install.targetIncarnation());
        final var retired = new HashSet<String>();
        for (var retirement : state.retirements()) {
            retired.add(Bytes.hex(retirement.store()));
        }
        RecoveryCatalog.fromSnapshot(state.catalog())
                .requireMigrationRecovery(receipt, install, base, pin, frontier, retired);

        final var observed = originalManagedOwner
                .current(source.shardId())
                .orElseThrow(() -> new IllegalStateException("migration recovery lost the original Owner Lease"));
        final var active = pinStore.currentRecord();
        if (!observed.sameIdentity(lease)
                || !observed.validAt(now)
                || observed.state() == ShardLifecycleState.UNASSIGNED
                || observed.state() == ShardLifecycleState.FENCED
                || observed.state() == ShardLifecycleState.FAILED
                || !Arrays.equals(source.assignmentId(), observed.sourceAssignmentId())
                || source.assignmentEpoch() != observed.sourceAssignmentEpoch()
                || !observed.matchesTargetPublishOwner(pin.owner())
                || !Arrays.equals(observed.sessionIdentity(), originalManagedOwner.connectedSessionIdentity())
                || !Arrays.equals(observed.sessionIdentity(), pin.oxiaSessionIdentityDigest())
                || active == null
                || active.version().versionId() < 0
                || !pin.equals(active.pin())) {
            throw new IllegalStateException("migration recovery lost its Owner, assignment, session or active Pin");
        }
        return new MigrationVersions(stored.versionId(), active.version().versionId());
    }

    /** Reads the exact already-published immutable pair; it creates no Pin or restoration authority. */
    public CheckpointDownloadRequest publishedDownload(com.nereusstream.delay.protocol.RecoveryCandidateRef candidate) {
        Objects.requireNonNull(candidate, "candidate");
        final var state = read().state();
        requireDomainOpen(state, candidate.recoveryLineageId(), candidate.storeIncarnation());
        final var snapshot = state.catalog();
        final var catalog = RecoveryCatalog.fromSnapshot(snapshot);
        final var manifest = catalog.manifest(candidate.checkpointId()).orElseThrow();
        catalog.validatePublishedRestoreCandidate(manifest);
        if (!Bytes.constantTimeEquals(manifest.recoveryLineageId(), candidate.recoveryLineageId())
                || !Bytes.constantTimeEquals(manifest.manifestSha256(), candidate.manifestSha256())) {
            throw new IllegalArgumentException("published download changed its original candidate identity");
        }
        final var resource = snapshot.manifestResources().get(Bytes.hex(candidate.checkpointId()));
        return new CheckpointDownloadRequest(
                manifest, Objects.requireNonNull(resource, "published checkpoint has no bound immutable resource"));
    }

    @Override
    public CheckpointUploadIntent create(final CheckpointUploadIntent pending) {
        return create(pending, () -> {});
    }

    /** Caller-held Owner/namespace/Source/resource protection is rechecked around each metadata CAS step. */
    public CheckpointUploadIntent create(CheckpointUploadIntent pending, Runnable protection) {
        requirePending(pending);
        Objects.requireNonNull(protection, "protection");
        return mutate(
                state -> {
                    validateScope(state, pending.shard().shardId());
                    requireDomainOpen(state, pending.recoveryLineageId(), pending.sourceStoreIncarnation());
                    final CheckpointUploadIntent existing = findIntent(state, pending);
                    if (existing != null) {
                        if (!existing.equals(pending)) {
                            throw new IllegalStateException("checkpoint upload intent CAS conflict");
                        }
                        return unchanged(existing, state);
                    }
                    return changed(pending, state.withIntent(pending));
                },
                protection);
    }

    @Override
    public CheckpointUploadIntent publish(
            final CheckpointUploadIntent expectedPending, final CheckpointResource resource) {
        requirePending(expectedPending);
        Objects.requireNonNull(resource, "resource");
        return mutate(state -> {
            requireDomainOpen(state, expectedPending.recoveryLineageId(), expectedPending.sourceStoreIncarnation());
            final CheckpointUploadIntent existing = requireExactPending(state, expectedPending);
            final CheckpointUploadIntent next =
                    nextIntent(expectedPending, CheckpointUploadState.PUBLISHED, resource, null);
            if (existing.equals(next)) {
                return unchanged(existing, state);
            }
            return changed(next, state.withIntent(next));
        });
    }

    @Override
    public Optional<CheckpointUploadIntent> currentPublishedFor(final CheckpointUploadIntent expectedPending) {
        requirePending(expectedPending);
        final CheckpointUploadIntent current = findIntent(read().state(), expectedPending);
        if (current == null || current.state() != CheckpointUploadState.PUBLISHED) {
            return Optional.empty();
        }
        final CheckpointUploadIntent expected =
                nextIntent(expectedPending, CheckpointUploadState.PUBLISHED, current.publishedManifest(), null);
        return current.equals(expected) ? Optional.of(current) : Optional.empty();
    }

    @Override
    public CheckpointUploadIntent beginReaping(
            final CheckpointUploadIntent expectedPending, final TrustedUtcIntervalEvidence evidence) {
        requirePending(expectedPending);
        Objects.requireNonNull(evidence, "evidence");
        evidence.requireEarliestAtLeast(expectedPending.uploadDeadlineEpochMs());
        return mutate(state -> {
            final CheckpointUploadIntent existing = findIntent(state, expectedPending);
            final CheckpointUploadIntent next =
                    nextIntent(expectedPending, CheckpointUploadState.REAPING, null, evidence);
            if (existing != null && existing.equals(next)) {
                return unchanged(existing, state);
            }
            if (existing == null || !existing.equals(expectedPending)) {
                throw new IllegalStateException("checkpoint upload intent expected value does not match current state");
            }
            return changed(next, state.withIntent(next));
        });
    }

    @Override
    public CheckpointUploadIntent beginReaping(
            final CheckpointUploadIntent expectedPending,
            final TrustedUtcIntervalEvidence evidence,
            final RecoveryCatalogAuthority catalog) {
        final CheckpointReapingGuard.Decision decision =
                CheckpointReapingGuard.evaluate(expectedPending, evidence, catalog);
        if (decision != CheckpointReapingGuard.Decision.REAPING_ALLOWED) {
            throw new IllegalStateException("checkpoint reaping guard rejected: " + decision);
        }
        return beginReaping(expectedPending, evidence);
    }

    @Override
    public Optional<CheckpointUploadIntent> current(final CheckpointUploadIntent identity) {
        Objects.requireNonNull(identity, "identity");
        return Optional.ofNullable(findIntent(read().state(), identity));
    }

    /**
     * Commits the provider object identity, PUBLISHED intent and catalog
     * manifest in one canonical Oxia record CAS.
     */
    @Override
    public CheckpointUploadIntent publishUploadedCheckpointAtomically(
            final CheckpointUploadIntent expectedPending,
            final CheckpointResource resource,
            final CheckpointManifest manifest,
            final long expectedCatalogGeneration) {
        return publishUploadedCheckpointAtomically(
                expectedPending, resource, manifest, expectedCatalogGeneration, null);
    }

    @Override
    public CheckpointUploadIntent publishTargetUploadedCheckpointAtomically(
            CheckpointUploadIntent pending,
            CheckpointResource resource,
            TargetCheckpointRootVerifier.AuthenticatedImage image,
            long generation) {
        Objects.requireNonNull(image, "image").authenticate();
        final var result = publishUploadedCheckpointAtomically(pending, resource, image.manifest(), generation, image);
        image.requireCurrent();
        return result;
    }

    private CheckpointUploadIntent publishUploadedCheckpointAtomically(
            CheckpointUploadIntent expectedPending,
            CheckpointResource resource,
            CheckpointManifest manifest,
            long expectedCatalogGeneration,
            TargetCheckpointRootVerifier.AuthenticatedImage image) {
        requirePending(expectedPending);
        Objects.requireNonNull(resource, "resource");
        Objects.requireNonNull(manifest, "manifest");
        validateUploadedObject(expectedPending, resource, manifest);
        if (expectedCatalogGeneration != expectedPending.baseCatalogGeneration()) {
            throw new IllegalStateException("upload intent base catalog generation does not match publication CAS");
        }
        return mutate(
                state -> {
                    if (image != null) {
                        image.requireCurrent();
                    }
                    requireDomainOpen(
                            state, expectedPending.recoveryLineageId(), expectedPending.sourceStoreIncarnation());
                    final CheckpointUploadIntent existing = requireExactPendingOrPublished(state, expectedPending);
                    final CheckpointUploadIntent published =
                            nextIntent(expectedPending, CheckpointUploadState.PUBLISHED, resource, null);
                    final RecoveryCatalog catalog = RecoveryCatalog.fromSnapshot(state.catalog());
                    if (existing.state() == CheckpointUploadState.PUBLISHED) {
                        if (!existing.equals(published)) {
                            throw new IllegalStateException(
                                    "checkpoint published intent identity conflicts with request");
                        }
                        if (image == null) {
                            catalog.publishUploadedCheckpoint(existing, manifest, expectedCatalogGeneration);
                        } else {
                            catalog.publishTargetUploadedCheckpoint(existing, image, expectedCatalogGeneration);
                        }
                        return unchanged(existing, state.withCatalog(catalog.snapshot()));
                    }
                    if (image == null) {
                        catalog.publishUploadedCheckpoint(published, manifest, expectedCatalogGeneration);
                    } else {
                        catalog.publishTargetUploadedCheckpoint(published, image, expectedCatalogGeneration);
                    }
                    return changed(
                            published, state.withCatalog(catalog.snapshot()).withIntent(published));
                },
                image == null ? () -> {} : image::requireCurrent);
    }

    @Override
    public RecoveryCatalog.Publication publish(
            final CheckpointManifest manifest, final long expectedCatalogGeneration) {
        Objects.requireNonNull(manifest, "manifest");
        manifest.validateLimits(manifestLimits);
        return mutate(state -> {
            validateScope(state, manifest.shardId());
            requireDomainOpen(state, manifest.recoveryLineageId(), uuidBytes(manifest.sourceStoreIncarnation()));
            final RecoveryCatalog catalog = RecoveryCatalog.fromSnapshot(state.catalog());
            final RecoveryCatalog.Publication result = catalog.publish(manifest, expectedCatalogGeneration);
            return changed(result, state.withCatalog(catalog.snapshot()));
        });
    }

    @Override
    public RecoveryFloor advanceFloor(
            final byte[] checkpointId, final long expectedCatalogGeneration, final byte[] evidenceCursorDigest) {
        return mutate(state -> {
            final var manifest = state.catalog().manifests().stream()
                    .filter(m -> Arrays.equals(m.checkpointId(), checkpointId))
                    .findFirst()
                    .orElseThrow();
            requireDomainOpen(state, manifest.recoveryLineageId(), uuidBytes(manifest.sourceStoreIncarnation()));
            final RecoveryCatalog catalog = RecoveryCatalog.fromSnapshot(state.catalog());
            final RecoveryFloor result =
                    catalog.advanceFloor(checkpointId, expectedCatalogGeneration, evidenceCursorDigest);
            return changed(result, state.withCatalog(catalog.snapshot()));
        });
    }

    @Override
    public RecoveryFloorRef advanceFloor(
            final byte[] checkpointId,
            final long expectedCatalogGeneration,
            final List<EvidenceCursor> evidenceCursors) {
        return mutate(state -> {
            final var manifest = state.catalog().manifests().stream()
                    .filter(m -> Arrays.equals(m.checkpointId(), checkpointId))
                    .findFirst()
                    .orElseThrow();
            requireDomainOpen(state, manifest.recoveryLineageId(), uuidBytes(manifest.sourceStoreIncarnation()));
            final RecoveryCatalog catalog = RecoveryCatalog.fromSnapshot(state.catalog());
            final RecoveryFloorRef result =
                    catalog.advanceFloor(checkpointId, expectedCatalogGeneration, evidenceCursors);
            return changed(result, state.withCatalog(catalog.snapshot()));
        });
    }

    /**
     * Reconciles an already committed atomic publication. A retry is
     * successful only when both the exact PUBLISHED intent and catalog
     * projection are present in the same authority record.
     */
    @Override
    public RecoveryCatalog.Publication publishUploadedCheckpoint(
            final CheckpointUploadIntent publishedIntent,
            final CheckpointManifest manifest,
            final long expectedCatalogGeneration) {
        return publishUploadedCheckpoint(publishedIntent, manifest, expectedCatalogGeneration, null);
    }

    @Override
    public RecoveryCatalog.Publication publishTargetUploadedCheckpoint(
            CheckpointUploadIntent published, TargetCheckpointRootVerifier.AuthenticatedImage image, long generation) {
        Objects.requireNonNull(image, "image").authenticate();
        final var result = publishUploadedCheckpoint(published, image.manifest(), generation, image);
        image.requireCurrent();
        return result;
    }

    private RecoveryCatalog.Publication publishUploadedCheckpoint(
            CheckpointUploadIntent publishedIntent,
            CheckpointManifest manifest,
            long expectedCatalogGeneration,
            TargetCheckpointRootVerifier.AuthenticatedImage image) {
        Objects.requireNonNull(publishedIntent, "publishedIntent");
        Objects.requireNonNull(manifest, "manifest");
        if (publishedIntent.state() != CheckpointUploadState.PUBLISHED) {
            throw new IllegalArgumentException("catalog publication requires a PUBLISHED upload intent");
        }
        return mutate(
                state -> {
                    if (image != null) {
                        image.requireCurrent();
                    }
                    requireDomainOpen(
                            state, publishedIntent.recoveryLineageId(), publishedIntent.sourceStoreIncarnation());
                    final CheckpointUploadIntent current = findIntent(state, publishedIntent);
                    if (current == null || !current.equals(publishedIntent)) {
                        throw new IllegalStateException("published upload intent is not the exact authority value");
                    }
                    final RecoveryCatalog catalog = RecoveryCatalog.fromSnapshot(state.catalog());
                    final RecoveryCatalog.Publication result = image == null
                            ? catalog.publishUploadedCheckpoint(publishedIntent, manifest, expectedCatalogGeneration)
                            : catalog.publishTargetUploadedCheckpoint(
                                    publishedIntent, image, expectedCatalogGeneration);
                    return changed(result, state.withCatalog(catalog.snapshot()));
                },
                image == null ? () -> {} : image::requireCurrent);
    }

    @Override
    public Optional<CheckpointManifest> manifest(final byte[] checkpointId) {
        final var state = read().state();
        final var result = RecoveryCatalog.fromSnapshot(state.catalog()).manifest(checkpointId);
        result.ifPresent(value ->
                requireDomainOpen(state, value.recoveryLineageId(), uuidBytes(value.sourceStoreIncarnation())));
        return result;
    }

    @Override
    public Optional<RecoveryFloor> currentFloor() {
        final var state = read().state();
        final var result = RecoveryCatalog.fromSnapshot(state.catalog()).currentFloor();
        result.ifPresent(value -> requireDomainOpen(state, value.recoveryLineageId(), null));
        return result;
    }

    @Override
    public Optional<RecoveryFloorRef> currentFloorRef() {
        final var state = read().state();
        final var result = RecoveryCatalog.fromSnapshot(state.catalog()).currentFloorRef();
        result.ifPresent(value -> requireDomainOpen(state, value.recoveryLineageId(), null));
        return result;
    }

    @Override
    public void validatePublishedRestoreCandidate(final CheckpointManifest candidate) {
        final var state = read().state();
        requireDomainOpen(state, candidate.recoveryLineageId(), uuidBytes(candidate.sourceStoreIncarnation()));
        RecoveryCatalog.fromSnapshot(state.catalog()).validatePublishedRestoreCandidate(candidate);
    }

    @Override
    public Optional<RecoveryCatalog.FloorCoverage> proveFloorCoverage(
            final byte[] candidateCheckpointId,
            final long requiredMutationSequence,
            final SourcePosition... requiredPositions) {
        final var state = read().state();
        final var selected = state.catalog().manifests().stream()
                .filter(m -> Arrays.equals(m.checkpointId(), candidateCheckpointId))
                .findFirst()
                .orElseThrow();
        requireDomainOpen(state, selected.recoveryLineageId(), uuidBytes(selected.sourceStoreIncarnation()));
        return RecoveryCatalog.fromSnapshot(state.catalog())
                .proveFloorCoverage(candidateCheckpointId, requiredMutationSequence, requiredPositions);
    }

    @Override
    public void validateLocalStoreRecovery(final ShardId shardId, final StoreRecoveryMetadata localMetadata) {
        final var state = read().state();
        requireDomainOpen(state, localMetadata.lineageId(), null);
        RecoveryCatalog.fromSnapshot(state.catalog()).validateLocalStoreRecovery(shardId, localMetadata);
    }

    @Override
    public RecoveryPin createRecoveryPin(final RecoveryPin pin) {
        final RecoveryPin requested = Objects.requireNonNull(pin, "pin");
        reservePinAdmission(requested);
        return pinStore.create(
                requested,
                () -> {
                    final PublicationState state = read().state();
                    requirePinAdmission(state, requested);
                    final RecoveryCatalog catalog = RecoveryCatalog.fromSnapshot(state.catalog());
                    catalog.createRecoveryPin(requested);
                },
                () -> {
                    final var state = read().state();
                    requirePinAdmission(state, requested);
                    return state.catalog().catalogGeneration();
                });
    }

    @Override
    public void releaseRecoveryPin(final RecoveryPin pin) {
        pinStore.release(Objects.requireNonNull(pin, "pin"));
        mutate(state -> changed(pin, state.withoutAdmission(pin)));
    }

    @Override
    public RecoveryPin replaceRecoveryPin(RecoveryPin expected, RecoveryPin replacement) {
        reservePinAdmission(replacement);
        final var result = pinStore.replace(
                expected,
                replacement,
                () -> {
                    final var state = read().state();
                    requirePinAdmission(state, replacement);
                    final RecoveryCatalog catalog = RecoveryCatalog.fromSnapshot(state.catalog());
                    catalog.createRecoveryPin(replacement);
                },
                () -> {
                    final var state = read().state();
                    requirePinAdmission(state, replacement);
                    return state.catalog().catalogGeneration();
                });
        mutate(state -> changed(result, state.withoutAdmission(expected)));
        return result;
    }

    private void reservePinAdmission(RecoveryPin pin) {
        mutate(state -> {
            requireDomainOpen(state, pin.candidate().recoveryLineageId(), null);
            requireDomainOpen(state, pin.observedFloor().recoveryLineageId(), null);
            RecoveryCatalog.fromSnapshot(state.catalog()).createRecoveryPin(pin);
            return changed(pin, state.withAdmission(pin));
        });
    }

    private static void requirePinAdmission(PublicationState state, RecoveryPin pin) {
        requireDomainOpen(state, pin.candidate().recoveryLineageId(), null);
        requireDomainOpen(state, pin.observedFloor().recoveryLineageId(), null);
        if (state.pinAdmissions().stream().noneMatch(pin::equals)) {
            throw new IllegalStateException("RecoveryPin has no exact durable Catalog admission");
        }
    }

    @Override
    public Optional<RecoveryPin> activeRecoveryPin() {
        return pinStore.active();
    }

    /** Full image audits plus exact publication/pin projections; this is an input bound, not an RSS certification. */
    public static long recoveryProtectionInputWindowBytes(
            List<TargetCheckpointRootVerifier.AuthenticatedImage> images) {
        if (images == null || images.isEmpty() || images.size() > 3) {
            throw new IllegalArgumentException("only Floor, pin candidate and observed-Floor images are accepted");
        }
        long bytes = 8L * MAX_STATE_BYTES + 64L * 1024;
        for (var image : images) {
            bytes = Math.addExact(bytes, Objects.requireNonNull(image).authenticationInputWindowBytes());
        }
        return bytes;
    }

    /**
     * Actual original managed SDK observations and fully authenticated exact Native51 image copies.
     * This does not acquire/replace a Pin, fence future pin admission or authorize payload retirement.
     * The caller must hold the original deployment/admission and image/Source protections separately.
     */
    public EvidenceRecoveryProtection captureEvidenceRecoveryProtection(
            com.nereusstream.delay.runtime.TargetEvidenceRetirementStore.AppliedIntent intent,
            List<TargetCheckpointRootVerifier.AuthenticatedImage> images,
            BoundedReadBudget reads,
            Runnable current) {
        return captureRecoveryProtection(intent, null, null, images, reads, current);
    }

    public EvidenceRecoveryProtection captureHistoricalRecoveryProtection(
            com.nereusstream.delay.runtime.TargetEvidenceRetirementStore.AppliedIntent intent,
            com.nereusstream.delay.protocol.SystemMutation confirmation,
            SourcePosition confirmationSource,
            List<TargetCheckpointRootVerifier.AuthenticatedImage> images,
            BoundedReadBudget reads,
            Runnable current) {
        if (Objects.requireNonNull(confirmation).type()
                != com.nereusstream.delay.protocol.SystemMutationType.RESOURCE_DELETE_CONFIRMED) {
            throw new IllegalArgumentException("historical confirmation frame required");
        }
        com.nereusstream.delay.protocol.TargetSourcePosition.requireBounded(confirmationSource);
        return captureRecoveryProtection(intent, confirmation, confirmationSource, images, reads, current);
    }

    private EvidenceRecoveryProtection captureRecoveryProtection(
            com.nereusstream.delay.runtime.TargetEvidenceRetirementStore.AppliedIntent intent,
            com.nereusstream.delay.protocol.SystemMutation confirmation,
            SourcePosition confirmationSource,
            List<TargetCheckpointRootVerifier.AuthenticatedImage> images,
            BoundedReadBudget reads,
            Runnable current) {
        recoveryProtectionInputWindowBytes(images);
        Objects.requireNonNull(reads);
        Objects.requireNonNull(current);
        if (reads.maxBytes() == Long.MAX_VALUE) {
            throw new IllegalArgumentException("finite recovery metadata reads required");
        }
        final byte[] namespace = originalEvidenceNamespace();
        current.run();
        final var before = readEvidenceState(reads);
        requireDomainOpen(
                before.state(),
                Objects.requireNonNull(intent).record().copy().resource().recoveryLineage(),
                null);
        final var catalog = RecoveryCatalog.fromSnapshot(before.state.catalog());
        final var floor = catalog.currentFloorRef()
                .orElseThrow(() -> new IllegalStateException("actual typed Recovery Floor is unavailable"));
        final var actual = Objects.requireNonNull(intent).record();
        final var resource = actual.copy().resource();
        if (!Arrays.equals(floor.recoveryLineageId(), resource.recoveryLineage())
                || !floor.appliedSourcePosition().shardId().equals(resource.shard())) {
            throw new IllegalStateException("Recovery Floor differs from original retirement SHARD/lineage");
        }
        // Proves complete published ancestry, not just a Floor scalar or a supplied Manifest.
        catalog.proveFloorCoverage(
                        floor.checkpointId(),
                        actual.appliedAt().sequence(),
                        actual.appliedAt().source(),
                        actual.body().context().preparedCut().source())
                .orElseThrow(
                        () -> new IllegalStateException("published Floor does not cover the actual Source intent"));
        final var pin = pinStore.readForProtection(reads);
        current.run();
        final var available = new java.util.HashMap<String, TargetCheckpointRootVerifier.AuthenticatedImage>();
        for (var image : images) {
            if (available.putIfAbsent(Bytes.hex(image.manifest().checkpointId()), image) != null) {
                throw new IllegalArgumentException("ambiguous duplicate recovery protection image");
            }
        }
        final var copies = new java.util.LinkedHashMap<String, TargetCheckpointRootVerifier.EvidenceCopy>();
        authenticateRecoveryImage(
                catalog,
                floor.checkpointId(),
                floor.manifestSha256(),
                intent,
                confirmation,
                confirmationSource,
                available,
                copies,
                reads,
                current);
        if (pin != null) {
            catalog.validateRetainedRecoveryPin(pin.pin());
            if (!pin.pin().shard().shardId().equals(resource.shard())) {
                throw new IllegalStateException("active RecoveryPin belongs to another Source SHARD");
            }
            final var candidate = pin.pin().candidate();
            authenticateRecoveryImage(
                    catalog,
                    candidate.checkpointId(),
                    candidate.manifestSha256(),
                    intent,
                    confirmation,
                    confirmationSource,
                    available,
                    copies,
                    reads,
                    current);
            final var observed = pin.pin().observedFloor();
            authenticateRecoveryImage(
                    catalog,
                    observed.checkpointId(),
                    observed.manifestSha256(),
                    intent,
                    confirmation,
                    confirmationSource,
                    available,
                    copies,
                    reads,
                    current);
        }
        if (copies.size() != available.size()) {
            throw new IllegalArgumentException(
                    "unrelated recovery images cannot replace the actual Floor/Pin selection");
        }
        final var protection = new EvidenceRecoveryProtection(
                this,
                namespace,
                before.versionId,
                Bytes.sha256(before.encoded),
                floor,
                pin,
                List.copyOf(copies.values()));
        protection.requireFor(intent);
        protection.requireCurrent(reads, current);
        return protection;
    }

    private void authenticateRecoveryImage(
            RecoveryCatalog catalog,
            byte[] id,
            byte[] digest,
            com.nereusstream.delay.runtime.TargetEvidenceRetirementStore.AppliedIntent intent,
            com.nereusstream.delay.protocol.SystemMutation confirmation,
            SourcePosition confirmationSource,
            java.util.Map<String, TargetCheckpointRootVerifier.AuthenticatedImage> images,
            java.util.Map<String, TargetCheckpointRootVerifier.EvidenceCopy> copies,
            BoundedReadBudget reads,
            Runnable current) {
        final var published = catalog.manifest(id)
                .orElseThrow(() -> new IllegalStateException("protected recovery Manifest is not actually published"));
        if (!Arrays.equals(published.manifestSha256(), digest)) {
            throw new IllegalStateException("protected recovery Manifest hash changed");
        }
        final String key = Bytes.hex(id);
        if (copies.containsKey(key)) {
            return;
        }
        final var image =
                Objects.requireNonNull(images.get(key), "complete actual protected recovery image is unavailable");
        if (!Arrays.equals(image.manifest().canonicalJsonBytes(), published.canonicalJsonBytes())) {
            throw new IllegalStateException("recovery image changes the actual published Manifest");
        }
        if (!reads.beforeTimedWork()) {
            throw reads.incomplete();
        }
        current.run();
        final TargetCheckpointRootVerifier.EvidenceCopy copy = confirmation == null
                ? image.authenticateRetiringCopy(intent)
                : image.authenticateHistoricalCopy(intent, confirmation, confirmationSource);
        current.run();
        if (!reads.beforeTimedWork()) {
            throw reads.incomplete();
        }
        copies.put(key, copy);
    }
    /** Separate native reclaim identity binds the actual SDK namespace AND this exact publication record. */
    public byte[] nativeReclaimNamespace() {
        if (originalManagedOwner == null) {
            throw new IllegalStateException("Native reclaim requires original managed publication SDK");
        }
        return Bytes.sha256(
                Bytes.utf8("nereus-delay-native-reclaim-publication-namespace\0"),
                originalEvidenceNamespace(),
                Bytes.lp32(Bytes.utf8(recordKey)));
    }

    /** Uses actual typed Floor/namespace data; caller candidates still need original Native and full image checks. */
    public com.nereusstream.delay.protocol.TargetResourceReclaimBody selectNativeReclaimBody(
            com.nereusstream.delay.protocol.TargetQuotaScope scope,
            byte[] lineage,
            byte[] deploymentRoot,
            long retryUntil,
            List<com.nereusstream.delay.protocol.TargetQuotaAttemptBudget> candidates,
            BoundedReadBudget reads,
            Runnable current) {
        if (reads.maxBytes() == Long.MAX_VALUE) {
            throw new IllegalArgumentException("finite Native Floor reads required");
        }
        current.run();
        final var stored = readEvidenceState(reads);
        requireDomainOpen(stored.state(), lineage, null);
        if (stored.state.shard() == null || !stored.state.shard().equals(scope.shard())) {
            throw new IllegalStateException("Native selection changed actual publication Shard");
        }
        final var floor = RecoveryCatalog.fromSnapshot(stored.state.catalog())
                .currentFloorRef()
                .orElseThrow(() -> new IllegalStateException("Native selection requires actual typed Floor"));
        final List<com.nereusstream.delay.protocol.TargetResourceReclaimBody.Operation> operations = new ArrayList<>();
        for (var expected : candidates) {
            operations.add(
                    new com.nereusstream.delay.protocol.TargetResourceReclaimBody.UnusedAttemptReserve(expected));
        }
        final var body = new com.nereusstream.delay.protocol.TargetResourceReclaimBody(
                scope, lineage, deploymentRoot, nativeReclaimNamespace(), retryUntil, floor, operations);
        current.run();
        if (!reads.beforeTimedWork()) {
            throw reads.incomplete();
        }
        return body;
    }

    public com.nereusstream.delay.protocol.TargetResourceReclaimBody selectNativeReclaimOperations(
            com.nereusstream.delay.protocol.TargetQuotaScope scope,
            byte[] lineage,
            byte[] deploymentRoot,
            long retryUntil,
            List<com.nereusstream.delay.protocol.TargetResourceReclaimBody.Operation> operations,
            BoundedReadBudget reads,
            Runnable current) {
        if (reads.maxBytes() == Long.MAX_VALUE) {
            throw new IllegalArgumentException("finite actual inline Floor reads required");
        }
        current.run();
        final var stored = readEvidenceState(reads);
        requireDomainOpen(stored.state(), lineage, null);
        if (stored.state.shard() == null || !stored.state.shard().equals(scope.shard())) {
            throw new IllegalStateException("reclaim operation selection changed actual publication Shard");
        }
        final var floor = RecoveryCatalog.fromSnapshot(stored.state.catalog())
                .currentFloorRef()
                .orElseThrow();
        final var body = new com.nereusstream.delay.protocol.TargetResourceReclaimBody(
                scope, lineage, deploymentRoot, nativeReclaimNamespace(), retryUntil, floor, operations);
        current.run();
        if (!reads.beforeTimedWork()) {
            throw reads.incomplete();
        }
        return body;
    }
    /** Fresh GC requests must use the still-current Floor, never a historical decision copied from an image. */
    public com.nereusstream.delay.protocol.TargetResourceReclaimBody freezeInlinePayloadSourceFacts(
            com.nereusstream.delay.protocol.TargetResourceReclaimBody draft,
            List<TargetCheckpointRootVerifier.AuthenticatedImage> images,
            BoundedReadBudget reads,
            long maximumBytes,
            Runnable current) {
        return freezeReclaimSourceFacts(draft, images, reads, maximumBytes, current);
    }

    public com.nereusstream.delay.protocol.TargetResourceReclaimBody freezeReclaimSourceFacts(
            com.nereusstream.delay.protocol.TargetResourceReclaimBody draft,
            List<TargetCheckpointRootVerifier.AuthenticatedImage> images,
            BoundedReadBudget reads,
            long maximumBytes,
            Runnable current) {
        final long window = maximumBytes
                - recoveryProtectionInputWindowBytes(images)
                - 4L * (draft.maximumCanonicalBytes() + 4096L);
        if (window <= 0 || reads.maxBytes() == Long.MAX_VALUE) {
            throw new IllegalStateException("SourceFacts collection has no original bounded input/read reservation");
        }
        current.run();
        final var before = readEvidenceState(reads);
        requireDomainOpen(before.state(), draft.lineage(), null);
        final var catalog = RecoveryCatalog.fromSnapshot(before.state.catalog());
        if (!draft.floor().equals(catalog.currentFloorRef().orElseThrow())
                || !Arrays.equals(draft.namespace(), nativeReclaimNamespace())) {
            throw new IllegalStateException("SourceFacts selection changed actual Floor/namespace");
        }
        final var image = images.stream()
                .filter(i ->
                        Arrays.equals(i.manifest().checkpointId(), draft.floor().checkpointId()))
                .findFirst()
                .orElseThrow();
        final var frozen = draft.uncommittedObjectReclaim()
                ? image.freezeUncommittedObjectFacts(draft, window)
                : draft.nativeRetainedReclaim()
                        ? image.freezeNativeRetainedFacts(draft, window)
                        : image.freezeInlinePayloadSourceFacts(draft, window);
        current.run();
        final var after = readEvidenceState(reads);
        if (before.versionId != after.versionId || !Arrays.equals(before.encoded, after.encoded)) {
            throw new IllegalStateException("Catalog changed during original SourceFacts collection");
        }
        if (!reads.beforeTimedWork()) {
            throw reads.incomplete();
        }
        return frozen;
    }

    public NativeRecoveryProtection captureNewNativeRecoveryProtection(
            com.nereusstream.delay.protocol.SystemMutation input,
            List<TargetCheckpointRootVerifier.AuthenticatedImage> images,
            BoundedReadBudget reads,
            Runnable current) {
        final var result = captureNativeRecoveryProtection(input, images, reads, current);
        if (!result.exactRequestedFloor) {
            throw new IllegalStateException("GC signing Floor changed before authenticated preparation completed");
        }
        return result;
    }

    public NativeRecoveryProtection captureNewNativeRecoveryProtection(
            com.nereusstream.delay.protocol.SystemMutation input,
            List<TargetCheckpointRootVerifier.AuthenticatedImage> images,
            BoundedReadBudget reads,
            long maximumBytes,
            Runnable current) {
        final var body = com.nereusstream.delay.protocol.TargetResourceReclaimBody.decode(input.canonicalBody());
        final var result = body.objectPayloadReclaim() || body.inlinePayloadRelease() || body.nativeRetainedReclaim()
                ? captureDeletionRecoveryProtection(input, images, reads, maximumBytes, current, null)
                : captureNativeRecoveryProtection(input, images, reads, current);
        if (!result.exactRequestedFloor) {
            throw new IllegalStateException("GC signing Floor changed before authenticated preparation completed");
        }
        return result;
    }
    /**
     * Actual bounded Catalog/Pin reads and full immutable images; future admission still needs the original held
     * protocol.
     */
    public NativeRecoveryProtection captureNativeRecoveryProtection(
            com.nereusstream.delay.protocol.SystemMutation input,
            List<TargetCheckpointRootVerifier.AuthenticatedImage> images,
            BoundedReadBudget reads,
            Runnable current) {
        return captureNativeRecoveryProtection(input, images, reads, current, null);
    }
    /** The actual selected Source point, never a predicted position supplied by a GC requester. */
    public NativeRecoveryProtection captureSourceNativeRecoveryProtection(
            com.nereusstream.delay.ownership.TargetSourceApplyRuntime.ReclaimRead source,
            List<TargetCheckpointRootVerifier.AuthenticatedImage> images,
            BoundedReadBudget reads,
            Runnable current) {
        source.requireCurrent();
        if (source.catalog() != this) {
            throw new IllegalArgumentException("Native replay changed its original publication Catalog");
        }
        final var entry = source.entry();
        final var body = com.nereusstream.delay.protocol.TargetResourceReclaimBody.decode(
                entry.mutation().canonicalBody());
        if (body.floor().appliedSourcePosition().compareTo(entry.position()) >= 0) {
            throw new IllegalStateException("reclaim Source is not strictly after its declared Floor");
        }
        return captureNativeRecoveryProtection(
                entry.mutation(),
                images,
                reads,
                () -> {
                    source.requireCurrent();
                    current.run();
                },
                source);
    }

    public NativeRecoveryProtection captureSourceNativeRecoveryProtection(
            com.nereusstream.delay.ownership.TargetSourceApplyRuntime.ReclaimRead source,
            List<TargetCheckpointRootVerifier.AuthenticatedImage> images,
            BoundedReadBudget reads,
            long maximumBytes,
            Runnable current) {
        source.requireCurrent();
        if (source.catalog() != this) {
            throw new IllegalArgumentException("inline Source changed original managed Catalog");
        }
        final var body = com.nereusstream.delay.protocol.TargetResourceReclaimBody.decode(
                source.entry().mutation().canonicalBody());
        if (!body.objectPayloadReclaim() && !body.inlinePayloadRelease() && !body.nativeRetainedReclaim()) {
            return captureSourceNativeRecoveryProtection(source, images, reads, current);
        }
        if (body.floor().appliedSourcePosition().compareTo(source.entry().position()) >= 0) {
            throw new IllegalStateException("inline Source must follow its declared Floor");
        }
        source.requireReplayedFloor(body.floor());
        return captureDeletionRecoveryProtection(
                source.entry().mutation(),
                images,
                reads,
                maximumBytes,
                () -> {
                    source.requireCurrent();
                    current.run();
                },
                source);
    }
    /** The current full Floor must actually contain the original pending intent before any provider ownership. */
    public NativeRecoveryProtection capturePendingObjectProviderProtection(
            com.nereusstream.delay.protocol.TargetPayloadObjectRetiringRecord intent,
            List<TargetCheckpointRootVerifier.AuthenticatedImage> images,
            BoundedReadBudget reads,
            long maximumBytes,
            Runnable current) {
        final var result =
                captureDeletionRecoveryProtection(intent.intent(), images, reads, maximumBytes, current, null, intent);
        result.requirePendingObject(intent);
        return result;
    }

    private NativeRecoveryProtection captureDeletionRecoveryProtection(
            com.nereusstream.delay.protocol.SystemMutation input,
            List<TargetCheckpointRootVerifier.AuthenticatedImage> images,
            BoundedReadBudget reads,
            long maximumBytes,
            Runnable current,
            com.nereusstream.delay.ownership.TargetSourceApplyRuntime.ReclaimRead source) {
        return captureDeletionRecoveryProtection(input, images, reads, maximumBytes, current, source, null);
    }

    private NativeRecoveryProtection captureDeletionRecoveryProtection(
            com.nereusstream.delay.protocol.SystemMutation input,
            List<TargetCheckpointRootVerifier.AuthenticatedImage> images,
            BoundedReadBudget reads,
            long maximumBytes,
            Runnable current,
            com.nereusstream.delay.ownership.TargetSourceApplyRuntime.ReclaimRead source,
            com.nereusstream.delay.protocol.TargetPayloadObjectRetiringRecord pendingProvider) {
        final var body = com.nereusstream.delay.protocol.TargetResourceReclaimBody.decode(input.canonicalBody());
        if ((!body.objectPayloadReclaim() && !body.inlinePayloadRelease() && !body.nativeRetainedReclaim())
                || maximumBytes <= 0
                || maximumBytes == Long.MAX_VALUE
                || reads.maxBytes() == Long.MAX_VALUE) {
            throw new IllegalArgumentException(
                    "inline recovery requires its explicit original finite input/read window");
        }
        final long sourceWindow = maximumBytes
                - recoveryProtectionInputWindowBytes(images)
                - Math.multiplyExact(4L, input.canonicalEnvelope().length + 4096L);
        if (sourceWindow <= 0) {
            throw new IllegalStateException(
                    "inline full image authentication leaves no held original Source input window");
        }
        current.run();
        final byte[] namespace = nativeReclaimNamespace();
        if (!Arrays.equals(body.namespace(), namespace)) {
            throw new IllegalArgumentException("inline recovery namespace differs from original managed publication");
        }
        final var before = readEvidenceState(reads);
        requireDomainOpen(before.state(), body.lineage(), null);
        final var catalog = RecoveryCatalog.fromSnapshot(before.state.catalog());
        final var floor = catalog.currentFloorRef()
                .orElseThrow(() -> new IllegalStateException("inline release requires actual typed Floor"));
        final var declared = body.floor();
        final var declaredManifest = catalog.manifest(declared.checkpointId()).orElseThrow();
        if (!Arrays.equals(floor.recoveryLineageId(), body.lineage())
                || !floor.appliedSourcePosition().shardId().equals(body.shard())
                || !Arrays.equals(declaredManifest.manifestSha256(), declared.manifestSha256())
                || !Arrays.equals(declaredManifest.recoveryLineageId(), declared.recoveryLineageId())
                || !declaredManifest.appliedShardLogPosition().equals(declared.appliedSourcePosition())
                || declaredManifest.shardMutationSequence() != declared.includedMutationSequence()
                || !declaredManifest.evidenceCursors().equals(declared.evidenceCursors())
                || Long.compareUnsigned(declared.catalogGeneration(), floor.catalogGeneration()) > 0) {
            throw new IllegalStateException("inline declared Floor differs from actual published projection");
        }
        catalog.requirePublishedFloorAncestor(declared, floor);
        catalog.proveFloorCoverage(
                        floor.checkpointId(), declared.includedMutationSequence(), declared.appliedSourcePosition())
                .orElseThrow();
        final var pin = pinStore.readForProtection(reads);
        current.run();
        final var available = new java.util.HashMap<String, TargetCheckpointRootVerifier.AuthenticatedImage>();
        for (var image : images) {
            if (available.putIfAbsent(Bytes.hex(image.manifest().checkpointId()), image) != null) {
                throw new IllegalArgumentException("duplicate inline protected image");
            }
        }
        final var copies = new java.util.LinkedHashMap<String, TargetCheckpointRootVerifier.DeletionCopy>();
        final String floorId = Bytes.hex(floor.checkpointId());
        final var floorImage = Objects.requireNonNull(available.get(floorId), "actual inline Floor image");
        if (!Arrays.equals(floorImage.manifest().manifestSha256(), floor.manifestSha256())) {
            throw new IllegalArgumentException("inline Floor image changed Manifest");
        }
        final var floorCopy = floorImage.authenticateDeletionFloor(input, floor, sourceWindow);
        copies.put(floorId, floorCopy);
        if (pin != null) {
            catalog.validateRetainedRecoveryPin(pin.pin());
            if (!pin.pin().shard().shardId().equals(body.shard())) {
                throw new IllegalStateException("inline Pin changed Source Shard");
            }
            final var candidate = pin.pin().candidate();
            final var observed = pin.pin().observedFloor();
            for (var ref : List.of(
                    new byte[][] {candidate.checkpointId(), candidate.manifestSha256()},
                    new byte[][] {observed.checkpointId(), observed.manifestSha256()})) {
                current.run();
                final String id = Bytes.hex(ref[0]);
                final var manifest = catalog.manifest(ref[0])
                        .orElseThrow(() -> new IllegalStateException("inline protected image is not published"));
                final var image = Objects.requireNonNull(available.get(id), "actual inline Pin image");
                if (!Arrays.equals(manifest.manifestSha256(), ref[1])
                        || !Arrays.equals(image.manifest().manifestSha256(), ref[1])) {
                    throw new IllegalArgumentException("inline Pin image changed exact Manifest");
                }
                if (!copies.containsKey(id)) {
                    copies.put(id, image.authenticateDeletionPin(input, floor, floorCopy));
                }
            }
        }
        if (copies.size() != available.size()) {
            throw new IllegalArgumentException("unrelated inline recovery images");
        }
        final var at = source == null ? null : source.entry().position();
        if (at != null) {
            final int order = floor.appliedSourcePosition().compareTo(at);
            if (order == 0 && !floor.appliedSourcePosition().equals(at)) {
                throw new IllegalStateException("inline Floor changed metadata at actual Source point");
            }
            if (order < 0) {
                source.requireReplayedFloor(floor);
            } else if (floorCopy.released() == null
                    || !Arrays.equals(floorCopy.released().source().canonicalBytes(), at.canonicalBytes())) {
                throw new IllegalStateException("advanced inline Floor lacks this exact actual APPLIED Source");
            }
        } else if (pendingProvider != null) {
            if (!(floorCopy instanceof TargetCheckpointRootVerifier.ObjectPayloadCopy objectCopy)
                    || !Arrays.equals(pendingProvider.intent().canonicalEnvelope(), input.canonicalEnvelope())) {
                throw new IllegalArgumentException("provider stage changed its original pending OBJECT intent");
            }
            objectCopy.requirePending(pendingProvider);
        } else if (!floor.equals(declared)) {
            throw new IllegalStateException("fresh inline signing requires exact current Floor");
        }
        current.run();
        final var after = readEvidenceState(reads);
        if (before.versionId != after.versionId
                || !Arrays.equals(before.encoded, after.encoded)
                || !samePin(pin, pinStore.readForProtection(reads))) {
            throw new IllegalStateException("inline Catalog/Floor/Pin changed during full authentication");
        }
        final var result = new NativeRecoveryProtection(
                this,
                input,
                namespace,
                before.versionId,
                Bytes.sha256(before.encoded),
                pin,
                List.copyOf(copies.values()),
                floor.equals(declared),
                floorCopy.released(),
                true);
        if (result.retainedBytes() > maximumBytes) {
            throw new IllegalStateException("complete inline proof exceeds original held input window");
        }
        result.requireCurrent(reads, current);
        return result;
    }

    private NativeRecoveryProtection captureNativeRecoveryProtection(
            com.nereusstream.delay.protocol.SystemMutation input,
            List<TargetCheckpointRootVerifier.AuthenticatedImage> images,
            BoundedReadBudget reads,
            Runnable current,
            com.nereusstream.delay.ownership.TargetSourceApplyRuntime.ReclaimRead source) {
        final var body = com.nereusstream.delay.protocol.TargetResourceReclaimBody.decode(input.canonicalBody());
        if (body.objectPayloadReclaim() || body.inlinePayloadRelease() || body.nativeRetainedReclaim()) {
            throw new IllegalStateException("actual deletion requires its complete recovery dependency qualification");
        }
        recoveryProtectionInputWindowBytes(images);
        if (reads.maxBytes() == Long.MAX_VALUE) {
            throw new IllegalArgumentException("finite Native recovery reads required");
        }
        current.run();
        final byte[] namespace = nativeReclaimNamespace();
        if (!Arrays.equals(body.namespace(), namespace)) {
            throw new IllegalArgumentException("Native reclaim changed original exact publication namespace");
        }
        final var before = readEvidenceState(reads);
        requireDomainOpen(before.state(), body.lineage(), null);
        final var catalog = RecoveryCatalog.fromSnapshot(before.state.catalog());
        final var floor = catalog.currentFloorRef()
                .orElseThrow(() -> new IllegalStateException("Native reclaim requires actual typed Floor"));
        if (!Arrays.equals(floor.recoveryLineageId(), body.lineage())
                || !floor.appliedSourcePosition().shardId().equals(body.shard())) {
            throw new IllegalStateException("Native reclaim Floor changed Source lineage");
        }
        final var declared = body.floor();
        final var manifest = catalog.manifest(declared.checkpointId())
                .orElseThrow(() -> new IllegalStateException("declared reclaim Floor is not published"));
        if (!Arrays.equals(manifest.manifestSha256(), declared.manifestSha256())
                || !Arrays.equals(manifest.recoveryLineageId(), declared.recoveryLineageId())
                || !manifest.appliedShardLogPosition().equals(declared.appliedSourcePosition())
                || manifest.shardMutationSequence() != declared.includedMutationSequence()
                || !manifest.evidenceCursors().equals(declared.evidenceCursors())
                || Long.compareUnsigned(declared.catalogGeneration(), floor.catalogGeneration()) > 0) {
            throw new IllegalStateException("declared reclaim Floor differs from actual published projection");
        }
        catalog.requirePublishedFloorAncestor(declared, floor);
        catalog.proveFloorCoverage(
                        floor.checkpointId(), declared.includedMutationSequence(), declared.appliedSourcePosition())
                .orElseThrow(
                        () -> new IllegalStateException("declared reclaim Floor is not on actual protected ancestry"));
        final var pin = pinStore.readForProtection(reads);
        current.run();
        final var available = new java.util.HashMap<String, TargetCheckpointRootVerifier.AuthenticatedImage>();
        for (var image : images) {
            if (available.putIfAbsent(Bytes.hex(image.manifest().checkpointId()), image) != null) {
                throw new IllegalArgumentException("duplicate Native recovery image");
            }
        }
        final var copies = new java.util.LinkedHashMap<String, TargetCheckpointRootVerifier.UnusedReserveCopy>();
        authenticateNativeRecoveryImage(
                catalog, floor.checkpointId(), floor.manifestSha256(), input, available, copies, reads, current, null);
        final var floorCopy = copies.get(Bytes.hex(floor.checkpointId()));
        if (pin != null) {
            catalog.validateRetainedRecoveryPin(pin.pin());
            if (!pin.pin().shard().shardId().equals(body.shard())) {
                throw new IllegalStateException("Native RecoveryPin changed Source Shard");
            }
            final var candidate = pin.pin().candidate();
            authenticateNativeRecoveryImage(
                    catalog,
                    candidate.checkpointId(),
                    candidate.manifestSha256(),
                    input,
                    available,
                    copies,
                    reads,
                    current,
                    floorCopy);
            final var observed = pin.pin().observedFloor();
            authenticateNativeRecoveryImage(
                    catalog,
                    observed.checkpointId(),
                    observed.manifestSha256(),
                    input,
                    available,
                    copies,
                    reads,
                    current,
                    floorCopy);
        }
        if (copies.size() != available.size()) {
            throw new IllegalArgumentException("unrelated Native recovery images");
        }
        com.nereusstream.delay.protocol.TargetQuotaMutation replayDecision = null;
        if (!floor.equals(declared)) {
            final var at = source == null ? null : source.entry().position();
            // A newly advanced Floor can still precede the real event. At/after that event it must
            // contain the exact original APPLIED first, not a later duplicate of the same frame.
            final boolean beforeActualSource =
                    at != null && floor.appliedSourcePosition().compareTo(at) < 0;
            if (at != null
                    && floor.appliedSourcePosition().compareTo(at) == 0
                    && !floor.appliedSourcePosition().equals(at)) {
                throw new IllegalStateException("current Native Floor changed metadata at the original Source point");
            }
            if (beforeActualSource) {
                source.requireReplayedFloor(floor);
            }
            final boolean retained = at == null
                    ? copies.values().stream()
                            .anyMatch(TargetCheckpointRootVerifier.UnusedReserveCopy::containsRetainedDecision)
                    : copies.get(Bytes.hex(floor.checkpointId())).containsRetainedDecisionAt(at);
            if (!beforeActualSource && !retained) {
                throw new IllegalStateException("advanced Native Floor lacks the exact historical Source decision");
            }
            if (!beforeActualSource && at != null) {
                replayDecision = floorCopy.retainedDecision();
            }
        }
        final var result = new NativeRecoveryProtection(
                this,
                input,
                namespace,
                before.versionId,
                Bytes.sha256(before.encoded),
                pin,
                List.copyOf(copies.values()),
                floor.equals(declared),
                replayDecision);
        result.requireCurrent(reads, current);
        return result;
    }

    private void authenticateNativeRecoveryImage(
            RecoveryCatalog catalog,
            byte[] id,
            byte[] digest,
            com.nereusstream.delay.protocol.SystemMutation input,
            java.util.Map<String, TargetCheckpointRootVerifier.AuthenticatedImage> images,
            java.util.Map<String, TargetCheckpointRootVerifier.UnusedReserveCopy> copies,
            BoundedReadBudget reads,
            Runnable current,
            TargetCheckpointRootVerifier.UnusedReserveCopy currentFloor) {
        final String key = Bytes.hex(id);
        if (copies.containsKey(key)) {
            return;
        }
        final var manifest = catalog.manifest(id)
                .orElseThrow(() -> new IllegalStateException("Native protected candidate is not published"));
        final var image =
                Objects.requireNonNull(images.get(key), "actual complete Native Floor/Pin image is unavailable");
        if (!Arrays.equals(manifest.manifestSha256(), digest)
                || !Arrays.equals(
                        manifest.canonicalJsonBytes(), image.manifest().canonicalJsonBytes())) {
            throw new IllegalStateException("Native protected image differs from actual published manifest");
        }
        if (!reads.beforeTimedWork()) {
            throw reads.incomplete();
        }
        current.run();
        final var copy = currentFloor != null && catalog.isStrictCurrentFloorAncestor(manifest)
                ? image.authenticateUnusedReservePredecessorCopy(input, currentFloor)
                : image.authenticateUnusedReserveCopy(input);
        current.run();
        if (!reads.beforeTimedWork()) {
            throw reads.incomplete();
        }
        copies.put(key, copy);
    }

    public static final class NativeRecoveryProtection {
        private final OxiaSyncCheckpointPublicationBackend owner;
        private final byte[] envelope, namespace, publicationDigest;
        private final long publicationVersion;
        private final OxiaSessionBoundRecoveryPinStore.PinRecord pin;
        private final List<TargetCheckpointRootVerifier.UnusedReserveCopy> copies;
        private final List<TargetCheckpointRootVerifier.DeletionCopy> deletionCopies;
        private final boolean exactRequestedFloor;
        private final com.nereusstream.delay.protocol.TargetQuotaMutation replayDecision;

        private NativeRecoveryProtection(
                OxiaSyncCheckpointPublicationBackend owner,
                com.nereusstream.delay.protocol.SystemMutation input,
                byte[] namespace,
                long version,
                byte[] digest,
                OxiaSessionBoundRecoveryPinStore.PinRecord pin,
                List<TargetCheckpointRootVerifier.UnusedReserveCopy> copies,
                boolean exactRequestedFloor,
                com.nereusstream.delay.protocol.TargetQuotaMutation replayDecision) {
            this.owner = owner;
            envelope = Bytes.sha256(input.canonicalEnvelope());
            this.namespace = namespace;
            publicationVersion = version;
            publicationDigest = digest;
            this.pin = pin;
            this.copies = copies;
            this.exactRequestedFloor = exactRequestedFloor;
            this.replayDecision = replayDecision;
            deletionCopies = List.of();
        }

        private NativeRecoveryProtection(
                OxiaSyncCheckpointPublicationBackend owner,
                com.nereusstream.delay.protocol.SystemMutation input,
                byte[] namespace,
                long version,
                byte[] digest,
                OxiaSessionBoundRecoveryPinStore.PinRecord pin,
                List<? extends TargetCheckpointRootVerifier.DeletionCopy> deletionCopies,
                boolean exactRequestedFloor,
                com.nereusstream.delay.protocol.TargetQuotaMutation replayDecision,
                boolean deletion) {
            if (!deletion || deletionCopies.isEmpty()) {
                throw new IllegalArgumentException("complete actual deletion copies required");
            }
            this.owner = owner;
            envelope = Bytes.sha256(input.canonicalEnvelope());
            this.namespace = namespace;
            publicationVersion = version;
            publicationDigest = digest;
            this.pin = pin;
            copies = List.of();
            this.deletionCopies = List.copyOf(deletionCopies);
            this.exactRequestedFloor = exactRequestedFloor;
            this.replayDecision = replayDecision;
        }

        public void requireReleaseMutation(com.nereusstream.delay.protocol.TargetQuotaMutation mutation) {
            if (replayDecision != null && !replayDecision.equals(mutation)) {
                throw new IllegalStateException("Native replay changed original APPLIED mutation stamp");
            }
        }

        public boolean inlinePayload() {
            return !deletionCopies.isEmpty()
                    && deletionCopies.getFirst() instanceof TargetCheckpointRootVerifier.InlinePayloadCopy;
        }

        public void requirePendingObject(com.nereusstream.delay.protocol.TargetPayloadObjectRetiringRecord intent) {
            requireHeldFor(owner, intent.intent());
            if (!objectPayload()) {
                throw new IllegalStateException("pending OBJECT lacks its separately qualified current Floor");
            }
            ((TargetCheckpointRootVerifier.ObjectPayloadCopy) deletionCopies.getFirst()).requirePending(intent);
        }

        public boolean objectPayload() {
            return !deletionCopies.isEmpty()
                    && deletionCopies.getFirst() instanceof TargetCheckpointRootVerifier.ObjectPayloadCopy;
        }

        public TargetCheckpointRootVerifier.ObjectAcceptance objectAcceptance() {
            if (!objectPayload()) {
                throw new IllegalStateException("actual OBJECT recovery protection required");
            }
            return ((TargetCheckpointRootVerifier.ObjectPayloadCopy) deletionCopies.getFirst()).acceptance();
        }

        public List<com.nereusstream.delay.runtime.TargetInlinePayloadReclaim.Policy> objectPolicies() {
            return ((TargetCheckpointRootVerifier.ObjectPayloadCopy) deletionCopies.getFirst()).policies();
        }

        public boolean nativeRetained() {
            return !deletionCopies.isEmpty()
                    && deletionCopies.getFirst() instanceof TargetCheckpointRootVerifier.NativeRetainedCopy;
        }

        public List<TargetCheckpointRootVerifier.InlinePayloadCopy> inlineCopies() {
            return deletionCopies.stream()
                    .filter(c -> c instanceof TargetCheckpointRootVerifier.InlinePayloadCopy)
                    .map(c -> (TargetCheckpointRootVerifier.InlinePayloadCopy) c)
                    .toList();
        }

        public List<com.nereusstream.delay.runtime.TargetInlinePayloadReclaim.Policy> inlinePolicies() {
            return inlineCopies().getFirst().policies();
        }

        public com.nereusstream.delay.runtime.TargetInlinePayloadReclaim.SourceFacts inlineSourceFacts() {
            return inlineCopies().getFirst().facts();
        }

        public List<TargetCheckpointRootVerifier.UnusedReserveWriter> writers() {
            if (!deletionCopies.isEmpty()) {
                throw new IllegalStateException("deletion proof is not an unused reserve witness");
            }
            return copies.getFirst().writers();
        }

        public long retainedBytes() {
            long bytes = Math.addExact(4096L, pin == null ? 0 : pin.pin().canonicalBytes().length);
            for (var copy : copies) {
                bytes = Math.addExact(bytes, copy.retainedBytes());
            }
            for (var copy : deletionCopies) {
                bytes = Math.addExact(bytes, copy.retainedBytes());
            }
            return bytes;
        }

        public void requireHeldFor(
                OxiaSyncCheckpointPublicationBackend expected, com.nereusstream.delay.protocol.SystemMutation input) {
            if (owner != expected
                    || !Arrays.equals(namespace, owner.nativeReclaimNamespace())
                    || !Arrays.equals(envelope, Bytes.sha256(input.canonicalEnvelope()))) {
                throw new IllegalArgumentException("Native recovery protection changed original Catalog/Source frame");
            }
            for (var copy : copies) {
                copy.requireFor(input);
            }
            for (var copy : deletionCopies) {
                copy.requireFor(input);
            }
        }
        /** Acquisition-time bounded rereads, never called at Native commit; original admission remains held. */
        public void requireCurrent(BoundedReadBudget reads, Runnable current) {
            if (reads.maxBytes() == Long.MAX_VALUE) {
                throw new IllegalArgumentException("finite Native recovery rereads required");
            }
            current.run();
            final var state = owner.readEvidenceState(reads);
            if (state.versionId != publicationVersion
                    || !Arrays.equals(publicationDigest, Bytes.sha256(state.encoded))
                    || !samePin(pin, owner.pinStore.readForProtection(reads))) {
                throw new IllegalStateException("Native protected Catalog/Floor/Pin changed");
            }
            for (var copy : copies) {
                copy.requireCurrent();
            }
            for (var copy : deletionCopies) {
                copy.requireCurrent();
            }
            current.run();
            if (!reads.beforeTimedWork()) {
                throw reads.incomplete();
            }
        }
    }

    private byte[] originalEvidenceNamespace() {
        if (evidenceStorageNamespace == null) {
            throw new IllegalStateException("recovery protection requires its original managed Registry SDK namespace");
        }
        final byte[] namespace = evidenceStorageNamespace.get();
        Bytes.requireLength(namespace, 32, "actual recovery SDK storage namespace");
        return namespace;
    }
    /** The same actual process SDK and exact publication record, even when two original paths opened wrappers. */
    public void requireSameOriginalEvidenceAuthority(OxiaSyncCheckpointPublicationBackend other) {
        Objects.requireNonNull(other);
        final byte[] namespace = originalEvidenceNamespace();
        if (originalManagedOwner == null
                || originalManagedOwner != other.originalManagedOwner
                || !recordKey.equals(other.recordKey)
                || !Arrays.equals(namespace, other.originalEvidenceNamespace())) {
            throw new IllegalArgumentException(
                    "checkpoint publication differs from the original Source managed Catalog");
        }
    }

    public void requireOriginalEvidenceOwner(OxiaSyncOwnerLeaseBackend expected) {
        originalEvidenceNamespace();
        if (originalManagedOwner == null || originalManagedOwner != expected) {
            throw new IllegalArgumentException("Source publication configuration uses another original SDK owner");
        }
    }

    public void requireHistoricalRecoveryBinding(
            com.nereusstream.delay.ownership.TargetEvidenceObjectLifecycleAuthority.History history,
            com.nereusstream.delay.protocol.TargetExternalEvidenceObjectResource resource,
            SourcePosition source) {
        history.requireHistoricalRecoveryBinding(resource, source, recordKey, originalEvidenceNamespace());
    }

    private StoredState readEvidenceState(BoundedReadBudget reads) {
        if (!reads.beforeRead() || !reads.tryCharge(Bytes.utf8(recordKey).length, MAX_STATE_BYTES)) {
            throw reads.incomplete();
        }
        return readPersistentState();
    }

    private StoredState readPersistentState() {
        final var result = client.get(recordKey);
        if (result == null
                || !recordKey.equals(result.key())
                || result.version() == null
                || result.version().versionId() < 0
                || result.version().sessionId().isPresent()
                || result.version().clientIdentifier().isPresent()) {
            throw new IllegalStateException("original persistent checkpoint publication record is missing or changed");
        }
        final byte[] bytes = result.value();
        if (bytes == null || bytes.length == 0 || bytes.length > MAX_STATE_BYTES) {
            throw new IllegalStateException("invalid bounded checkpoint publication image");
        }
        return new StoredState(decode(bytes), result.version().versionId(), bytes);
    }

    private static boolean samePin(
            OxiaSessionBoundRecoveryPinStore.PinRecord a, OxiaSessionBoundRecoveryPinStore.PinRecord b) {
        return a == null
                ? b == null
                : b != null
                        && a.version().versionId() == b.version().versionId()
                        && a.pin().equals(b.pin());
    }

    public static final class EvidenceRecoveryProtection {
        private final OxiaSyncCheckpointPublicationBackend owner;
        private final byte[] storageNamespace, publicationDigest;
        private final long publicationVersion;
        private final RecoveryFloorRef floor;
        private final OxiaSessionBoundRecoveryPinStore.PinRecord pin;
        private final List<TargetCheckpointRootVerifier.EvidenceCopy> copies;

        private EvidenceRecoveryProtection(
                OxiaSyncCheckpointPublicationBackend owner,
                byte[] namespace,
                long version,
                byte[] digest,
                RecoveryFloorRef floor,
                OxiaSessionBoundRecoveryPinStore.PinRecord pin,
                List<TargetCheckpointRootVerifier.EvidenceCopy> copies) {
            this.owner = owner;
            storageNamespace = Bytes.copy(namespace);
            publicationVersion = version;
            publicationDigest = digest;
            this.floor = floor;
            this.pin = pin;
            this.copies = copies;
        }

        public String exactPublicationKey() {
            return owner.recordKey;
        }

        public byte[] storageNamespaceBinding() {
            return Bytes.copy(storageNamespace);
        }

        public RecoveryFloorRef floor() {
            return floor;
        }

        public Optional<RecoveryPin> recoveryPin() {
            return pin == null ? Optional.empty() : Optional.of(pin.pin());
        }

        public void requireAuthority(OxiaSyncCheckpointPublicationBackend expected) {
            if (owner != expected) {
                throw new IllegalArgumentException("recovery facts belong to another original Catalog authority");
            }
        }

        public void requireFor(com.nereusstream.delay.runtime.TargetEvidenceRetirementStore.AppliedIntent intent) {
            for (var copy : copies) {
                copy.requireFor(intent);
            }
        }
        /**
         * Actual bounded rereads, not a local boolean and not a substitute for the original admission/Pin protocols.
         */
        public void requireCurrent(BoundedReadBudget reads, Runnable current) {
            Objects.requireNonNull(reads);
            Objects.requireNonNull(current);
            if (reads.maxBytes() == Long.MAX_VALUE) {
                throw new IllegalArgumentException("finite recovery metadata reads required");
            }
            if (!reads.beforeTimedWork()) {
                throw reads.incomplete();
            }
            current.run();
            if (!Arrays.equals(storageNamespace, owner.originalEvidenceNamespace())) {
                throw new IllegalStateException("original recovery SDK namespace changed");
            }
            final var state = owner.readEvidenceState(reads);
            if (state.versionId != publicationVersion
                    || !Arrays.equals(publicationDigest, Bytes.sha256(state.encoded))) {
                throw new IllegalStateException("original protected Catalog/Floor projection changed");
            }
            if (!samePin(pin, owner.pinStore.readForProtection(reads))) {
                throw new IllegalStateException("original active RecoveryPin projection changed");
            }
            for (var copy : copies) {
                copy.requireCurrent();
            }
            current.run();
            if (!reads.beforeTimedWork()) {
                throw reads.incomplete();
            }
        }
    }

    private <T> T mutate(final Function<PublicationState, Change<T>> operation) {
        return mutate(operation, () -> {});
    }

    private <T> T mutate(final Function<PublicationState, Change<T>> operation, final Runnable protection) {
        for (int attempt = 0; attempt < MAX_CAS_ATTEMPTS; attempt++) {
            protection.run();
            final StoredState before = read();
            if (before.state().retirements().stream().anyMatch(r -> !r.anchored())) {
                throw new IllegalStateException(
                        "original Source retirement barrier must finish anchoring before another Catalog mutation");
            }
            protection.run();
            final Change<T> change = Objects.requireNonNull(operation.apply(before.state()), "publication change");
            final byte[] afterBytes = encode(change.state());
            protection.run();
            if (Arrays.equals(before.encoded(), afterBytes)) {
                return change.result();
            }
            try {
                putExact(afterBytes, before.versionId());
            } catch (KeyAlreadyExistsException | UnexpectedVersionIdException conflict) {
                // Another authority writer won the record CAS. Re-read the
                // complete state and apply the exact request again.
                continue;
            } catch (RuntimeException responseFailure) {
                protection.run();
                final StoredState observed = read();
                protection.run();
                if (Arrays.equals(afterBytes, observed.encoded())) {
                    return change.result();
                }
                throw responseFailure;
            }
            protection.run();
            return change.result();
        }
        throw new IllegalStateException("Oxia checkpoint publication CAS did not converge");
    }

    private StoredState read() {
        final GetResult result = client.get(recordKey);
        if (result == null) {
            final PublicationState empty = emptyState();
            return new StoredState(empty, null, encode(empty));
        }
        if (!recordKey.equals(result.key()) || result.version() == null) {
            throw new IllegalStateException("Oxia checkpoint publication response has an invalid key or version");
        }
        final byte[] encoded = result.value();
        if (encoded == null || encoded.length == 0 || encoded.length > MAX_STATE_BYTES) {
            throw new IllegalStateException("Oxia checkpoint publication state has an invalid size");
        }
        return new StoredState(decode(encoded), result.version().versionId(), encoded);
    }

    private void putExact(final byte[] encoded, final Long versionId)
            throws UnexpectedVersionIdException, KeyAlreadyExistsException {
        final Set<PutOption> options = versionId == null
                ? Set.of(PutOption.IfRecordDoesNotExist)
                : Set.of(PutOption.IfVersionIdEquals(versionId));
        final PutResult result = client.put(recordKey, encoded, options);
        if (result == null || !recordKey.equals(result.key()) || result.version() == null) {
            throw new IllegalStateException("Oxia checkpoint publication put returned no exact version");
        }
    }

    private static PublicationState emptyState() {
        return new PublicationState(
                null,
                new RecoveryCatalog.Snapshot(0, null, List.of(), java.util.Map.of(), null, null, null),
                List.of());
    }

    private PublicationState decode(final byte[] encoded) {
        final CanonicalProtobuf.Reader reader = new CanonicalProtobuf.Reader(encoded, true);
        final List<CanonicalProtobuf.Reader.Field> fields = new ArrayList<>();
        while (reader.hasRemaining()) {
            fields.add(reader.next());
        }
        if (fields.isEmpty()) {
            throw new IllegalArgumentException("Oxia checkpoint publication state is empty");
        }
        int index = 0;
        final CanonicalProtobuf.Reader.Field version = nextField(fields, index++, 1);
        final long recordVersion = uint(version, 1);
        if (recordVersion != RECORD_VERSION
                && recordVersion != MIGRATION_RECORD_VERSION
                && recordVersion != RETIREMENT_RECORD_VERSION) {
            throw new IllegalArgumentException("unsupported Oxia checkpoint publication state version");
        }
        if (recordVersion != RETIREMENT_RECORD_VERSION && encoded.length > LEGACY_MAX_STATE_BYTES) {
            throw new IllegalArgumentException("legacy Catalog publication exceeds its unchanged byte bound");
        }
        final byte[] catalogBytes = bytes(nextField(fields, index++, 2), 2);
        ShardId shard = null;
        final List<CheckpointUploadIntent> intents = new ArrayList<>();
        byte[] digest = null;
        com.nereusstream.delay.ownership.TargetMigrationAssignmentReceipt migration = null;
        final List<RecoveryPin> pinAdmissions = new ArrayList<>();
        final List<CheckpointCatalogRetirementState> retirements = new ArrayList<>();
        while (index < fields.size()) {
            final CanonicalProtobuf.Reader.Field field = fields.get(index++);
            switch (field.number()) {
                case 3 -> {
                    if (shard != null) {
                        throw new IllegalArgumentException("duplicate Oxia publication shard field");
                    }
                    shard = ShardSubject.decode(bytes(field, 3)).shardId();
                }
                case 4 -> {
                    if (intents.size() >= MAX_INTENTS) {
                        throw new IllegalArgumentException("Oxia checkpoint publication intent count exceeds bound");
                    }
                    intents.add(CheckpointUploadIntent.decode(bytes(field, 4)));
                }
                case 5 -> {
                    if (recordVersion == MIGRATION_RECORD_VERSION || recordVersion == RETIREMENT_RECORD_VERSION) {
                        if (migration != null) {
                            throw new IllegalArgumentException("duplicate migration adoption field");
                        }
                        final byte[] migrationBytes = bytes(field, 5);
                        if (migrationBytes.length != 0) {
                            migration = com.nereusstream.delay.ownership.TargetMigrationAssignmentReceipt.decode(
                                    migrationBytes);
                        }
                        break;
                    }
                    if (digest != null || index != fields.size()) {
                        throw new IllegalArgumentException("Oxia publication digest must be the final field");
                    }
                    digest = bytes(field, 5);
                }
                case 6 -> {
                    if (recordVersion == RETIREMENT_RECORD_VERSION) {
                        if (pinAdmissions.size() >= MAX_INTENTS) {
                            throw new IllegalArgumentException("excess durable Pin admissions");
                        }
                        pinAdmissions.add(RecoveryPin.decode(bytes(field, 6)));
                        break;
                    }
                    if (recordVersion != MIGRATION_RECORD_VERSION || digest != null || index != fields.size()) {
                        throw new IllegalArgumentException("migration Catalog digest must be the final field");
                    }
                    digest = bytes(field, 6);
                }
                case 7 -> {
                    if (recordVersion != RETIREMENT_RECORD_VERSION || retirements.size() >= MAX_INTENTS) {
                        throw new IllegalArgumentException("unsupported/excess Catalog retirement projection");
                    }
                    retirements.add(CheckpointCatalogRetirementState.decode(bytes(field, 7)));
                }
                case 8 -> {
                    if (recordVersion != RETIREMENT_RECORD_VERSION || digest != null || index != fields.size()) {
                        throw new IllegalArgumentException("retirement Catalog digest must be final");
                    }
                    digest = bytes(field, 8);
                }
                default ->
                    throw new IllegalArgumentException(
                            "unknown Oxia checkpoint publication state field " + field.number());
            }
        }
        if (digest == null || recordVersion == MIGRATION_RECORD_VERSION && migration == null) {
            throw new IllegalArgumentException("Oxia checkpoint publication state has no digest");
        }
        final PublicationState state = new PublicationState(
                shard,
                OxiaSyncRecoveryCatalogBackend.decodeSnapshot(catalogBytes, manifestLimits),
                intents,
                migration,
                pinAdmissions,
                retirements);
        final byte[] payload = encodePayload(state);
        if (!Bytes.constantTimeEquals(digest, Bytes.sha256(DIGEST_DOMAIN, payload))
                || !Arrays.equals(encoded, encode(state))) {
            throw new IllegalArgumentException("Oxia checkpoint publication state is not canonical");
        }
        return state;
    }

    private static byte[] encode(final PublicationState state) {
        final byte[] payload = encodePayload(state);
        final boolean retirement =
                !state.pinAdmissions().isEmpty() || !state.retirements().isEmpty();
        if (payload.length > (retirement ? MAX_STATE_BYTES : LEGACY_MAX_STATE_BYTES) - 128) {
            throw new IllegalStateException("Oxia checkpoint publication state exceeds size bound");
        }
        final byte[] digest = Bytes.sha256(DIGEST_DOMAIN, payload);
        return CanonicalProtobuf.message(output -> {
            output.writeBytes(payload);
            CanonicalProtobuf.bytes(output, retirement ? 8 : state.migration() == null ? 5 : 6, digest);
        });
    }

    private static byte[] encodePayload(final PublicationState state) {
        final byte[] catalogBytes = OxiaSyncRecoveryCatalogBackend.encodeSnapshot(state.catalog());
        final List<CheckpointUploadIntent> intents = state.intents().stream()
                .sorted(Comparator.comparing(OxiaSyncCheckpointPublicationBackend::intentIdentity))
                .toList();
        return CanonicalProtobuf.message(output -> {
            final boolean retirement =
                    !state.pinAdmissions().isEmpty() || !state.retirements().isEmpty();
            CanonicalProtobuf.uint32(
                    output,
                    1,
                    retirement
                            ? RETIREMENT_RECORD_VERSION
                            : state.migration() == null ? RECORD_VERSION : MIGRATION_RECORD_VERSION);
            CanonicalProtobuf.bytes(output, 2, catalogBytes);
            if (state.shard() != null) {
                CanonicalProtobuf.bytes(output, 3, new ShardSubject(state.shard()).canonicalBytes());
            }
            intents.forEach(intent -> CanonicalProtobuf.bytes(output, 4, intent.canonicalBytes()));
            if (state.migration() != null || retirement) {
                CanonicalProtobuf.bytes(
                        output,
                        5,
                        state.migration() == null
                                ? new byte[0]
                                : state.migration().canonicalBytes());
            }
            if (retirement) {
                state.pinAdmissions().stream()
                        .sorted(Comparator.comparing(p -> Bytes.hex(p.pinId())))
                        .forEach(p -> CanonicalProtobuf.bytes(output, 6, p.canonicalBytes()));
                state.retirements().stream()
                        .sorted(Comparator.comparing(r -> Bytes.hex(r.lineage())))
                        .forEach(r -> CanonicalProtobuf.bytes(output, 7, r.canonicalBytes()));
            }
        });
    }

    private static String intentIdentity(final CheckpointUploadIntent intent) {
        return Bytes.hex(Bytes.concat(intent.shard().canonicalHashBytes(), intent.checkpointId()));
    }

    private static CheckpointUploadIntent findIntent(
            final PublicationState state, final CheckpointUploadIntent identity) {
        final String requested = intentIdentity(identity);
        for (CheckpointUploadIntent intent : state.intents()) {
            if (requested.equals(intentIdentity(intent))) {
                if (!intent.shard().equals(identity.shard())
                        || !Bytes.constantTimeEquals(intent.recoveryLineageId(), identity.recoveryLineageId())
                        || !Bytes.constantTimeEquals(intent.checkpointId(), identity.checkpointId())) {
                    throw new IllegalStateException("checkpoint publication intent identity collision");
                }
                return intent;
            }
        }
        return null;
    }

    private static CheckpointUploadIntent requireExactPending(
            final PublicationState state, final CheckpointUploadIntent expected) {
        final CheckpointUploadIntent existing = findIntent(state, expected);
        if (existing == null || !existing.equals(expected)) {
            throw new IllegalStateException("checkpoint upload intent expected value does not match current state");
        }
        return existing;
    }

    private static CheckpointUploadIntent requireExactPendingOrPublished(
            final PublicationState state, final CheckpointUploadIntent expected) {
        final CheckpointUploadIntent existing = findIntent(state, expected);
        if (existing == null
                || (existing.state() != CheckpointUploadState.PENDING_UPLOAD
                        && existing.state() != CheckpointUploadState.PUBLISHED)) {
            throw new IllegalStateException("checkpoint upload intent is not pending or published in authority");
        }
        return existing;
    }

    private static void requirePending(final CheckpointUploadIntent pending) {
        Objects.requireNonNull(pending, "pending");
        if (pending.state() != CheckpointUploadState.PENDING_UPLOAD) {
            throw new IllegalArgumentException("checkpoint upload intent must be PENDING_UPLOAD");
        }
    }

    private static void validateScope(final PublicationState state, final ShardId shard) {
        if (state.shard() != null && !state.shard().equals(shard)) {
            throw new IllegalArgumentException("Oxia checkpoint publication record is bound to another shard");
        }
        if (state.catalog().catalogShard() != null
                && !state.catalog().catalogShard().equals(shard)) {
            throw new IllegalArgumentException("Oxia checkpoint publication catalog is bound to another shard");
        }
    }

    private static void validateUploadedObject(
            final CheckpointUploadIntent pending,
            final CheckpointResource resource,
            final CheckpointManifest manifest) {
        if (!resource.objectStoreProfile().equals(pending.objectStoreProfile())
                || !Bytes.constantTimeEquals(resource.recoveryLineageId(), pending.recoveryLineageId())
                || !Bytes.constantTimeEquals(resource.checkpointId(), pending.checkpointId())
                || resource.manifestLength() != manifest.canonicalJsonBytes().length
                || !Bytes.constantTimeEquals(resource.manifestSha256(), manifest.manifestSha256())) {
            throw new IllegalArgumentException("uploaded checkpoint manifest object identity mismatch");
        }
    }

    private static CheckpointUploadIntent nextIntent(
            final CheckpointUploadIntent expected,
            final CheckpointUploadState state,
            final CheckpointResource resource,
            final TrustedUtcIntervalEvidence evidence) {
        if (expected.stateRevision() == -1L) {
            throw new IllegalStateException("checkpoint upload intent state revision exhausted");
        }
        return new CheckpointUploadIntent(
                expected.shard(),
                expected.recoveryLineageId(),
                expected.checkpointId(),
                expected.owner(),
                expected.sourceStoreIncarnation(),
                expected.uploadToken(),
                expected.baseCatalogGeneration(),
                expected.parentCheckpointId(),
                expected.parentManifestSha256(),
                expected.objectStoreProfile(),
                expected.checkpointCreatedAt(),
                expected.uploadDeadlineEpochMs(),
                state,
                expected.stateRevision() + 1,
                resource,
                evidence);
    }

    private static <T> Change<T> changed(final T result, final PublicationState state) {
        return new Change<>(Objects.requireNonNull(result, "result"), state);
    }

    private static <T> Change<T> unchanged(final T result, final PublicationState state) {
        return new Change<>(Objects.requireNonNull(result, "result"), state);
    }

    private static CanonicalProtobuf.Reader.Field nextField(
            final List<CanonicalProtobuf.Reader.Field> fields, final int index, final int number) {
        if (index >= fields.size() || fields.get(index).number() != number) {
            throw new IllegalArgumentException("missing Oxia checkpoint publication state field " + number);
        }
        return fields.get(index);
    }

    private static byte[] bytes(final CanonicalProtobuf.Reader.Field field, final int number) {
        if (field.number() != number || field.wireType() != 2) {
            throw new IllegalArgumentException("invalid Oxia checkpoint publication bytes field " + number);
        }
        return field.rawValue();
    }

    private static long uint(final CanonicalProtobuf.Reader.Field field, final int number) {
        if (field.number() != number || field.wireType() != 0) {
            throw new IllegalArgumentException("invalid Oxia checkpoint publication uint field " + number);
        }
        return field.unsignedValue();
    }

    private static String canonicalKeyPrefix(final String value) {
        Objects.requireNonNull(value, "keyPrefix");
        final byte[] encoded = value.getBytes(StandardCharsets.UTF_8);
        if (value.isBlank()
                || value.endsWith("/")
                || value.indexOf('\0') >= 0
                || !value.equals(new String(encoded, StandardCharsets.UTF_8))
                || !value.equals(Normalizer.normalize(value, Normalizer.Form.NFC))) {
            throw new IllegalArgumentException("keyPrefix must be a nonblank NFC UTF-8 path without trailing '/'");
        }
        return value;
    }

    interface RecordClient extends OxiaSessionBoundRecoveryPinStore.RecordClient {}

    private static final class SyncRecordClient implements RecordClient {
        private final SyncOxiaClient delegate;
        private final byte[] sessionIdentity;

        private SyncRecordClient(final SyncOxiaClient delegate, final byte[] sessionIdentity) {
            this.delegate = Objects.requireNonNull(delegate, "client");
            this.sessionIdentity = sessionIdentity == null ? null : Bytes.copy(sessionIdentity);
        }

        @Override
        public GetResult get(final String key) {
            return delegate.get(key);
        }

        @Override
        public PutResult put(final String key, final byte[] value, final Set<PutOption> options)
                throws UnexpectedVersionIdException, KeyAlreadyExistsException {
            return delegate.put(key, value, options);
        }

        @Override
        public boolean delete(final String key, final Set<DeleteOption> options) throws UnexpectedVersionIdException {
            return delegate.delete(key, options);
        }

        @Override
        public byte[] sessionIdentity() {
            return sessionIdentity == null ? null : Bytes.copy(sessionIdentity);
        }
    }

    /**
     * Checks the caller's Oxia session around every publication-record
     * operation. A publication CAS whose response is lost after the marker
     * disappears is therefore never reported as a successful intent/catalog
     * transition.
     */
    private static final class SessionBoundRecordClient implements RecordClient {
        private final RecordClient delegate;
        private final Runnable sessionCheck;

        private SessionBoundRecordClient(final RecordClient delegate, final Runnable sessionCheck) {
            this.delegate = delegate;
            this.sessionCheck = sessionCheck;
        }

        @Override
        public GetResult get(final String key) {
            sessionCheck.run();
            try {
                final GetResult result = delegate.get(key);
                sessionCheck.run();
                return result;
            } catch (RuntimeException failure) {
                sessionCheck.run();
                throw failure;
            }
        }

        @Override
        public PutResult put(final String key, final byte[] value, final Set<PutOption> options)
                throws UnexpectedVersionIdException, KeyAlreadyExistsException {
            sessionCheck.run();
            try {
                final PutResult result = delegate.put(key, value, options);
                sessionCheck.run();
                return result;
            } catch (KeyAlreadyExistsException | UnexpectedVersionIdException expectedCasRace) {
                sessionCheck.run();
                throw expectedCasRace;
            } catch (RuntimeException failure) {
                sessionCheck.run();
                throw failure;
            }
        }

        @Override
        public boolean delete(final String key, final Set<DeleteOption> options) throws UnexpectedVersionIdException {
            sessionCheck.run();
            try {
                final boolean deleted = delegate.delete(key, options);
                sessionCheck.run();
                return deleted;
            } catch (UnexpectedVersionIdException expectedCasRace) {
                sessionCheck.run();
                throw expectedCasRace;
            } catch (RuntimeException failure) {
                sessionCheck.run();
                throw failure;
            }
        }

        @Override
        public byte[] sessionIdentity() {
            final byte[] identity = delegate.sessionIdentity();
            return identity == null ? null : Bytes.copy(identity);
        }
    }

    private record StoredState(PublicationState state, Long versionId, byte[] encoded) {
        private StoredState {
            Objects.requireNonNull(state, "state");
            encoded = Bytes.copy(Objects.requireNonNull(encoded, "encoded"));
        }

        @Override
        public byte[] encoded() {
            return Bytes.copy(encoded);
        }
    }

    private record Change<T>(T result, PublicationState state) {
        private Change {
            Objects.requireNonNull(result, "result");
            Objects.requireNonNull(state, "state");
        }
    }

    private record PublicationState(
            ShardId shard,
            RecoveryCatalog.Snapshot catalog,
            List<CheckpointUploadIntent> intents,
            com.nereusstream.delay.ownership.TargetMigrationAssignmentReceipt migration,
            List<RecoveryPin> pinAdmissions,
            List<CheckpointCatalogRetirementState> retirements) {
        private PublicationState(
                ShardId shard, RecoveryCatalog.Snapshot catalog, List<CheckpointUploadIntent> intents) {
            this(shard, catalog, intents, null, List.of(), List.of());
        }

        private PublicationState(
                ShardId shard,
                RecoveryCatalog.Snapshot catalog,
                List<CheckpointUploadIntent> intents,
                com.nereusstream.delay.ownership.TargetMigrationAssignmentReceipt migration) {
            this(shard, catalog, intents, migration, List.of(), List.of());
        }

        private PublicationState {
            Objects.requireNonNull(catalog, "catalog");
            Objects.requireNonNull(intents, "intents");
            if (catalog.activeRecoveryPin() != null) {
                throw new IllegalArgumentException("checkpoint publication record cannot encode RecoveryPin");
            }
            if (shard == null && catalog.catalogShard() != null) {
                shard = catalog.catalogShard();
            }
            if (shard != null && catalog.catalogShard() != null && !shard.equals(catalog.catalogShard())) {
                throw new IllegalArgumentException("checkpoint publication shard differs from catalog shard");
            }
            final Set<String> identities = new HashSet<>();
            final List<CheckpointUploadIntent> copied = new ArrayList<>();
            for (CheckpointUploadIntent intent : intents) {
                Objects.requireNonNull(intent, "intent");
                if (shard != null && !shard.equals(intent.shard().shardId())) {
                    throw new IllegalArgumentException("checkpoint publication intent differs from record shard");
                }
                if (!identities.add(intentIdentity(intent))) {
                    throw new IllegalArgumentException("checkpoint publication has duplicate intent identity");
                }
                copied.add(intent);
            }
            if (!copied.isEmpty() && shard == null) {
                throw new IllegalArgumentException("checkpoint publication intents require a record shard");
            }
            intents = List.copyOf(copied);
            pinAdmissions = List.copyOf(pinAdmissions);
            retirements = List.copyOf(retirements);
            final Set<String> admitted = new HashSet<>();
            for (var pin : pinAdmissions) {
                if (shard == null || !pin.shard().shardId().equals(shard) || !admitted.add(Bytes.hex(pin.pinId()))) {
                    throw new IllegalArgumentException("duplicate/foreign durable Pin admission");
                }
            }
            final Set<String> retired = new HashSet<>();
            for (var retirement : retirements) {
                if (!retired.add(Bytes.hex(retirement.lineage()))) {
                    throw new IllegalArgumentException("duplicate old Catalog retirement domain");
                }
            }
            if (migration != null
                    && (shard == null
                            || !migration.plan().scope().shard().equals(shard)
                            || catalog.initialization() == null)) {
                throw new IllegalArgumentException("migration Catalog lacks its exact Target genesis");
            }
        }

        private PublicationState withIntent(final CheckpointUploadIntent intent) {
            final List<CheckpointUploadIntent> next = new ArrayList<>(intents);
            final String identity = intentIdentity(intent);
            for (int index = 0; index < next.size(); index++) {
                if (identity.equals(intentIdentity(next.get(index)))) {
                    next.set(index, intent);
                    return new PublicationState(shard, catalog, next, migration, pinAdmissions, retirements);
                }
            }
            next.add(intent);
            return new PublicationState(
                    shard == null ? intent.shard().shardId() : shard,
                    catalog,
                    next,
                    migration,
                    pinAdmissions,
                    retirements);
        }

        private PublicationState withCatalog(final RecoveryCatalog.Snapshot nextCatalog) {
            return new PublicationState(shard, nextCatalog, intents, migration, pinAdmissions, retirements);
        }

        private PublicationState withMigration(com.nereusstream.delay.ownership.TargetMigrationAssignmentReceipt next) {
            return new PublicationState(shard, catalog, intents, next, pinAdmissions, retirements);
        }

        private PublicationState withAdmission(RecoveryPin pin) {
            if (pinAdmissions.stream().anyMatch(pin::equals)) {
                return this;
            }
            final var next = new ArrayList<>(pinAdmissions);
            next.add(pin);
            return new PublicationState(shard, catalog, intents, migration, next, retirements);
        }

        private PublicationState withoutAdmission(RecoveryPin pin) {
            return new PublicationState(
                    shard,
                    catalog,
                    intents,
                    migration,
                    pinAdmissions.stream().filter(p -> !p.equals(pin)).toList(),
                    retirements);
        }

        private PublicationState withRetirement(CheckpointCatalogRetirementState marker) {
            final var next = new ArrayList<>(retirements.stream()
                    .filter(r -> !Arrays.equals(r.lineage(), marker.lineage()))
                    .toList());
            next.add(marker);
            return new PublicationState(shard, catalog, intents, migration, pinAdmissions, next);
        }
    }
}
