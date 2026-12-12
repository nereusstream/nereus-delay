package com.nereusstream.delay.store;

import com.nereusstream.delay.ownership.OwnerLease;
import com.nereusstream.delay.ownership.OxiaSyncWorkerAssignmentBackend;
import com.nereusstream.delay.ownership.WorkerAssignmentAuthority;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CompatibleControlSnapshot;
import com.nereusstream.delay.protocol.EvidenceCursor;
import com.nereusstream.delay.protocol.RecoveryCandidateRef;
import com.nereusstream.delay.protocol.RecoveryFloorRef;
import com.nereusstream.delay.protocol.RecoveryInstallPhase;
import com.nereusstream.delay.protocol.RecoveryInstallState;
import com.nereusstream.delay.protocol.RecoveryPin;
import com.nereusstream.delay.protocol.ShardId;
import com.nereusstream.delay.protocol.ShardSubject;
import com.nereusstream.delay.protocol.SourcePosition;
import com.nereusstream.delay.protocol.SourcePositionCodec;
import com.nereusstream.delay.protocol.TargetCheckpointInstallIntent;
import com.nereusstream.delay.protocol.TargetMigrationPlan;
import com.nereusstream.delay.protocol.TargetMigrationRoot;
import com.nereusstream.delay.runtime.TargetMigrationStore;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import org.rocksdb.BlockBasedTableConfig;
import org.rocksdb.Checkpoint;
import org.rocksdb.ColumnFamilyDescriptor;
import org.rocksdb.ColumnFamilyHandle;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.DBOptions;
import org.rocksdb.FlushOptions;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;
import org.rocksdb.WriteBatch;
import org.rocksdb.WriteOptions;

/** One independent RocksDB instance for exactly one Delay Shard. */
public final class ShardStore implements AutoCloseable {
    private static final int ACTIVE_MAGIC = 0x41435431;
    static final int META_STORE_FORMAT = 1;
    static final int META_SHARD_IDENTITY = 2;
    static final int META_APPLIED_SOURCE_POSITION = 3;
    private static final int META_INGRESS_FENCE_STATE = 4;
    static final int META_MUTATION_SEQUENCE = 5;
    private static final int META_EVIDENCE_CURSORS = 6;
    static final int META_CHECKPOINT_ID = 7;
    private static final int META_OWNER_EPOCH = 8;
    private static final int META_CLEAN_CLOSE_MARKER = 9;
    private static final int META_CONTROL_SNAPSHOT = 10;
    static final int META_CLAIM_SEQUENCE = 11;
    private static final int META_PAYLOAD_PROOF_CONTROL_STATE = 12;
    private static final int META_PROFILE_CONTROL_STATE = 13;
    private static final int META_PROTOCOL_ACTIVATION_STATE = 14;
    private static final int META_RECOVERY_LINEAGE_BASE = 1;
    private static final int META_RECOVERY_LAST_OBSERVED_FLOOR = 2;
    private static final int META_RECOVERY_CATALOG_GENERATION = 3;
    private static final int META_RECOVERY_INSTALL_STATE = 4;
    private static final int META_RECOVERY_VALUE_TYPE = 1;
    static final int META_FIXED_VALUE_TYPE = 1;
    private static final int META_PAYLOAD_PROOF_VALUE_TYPE = 9;
    private static final int META_PROFILE_VALUE_TYPE = 10;
    private static final int META_PROTOCOL_ACTIVATION_VALUE_TYPE = 11;

    static {
        RocksDbNativeLoader.load();
    }

    private final ShardStoreConfig config;
    private final ShardId shardId;
    private final Path dbPath;
    private final SharedRocksDbResources resources;
    private final RocksDB db;
    /** Small output reused to inspect bounded-read key prefixes and value sizes before full allocation. */
    private final byte[] boundedReadKeyProbe = new byte[2];

    private final byte[] boundedReadValueProbe = new byte[1];
    private final ColumnFamilyHandle defaultColumnFamilyHandle;
    private final DBOptions dbOptions;
    private final List<ColumnFamilyOptions> columnFamilyOptions;
    private final Map<ColumnFamily, ColumnFamilyHandle> handles;
    private final StoreMetadata metadata;
    private final boolean ownsShardSlot;
    private final boolean registersPhysicalUsage;
    private final Supplier<RocksDbUsageSnapshot> physicalUsageSource;
    private final AtomicBoolean closed = new AtomicBoolean();
    /** First close fences all Store operations; native teardown may be retried. */
    private volatile boolean closeStarted;

    private TargetShardInstall targetInstall;
    private TargetCheckpointInstallIntent publishedInstall;
    private MigrationRecovery migrationRecovery;
    private boolean checkingMigrationRecovery;
    private boolean inspectionOnly;

    private boolean defaultColumnFamilyClosed;
    private boolean dbClosed;
    private boolean dbOptionsClosed;
    private boolean dbSlotReleased;
    private boolean ownedShardSlotReleased;
    private final EnumSet<ColumnFamily> closedColumnFamilyHandles = EnumSet.noneOf(ColumnFamily.class);
    private final boolean[] closedColumnFamilyOptions;
    private boolean cleanCloseAttempted;
    /**
     * Set after a native WriteBatch may have committed but its post-write
     * verification did not complete. The DB may contain the batch while the
     * in-memory projection cannot prove that fact, so the only safe next step
     * is to close and reopen the Store from its durable image.
     */
    private volatile boolean writeOutcomeUncertain;

    private volatile boolean ownerEpochWriteFenced;

    private volatile StoreRuntimeMetadata runtimeMetadata;
    private StoreRecoveryMetadata recoveryMetadata;
    private CompatibleControlSnapshot controlSnapshot;
    private long closedIngressDeadlineThrough;
    private BoundedReadBudget activeReadBudget;
    private long readyEntriesRead;
    private long quotaPreparedPutBytes;
    private long schedulerPreparedPutBytes;
    private long nativeWriteCalls;
    private long successfulWriteCalls;

    /** Fixed-cardinality process probes. Prepared bytes include failed batches; writes count native calls. */
    public synchronized OperationStatistics operationStatistics() {
        return new OperationStatistics(
                readyEntriesRead,
                quotaPreparedPutBytes,
                schedulerPreparedPutBytes,
                nativeWriteCalls,
                successfulWriteCalls);
    }

    public record OperationStatistics(
            long readyEntriesRead,
            long quotaPreparedPutBytes,
            long schedulerPreparedPutBytes,
            long nativeWriteCalls,
            long successfulWriteCalls) {}

    /**
     * A synchronous RocksDB write failed after the batch operation reached the
     * store boundary. This remains an {@link IllegalStateException} for
     * callers that already treat native-store failures as fatal, but its
     * concrete type lets replay handlers distinguish storage failure from a
     * semantic stale-state rejection. In particular, a failed WriteBatch must
     * never be converted into a persisted logical result and source advance.
     */
    public static final class RocksDbWriteFailure extends IllegalStateException {
        private static final long serialVersionUID = 1L;

        private RocksDbWriteFailure(final String message, final Throwable cause) {
            super(message, cause);
        }
    }

    private ShardStore(
            final ShardStoreConfig config,
            final ShardId shardId,
            final Path dbPath,
            final SharedRocksDbResources resources,
            final RocksDB db,
            final DBOptions dbOptions,
            final ColumnFamilyHandle defaultColumnFamilyHandle,
            final List<ColumnFamilyOptions> columnFamilyOptions,
            final Map<ColumnFamily, ColumnFamilyHandle> handles,
            final StoreMetadata metadata,
            final boolean ownsShardSlot,
            final boolean registersPhysicalUsage,
            final StoreRuntimeMetadata runtimeMetadata,
            final StoreRecoveryMetadata recoveryMetadata,
            final CompatibleControlSnapshot controlSnapshot,
            final long closedIngressDeadlineThrough) {
        this.config = config;
        this.shardId = shardId;
        this.dbPath = dbPath;
        this.resources = resources;
        this.db = db;
        this.defaultColumnFamilyHandle = defaultColumnFamilyHandle;
        this.dbOptions = dbOptions;
        this.columnFamilyOptions = columnFamilyOptions;
        this.handles = handles;
        this.metadata = metadata;
        this.ownsShardSlot = ownsShardSlot;
        this.registersPhysicalUsage = registersPhysicalUsage;
        this.physicalUsageSource = this::physicalUsage;
        this.closedColumnFamilyOptions = new boolean[columnFamilyOptions.size()];
        this.runtimeMetadata = runtimeMetadata;
        this.recoveryMetadata = recoveryMetadata;
        this.controlSnapshot = controlSnapshot;
        this.closedIngressDeadlineThrough = closedIngressDeadlineThrough;
    }

    public static ShardStore open(
            final ShardStoreConfig config, final ShardId shardId, final SharedRocksDbResources resources) {
        return openFormat(config, shardId, resources, 1);
    }

    /**
     * Opens an explicitly selected Target-format Store. This never converts a Lane Store in place.
     * Worker activation, migration authorization and recovery certification remain separate gates.
     */
    public static ShardStore openTarget(
            final ShardStoreConfig config, final ShardId shardId, final SharedRocksDbResources resources) {
        return openTargetFormat(config, shardId, resources, false);
    }

    /** Opens only a separately protected migration candidate; normal Worker/recovery open rejects PREPARED. */
    public static ShardStore openMigrationTarget(
            final ShardStoreConfig config, final ShardId shardId, final SharedRocksDbResources resources) {
        return openTargetFormat(config, shardId, resources, false, true);
    }

    /** Explicit fresh initialization; existing or unfinished Target state requires its protected recovery path. */
    public static ShardStore createTarget(
            final ShardStoreConfig config, final ShardId shardId, final SharedRocksDbResources resources) {
        return openTargetFormat(config, shardId, resources, true);
    }

    private static ShardStore openTargetFormat(
            ShardStoreConfig config, ShardId shardId, SharedRocksDbResources resources, boolean fresh) {
        return openTargetFormat(config, shardId, resources, fresh, false);
    }

    private static ShardStore openTargetFormat(
            ShardStoreConfig config,
            ShardId shardId,
            SharedRocksDbResources resources,
            boolean fresh,
            boolean migration) {
        resources.requireConfig(config);
        TargetShardInstall exclusion = null;
        ShardStore opened = null;
        try {
            final Path root = prepareShardRoot(config, shardId);
            exclusion = TargetShardInstall.acquire(root);
            Path db = existingActiveDbPath(root);
            if (fresh) {
                if (db != null || Files.exists(root.resolve("ACTIVE.tmp"), LinkOption.NOFOLLOW_LINKS)) {
                    throw new IOException("fresh Target initialization has existing ACTIVE evidence");
                }
                for (var name : List.of("incarnations", "restore-tmp", "install-intents")) {
                    final Path directory = root.resolve(name);
                    if (!Files.exists(directory, LinkOption.NOFOLLOW_LINKS)) {
                        continue;
                    }
                    if (Files.isSymbolicLink(directory) || !Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) {
                        throw new IOException("unsafe Target initialization state directory");
                    }
                    try (var entries = Files.newDirectoryStream(directory)) {
                        if (entries.iterator().hasNext()) {
                            throw new IOException("fresh Target initialization cannot adopt unfinished state");
                        }
                    }
                }
                db = root.resolve("incarnations")
                        .resolve(UUID.randomUUID().toString())
                        .resolve("db");
            } else if (db == null) {
                throw new IOException(
                        "Target open requires a valid ACTIVE pointer; orphan adoption requires protected repair");
            }
            if (Files.isSymbolicLink(root.resolve("install-intents"))) {
                throw new IOException("Target install intent directory must not be a symbolic link");
            }
            TargetCheckpointInstallIntent install = null;
            if (!fresh
                    && Files.exists(
                            root.resolve("install-intents").resolve(storeUuidFromPath(db) + ".intent"),
                            LinkOption.NOFOLLOW_LINKS)) {
                install = exclusion.read(storeUuidFromPath(db));
                if (!install.published()) {
                    throw new IOException("Target ACTIVE publication still requires protected install completion");
                }
            }
            opened = openAtPath(config, shardId, db, resources, null, true, true, 2);
            opened.publishedInstall = install;
            if (!migration) {
                com.nereusstream.delay.runtime.TargetMigrationStore.requireServiceable(opened);
            }
            if (fresh) {
                forceIncarnationBeforeActivePointer(db);
                if (Files.exists(root.resolve("ACTIVE"), LinkOption.NOFOLLOW_LINKS)) {
                    throw new IOException("another Target ACTIVE appeared");
                }
                writeActivePointer(root, storeUuidFromPath(db));
            }
            opened.targetInstall = exclusion;
            exclusion = null;
            return opened;
        } catch (IOException | RocksDBException | RuntimeException | Error failure) {
            if (opened != null) {
                closeForRestoreCleanup(opened, failure);
            }
            if (exclusion != null) {
                final var cleanup = new TargetInstallCleanup(exclusion, failure, opened);
                try {
                    cleanup.release();
                } catch (RuntimeException | Error closeFailure) {
                    failure.addSuppressed(closeFailure);
                }
                if (!cleanup.cleanupComplete()) {
                    failure.addSuppressed(cleanup);
                }
            }
            if (failure instanceof Error fatal) {
                throw fatal;
            }
            throw new IllegalStateException("cannot open original Target Store", failure);
        }
    }

    /**
     * Opens an isolated writable copy of an authenticated format-1 checkpoint
     * for bounded legacy replay. The checkpoint is verified before and after
     * copying, and this method never publishes an ACTIVE pointer or registers
     * the copy as a Worker-owned Shard. The caller must close the returned
     * handle before the private copy is removed.
     */
    public static LegacyCheckpointReplayCopy openLegacyCheckpointReplayCopy(
            final ShardStoreConfig config,
            final ShardId shardId,
            final SharedRocksDbResources resources,
            final Path checkpointPath,
            final CheckpointManifest manifest,
            final CheckpointManifestLimits limits) {
        Objects.requireNonNull(config, "config");
        Objects.requireNonNull(shardId, "shardId");
        Objects.requireNonNull(resources, "resources");
        Objects.requireNonNull(checkpointPath, "checkpointPath");
        final CheckpointManifest exactManifest = Objects.requireNonNull(manifest, "manifest");
        final CheckpointManifestLimits exactLimits = Objects.requireNonNull(limits, "limits");
        resources.requireConfig(config);
        TargetCheckpointRootVerifier.requireFinitePhysicalLimits(exactLimits);
        if (!shardId.equals(exactManifest.shardId()) || exactManifest.storeFormatVersion() != 1) {
            throw new IllegalArgumentException("legacy replay requires a format-1 manifest for the exact Shard");
        }

        Path workspace = null;
        ShardStore opened = null;
        try {
            final LegacyCheckpointImageInspector.ImageProof sourceProof =
                    LegacyCheckpointImageInspector.inspect(checkpointPath, shardId, exactManifest, exactLimits);
            final Path shardRoot = prepareShardRoot(config, shardId);
            final Path replayRoot = shardRoot.resolve("legacy-replay-tmp");
            ensureRealDirectory(replayRoot);
            final Path createdWorkspace = replayRoot.resolve(UUID.randomUUID().toString());
            Files.createDirectory(createdWorkspace);
            workspace = createdWorkspace;
            final Path replayDb = workspace.resolve("db");
            copyTree(checkpointPath, replayDb);

            // Recheck the exact immutable image before RocksDB opens the copy.
            // A source mutation or incomplete copy must not turn into a replay
            // workspace merely because RocksDB can open the resulting files.
            final LegacyCheckpointImageInspector.ImageProof replayProof =
                    LegacyCheckpointImageInspector.inspect(replayDb, shardId, exactManifest, exactLimits);
            requireSameLegacyCheckpointProof(sourceProof, replayProof);

            opened = openAtPath(config, shardId, replayDb, resources, null, false, false, 1, true);
            if (!opened.shardId().equals(shardId)
                    || !java.util.Arrays.equals(
                            opened.metadata().dbIdentity(),
                            sourceProof.metadata().dbIdentity())
                    || !opened.metadata()
                            .storeIncarnationUuid()
                            .equals(sourceProof.metadata().storeIncarnationUuid())
                    || !Bytes.constantTimeEquals(
                            opened.runtimeMetadata().lastCheckpointId(), sourceProof.checkpointId())
                    || !Bytes.constantTimeEquals(
                            opened.appliedShardLogPosition().canonicalBytes(),
                            sourceProof.appliedSourcePosition().canonicalBytes())
                    || opened.shardMutationSequence() != sourceProof.mutationSequence()) {
                throw new IOException("legacy replay copy identity changed while opening");
            }
            return new LegacyCheckpointReplayCopy(opened, workspace);
        } catch (IOException | RocksDBException failure) {
            cleanupFailedLegacyReplayCopy(config, shardId, workspace, opened, failure);
            throw new IllegalStateException("cannot open isolated legacy checkpoint replay copy", failure);
        } catch (RuntimeException | Error failure) {
            cleanupFailedLegacyReplayCopy(config, shardId, workspace, opened, failure);
            throw failure;
        }
    }

    /**
     * Opens an authenticated format-2 checkpoint only as a private restore preparation. No ACTIVE pointer,
     * owned-Shard registration, new incarnation or Source/replay/installation authority is published.
     */
    public static TargetCheckpointRestoreStage openTargetCheckpointRestoreStage(
            ShardStoreConfig config,
            ShardId shardId,
            SharedRocksDbResources resources,
            Path checkpointPath,
            CheckpointManifest manifest,
            CheckpointManifestLimits physicalLimits,
            TargetCheckpointRootVerifier.QuotaAuditLimits quotaLimits,
            TargetCheckpointRootVerifier.LedgerAuditLimits ledgerLimits,
            TargetCheckpointSemanticSnapshot.Limits semanticLimits,
            TargetCheckpointRootVerifier.ImageAuthority authentication,
            Runnable protection) {
        Objects.requireNonNull(config, "config");
        Objects.requireNonNull(resources, "resources").requireConfig(config);
        Objects.requireNonNull(authentication, "authentication");
        Objects.requireNonNull(protection, "protection");
        if (!Objects.requireNonNull(shardId, "shardId").equals(manifest.shardId())) {
            throw new IllegalArgumentException("Target restore stage belongs to another Shard");
        }
        Path workspace = null;
        ShardStore opened = null;
        try (var permit = resources.acquireCheckpointDownloadPermit()) {
            permit.requireActive(resources);
            final var source = TargetCheckpointRootVerifier.auditManifestImageAuthentication(
                    checkpointPath,
                    manifest,
                    physicalLimits,
                    quotaLimits,
                    ledgerLimits,
                    semanticLimits,
                    authentication,
                    protection);
            final Path stageRoot = prepareShardRoot(config, shardId).resolve("target-restore-tmp");
            ensureRealDirectory(stageRoot);
            workspace = stageRoot.resolve(UUID.randomUUID().toString());
            Files.createDirectory(workspace);
            final Path copiedDb = workspace.resolve("db");
            protection.run();
            copyTree(checkpointPath, copiedDb);
            final var copied = TargetCheckpointRootVerifier.auditManifestImageAuthentication(
                    copiedDb,
                    manifest,
                    physicalLimits,
                    quotaLimits,
                    ledgerLimits,
                    semanticLimits,
                    authentication,
                    protection);
            if (!Arrays.equals(
                            source.root().metadata().encode(),
                            copied.root().metadata().encode())
                    || !Arrays.equals(
                            source.root().source().canonicalBytes(),
                            copied.root().source().canonicalBytes())
                    || source.root().mutationSequence() != copied.root().mutationSequence()
                    || !Arrays.equals(
                            source.root().aggregate().canonicalBytes(),
                            copied.root().aggregate().canonicalBytes())) {
                throw new IOException("Target restore stage differs from the authenticated source image");
            }
            opened = openAtPath(config, shardId, copiedDb, resources, null, false, false, 2, false);
            if (!Arrays.equals(
                            opened.metadata().encode(), source.root().metadata().encode())
                    || !Arrays.equals(
                            opened.appliedShardLogPosition().canonicalBytes(),
                            source.root().source().canonicalBytes())
                    || opened.shardMutationSequence() != source.root().mutationSequence()) {
                throw new IOException("Target restore stage identity changed during open");
            }
            protection.run();
            return new TargetCheckpointRestoreStage(opened, workspace, stageRoot, protection);
        } catch (IOException | RocksDBException failure) {
            cleanupFailedTargetRestoreStage(workspace, opened, failure);
            throw new IllegalStateException("cannot prepare private Target checkpoint restore stage", failure);
        } catch (RuntimeException | Error failure) {
            cleanupFailedTargetRestoreStage(workspace, opened, failure);
            throw failure;
        }
    }

    private static void cleanupFailedTargetRestoreStage(Path workspace, ShardStore opened, Throwable failure) {
        if (closeForRestoreCleanup(opened, failure) && workspace != null) {
            try {
                requireTargetRestoreWorkspace(workspace, workspace.getParent());
                deleteTree(workspace);
                forceDirectory(workspace.getParent());
            } catch (IOException | RuntimeException | Error cleanup) {
                failure.addSuppressed(cleanup);
            }
        }
    }

    private static void requireTargetRestoreWorkspace(Path workspace, Path stageRoot) throws IOException {
        if (!workspace.getParent().equals(stageRoot)
                || !stageRoot.getFileName().toString().equals("target-restore-tmp")
                || Files.isSymbolicLink(stageRoot)
                || Files.isSymbolicLink(workspace)
                || !Files.isDirectory(stageRoot, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Target restore workspace is no longer a private directory");
        }
    }

    /** Private writable preparation only; caller requires separate protected replay and final installation. */
    public static final class TargetCheckpointRestoreStage implements AutoCloseable {
        private final ShardStore store;
        private final Path workspace;
        private final Path stageRoot;
        private final Runnable protection;
        private boolean closed;

        private TargetCheckpointRestoreStage(ShardStore store, Path workspace, Path stageRoot, Runnable protection) {
            this.store = store;
            this.workspace = workspace;
            this.stageRoot = stageRoot;
            this.protection = protection;
        }

        public synchronized ShardStore store() {
            if (closed) {
                throw new IllegalStateException("Target restore stage is closed");
            }
            protection.run();
            return store;
        }

        @Override
        public synchronized void close() {
            if (closed) {
                return;
            }
            if (!store.isClosed()) {
                store.close();
            }
            try {
                requireTargetRestoreWorkspace(workspace, stageRoot);
                deleteTree(workspace);
                forceDirectory(stageRoot);
                closed = true;
            } catch (IOException failure) {
                throw new IllegalStateException("cannot remove private Target restore stage", failure);
            }
        }
    }

    private static void requireSameLegacyCheckpointProof(
            final LegacyCheckpointImageInspector.ImageProof left, final LegacyCheckpointImageInspector.ImageProof right)
            throws IOException {
        if (!java.util.Arrays.equals(
                        left.metadata().dbIdentity(), right.metadata().dbIdentity())
                || !left.metadata()
                        .storeIncarnationUuid()
                        .equals(right.metadata().storeIncarnationUuid())
                || !Bytes.constantTimeEquals(left.checkpointId(), right.checkpointId())
                || left.mutationSequence() != right.mutationSequence()
                || !Bytes.constantTimeEquals(
                        left.appliedSourcePosition().canonicalBytes(),
                        right.appliedSourcePosition().canonicalBytes())
                || left.physicalBytes() != right.physicalBytes()) {
            throw new IOException("legacy replay copy does not match its source checkpoint proof");
        }
    }

    private static void cleanupFailedLegacyReplayCopy(
            final ShardStoreConfig config,
            final ShardId shardId,
            final Path workspace,
            final ShardStore opened,
            final Throwable failure) {
        boolean safeToDelete = opened == null;
        if (opened != null) {
            for (int attempt = 0; attempt < 2 && !opened.isClosed(); attempt++) {
                try {
                    opened.close();
                } catch (RuntimeException | Error closeFailure) {
                    if (closeFailure != failure) {
                        failure.addSuppressed(closeFailure);
                    }
                }
            }
            safeToDelete = opened.isClosed();
            if (!safeToDelete) {
                failure.addSuppressed(new IllegalStateException(
                        "legacy replay copy retained because RocksDB native teardown is incomplete: "
                                + opened.dbPath()));
            }
        }
        if (workspace != null && safeToDelete) {
            try {
                final Path replayRoot = requireLegacyReplayWorkspace(config, shardId, workspace);
                deleteTree(workspace);
                forceDirectory(replayRoot);
            } catch (IOException | RuntimeException | Error cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
        }
    }

    private static Path requireLegacyReplayWorkspace(
            final ShardStoreConfig config, final ShardId shardId, final Path workspace) throws IOException {
        final Path shardRoot = prepareShardRoot(config, shardId);
        final Path replayRoot = shardRoot.resolve("legacy-replay-tmp");
        final boolean workspaceExists = Files.exists(workspace, java.nio.file.LinkOption.NOFOLLOW_LINKS);
        if (!workspace.getParent().equals(replayRoot)
                || Files.isSymbolicLink(replayRoot)
                || !Files.isDirectory(replayRoot, java.nio.file.LinkOption.NOFOLLOW_LINKS)
                || (workspaceExists
                        && (Files.isSymbolicLink(workspace)
                                || !Files.isDirectory(workspace, java.nio.file.LinkOption.NOFOLLOW_LINKS)))) {
            throw new IOException("legacy replay workspace is no longer a real private directory");
        }
        return replayRoot;
    }

    /** Private writable checkpoint copy used only for legacy source-tail replay. */
    public static final class LegacyCheckpointReplayCopy implements AutoCloseable {
        private final ShardStore store;
        private final Path workspace;
        private boolean closed;

        private LegacyCheckpointReplayCopy(final ShardStore store, final Path workspace) {
            this.store = store;
            this.workspace = workspace;
        }

        public synchronized ShardStore store() {
            if (closed) {
                throw new IllegalStateException("legacy replay copy is closed");
            }
            return store;
        }

        @Override
        public synchronized void close() {
            if (closed) {
                return;
            }
            if (!store.isClosed()) {
                store.close();
            }
            if (!store.isClosed()) {
                throw new IllegalStateException("legacy replay Store has not released all native resources");
            }
            try {
                final Path replayRoot = requireLegacyReplayWorkspace(store.config, store.shardId, workspace);
                deleteTree(workspace);
                forceDirectory(replayRoot);
                closed = true;
            } catch (IOException failure) {
                throw new IllegalStateException("cannot remove isolated legacy replay copy", failure);
            }
        }
    }

    private static ShardStore openFormat(
            final ShardStoreConfig config,
            final ShardId shardId,
            final SharedRocksDbResources resources,
            final int expectedFormat) {
        Objects.requireNonNull(config, "config");
        Objects.requireNonNull(shardId, "shardId");
        Objects.requireNonNull(resources, "resources");
        resources.requireConfig(config);
        try {
            final Path shardRoot = prepareShardRoot(config, shardId);
            final Path dbPath = locateOrCreateDbPath(shardRoot);
            final ShardStore opened = openAtPath(config, shardId, dbPath, resources, null, true, true, expectedFormat);
            try {
                // A fresh/opened Store Incarnation must be durable before the
                // checksummed ACTIVE pointer publishes it. This also covers
                // recovery of an orphan incarnation when ACTIVE was missing.
                forceIncarnationBeforeActivePointer(dbPath);
                writeActivePointer(shardRoot, storeUuidFromPath(dbPath));
                return opened;
            } catch (IOException exception) {
                closeAfterActivePointerFailure(opened, exception);
                throw exception;
            }
        } catch (IOException | RocksDBException exception) {
            throw new IllegalStateException("cannot open shard DB for " + shardId, exception);
        }
    }

    /**
     * Opens an already ACTIVE Store Incarnation only after the supplied
     * catalog authority validates its persisted local recovery projection.
     *
     * <p>This is the local half of the recovery-reuse gate. It never
     * creates a fresh DB when no ACTIVE incarnation exists, and it closes the
     * native Store again when the catalog/Floor proof is rejected. Owner
     * Lease/session fencing and the final activation CAS remain outside this
     * method.</p>
     */
    public static ShardStore openForLocalRecoveryReuse(
            final ShardStoreConfig config,
            final ShardId shardId,
            final SharedRocksDbResources resources,
            final RecoveryCatalogAuthority catalog) {
        Objects.requireNonNull(config, "config");
        Objects.requireNonNull(shardId, "shardId");
        Objects.requireNonNull(resources, "resources");
        Objects.requireNonNull(catalog, "catalog");
        resources.requireConfig(config);
        final Path activeDb;
        try {
            final Path shardRoot = prepareShardRoot(config, shardId);
            activeDb = existingActiveDbPath(shardRoot);
            if (activeDb == null) {
                throw new IOException("cannot reuse a shard without an ACTIVE DB: " + shardId);
            }
        } catch (IOException failure) {
            throw new IllegalStateException("cannot locate ACTIVE shard DB for recovery reuse: " + shardId, failure);
        }

        final ShardStore opened;
        try {
            // Do not publish a local OPEN/unclean projection until the
            // catalog/Floor authority has validated the persisted recovery
            // projection. The native DB is still opened for validation, but
            // proof failure must not first mutate the recovery evidence it is
            // supposed to validate.
            opened = openAtPath(config, shardId, activeDb, resources, null, true, false);
        } catch (IOException | RocksDBException failure) {
            throw new IllegalStateException("cannot open ACTIVE shard DB for recovery reuse: " + shardId, failure);
        }
        try {
            catalog.validateLocalStoreRecovery(shardId, opened.recoveryMetadata());
            opened.publishOpenMarkersAfterRecoveryValidation();
            return opened;
        } catch (RuntimeException | Error failure) {
            closeAfterRecoveryValidationFailure(opened, failure);
            throw failure;
        }
    }

    /**
     * Installs a complete physical checkpoint as a new local Store Incarnation.
     * The source directory is never opened in place and is never merged into a
     * running DB. A failed install leaves only a private restore-tmp orphan.
     */
    static ShardStore restoreFromCheckpoint(
            final ShardStoreConfig config,
            final ShardId shardId,
            final SharedRocksDbResources resources,
            final Path checkpointPath) {
        return restoreWithRecoveryGuard(config, shardId, resources, checkpointPath, null, null, null);
    }

    static ShardStore restoreFromCheckpoint(
            final ShardStoreConfig config,
            final ShardId shardId,
            final SharedRocksDbResources resources,
            final Path checkpointPath,
            final CheckpointManifest manifest) {
        return restoreWithRecoveryGuard(config, shardId, resources, checkpointPath, manifest, null, null);
    }

    /** Restores a local manifest with an explicit finite manifest/file limit set. */
    static ShardStore restoreFromCheckpoint(
            final ShardStoreConfig config,
            final ShardId shardId,
            final SharedRocksDbResources resources,
            final Path checkpointPath,
            final CheckpointManifest manifest,
            final CheckpointManifestLimits limits) {
        return restoreWithRecoveryGuard(
                config,
                shardId,
                resources,
                checkpointPath,
                manifest,
                null,
                null,
                Objects.requireNonNull(limits, "limits"));
    }

    /**
     * Restores an exact published checkpoint only while the caller still owns
     * the exact session-bound RecoveryPin. The pin is reread before staging
     * and immediately before installing the new Store Incarnation; a missing
     * or changed pin fails closed and leaves only private restore-tmp state.
     */
    static ShardStore restoreFromCheckpoint(
            final ShardStoreConfig config,
            final ShardId shardId,
            final SharedRocksDbResources resources,
            final Path checkpointPath,
            final CheckpointManifest manifest,
            final RecoveryCatalogAuthority catalog,
            final RecoveryPin pin) {
        Objects.requireNonNull(catalog, "catalog");
        Objects.requireNonNull(pin, "pin");
        Objects.requireNonNull(manifest, "manifest");
        return restoreWithRecoveryGuard(config, shardId, resources, checkpointPath, manifest, catalog, pin);
    }

    /** Restores a pinned candidate with an explicit finite manifest limit set. */
    static ShardStore restoreFromCheckpoint(
            final ShardStoreConfig config,
            final ShardId shardId,
            final SharedRocksDbResources resources,
            final Path checkpointPath,
            final CheckpointManifest manifest,
            final RecoveryCatalogAuthority catalog,
            final RecoveryPin pin,
            final CheckpointManifestLimits limits) {
        Objects.requireNonNull(catalog, "catalog");
        Objects.requireNonNull(pin, "pin");
        Objects.requireNonNull(manifest, "manifest");
        return restoreWithRecoveryGuard(
                config,
                shardId,
                resources,
                checkpointPath,
                manifest,
                catalog,
                pin,
                Objects.requireNonNull(limits, "limits"));
    }

    /**
     * Restores through a caller-held permit that already covers provider
     * download. The helper consumes the permit before returning or throwing;
     * callers may close it again because the permit is idempotent.
     */
    static ShardStore restoreFromCheckpointWithDownloadPermit(
            final ShardStoreConfig config,
            final ShardId shardId,
            final SharedRocksDbResources resources,
            final Path checkpointPath,
            final CheckpointManifest manifest,
            final RecoveryCatalogAuthority catalog,
            final RecoveryPin pin,
            final CheckpointManifestLimits limits,
            final SharedRocksDbResources.CheckpointDownloadPermit downloadPermit) {
        Objects.requireNonNull(downloadPermit, "downloadPermit");
        return restoreWithRecoveryGuard(
                config,
                shardId,
                resources,
                checkpointPath,
                manifest,
                catalog,
                pin,
                Objects.requireNonNull(limits, "limits"),
                downloadPermit);
    }

    /** Complete external image authentication and finite post-install ledger audit; no Owner activation rights. */
    public record TargetRestoreAuthentication(
            TargetCheckpointRootVerifier.QuotaAuditLimits quotaLimits,
            TargetCheckpointRootVerifier.LedgerAuditLimits ledgerLimits,
            TargetCheckpointSemanticSnapshot.Limits semanticLimits,
            TargetCheckpointRootVerifier.ImageAuthority authority,
            Runnable protection,
            BoundedReadBudget installationBudget) {
        public TargetRestoreAuthentication {
            Objects.requireNonNull(quotaLimits, "quotaLimits");
            Objects.requireNonNull(ledgerLimits, "ledgerLimits");
            Objects.requireNonNull(semanticLimits, "semanticLimits");
            Objects.requireNonNull(authority, "authority");
            Objects.requireNonNull(protection, "protection");
            Objects.requireNonNull(installationBudget, "installationBudget");
        }
    }

    /**
     * Installs a fully authenticated Target image under the exact published Catalog/RecoveryPin. The returned
     * Store is INSTALLED, not recovery-reusable or Owner-active; protected Source replay/activation is separate.
     */
    static ShardStore restoreTargetFromCheckpoint(
            ShardStoreConfig config,
            ShardId shardId,
            SharedRocksDbResources resources,
            Path checkpointPath,
            CheckpointManifest manifest,
            RecoveryCatalogAuthority catalog,
            RecoveryPin pin,
            CheckpointManifestLimits limits,
            TargetRestoreAuthentication authentication) {
        Objects.requireNonNull(catalog, "catalog");
        Objects.requireNonNull(pin, "pin");
        Objects.requireNonNull(manifest, "manifest");
        return restoreWithRecoveryGuard(
                config,
                shardId,
                resources,
                checkpointPath,
                manifest,
                catalog,
                pin,
                limits,
                null,
                Objects.requireNonNull(authentication, "authentication"));
    }

    static ShardStore restoreTargetFromCheckpointWithDownloadPermit(
            ShardStoreConfig config,
            ShardId shardId,
            SharedRocksDbResources resources,
            Path checkpointPath,
            CheckpointManifest manifest,
            RecoveryCatalogAuthority catalog,
            RecoveryPin pin,
            CheckpointManifestLimits limits,
            SharedRocksDbResources.CheckpointDownloadPermit permit,
            TargetRestoreAuthentication authentication) {
        return restoreWithRecoveryGuard(
                config,
                shardId,
                resources,
                checkpointPath,
                Objects.requireNonNull(manifest, "manifest"),
                Objects.requireNonNull(catalog, "catalog"),
                Objects.requireNonNull(pin, "pin"),
                limits,
                Objects.requireNonNull(permit, "permit"),
                Objects.requireNonNull(authentication, "authentication"));
    }

    private static ShardStore restoreWithRecoveryGuard(
            final ShardStoreConfig config,
            final ShardId shardId,
            final SharedRocksDbResources resources,
            final Path checkpointPath,
            final CheckpointManifest manifest,
            final RecoveryCatalogAuthority catalog,
            final RecoveryPin pin) {
        return restoreWithRecoveryGuard(
                config,
                shardId,
                resources,
                checkpointPath,
                manifest,
                catalog,
                pin,
                CheckpointManifestLimits.unbounded());
    }

    private static ShardStore restoreWithRecoveryGuard(
            final ShardStoreConfig config,
            final ShardId shardId,
            final SharedRocksDbResources resources,
            final Path checkpointPath,
            final CheckpointManifest manifest,
            final RecoveryCatalogAuthority catalog,
            final RecoveryPin pin,
            final CheckpointManifestLimits limits) {
        return restoreWithRecoveryGuard(
                config, shardId, resources, checkpointPath, manifest, catalog, pin, limits, null);
    }

    private static ShardStore restoreWithRecoveryGuard(
            final ShardStoreConfig config,
            final ShardId shardId,
            final SharedRocksDbResources resources,
            final Path checkpointPath,
            final CheckpointManifest manifest,
            final RecoveryCatalogAuthority catalog,
            final RecoveryPin pin,
            final CheckpointManifestLimits limits,
            final SharedRocksDbResources.CheckpointDownloadPermit downloadPermit) {
        return restoreWithRecoveryGuard(
                config, shardId, resources, checkpointPath, manifest, catalog, pin, limits, downloadPermit, null);
    }

    private static ShardStore restoreWithRecoveryGuard(
            final ShardStoreConfig config,
            final ShardId shardId,
            final SharedRocksDbResources resources,
            final Path checkpointPath,
            final CheckpointManifest manifest,
            final RecoveryCatalogAuthority catalog,
            final RecoveryPin pin,
            final CheckpointManifestLimits limits,
            final SharedRocksDbResources.CheckpointDownloadPermit downloadPermit,
            final TargetRestoreAuthentication target) {
        Objects.requireNonNull(config, "config");
        Objects.requireNonNull(shardId, "shardId");
        Objects.requireNonNull(resources, "resources");
        Objects.requireNonNull(checkpointPath, "checkpointPath");
        Objects.requireNonNull(limits, "limits");
        resources.requireConfig(config);
        if (downloadPermit != null) {
            downloadPermit.requireActive(resources);
        }
        final int expectedFormat = target == null ? 1 : 2;
        if (target != null) {
            target.protection().run();
        }
        if (manifest != null) {
            manifest.validateLimits(limits);
            if (!shardId.equals(manifest.shardId()) || manifest.storeFormatVersion() != expectedFormat) {
                throw new IllegalArgumentException("checkpoint restore requires its explicitly supported Shard/format");
            }
        }
        if (catalog != null) {
            catalog.validatePublishedRestoreCandidate(Objects.requireNonNull(manifest, "manifest"));
            if (pin != null) {
                validateRecoveryPin(shardId, manifest, catalog, pin);
            }
        } else if (pin != null) {
            throw new IllegalArgumentException("RecoveryPin requires a catalog authority");
        }
        final Path shardRoot;
        try {
            shardRoot = prepareShardRoot(config, shardId);
        } catch (IOException exception) {
            throw new IllegalStateException("cannot prepare shard directory", exception);
        }
        final UUID storeUuid = UUID.randomUUID();
        final Path restoreRoot = shardRoot.resolve("restore-tmp").resolve(storeUuid.toString());
        final Path stagedDb = restoreRoot.resolve("db");
        final Path activeDb =
                shardRoot.resolve("incarnations").resolve(storeUuid.toString()).resolve("db");
        boolean downloadSlotAcquired = downloadPermit != null;
        boolean activeDbMoved = false;
        ShardStore staged = null;
        ShardStore prepared = null;
        ShardStore installed = null;
        Throwable primaryFailure = null;
        boolean returningInstalled = false;
        TargetCheckpointRootVerifier.LedgerProof targetProof = null;
        TargetShardInstall targetExclusion = null;
        com.nereusstream.delay.protocol.TargetCheckpointInstallIntent installIntent = null;
        try {
            if (target != null) {
                targetExclusion = TargetShardInstall.acquire(shardRoot);
                target.protection().run();
            }
            if (downloadPermit == null) {
                resources.acquireCheckpointDownloadSlot();
                downloadSlotAcquired = true;
            }
            if (Files.isSymbolicLink(checkpointPath)
                    || !Files.isDirectory(checkpointPath)
                    || !Files.isRegularFile(
                            checkpointPath.resolve("CURRENT"), java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
                throw new IOException("checkpoint is not a complete RocksDB directory: " + checkpointPath);
            }
            if (manifest != null) {
                if (target == null) {
                    validateCheckpointManifest(shardId, checkpointPath, manifest, limits);
                } else {
                    targetProof = TargetCheckpointRootVerifier.auditManifestImageAuthentication(
                            checkpointPath,
                            manifest,
                            limits,
                            target.quotaLimits(),
                            target.ledgerLimits(),
                            target.semanticLimits(),
                            target.authority(),
                            target.protection());
                }
            }
            ensureRealDirectoryPath(shardRoot.resolve("incarnations"));
            ensureRealDirectoryPath(shardRoot.resolve("restore-tmp"));
            if (hasActiveDb(shardRoot)) {
                throw new IOException("cannot restore while an active shard DB exists: " + shardRoot);
            }
            if (target != null) {
                target.protection().run();
                validateRecoveryPin(shardId, manifest, catalog, pin);
                installIntent = new com.nereusstream.delay.protocol.TargetCheckpointInstallIntent(
                        pin,
                        uuidBytes(storeUuid),
                        uuidBytes(manifest.sourceStoreIncarnation()),
                        manifest.dbIdentity(),
                        manifest.appliedShardLogPosition(),
                        false);
                targetExclusion.create(installIntent);
                target.protection().run();
            }
            ensureRealDirectoryPath(restoreRoot);
            copyTree(checkpointPath, stagedDb);
            // The source inventory is a pre-copy admission check. Re-inventory
            // the private copy as well so a truncated file, copy failure, or
            // source mutation racing the copy cannot reach RocksDB open/install
            // merely because the copied directory happens to be readable.
            if (manifest != null) {
                if (target == null) {
                    validateCheckpointManifest(shardId, stagedDb, manifest, limits);
                } else {
                    final var copied = TargetCheckpointRootVerifier.auditManifestImageAuthentication(
                            stagedDb,
                            manifest,
                            limits,
                            target.quotaLimits(),
                            target.ledgerLimits(),
                            target.semanticLimits(),
                            target.authority(),
                            target.protection());
                    requireSameTargetRestoreProof(targetProof.root(), copied.root());
                    targetProof = copied;
                }
            }
            staged = openAtPath(
                    config, shardId, stagedDb, resources, null, false, target == null, expectedFormat, target == null);
            if (!staged.shardId().equals(shardId)) {
                throw new IOException("restored DB shard identity mismatch");
            }
            if (manifest != null
                    && (!java.util.Arrays.equals(
                                    manifest.dbIdentity(), staged.metadata().dbIdentity())
                            || !manifest.sourceStoreIncarnation()
                                    .equals(staged.metadata().storeIncarnationUuid()))) {
                throw new IOException("restored DB metadata does not match checkpoint manifest");
            }
            if (manifest != null) {
                if (target == null) {
                    validateRestoredRuntimeState(staged, manifest);
                    validateRestoredRecoveryState(staged, manifest);
                } else {
                    auditTargetRestoreOpen(staged, targetProof.root(), target);
                }
            }
            staged.close();
            staged = null;
            if (pin != null) {
                if (target != null) {
                    target.protection().run();
                }
                validateRecoveryPin(shardId, manifest, catalog, pin);
            }
            final RecoveryCandidateRef installedCandidate = manifest == null
                    ? null
                    : new RecoveryCandidateRef(
                            com.nereusstream.delay.protocol.RecoveryCandidateKind.LOCAL_STORE,
                            manifest.recoveryLineageId(),
                            manifest.checkpointId(),
                            manifest.manifestSha256(),
                            uuidBytes(storeUuid));
            final RecoveryFloorRef observedFloor = pin == null ? null : pin.observedFloor();
            prepared = openAtPath(
                    config,
                    shardId,
                    stagedDb,
                    resources,
                    storeUuid,
                    false,
                    target == null,
                    expectedFormat,
                    target == null);
            if (!prepared.shardId().equals(shardId)) {
                throw new IOException("install-mode DB shard identity mismatch");
            }
            prepared.recordRecoveryMetadata(installedCandidate, observedFloor);
            prepared.close();
            prepared = null;
            // The install-mode probe above performs a WAL-synchronised
            // metadata rewrite and may take long enough for the session-bound
            // RecoveryPin or its Floor protection to change. Re-read the
            // exact pin immediately before moving the staged DB into the
            // worker-owned incarnation namespace; a pin check from before the
            // probe is not an installation authority.
            if (pin != null) {
                if (target != null) {
                    target.protection().run();
                }
                validateRecoveryPin(shardId, manifest, catalog, pin);
            }
            ensureRealDirectoryPath(activeDb.getParent());
            Files.move(stagedDb, activeDb, StandardCopyOption.ATOMIC_MOVE);
            activeDbMoved = true;
            // Persist the new Store Incarnation directory entry before the
            // checksummed ACTIVE pointer can publish it. Without this
            // directory fsync, a crash after the rename could leave ACTIVE
            // pointing at an incarnation whose directory entry was not yet
            // durable, violating the restore install protocol.
            forceDirectory(activeDb.getParent());
            installed = openAtPath(config, shardId, activeDb, resources, null, true, target == null, expectedFormat);
            if (!installed.shardId().equals(shardId)) {
                throw new IOException("install-mode DB shard identity mismatch");
            }
            if (target != null) {
                target.protection().run();
                validateRecoveryPin(shardId, manifest, catalog, pin);
                installed.writeInstalledProjection(manifest);
                auditTargetRestoreOpen(installed, targetProof.root(), target);
            }
            forceIncarnationBeforeActivePointer(activeDb);
            // Keep the candidate private until the checksummed ACTIVE pointer
            // is about to publish it. If the pin disappeared or changed
            // while the installed DB was being opened, fail closed and let
            // cleanup remove the unpublished incarnation.
            if (pin != null) {
                if (target != null) {
                    target.protection().run();
                }
                validateRecoveryPin(shardId, manifest, catalog, pin);
            }
            if (target != null && hasActiveDb(shardRoot)) {
                throw new IOException("another Target Store was published during restore");
            }
            deleteTree(restoreRoot);
            writeActivePointer(shardRoot, storeUuid);
            if (target != null) {
                target.protection().run();
                validateRecoveryPin(shardId, manifest, catalog, pin);
                targetExclusion.markPublished(installIntent);
                installed.publishedInstall = installIntent.asPublished();
                installed.targetInstall = targetExclusion;
                targetExclusion = null;
            }
            returningInstalled = true;
            return installed;
        } catch (IOException | RocksDBException exception) {
            primaryFailure = new IllegalStateException("cannot restore shard checkpoint", exception);
            cleanupFailedRestore(
                    restoreRoot,
                    activeDb,
                    shardRoot,
                    storeUuid,
                    activeDbMoved,
                    staged,
                    prepared,
                    installed,
                    primaryFailure,
                    target != null);
            throw (IllegalStateException) primaryFailure;
        } catch (RuntimeException exception) {
            // A failed staged open/metadata validation can surface as a
            // runtime exception after restore-tmp has already been created.
            // Preserve a pre-acquisition concurrency error verbatim, but once
            // the slot is held, clean the private staging tree just like the
            // checked I/O failure path.
            if (!downloadSlotAcquired) {
                primaryFailure = exception;
                throw exception;
            }
            primaryFailure = new IllegalStateException("cannot restore shard checkpoint", exception);
            cleanupFailedRestore(
                    restoreRoot,
                    activeDb,
                    shardRoot,
                    storeUuid,
                    activeDbMoved,
                    staged,
                    prepared,
                    installed,
                    primaryFailure,
                    target != null);
            throw (IllegalStateException) primaryFailure;
        } catch (Error exception) {
            // Native/JVM errors are still allowed to escape, but once the
            // download slot has been acquired they must pass through the same
            // directory-safety cleanup. Otherwise an unpublished incarnation
            // can retain an open handle while restore-tmp is removed by a
            // later repair attempt.
            primaryFailure = exception;
            if (downloadSlotAcquired) {
                cleanupFailedRestore(
                        restoreRoot,
                        activeDb,
                        shardRoot,
                        storeUuid,
                        activeDbMoved,
                        staged,
                        prepared,
                        installed,
                        primaryFailure,
                        target != null);
            }
            throw exception;
        } finally {
            Throwable targetCleanupFailure = null;
            if (targetExclusion != null) {
                final var cleanup =
                        new TargetInstallCleanup(targetExclusion, primaryFailure, staged, prepared, installed);
                try {
                    cleanup.release();
                } catch (RuntimeException | Error cleanupFailure) {
                    if (primaryFailure != null) {
                        primaryFailure.addSuppressed(cleanupFailure);
                    } else {
                        targetCleanupFailure = cleanupFailure;
                    }
                }
                if (!cleanup.cleanupComplete()) {
                    if (primaryFailure != null) {
                        primaryFailure.addSuppressed(cleanup);
                    } else {
                        if (targetCleanupFailure != null) {
                            cleanup.addSuppressed(targetCleanupFailure);
                        }
                        targetCleanupFailure = cleanup;
                    }
                }
            }
            if (downloadPermit != null) {
                try {
                    downloadPermit.close();
                } catch (RuntimeException | Error cleanupFailure) {
                    if (returningInstalled && installed != null && !installed.isClosed()) {
                        closeForRestoreCleanup(installed, cleanupFailure);
                        if (!installed.isClosed()) {
                            cleanupFailure.addSuppressed(new RestoreNativeCleanup(null, null, installed));
                        }
                    }
                    if (primaryFailure != null && cleanupFailure != primaryFailure) {
                        primaryFailure.addSuppressed(cleanupFailure);
                    } else if (primaryFailure == null) {
                        throwUnchecked(cleanupFailure);
                    }
                }
            } else if (downloadSlotAcquired) {
                try {
                    resources.releaseCheckpointDownloadSlot();
                } catch (RuntimeException | Error cleanupFailure) {
                    if (returningInstalled && installed != null && !installed.isClosed()) {
                        closeForRestoreCleanup(installed, cleanupFailure);
                        if (!installed.isClosed()) {
                            cleanupFailure.addSuppressed(new RestoreNativeCleanup(null, null, installed));
                        }
                    }
                    if (primaryFailure != null && cleanupFailure != primaryFailure) {
                        primaryFailure.addSuppressed(cleanupFailure);
                    } else if (primaryFailure == null) {
                        throwUnchecked(cleanupFailure);
                    }
                }
            }
            if (targetCleanupFailure != null) {
                throwUnchecked(targetCleanupFailure);
            }
        }
    }

    private static void requireSameTargetRestoreProof(
            TargetCheckpointRootVerifier.RootProof source, TargetCheckpointRootVerifier.RootProof copied)
            throws IOException {
        if (!Arrays.equals(source.metadata().encode(), copied.metadata().encode())
                || !Arrays.equals(
                        source.source().canonicalBytes(), copied.source().canonicalBytes())
                || source.mutationSequence() != copied.mutationSequence()
                || !Arrays.equals(source.root().canonicalBytes(), copied.root().canonicalBytes())
                || !Arrays.equals(
                        source.bookkeeping().canonicalBytes(),
                        copied.bookkeeping().canonicalBytes())
                || !Arrays.equals(
                        source.aggregate().canonicalBytes(), copied.aggregate().canonicalBytes())) {
            throw new IOException("copied Target restore image differs from the authenticated source");
        }
    }

    /** Exact-UUID crash continuation; the original image is a private authenticated download, never the candidate. */
    static ShardStore repairTargetFromCheckpointWithDownloadPermit(
            ShardStoreConfig config,
            ShardId shard,
            SharedRocksDbResources resources,
            Path image,
            CheckpointManifest manifest,
            RecoveryCatalogAuthority catalog,
            RecoveryPin pin,
            CheckpointManifestLimits limits,
            SharedRocksDbResources.CheckpointDownloadPermit permit,
            TargetRestoreAuthentication target,
            UUID attempt) {
        Objects.requireNonNull(attempt);
        Objects.requireNonNull(target);
        permit.requireActive(resources);
        TargetShardInstall exclusion = null;
        ShardStore reference = null, candidate = null, installed = null;
        Throwable primary = null;
        try {
            final Path root = prepareShardRoot(config, shard);
            exclusion = TargetShardInstall.acquire(root);
            final var intent = exclusion.read(attempt);
            if (!intent.origin().shard().equals(pin.shard())
                    || !intent.origin().candidate().equals(pin.candidate())
                    || !Arrays.equals(intent.origin().candidate().manifestSha256(), manifest.manifestSha256())
                    || !Arrays.equals(intent.sourceIncarnation(), uuidBytes(manifest.sourceStoreIncarnation()))
                    || !Arrays.equals(intent.dbIdentity(), manifest.dbIdentity())
                    || !Arrays.equals(
                            intent.source().canonicalBytes(),
                            manifest.appliedShardLogPosition().canonicalBytes())) {
                throw new IOException("repair changed its original published image/Shard provenance");
            }
            final Path staging =
                    root.resolve("restore-tmp").resolve(attempt.toString()).resolve("db");
            final Path moved =
                    root.resolve("incarnations").resolve(attempt.toString()).resolve("db");
            final boolean stagedExists = Files.exists(staging, LinkOption.NOFOLLOW_LINKS);
            final boolean movedExists = Files.exists(moved, LinkOption.NOFOLLOW_LINKS);
            if (stagedExists == movedExists) {
                throw new IOException("repair requires exactly one original candidate directory");
            }
            final Path active = existingActiveDbPath(root);
            if (active != null && !active.equals(moved)) {
                throw new IOException("repair cannot replace another ACTIVE incarnation");
            }
            if (intent.published()) {
                throw new IOException(
                        "published intent requires ordinary protected INSTALLED recovery, never STAGED repair");
            }
            final Path selected = stagedExists ? staging : moved;
            ensureRealDbPath(config, selected, false);
            CheckpointFileInventory.collect(selected, limits);
            final Runnable guard = () -> {
                target.protection().run();
                validateRecoveryPin(shard, manifest, catalog, pin);
            };
            guard.run();
            final var source = TargetCheckpointRootVerifier.auditManifestImageAuthentication(
                    image,
                    manifest,
                    limits,
                    target.quotaLimits(),
                    target.ledgerLimits(),
                    target.semanticLimits(),
                    target.authority(),
                    guard);
            final RecoveryCandidateRef base = new RecoveryCandidateRef(
                    com.nereusstream.delay.protocol.RecoveryCandidateKind.LOCAL_STORE,
                    manifest.recoveryLineageId(),
                    manifest.checkpointId(),
                    manifest.manifestSha256(),
                    uuidBytes(attempt));
            final var variants = new ArrayList<List<byte[]>>(8);
            reference = openAtPath(config, shard, image, resources, null, false, false, 2, false);
            variants.add(reference.installMetadata(target.installationBudget()));
            guard.run();
            reference.writeCleanCloseProjection();
            variants.add(reference.installMetadata(target.installationBudget()));
            reference.fenceForUncleanClose();
            reference.close();
            reference = null;
            guard.run();
            reference = openAtPath(config, shard, image, resources, attempt, false, false, 2, false);
            variants.add(reference.installMetadata(target.installationBudget()));
            // The original failed-open/close path may close after identity rewrite but before the new base batch.
            guard.run();
            reference.writeCleanCloseProjection();
            variants.add(reference.installMetadata(target.installationBudget()));
            guard.run();
            reference.recordRecoveryMetadata(base, intent.origin().observedFloor());
            variants.add(reference.installMetadata(target.installationBudget()));
            guard.run();
            reference.writeCleanCloseProjection();
            variants.add(reference.installMetadata(target.installationBudget()));
            guard.run();
            reference.writeInstalledProjection(manifest);
            variants.add(reference.installMetadata(target.installationBudget()));
            guard.run();
            reference.writeCleanCloseProjection();
            variants.add(reference.installMetadata(target.installationBudget()));

            guard.run();
            candidate = openAtPath(config, shard, selected, resources, null, false, false, 2, false, true);
            final var actualMetadata = candidate.installMetadata(target.installationBudget());
            boolean matches = false;
            // An already moved candidate must have completed the prepare/close; ACTIVE additionally requires final
            // install.
            for (int phase = active != null ? 6 : movedExists ? 5 : 0; phase < variants.size(); phase++) {
                boolean equal = true;
                for (int index = 0; index < actualMetadata.size(); index++) {
                    equal &= Arrays.equals(
                            actualMetadata.get(index), variants.get(phase).get(index));
                }
                matches |= equal;
            }
            if (!matches) {
                throw new IOException("candidate metadata is not an exact original install transformation");
            }
            requireSameInstallBusiness(reference, candidate, target.installationBudget(), target.ledgerLimits(), guard);
            final boolean originalIdentity =
                    Arrays.equals(candidate.metadata().storeIncarnation(), intent.sourceIncarnation());
            candidate.close();
            candidate = null;
            reference.fenceForUncleanClose();
            reference.close();
            reference = null;
            guard.run();
            if (originalIdentity) {
                candidate = openAtPath(config, shard, selected, resources, null, false, false, 2, false);
                guard.run();
                candidate.writeCleanCloseProjection();
                candidate.fenceForUncleanClose();
                candidate.close();
                candidate = null;
            }
            candidate = openAtPath(config, shard, selected, resources, attempt, false, false, 2, false);
            guard.run();
            candidate.recordRecoveryMetadata(base, intent.origin().observedFloor());
            // The proof precedes every candidate mutation. Failed cleanup must not add another close projection.
            guard.run();
            candidate.writeInstalledProjection(manifest);
            candidate.fenceForUncleanClose();
            candidate.close();
            candidate = null;
            guard.run();
            exclusion.requireHeld();
            if (stagedExists) {
                ensureRealDirectoryPath(moved.getParent());
                Files.move(staging, moved, StandardCopyOption.ATOMIC_MOVE);
                forceDirectory(moved.getParent());
                forceDirectory(staging.getParent());
            }
            guard.run();
            installed = openAtPath(config, shard, moved, resources, null, true, false, 2);
            auditTargetRestoreOpen(installed, source.root(), target);
            forceIncarnationBeforeActivePointer(moved);
            guard.run();
            exclusion.requireHeld();
            final Path currentActive = existingActiveDbPath(root);
            if (currentActive == null) {
                writeActivePointer(root, attempt);
            } else if (!currentActive.equals(moved)) {
                throw new IOException("repair lost its original ACTIVE publication");
            } else {
                forceDirectory(root);
            }
            guard.run();
            exclusion.markPublished(intent);
            installed.publishedInstall = intent.asPublished();
            installed.targetInstall = exclusion;
            exclusion = null;
            return installed;
        } catch (IOException | RocksDBException | RuntimeException | Error failure) {
            primary = failure;
            for (var store : new ShardStore[] {reference, candidate, installed}) {
                if (store != null && !store.isClosed()) {
                    store.fenceForUncleanClose();
                    closeForRestoreCleanup(store, failure);
                }
            }
            if (failure instanceof Error fatal) {
                throw fatal;
            }
            throw new IllegalStateException(
                    "original Target checkpoint repair failed; candidate and intent are retained", failure);
        } finally {
            if (exclusion != null) {
                final var cleanup = new TargetInstallCleanup(exclusion, primary, reference, candidate, installed);
                try {
                    cleanup.release();
                } catch (RuntimeException | Error failure) {
                    if (primary != null) {
                        primary.addSuppressed(failure);
                    } else {
                        throw failure;
                    }
                }
                if (!cleanup.cleanupComplete()) {
                    if (primary != null) {
                        primary.addSuppressed(cleanup);
                    } else {
                        throw cleanup;
                    }
                }
            }
        }
    }

    private static List<byte[]> installMetadataKeys() {
        final var keys = new ArrayList<byte[]>();
        for (int key : new int[] {2, 4, 6, 7, 8, 9}) {
            keys.add(KeyCodec.metaFixed(key));
        }
        for (int key = 1; key <= 4; key++) {
            keys.add(KeyCodec.metaRecovery(key));
        }
        return keys;
    }

    private List<byte[]> installMetadata(BoundedReadBudget budget) {
        return readWithBudget(budget, () -> {
                    final var values = new ArrayList<byte[]>();
                    for (var key : installMetadataKeys()) {
                        values.add(get(ColumnFamily.META, key));
                    }
                    return values;
                })
                .value();
    }

    private void writeInstalledProjection(CheckpointManifest manifest) {
        final var nextRuntime = runtimeMetadata().withCleanCloseMarker(false);
        final var nextRecovery = recoveryMetadata()
                .withInstallState(new RecoveryInstallState(
                        RecoveryInstallPhase.INSTALLED, metadata.storeIncarnation(), manifest.checkpointId()));
        write(batch -> {
            batch.putRuntimeMetadata(nextRuntime);
            batch.putRecoveryMetadata(nextRecovery);
        });
    }

    private static void requireSameInstallBusiness(
            ShardStore expected,
            ShardStore actual,
            BoundedReadBudget budget,
            TargetCheckpointRootVerifier.LedgerAuditLimits limits,
            Runnable guard)
            throws RocksDBException, IOException {
        final var skipped = installMetadataKeys();
        final long[] records = new long[2], bytes = new long[2];
        for (var family : ColumnFamily.values()) {
            guard.run();
            try (var left = expected.db.newIterator(expected.handles.get(family));
                    var right = actual.db.newIterator(actual.handles.get(family))) {
                left.seekToFirst();
                right.seekToFirst();
                while (true) {
                    final var a = nextInstallBusiness(left, family, skipped, budget, limits, records, bytes, 0);
                    final var b = nextInstallBusiness(right, family, skipped, budget, limits, records, bytes, 1);
                    if (a == null || b == null) {
                        if (a != b) {
                            throw new IOException("candidate business key set differs from the original image");
                        }
                        break;
                    }
                    if (!Arrays.equals(a.key(), b.key()) || !Arrays.equals(a.value(), b.value())) {
                        throw new IOException("candidate business bytes differ from the original image");
                    }
                }
                left.status();
                right.status();
            }
        }
        guard.run();
    }

    private static KeyValue nextInstallBusiness(
            RocksIterator iterator,
            ColumnFamily family,
            List<byte[]> skipped,
            BoundedReadBudget budget,
            TargetCheckpointRootVerifier.LedgerAuditLimits limits,
            long[] records,
            long[] bytes,
            int side)
            throws RocksDBException {
        final byte[] probe = new byte[1];
        while (iterator.isValid()) {
            if (!budget.beforeRead()) {
                throw budget.incomplete();
            }
            final int keyLength = iterator.key(probe), valueLength = iterator.value(probe);
            if (keyLength < 0
                    || valueLength < 0
                    || ++records[side] > limits.maxRecords()
                    || (bytes[side] = Math.addExact(bytes[side], (long) keyLength + valueLength))
                            > limits.maxKeyValueBytes()) {
                throw new IllegalStateException("complete install comparison exceeded its finite ledger limit");
            }
            if (!budget.tryCharge(keyLength, valueLength)) {
                throw budget.incomplete();
            }
            final byte[] key = iterator.key(), value = iterator.value();
            if (key.length != keyLength || value.length != valueLength) {
                throw new IllegalStateException("candidate changed during inspection");
            }
            iterator.next();
            if (family == ColumnFamily.META && skipped.stream().anyMatch(k -> Arrays.equals(k, key))) {
                continue;
            }
            return new KeyValue(key, value);
        }
        iterator.status();
        return null;
    }

    private void writeCleanCloseProjection() {
        final var cleanRuntime = runtimeMetadata.withCleanCloseMarker(true);
        final var cleanRecovery = recoveryMetadata.withInstallState(new RecoveryInstallState(
                pendingTargetInstall(metadata, recoveryMetadata)
                        ? RecoveryInstallPhase.INSTALLED
                        : RecoveryInstallPhase.CLOSED_CLEAN,
                metadata.storeIncarnation(),
                recoveryMetadata.checkpointId()));
        write(batch -> {
            batch.putRuntimeMetadata(cleanRuntime);
            batch.putRecoveryMetadata(cleanRecovery);
        });
    }

    /** Store incarnation may change; accounting incarnation, lineage and all original business bytes may not. */
    private static void auditTargetRestoreOpen(
            ShardStore opened, TargetCheckpointRootVerifier.RootProof source, TargetRestoreAuthentication target)
            throws IOException {
        target.protection().run();
        final var metadata = opened.metadata();
        if (metadata.storeFormatVersion() != 2
                || !metadata.shardId().equals(source.metadata().shardId())
                || !Arrays.equals(metadata.dbIdentity(), source.metadata().dbIdentity())
                || !Arrays.equals(
                        opened.appliedShardLogPosition().canonicalBytes(),
                        source.source().canonicalBytes())
                || opened.shardMutationSequence() != source.mutationSequence()) {
            throw new IOException("opened Target restore Store differs from its source/accounting identity");
        }
        final var installedProof = new TargetCheckpointRootVerifier.RootProof(
                metadata,
                source.source(),
                source.mutationSequence(),
                source.root(),
                source.bookkeeping(),
                source.aggregate());
        final var audited = opened.readWithBudget(target.installationBudget(), () -> {
            TargetCheckpointRootVerifier.auditLiveStoreLedger(
                    opened, installedProof, target.ledgerLimits(), target.installationBudget());
            return installedProof;
        });
        opened.withReadView(audited.view(), () -> null);
        target.protection().run();
    }

    private static void cleanupFailedRestore(
            final Path restoreRoot,
            final Path activeDb,
            final Path shardRoot,
            final UUID storeUuid,
            final boolean activeDbMoved,
            final ShardStore staged,
            final ShardStore prepared,
            final ShardStore installed,
            final Throwable failure,
            final boolean preserveTargetCandidate) {
        // A failed close fences the Store but may leave a native handle open
        // for a later retry. Never delete a directory while one of these
        // restore probes still owns that directory; doing so would turn a
        // recoverable JNI close failure into a use-after-delete corruption
        // window. The second bounded attempt covers the normal retryable
        // close path (for example, a transient slot-release failure).
        final boolean stagedSafe = closeForRestoreCleanup(staged, failure);
        final boolean preparedSafe = closeForRestoreCleanup(prepared, failure);
        final boolean restoreTreeSafe = stagedSafe && preparedSafe;
        final boolean activeDbSafe = closeForRestoreCleanup(installed, failure);
        if (!stagedSafe || !preparedSafe || !activeDbSafe) {
            failure.addSuppressed(new RestoreNativeCleanup(staged, prepared, installed));
        }
        // Intent-bound Target candidates remain diagnostic/recovery evidence. Native exit is not disk retirement.
        if (preserveTargetCandidate) {
            return;
        }
        if (activeDbMoved && activeDbSafe && canRemoveUnpublishedActiveDb(shardRoot, storeUuid)) {
            try {
                deleteTree(activeDb);
                deleteTree(activeDb.getParent());
            } catch (IOException cleanupException) {
                failure.addSuppressed(cleanupException);
            }
        }
        if (restoreTreeSafe) {
            try {
                deleteTree(restoreRoot);
            } catch (IOException cleanupException) {
                failure.addSuppressed(cleanupException);
            }
        }
    }

    private static boolean closeForRestoreCleanup(final ShardStore store, final Throwable failure) {
        if (store == null) {
            return true;
        }
        for (int attempt = 0; attempt < 2; attempt++) {
            try {
                store.close();
                return true;
            } catch (RuntimeException | Error cleanupException) {
                if (cleanupException != failure) {
                    failure.addSuppressed(cleanupException);
                }
            }
        }
        return false;
    }

    /**
     * Original partial restore probes remain reachable after failed native teardown; no ACTIVE directory is deleted
     * here.
     */
    private static final class TargetInstallCleanup extends IllegalStateException
            implements com.nereusstream.delay.ownership.CheckpointInputFuture.Cleanup {
        private static final long serialVersionUID = 1L;
        private final transient TargetShardInstall exclusion;
        private final transient ShardStore[] stores;
        private final transient Throwable openingFailure;
        private boolean released;

        private TargetInstallCleanup(TargetShardInstall exclusion, Throwable openingFailure, ShardStore... stores) {
            super("original Target install exclusion/native handles remain owned");
            this.exclusion = exclusion;
            this.stores = stores;
            this.openingFailure = openingFailure;
        }

        private synchronized void release() {
            for (var store : stores) {
                if (store != null && !store.isClosed()) {
                    return;
                }
            }
            if (pendingStoreOpening(
                    openingFailure, java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>()))) {
                return;
            }
            if (!released) {
                try {
                    exclusion.close();
                    released = true;
                } catch (IOException failure) {
                    throw new IllegalStateException("cannot release original Target install exclusion", failure);
                }
            }
        }

        @Override
        public synchronized boolean cleanupComplete() {
            return released;
        }

        @Override
        public synchronized java.util.concurrent.CompletableFuture<Void> retryCleanup() {
            try {
                for (var store : stores) {
                    if (store != null && !store.isClosed()) {
                        store.close();
                    }
                }
                release();
                return released
                        ? java.util.concurrent.CompletableFuture.completedFuture(null)
                        : java.util.concurrent.CompletableFuture.failedFuture(this);
            } catch (RuntimeException | Error failure) {
                return java.util.concurrent.CompletableFuture.failedFuture(failure);
            }
        }
    }

    public static final class RestoreNativeCleanup extends IllegalStateException
            implements com.nereusstream.delay.ownership.CheckpointInputFuture.Cleanup {
        private static final long serialVersionUID = 1L;
        private final transient ShardStore[] stores;

        private RestoreNativeCleanup(ShardStore staged, ShardStore prepared, ShardStore installed) {
            super("original restore native handles remain live");
            stores = new ShardStore[] {staged, prepared, installed};
        }

        @Override
        public synchronized boolean cleanupComplete() {
            for (var store : stores) {
                if (store != null && !store.isClosed()) {
                    return false;
                }
            }
            return true;
        }

        @Override
        public synchronized java.util.concurrent.CompletableFuture<Void> retryCleanup() {
            Throwable first = null;
            for (var store : stores) {
                if (store == null || store.isClosed()) {
                    continue;
                }
                try {
                    store.close();
                } catch (RuntimeException | Error failure) {
                    if (first == null) {
                        first = failure;
                    }
                }
            }
            return first == null
                    ? java.util.concurrent.CompletableFuture.completedFuture(null)
                    : java.util.concurrent.CompletableFuture.failedFuture(first);
        }
    }

    /** Retains pre-construction JNI handles and their original slots after failed validation or failed native open. */
    private static final class RawStoreOpeningCleanup extends IllegalStateException
            implements com.nereusstream.delay.ownership.CheckpointInputFuture.Cleanup {
        private static final long serialVersionUID = 1L;
        private final transient RocksDB db;
        private final transient List<ColumnFamilyHandle> handles;
        private final transient List<ColumnFamilyOptions> options;
        private final transient DBOptions dbOptions;
        private transient SharedRocksDbResources resources;
        private transient ShardId shard;
        private boolean dbSlot, ownedSlot, acquireSlot, nativeClosed, attached;

        private RawStoreOpeningCleanup(
                RocksDB db,
                List<ColumnFamilyHandle> handles,
                List<ColumnFamilyOptions> options,
                DBOptions dbOptions,
                Throwable failure) {
            super("original Store opening JNI cleanup remains owned", failure);
            this.db = db;
            this.handles = handles;
            this.options = options;
            this.dbOptions = dbOptions;
        }

        private synchronized void retainSlots(
                SharedRocksDbResources resources,
                ShardId shard,
                boolean dbSlot,
                boolean ownedSlot,
                boolean acquireSlot) {
            if (attached) {
                throw new IllegalStateException("original opening slots were already transferred");
            }
            this.resources = resources;
            this.shard = shard;
            this.dbSlot = dbSlot;
            this.ownedSlot = ownedSlot;
            this.acquireSlot = acquireSlot;
            attached = true;
        }

        @Override
        public synchronized boolean cleanupComplete() {
            return attached && nativeClosed && !dbSlot && !ownedSlot && !acquireSlot;
        }

        @Override
        public synchronized java.util.concurrent.CompletableFuture<Void> retryCleanup() {
            if (!attached) {
                return java.util.concurrent.CompletableFuture.failedFuture(this);
            }
            if (!nativeClosed) {
                final var failure = closeHandles(db, handles, options, dbOptions);
                if (failure != null) {
                    return java.util.concurrent.CompletableFuture.failedFuture(failure);
                }
                nativeClosed = true;
            }
            try {
                if (dbSlot) {
                    resources.releaseDbSlot();
                    dbSlot = false;
                }
                if (ownedSlot) {
                    resources.releaseOwnedShardSlot(shard);
                    ownedSlot = false;
                }
                if (acquireSlot) {
                    resources.releaseShardAcquireSlot();
                    acquireSlot = false;
                }
                return java.util.concurrent.CompletableFuture.completedFuture(null);
            } catch (RuntimeException | Error failure) {
                return java.util.concurrent.CompletableFuture.failedFuture(failure);
            }
        }
    }

    private static boolean pendingStoreOpening(Throwable failure, java.util.Set<Throwable> seen) {
        if (failure == null || !seen.add(failure)) {
            return false;
        }
        if (failure instanceof RawStoreOpeningCleanup raw && !raw.cleanupComplete()
                || failure instanceof RestoreNativeCleanup nativeOwner && !nativeOwner.cleanupComplete()) {
            return true;
        }
        if (pendingStoreOpening(failure.getCause(), seen)) {
            return true;
        }
        for (var child : failure.getSuppressed()) {
            if (pendingStoreOpening(child, seen)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Only repository-minted, unexposed native-opening/install owners are retried, never arbitrary authority callbacks.
     */
    public static boolean retryTargetOpeningCleanup(Throwable failure) {
        return retryTargetOpeningCleanup(
                failure, java.util.Collections.newSetFromMap(new java.util.IdentityHashMap<>()));
    }

    private static boolean retryTargetOpeningCleanup(Throwable failure, java.util.Set<Throwable> seen) {
        if (failure == null || !seen.add(failure)) {
            return true;
        }
        boolean complete = retryTargetOpeningCleanup(failure.getCause(), seen);
        for (var child : failure.getSuppressed()) {
            complete &= retryTargetOpeningCleanup(child, seen);
        }
        if (failure instanceof RawStoreOpeningCleanup
                || failure instanceof RestoreNativeCleanup
                || failure instanceof TargetInstallCleanup) {
            final var cleanup = (com.nereusstream.delay.ownership.CheckpointInputFuture.Cleanup) failure;
            cleanup.retryCleanup();
            complete &= cleanup.cleanupComplete();
        }
        return complete;
    }

    /** Only remove an installed DB when ACTIVE cannot already refer to it. */
    private static boolean canRemoveUnpublishedActiveDb(final Path shardRoot, final UUID storeUuid) {
        final Path activePointer = shardRoot.resolve("ACTIVE");
        if (!Files.exists(activePointer, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            return true;
        }
        if (Files.isSymbolicLink(activePointer)) {
            return false;
        }
        try {
            return !storeUuid.equals(readActivePointer(activePointer));
        } catch (IOException exception) {
            // An unreadable pointer may already have been atomically replaced;
            // preserve the DB for offline repair rather than delete blindly.
            return false;
        }
    }

    /**
     * Restores only an exact manifest that is already published in the local
     * recovery catalog and is still inside its floor-bounded ancestry.
     *
     * <p>The catalog check is deliberately separate from file verification:
     * the former proves recovery authority, while the latter proves the local
     * physical bytes. Production wiring replaces the in-memory catalog with
     * the Oxia CAS/catalog read without changing this boundary.</p>
     */
    static ShardStore restoreFromCheckpoint(
            final ShardStoreConfig config,
            final ShardId shardId,
            final SharedRocksDbResources resources,
            final Path checkpointPath,
            final CheckpointManifest manifest,
            final RecoveryCatalogAuthority catalog) {
        return restoreWithRecoveryGuard(config, shardId, resources, checkpointPath, manifest, catalog, null);
    }

    /** Restores with an explicit finite manifest/file inventory limit set. */
    static ShardStore restoreFromCheckpoint(
            final ShardStoreConfig config,
            final ShardId shardId,
            final SharedRocksDbResources resources,
            final Path checkpointPath,
            final CheckpointManifest manifest,
            final RecoveryCatalogAuthority catalog,
            final CheckpointManifestLimits limits) {
        return restoreWithRecoveryGuard(
                config,
                shardId,
                resources,
                checkpointPath,
                manifest,
                catalog,
                null,
                Objects.requireNonNull(limits, "limits"));
    }

    /**
     * Restores from an object-store/download boundary where the manifest is
     * still raw bytes. Canonical decoding happens before catalog lookup or any
     * local checkpoint files are opened.
     */
    static ShardStore restoreFromCheckpoint(
            final ShardStoreConfig config,
            final ShardId shardId,
            final SharedRocksDbResources resources,
            final Path checkpointPath,
            final byte[] manifestJson,
            final RecoveryCatalogAuthority catalog) {
        final CheckpointManifest manifest =
                CheckpointManifest.decodeCanonicalJson(Objects.requireNonNull(manifestJson, "manifestJson"));
        return restoreFromCheckpoint(config, shardId, resources, checkpointPath, manifest, catalog);
    }

    /** Decodes and restores a manifest under an explicit finite limit set. */
    static ShardStore restoreFromCheckpoint(
            final ShardStoreConfig config,
            final ShardId shardId,
            final SharedRocksDbResources resources,
            final Path checkpointPath,
            final byte[] manifestJson,
            final RecoveryCatalogAuthority catalog,
            final CheckpointManifestLimits limits) {
        final CheckpointManifestLimits checkedLimits = Objects.requireNonNull(limits, "limits");
        final CheckpointManifest manifest = CheckpointManifest.decodeCanonicalJson(
                Objects.requireNonNull(manifestJson, "manifestJson"), checkedLimits);
        return restoreFromCheckpoint(config, shardId, resources, checkpointPath, manifest, catalog, checkedLimits);
    }

    static void validateRecoveryPin(
            final ShardId shardId,
            final CheckpointManifest manifest,
            final RecoveryCatalogAuthority catalog,
            final RecoveryPin pin) {
        // The pin can remain present while the catalog Floor advances. A
        // candidate that is no longer in the current Floor-bounded ancestry
        // must be rejected even when the pin bytes themselves are unchanged.
        catalog.validatePublishedRestoreCandidate(manifest);
        if (!new ShardSubject(shardId).equals(pin.shard())
                || !java.util.Arrays.equals(pin.candidate().checkpointId(), manifest.checkpointId())
                || !Bytes.constantTimeEquals(pin.candidate().recoveryLineageId(), manifest.recoveryLineageId())
                || !Bytes.constantTimeEquals(pin.candidate().manifestSha256(), manifest.manifestSha256())) {
            throw new IllegalArgumentException("RecoveryPin does not match the restore candidate");
        }
        final RecoveryPin active = catalog.activeRecoveryPin()
                .orElseThrow(() -> new IllegalStateException("RecoveryPin is no longer active"));
        if (!active.equals(pin)) {
            throw new IllegalStateException("RecoveryPin identity/value changed during restore");
        }
    }

    private static void validateCheckpointManifest(
            final ShardId shardId,
            final Path checkpointPath,
            final CheckpointManifest manifest,
            final CheckpointManifestLimits limits)
            throws IOException {
        if (!manifest.shardId().equals(shardId) || manifest.storeFormatVersion() != META_STORE_FORMAT) {
            throw new IOException("checkpoint manifest shard or format mismatch");
        }
        final List<CheckpointFileInventory> inventory = CheckpointFileInventory.collect(checkpointPath, limits);
        if (inventory.size() != manifest.files().size()) {
            throw new IOException("checkpoint manifest file count mismatch");
        }
        for (int index = 0; index < inventory.size(); index++) {
            final CheckpointFileInventory actual = inventory.get(index);
            final CheckpointManifest.FileEntry expected = manifest.files().get(index);
            if (!actual.name().equals(expected.name())
                    || actual.length() != expected.length()
                    || !Bytes.constantTimeEquals(actual.checksum(), expected.checksum())) {
                throw new IOException("checkpoint file checksum mismatch: " + actual.name());
            }
        }
    }

    private static void validateRestoredRuntimeState(final ShardStore staged, final CheckpointManifest manifest)
            throws IOException {
        final byte[] restoredCheckpointId = staged.runtimeMetadata().lastCheckpointId();
        if (restoredCheckpointId == null || !Bytes.constantTimeEquals(restoredCheckpointId, manifest.checkpointId())) {
            throw new IOException("restored checkpoint identity does not match checkpoint manifest");
        }
        final SourcePosition restoredPosition = staged.appliedShardLogPosition();
        if (restoredPosition == null
                || !Bytes.constantTimeEquals(
                        restoredPosition.canonicalBytes(),
                        manifest.appliedShardLogPosition().canonicalBytes())) {
            throw new IOException("restored source position does not match checkpoint manifest");
        }
        if (staged.shardMutationSequence() != manifest.shardMutationSequence()) {
            throw new IOException("restored mutation sequence does not match checkpoint manifest");
        }
        if (!staged.runtimeMetadata().evidenceCursors().equals(manifest.evidenceCursors())) {
            throw new IOException("restored evidence cursors do not match checkpoint manifest");
        }
        final CompatibleControlSnapshot controlSnapshot = staged.controlSnapshot();
        if (controlSnapshot == null) {
            throw new IOException("restored control snapshot is missing");
        }
        if (!Bytes.constantTimeEquals(controlSnapshot.snapshotDigest(), manifest.controlStateDigest())) {
            throw new IOException("restored control snapshot does not match checkpoint manifest");
        }
    }

    private static void validateRestoredRecoveryState(final ShardStore staged, final CheckpointManifest manifest)
            throws IOException {
        final StoreRecoveryMetadata recovery = staged.recoveryMetadata();
        if (recovery.lineageBase() != null) {
            final RecoveryCandidateRef lineageBase = recovery.lineageBase();
            if (!Bytes.constantTimeEquals(lineageBase.recoveryLineageId(), manifest.recoveryLineageId())) {
                throw new IOException("restored recovery candidate lineage does not match checkpoint manifest");
            }
            if (!Bytes.constantTimeEquals(lineageBase.checkpointId(), manifest.checkpointId())) {
                throw new IOException("restored recovery candidate checkpoint does not match checkpoint manifest");
            }
            if (!Bytes.constantTimeEquals(lineageBase.manifestSha256(), manifest.manifestSha256())) {
                throw new IOException("restored recovery candidate manifest hash does not match checkpoint manifest");
            }
            if (lineageBase.kind() == com.nereusstream.delay.protocol.RecoveryCandidateKind.LOCAL_STORE
                    && !java.util.Arrays.equals(
                            lineageBase.storeIncarnation(), uuidBytes(manifest.sourceStoreIncarnation()))) {
                throw new IOException("restored local recovery candidate Store Incarnation does not match checkpoint");
            }
        }
        if (recovery.lastObservedFloor() != null
                && !Bytes.constantTimeEquals(
                        recovery.lastObservedFloor().recoveryLineageId(), manifest.recoveryLineageId())) {
            throw new IOException("restored Recovery Floor lineage does not match checkpoint manifest");
        }
        if (recovery.installState() != null
                && recovery.installState().checkpointId() != null
                && !Bytes.constantTimeEquals(recovery.installState().checkpointId(), manifest.checkpointId())) {
            throw new IOException("restored recovery install state checkpoint does not match checkpoint manifest");
        }
        if (recovery.installState() != null
                && recovery.lineageBase() != null
                && !java.util.Arrays.equals(
                        recovery.installState().checkpointId(),
                        recovery.lineageBase().checkpointId())) {
            throw new IOException("restored recovery install state does not match its base candidate");
        }
    }

    private static Path locateOrCreateDbPath(final Path shardRoot) throws IOException {
        final Path activePointer = shardRoot.resolve("ACTIVE");
        if (Files.exists(activePointer, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            if (Files.isSymbolicLink(activePointer)) {
                throw new IOException("ACTIVE pointer must not be a symbolic link");
            }
            final UUID activeStore = readActivePointer(activePointer);
            final Path incarnations = shardRoot.resolve("incarnations");
            final Path activeIncarnation = incarnations.resolve(activeStore.toString());
            final Path activeDb = activeIncarnation.resolve("db");
            if (Files.isSymbolicLink(incarnations)
                    || Files.isSymbolicLink(activeIncarnation)
                    || Files.isSymbolicLink(activeDb)
                    || !Files.isRegularFile(activeDb.resolve("CURRENT"), java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
                throw new IOException("ACTIVE points to a missing DB: " + activeDb);
            }
            return activeDb;
        }
        final Path incarnations = shardRoot.resolve("incarnations");
        final List<Path> candidates;
        if (!Files.exists(incarnations, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            ensureRealDirectory(incarnations);
            return incarnations.resolve(UUID.randomUUID().toString()).resolve("db");
        }
        if (Files.isSymbolicLink(incarnations)
                || !Files.isDirectory(incarnations, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("incarnations path must be a real directory: " + incarnations);
        }
        final List<Path> found = new ArrayList<>();
        try (var stream = Files.list(incarnations)) {
            for (Path path : stream.sorted(
                            Comparator.comparing(item -> item.getFileName().toString()))
                    .toList()) {
                if (Files.isSymbolicLink(path)) {
                    throw new IOException("store incarnation must not be a symbolic link: " + path);
                }
                if (!Files.isDirectory(path, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
                    continue;
                }
                final Path db = path.resolve("db");
                if (Files.isSymbolicLink(db) || Files.isSymbolicLink(db.resolve("CURRENT"))) {
                    throw new IOException("store DB path must not contain a symbolic link: " + db);
                }
                if (Files.isRegularFile(db.resolve("CURRENT"), java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
                    found.add(path);
                }
            }
        }
        candidates = List.copyOf(found);
        if (candidates.size() > 1) {
            throw new IOException("more than one active DB incarnation exists: " + candidates);
        }
        if (candidates.size() == 1) {
            return candidates.get(0).resolve("db");
        }
        return incarnations.resolve(UUID.randomUUID().toString()).resolve("db");
    }

    /** Returns the existing ACTIVE DB path without creating a new incarnation. */
    private static Path existingActiveDbPath(final Path shardRoot) throws IOException {
        final Path activePointer = shardRoot.resolve("ACTIVE");
        if (!Files.exists(activePointer, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            return null;
        }
        if (Files.isSymbolicLink(activePointer)) {
            throw new IOException("ACTIVE pointer must not be a symbolic link");
        }
        final UUID activeStore = readActivePointer(activePointer);
        final Path incarnations = shardRoot.resolve("incarnations");
        final Path activeIncarnation = incarnations.resolve(activeStore.toString());
        final Path activeDb = activeIncarnation.resolve("db");
        if (Files.isSymbolicLink(incarnations)
                || Files.isSymbolicLink(activeIncarnation)
                || Files.isSymbolicLink(activeDb)
                || !Files.isDirectory(incarnations, java.nio.file.LinkOption.NOFOLLOW_LINKS)
                || !Files.isDirectory(activeIncarnation, java.nio.file.LinkOption.NOFOLLOW_LINKS)
                || !Files.isDirectory(activeDb, java.nio.file.LinkOption.NOFOLLOW_LINKS)
                || !Files.isRegularFile(activeDb.resolve("CURRENT"), java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("ACTIVE points to a missing or unsafe DB: " + activeDb);
        }
        return activeDb;
    }

    /**
     * Resolves the fixed local shard path without following a symbolic link in
     * the worker-owned directory components. The configured root itself may
     * be a deployment symlink, but {@code shards/<route>/<partition>} is the
     * physical ownership boundary and must remain inside that root namespace.
     */
    private static Path prepareShardRoot(final ShardStoreConfig config, final ShardId shardId) throws IOException {
        Files.createDirectories(config.rootPath());
        final Path shardsRoot = config.rootPath().resolve("shards");
        ensureRealDirectory(shardsRoot);
        final Path routeRoot =
                shardsRoot.resolve(shardId.routeIncarnation().uuid().toString());
        ensureRealDirectory(routeRoot);
        final Path shardRoot = routeRoot.resolve(Integer.toUnsignedString(shardId.partition()));
        ensureRealDirectory(shardRoot);
        return shardRoot;
    }

    private static void ensureRealDirectory(final Path path) throws IOException {
        if (!Files.exists(path, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            Files.createDirectory(path);
        }
        if (Files.isSymbolicLink(path) || !Files.isDirectory(path, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("shard path component must be a real directory: " + path);
        }
    }

    /** Creates and verifies every component of a local temporary directory. */
    private static void ensureRealDirectoryPath(final Path path) throws IOException {
        final Path absolute = path.toAbsolutePath().normalize();
        final List<Path> missing = new ArrayList<>();
        Path cursor = absolute;
        while (!Files.exists(cursor, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            missing.add(cursor);
            cursor = cursor.getParent();
            if (cursor == null) {
                throw new IOException("directory path has no existing ancestor: " + path);
            }
        }
        if (Files.isSymbolicLink(cursor) || !Files.isDirectory(cursor, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("temporary path component must be a real directory: " + cursor);
        }
        for (int index = missing.size() - 1; index >= 0; index--) {
            cursor = missing.get(index);
            if (!Files.exists(cursor, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
                try {
                    Files.createDirectory(cursor);
                } catch (java.nio.file.FileAlreadyExistsException racedCreate) {
                    // Re-check below; a concurrent creator is safe only when
                    // it installed a real directory rather than a symlink.
                }
            }
            if (Files.isSymbolicLink(cursor) || !Files.isDirectory(cursor, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
                throw new IOException("temporary path component must be a real directory: " + cursor);
            }
        }
    }

    private static boolean hasActiveDb(final Path shardRoot) throws IOException {
        return existingActiveDbPath(shardRoot) != null;
    }

    private static UUID storeUuidFromPath(final Path dbPath) throws IOException {
        try {
            return UUID.fromString(dbPath.getParent().getFileName().toString());
        } catch (IllegalArgumentException exception) {
            throw new IOException("DB path does not carry a valid Store Incarnation: " + dbPath, exception);
        }
    }

    private static void writeActivePointer(final Path shardRoot, final UUID storeUuid) throws IOException {
        ensureRealDirectory(shardRoot.resolve("incarnations"));
        final byte[] body = java.nio.ByteBuffer.allocate(4 + 16)
                .putInt(ACTIVE_MAGIC)
                .put(uuidBytes(storeUuid))
                .array();
        final byte[] encoded = Bytes.concat(body, Bytes.crc32cbe(body));
        final Path temporary = shardRoot.resolve("ACTIVE.tmp");
        if (Files.isSymbolicLink(temporary)
                || (Files.exists(temporary, java.nio.file.LinkOption.NOFOLLOW_LINKS)
                        && !Files.isRegularFile(temporary, java.nio.file.LinkOption.NOFOLLOW_LINKS))) {
            throw new IOException("ACTIVE.tmp must be a regular non-symbolic file: " + temporary);
        }
        try (FileChannel channel = FileChannel.open(
                temporary,
                StandardOpenOption.CREATE,
                StandardOpenOption.TRUNCATE_EXISTING,
                StandardOpenOption.WRITE,
                LinkOption.NOFOLLOW_LINKS)) {
            final ByteBuffer buffer = ByteBuffer.wrap(encoded);
            while (buffer.hasRemaining()) {
                channel.write(buffer);
            }
            channel.force(true);
        }
        Files.move(
                temporary,
                shardRoot.resolve("ACTIVE"),
                StandardCopyOption.ATOMIC_MOVE,
                StandardCopyOption.REPLACE_EXISTING);
        try (FileChannel channel = FileChannel.open(shardRoot, StandardOpenOption.READ)) {
            channel.force(true);
        }
    }

    private static UUID readActivePointer(final Path pointer) throws IOException {
        final byte[] encoded = LocalStatePathGuard.readRegularFileNoFollow(pointer, 4L + 16 + 4, "ACTIVE pointer");
        if (encoded == null) {
            throw new IOException("ACTIVE pointer disappeared while being read: " + pointer);
        }
        if (encoded.length != 4 + 16 + 4) {
            throw new IOException("invalid ACTIVE pointer length");
        }
        final long expected = Bytes.crc32c(encoded, 0, encoded.length - 4);
        final long actual = Bytes.readU32be(encoded, encoded.length - 4);
        if (expected != actual || java.nio.ByteBuffer.wrap(encoded).getInt() != ACTIVE_MAGIC) {
            throw new IOException("invalid ACTIVE pointer checksum or magic");
        }
        final java.nio.ByteBuffer input = java.nio.ByteBuffer.wrap(encoded, 4, 16);
        return new UUID(input.getLong(), input.getLong());
    }

    private static ShardStore openAtPath(
            final ShardStoreConfig config,
            final ShardId shardId,
            final Path dbPath,
            final SharedRocksDbResources resources,
            final UUID restoreStoreIncarnation,
            final boolean acquireOwnedSlot,
            final boolean publishOpenMarkers)
            throws IOException, RocksDBException {
        return openAtPath(
                config, shardId, dbPath, resources, restoreStoreIncarnation, acquireOwnedSlot, publishOpenMarkers, 1);
    }

    private static ShardStore openAtPath(
            final ShardStoreConfig config,
            final ShardId shardId,
            final Path dbPath,
            final SharedRocksDbResources resources,
            final UUID restoreStoreIncarnation,
            final boolean acquireOwnedSlot,
            final boolean publishOpenMarkers,
            final int expectedFormat)
            throws IOException, RocksDBException {
        return openAtPath(
                config,
                shardId,
                dbPath,
                resources,
                restoreStoreIncarnation,
                acquireOwnedSlot,
                publishOpenMarkers,
                expectedFormat,
                true);
    }

    private static ShardStore openAtPath(
            final ShardStoreConfig config,
            final ShardId shardId,
            final Path dbPath,
            final SharedRocksDbResources resources,
            final UUID restoreStoreIncarnation,
            final boolean acquireOwnedSlot,
            final boolean publishOpenMarkers,
            final int expectedFormat,
            final boolean registerPhysicalUsage)
            throws IOException, RocksDBException {
        return openAtPath(
                config,
                shardId,
                dbPath,
                resources,
                restoreStoreIncarnation,
                acquireOwnedSlot,
                publishOpenMarkers,
                expectedFormat,
                registerPhysicalUsage,
                false);
    }

    private static ShardStore openAtPath(
            ShardStoreConfig config,
            ShardId shardId,
            Path dbPath,
            SharedRocksDbResources resources,
            UUID restoreStoreIncarnation,
            boolean acquireOwnedSlot,
            boolean publishOpenMarkers,
            int expectedFormat,
            boolean registerPhysicalUsage,
            boolean inspectionOnly)
            throws IOException, RocksDBException {
        if (inspectionOnly
                && (restoreStoreIncarnation != null
                        || acquireOwnedSlot
                        || publishOpenMarkers
                        || registerPhysicalUsage)) {
            throw new IllegalArgumentException("private inspection cannot rewrite or register a Store");
        }
        resources.requireConfig(config);
        boolean acquireSlotAcquired = false;
        boolean ownedSlotAcquired = false;
        boolean dbSlotAcquired = false;
        ShardStore opened = null;
        try {
            resources.acquireShardAcquireSlot();
            acquireSlotAcquired = true;
            if (acquireOwnedSlot) {
                resources.acquireOwnedShardSlot(shardId);
                ownedSlotAcquired = true;
            }
            resources.acquireDbSlot();
            dbSlotAcquired = true;
            opened = openAtPathWithSlot(
                    config,
                    shardId,
                    dbPath,
                    resources,
                    restoreStoreIncarnation,
                    acquireOwnedSlot,
                    publishOpenMarkers,
                    expectedFormat,
                    registerPhysicalUsage,
                    inspectionOnly);
            resources.releaseShardAcquireSlot();
            acquireSlotAcquired = false;
            return opened;
        } catch (IOException | RocksDBException | RuntimeException | Error exception) {
            Throwable cleanupFailure = null;
            if (opened == null) {
                if (exception instanceof RawStoreOpeningCleanup raw) {
                    raw.retainSlots(resources, shardId, dbSlotAcquired, ownedSlotAcquired, acquireSlotAcquired);
                    dbSlotAcquired = false;
                    ownedSlotAcquired = false;
                    acquireSlotAcquired = false;
                }
                for (var child : exception.getSuppressed()) {
                    if (child instanceof RawStoreOpeningCleanup raw) {
                        raw.retainSlots(resources, shardId, dbSlotAcquired, ownedSlotAcquired, acquireSlotAcquired);
                        dbSlotAcquired = false;
                        ownedSlotAcquired = false;
                        acquireSlotAcquired = false;
                    }
                }
            }
            if (opened != null && !opened.isClosed()) {
                // A failure after native open (most importantly, a failed
                // short-lived acquire-slot release) must close the exact
                // Store before the outer slot cleanup can run. If close is
                // still unconfirmed after the bounded retries, retain the
                // DB/owned capacities instead of releasing them underneath a
                // live native handle.
                for (int attempt = 0; attempt < 2 && !opened.isClosed(); attempt++) {
                    try {
                        opened.close();
                    } catch (RuntimeException | Error failure) {
                        cleanupFailure = appendCloseFailure(cleanupFailure, failure);
                    }
                }
                // The DB/owned slots are released by ShardStore.close()
                // itself when that close succeeds. If it did not succeed,
                // deliberately clear the outer cleanup flags so a live or
                // uncertain native handle cannot be released underneath.
                dbSlotAcquired = false;
                ownedSlotAcquired = false;
                if (!opened.isClosed()) {
                    exception.addSuppressed(new RestoreNativeCleanup(opened, null, null));
                }
            }
            // The DB slot is acquired after the owned slot. Release only the
            // slots that this invocation actually acquired, but keep trying
            // after a failed release so one broken semaphore transition does
            // not strand the other worker capacities.
            if (dbSlotAcquired) {
                try {
                    resources.releaseDbSlot();
                } catch (RuntimeException | Error failure) {
                    cleanupFailure = appendCloseFailure(cleanupFailure, failure);
                }
            }
            if (ownedSlotAcquired) {
                try {
                    resources.releaseOwnedShardSlot(shardId);
                } catch (RuntimeException | Error failure) {
                    cleanupFailure = appendCloseFailure(cleanupFailure, failure);
                }
            }
            if (acquireSlotAcquired) {
                try {
                    resources.releaseShardAcquireSlot();
                } catch (RuntimeException | Error failure) {
                    cleanupFailure = appendCloseFailure(cleanupFailure, failure);
                }
            }
            if (cleanupFailure != null && cleanupFailure != exception) {
                exception.addSuppressed(cleanupFailure);
            }
            throw exception;
        }
    }

    // RocksDB JNI deprecates the explicit split setters in favor of the single
    // max-background-jobs knob, but requires a nonzero flush reserve and a
    // separate compaction ceiling, so keep the registered split at this boundary.
    @SuppressWarnings("deprecation")
    private static ShardStore openAtPathWithSlot(
            final ShardStoreConfig config,
            final ShardId shardId,
            final Path dbPath,
            final SharedRocksDbResources resources,
            final UUID restoreStoreIncarnation,
            final boolean ownsShardSlot,
            final boolean publishOpenMarkers,
            final int expectedFormat,
            final boolean registerPhysicalUsage,
            final boolean inspectionOnly)
            throws IOException, RocksDBException {
        // Files.createDirectories(dbPath) follows a symlink in any missing
        // parent component. That would let a raced or pre-planted
        // `incarnations/<store>/` (or restore staging) redirect RocksDB to a
        // different physical ownership boundary. Walk the complete path
        // below the configured Worker root one component at a time and
        // verify each component with NOFOLLOW_LINKS before RocksDB opens it.
        ensureRealDbPath(config, dbPath, !inspectionOnly);
        final Path current = dbPath.resolve("CURRENT");
        if (Files.isSymbolicLink(current)) {
            throw new IOException("RocksDB CURRENT must not be a symbolic link: " + current);
        }
        final boolean existing = Files.isRegularFile(current, java.nio.file.LinkOption.NOFOLLOW_LINKS);
        if (inspectionOnly && !existing) {
            throw new IOException("private inspection requires an existing complete DB");
        }
        final List<ColumnFamilyOptions> cfOptions = new ArrayList<>();
        final List<ColumnFamilyDescriptor> descriptors = descriptors(config, resources, existing, cfOptions, dbPath);
        final DBOptions dbOptions = new DBOptions()
                .setCreateIfMissing(!inspectionOnly)
                .setCreateMissingColumnFamilies(!inspectionOnly)
                .setParanoidChecks(true)
                .setMaxOpenFiles(config.maxOpenFilesPerDb())
                .setEnv(resources.env())
                .setMaxBackgroundJobs(config.maxBackgroundJobsPerDb())
                .setMaxBackgroundFlushes(config.reservedFlushJobs())
                .setMaxBackgroundCompactions(config.maxCompactionJobs())
                // ColumnFamilyOptions.setWriteBufferSize() is only a
                // per-CF ceiling. 's maxWriteBufferBytesPerDb is an
                // aggregate DB ceiling, so bind the DB-level option as well;
                // otherwise the seven application CFs (plus RocksDB's
                // mandatory default CF) could each consume the configured
                // amount before the shared process WBM noticed pressure.
                .setDbWriteBufferSize(config.maxWriteBufferBytesPerDb())
                .setWriteBufferManager(resources.writeBufferManager())
                .setRateLimiter(resources.rateLimiter());
        final List<ColumnFamilyHandle> openedHandles = new ArrayList<>();
        final RocksDB db;
        try {
            db = inspectionOnly
                    ? RocksDB.openReadOnly(dbOptions, dbPath.toString(), descriptors, openedHandles)
                    : RocksDB.open(dbOptions, dbPath.toString(), descriptors, openedHandles);
        } catch (RocksDBException | RuntimeException | Error exception) {
            final Throwable cleanupFailure = closeHandles(null, openedHandles, cfOptions, dbOptions);
            if (cleanupFailure != null) {
                exception.addSuppressed(
                        new RawStoreOpeningCleanup(null, openedHandles, cfOptions, dbOptions, cleanupFailure));
            }
            throw exception;
        }
        boolean keepOpen = false;
        Throwable primaryFailure = null;
        try {
            final Map<ColumnFamily, ColumnFamilyHandle> handles = new EnumMap<>(ColumnFamily.class);
            for (int index = 0; index < ColumnFamily.values().length; index++) {
                handles.put(ColumnFamily.values()[index], openedHandles.get(index + 1));
            }
            if (hasDefaultColumnFamilyData(db, openedHandles.get(0))) {
                throw new IllegalStateException("default RocksDB column family must remain empty");
            }
            final byte[] encodedIdentity =
                    db.get(handles.get(ColumnFamily.META), KeyCodec.metaFixed(META_SHARD_IDENTITY));
            final byte[] identityBytes = encodedIdentity == null
                    ? null
                    : ValueEnvelope.decode(encodedIdentity, META_FIXED_VALUE_TYPE)
                            .payload();
            StoreMetadata metadata;
            StoreRuntimeMetadata runtimeMetadata;
            if (identityBytes == null) {
                if (existing) {
                    throw new IllegalStateException("existing shard DB is missing meta_cf shard identity");
                }
                final UUID storeUuid;
                try {
                    storeUuid = UUID.fromString(dbPath.getParent().getFileName().toString());
                } catch (IllegalArgumentException exception) {
                    throw new IllegalStateException(
                            "DB path does not carry a valid store incarnation: " + dbPath, exception);
                }
                final byte[] storeIncarnation = java.nio.ByteBuffer.allocate(16)
                        .putLong(storeUuid.getMostSignificantBits())
                        .putLong(storeUuid.getLeastSignificantBits())
                        .array();
                final StoreMetadata created = new StoreMetadata(
                        expectedFormat,
                        shardId,
                        storeIncarnation,
                        Bytes.sha256(Bytes.concat(
                                Bytes.utf8("nereus-delay-db-identity\0"),
                                storeIncarnation,
                                shardId.routeIncarnation().bytes(),
                                Bytes.u32beBits(shardId.partition()))));
                try (WriteBatch batch = new WriteBatch();
                        WriteOptions writeOptions = new WriteOptions().setSync(true)) {
                    batch.put(
                            handles.get(ColumnFamily.META),
                            KeyCodec.metaFixed(META_STORE_FORMAT),
                            ValueEnvelope.encode(META_FIXED_VALUE_TYPE, Bytes.u32be(expectedFormat)));
                    batch.put(
                            handles.get(ColumnFamily.META),
                            KeyCodec.metaFixed(META_SHARD_IDENTITY),
                            ValueEnvelope.encode(META_FIXED_VALUE_TYPE, created.encode()));
                    db.write(writeOptions, batch);
                }
                metadata = created;
            } else {
                metadata = StoreMetadata.decode(identityBytes);
                if (!metadata.shardId().equals(shardId)) {
                    throw new IllegalStateException(
                            "shard identity mismatch: expected " + shardId + " got " + metadata.shardId());
                }
                final UUID pathStoreIncarnation = incarnationFromPath(dbPath);
                if (!inspectionOnly
                        && pathStoreIncarnation != null
                        && !pathStoreIncarnation.equals(metadata.storeIncarnationUuid())) {
                    throw new IllegalStateException("store incarnation does not match DB path: expected "
                            + pathStoreIncarnation + " got " + metadata.storeIncarnationUuid());
                }
            }
            final byte[] format = optionalFixedValue(db, handles.get(ColumnFamily.META), META_STORE_FORMAT);
            if (metadata.storeFormatVersion() != expectedFormat
                    || format == null
                    || format.length != Integer.BYTES
                    || Bytes.readU32be(format, 0) != expectedFormat) {
                throw new IllegalStateException("Store format does not match the explicitly selected reader");
            }
            if (expectedFormat == 1
                    && publishOpenMarkers
                    && db.get(
                                    handles.get(ColumnFamily.META),
                                    com.nereusstream.delay.protocol.TargetMigrationShadowProgress.keyFor(shardId))
                            != null) {
                throw new IllegalStateException("migration shadow cannot reopen as an ordinary legacy writer");
            }
            if (restoreStoreIncarnation != null && identityBytes != null) {
                final byte[] storeIncarnation = uuidBytes(restoreStoreIncarnation);
                final StoreMetadata restored = new StoreMetadata(
                        metadata.storeFormatVersion(), shardId, storeIncarnation, metadata.dbIdentity());
                try (WriteBatch batch = new WriteBatch();
                        WriteOptions writeOptions = new WriteOptions().setSync(true)) {
                    batch.put(
                            handles.get(ColumnFamily.META),
                            KeyCodec.metaFixed(META_SHARD_IDENTITY),
                            ValueEnvelope.encode(META_FIXED_VALUE_TYPE, restored.encode()));
                    db.write(writeOptions, batch);
                }
                metadata = restored;
            }
            final byte[] controlSnapshotBytes =
                    optionalFixedValue(db, handles.get(ColumnFamily.META), META_CONTROL_SNAPSHOT);
            final CompatibleControlSnapshot controlSnapshot = expectedFormat == 1 && controlSnapshotBytes != null
                    ? CompatibleControlSnapshot.decode(controlSnapshotBytes)
                    : null;
            if (expectedFormat == 2 && controlSnapshotBytes != null) {
                final var targetControl =
                        com.nereusstream.delay.protocol.TargetInitialControlSnapshot.decode(controlSnapshotBytes);
                if (!shardId.equals(targetControl.input().scope().shard())) {
                    throw new IllegalStateException("persisted Target control snapshot belongs to another Shard");
                }
            }
            if (controlSnapshot != null
                    && !shardId.equals(controlSnapshot.shard().shardId())) {
                throw new IllegalStateException("persisted control snapshot belongs to another shard");
            }
            validateFixedMetadata(db, handles.get(ColumnFamily.META), shardId);
            final RuntimeMetadataRead runtimeRead = readRuntimeMetadata(db, handles.get(ColumnFamily.META));
            runtimeMetadata = runtimeRead.metadata();
            StoreRuntimeMetadata.requireEvidenceCursorScope(runtimeMetadata.evidenceCursors(), expectedFormat, shardId);
            StoreRecoveryMetadata recoveryMetadata = readRecoveryMetadata(
                    db, handles.get(ColumnFamily.META), metadata, restoreStoreIncarnation != null || inspectionOnly);
            final long closedIngressDeadlineThrough = runtimeRead.closedIngressDeadlineThrough();
            if (publishOpenMarkers) {
                if (runtimeMetadata.cleanCloseMarker()) {
                    runtimeMetadata = runtimeMetadata.withCleanCloseMarker(false);
                }
                final RecoveryInstallPhase openPhase = pendingTargetInstall(metadata, recoveryMetadata)
                        ? RecoveryInstallPhase.INSTALLED
                        : restoreStoreIncarnation == null ? RecoveryInstallPhase.OPEN : RecoveryInstallPhase.INSTALLED;
                recoveryMetadata = recoveryMetadata.withInstallState(new RecoveryInstallState(
                        openPhase, uuidBytes(metadata.storeIncarnationUuid()), recoveryMetadata.checkpointId()));
                try (WriteBatch batch = new WriteBatch();
                        WriteOptions writeOptions = new WriteOptions().setSync(true)) {
                    putRuntimeMetadata(
                            batch, handles.get(ColumnFamily.META), runtimeMetadata, closedIngressDeadlineThrough);
                    putRecoveryMetadata(batch, handles.get(ColumnFamily.META), recoveryMetadata);
                    db.write(writeOptions, batch);
                }
            }
            final ShardStore result = new ShardStore(
                    config,
                    shardId,
                    dbPath,
                    resources,
                    db,
                    dbOptions,
                    openedHandles.get(0),
                    cfOptions,
                    handles,
                    metadata,
                    ownsShardSlot,
                    registerPhysicalUsage,
                    runtimeMetadata,
                    recoveryMetadata,
                    controlSnapshot,
                    closedIngressDeadlineThrough);
            result.inspectionOnly = inspectionOnly;
            if (inspectionOnly) {
                result.cleanCloseAttempted = true;
            }
            if (registerPhysicalUsage) {
                if (expectedFormat == 1 && !publishOpenMarkers) {
                    resources.registerPrivateCopyPhysicalUsage(shardId, result.physicalUsageSource);
                } else {
                    resources.registerPhysicalUsage(shardId, result.physicalUsageSource);
                }
            }
            keepOpen = true;
            return result;
        } catch (IOException | RocksDBException | RuntimeException | Error exception) {
            primaryFailure = exception;
            throw exception;
        } finally {
            if (!keepOpen) {
                final Throwable cleanupFailure = closeHandles(db, openedHandles, cfOptions, dbOptions);
                if (cleanupFailure != null) {
                    if (primaryFailure != null) {
                        primaryFailure.addSuppressed(
                                new RawStoreOpeningCleanup(db, openedHandles, cfOptions, dbOptions, cleanupFailure));
                    } else {
                        throw new RawStoreOpeningCleanup(db, openedHandles, cfOptions, dbOptions, cleanupFailure);
                    }
                }
            }
        }
    }

    /**
     * Creates/verifies every DB path component below the configured root
     * without following a symlink in the Worker-owned namespace. The root
     * itself may be a deployment-managed symlink; all descendants are the
     * physical shard/restore ownership boundary and must be real directories.
     */
    private static void ensureRealDbPath(final ShardStoreConfig config, final Path dbPath) throws IOException {
        ensureRealDbPath(config, dbPath, true);
    }

    private static void ensureRealDbPath(final ShardStoreConfig config, final Path dbPath, boolean create)
            throws IOException {
        final Path root = config.rootPath().toAbsolutePath().normalize();
        final Path target = dbPath.toAbsolutePath().normalize();
        if (target.equals(root) || !target.startsWith(root)) {
            throw new IOException("DB path must remain below the configured Worker root: " + dbPath);
        }
        Path cursor = root;
        for (Path component : root.relativize(target)) {
            cursor = cursor.resolve(component);
            if (!Files.exists(cursor, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
                if (!create) {
                    throw new IOException("inspection DB path component is missing: " + cursor);
                }
                try {
                    Files.createDirectory(cursor);
                } catch (java.nio.file.FileAlreadyExistsException racedCreate) {
                    // Re-check below. A concurrent creator is safe only if
                    // it installed a real directory rather than a symlink.
                }
            }
            if (Files.isSymbolicLink(cursor) || !Files.isDirectory(cursor, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
                throw new IOException("DB path component must be a real directory: " + cursor);
            }
        }
    }

    private static RuntimeMetadataRead readRuntimeMetadata(final RocksDB db, final ColumnFamilyHandle metaHandle)
            throws RocksDBException {
        final byte[] ingressFenceBytes = optionalFixedValue(db, metaHandle, META_INGRESS_FENCE_STATE);
        final IngressFenceState ingressFence = ingressFenceBytes == null
                ? new IngressFenceState(IngressFenceState.OPEN, null)
                : IngressFenceState.decode(ingressFenceBytes);
        final byte[] evidenceBytes = optionalFixedValue(db, metaHandle, META_EVIDENCE_CURSORS);
        final byte[] checkpointId = optionalFixedValue(db, metaHandle, META_CHECKPOINT_ID);
        final byte[] ownerBytes = optionalFixedValue(db, metaHandle, META_OWNER_EPOCH);
        final byte[] cleanBytes = optionalFixedValue(db, metaHandle, META_CLEAN_CLOSE_MARKER);
        final long ownerEpoch;
        if (ownerBytes == null) {
            ownerEpoch = 0;
        } else {
            if (ownerBytes.length != Long.BYTES) {
                throw new IllegalArgumentException("invalid persisted owner epoch");
            }
            ownerEpoch = Bytes.readU64be(ownerBytes, 0);
        }
        final boolean cleanClose;
        if (cleanBytes == null) {
            cleanClose = false;
        } else {
            if (cleanBytes.length != 1 || (cleanBytes[0] != 0 && cleanBytes[0] != 1)) {
                throw new IllegalArgumentException("invalid clean-close marker");
            }
            cleanClose = cleanBytes[0] == 1;
        }
        final List<EvidenceCursor> evidenceCursors =
                evidenceBytes == null ? List.of() : StoreRuntimeMetadata.decodeEvidenceCursors(evidenceBytes);
        return new RuntimeMetadataRead(
                new StoreRuntimeMetadata(ingressFence.proofId(), checkpointId, ownerEpoch, cleanClose, evidenceCursors),
                ingressFence.closedThroughEpochMs());
    }

    private static StoreRecoveryMetadata readRecoveryMetadata(
            final RocksDB db,
            final ColumnFamilyHandle metaHandle,
            final StoreMetadata metadata,
            final boolean installMode)
            throws RocksDBException {
        final byte[] lineageBytes = optionalRecoveryValue(db, metaHandle, META_RECOVERY_LINEAGE_BASE);
        final RecoveryCandidateRef lineageBase =
                lineageBytes == null ? null : RecoveryCandidateRef.decode(lineageBytes);
        if (!installMode
                && lineageBase != null
                && lineageBase.kind() == com.nereusstream.delay.protocol.RecoveryCandidateKind.LOCAL_STORE
                && !java.util.Arrays.equals(lineageBase.storeIncarnation(), metadata.storeIncarnation())) {
            throw new IllegalStateException("local recovery candidate store incarnation does not match DB identity");
        }
        final byte[] floorBytes = optionalRecoveryValue(db, metaHandle, META_RECOVERY_LAST_OBSERVED_FLOOR);
        final RecoveryFloorRef floor = floorBytes == null ? null : RecoveryFloorRef.decode(floorBytes);
        if (floor != null
                && !metadata.shardId().equals(floor.appliedSourcePosition().shardId())) {
            throw new IllegalStateException("persisted Recovery Floor belongs to another shard");
        }
        final byte[] generationBytes = optionalRecoveryValue(db, metaHandle, META_RECOVERY_CATALOG_GENERATION);
        final long catalogGeneration;
        if (generationBytes == null) {
            catalogGeneration = 0;
        } else {
            if (generationBytes.length != Long.BYTES) {
                throw new IllegalArgumentException("invalid persisted recovery catalog generation");
            }
            catalogGeneration = Bytes.readU64be(generationBytes, 0);
            if (catalogGeneration == 0) {
                throw new IllegalArgumentException("persisted recovery catalog generation must be nonzero");
            }
        }
        final byte[] installBytes = optionalRecoveryValue(db, metaHandle, META_RECOVERY_INSTALL_STATE);
        final RecoveryInstallState installState =
                installBytes == null ? null : RecoveryInstallState.decode(installBytes);
        if (installState != null
                && lineageBase != null
                && !java.util.Arrays.equals(installState.checkpointId(), lineageBase.checkpointId())) {
            throw new IllegalStateException("recovery install state checkpoint does not match lineage base");
        }
        if (installState != null && lineageBase == null && installState.checkpointId() != null) {
            throw new IllegalStateException("recovery install state has checkpoint without lineage base");
        }
        if (!installMode
                && installState != null
                && !java.util.Arrays.equals(installState.storeIncarnation(), metadata.storeIncarnation())) {
            throw new IllegalStateException("recovery install state store incarnation does not match DB identity");
        }
        return new StoreRecoveryMetadata(lineageBase, floor, catalogGeneration, installState);
    }

    private static boolean pendingTargetInstall(StoreMetadata metadata, StoreRecoveryMetadata recovery) {
        return metadata.storeFormatVersion() == 2
                && recovery.installState() != null
                && recovery.installState().phase() == RecoveryInstallPhase.INSTALLED;
    }

    private static byte[] optionalRecoveryValue(
            final RocksDB db, final ColumnFamilyHandle metaHandle, final int recoveryKeyKind) throws RocksDBException {
        final byte[] encoded = db.get(metaHandle, KeyCodec.metaRecovery(recoveryKeyKind));
        return encoded == null
                ? null
                : ValueEnvelope.decode(encoded, META_RECOVERY_VALUE_TYPE).payload();
    }

    private static void validateFixedMetadata(
            final RocksDB db, final ColumnFamilyHandle metaHandle, final ShardId shardId) throws RocksDBException {
        final byte[] sourceBytes = optionalFixedValue(db, metaHandle, META_APPLIED_SOURCE_POSITION);
        if (sourceBytes != null) {
            final SourcePosition position = SourcePositionCodec.decode(sourceBytes);
            if (!shardId.equals(position.shardId())) {
                throw new IllegalStateException("persisted source position belongs to another shard");
            }
        }
        validateUnsignedSequence(
                optionalFixedValue(db, metaHandle, META_MUTATION_SEQUENCE), "persisted shard mutation sequence");
        validateUnsignedSequence(optionalFixedValue(db, metaHandle, META_CLAIM_SEQUENCE), "persisted Claim sequence");
        validateOptionalFixedEnvelope(db, metaHandle, META_PAYLOAD_PROOF_CONTROL_STATE, META_PAYLOAD_PROOF_VALUE_TYPE);
        validateOptionalFixedEnvelope(db, metaHandle, META_PROFILE_CONTROL_STATE, META_PROFILE_VALUE_TYPE);
        validateOptionalFixedEnvelope(
                db, metaHandle, META_PROTOCOL_ACTIVATION_STATE, META_PROTOCOL_ACTIVATION_VALUE_TYPE);
    }

    private static void validateOptionalFixedEnvelope(
            final RocksDB db, final ColumnFamilyHandle metaHandle, final int fixedKeyKind, final int valueType)
            throws RocksDBException {
        final byte[] encoded = db.get(metaHandle, KeyCodec.metaFixed(fixedKeyKind));
        if (encoded != null) {
            final byte[] payload = ValueEnvelope.decode(encoded, valueType).payload();
            if (payload.length == 0) {
                throw new IllegalArgumentException("empty fixed metadata payload: " + fixedKeyKind);
            }
        }
    }

    private static void validateUnsignedSequence(final byte[] payload, final String name) {
        if (payload == null) {
            return;
        }
        if (payload.length != Long.BYTES) {
            throw new IllegalArgumentException(name + " is invalid");
        }
    }

    private static byte[] optionalFixedValue(
            final RocksDB db, final ColumnFamilyHandle metaHandle, final int fixedKeyKind) throws RocksDBException {
        final byte[] encoded = db.get(metaHandle, KeyCodec.metaFixed(fixedKeyKind));
        if (encoded == null) {
            return null;
        }
        return ValueEnvelope.decode(encoded, META_FIXED_VALUE_TYPE).payload();
    }

    private static void putRuntimeMetadata(
            final WriteBatch batch,
            final ColumnFamilyHandle metaHandle,
            final StoreRuntimeMetadata next,
            final long closedIngressDeadlineThrough)
            throws RocksDBException {
        if (closedIngressDeadlineThrough < IngressFenceState.OPEN) {
            throw new IllegalArgumentException("closed ingress deadline must be -1 or non-negative");
        }
        final IngressFenceState ingressFence =
                new IngressFenceState(closedIngressDeadlineThrough, next.lastIngressFenceProofId());
        if (ingressFence.closedThroughEpochMs() == IngressFenceState.OPEN && ingressFence.proofId() == null) {
            batch.delete(metaHandle, KeyCodec.metaFixed(META_INGRESS_FENCE_STATE));
        } else {
            batch.put(
                    metaHandle,
                    KeyCodec.metaFixed(META_INGRESS_FENCE_STATE),
                    ValueEnvelope.encode(META_FIXED_VALUE_TYPE, ingressFence.canonicalBytes()));
        }
        batch.put(
                metaHandle,
                KeyCodec.metaFixed(META_EVIDENCE_CURSORS),
                ValueEnvelope.encode(META_FIXED_VALUE_TYPE, next.evidenceCursorArrayCanonicalBytes()));
        putOptionalFixedValue(batch, metaHandle, META_CHECKPOINT_ID, next.lastCheckpointId());
        batch.put(
                metaHandle,
                KeyCodec.metaFixed(META_OWNER_EPOCH),
                ValueEnvelope.encode(META_FIXED_VALUE_TYPE, Bytes.u64beBits(next.lastOpenedOwnerEpoch())));
        batch.put(
                metaHandle,
                KeyCodec.metaFixed(META_CLEAN_CLOSE_MARKER),
                ValueEnvelope.encode(META_FIXED_VALUE_TYPE, Bytes.u8(next.cleanCloseMarker() ? 1 : 0)));
    }

    private static void putRecoveryMetadata(
            final WriteBatch batch, final ColumnFamilyHandle metaHandle, final StoreRecoveryMetadata next)
            throws RocksDBException {
        putOptionalRecoveryValue(
                batch,
                metaHandle,
                META_RECOVERY_LINEAGE_BASE,
                next.lineageBase() == null ? null : next.lineageBase().canonicalBytes());
        putOptionalRecoveryValue(
                batch,
                metaHandle,
                META_RECOVERY_LAST_OBSERVED_FLOOR,
                next.lastObservedFloor() == null
                        ? null
                        : next.lastObservedFloor().canonicalBytes());
        putOptionalRecoveryValue(
                batch,
                metaHandle,
                META_RECOVERY_CATALOG_GENERATION,
                next.catalogGeneration() == 0 ? null : Bytes.u64beBits(next.catalogGeneration()));
        putOptionalRecoveryValue(
                batch,
                metaHandle,
                META_RECOVERY_INSTALL_STATE,
                next.installState() == null ? null : next.installState().canonicalBytes());
    }

    private static void putOptionalRecoveryValue(
            final WriteBatch batch,
            final ColumnFamilyHandle metaHandle,
            final int recoveryKeyKind,
            final byte[] payload)
            throws RocksDBException {
        final byte[] key = KeyCodec.metaRecovery(recoveryKeyKind);
        if (payload == null) {
            batch.delete(metaHandle, key);
        } else {
            batch.put(metaHandle, key, ValueEnvelope.encode(META_RECOVERY_VALUE_TYPE, payload));
        }
    }

    private static void putOptionalFixedValue(
            final WriteBatch batch, final ColumnFamilyHandle metaHandle, final int fixedKeyKind, final byte[] payload)
            throws RocksDBException {
        final byte[] key = KeyCodec.metaFixed(fixedKeyKind);
        if (payload == null) {
            batch.delete(metaHandle, key);
        } else {
            batch.put(metaHandle, key, ValueEnvelope.encode(META_FIXED_VALUE_TYPE, payload));
        }
    }

    private static IngressFenceState readIngressFenceState(final RocksDB db, final ColumnFamilyHandle metaHandle)
            throws RocksDBException {
        final byte[] encoded = db.get(metaHandle, KeyCodec.metaFixed(META_INGRESS_FENCE_STATE));
        if (encoded == null) {
            return new IngressFenceState(IngressFenceState.OPEN, null);
        }
        return IngressFenceState.decode(
                ValueEnvelope.decode(encoded, META_FIXED_VALUE_TYPE).payload());
    }

    private record RuntimeMetadataRead(StoreRuntimeMetadata metadata, long closedIngressDeadlineThrough) {}

    private static byte[] uuidBytes(final UUID uuid) {
        return java.nio.ByteBuffer.allocate(16)
                .putLong(uuid.getMostSignificantBits())
                .putLong(uuid.getLeastSignificantBits())
                .array();
    }

    private static UUID incarnationFromPath(final Path dbPath) throws IOException {
        final Path incarnation = dbPath.getParent();
        final Path container = incarnation == null ? null : incarnation.getParent();
        if (container == null || !"incarnations".equals(container.getFileName().toString())) {
            return null;
        }
        try {
            return UUID.fromString(incarnation.getFileName().toString());
        } catch (IllegalArgumentException exception) {
            throw new IOException("DB path has an invalid store incarnation: " + dbPath, exception);
        }
    }

    private static void copyTree(final Path source, final Path target) throws IOException {
        final List<Path> copiedDirectories = new ArrayList<>();
        ensureRealDirectoryPath(target);
        try (var paths = Files.walk(source)) {
            final var iterator = paths.iterator();
            while (iterator.hasNext()) {
                final Path path = iterator.next();
                final Path destination = target.resolve(source.relativize(path).toString());
                if (Files.isSymbolicLink(path)) {
                    throw new IOException("checkpoint contains a symbolic link: " + path);
                }
                if (Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS)) {
                    ensureRealDirectoryPath(destination);
                    copiedDirectories.add(destination);
                } else if (Files.isRegularFile(path, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
                    ensureRealDirectoryPath(destination.getParent());
                    Files.copy(path, destination, LinkOption.NOFOLLOW_LINKS);
                    forceFile(destination);
                } else {
                    throw new IOException("checkpoint contains a non-regular file: " + path);
                }
            }
        }
        // Persist children before their parent directories, so a later ACTIVE
        // pointer publication cannot expose a directory whose copied DB files
        // still exist only in the page cache.
        for (int index = copiedDirectories.size() - 1; index >= 0; index--) {
            forceDirectory(copiedDirectories.get(index));
        }
    }

    private static void forceFile(final Path file) throws IOException {
        if (Files.isSymbolicLink(file) || !Files.isRegularFile(file, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("file must be a real regular file: " + file);
        }
        try (FileChannel channel = FileChannel.open(file, StandardOpenOption.WRITE)) {
            channel.force(true);
        }
    }

    private static void forceIncarnationBeforeActivePointer(final Path dbPath) throws IOException {
        forceDirectory(dbPath);
        forceDirectory(dbPath.getParent());
    }

    private static void deleteTree(final Path root) throws IOException {
        if (!Files.exists(root)) {
            return;
        }
        Files.walkFileTree(root, new SimpleFileVisitor<>() {
            @Override
            public FileVisitResult visitFile(final Path file, final BasicFileAttributes attributes) throws IOException {
                Files.deleteIfExists(file);
                return FileVisitResult.CONTINUE;
            }

            @Override
            public FileVisitResult postVisitDirectory(final Path directory, final IOException exception)
                    throws IOException {
                if (exception != null) {
                    throw exception;
                }
                Files.deleteIfExists(directory);
                return FileVisitResult.CONTINUE;
            }
        });
    }

    private static List<ColumnFamilyDescriptor> descriptors(
            final ShardStoreConfig config,
            final SharedRocksDbResources resources,
            final boolean existing,
            final List<ColumnFamilyOptions> options,
            final Path dbPath)
            throws IOException, RocksDBException {
        final List<byte[]> existingNames;
        if (existing) {
            try (Options listOptions = new Options()) {
                existingNames = RocksDB.listColumnFamilies(listOptions, dbPath.toString());
            }
            final Set<String> names = new HashSet<>();
            for (byte[] name : existingNames) {
                names.add(new String(name, java.nio.charset.StandardCharsets.UTF_8));
            }
            final Set<String> expected = new HashSet<>();
            expected.add(new String(RocksDB.DEFAULT_COLUMN_FAMILY, java.nio.charset.StandardCharsets.UTF_8));
            for (ColumnFamily family : ColumnFamily.values()) {
                expected.add(family.rocksName());
            }
            if (!names.equals(expected)) {
                throw new IOException("DB column families differ from set: " + names);
            }
        }
        final List<ColumnFamilyDescriptor> result = new ArrayList<>();
        result.add(new ColumnFamilyDescriptor(
                RocksDB.DEFAULT_COLUMN_FAMILY, familyOptions(resources, config.maxWriteBufferBytesPerDb())));
        options.add(result.get(0).getOptions());
        for (ColumnFamily family : ColumnFamily.values()) {
            final ColumnFamilyDescriptor descriptor = new ColumnFamilyDescriptor(
                    family.rocksName().getBytes(java.nio.charset.StandardCharsets.UTF_8),
                    familyOptions(resources, config.maxWriteBufferBytesPerDb()));
            result.add(descriptor);
            options.add(descriptor.getOptions());
        }
        return result;
    }

    private static ColumnFamilyOptions familyOptions(
            final SharedRocksDbResources resources, final long maxWriteBufferBytesPerDb) {
        final BlockBasedTableConfig table = new BlockBasedTableConfig().setBlockCache(resources.blockCache());
        return new ColumnFamilyOptions().setTableFormatConfig(table).setWriteBufferSize(maxWriteBufferBytesPerDb);
    }

    private static Throwable closeQuietly(final List<ColumnFamilyOptions> options) {
        Throwable failure = null;
        for (ColumnFamilyOptions option : options) {
            try {
                option.close();
            } catch (RuntimeException | Error closeException) {
                failure = appendCloseFailure(failure, closeException);
            }
        }
        return failure;
    }

    private static Throwable closeHandles(
            final RocksDB db,
            final List<ColumnFamilyHandle> handles,
            final List<ColumnFamilyOptions> options,
            final DBOptions dbOptions) {
        Throwable failure = null;
        for (ColumnFamilyHandle handle : handles) {
            try {
                handle.close();
            } catch (RuntimeException | Error closeException) {
                failure = appendCloseFailure(failure, closeException);
            }
        }
        try {
            if (db != null) {
                db.close();
            }
        } catch (RuntimeException | Error closeException) {
            failure = appendCloseFailure(failure, closeException);
        }
        final Throwable optionsFailure = closeQuietly(options);
        failure = appendCloseFailure(failure, optionsFailure);
        try {
            dbOptions.close();
        } catch (RuntimeException | Error closeException) {
            failure = appendCloseFailure(failure, closeException);
        }
        return failure;
    }

    private static void closeAfterActivePointerFailure(final ShardStore opened, final IOException failure) {
        closeAfterRecoveryValidationFailure(opened, failure);
    }

    private static void closeAfterRecoveryValidationFailure(final ShardStore opened, final Throwable failure) {
        for (int attempt = 0; attempt < 2; attempt++) {
            try {
                opened.close();
                return;
            } catch (RuntimeException | Error cleanupException) {
                failure.addSuppressed(cleanupException);
            }
        }
    }

    private static boolean hasDefaultColumnFamilyData(final RocksDB db, final ColumnFamilyHandle defaultHandle) {
        try (RocksIterator iterator = db.newIterator(defaultHandle)) {
            iterator.seekToFirst();
            iterator.status();
            return iterator.isValid();
        } catch (RocksDBException exception) {
            throw new IllegalStateException("cannot validate default column family", exception);
        }
    }

    public ShardId shardId() {
        return shardId;
    }

    public Path dbPath() {
        return dbPath;
    }

    public StoreMetadata metadata() {
        return metadata;
    }

    /** Returns the process-wide resource envelope that owns this DB slot. */
    public SharedRocksDbResources sharedResources() {
        return resources;
    }

    /** Returns a checked point-in-time physical usage observation for this DB. */
    public synchronized RocksDbUsageSnapshot physicalUsage() {
        ensureOpen();
        return RocksDbUsageSnapshot.collect(shardId, db, dbPath);
    }

    /** Applies a per-DB usage guard against the filesystem containing this store. */
    public synchronized void requirePhysicalUsageWithin(final RocksDbUsageLimits limits) {
        ensureOpen();
        Objects.requireNonNull(limits, "limits").validate(List.of(physicalUsage()), config.rootPath());
    }

    /** Returns whether Store close has fenced operations and may need a retry. */
    public synchronized boolean isCloseStarted() {
        return closeStarted;
    }

    /** Pure local close fence for SDK guards; observing it never acquires the Store monitor. */
    public boolean closeFenceRaised() {
        return closeStarted;
    }

    /** Local admission fence; Owner publication and uncertain writes cannot expose a stale projection. */
    public boolean nativeExposureFenceRaised() {
        return closeStarted || writeOutcomeUncertain || ownerEpochWriteFenced;
    }

    /** Returns whether every native handle and Worker slot has been released. */
    public synchronized boolean isClosed() {
        return closed.get();
    }

    /**
     * Returns whether this Store must be closed and reopened before any more
     * reads or writes are allowed. This is a local storage-safety signal, not
     * a source acknowledgement or remote ownership result.
     */
    public synchronized boolean isWriteOutcomeUncertain() {
        return writeOutcomeUncertain;
    }

    /** Returns the local mutable metadata projection; it is not remote authority. */
    public synchronized StoreRuntimeMetadata runtimeMetadata() {
        return runtimeMetadata;
    }

    /** Committed local Owner projection for SDK guards; this does not establish lease authority. */
    public long localOpenedOwnerEpoch() {
        return runtimeMetadata.lastOpenedOwnerEpoch();
    }

    /** Returns the local recovery projection; it is not Oxia or catalog authority. */
    public synchronized StoreRecoveryMetadata recoveryMetadata() {
        return recoveryMetadata;
    }

    // Neither the local install intent nor mutable recovery metadata establishes a successor by itself.
    // This identity belongs to one open Store and is never serialized.
    private record MigrationRecovery(
            WorkerAssignmentAuthority.Publication publication,
            TargetMigrationRoot root,
            RecoveryCandidateRef base,
            long ownerEpoch) {}

    /** Re-establishes identity only. The caller retains live Owner, replay, ledger and history obligations. */
    public void bindMigrationRecovery(
            OxiaSyncCheckpointPublicationBackend catalog,
            OxiaSyncWorkerAssignmentBackend assignments,
            WorkerAssignmentAuthority.Publication publication,
            OwnerLease lease,
            RecoveryPin pin,
            LongSupplier clock,
            Runnable protection,
            BoundedReadBudget budget) {
        if (Thread.holdsLock(this)) {
            throw new IllegalStateException("migration recovery authorities must run outside the Store lock");
        }
        final ReadView view;
        final TargetShardInstall exclusion;
        final RecoveryCandidateRef base;
        synchronized (this) {
            if (checkingMigrationRecovery) {
                throw new IllegalStateException("another migration recovery check is active");
            }
            migrationRecovery = null;
            view = captureReadView();
            exclusion = targetInstall;
            base = recoveryMetadata.lineageBase();
            if (exclusion == null || publishedInstall == null || base == null) {
                throw new IllegalStateException("migration recovery requires an actual published Target installation");
            }
            checkingMigrationRecovery = true;
        }
        try {
            protection.run();
            final var receipt = Objects.requireNonNull(publication.migration(), "adopted migration assignment");
            final var plan = receipt.plan();
            requirePublishedInstall(exclusion);
            final var cut = Objects.requireNonNull(
                    TargetMigrationStore.readNativeCut(this, budget), "installed migration root");
            final var root = cut.root();
            receipt.requireRoot(root);
            final long started = clock.getAsLong();
            final var version = catalog.requireMigrationRecovery(
                    publishedInstall, base, pin, assignments, publication, lease, started, cut.frontier());
            final var attempt = TargetMigrationStore.readAttemptNative(this, plan, budget);
            if (attempt == null
                    || !Arrays.equals(
                            attempt.input().encodeFrame(), root.activation().encodeFrame())) {
                throw new IllegalStateException("installed migration lacks its original durable activation request");
            }
            requirePublishedInstall(exclusion);
            if (!version.equals(catalog.requireMigrationRecovery(
                    publishedInstall, base, pin, assignments, publication, lease, clock.getAsLong(), cut.frontier()))) {
                throw new IllegalStateException("migration Catalog or Pin changed during Store recovery");
            }
            protection.run();
            synchronized (this) {
                requireReadView(view);
                final var checked = new MigrationRecovery(publication, root, base, lease.ownerEpoch());
                if (exclusion != targetInstall
                        || !matchesInstallation(checked)
                        || !Arrays.equals(metadata.dbIdentity(), plan.newDbIdentity())
                        || metadata.storeFormatVersion() != plan.newFormat()
                        || !metadata.shardId().equals(plan.scope().shard())
                        || !Arrays.equals(publishedInstall.targetIncarnation(), metadata.storeIncarnation())
                        || !Arrays.equals(publishedInstall.dbIdentity(), metadata.dbIdentity())
                        || !publishedInstall.origin().shard().shardId().equals(shardId)
                        || Arrays.equals(metadata.storeIncarnation(), plan.newStore())) {
                    throw new IllegalStateException("migration installation differs from the current Store/base");
                }
                final long now = clock.getAsLong();
                if (now < started || !lease.validAt(now)) {
                    throw new IllegalStateException("migration recovery lost its local Owner deadline");
                }
                if (!budget.beforeTimedWork()) {
                    throw budget.incomplete();
                }
                migrationRecovery = checked;
            }
        } finally {
            synchronized (this) {
                checkingMigrationRecovery = false;
            }
        }
    }

    private void requirePublishedInstall(TargetShardInstall exclusion) {
        try {
            if (!dbPath.equals(
                            existingActiveDbPath(dbPath.getParent().getParent().getParent()))
                    || !publishedInstall.published()
                    || !Arrays.equals(
                            publishedInstall.canonicalBytes(),
                            exclusion.read(metadata.storeIncarnationUuid()).canonicalBytes())) {
                throw new IllegalStateException("active Target installation changed");
            }
        } catch (IOException failure) {
            throw new IllegalStateException("unable to verify active Target installation", failure);
        }
    }

    private boolean matchesInstallation(MigrationRecovery checked) {
        final var state = recoveryMetadata.installState();
        final var base = checked.base();
        return state != null
                && (state.phase() == RecoveryInstallPhase.INSTALLED || state.phase() == RecoveryInstallPhase.OPEN)
                && base.kind() == com.nereusstream.delay.protocol.RecoveryCandidateKind.LOCAL_STORE
                && base.equals(recoveryMetadata.lineageBase())
                && Arrays.equals(metadata.storeIncarnation(), base.storeIncarnation())
                && Arrays.equals(state.storeIncarnation(), base.storeIncarnation())
                && Arrays.equals(state.checkpointId(), base.checkpointId())
                && Long.compareUnsigned(runtimeMetadata.lastOpenedOwnerEpoch(), checked.ownerEpoch()) <= 0;
    }

    /** Local comparison only. The original Store still has to match the exact signed migration plan. */
    public synchronized void requireMigrationIdentity(TargetMigrationPlan plan) {
        ensureOpen();
        if (migrationRecovery == null) {
            TargetMigrationStore.requireIdentity(metadata, plan);
        } else if (!migrationRecovery.root().plan().equals(plan)) {
            throw new IllegalArgumentException("installed Store belongs to another migration plan");
        }
    }

    public synchronized void requireMigrationIdentity(TargetMigrationRoot root) {
        ensureOpen();
        if (migrationRecovery == null) {
            TargetMigrationStore.requireIdentity(metadata, root.plan());
        } else if (!migrationRecovery.root().equals(root)) {
            throw new IllegalStateException("installed Store changed its adopted migration root");
        }
    }

    /** Consumes only the binding obtained for this particular open Store and original publication. */
    public synchronized void requireMigrationAdoption(
            WorkerAssignmentAuthority.Publication publication, TargetMigrationRoot root) {
        ensureOpen();
        if (migrationRecovery == null) {
            publication.requireMigration(metadata, root);
        } else if (root == null || !migrationRecovery.publication().sameIdentity(publication)) {
            throw new IllegalStateException("installed Store lost its original migration assignment");
        } else {
            requireMigrationIdentity(root);
        }
    }

    /** Returns the last complete compatible control snapshot persisted in this shard DB. */
    public synchronized CompatibleControlSnapshot controlSnapshot() {
        return controlSnapshot;
    }

    /** Persists a shard-bound compatible control snapshot in a synchronous WriteBatch. */
    public synchronized void recordControlSnapshot(final CompatibleControlSnapshot next) {
        ensureOpen();
        Objects.requireNonNull(next, "next");
        if (!shardId.equals(next.shard().shardId())) {
            throw new IllegalArgumentException("control snapshot belongs to another shard");
        }
        write(batch -> batch.putControlSnapshot(next));
    }

    /**
     * Returns whether this DB contains the minimum local facts needed before
     * an external catalog can consider local recovery reuse. The catalog must
     * still prove ancestry/Floor coverage; this method never does so itself.
     */
    public synchronized boolean hasReusableRecoveryProof() {
        return recoveryMetadata.hasReusableProof();
    }

    /**
     * Completes only the exact fully audited Target recovery cut. The caller's held guard must prove current
     * CATCHING_UP Owner/session, accepted Source barrier/continuity and original Catalog/Pin/resource protections.
     * Guard acquisition and full ledger/provider reads occur before entering this Store monitor.
     */
    public synchronized void completeTargetRecovery(
            final ReadView audited,
            final RecoveryCandidateRef expectedBase,
            final TargetStoreBackend.CommitGuard guard) {
        ensureOpen();
        requireReadView(Objects.requireNonNull(audited, "audited"));
        Objects.requireNonNull(expectedBase, "expectedBase");
        Objects.requireNonNull(guard, "guard");
        if (!pendingTargetInstall(metadata, recoveryMetadata)
                || recoveryMetadata.lineageBase() == null
                || !Arrays.equals(
                        expectedBase.canonicalBytes(),
                        recoveryMetadata.lineageBase().canonicalBytes())) {
            throw new IllegalStateException("Target recovery completion lacks its exact pending install/base");
        }
        guard.requireCurrent();
        final var completed = recoveryMetadata.withInstallState(new RecoveryInstallState(
                RecoveryInstallPhase.OPEN, metadata.storeIncarnation(), expectedBase.checkpointId()));
        write(batch -> batch.putRecoveryMetadata(completed));
        guard.requireCurrent();
    }

    /**
     * Publishes the local OPEN projection after an external recovery
     * authority has validated the persisted recovery evidence. This is kept
     * separate from the native open path so a rejected catalog proof cannot
     * be preceded by a misleading OPEN marker.
     */
    private synchronized void publishOpenMarkersAfterRecoveryValidation() {
        ensureOpen();
        final StoreRuntimeMetadata nextRuntimeMetadata = runtimeMetadata.withCleanCloseMarker(false);
        final StoreRecoveryMetadata nextRecoveryMetadata = recoveryMetadata.withInstallState(new RecoveryInstallState(
                RecoveryInstallPhase.OPEN, metadata.storeIncarnation(), recoveryMetadata.checkpointId()));
        write(batch -> {
            batch.putRuntimeMetadata(nextRuntimeMetadata);
            batch.putRecoveryMetadata(nextRecoveryMetadata);
        });
    }

    /**
     * Atomically records the local lineage/base and observed Floor projection
     * for this Store Incarnation. A null Floor clears the local reuse proof.
     */
    public synchronized void recordRecoveryMetadata(
            final RecoveryCandidateRef lineageBase, final RecoveryFloorRef lastObservedFloor) {
        ensureOpen();
        if (lastObservedFloor != null
                && !shardId.equals(lastObservedFloor.appliedSourcePosition().shardId())) {
            throw new IllegalArgumentException("Recovery Floor belongs to another shard");
        }
        if (lineageBase != null
                && lineageBase.kind() == com.nereusstream.delay.protocol.RecoveryCandidateKind.LOCAL_STORE
                && !java.util.Arrays.equals(lineageBase.storeIncarnation(), metadata.storeIncarnation())) {
            throw new IllegalArgumentException("local recovery candidate must identify this Store Incarnation");
        }
        final RecoveryInstallState state = new RecoveryInstallState(
                pendingTargetInstall(metadata, recoveryMetadata)
                        ? RecoveryInstallPhase.INSTALLED
                        : RecoveryInstallPhase.OPEN,
                metadata.storeIncarnation(),
                lineageBase == null ? null : lineageBase.checkpointId());
        final StoreRecoveryMetadata next = new StoreRecoveryMetadata(
                lineageBase,
                lastObservedFloor,
                lastObservedFloor == null ? 0 : lastObservedFloor.catalogGeneration(),
                state);
        write(batch -> batch.putRecoveryMetadata(next));
    }

    /** Returns the exact source position persisted by the authoritative shard WriteBatch. */
    public synchronized SourcePosition appliedShardLogPosition() {
        final ValueEnvelope.Decoded value =
                getValue(ColumnFamily.META, KeyCodec.metaFixed(META_APPLIED_SOURCE_POSITION), 1);
        return value == null ? null : SourcePositionCodec.decode(value.payload());
    }

    /** Returns the persisted source-ordered mutation sequence used by checkpoint barriers. */
    public synchronized long shardMutationSequence() {
        final ValueEnvelope.Decoded value = getValue(ColumnFamily.META, KeyCodec.metaFixed(META_MUTATION_SEQUENCE), 1);
        if (value == null) {
            return 0;
        }
        final byte[] payload = value.payload();
        if (payload.length != Long.BYTES) {
            throw new IllegalStateException("invalid persisted shard mutation sequence");
        }
        return java.nio.ByteBuffer.wrap(payload).getLong();
    }

    /** Persists the latest authenticated ingress fence proof identity. */
    public synchronized void recordLastIngressFenceProofId(final byte[] proofId) {
        ensureOpen();
        persistRuntimeMetadata(new StoreRuntimeMetadata(
                proofId,
                runtimeMetadata.lastCheckpointId(),
                runtimeMetadata.lastOpenedOwnerEpoch(),
                false,
                runtimeMetadata.evidenceCursors()));
    }

    /** Persists the last checkpoint identity represented by this Store. */
    public synchronized void recordLastCheckpointId(final byte[] checkpointId) {
        ensureOpen();
        persistRuntimeMetadata(new StoreRuntimeMetadata(
                runtimeMetadata.lastIngressFenceProofId(),
                checkpointId,
                runtimeMetadata.lastOpenedOwnerEpoch(),
                false,
                runtimeMetadata.evidenceCursors()));
    }

    /** Persists a non-decreasing Owner Epoch observed at Store open. */
    public synchronized void recordOpenedOwnerEpoch(final long ownerEpoch) {
        ensureOpen();
        if (ownerEpoch == 0 || Long.compareUnsigned(ownerEpoch, runtimeMetadata.lastOpenedOwnerEpoch()) < 0) {
            throw new IllegalArgumentException("owner epoch regressed or is zero");
        }
        persistRuntimeMetadata(new StoreRuntimeMetadata(
                runtimeMetadata.lastIngressFenceProofId(),
                runtimeMetadata.lastCheckpointId(),
                ownerEpoch,
                false,
                runtimeMetadata.evidenceCursors()));
    }

    /** Persists the complete, canonically ordered evidence cursor projection. */
    public synchronized void recordEvidenceCursors(final List<EvidenceCursor> cursors) {
        ensureOpen();
        StoreRuntimeMetadata.requireEvidenceCursorScope(cursors, metadata.storeFormatVersion(), shardId);
        persistRuntimeMetadata(new StoreRuntimeMetadata(
                runtimeMetadata.lastIngressFenceProofId(),
                runtimeMetadata.lastCheckpointId(),
                runtimeMetadata.lastOpenedOwnerEpoch(),
                false,
                cursors));
    }

    /** Holds the Store monitor across one multi-iterator/point-read plan; nested plans cannot reset its budget. */
    public synchronized <T> ReadPlan<T> readWithBudget(
            final BoundedReadBudget budget, final java.util.function.Supplier<T> reader) {
        ensureOpen();
        Objects.requireNonNull(budget, "budget");
        Objects.requireNonNull(reader, "reader");
        if (activeReadBudget != null) {
            throw new IllegalStateException("a Store read plan is already active");
        }
        final ReadView view = captureReadView();
        activeReadBudget = budget;
        try {
            final T value = reader.get();
            requireReadView(view);
            return new ReadPlan<>(value, view);
        } catch (ReadIncompleteException incomplete) {
            // A retryable yield must still prove that this read-only plan changed no durable view.
            requireReadView(view);
            throw incomplete;
        } finally {
            activeReadBudget = null;
        }
    }

    synchronized void requireActiveReadBudget(final BoundedReadBudget budget) {
        ensureOpen();
        if (activeReadBudget == null || activeReadBudget != Objects.requireNonNull(budget, "budget")) {
            throw new IllegalStateException("operation requires the active Store read-plan budget");
        }
    }

    public record ReadPlan<T>(T value, ReadView view) {}

    /** Only exact identity and empty open markers may precede bootstrap. No legacy or recovery history. */
    /** Exact same empty-Store proof; this entry grants only offline migration staging, never normal bootstrap. */
    public synchronized void requireMigrationUninitialized(final BoundedReadBudget budget) {
        requireUninitializedTarget(budget);
    }

    synchronized void requireUninitializedTarget(final BoundedReadBudget budget) {
        ensureOpen();
        if (metadata.storeFormatVersion() != 2 || activeReadBudget != budget || budget == null) {
            throw new IllegalStateException("Target bootstrap requires its active bounded Store view");
        }
        final var emptyRecovery = StoreRecoveryMetadata.empty()
                .withInstallState(
                        new RecoveryInstallState(RecoveryInstallPhase.OPEN, metadata.storeIncarnation(), null));
        if (!runtimeMetadata.equals(StoreRuntimeMetadata.empty())
                || !recoveryMetadata.equals(emptyRecovery)
                || controlSnapshot != null
                || closedIngressDeadlineThrough != IngressFenceState.OPEN) {
            throw new IllegalStateException("Target bootstrap encountered prior in-memory Store history");
        }
        if (!budget.beforeRead()) {
            throw budget.incomplete();
        }
        try (var iterator = db.newIterator(defaultColumnFamilyHandle)) {
            iterator.seekToFirst();
            final boolean occupied = iterator.isValid();
            iterator.status();
            if (occupied) {
                throw new IllegalStateException("Target bootstrap encountered data in the default CF");
            }
        } catch (RocksDBException exception) {
            throw new IllegalStateException("cannot inspect Target bootstrap default CF", exception);
        }
        for (var family : ColumnFamily.values()) {
            final var visited = visitResult(family, new byte[0], null, 7, budget, (entry, shared) -> {
                if (family != ColumnFamily.META) {
                    throw new IllegalStateException("Target bootstrap encountered existing business records");
                }
                final byte[] expected;
                if (java.util.Arrays.equals(entry.key(), KeyCodec.metaFixed(META_STORE_FORMAT))) {
                    expected = ValueEnvelope.encode(META_FIXED_VALUE_TYPE, Bytes.u32be(2));
                } else if (java.util.Arrays.equals(entry.key(), KeyCodec.metaFixed(META_SHARD_IDENTITY))) {
                    expected = ValueEnvelope.encode(META_FIXED_VALUE_TYPE, metadata.encode());
                } else if (java.util.Arrays.equals(entry.key(), KeyCodec.metaFixed(META_EVIDENCE_CURSORS))) {
                    expected = ValueEnvelope.encode(META_FIXED_VALUE_TYPE, new byte[0]);
                } else if (java.util.Arrays.equals(entry.key(), KeyCodec.metaFixed(META_OWNER_EPOCH))) {
                    expected = ValueEnvelope.encode(META_FIXED_VALUE_TYPE, Bytes.u64beBits(0));
                } else if (java.util.Arrays.equals(entry.key(), KeyCodec.metaFixed(META_CLEAN_CLOSE_MARKER))) {
                    expected = ValueEnvelope.encode(META_FIXED_VALUE_TYPE, Bytes.u8(0));
                } else if (java.util.Arrays.equals(entry.key(), KeyCodec.metaRecovery(META_RECOVERY_INSTALL_STATE))) {
                    expected = ValueEnvelope.encode(
                            META_RECOVERY_VALUE_TYPE,
                            new RecoveryInstallState(RecoveryInstallPhase.OPEN, metadata.storeIncarnation(), null)
                                    .canonicalBytes());
                } else {
                    throw new IllegalStateException("Target bootstrap encountered prior or unknown META state");
                }
                if (!java.util.Arrays.equals(entry.value(), expected)) {
                    throw new IllegalStateException("Target bootstrap metadata differs from the opened Store");
                }
                return true;
            });
            if (visited.stop() == VisitStop.INCOMPLETE) {
                throw new ReadIncompleteException(visited.reason());
            }
            if (visited.stop() != VisitStop.RANGE_END || visited.visited() != (family == ColumnFamily.META ? 6 : 0)) {
                throw new IllegalStateException("Target bootstrap did not prove the complete empty Store");
            }
        }
        if (!budget.beforeTimedWork()) {
            throw budget.incomplete();
        }
    }

    /** Captures an opaque Store/Owner view before a caller begins a mutation. */
    public synchronized ReadView captureReadView() {
        ensureOpen();
        return new ReadView(this, successfulWriteCalls, db.getLatestSequenceNumber(), runtimeMetadata);
    }

    /** Local comparison for an already protected payload-summary fold, including local Native writes. */
    public synchronized void requirePayloadSummaryReadView(final ReadView view) {
        ensureOpen();
        Objects.requireNonNull(view, "view");
        if (view.store != this) {
            throw new IllegalArgumentException("payload summary view belongs to another Store");
        }
        if (view.successfulWrites != successfulWriteCalls
                || view.sequenceNumber != db.getLatestSequenceNumber()
                || view.runtimeMetadata != runtimeMetadata) {
            throw new com.nereusstream.delay.runtime.TargetPayloadObligationSummaryBootstrap.ViewChanged();
        }
    }

    /** Local comparison for the original opaque maintenance flight, also valid inside its bounded read plan. */
    public synchronized void requireMigrationReadView(
            final ReadView view,
            final com.nereusstream.delay.runtime.TargetMigrationImporter.PreparedCandidate candidate) {
        ensureOpen();
        Objects.requireNonNull(candidate).requireStore(this);
        Objects.requireNonNull(view);
        if (view.store != this) {
            throw new IllegalArgumentException("migration view belongs to another Native Store");
        }
        if (view.successfulWrites != successfulWriteCalls
                || view.sequenceNumber != db.getLatestSequenceNumber()
                || view.runtimeMetadata != runtimeMetadata) {
            throw new com.nereusstream.delay.runtime.TargetMigrationImporter.ViewChanged(null);
        }
    }

    /** Publishes a completed read plan under the same Store monitor used by its commit fence. */
    public synchronized <T> T withReadView(final ReadView view, final java.util.function.Supplier<T> action) {
        requireReadView(Objects.requireNonNull(view, "view"));
        if (activeReadBudget != null) {
            throw new IllegalStateException("cannot publish while a Store read plan is active");
        }
        return Objects.requireNonNull(action, "action").get();
    }

    /** Checkpoint-only delivery retry signal; authority, budget and Store failures still propagate unchanged. */
    public synchronized <T> java.util.Optional<T> withCheckpointReadView(
            final ReadView view, final java.util.function.Supplier<T> action) {
        ensureOpen();
        Objects.requireNonNull(view, "view");
        Objects.requireNonNull(action, "action");
        if (activeReadBudget != null) {
            throw new IllegalStateException("cannot publish while a Store read plan is active");
        }
        if (view.store != this) {
            throw new IllegalArgumentException("checkpoint read view belongs to another Store");
        }
        if (view.successfulWrites != successfulWriteCalls
                || view.sequenceNumber != db.getLatestSequenceNumber()
                || view.runtimeMetadata != runtimeMetadata) {
            return java.util.Optional.empty();
        }
        return java.util.Optional.of(Objects.requireNonNull(action.get(), "checkpoint read result"));
    }

    /** Process-only binding; cannot be reconstructed for another Store incarnation. */
    public static final class ReadView {
        private final ShardStore store;
        private final long successfulWrites;
        private final long sequenceNumber;
        private final StoreRuntimeMetadata runtimeMetadata;

        private ReadView(
                final ShardStore store,
                final long successfulWrites,
                final long sequenceNumber,
                final StoreRuntimeMetadata runtimeMetadata) {
            this.store = store;
            this.successfulWrites = successfulWrites;
            this.sequenceNumber = sequenceNumber;
            this.runtimeMetadata = runtimeMetadata;
        }
    }

    private void requireReadView(final ReadView view) {
        ensureOpen();
        if (view.store != this
                || view.successfulWrites != successfulWriteCalls
                || view.sequenceNumber != db.getLatestSequenceNumber()
                || view.runtimeMetadata != runtimeMetadata) {
            throw new IllegalStateException("Store read plan view changed before commit");
        }
    }

    public synchronized byte[] get(final ColumnFamily family, final byte[] key) {
        ensureOpen();
        final BoundedReadBudget budget = activeReadBudget;
        if (budget != null && !budget.beforeRead()) {
            throw budget.incomplete();
        }
        try {
            final byte[] value;
            if (budget != null && budget.maxBytes() < Long.MAX_VALUE) {
                final int valueLength = db.get(handles.get(family), key, boundedReadValueProbe);
                if (valueLength < -1) {
                    throw new IllegalStateException("RocksDB point read returned an invalid value length");
                }
                if (valueLength == -1) {
                    if (!budget.tryCharge(key.length, 0)) {
                        throw budget.incomplete();
                    }
                    return null;
                }
                if (family == ColumnFamily.TIMELINE && key.length >= 2 && key[0] == 3 && key[1] == 1) {
                    readyEntriesRead++;
                }
                if (!budget.tryCharge(key.length, valueLength)) {
                    throw budget.incomplete();
                }
                if (!budget.beforeTimedWork()) {
                    throw budget.incomplete();
                }
                value = db.get(handles.get(family), key);
                if (value == null || value.length != valueLength) {
                    throw new IllegalStateException("RocksDB point read changed between bounded size and value reads");
                }
            } else {
                value = db.get(handles.get(family), key);
                if (value != null && family == ColumnFamily.TIMELINE && key.length >= 2 && key[0] == 3 && key[1] == 1) {
                    readyEntriesRead++;
                }
                if (budget != null && !budget.tryCharge(key.length, value == null ? 0 : value.length)) {
                    throw budget.incomplete();
                }
            }
            return value;
        } catch (RocksDBException exception) {
            throw new IllegalStateException("RocksDB read failed", exception);
        }
    }

    public ValueEnvelope.Decoded getValue(final ColumnFamily family, final byte[] key, final int valueType) {
        final byte[] value = get(family, key);
        return value == null ? null : ValueEnvelope.decode(value, valueType);
    }

    /** Returns a bounded snapshot of one column family in RocksDB key order. */
    public synchronized List<KeyValue> scan(
            final ColumnFamily family, final byte[] lowerInclusive, final byte[] upperExclusive, final int limit) {
        return scan(
                family,
                lowerInclusive,
                upperExclusive,
                limit,
                activeReadBudget == null
                        ? new BoundedReadBudget(Long.MAX_VALUE, Long.MAX_VALUE, () -> 0)
                        : activeReadBudget);
    }

    /**
     * Returns a snapshot bounded by record count, actual key/value bytes and
     * monotonic elapsed time.
     *
     * <p>The elapsed check happens before each iterator entry is read. A
     * single entry larger than the byte envelope fails closed because no
     * caller could process it within the certified turn; a later entry that
     * would exceed the remaining envelope is left for the next scan.</p>
     */
    public synchronized List<KeyValue> scan(
            final ColumnFamily family,
            final byte[] lowerInclusive,
            final byte[] upperExclusive,
            final int maxRecords,
            final long maxBytes,
            final long maxElapsedNanos,
            final LongSupplier monotonicClockNanos) {
        return scan(
                family,
                lowerInclusive,
                upperExclusive,
                maxRecords,
                new BoundedReadBudget(maxBytes, maxElapsedNanos, monotonicClockNanos));
    }

    /** Returns a record-bounded snapshot while charging a caller-shared read budget. */
    public synchronized List<KeyValue> scan(
            final ColumnFamily family,
            final byte[] lowerInclusive,
            final byte[] upperExclusive,
            final int maxRecords,
            final BoundedReadBudget budget) {
        final List<KeyValue> result = new ArrayList<>();
        visit(family, lowerInclusive, upperExclusive, maxRecords, budget, (entry, ignored) -> {
            result.add(entry);
            return true;
        });
        return List.copyOf(result);
    }

    /** Visits bounded entries in key order, allowing one shared budget across dependent reads. */
    public synchronized int visit(
            final ColumnFamily family,
            final byte[] lowerInclusive,
            final byte[] upperExclusive,
            final int maxRecords,
            final BoundedReadBudget budget,
            final BoundedEntryVisitor visitor) {
        final VisitResult result = visitResult(family, lowerInclusive, upperExclusive, maxRecords, budget, visitor);
        if (activeReadBudget != null && result.stop() == VisitStop.INCOMPLETE) {
            throw budget.incomplete();
        }
        return result.visited();
    }

    public enum VisitStop {
        RANGE_END,
        RECORD_LIMIT,
        VISITOR_STOPPED,
        INCOMPLETE
    }

    public record VisitResult(int visited, VisitStop stop, BoundedReadBudget.Exhaustion reason) {
        public VisitResult {
            Objects.requireNonNull(stop, "stop");
            if (visited < 0 || (stop == VisitStop.INCOMPLETE) != (reason != null)) {
                throw new IllegalArgumentException("invalid bounded visit result");
            }
        }
    }

    /** Explicit stop reason: an empty or partial result alone never proves range exhaustion. */
    public synchronized VisitResult visitResult(
            final ColumnFamily family,
            final byte[] lowerInclusive,
            final byte[] upperExclusive,
            final int maxRecords,
            final BoundedReadBudget budget,
            final BoundedEntryVisitor visitor) {
        ensureOpen();
        Objects.requireNonNull(family, "family");
        final BoundedReadBudget readBudget = Objects.requireNonNull(budget, "budget");
        final BoundedEntryVisitor entryVisitor = Objects.requireNonNull(visitor, "visitor");
        if (maxRecords <= 0) {
            throw new IllegalArgumentException("scan record bound must be positive");
        }
        if (activeReadBudget != null && activeReadBudget != budget) {
            throw new IllegalStateException("dependent read must share the active Store plan budget");
        }
        if (!readBudget.beforeRead()) {
            return new VisitResult(0, VisitStop.INCOMPLETE, readBudget.exhaustion());
        }
        int visited = 0;
        VisitStop stop = VisitStop.RANGE_END;
        try (org.rocksdb.Slice upperBound = upperExclusive == null ? null : new org.rocksdb.Slice(upperExclusive);
                org.rocksdb.ReadOptions options = new org.rocksdb.ReadOptions()) {
            if (upperBound != null) {
                options.setIterateUpperBound(upperBound);
            }
            try (RocksIterator iterator = db.newIterator(handles.get(family), options)) {
                if (lowerInclusive == null) {
                    iterator.seekToFirst();
                } else {
                    iterator.seek(lowerInclusive);
                }
                while (iterator.isValid()) {
                    if (visited == maxRecords) {
                        stop = VisitStop.RECORD_LIMIT;
                        break;
                    }
                    if (!readBudget.beforeRead()) {
                        stop = VisitStop.INCOMPLETE;
                        break;
                    }
                    final byte[] value;
                    final byte[] key;
                    if (readBudget.maxBytes() < Long.MAX_VALUE) {
                        final int keyLength = iterator.key(boundedReadKeyProbe);
                        if (keyLength < 0) {
                            throw new IllegalStateException("RocksDB iterator returned an invalid key length");
                        }
                        final int valueLength = iterator.value(boundedReadValueProbe);
                        if (valueLength < 0) {
                            throw new IllegalStateException("RocksDB iterator returned an invalid value length");
                        }
                        if (family == ColumnFamily.TIMELINE
                                && keyLength >= 2
                                && boundedReadKeyProbe[0] == 3
                                && boundedReadKeyProbe[1] == 1) {
                            readyEntriesRead++;
                        }
                        if (!readBudget.tryCharge(keyLength, valueLength)) {
                            stop = VisitStop.INCOMPLETE;
                            break;
                        }
                        if (!readBudget.beforeTimedWork()) {
                            stop = VisitStop.INCOMPLETE;
                            break;
                        }
                        key = iterator.key();
                        if (key.length != keyLength) {
                            throw new IllegalStateException(
                                    "RocksDB iterator key changed between bounded size and key reads");
                        }
                        if (upperExclusive != null && compareUnsigned(key, upperExclusive) >= 0) {
                            break;
                        }
                        value = iterator.value();
                        if (value.length != valueLength) {
                            throw new IllegalStateException(
                                    "RocksDB iterator value changed between bounded size and value reads");
                        }
                    } else {
                        key = iterator.key();
                        if (upperExclusive != null && compareUnsigned(key, upperExclusive) >= 0) {
                            break;
                        }
                        value = iterator.value();
                        if (family == ColumnFamily.TIMELINE && key.length >= 2 && key[0] == 3 && key[1] == 1) {
                            readyEntriesRead++;
                        }
                        if (!readBudget.tryCharge(key.length, value.length)) {
                            stop = VisitStop.INCOMPLETE;
                            break;
                        }
                    }
                    visited++;
                    final boolean continueVisit;
                    try {
                        continueVisit = entryVisitor.visit(new KeyValue(key, value), readBudget);
                    } catch (ReadIncompleteException incomplete) {
                        if (readBudget.exhaustion() != incomplete.reason()) {
                            throw incomplete;
                        }
                        // Preserve iterator.status() below even when a dependent
                        // point read yields. Native I/O failure outranks a budget yield.
                        stop = VisitStop.INCOMPLETE;
                        break;
                    }
                    if (!continueVisit) {
                        stop = VisitStop.VISITOR_STOPPED;
                        break;
                    }
                    if (visited == maxRecords) {
                        stop = VisitStop.RECORD_LIMIT;
                        break;
                    }
                    if (!readBudget.beforeRead()) {
                        stop = VisitStop.INCOMPLETE;
                        break;
                    }
                    iterator.next();
                }
                iterator.status();
            }
        } catch (RocksDBException exception) {
            throw new IllegalStateException("RocksDB scan failed", exception);
        }
        return new VisitResult(visited, stop, stop == VisitStop.INCOMPLETE ? readBudget.exhaustion() : null);
    }

    public synchronized void write(final BatchOperation operation) {
        write(operation, RocksDB::write);
    }

    /** Package-local native boundary used to inject an ambiguous write response in Store tests. */
    synchronized void write(final BatchOperation operation, final NativeWriteOperation nativeWrite) {
        ensureOpen();
        if (inspectionOnly) {
            throw new IllegalStateException("private inspection cannot write a Store");
        }
        if (activeReadBudget != null) {
            throw new IllegalStateException("a read plan cannot commit a WriteBatch");
        }
        Objects.requireNonNull(operation, "operation");
        Objects.requireNonNull(nativeWrite, "nativeWrite");
        boolean nativeWriteAttempted = false;
        boolean ownerEpochChanged = false;
        try (WriteBatch batch = new WriteBatch();
                WriteOptions writeOptions = new WriteOptions().setSync(true)) {
            final Batch pending =
                    new Batch(this, batch, handles, closedIngressDeadlineThrough, runtimeMetadata, controlSnapshot);
            operation.apply(pending);
            ownerEpochChanged = pending.runtimeMetadata != null
                    && pending.runtimeMetadata.lastOpenedOwnerEpoch() != runtimeMetadata.lastOpenedOwnerEpoch();
            if (ownerEpochChanged) {
                ownerEpochWriteFenced = true;
            }
            nativeWriteAttempted = true;
            nativeWriteCalls++;
            try {
                nativeWrite.write(db, writeOptions, batch);
                successfulWriteCalls++;
            } catch (RocksDBException exception) {
                // RocksDB reports a native failure after the call boundary;
                // the caller cannot safely infer that no bytes reached the
                // WAL. Require a fresh reopen before another source record.
                writeOutcomeUncertain = true;
                throw new RocksDbWriteFailure("RocksDB write failed", exception);
            } catch (RuntimeException | Error exception) {
                // A JNI/runtime/fatal failure from the native write has the
                // same unknown commit boundary as RocksDBException. Fence
                // the Store before propagating the original unchecked
                // failure; only a fresh incarnation may inspect the result.
                writeOutcomeUncertain = true;
                throw exception;
            }
            if (pending.runtimeMetadata != null) {
                runtimeMetadata = pending.runtimeMetadata;
            }
            if (pending.recoveryMetadata != null) {
                recoveryMetadata = pending.recoveryMetadata;
            }
            if (migrationRecovery != null
                    && (pending.changedMigrationIdentity
                            || (ownerEpochChanged || pending.recoveryMetadata != null)
                                    && !matchesInstallation(migrationRecovery))) {
                migrationRecovery = null;
            }
            if (pending.controlSnapshot != null) {
                controlSnapshot = pending.controlSnapshot;
            }
            try {
                closedIngressDeadlineThrough = readIngressFenceState(db, handles.get(ColumnFamily.META))
                        .closedThroughEpochMs();
            } catch (RocksDBException | RuntimeException | Error exception) {
                // The WriteBatch has already returned successfully. A
                // native/read/decoding failure here leaves commit status and
                // the in-memory fence projection unprovable, so continuing
                // would allow a later source record to be applied against a
                // stale projection.
                writeOutcomeUncertain = true;
                throw new RocksDbWriteFailure("cannot verify ingress fence state after write", exception);
            }
        } catch (RocksDBException exception) {
            // This branch is only reachable when the caller's BatchOperation
            // failed before db.write was issued. No native commit is
            // possible in that case, so do not poison an otherwise usable
            // Store merely because validation code surfaced RocksDBException.
            if (nativeWriteAttempted) {
                writeOutcomeUncertain = true;
            }
            throw new RocksDbWriteFailure("RocksDB write failed", exception);
        } catch (RuntimeException | Error exception) {
            // A fatal/runtime failure while closing the native batch/options
            // can occur after db.write returned. Preserve the same unknown
            // commit boundary instead of leaving a live Store usable.
            if (nativeWriteAttempted) {
                writeOutcomeUncertain = true;
            }
            throw exception;
        }
        if (ownerEpochChanged) {
            ownerEpochWriteFenced = false;
        }
    }

    /** Flushes all column families and synchronizes the WAL before a drain/close boundary. */
    public synchronized void flushAndSync() {
        flushAndSync(this::flushAndSyncNative);
    }

    /** Applies the same durability fencing to a supplied native flush action. */
    synchronized void flushAndSync(final FlushSyncOperation operation) {
        ensureOpen();
        performFlushAndSync(operation);
    }

    /** Physical durability only, after the unclean-close barrier; it cannot reopen Store writes or mark clean close. */
    public synchronized void flushForUncleanClose() {
        if (closed.get() || !closeStarted || !cleanCloseAttempted || writeOutcomeUncertain) {
            throw new IllegalStateException("Store lacks a certain unclean-close flush boundary");
        }
        performFlushAndSync(this::flushAndSyncNative);
    }

    private void performFlushAndSync(final FlushSyncOperation operation) {
        Objects.requireNonNull(operation, "operation");
        try {
            operation.run();
        } catch (RocksDBException exception) {
            // Flush/sync is the drain durability boundary. A native failure
            // does not prove whether the pending memtable/WAL bytes reached
            // durable storage, so the current Store incarnation must not be
            // reused for another source or ownership decision.
            writeOutcomeUncertain = true;
            throw new IllegalStateException("RocksDB flush/sync failed", exception);
        } catch (RuntimeException | Error exception) {
            // JNI/runtime/fatal failures have the same unknown durability
            // boundary, including failures while closing FlushOptions after a
            // native flush or WAL sync call.
            writeOutcomeUncertain = true;
            throw exception;
        }
    }

    private void flushAndSyncNative() throws RocksDBException {
        try (FlushOptions flushOptions = new FlushOptions().setWaitForFlush(true)) {
            db.flush(flushOptions);
            db.syncWal();
        }
    }

    @FunctionalInterface
    interface FlushSyncOperation {
        void run() throws RocksDBException;
    }

    synchronized Path createCheckpoint(final Path checkpointPath) {
        // The checkpoint identity is part of the physical image, not an
        // optional label. Keep this convenience overload useful for embedded
        // callers, but still allocate the identity before any checkpoint I/O.
        return createCheckpoint(checkpointPath, randomCheckpointId());
    }

    /** Immutable offline candidate; does not write a normal checkpoint marker or publish READY/Catalog state. */
    public synchronized Path createMigrationPreparedCheckpoint(
            final Path checkpointPath,
            final ReadView cut,
            final com.nereusstream.delay.protocol.TargetMigrationPlan plan,
            final CheckpointManifestLimits physicalLimits,
            final TargetCheckpointRootVerifier.QuotaAuditLimits quotaLimits,
            final TargetCheckpointRootVerifier.LedgerAuditLimits ledgerLimits,
            final Runnable localProtection) {
        ensureOpen();
        requireReadView(cut);
        Objects.requireNonNull(localProtection).run();
        com.nereusstream.delay.runtime.TargetMigrationStore.requirePrepared(this, plan);
        if (Files.exists(checkpointPath, LinkOption.NOFOLLOW_LINKS) || Files.isSymbolicLink(checkpointPath)) {
            throw new IllegalArgumentException("migration candidate target already exists");
        }
        boolean acquired = false;
        try {
            resources.acquireCheckpointCreateSlot();
            acquired = true;
            final Path parent = checkpointPath.toAbsolutePath().getParent();
            if (parent == null) {
                throw new IOException("migration candidate has no parent");
            }
            ensureRealDirectoryPath(parent);
            localProtection.run();
            try (Checkpoint checkpoint = Checkpoint.create(db)) {
                checkpoint.createCheckpoint(checkpointPath.toString());
            }
            TargetCheckpointRootVerifier.auditMigrationPreparedImage(
                    checkpointPath, plan, physicalLimits, quotaLimits, ledgerLimits);
            localProtection.run();
            requireReadView(cut);
            forceDirectory(checkpointPath);
            forceDirectory(parent);
            return checkpointPath;
        } catch (IOException | RocksDBException failure) {
            throw new IllegalStateException("cannot create bounded migration-prepared image", failure);
        } finally {
            if (acquired) {
                resources.releaseCheckpointCreateSlot();
            }
        }
    }

    /**
     * Creates a physical checkpoint whose local runtime metadata carries the
     * exact 16-byte checkpoint identity inside the copied DB image.
     *
     * <p>A {@code null} identity is a compatibility convenience only: this
     * method allocates a fresh non-zero identity before the checkpoint slot or
     * RocksDB snapshot is touched. Callers that need response-loss retries
     * must pass the same explicit identity to every retry.</p>
     *
     * <p>The identity is written before RocksDB snapshots the files, so a
     * restored image can prove which checkpoint it represents. If physical
     * creation fails, the previous local projection is synchronously restored;
     * a failed attempt must not leave a live DB claiming a checkpoint that was
     * never produced.</p>
     */
    synchronized Path createCheckpoint(final Path checkpointPath, final byte[] checkpointId) {
        return createCheckpointImage(checkpointPath, checkpointId, 1, ignored -> {});
    }

    /**
     * Creates a local format-2 image candidate under finite recovery audit limits. The expected
     * lineage and live Store cut are matched to the copied image before placement. It is not a
     * published checkpoint: Owner/WorkClass admission, authenticated control state, manifest,
     * Catalog and install authority remain separate obligations for the caller's future executor.
     */
    synchronized Path createTargetCheckpointCandidate(
            final Path checkpointPath,
            final byte[] checkpointId,
            final byte[] expectedLineage,
            final CheckpointManifestLimits physicalLimits,
            final TargetCheckpointRootVerifier.QuotaAuditLimits quotaLimits,
            final TargetCheckpointRootVerifier.LedgerAuditLimits ledgerLimits) {
        requireTargetCandidateInputs(checkpointId, expectedLineage, physicalLimits, quotaLimits, ledgerLimits);
        return createCheckpointImage(
                checkpointPath,
                checkpointId,
                2,
                candidate -> TargetCheckpointRootVerifier.auditLocalCandidate(
                        candidate, this, expectedLineage, checkpointId, physicalLimits, quotaLimits, ledgerLimits));
    }

    /** Reuses only an already complete candidate bound to this unchanged Store cut; performs no writes. */
    synchronized Path reuseTargetCheckpointCandidate(
            final Path checkpointPath,
            final byte[] checkpointId,
            final byte[] expectedLineage,
            final CheckpointManifestLimits physicalLimits,
            final TargetCheckpointRootVerifier.QuotaAuditLimits quotaLimits,
            final TargetCheckpointRootVerifier.LedgerAuditLimits ledgerLimits) {
        requireTargetCandidateInputs(checkpointId, expectedLineage, physicalLimits, quotaLimits, ledgerLimits);
        final byte[] currentId = runtimeMetadata.lastCheckpointId();
        if (currentId == null || !Bytes.constantTimeEquals(currentId, checkpointId)) {
            throw new IllegalStateException("Target candidate checkpoint identity differs from live Store");
        }
        TargetCheckpointRootVerifier.auditLocalCandidate(
                checkpointPath, this, expectedLineage, checkpointId, physicalLimits, quotaLimits, ledgerLimits);
        return checkpointPath;
    }

    public synchronized Path createTargetSemanticCheckpointCandidate(
            final Path checkpointPath,
            final byte[] checkpointId,
            final byte[] expectedLineage,
            final CheckpointManifestLimits physicalLimits,
            final TargetCheckpointRootVerifier.QuotaAuditLimits quotaLimits,
            final TargetCheckpointRootVerifier.LedgerAuditLimits ledgerLimits,
            final TargetCheckpointSemanticSnapshot snapshot,
            final TargetCheckpointSemanticSnapshot.Limits semanticLimits) {
        requireTargetCandidateInputs(checkpointId, expectedLineage, physicalLimits, quotaLimits, ledgerLimits);
        snapshot.requireCut(metadata, appliedShardLogPosition(), shardMutationSequence(), expectedLineage);
        return createCheckpointImage(checkpointPath, checkpointId, 2, candidate -> {
            TargetCheckpointSemanticSnapshotFile.writeNew(candidate, snapshot, semanticLimits);
            TargetCheckpointRootVerifier.auditLocalCandidate(
                    candidate,
                    this,
                    expectedLineage,
                    checkpointId,
                    physicalLimits,
                    quotaLimits,
                    ledgerLimits,
                    snapshot,
                    semanticLimits);
        });
    }

    synchronized Path reuseTargetSemanticCheckpointCandidate(
            final Path checkpointPath,
            final byte[] checkpointId,
            final byte[] expectedLineage,
            final CheckpointManifestLimits physicalLimits,
            final TargetCheckpointRootVerifier.QuotaAuditLimits quotaLimits,
            final TargetCheckpointRootVerifier.LedgerAuditLimits ledgerLimits,
            final TargetCheckpointSemanticSnapshot snapshot,
            final TargetCheckpointSemanticSnapshot.Limits semanticLimits) {
        requireTargetCandidateInputs(checkpointId, expectedLineage, physicalLimits, quotaLimits, ledgerLimits);
        snapshot.requireCut(metadata, appliedShardLogPosition(), shardMutationSequence(), expectedLineage);
        if (runtimeMetadata.lastCheckpointId() == null
                || !Bytes.constantTimeEquals(runtimeMetadata.lastCheckpointId(), checkpointId)) {
            throw new IllegalStateException("Target semantic candidate checkpoint identity differs from live Store");
        }
        final var stored = TargetCheckpointSemanticSnapshotFile.requireExact(checkpointPath, snapshot, semanticLimits);
        TargetCheckpointRootVerifier.auditLocalCandidate(
                checkpointPath,
                this,
                expectedLineage,
                checkpointId,
                physicalLimits,
                quotaLimits,
                ledgerLimits,
                stored,
                semanticLimits);
        return checkpointPath;
    }

    private void requireTargetCandidateInputs(
            final byte[] checkpointId,
            final byte[] expectedLineage,
            final CheckpointManifestLimits physicalLimits,
            final TargetCheckpointRootVerifier.QuotaAuditLimits quotaLimits,
            final TargetCheckpointRootVerifier.LedgerAuditLimits ledgerLimits) {
        Bytes.requireLength(checkpointId, 16, "checkpointId");
        Bytes.requireLength(expectedLineage, 16, "expectedLineage");
        Objects.requireNonNull(quotaLimits, "quotaLimits");
        Objects.requireNonNull(ledgerLimits, "ledgerLimits");
        TargetCheckpointRootVerifier.requireFinitePhysicalLimits(physicalLimits);
        ensureOpen();
        if (metadata.storeFormatVersion() != 2
                || runtimeMetadata.lastOpenedOwnerEpoch() == 0
                || appliedShardLogPosition() == null
                || shardMutationSequence() == 0) {
            throw new IllegalStateException("Target candidate requires an opened Owner and applied source cut");
        }
    }

    private Path createCheckpointImage(
            final Path checkpointPath,
            final byte[] checkpointId,
            final int requiredFormat,
            final java.util.function.Consumer<Path> validateCandidate) {
        Objects.requireNonNull(checkpointPath, "checkpointPath");
        final byte[] effectiveCheckpointId = checkpointId == null ? randomCheckpointId() : Bytes.copy(checkpointId);
        Bytes.requireLength(effectiveCheckpointId, 16, "checkpointId");
        boolean nonZero = false;
        for (byte value : effectiveCheckpointId) {
            nonZero |= value != 0;
        }
        if (!nonZero) {
            throw new IllegalArgumentException("checkpointId must not be all zero");
        }
        ensureOpen();
        if (metadata.storeFormatVersion() != requiredFormat) {
            throw new IllegalStateException("physical checkpoint candidate requires its exact Store format");
        }
        final StoreRuntimeMetadata previousMetadata = runtimeMetadata;
        boolean slotAcquired = false;
        boolean checkpointProjectionMutationAttempted = false;
        Path temporary = null;
        Path installedTarget = null;
        Throwable primaryFailure = null;
        try {
            resources.acquireCheckpointCreateSlot();
            slotAcquired = true;
            // Capacity admission must be established before mutating the
            // live Store projection. If the worker create budget is already
            // exhausted, the attempt must leave no checkpoint identity that
            // needs a compensating WriteBatch (and therefore no second
            // failure-prone write on the rejection path).
            checkpointProjectionMutationAttempted = true;
            recordLastCheckpointId(effectiveCheckpointId);
            if (Files.exists(checkpointPath, java.nio.file.LinkOption.NOFOLLOW_LINKS)
                    || Files.isSymbolicLink(checkpointPath)) {
                throw new IOException("checkpoint target already exists: " + checkpointPath);
            }
            final Path absoluteTarget = checkpointPath.toAbsolutePath();
            final Path parent = absoluteTarget.getParent();
            if (parent == null) {
                throw new IOException("checkpoint target has no parent: " + checkpointPath);
            }
            ensureRealDirectoryPath(parent);
            final Path stagingRoot = parent.resolve("checkpoint-tmp");
            ensureRealDirectoryPath(stagingRoot);
            temporary = stagingRoot.resolve(UUID.randomUUID().toString());
            try (Checkpoint checkpoint = Checkpoint.create(db)) {
                checkpoint.createCheckpoint(temporary.toString());
            }
            validateCandidate.accept(temporary);
            forceDirectory(temporary);
            try {
                Files.move(temporary, absoluteTarget, StandardCopyOption.ATOMIC_MOVE);
            } catch (java.nio.file.FileAlreadyExistsException exception) {
                throw new IOException("checkpoint target appeared during creation: " + absoluteTarget, exception);
            }
            installedTarget = absoluteTarget;
            temporary = null;
            forceDirectory(parent);
            return checkpointPath;
        } catch (RocksDBException | IOException | RuntimeException | Error exception) {
            if (installedTarget != null) {
                try {
                    deleteTree(installedTarget);
                } catch (IOException | RuntimeException | Error cleanupException) {
                    exception.addSuppressed(cleanupException);
                }
            }
            if (checkpointProjectionMutationAttempted) {
                try {
                    persistRuntimeMetadata(previousMetadata);
                } catch (RuntimeException | Error rollbackFailure) {
                    // The checkpoint image failed after its identity was
                    // written, and the compensating metadata batch is not
                    // provable. Continuing with this live Store could make
                    // the in-memory checkpoint projection disagree with the
                    // durable image, so require a fresh incarnation just as
                    // for any other committed-but-unverifiable WriteBatch.
                    writeOutcomeUncertain = true;
                    exception.addSuppressed(rollbackFailure);
                }
            }
            primaryFailure = exception instanceof Error
                    ? exception
                    : new IllegalStateException("cannot create RocksDB checkpoint", exception);
            return throwUnchecked(primaryFailure);
        } finally {
            if (temporary != null) {
                try {
                    deleteTree(temporary);
                } catch (IOException | RuntimeException | Error cleanupException) {
                    if (primaryFailure != null && cleanupException != primaryFailure) {
                        primaryFailure.addSuppressed(cleanupException);
                    } else if (primaryFailure == null) {
                        throwUnchecked(cleanupException);
                    }
                }
            }
            if (slotAcquired) {
                try {
                    resources.releaseCheckpointCreateSlot();
                } catch (RuntimeException | Error cleanupException) {
                    if (primaryFailure != null && cleanupException != primaryFailure) {
                        primaryFailure.addSuppressed(cleanupException);
                    } else if (primaryFailure == null) {
                        throwUnchecked(cleanupException);
                    }
                }
            }
        }
    }

    /** Allocates the cryptographic-random 16-byte identity required by the current design. */
    private static byte[] randomCheckpointId() {
        final UUID uuid = UUID.randomUUID();
        final byte[] id = uuidBytes(uuid);
        // UUID.randomUUID() is overwhelmingly non-zero, but keeping the
        // invariant explicit avoids ever emitting the reserved all-zero ID.
        boolean nonZero = false;
        for (byte value : id) {
            nonZero |= value != 0;
        }
        return nonZero ? id : randomCheckpointId();
    }

    private static void forceDirectory(final Path directory) throws IOException {
        if (Files.isSymbolicLink(directory) || !Files.isDirectory(directory, java.nio.file.LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("directory must be a real directory: " + directory);
        }
        try (FileChannel channel = FileChannel.open(directory, StandardOpenOption.READ)) {
            channel.force(true);
        }
    }

    public synchronized long latestSequenceNumber() {
        ensureOpen();
        return db.getLatestSequenceNumber();
    }

    @Override
    public synchronized void close() {
        if (closed.get()) {
            return;
        }
        migrationRecovery = null;
        Throwable closeFailure = null;
        if (!cleanCloseAttempted) {
            cleanCloseAttempted = true;
            if (!writeOutcomeUncertain) {
                try {
                    // Keep the store open while the clean-close marker is
                    // written so the lifecycle guard on write() does not
                    // reject its own close protocol. The marker is attempted
                    // at most once: if it fails, the native DB may still be
                    // torn down safely and the next open will conservatively
                    // treat the store as unclean.
                    writeCleanCloseProjection();
                } catch (RuntimeException | Error exception) {
                    closeFailure = appendCloseFailure(closeFailure, exception);
                }
            }
        }
        // The marker write above is the final allowed Store operation. Once
        // it has been attempted, fence all public operations even if native
        // teardown below needs a later retry.
        closeStarted = true;
        // Every native close and every worker-slot release is attempted even
        // when an earlier JNI close reports a runtime failure. Losing the
        // release in that path would permanently consume maxOpenShardDbs or
        // maxOwnedShards and make a healthy worker reject future ownership.
        if (!defaultColumnFamilyClosed) {
            try {
                defaultColumnFamilyHandle.close();
                defaultColumnFamilyClosed = true;
            } catch (RuntimeException | Error failure) {
                closeFailure = appendCloseFailure(closeFailure, failure);
            }
        }
        for (ColumnFamily family : ColumnFamily.values()) {
            if (closedColumnFamilyHandles.contains(family)) {
                continue;
            }
            try {
                handles.get(family).close();
                closedColumnFamilyHandles.add(family);
            } catch (RuntimeException | Error failure) {
                closeFailure = appendCloseFailure(closeFailure, failure);
            }
        }
        if (!dbClosed) {
            try {
                db.close();
                dbClosed = true;
            } catch (RuntimeException | Error failure) {
                closeFailure = appendCloseFailure(closeFailure, failure);
            }
        }
        for (int index = 0; index < columnFamilyOptions.size(); index++) {
            if (closedColumnFamilyOptions[index]) {
                continue;
            }
            try {
                columnFamilyOptions.get(index).close();
                closedColumnFamilyOptions[index] = true;
            } catch (RuntimeException | Error failure) {
                closeFailure = appendCloseFailure(closeFailure, failure);
            }
        }
        if (!dbOptionsClosed) {
            try {
                dbOptions.close();
                dbOptionsClosed = true;
            } catch (RuntimeException | Error failure) {
                closeFailure = appendCloseFailure(closeFailure, failure);
            }
        }
        // A DB slot represents a live native DB, so do not release it while
        // any handle/options teardown is still unfinished. Otherwise a
        // shared-resource close could pass its in-flight check and destroy
        // the cache/rate limiter while this Store still owns a native handle.
        if (nativeTeardownComplete()) {
            if (registersPhysicalUsage) {
                try {
                    resources.unregisterPhysicalUsage(shardId, physicalUsageSource);
                } catch (RuntimeException | Error failure) {
                    closeFailure = appendCloseFailure(closeFailure, failure);
                }
            }
            if (!dbSlotReleased) {
                try {
                    resources.releaseDbSlot();
                    dbSlotReleased = true;
                } catch (RuntimeException | Error failure) {
                    closeFailure = appendCloseFailure(closeFailure, failure);
                }
            }
            if (ownsShardSlot && !ownedShardSlotReleased) {
                try {
                    resources.releaseOwnedShardSlot(shardId);
                    ownedShardSlotReleased = true;
                } catch (RuntimeException | Error failure) {
                    closeFailure = appendCloseFailure(closeFailure, failure);
                }
            }
            if (targetInstall != null) {
                try {
                    targetInstall.close();
                    targetInstall = null;
                } catch (IOException failure) {
                    closeFailure = appendCloseFailure(
                            closeFailure,
                            new IllegalStateException("cannot release original Target install exclusion", failure));
                }
            }
        }
        if (closeFailure == null
                && defaultColumnFamilyClosed
                && dbClosed
                && dbOptionsClosed
                && dbSlotReleased
                && (!ownsShardSlot || ownedShardSlotReleased)
                && targetInstall == null
                && closedColumnFamilyHandles.size() == ColumnFamily.values().length
                && allOptionsClosed()) {
            closed.set(true);
        }
        if (closeFailure != null) {
            throwUnchecked(closeFailure);
        }
    }

    /**
     * Starts unclean teardown without closing JNI resources. The Store monitor is the read/write commit barrier;
     * native SDK I/O may still be pending outside it. No clean marker or successful checkpoint is manufactured.
     */
    public synchronized void fenceForUncleanClose() {
        if (closed.get()) {
            return;
        }
        cleanCloseAttempted = true;
        closeStarted = true;
    }

    /** Actual commit-barrier receipt; it permits only inspection/teardown of this original frozen Store. */
    public synchronized FrozenSourceCut freezeTargetSourceCut(SourcePosition expected, long expectedSequence) {
        ensureOpen();
        final SourcePosition actual = appliedShardLogPosition();
        if (metadata.storeFormatVersion() != 2
                || actual == null
                || expected == null
                || !Arrays.equals(actual.canonicalBytes(), expected.canonicalBytes())
                || db.getLatestSequenceNumber() != expectedSequence) {
            throw new IllegalStateException("Source cut changed before its original Store commit barrier");
        }
        final var frozen = new FrozenSourceCut(
                this, actual, expectedSequence, shardMutationSequence(), metadata.storeIncarnation());
        fenceForUncleanClose();
        return frozen;
    }

    public static final class FrozenSourceCut {
        private final ShardStore original;
        private final SourcePosition position;
        private final long sequence;
        private final byte[] incarnation;

        private final long mutationSequence;

        private FrozenSourceCut(
                ShardStore original,
                SourcePosition position,
                long sequence,
                long mutationSequence,
                byte[] incarnation) {
            this.mutationSequence = mutationSequence;
            this.original = original;
            this.position = position;
            this.sequence = sequence;
            this.incarnation = Bytes.copy(incarnation);
        }

        public SourcePosition position() {
            return position;
        }

        public byte[] storeIncarnation() {
            return Bytes.copy(incarnation);
        }

        public void requireCurrent() {
            synchronized (original) {
                if (!original.closeStarted
                        || !original.cleanCloseAttempted
                        || original.writeOutcomeUncertain
                        || !Arrays.equals(incarnation, original.metadata.storeIncarnation())
                        || !original.dbClosed && original.db.getLatestSequenceNumber() != sequence) {
                    throw new IllegalStateException("original frozen Source cut is no longer retained");
                }
            }
        }

        /** A frozen writer may finish only before Native teardown of this exact original Store. */
        public void requireWriterExit(ShardStore store) {
            synchronized (original) {
                requireCurrent();
                if (store != original || original.closed.get() || original.dbClosed) {
                    throw new IllegalStateException("Journal handoff lost its original frozen Store");
                }
            }
        }

        /** Reopening may change RocksDB bookkeeping, but cannot move the frozen Source or business cut. */
        public void requireReopened(ShardStore previous, ShardStore reopened) {
            requireCurrent();
            if (previous != original || !originalClosed() || reopened == original) {
                throw new IllegalStateException("Source reactivation has not closed the exact prior Store");
            }
            synchronized (reopened) {
                reopened.ensureOpen();
                if (reopened.targetInstall == null
                        || !original.dbPath.equals(reopened.dbPath)
                        || !Arrays.equals(original.metadata.encode(), reopened.metadata.encode())
                        || mutationSequence != reopened.shardMutationSequence()
                        || reopened.appliedShardLogPosition() == null
                        || !Arrays.equals(
                                position.canonicalBytes(),
                                reopened.appliedShardLogPosition().canonicalBytes())) {
                    throw new IllegalStateException(
                            "successor Store changed the original incarnation, database or Source cut");
                }
            }
        }

        public void closeOriginal() {
            requireCurrent();
            original.close();
        }

        public boolean originalClosed() {
            return original.isClosed();
        }
    }

    private boolean allOptionsClosed() {
        for (boolean closedOption : closedColumnFamilyOptions) {
            if (!closedOption) {
                return false;
            }
        }
        return true;
    }

    private boolean nativeTeardownComplete() {
        return defaultColumnFamilyClosed
                && dbClosed
                && dbOptionsClosed
                && closedColumnFamilyHandles.size() == ColumnFamily.values().length
                && allOptionsClosed();
    }

    private static Throwable appendCloseFailure(final Throwable first, final Throwable failure) {
        if (failure == null) {
            return first;
        }
        if (first == null) {
            return failure;
        }
        if (failure != first) {
            first.addSuppressed(failure);
        }
        return first;
    }

    private static <T> T throwUnchecked(final Throwable failure) {
        if (failure instanceof RuntimeException runtimeFailure) {
            throw runtimeFailure;
        }
        if (failure instanceof Error errorFailure) {
            throw errorFailure;
        }
        throw new IllegalStateException("unexpected checked teardown failure", failure);
    }

    private void ensureOpen() {
        if (closed.get() || closeStarted) {
            throw new IllegalStateException("shard store is closed");
        }
        if (writeOutcomeUncertain) {
            throw new IllegalStateException("shard store write outcome is uncertain; reopen required");
        }
    }

    private void persistRuntimeMetadata(final StoreRuntimeMetadata next) {
        write(batch -> batch.putRuntimeMetadata(next));
    }

    @FunctionalInterface
    public interface BatchOperation {
        void apply(Batch batch) throws RocksDBException;
    }

    @FunctionalInterface
    interface NativeWriteOperation {
        void write(RocksDB db, WriteOptions writeOptions, WriteBatch batch) throws RocksDBException;
    }

    @FunctionalInterface
    public interface BoundedEntryVisitor {
        boolean visit(KeyValue entry, BoundedReadBudget budget);
    }

    public record KeyValue(byte[] key, byte[] value) {
        public KeyValue {
            key = Bytes.copy(key);
            value = Bytes.copy(value);
        }

        @Override
        public byte[] key() {
            return Bytes.copy(key);
        }

        @Override
        public byte[] value() {
            return Bytes.copy(value);
        }
    }

    public static final class Batch {
        private final ShardStore owner;
        private final WriteBatch batch;
        private final Map<ColumnFamily, ColumnFamilyHandle> handles;
        private final StoreRuntimeMetadata currentRuntimeMetadata;
        private final CompatibleControlSnapshot currentControlSnapshot;
        private StoreRuntimeMetadata runtimeMetadata;
        private StoreRecoveryMetadata recoveryMetadata;
        private boolean changedMigrationIdentity;
        private CompatibleControlSnapshot controlSnapshot;
        private long closedIngressDeadlineThrough;

        private Batch(
                final ShardStore owner,
                final WriteBatch batch,
                final Map<ColumnFamily, ColumnFamilyHandle> handles,
                final long closedIngressDeadlineThrough,
                final StoreRuntimeMetadata currentRuntimeMetadata,
                final CompatibleControlSnapshot currentControlSnapshot) {
            this.owner = Objects.requireNonNull(owner, "owner");
            this.batch = batch;
            this.handles = handles;
            this.closedIngressDeadlineThrough = closedIngressDeadlineThrough;
            this.currentRuntimeMetadata = currentRuntimeMetadata;
            this.currentControlSnapshot = currentControlSnapshot;
        }

        /** Returns whether this batch belongs to the supplied open ShardStore. */
        boolean belongsTo(final ShardStore candidate) {
            return owner == candidate;
        }

        /** Requires the same Store incarnation and committed view used by a completed read plan. */
        public void requireReadView(final ReadView view) {
            owner.requireReadView(Objects.requireNonNull(view, "view"));
        }

        public void put(final ColumnFamily family, final byte[] key, final byte[] value) throws RocksDBException {
            batch.put(handle(family), key, value);
            changedMigrationIdentity |= owner.migrationRecovery != null
                    && family == ColumnFamily.META
                    && key.length > 0
                    && (key[0] == TargetKeyCodec.MIGRATION_ROOT_TAG
                            || key[0] == TargetKeyCodec.MIGRATION_ACTIVATION_ATTEMPT_TAG);
            if (family == ColumnFamily.META && key.length >= 2 && key[1] == 1) {
                if (key[0] == 3) {
                    owner.quotaPreparedPutBytes += (long) key.length + value.length;
                } else if (key[0] == 5) {
                    owner.schedulerPreparedPutBytes += (long) key.length + value.length;
                }
            }
        }

        public void putValue(final ColumnFamily family, final int valueType, final byte[] key, final byte[] payload)
                throws RocksDBException {
            put(family, key, ValueEnvelope.encode(valueType, payload));
        }

        /** Adds the Store runtime projection to this same atomic WriteBatch. */
        public void putRuntimeMetadata(final StoreRuntimeMetadata next) throws RocksDBException {
            Objects.requireNonNull(next, "next");
            StoreRuntimeMetadata.requireEvidenceCursorScope(
                    next.evidenceCursors(), owner.metadata.storeFormatVersion(), owner.shardId);
            if (owner.metadata.storeFormatVersion() == 2
                    && !currentRuntimeMetadata.evidenceCursors().equals(next.evidenceCursors())
                    && owner.appliedShardLogPosition() != null) {
                throw new IllegalStateException("initialized Target cursor seeds require accounted Source commit");
            }
            if (runtimeMetadata != null) {
                throw new IllegalStateException("Store runtime metadata may be written once per batch");
            }
            ShardStore.putRuntimeMetadata(batch, handle(ColumnFamily.META), next, closedIngressDeadlineThrough);
            runtimeMetadata = next;
        }

        /** Adds the Store recovery projection to this same atomic WriteBatch. */
        public void putRecoveryMetadata(final StoreRecoveryMetadata next) throws RocksDBException {
            Objects.requireNonNull(next, "next");
            if (recoveryMetadata != null) {
                throw new IllegalStateException("Store recovery metadata may be written once per batch");
            }
            ShardStore.putRecoveryMetadata(batch, handle(ColumnFamily.META), next);
            recoveryMetadata = next;
        }

        /** Adds the complete compatible control snapshot to this atomic batch. */
        public void putControlSnapshot(final CompatibleControlSnapshot next) throws RocksDBException {
            Objects.requireNonNull(next, "next");
            if (owner.metadata.storeFormatVersion() != 1) {
                throw new IllegalStateException("compatible control snapshot requires a format-1 Store");
            }
            if (!owner.shardId.equals(next.shard().shardId())) {
                throw new IllegalArgumentException("control snapshot belongs to another shard");
            }
            if (controlSnapshot != null) {
                throw new IllegalStateException("control snapshot may be written once per batch");
            }
            if (currentControlSnapshot != null
                    && !Bytes.constantTimeEquals(currentControlSnapshot.snapshotDigest(), next.snapshotDigest())) {
                throw new IllegalStateException("control snapshot identity cannot change in place");
            }
            batch.put(
                    handle(ColumnFamily.META),
                    KeyCodec.metaFixed(META_CONTROL_SNAPSHOT),
                    ValueEnvelope.encode(META_FIXED_VALUE_TYPE, next.canonicalBytes()));
            controlSnapshot = next;
        }

        /** One narrow shadow decoder declaration, authorized only by the actual Target first/POS proof. */
        public void putMigrationShadowControlSnapshot(
                final CompatibleControlSnapshot next,
                final com.nereusstream.delay.runtime.TargetMigrationTargetApplied proof)
                throws RocksDBException {
            Objects.requireNonNull(proof, "actual Target-applied shadow proof").requireStore(owner);
            Objects.requireNonNull(next, "shadow control snapshot");
            if (owner.metadata.storeFormatVersion() != 1
                    || currentControlSnapshot == null
                    || controlSnapshot != null
                    || !currentControlSnapshot.shard().equals(next.shard())
                    || !currentControlSnapshot.profiles().equals(next.profiles())
                    || !currentControlSnapshot.initialQuotaGrant().equals(next.initialQuotaGrant())) {
                throw new IllegalStateException(
                        "shadow declaration cannot change original Shard/Profile/grant authority");
            }
            final var expected = new java.util.HashSet<>(currentControlSnapshot.protocolTuples());
            expected.add(com.nereusstream.delay.protocol.ProtocolTuple.targetMigrationShadowProgress());
            if (!expected.equals(new java.util.HashSet<>(next.protocolTuples()))
                    || next.protocolTuples().size() != expected.size()) {
                throw new IllegalStateException(
                        "shadow declaration permits only the explicit original migration-progress tuple");
            }
            batch.put(
                    handle(ColumnFamily.META),
                    KeyCodec.metaFixed(META_CONTROL_SNAPSHOT),
                    ValueEnvelope.encode(META_FIXED_VALUE_TYPE, next.canonicalBytes()));
            controlSnapshot = next;
        }

        /** One Target fixed-record write, including the in-memory proof projection after successful commit. */
        void putTargetIngressFence(final IngressFenceState next) throws RocksDBException {
            Objects.requireNonNull(next, "next");
            if (runtimeMetadata != null
                    || next.closedThroughEpochMs() < 0
                    || next.closedThroughEpochMs() < closedIngressDeadlineThrough
                    || next.proofId() == null) {
                throw new IllegalStateException("invalid or competing Target ingress fence update");
            }
            batch.put(
                    handle(ColumnFamily.META),
                    KeyCodec.metaFixed(META_INGRESS_FENCE_STATE),
                    ValueEnvelope.encode(META_FIXED_VALUE_TYPE, next.canonicalBytes()));
            closedIngressDeadlineThrough = next.closedThroughEpochMs();
            runtimeMetadata = currentRuntimeMetadata.withLastIngressFenceProofId(next.proofId());
        }

        /** Writes META6 once and installs its in-memory projection only after the native batch succeeds. */
        void putTargetEvidenceCursors(final List<EvidenceCursor> cursors) throws RocksDBException {
            StoreRuntimeMetadata.requireEvidenceCursorScope(
                    cursors, owner.metadata.storeFormatVersion(), owner.shardId);
            if (owner.metadata.storeFormatVersion() != 2 || runtimeMetadata != null) {
                throw new IllegalStateException("invalid or competing Target cursor seed update");
            }
            batch.put(
                    handle(ColumnFamily.META),
                    KeyCodec.metaFixed(META_EVIDENCE_CURSORS),
                    ValueEnvelope.encode(META_FIXED_VALUE_TYPE, StoreRuntimeMetadata.encodeEvidenceCursors(cursors)));
            runtimeMetadata = new StoreRuntimeMetadata(
                    currentRuntimeMetadata.lastIngressFenceProofId(),
                    currentRuntimeMetadata.lastCheckpointId(),
                    currentRuntimeMetadata.lastOpenedOwnerEpoch(),
                    false,
                    cursors);
        }

        /** Advances the source-ordered ingress fence in the same atomic WriteBatch. */
        public void putIngressFenceDeadline(final long closeThroughEpochMs) throws RocksDBException {
            if (closeThroughEpochMs < 0) {
                throw new IllegalArgumentException("closeThroughEpochMs must be non-negative");
            }
            if (closeThroughEpochMs < closedIngressDeadlineThrough) {
                throw new IllegalArgumentException("ingress fence deadline regressed");
            }
            closedIngressDeadlineThrough = closeThroughEpochMs;
            final byte[] proofId = runtimeMetadata == null
                    ? currentRuntimeMetadata.lastIngressFenceProofId()
                    : runtimeMetadata.lastIngressFenceProofId();
            final IngressFenceState state = new IngressFenceState(closedIngressDeadlineThrough, proofId);
            batch.put(
                    handle(ColumnFamily.META),
                    KeyCodec.metaFixed(META_INGRESS_FENCE_STATE),
                    ValueEnvelope.encode(META_FIXED_VALUE_TYPE, state.canonicalBytes()));
        }

        public void delete(final ColumnFamily family, final byte[] key) throws RocksDBException {
            batch.delete(handle(family), key);
            changedMigrationIdentity |= owner.migrationRecovery != null
                    && family == ColumnFamily.META
                    && key.length > 0
                    && (key[0] == TargetKeyCodec.MIGRATION_ROOT_TAG
                            || key[0] == TargetKeyCodec.MIGRATION_ACTIVATION_ATTEMPT_TAG);
        }

        private ColumnFamilyHandle handle(final ColumnFamily family) {
            return handles.get(Objects.requireNonNull(family, "family"));
        }
    }

    private static int compareUnsigned(final byte[] left, final byte[] right) {
        final int length = Math.min(left.length, right.length);
        for (int index = 0; index < length; index++) {
            final int comparison = Integer.compare(Byte.toUnsignedInt(left[index]), Byte.toUnsignedInt(right[index]));
            if (comparison != 0) {
                return comparison;
            }
        }
        return Integer.compare(left.length, right.length);
    }
}
