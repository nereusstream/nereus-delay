package com.nereusstream.delay.ownership;

import com.nereusstream.delay.adapter.PulsarAttemptJournal;
import com.nereusstream.delay.protocol.AuthorIdentity;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.ChannelKind;
import com.nereusstream.delay.protocol.OwnerIdentity;
import com.nereusstream.delay.protocol.PublishEvidence;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.TargetPublishAdmissionBody;
import com.nereusstream.delay.runtime.SystemMutationResult;
import com.nereusstream.delay.runtime.TargetPublishOutcomeStore;
import com.nereusstream.delay.runtime.TargetPublishRecoveryDiscovery;
import com.nereusstream.delay.store.BoundedReadBudget;
import com.nereusstream.delay.store.ReadIncompleteException;
import java.security.PublicKey;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/** One-row recovery turns and one caller-owned asynchronous history load; no extra thread, queue or SEND path. */
public final class TargetPublishRecoveryMaintenance {
    private enum Scan {
        ADMITTED,
        KAFKA_UNKNOWN,
        PULSAR_UNKNOWN
    }

    public enum Status {
        DISCOVERED,
        SCAN_YIELD,
        RESTART_SCAN,
        LOADING,
        SUBMITTED,
        WAITING_SOURCE,
        RECONCILING,
        SETTLED,
        SOURCE_REJECTED,
        ALREADY_HANDLED,
        IDLE,
        FAILED
    }

    /** Authenticated history and policy/key/time preparation must run outside the Store and maintenance thread. */
    @FunctionalInterface
    public interface History {
        CompletableFuture<Prepared> load(TargetPublishRecoveryDiscovery.Reference reference);
    }

    /**
     * Loads authenticated original Source bytes and independent SERVICE authority for the exact PUBLISHED mapping.
     * The configured owner retains Source/Journal protection through handoff and Source reconciliation.
     */
    @FunctionalInterface
    public interface PulsarHistory {
        Optional<PulsarInput> load(
                TargetPublishRecoveryDiscovery.Reference reference, PulsarAttemptJournal.Mapping published);

        /** Native Journal settlement needs explicit history and SERVICE authority for the original handoff. */
        default Optional<PulsarInput> loadNative(
                TargetPublishRecoveryDiscovery.Reference reference, PulsarAttemptJournal.Mapping published) {
            return Optional.empty();
        }
    }

    /**
     * The independent SERVICE owner retains or deterministically reloads the exact signed proposal by original
     * UNKNOWN and PUBLISHED member, across Worker replacement. It may return empty while no proposal is authorized.
     * It invokes sign only for a new authorized operation, or an explicit replacement based on the previous exact
     * REJECTED Source first and corrected authority. A refreshed time or later Journal cursor is insufficient.
     * Both callbacks are scoped to the current load and run on the bounded I/O pool.
     */
    @FunctionalInterface
    public interface PulsarProposal {
        Optional<SystemMutation> retain(
                Supplier<SystemMutation> sign,
                Function<SystemMutation, Optional<SystemMutationResult>> readSourceFirst);
    }

    public record PulsarInput(
            SystemMutation admission,
            AuthorIdentity service,
            WorkerPublishOutcomeMutationFactory.OutcomeContext context,
            TargetPublishOutcomeMutationFactory signer,
            PublicKey writerKey,
            TargetPublishOutcomeMutationFactory.PulsarResolutionAuthority authority,
            PulsarProposal proposal) {
        public PulsarInput {
            Objects.requireNonNull(admission, "original guarded Admission");
            Objects.requireNonNull(service, "actual SERVICE author");
            Objects.requireNonNull(context, "positive result context");
            Objects.requireNonNull(signer, "SERVICE signer");
            Objects.requireNonNull(writerKey, "authorized SERVICE verification key");
            Objects.requireNonNull(authority, "independent Journal and SERVICE authorization");
            Objects.requireNonNull(proposal, "original SERVICE proposal owner");
        }
    }

    record Pulsar(PulsarAttemptJournal journal, Runnable protection, PulsarHistory history, ThreadPoolExecutor io) {
        Pulsar {
            Objects.requireNonNull(journal, "original Target Journal");
            Objects.requireNonNull(protection, "original managed Journal protection");
            Objects.requireNonNull(history, "managed retained history and SERVICE authority");
            Objects.requireNonNull(io, "bounded Worker I/O");
        }

        CompletableFuture<Optional<PreparedPulsar>> start(
                TargetPublishRecoveryDiscovery.Reference reference,
                Function<SystemMutation, TargetPublishOutcomeStore.PulsarUnknown> guardedRead,
                Function<SystemMutation, Optional<SystemMutationResult>> readSourceFirst,
                Runnable requireOwner) {
            return OwnedCheckpointIo.submit(
                            guard -> prepare(reference, guardedRead, readSourceFirst, guard),
                            () -> {
                                requireOwner.run();
                                protection.run();
                            },
                            io)
                    .receipt();
        }

        private Optional<PreparedPulsar> prepare(
                TargetPublishRecoveryDiscovery.Reference reference,
                Function<SystemMutation, TargetPublishOutcomeStore.PulsarUnknown> guardedRead,
                Function<SystemMutation, Optional<SystemMutationResult>> readSourceFirst,
                Runnable guard) {
            final var mapping = journal.targetMapping(reference.attempt().publishAttemptId())
                    .orElse(null);
            if (mapping == null || journal.state(mapping.mappingId()) != PulsarAttemptJournal.AttemptState.PUBLISHED) {
                // Absence or an unfinished mapping leaves the Source UNKNOWN untouched. A later sweep will recheck it.
                return Optional.empty();
            }
            final var loaded =
                    switch (mapping.deliveryContract()) {
                        case NEREUS_MANAGED_NOT_BEFORE -> history.load(reference, mapping);
                        case PULSAR_NATIVE_DELIVERY -> history.loadNative(reference, mapping);
                    };
            final var input = loaded.orElse(null);
            if (input == null) {
                return Optional.empty();
            }
            final var image = reference.requireImage(input.admission(), reference.source());
            final var admission = TargetPublishAdmissionBody.decode(image.canonicalBody());
            final boolean exact =
                    switch (mapping.deliveryContract()) {
                        case NEREUS_MANAGED_NOT_BEFORE ->
                            admission.bodyVersion() == TargetPublishAdmissionBody.MATERIALIZED_BODY_VERSION
                                    && admission.publication() != null;
                        case PULSAR_NATIVE_DELIVERY ->
                            admission.bodyVersion() == TargetPublishAdmissionBody.NATIVE_MATERIALIZED_BODY_VERSION
                                    && admission.nativePublication() != null;
                    };
            if (!exact || admission.channel().context().kind() != ChannelKind.PULSAR_DEDUP_PRODUCER) {
                throw new IllegalStateException("Pulsar Journal contract differs from the retained Admission");
            }
            guard.run();
            final var unknown = guardedRead.apply(image);
            final Function<SystemMutation, Optional<SystemMutationResult>> first = candidate -> {
                guard.run();
                TargetPublishOutcomeMutationFactory.requirePulsarResolution(unknown, journal, candidate);
                return readSourceFirst.apply(candidate);
            };
            final var mutation = input.proposal()
                    .retain(
                            () -> {
                                guard.run();
                                return input.signer()
                                        .createPulsarResolution(
                                                unknown, journal, input.service(), input.context(), input.authority());
                            },
                            first)
                    .orElse(null);
            if (mutation == null) {
                return Optional.empty();
            }
            guard.run();
            final var body = TargetPublishOutcomeMutationFactory.requirePulsarResolution(unknown, journal, mutation);
            if (readSourceFirst.apply(mutation).isPresent()) {
                return Optional.empty();
            }
            if (!Bytes.constantTimeEquals(input.service().canonicalBytes(), mutation.authorIdentity())
                    || !mutation.verifySignature(input.writerKey())) {
                throw new IllegalStateException("retained Pulsar proposal lost its authorized SERVICE signer");
            }
            TargetPublishOutcomeMutationFactory.requirePulsarAuthority(
                    unknown,
                    admission,
                    input.service(),
                    mapping,
                    body.evidenceCursor(),
                    PublishEvidence.decode(body.evidence()),
                    input.authority());
            return Optional.of(new PreparedPulsar(unknown, mutation));
        }
    }

    record PreparedPulsar(TargetPublishOutcomeStore.PulsarUnknown unknown, SystemMutation mutation) {}

    /** Actual provider authentication of the private guarded scan plus original Source/resource/Artifact protection. */
    @FunctionalInterface
    public interface ResolutionAuthority {
        void requireAuthenticated(
                com.nereusstream.delay.runtime.TargetPublishOutcomeStore.KafkaUnknown unknown,
                com.nereusstream.delay.protocol.PublishEvidence evidence);
    }

    public record Resolution(
            com.nereusstream.delay.protocol.PublishEvidence evidence,
            com.nereusstream.delay.protocol.AuthorIdentity service,
            com.nereusstream.delay.protocol.StableCode stableCode,
            TargetPublishOutcomeMutationFactory signer,
            ResolutionAuthority authority,
            TargetArchivedKafkaResolution archived) {
        public Resolution(
                com.nereusstream.delay.protocol.PublishEvidence evidence,
                com.nereusstream.delay.protocol.AuthorIdentity service,
                com.nereusstream.delay.protocol.StableCode code,
                TargetPublishOutcomeMutationFactory signer,
                ResolutionAuthority authority) {
            this(evidence, service, code, signer, authority, null);
        }

        public static Resolution archived(TargetArchivedKafkaResolution actual) {
            final var mutation = Objects.requireNonNull(actual).mutation();
            final var body = com.nereusstream.delay.protocol.PublishOutcomeBody.decodeEvidenceResolution(
                    mutation.canonicalBody());
            return new Resolution(
                    com.nereusstream.delay.protocol.PublishEvidence.decode(body.evidence()),
                    com.nereusstream.delay.protocol.AuthorIdentity.decode(mutation.authorIdentity()),
                    body.stableCode(),
                    null,
                    null,
                    actual);
        }

        public Resolution {
            Objects.requireNonNull(evidence, "actual recovery evidence");
            Objects.requireNonNull(service, "actual SERVICE author");
            Objects.requireNonNull(stableCode, "result code");
            if (archived == null) {
                Objects.requireNonNull(signer, "SERVICE signer");
                Objects.requireNonNull(authority, "actual recovery authority");
            } else {
                final var mutation = archived.mutation();
                final var body = com.nereusstream.delay.protocol.PublishOutcomeBody.decodeEvidenceResolution(
                        mutation.canonicalBody());
                archived.prepared().requireExact(mutation);
                if (signer != null
                        || authority != null
                        || !java.util.Arrays.equals(evidence.canonicalBytes(), body.evidence())
                        || !java.util.Arrays.equals(service.canonicalBytes(), mutation.authorIdentity())
                        || stableCode != body.stableCode()) {
                    throw new IllegalArgumentException(
                            ("archived resolution must retain its exact sealed Source image without Worker "
                                    + "signing keys"));
                }
            }
            if (service.kind() != com.nereusstream.delay.protocol.AuthorIdentity.Kind.SERVICE) {
                throw new IllegalArgumentException("recovery resolution requires its SERVICE identity");
            }
        }
    }

    public record Prepared(
            SystemMutation admission,
            OwnerIdentity owner,
            WorkerPublishOutcomeMutationFactory.OutcomeContext context,
            Resolution resolution) {
        public Prepared(
                SystemMutation admission,
                OwnerIdentity owner,
                WorkerPublishOutcomeMutationFactory.OutcomeContext context) {
            this(admission, owner, context, null);
        }

        public Prepared {
            Objects.requireNonNull(admission, "admission");
            Objects.requireNonNull(owner, "owner");
            Objects.requireNonNull(context, "context");
        }
    }

    public record Turn(Status status, SystemMutation mutation, Throwable failure) {
        public Turn {
            Objects.requireNonNull(status, "status");
        }
    }

    private final TargetWorkerShardRuntime worker;
    private final TargetPublishRecoveryExecutor executor;
    private final Supplier<BoundedReadBudget> reads;
    private final History history;
    private final LongSupplier ownerClock;
    private final Pulsar pulsar;
    private TargetPublishRecoveryDiscovery.Cursor cursor;
    private Scan scan = Scan.ADMITTED;
    private TargetPublishRecoveryDiscovery.Reference selected;
    private CompletableFuture<Prepared> loading;
    private CompletableFuture<Optional<PreparedPulsar>> pulsarLoading;
    private TargetPublishRecoveryExecutor.Submission pending;

    public TargetPublishRecoveryMaintenance(
            TargetWorkerShardRuntime worker,
            TargetPublishRecoveryExecutor executor,
            Supplier<BoundedReadBudget> reads,
            History history,
            LongSupplier ownerClock) {
        this(worker, executor, reads, history, ownerClock, null);
    }

    TargetPublishRecoveryMaintenance(
            TargetWorkerShardRuntime worker,
            TargetPublishRecoveryExecutor executor,
            Supplier<BoundedReadBudget> reads,
            History history,
            LongSupplier ownerClock,
            Pulsar pulsar) {
        this.worker = Objects.requireNonNull(worker, "worker");
        this.executor = Objects.requireNonNull(executor, "executor");
        this.executor.requireWorker(this.worker);
        this.reads = Objects.requireNonNull(reads, "reads");
        this.history = Objects.requireNonNull(history, "history");
        this.ownerClock = Objects.requireNonNull(ownerClock, "ownerClock");
        this.pulsar = pulsar;
    }

    public synchronized Turn runTurn() {
        try {
            worker.requirePublishRecoveryOwner(ownerClock);
            if (pending != null) {
                if (executor.settleApplied(ownerClock)) {
                    final var mutation = pending.mutation();
                    final boolean rejected = pending.rejected();
                    final boolean retainCursor = pending.pulsarRejected();
                    pending = null;
                    selected = null;
                    loading = null;
                    pulsarLoading = null;
                    // Any Source/local delta can insert an earlier attempt; do not rebase an old cursor by guesswork.
                    if (!retainCursor) {
                        cursor = null;
                    }
                    return new Turn(rejected ? Status.SOURCE_REJECTED : Status.SETTLED, mutation, null);
                }
                executor.retryHandoff(ownerClock);
                return new Turn(
                        pending.awaitingCompletion() ? Status.RECONCILING : Status.WAITING_SOURCE,
                        pending.mutation(),
                        pending.failure().orElse(null));
            }
            if (selected == null) {
                final var page =
                        switch (scan) {
                            case ADMITTED -> worker.discoverPublishRecovery(readBudget(), cursor, 1, ownerClock);
                            case KAFKA_UNKNOWN -> worker.discoverKafkaUnknown(readBudget(), cursor, 1, ownerClock);
                            case PULSAR_UNKNOWN -> worker.discoverPulsarUnknown(readBudget(), cursor, 1, ownerClock);
                        };
                cursor = page.continuation();
                if (!page.entries().isEmpty()) {
                    selected = page.entries().getFirst();
                    return new Turn(Status.DISCOVERED, null, null);
                }
                if (page.complete()) {
                    cursor = null;
                    scan = switch (scan) {
                        case ADMITTED -> Scan.KAFKA_UNKNOWN;
                        case KAFKA_UNKNOWN -> pulsar == null ? Scan.ADMITTED : Scan.PULSAR_UNKNOWN;
                        case PULSAR_UNKNOWN -> Scan.ADMITTED;
                    };
                    return new Turn(scan == Scan.ADMITTED ? Status.IDLE : Status.SCAN_YIELD, null, null);
                }
                return new Turn(Status.SCAN_YIELD, null, null);
            }
            if (scan == Scan.PULSAR_UNKNOWN) {
                return advancePulsar();
            }
            if (loading == null) {
                if (!worker.publishRecoveryStillPending(readBudget(), selected, ownerClock)) {
                    return clearHandled();
                }
                loading = Objects.requireNonNull(history.load(selected), "history future");
                return new Turn(Status.LOADING, null, null);
            }
            if (!CheckpointInputFuture.ioExited(loading)) {
                return new Turn(Status.LOADING, null, null);
            }
            if (!worker.publishRecoveryStillPending(readBudget(), selected, ownerClock)) {
                return clearHandled();
            }
            final Prepared prepared;
            try {
                prepared = Objects.requireNonNull(loading.join(), "prepared history");
            } catch (RuntimeException failedHistory) {
                loading = null;
                return new Turn(
                        Status.FAILED,
                        null,
                        failedHistory.getCause() == null ? failedHistory : failedHistory.getCause());
            }
            selected.requireImage(prepared.admission(), selected.source());
            if (selected.attempt().phase() == com.nereusstream.delay.protocol.TargetQuotaAttemptBudget.Phase.UNKNOWN) {
                pending = executor.submitResolution(
                        readBudget(),
                        prepared.admission(),
                        prepared.owner(),
                        prepared.context(),
                        Objects.requireNonNull(prepared.resolution(), "actual K2 UNKNOWN recovery result"),
                        ownerClock);
            } else {
                if (prepared.resolution() != null) {
                    throw new IllegalArgumentException("initial ADMITTED recovery cannot skip its Source UNKNOWN hold");
                }
                pending = executor.submit(
                        readBudget(), prepared.admission(), prepared.owner(), prepared.context(), ownerClock);
            }
            return new Turn(
                    Status.SUBMITTED, pending.mutation(), pending.failure().orElse(null));
        } catch (TargetPublishRecoveryDiscovery.StaleCursor changed) {
            cursor = null;
            return new Turn(Status.RESTART_SCAN, null, null);
        } catch (ReadIncompleteException incomplete) {
            return new Turn(Status.SCAN_YIELD, pending == null ? null : pending.mutation(), null);
        } catch (RuntimeException failure) {
            return new Turn(Status.FAILED, pending == null ? null : pending.mutation(), failure);
        }
    }

    private Turn advancePulsar() {
        if (pulsarLoading == null) {
            if (!worker.publishRecoveryStillPending(readBudget(), selected, ownerClock)) {
                return clearPulsar(Status.ALREADY_HANDLED, null);
            }
            final var reference = selected;
            try {
                pulsarLoading = pulsar.start(
                        reference,
                        image -> worker.readPulsarUnknown(readBudget(), image, ownerClock),
                        image -> worker.outcomeMutationResult(image, ownerClock),
                        () -> worker.requirePublishRecoveryOwner(ownerClock));
            } catch (RejectedExecutionException full) {
                if (pulsar.io().isShutdown()) {
                    throw full;
                }
                return new Turn(Status.SCAN_YIELD, null, null);
            }
            return new Turn(Status.LOADING, null, null);
        }
        if (!CheckpointInputFuture.ioExited(pulsarLoading)) {
            CheckpointInputFuture.retryCleanup(pulsarLoading);
            return new Turn(Status.LOADING, null, null);
        }
        try {
            final var prepared = pulsarLoading.join();
            if (prepared.isEmpty()) {
                return clearPulsar(Status.SCAN_YIELD, null);
            }
            if (!worker.publishRecoveryStillPending(readBudget(), selected, ownerClock)) {
                return clearPulsar(Status.ALREADY_HANDLED, null);
            }
            final var actual = prepared.orElseThrow();
            pending = executor.submitPulsarResolution(readBudget(), actual, ownerClock)
                    .orElse(null);
            if (pending == null) {
                return clearPulsar(Status.ALREADY_HANDLED, null);
            }
            return new Turn(
                    Status.SUBMITTED, pending.mutation(), pending.failure().orElse(null));
        } catch (CompletionException failed) {
            final var reason = failed.getCause() == null ? failed : failed.getCause();
            return reason instanceof ReadIncompleteException
                    ? clearPulsar(Status.SCAN_YIELD, null)
                    : clearPulsar(Status.FAILED, reason);
        } catch (ReadIncompleteException incomplete) {
            return new Turn(Status.SCAN_YIELD, null, null);
        } catch (RuntimeException failed) {
            return clearPulsar(Status.FAILED, failed);
        }
    }

    /** Drain owns only the selected row/loading/Source handoff; it does not start another discovery sweep. */
    public synchronized boolean pendingForDrain() {
        return selected != null
                || pending != null
                || !CheckpointInputFuture.ioExited(loading)
                || !CheckpointInputFuture.ioExited(pulsarLoading);
    }

    public synchronized void retryLoadingCleanup() {
        CheckpointInputFuture.retryCleanup(loading);
        CheckpointInputFuture.retryCleanup(pulsarLoading);
    }

    public synchronized Optional<SystemMutation> pendingMutation() {
        return pending == null ? Optional.empty() : Optional.of(pending.mutation());
    }

    public synchronized boolean retainsAttempt(byte[] attempt) {
        com.nereusstream.delay.protocol.Bytes.requireLength(attempt, 32, "original recovery Attempt ID");
        return selected != null && java.util.Arrays.equals(selected.attempt().publishAttemptId(), attempt);
    }

    private BoundedReadBudget readBudget() {
        return Objects.requireNonNull(reads.get(), "read budget");
    }

    private Turn clearHandled() {
        selected = null;
        loading = null;
        cursor = null;
        return new Turn(Status.ALREADY_HANDLED, null, null);
    }

    private Turn clearPulsar(Status status, Throwable failure) {
        selected = null;
        pulsarLoading = null;
        return new Turn(status, null, failure);
    }
}
