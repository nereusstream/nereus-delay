package com.nereusstream.delay.ownership;

import com.nereusstream.delay.protocol.AuthorIdentity;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CanonicalProtobuf;
import com.nereusstream.delay.protocol.CanonicalTargetPartition;
import com.nereusstream.delay.protocol.CheckpointUploadIntent;
import com.nereusstream.delay.protocol.OwnerIdentity;
import com.nereusstream.delay.protocol.PreparedControlOperation;
import com.nereusstream.delay.protocol.PublishOutcomeBody;
import com.nereusstream.delay.protocol.PulsarActivationBarrier;
import com.nereusstream.delay.protocol.PulsarSourcePosition;
import com.nereusstream.delay.protocol.SourcePosition;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.SystemMutationType;
import com.nereusstream.delay.protocol.TargetChannelControlBody;
import com.nereusstream.delay.protocol.TargetCloseBody;
import com.nereusstream.delay.protocol.TargetCloseRequest;
import com.nereusstream.delay.protocol.TargetExpireGenerationBody;
import com.nereusstream.delay.protocol.TargetHeadRef;
import com.nereusstream.delay.protocol.TargetMembershipControlBody;
import com.nereusstream.delay.protocol.TargetNativePolicyControlBody;
import com.nereusstream.delay.protocol.TargetPartitionId;
import com.nereusstream.delay.protocol.TargetPublishAdmissionBody;
import com.nereusstream.delay.protocol.TargetQueueState;
import com.nereusstream.delay.protocol.TargetQuotaGrantControlBody;
import com.nereusstream.delay.protocol.TargetQuotaIncarnation;
import com.nereusstream.delay.protocol.TargetQuotaScope;
import com.nereusstream.delay.protocol.TargetRetirementAuthorizationHistory;
import com.nereusstream.delay.protocol.TrustedUtcIntervalEvidence;
import com.nereusstream.delay.runtime.CommandResult;
import com.nereusstream.delay.runtime.SystemMutationResult;
import com.nereusstream.delay.runtime.TargetClaimRecord;
import com.nereusstream.delay.runtime.TargetClaimStore;
import com.nereusstream.delay.runtime.TargetCloseStore;
import com.nereusstream.delay.runtime.TargetCloseVerifier;
import com.nereusstream.delay.runtime.TargetCommandReplayStore;
import com.nereusstream.delay.runtime.TargetCommandStore;
import com.nereusstream.delay.runtime.TargetExpireGenerationStore;
import com.nereusstream.delay.runtime.TargetExpireGenerationVerifier;
import com.nereusstream.delay.runtime.TargetExpiryDiscoveryStore;
import com.nereusstream.delay.runtime.TargetHeadCostProbe;
import com.nereusstream.delay.runtime.TargetMembershipControlStore;
import com.nereusstream.delay.runtime.TargetMembershipControlVerifier;
import com.nereusstream.delay.runtime.TargetNativePolicyControlStore;
import com.nereusstream.delay.runtime.TargetNativePolicyControlVerifier;
import com.nereusstream.delay.runtime.TargetNativePolicyTrustStore;
import com.nereusstream.delay.runtime.TargetPublishAdmissionStore;
import com.nereusstream.delay.runtime.TargetPublishAdmissionVerifier;
import com.nereusstream.delay.runtime.TargetPublishOutcomeStore;
import com.nereusstream.delay.runtime.TargetPublishOutcomeVerifier;
import com.nereusstream.delay.runtime.TargetPublishRecoveryDiscovery;
import com.nereusstream.delay.runtime.TargetQueueHeadCache;
import com.nereusstream.delay.runtime.TargetQueueSnapshotReader;
import com.nereusstream.delay.runtime.TargetQuotaDelta;
import com.nereusstream.delay.runtime.TargetQuotaGrantControlVerifier;
import com.nereusstream.delay.runtime.TargetQuotaGrantStore;
import com.nereusstream.delay.runtime.TargetReservationControls;
import com.nereusstream.delay.runtime.TargetReservationExpiryStore;
import com.nereusstream.delay.runtime.TargetScopeFeeAuthority;
import com.nereusstream.delay.runtime.TargetStoreBootstrap;
import com.nereusstream.delay.runtime.TargetSystemReplayStore;
import com.nereusstream.delay.runtime.TargetTimeFenceStore;
import com.nereusstream.delay.runtime.TargetTimeFenceVerifier;
import com.nereusstream.delay.scheduler.SchedulerBudget;
import com.nereusstream.delay.scheduler.WorkClassExecutionRegistry;
import com.nereusstream.delay.store.BoundedReadBudget;
import com.nereusstream.delay.store.CheckpointManifestLimits;
import com.nereusstream.delay.store.CheckpointUploadIntentAuthority;
import com.nereusstream.delay.store.ColumnFamily;
import com.nereusstream.delay.store.ReadIncompleteException;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.SharedRocksDbResources;
import com.nereusstream.delay.store.StoreMetadata;
import com.nereusstream.delay.store.TargetCheckpointCandidateWorkClassExecutor;
import com.nereusstream.delay.store.TargetCheckpointRootVerifier;
import com.nereusstream.delay.store.TargetKeyCodec;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.store.TargetValueEnvelope;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/** Active Target source execution over the existing bounded poll/apply/ACK loop. */
public final class TargetSourceApplyRuntime extends SourceApplyTarget {
    public record Limits(int records, long bytes, long elapsedNanos, int counters, int domains) {
        public Limits {
            if (records <= 0
                    || bytes <= 0
                    || elapsedNanos <= 0
                    || counters < 2
                    || domains < 1
                    || domains > TargetQueueState.MAX_DOMAIN_SLOTS) {
                throw new IllegalArgumentException("Target source runtime requires finite positive limits");
            }
        }
    }

    /** First-application authority only. Immutable duplicates do not resolve current registrations or capacity. */
    public record GrantControl(
            PreparedControlOperation prepared,
            TargetQuotaGrantControlVerifier.Authority authority,
            TargetStoreBackend.CommitAuthority commit) {
        public GrantControl {
            Objects.requireNonNull(prepared, "prepared");
            Objects.requireNonNull(authority, "authority");
            Objects.requireNonNull(commit, "commit");
        }
    }

    @FunctionalInterface
    public interface GrantControls {
        GrantControl resolve(SourceReplayMutation entry);
    }

    public record FenceControl(TargetTimeFenceVerifier.Authority authority, TargetStoreBackend.CommitAuthority commit) {
        public FenceControl {
            Objects.requireNonNull(authority, "authority");
            Objects.requireNonNull(commit, "commit");
        }
    }

    @FunctionalInterface
    public interface Fences {
        FenceControl resolve(SourceReplayMutation entry);
    }

    public record ExpiryControl(
            TargetExpireGenerationVerifier.Authority authority, TargetStoreBackend.CommitAuthority commit) {
        public ExpiryControl {
            Objects.requireNonNull(authority, "authority");
            Objects.requireNonNull(commit, "commit");
        }
    }

    @FunctionalInterface
    public interface ExpiryControls {
        ExpiryControl resolve(SourceReplayMutation entry);
    }

    public record CloseControl(
            PreparedControlOperation prepared,
            TargetCloseVerifier.Authority authority,
            TargetStoreBackend.CommitAuthority commit) {
        public CloseControl {
            Objects.requireNonNull(prepared, "prepared");
            Objects.requireNonNull(authority, "authority");
            Objects.requireNonNull(commit, "commit");
        }
    }

    @FunctionalInterface
    public interface Closes {
        CloseControl resolve(SourceReplayMutation entry);
    }

    public record MembershipControl(
            PreparedControlOperation prepared,
            CanonicalTargetPartition physical,
            TargetMembershipControlVerifier.Authority authority,
            TargetStoreBackend.CommitAuthority commit) {
        public MembershipControl {
            Objects.requireNonNull(prepared, "prepared");
            Objects.requireNonNull(physical, "physical");
            Objects.requireNonNull(authority, "authority");
            Objects.requireNonNull(commit, "commit");
        }
    }

    @FunctionalInterface
    public interface MembershipControls {
        MembershipControl resolve(SourceReplayMutation entry);
    }

    public record NativePolicyControl(
            PreparedControlOperation prepared,
            TargetNativePolicyControlVerifier.Authority authority,
            TargetStoreBackend.CommitAuthority commit) {
        public NativePolicyControl {
            Objects.requireNonNull(prepared, "prepared");
            Objects.requireNonNull(authority, "authority");
            Objects.requireNonNull(commit, "commit");
        }
    }

    @FunctionalInterface
    public interface NativePolicyControls {
        NativePolicyControl resolve(SourceReplayMutation entry);
    }

    public record AdmissionControl(
            TargetPublishAdmissionVerifier.Authority authority,
            com.nereusstream.delay.runtime.TargetSloObservationSamples.Authority samples,
            TargetStoreBackend.CommitAuthority commit) {
        public AdmissionControl(
                TargetPublishAdmissionVerifier.Authority authority, TargetStoreBackend.CommitAuthority commit) {
            this(authority, com.nereusstream.delay.runtime.TargetSloObservationSamples.UNAVAILABLE, commit);
        }

        public AdmissionControl {
            Objects.requireNonNull(authority, "authority");
            Objects.requireNonNull(samples, "samples");
            Objects.requireNonNull(commit, "commit");
        }
    }

    @FunctionalInterface
    public interface TargetAdmissions {
        AdmissionControl resolve(SourceReplayMutation entry);
    }

    public record OutcomeControl(
            TargetPublishOutcomeVerifier.Authority authority, TargetStoreBackend.CommitAuthority commit) {
        public OutcomeControl {
            Objects.requireNonNull(authority, "authority");
            Objects.requireNonNull(commit, "commit");
        }
    }

    @FunctionalInterface
    public interface TargetOutcomes {
        OutcomeControl resolve(SourceReplayMutation entry);
    }

    public record RetirementControl(
            com.nereusstream.delay.runtime.TargetEvidenceRetirementStore.Authority authority,
            TargetStoreBackend.CommitAuthority commit) {
        public RetirementControl {
            Objects.requireNonNull(authority);
            Objects.requireNonNull(commit);
        }
    }

    @FunctionalInterface
    public interface TargetRetirements {
        RetirementControl resolve(SourceReplayMutation entry);
    }

    public record ReclaimControl(
            com.nereusstream.delay.runtime.TargetResourceReclaimStore.Authority authority,
            TargetStoreBackend.CommitAuthority commit) {
        public ReclaimControl {
            Objects.requireNonNull(authority);
            Objects.requireNonNull(commit);
        }
    }

    @FunctionalInterface
    public interface TargetReclaims {
        ReclaimControl resolve(SourceReplayMutation entry);
    }

    public record ProtocolActivationControl(
            PreparedControlOperation prepared,
            com.nereusstream.delay.runtime.TargetProtocolActivationStore.Authority authority,
            TargetStoreBackend.CommitAuthority commit) {
        public ProtocolActivationControl {
            Objects.requireNonNull(prepared);
            Objects.requireNonNull(authority);
            Objects.requireNonNull(commit);
        }
    }

    @FunctionalInterface
    public interface ProtocolActivations {
        ProtocolActivationControl resolve(SourceReplayMutation entry);
    }

    public record SloObservationControl(
            PreparedControlOperation prepared,
            com.nereusstream.delay.runtime.TargetSloObservationVerifier.Authority authority,
            TargetStoreBackend.CommitAuthority commit) {
        public SloObservationControl {
            Objects.requireNonNull(prepared);
            Objects.requireNonNull(authority);
            Objects.requireNonNull(commit);
        }
    }

    @FunctionalInterface
    public interface SloObservationControls {
        SloObservationControl resolve(SourceReplayMutation entry);
    }

    public record SloEventControl(
            com.nereusstream.delay.runtime.TargetSloObservationEventStore.Authority authority,
            TargetStoreBackend.CommitAuthority commit) {
        public SloEventControl {
            Objects.requireNonNull(authority);
            Objects.requireNonNull(commit);
        }
    }

    @FunctionalInterface
    public interface SloEvents {
        SloEventControl resolve(SourceReplayMutation entry);
    }

    public record SloWriterControl(
            PreparedControlOperation prepared,
            com.nereusstream.delay.runtime.TargetSloWriterEpochVerifier.Authority authority,
            TargetStoreBackend.CommitAuthority commit) {
        public SloWriterControl {
            Objects.requireNonNull(prepared);
            Objects.requireNonNull(authority);
            Objects.requireNonNull(commit);
        }
    }

    @FunctionalInterface
    public interface SloWriters {
        SloWriterControl resolve(SourceReplayMutation entry);
    }

    public record ParentCreditControl(
            PreparedControlOperation prepared,
            com.nereusstream.delay.runtime.TargetParentControlCreditVerifier.Authority authority,
            TargetStoreBackend.CommitAuthority commit) {
        public ParentCreditControl {
            Objects.requireNonNull(prepared);
            Objects.requireNonNull(authority);
            Objects.requireNonNull(commit);
        }
    }

    @FunctionalInterface
    public interface ParentCredits {
        ParentCreditControl resolve(SourceReplayMutation entry);
    }

    public record ScopeObligationControl(
            PreparedControlOperation prepared,
            com.nereusstream.delay.runtime.TargetScopeControlObligationVerifier.Authority authority,
            TargetStoreBackend.CommitAuthority commit) {
        public ScopeObligationControl {
            Objects.requireNonNull(prepared);
            Objects.requireNonNull(authority);
            Objects.requireNonNull(commit);
        }
    }

    @FunctionalInterface
    public interface ScopeObligations {
        ScopeObligationControl resolve(SourceReplayMutation entry);
    }

    public record ScopeFeeControl(TargetScopeFeeAuthority fees) {
        public ScopeFeeControl {
            Objects.requireNonNull(fees);
        }
    }

    @FunctionalInterface
    public interface ScopeFees {
        TargetScopeFeeAuthority resolve(SourceReplayMutation entry);
    }

    public record PayloadSummaryControl(
            PreparedControlOperation prepared,
            com.nereusstream.delay.runtime.TargetPayloadSummaryInitializationStore.Authority authority,
            TargetStoreBackend.CommitAuthority commit) {
        public PayloadSummaryControl {
            Objects.requireNonNull(prepared);
            Objects.requireNonNull(authority);
            Objects.requireNonNull(commit);
        }
    }

    public record MigrationControl(
            PreparedControlOperation prepared,
            com.nereusstream.delay.runtime.TargetMigrationStore.Authority authority,
            com.nereusstream.delay.protocol.TargetMigrationCustodyGuard.SettlementAuthority settlement,
            com.nereusstream.delay.runtime.TargetMigrationImporter.Limits importLimits,
            TargetStoreBackend.CommitAuthority commit,
            com.nereusstream.delay.runtime.TargetMigrationRetirementStore.OriginalInputs retirement,
            MigrationArchiveInputs archive) {
        public MigrationControl {
            Objects.requireNonNull(prepared);
            Objects.requireNonNull(authority);
            Objects.requireNonNull(importLimits);
            Objects.requireNonNull(commit);
            if (prepared.request().branch()
                            instanceof com.nereusstream.delay.protocol.TargetMigrationRetirementIntentRequest
                    || prepared.request().branch()
                            instanceof com.nereusstream.delay.protocol.TargetMigrationRetirementConfirmRequest) {
                Objects.requireNonNull(retirement, "actual original old-domain retirement authority");
            } else if (prepared.request().branch()
                    instanceof com.nereusstream.delay.protocol.TargetMigrationArchiveRequest) {
                Objects.requireNonNull(archive, "actual original archive copy/takeover inputs");
            } else {
                Objects.requireNonNull(settlement);
            }
        }

        public MigrationControl(
                PreparedControlOperation prepared,
                com.nereusstream.delay.runtime.TargetMigrationStore.Authority authority,
                com.nereusstream.delay.protocol.TargetMigrationCustodyGuard.SettlementAuthority settlement,
                com.nereusstream.delay.runtime.TargetMigrationImporter.Limits importLimits,
                TargetStoreBackend.CommitAuthority commit,
                com.nereusstream.delay.runtime.TargetMigrationRetirementStore.OriginalInputs retirement) {
            this(prepared, authority, settlement, importLimits, commit, retirement, null);
        }

        public MigrationControl(
                PreparedControlOperation prepared,
                com.nereusstream.delay.runtime.TargetMigrationStore.Authority authority,
                com.nereusstream.delay.protocol.TargetMigrationCustodyGuard.SettlementAuthority settlement,
                com.nereusstream.delay.runtime.TargetMigrationImporter.Limits importLimits,
                TargetStoreBackend.CommitAuthority commit) {
            this(prepared, authority, settlement, importLimits, commit, null, null);
        }
    }

    public record MigrationArchiveInputs(
            com.nereusstream.delay.runtime.TargetMigrationArchivePreparation.PreparedBatch copy,
            com.nereusstream.delay.runtime.TargetMigrationArchivePreparation.PreparedTakeover takeover,
            com.nereusstream.delay.store.TargetMigrationArchiveReceived received,
            com.nereusstream.delay.runtime.TargetMigrationArchiveStore.OriginalInputs original) {
        public MigrationArchiveInputs {
            Objects.requireNonNull(original, "actual original archive management protection/payment");
        }
    }

    @FunctionalInterface
    public interface MigrationControls {
        MigrationControl resolve(SourceReplayMutation entry);
    }

    public record ChannelControl(
            PreparedControlOperation prepared,
            com.nereusstream.delay.runtime.TargetChannelControlVerifier.Authority authority,
            TargetStoreBackend.CommitAuthority commit) {
        public ChannelControl {
            Objects.requireNonNull(prepared, "prepared");
            Objects.requireNonNull(authority, "authority");
            Objects.requireNonNull(commit, "commit");
        }
    }

    @FunctionalInterface
    public interface ChannelControls {
        ChannelControl resolve(SourceReplayMutation entry);
    }

    public record CommandControl(
            TargetCommandStore.Policy policy,
            TargetCommandStore.CancellationControls cancellations,
            com.nereusstream.delay.runtime.TargetReservationControls.Authority reservationControls,
            TargetCommandStore.Schedules schedules,
            TargetCommandStore.PayloadProofControls payloadProofs,
            com.nereusstream.delay.runtime.TargetSloObservationSamples.Authority samples,
            TargetStoreBackend.CommitAuthority commit) {
        public CommandControl(
                TargetCommandStore.Policy policy,
                TargetCommandStore.CancellationControls cancellations,
                TargetReservationControls.Authority reservations,
                TargetCommandStore.Schedules schedules,
                TargetCommandStore.PayloadProofControls payloadProofs,
                TargetStoreBackend.CommitAuthority commit) {
            this(
                    policy,
                    cancellations,
                    reservations,
                    schedules,
                    payloadProofs,
                    com.nereusstream.delay.runtime.TargetSloObservationSamples.UNAVAILABLE,
                    commit);
        }

        public CommandControl {
            Objects.requireNonNull(policy, "policy");
            Objects.requireNonNull(cancellations, "cancellations");
            Objects.requireNonNull(reservationControls, "reservationControls");
            Objects.requireNonNull(schedules, "schedules");
            Objects.requireNonNull(payloadProofs, "payloadProofs");
            Objects.requireNonNull(samples, "samples");
            Objects.requireNonNull(commit, "commit");
        }
    }

    @FunctionalInterface
    public interface Commands {
        CommandControl resolve(SourceReplayRecord entry);
    }

    /** External resource/Control snapshots remain mandatory; local ownership checks cannot substitute for them. */
    public record Authorities(
            OxiaOwnerLeaseStore leases,
            SourceReplaySuccessor successor,
            GrantControls grants,
            Fences fences,
            ExpiryControls expiries,
            Closes closes,
            MembershipControls membershipControls,
            TargetStoreBackend.CommitAuthority duplicateWrites,
            TargetStoreBackend.ReadAuthority reads,
            Commands commands,
            NativePolicyControls nativePolicyControls,
            TargetAdmissions admissions,
            TargetOutcomes outcomes,
            ChannelControls channelControls,
            TargetRetirements retirements,
            ProtocolActivations protocolActivations,
            TargetReclaims reclaims,
            SloObservationControls sloObservations,
            SloEvents sloEvents,
            SloWriters sloWriters,
            ParentCredits parentCredits,
            ScopeObligations scopeObligations,
            ScopeFees scopeFees,
            MigrationControls migrations) {
        public Authorities(
                OxiaOwnerLeaseStore leases,
                SourceReplaySuccessor successor,
                GrantControls grants,
                Fences fences,
                ExpiryControls expiries,
                Closes closes,
                MembershipControls membershipControls,
                TargetStoreBackend.CommitAuthority duplicateWrites,
                TargetStoreBackend.ReadAuthority reads,
                Commands commands,
                NativePolicyControls nativePolicyControls,
                TargetAdmissions admissions,
                TargetOutcomes outcomes,
                ChannelControls channelControls,
                TargetRetirements retirements,
                ProtocolActivations protocolActivations,
                TargetReclaims reclaims,
                SloObservationControls sloObservations,
                SloEvents sloEvents,
                SloWriters sloWriters,
                ParentCredits parentCredits,
                ScopeObligations scopeObligations,
                ScopeFees scopeFees) {
            this(
                    leases,
                    successor,
                    grants,
                    fences,
                    expiries,
                    closes,
                    membershipControls,
                    duplicateWrites,
                    reads,
                    commands,
                    nativePolicyControls,
                    admissions,
                    outcomes,
                    channelControls,
                    retirements,
                    protocolActivations,
                    reclaims,
                    sloObservations,
                    sloEvents,
                    sloWriters,
                    parentCredits,
                    scopeObligations,
                    scopeFees,
                    entry -> {
                        throw new TargetSourceAuthorityPreparation.Required();
                    });
        }

        public Authorities withMigrations(MigrationControls selected) {
            return new Authorities(
                    leases,
                    successor,
                    grants,
                    fences,
                    expiries,
                    closes,
                    membershipControls,
                    duplicateWrites,
                    reads,
                    commands,
                    nativePolicyControls,
                    admissions,
                    outcomes,
                    channelControls,
                    retirements,
                    protocolActivations,
                    reclaims,
                    sloObservations,
                    sloEvents,
                    sloWriters,
                    parentCredits,
                    scopeObligations,
                    scopeFees,
                    Objects.requireNonNull(selected));
        }

        public Authorities(
                OxiaOwnerLeaseStore leases,
                SourceReplaySuccessor successor,
                GrantControls grants,
                Fences fences,
                ExpiryControls expiries,
                Closes closes,
                MembershipControls memberships,
                TargetStoreBackend.CommitAuthority writes,
                TargetStoreBackend.ReadAuthority reads,
                Commands commands,
                NativePolicyControls nativePolicies,
                TargetAdmissions admissions,
                TargetOutcomes outcomes,
                ChannelControls channels,
                TargetRetirements retirements,
                ProtocolActivations activations,
                TargetReclaims reclaims,
                SloObservationControls sloObservations,
                SloEvents sloEvents,
                SloWriters sloWriters,
                ParentCredits parentCredits,
                ScopeObligations scopeObligations) {
            this(
                    leases,
                    successor,
                    grants,
                    fences,
                    expiries,
                    closes,
                    memberships,
                    writes,
                    reads,
                    commands,
                    nativePolicies,
                    admissions,
                    outcomes,
                    channels,
                    retirements,
                    activations,
                    reclaims,
                    sloObservations,
                    sloEvents,
                    sloWriters,
                    parentCredits,
                    scopeObligations,
                    entry -> {
                        throw new TargetSourceAuthorityPreparation.Required(
                                TargetSourceAuthorityPreparation.Family.SCOPE_FEES);
                    });
        }

        public Authorities(
                OxiaOwnerLeaseStore leases,
                SourceReplaySuccessor successor,
                GrantControls grants,
                Fences fences,
                ExpiryControls expiries,
                Closes closes,
                MembershipControls memberships,
                TargetStoreBackend.CommitAuthority writes,
                TargetStoreBackend.ReadAuthority reads,
                Commands commands,
                NativePolicyControls nativePolicies,
                TargetAdmissions admissions,
                TargetOutcomes outcomes,
                ChannelControls channels,
                TargetRetirements retirements,
                ProtocolActivations activations,
                TargetReclaims reclaims,
                SloObservationControls sloObservations,
                SloEvents sloEvents,
                SloWriters sloWriters,
                ParentCredits parentCredits) {
            this(
                    leases,
                    successor,
                    grants,
                    fences,
                    expiries,
                    closes,
                    memberships,
                    writes,
                    reads,
                    commands,
                    nativePolicies,
                    admissions,
                    outcomes,
                    channels,
                    retirements,
                    activations,
                    reclaims,
                    sloObservations,
                    sloEvents,
                    sloWriters,
                    parentCredits,
                    entry -> {
                        throw new TargetSourceAuthorityPreparation.Required();
                    });
        }

        public Authorities(
                OxiaOwnerLeaseStore leases,
                SourceReplaySuccessor successor,
                GrantControls grants,
                Fences fences,
                ExpiryControls expiries,
                Closes closes,
                MembershipControls memberships,
                TargetStoreBackend.CommitAuthority writes,
                TargetStoreBackend.ReadAuthority reads,
                Commands commands,
                NativePolicyControls nativePolicies,
                TargetAdmissions admissions,
                TargetOutcomes outcomes,
                ChannelControls channels,
                TargetRetirements retirements,
                ProtocolActivations activations,
                TargetReclaims reclaims,
                SloObservationControls sloObservations,
                SloEvents sloEvents,
                SloWriters sloWriters) {
            this(
                    leases,
                    successor,
                    grants,
                    fences,
                    expiries,
                    closes,
                    memberships,
                    writes,
                    reads,
                    commands,
                    nativePolicies,
                    admissions,
                    outcomes,
                    channels,
                    retirements,
                    activations,
                    reclaims,
                    sloObservations,
                    sloEvents,
                    sloWriters,
                    entry -> {
                        throw new TargetSourceAuthorityPreparation.Required();
                    });
        }

        public Authorities(
                OxiaOwnerLeaseStore leases,
                SourceReplaySuccessor successor,
                GrantControls grants,
                Fences fences,
                ExpiryControls expiries,
                Closes closes,
                MembershipControls membershipControls,
                TargetStoreBackend.CommitAuthority duplicateWrites,
                TargetStoreBackend.ReadAuthority reads,
                Commands commands,
                NativePolicyControls nativePolicyControls,
                TargetAdmissions admissions,
                TargetOutcomes outcomes,
                ChannelControls channelControls,
                TargetRetirements retirements,
                ProtocolActivations protocolActivations,
                TargetReclaims reclaims,
                SloObservationControls sloObservations,
                SloEvents sloEvents) {
            this(
                    leases,
                    successor,
                    grants,
                    fences,
                    expiries,
                    closes,
                    membershipControls,
                    duplicateWrites,
                    reads,
                    commands,
                    nativePolicyControls,
                    admissions,
                    outcomes,
                    channelControls,
                    retirements,
                    protocolActivations,
                    reclaims,
                    sloObservations,
                    sloEvents,
                    entry -> {
                        throw new TargetSourceAuthorityPreparation.Required();
                    });
        }

        public Authorities(
                OxiaOwnerLeaseStore leases,
                SourceReplaySuccessor successor,
                GrantControls grants,
                Fences fences,
                ExpiryControls expiries,
                Closes closes,
                MembershipControls memberships,
                TargetStoreBackend.CommitAuthority writes,
                TargetStoreBackend.ReadAuthority reads,
                Commands commands,
                NativePolicyControls nativePolicies,
                TargetAdmissions admissions,
                TargetOutcomes outcomes,
                ChannelControls channels,
                TargetRetirements retirements,
                ProtocolActivations activations,
                TargetReclaims reclaims,
                SloObservationControls sloObservations) {
            this(
                    leases,
                    successor,
                    grants,
                    fences,
                    expiries,
                    closes,
                    memberships,
                    writes,
                    reads,
                    commands,
                    nativePolicies,
                    admissions,
                    outcomes,
                    channels,
                    retirements,
                    activations,
                    reclaims,
                    sloObservations,
                    entry -> {
                        throw new TargetSourceAuthorityPreparation.Required();
                    });
        }

        public Authorities(
                OxiaOwnerLeaseStore leases,
                SourceReplaySuccessor successor,
                GrantControls grants,
                Fences fences,
                ExpiryControls expiries,
                Closes closes,
                MembershipControls memberships,
                TargetStoreBackend.CommitAuthority writes,
                TargetStoreBackend.ReadAuthority reads,
                Commands commands,
                NativePolicyControls nativePolicies,
                TargetAdmissions admissions,
                TargetOutcomes outcomes,
                ChannelControls channels,
                TargetRetirements retirements,
                ProtocolActivations activations,
                TargetReclaims reclaims) {
            this(
                    leases,
                    successor,
                    grants,
                    fences,
                    expiries,
                    closes,
                    memberships,
                    writes,
                    reads,
                    commands,
                    nativePolicies,
                    admissions,
                    outcomes,
                    channels,
                    retirements,
                    activations,
                    reclaims,
                    entry -> {
                        throw new TargetSourceAuthorityPreparation.Required();
                    });
        }

        public Authorities(
                OxiaOwnerLeaseStore leases,
                SourceReplaySuccessor successor,
                GrantControls grants,
                Fences fences,
                ExpiryControls expiries,
                Closes closes,
                MembershipControls memberships,
                TargetStoreBackend.CommitAuthority writes,
                TargetStoreBackend.ReadAuthority reads,
                Commands commands,
                NativePolicyControls nativePolicies,
                TargetAdmissions admissions,
                TargetOutcomes outcomes,
                ChannelControls channels,
                TargetRetirements retirements,
                ProtocolActivations activations) {
            this(
                    leases,
                    successor,
                    grants,
                    fences,
                    expiries,
                    closes,
                    memberships,
                    writes,
                    reads,
                    commands,
                    nativePolicies,
                    admissions,
                    outcomes,
                    channels,
                    retirements,
                    activations,
                    entry -> {
                        throw new TargetSourceAuthorityPreparation.Required();
                    });
        }

        public Authorities(
                OxiaOwnerLeaseStore leases,
                SourceReplaySuccessor successor,
                GrantControls grants,
                Fences fences,
                ExpiryControls expiries,
                Closes closes,
                MembershipControls memberships,
                TargetStoreBackend.CommitAuthority writes,
                TargetStoreBackend.ReadAuthority reads,
                Commands commands,
                NativePolicyControls nativePolicies,
                TargetAdmissions admissions,
                TargetOutcomes outcomes,
                ChannelControls channels,
                TargetRetirements retirements) {
            this(
                    leases,
                    successor,
                    grants,
                    fences,
                    expiries,
                    closes,
                    memberships,
                    writes,
                    reads,
                    commands,
                    nativePolicies,
                    admissions,
                    outcomes,
                    channels,
                    retirements,
                    entry -> {
                        throw new IllegalStateException("Target protocol activation authorities are not configured");
                    });
        }

        public Authorities(
                OxiaOwnerLeaseStore leases,
                SourceReplaySuccessor successor,
                GrantControls grants,
                Fences fences,
                ExpiryControls expiries,
                Closes closes,
                MembershipControls membershipControls,
                TargetStoreBackend.CommitAuthority duplicateWrites,
                TargetStoreBackend.ReadAuthority reads,
                Commands commands,
                NativePolicyControls nativePolicyControls,
                TargetAdmissions admissions,
                TargetOutcomes outcomes,
                ChannelControls channelControls) {
            this(
                    leases,
                    successor,
                    grants,
                    fences,
                    expiries,
                    closes,
                    membershipControls,
                    duplicateWrites,
                    reads,
                    commands,
                    nativePolicyControls,
                    admissions,
                    outcomes,
                    channelControls,
                    entry -> {
                        throw new IllegalStateException("Target evidence retirement authorities are not configured");
                    });
        }

        public Authorities(
                OxiaOwnerLeaseStore leases,
                SourceReplaySuccessor successor,
                GrantControls grants,
                Fences fences,
                ExpiryControls expiries,
                Closes closes,
                MembershipControls membershipControls,
                TargetStoreBackend.CommitAuthority duplicateWrites,
                TargetStoreBackend.ReadAuthority reads,
                Commands commands,
                NativePolicyControls nativePolicyControls,
                TargetAdmissions admissions,
                TargetOutcomes outcomes) {
            this(
                    leases,
                    successor,
                    grants,
                    fences,
                    expiries,
                    closes,
                    membershipControls,
                    duplicateWrites,
                    reads,
                    commands,
                    nativePolicyControls,
                    admissions,
                    outcomes,
                    entry -> {
                        throw new IllegalStateException("Target channel lifecycle authorities are not configured");
                    });
        }

        public Authorities withChannelControls(final ChannelControls selected) {
            return new Authorities(
                    leases,
                    successor,
                    grants,
                    fences,
                    expiries,
                    closes,
                    membershipControls,
                    duplicateWrites,
                    reads,
                    commands,
                    nativePolicyControls,
                    admissions,
                    outcomes,
                    Objects.requireNonNull(selected, "channelControls"),
                    retirements,
                    protocolActivations,
                    reclaims,
                    sloObservations,
                    sloEvents,
                    sloWriters,
                    parentCredits,
                    scopeObligations,
                    scopeFees,
                    migrations);
        }

        public Authorities withRetirements(final TargetRetirements selected) {
            return new Authorities(
                    leases,
                    successor,
                    grants,
                    fences,
                    expiries,
                    closes,
                    membershipControls,
                    duplicateWrites,
                    reads,
                    commands,
                    nativePolicyControls,
                    admissions,
                    outcomes,
                    channelControls,
                    Objects.requireNonNull(selected),
                    protocolActivations,
                    reclaims,
                    sloObservations,
                    sloEvents,
                    sloWriters,
                    parentCredits,
                    scopeObligations,
                    scopeFees,
                    migrations);
        }

        public Authorities withProtocolActivations(ProtocolActivations selected) {
            return new Authorities(
                    leases,
                    successor,
                    grants,
                    fences,
                    expiries,
                    closes,
                    membershipControls,
                    duplicateWrites,
                    reads,
                    commands,
                    nativePolicyControls,
                    admissions,
                    outcomes,
                    channelControls,
                    retirements,
                    Objects.requireNonNull(selected),
                    reclaims,
                    sloObservations,
                    sloEvents,
                    sloWriters,
                    parentCredits,
                    scopeObligations,
                    scopeFees,
                    migrations);
        }

        public Authorities withSuccessor(final SourceReplaySuccessor selected) {
            return new Authorities(
                    leases,
                    Objects.requireNonNull(selected),
                    grants,
                    fences,
                    expiries,
                    closes,
                    membershipControls,
                    duplicateWrites,
                    reads,
                    commands,
                    nativePolicyControls,
                    admissions,
                    outcomes,
                    channelControls,
                    retirements,
                    protocolActivations,
                    reclaims,
                    sloObservations,
                    sloEvents,
                    sloWriters,
                    parentCredits,
                    scopeObligations,
                    scopeFees,
                    migrations);
        }

        public Authorities withSloObservations(SloObservationControls selected) {
            return new Authorities(
                    leases,
                    successor,
                    grants,
                    fences,
                    expiries,
                    closes,
                    membershipControls,
                    duplicateWrites,
                    reads,
                    commands,
                    nativePolicyControls,
                    admissions,
                    outcomes,
                    channelControls,
                    retirements,
                    protocolActivations,
                    reclaims,
                    Objects.requireNonNull(selected),
                    sloEvents,
                    sloWriters,
                    parentCredits,
                    scopeObligations,
                    scopeFees,
                    migrations);
        }

        public Authorities withSloEvents(SloEvents selected) {
            return new Authorities(
                    leases,
                    successor,
                    grants,
                    fences,
                    expiries,
                    closes,
                    membershipControls,
                    duplicateWrites,
                    reads,
                    commands,
                    nativePolicyControls,
                    admissions,
                    outcomes,
                    channelControls,
                    retirements,
                    protocolActivations,
                    reclaims,
                    sloObservations,
                    Objects.requireNonNull(selected),
                    sloWriters,
                    parentCredits,
                    scopeObligations,
                    scopeFees,
                    migrations);
        }

        public Authorities withSloWriters(SloWriters selected) {
            return new Authorities(
                    leases,
                    successor,
                    grants,
                    fences,
                    expiries,
                    closes,
                    membershipControls,
                    duplicateWrites,
                    reads,
                    commands,
                    nativePolicyControls,
                    admissions,
                    outcomes,
                    channelControls,
                    retirements,
                    protocolActivations,
                    reclaims,
                    sloObservations,
                    sloEvents,
                    Objects.requireNonNull(selected),
                    parentCredits,
                    scopeObligations,
                    scopeFees,
                    migrations);
        }

        public Authorities withParentCredits(ParentCredits selected) {
            return new Authorities(
                    leases,
                    successor,
                    grants,
                    fences,
                    expiries,
                    closes,
                    membershipControls,
                    duplicateWrites,
                    reads,
                    commands,
                    nativePolicyControls,
                    admissions,
                    outcomes,
                    channelControls,
                    retirements,
                    protocolActivations,
                    reclaims,
                    sloObservations,
                    sloEvents,
                    sloWriters,
                    Objects.requireNonNull(selected),
                    scopeObligations,
                    scopeFees,
                    migrations);
        }

        public Authorities withScopeObligations(ScopeObligations selected) {
            return new Authorities(
                    leases,
                    successor,
                    grants,
                    fences,
                    expiries,
                    closes,
                    membershipControls,
                    duplicateWrites,
                    reads,
                    commands,
                    nativePolicyControls,
                    admissions,
                    outcomes,
                    channelControls,
                    retirements,
                    protocolActivations,
                    reclaims,
                    sloObservations,
                    sloEvents,
                    sloWriters,
                    parentCredits,
                    Objects.requireNonNull(selected),
                    scopeFees,
                    migrations);
        }

        public Authorities withScopeFees(ScopeFees selected) {
            return new Authorities(
                    leases,
                    successor,
                    grants,
                    fences,
                    expiries,
                    closes,
                    membershipControls,
                    duplicateWrites,
                    reads,
                    commands,
                    nativePolicyControls,
                    admissions,
                    outcomes,
                    channelControls,
                    retirements,
                    protocolActivations,
                    reclaims,
                    sloObservations,
                    sloEvents,
                    sloWriters,
                    parentCredits,
                    scopeObligations,
                    Objects.requireNonNull(selected),
                    migrations);
        }

        public Authorities(
                final OxiaOwnerLeaseStore leases,
                final SourceReplaySuccessor successor,
                final GrantControls grants,
                final Fences fences,
                final ExpiryControls expiries,
                final Closes closes,
                final MembershipControls membershipControls,
                final TargetStoreBackend.CommitAuthority duplicateWrites,
                final TargetStoreBackend.ReadAuthority reads,
                final Commands commands) {
            this(
                    leases,
                    successor,
                    grants,
                    fences,
                    expiries,
                    closes,
                    membershipControls,
                    duplicateWrites,
                    reads,
                    commands,
                    entry -> {
                        throw new IllegalStateException("Target Native policy Control authorities are not configured");
                    },
                    entry -> {
                        throw new IllegalStateException("Target Publish Admission authorities are not configured");
                    },
                    entry -> {
                        throw new IllegalStateException("Target Publish Outcome authorities are not configured");
                    });
        }

        public Authorities(
                final OxiaOwnerLeaseStore leases,
                final SourceReplaySuccessor successor,
                final GrantControls grants,
                final Fences fences,
                final ExpiryControls expiries,
                final Closes closes,
                final MembershipControls membershipControls,
                final TargetStoreBackend.CommitAuthority duplicateWrites,
                final TargetStoreBackend.ReadAuthority reads,
                final Commands commands,
                final NativePolicyControls nativePolicyControls) {
            this(
                    leases,
                    successor,
                    grants,
                    fences,
                    expiries,
                    closes,
                    membershipControls,
                    duplicateWrites,
                    reads,
                    commands,
                    nativePolicyControls,
                    entry -> {
                        throw new IllegalStateException("Target Publish Admission authorities are not configured");
                    },
                    entry -> {
                        throw new IllegalStateException("Target Publish Outcome authorities are not configured");
                    });
        }

        public Authorities(
                final OxiaOwnerLeaseStore leases,
                final SourceReplaySuccessor successor,
                final GrantControls grants,
                final Fences fences,
                final ExpiryControls expiries,
                final Closes closes,
                final MembershipControls membershipControls,
                final TargetStoreBackend.CommitAuthority duplicateWrites,
                final TargetStoreBackend.ReadAuthority reads,
                final Commands commands,
                final NativePolicyControls nativePolicyControls,
                final TargetAdmissions admissions) {
            this(
                    leases,
                    successor,
                    grants,
                    fences,
                    expiries,
                    closes,
                    membershipControls,
                    duplicateWrites,
                    reads,
                    commands,
                    nativePolicyControls,
                    admissions,
                    entry -> {
                        throw new IllegalStateException("Target Publish Outcome authorities are not configured");
                    });
        }

        public Authorities {
            Objects.requireNonNull(protocolActivations, "protocolActivations");
            Objects.requireNonNull(leases, "leases");
            Objects.requireNonNull(successor, "successor");
            Objects.requireNonNull(grants, "grants");
            Objects.requireNonNull(fences, "fences");
            Objects.requireNonNull(expiries, "expiries");
            Objects.requireNonNull(closes, "closes");
            Objects.requireNonNull(membershipControls, "membershipControls");
            Objects.requireNonNull(duplicateWrites, "duplicateWrites");
            Objects.requireNonNull(reads, "reads");
            Objects.requireNonNull(commands, "commands");
            Objects.requireNonNull(nativePolicyControls, "nativePolicyControls");
            Objects.requireNonNull(admissions, "admissions");
            Objects.requireNonNull(outcomes, "outcomes");
            Objects.requireNonNull(channelControls, "channelControls");
            Objects.requireNonNull(retirements, "retirements");
            Objects.requireNonNull(protocolActivations, "protocolActivations");
            Objects.requireNonNull(reclaims, "reclaims");
            Objects.requireNonNull(sloObservations, "sloObservations");
            Objects.requireNonNull(sloEvents, "sloEvents");
            Objects.requireNonNull(sloWriters, "sloWriters");
            Objects.requireNonNull(parentCredits, "parentCredits");
            Objects.requireNonNull(scopeObligations, "scopeObligations");
            Objects.requireNonNull(scopeFees, "scopeFees");
            Objects.requireNonNull(migrations, "migrations");
        }
    }

    private final ShardStore store;
    private final TargetStoreBackend backend;
    private final StoreMetadata metadata;
    private final TargetQuotaScope scope;
    private final byte[] lineage;
    private final TargetQuotaGrantStore grants;
    private final TargetPublishAdmissionStore targetAdmissions;
    private final TargetPublishRecoveryDiscovery publishRecoveryDiscovery;
    private final com.nereusstream.delay.runtime.TargetResourceReclaimDiscovery reclaimDiscovery;
    private final TargetPublishOutcomeStore targetOutcomes;
    private final TargetTimeFenceStore fences;
    private final TargetExpiryDiscoveryStore expiryDiscovery;
    private final TargetExpireGenerationStore expiries;
    private final TargetCloseStore closes;
    private final TargetMembershipControlStore membershipControls;
    private final TargetNativePolicyControlStore nativePolicyControls;
    private final com.nereusstream.delay.runtime.TargetChannelControlStore channelControls;
    private final TargetSystemReplayStore replay;
    private final TargetCommandReplayStore commandReplay;
    private final TargetCommandStore commands;
    private final TargetQueueHeadCache targetQueueHeadCache = new TargetQueueHeadCache();
    private final SourceAssignment assignment;
    private final Authorities authorities;
    private final Limits limits;
    private final LongSupplier monotonicClock;
    /** Only the executing Source action shares this window; unrelated I/O threads keep their own checks. */
    private final ThreadLocal<BoundedReadBudget> sourceActionBudget = new ThreadLocal<>();

    private BoundedReadBudget envelopeRetryBudget;
    private TargetStoreBackend.SourceOperationEnvelopeRequired operationEnvelopeRequest;
    private volatile boolean serviceEnvelopeVerified;
    private final boolean recoveryOnly;
    private final Runnable recoveryProtection;
    private volatile TargetOwnerRecoveryCoordinator.LocalRecoveryProtection recoveryLocalProtection;
    private final TargetStoreBootstrap.Initialized sloInitialization;
    private final TargetStoreBootstrap.Reopened sloReopening;
    private volatile TargetOwnerRecoveryCoordinator.SloRecoveryQualification recoveredSloQualification;
    private boolean recoveredSloQualificationBound;
    // Store-read guards revalidate ownership while holding the Store monitor; keep this lock free of Store access.
    private final Object ownerStateLock = new Object();
    private WorkClassExecutionRegistry workClasses;
    private TargetReservationGcRuntime maintenanceRuntime;
    private volatile TargetResourceReclaimMaintenance resourceReclaimMaintenance;

    void registerResourceReclaimMaintenance(TargetResourceReclaimMaintenance original) {
        if (resourceReclaimMaintenance != null) {
            throw new IllegalStateException("Source already has its original Native GC owner");
        }
        resourceReclaimMaintenance = Objects.requireNonNull(original);
    }

    private volatile OwnerLease lease;
    private volatile boolean fenced;
    private volatile long lastOwnerTime = -1;
    private volatile TargetSourceAuthorityPreparation authorityPreparation;
    private volatile com.nereusstream.delay.runtime.TargetSloWriterOrigin writerOrigin;
    private volatile com.nereusstream.delay.runtime.TargetSloWriterOrigin.PreparationRequired writerPreparationRequest;
    private volatile com.nereusstream.delay.runtime.TargetMigrationArchivePreparation.TailPreparationRequired
            archiveTailRequest;

    private record ArchiveActivation(
            SourceReplayEntry entry,
            com.nereusstream.delay.protocol.TargetMigrationArchiveRequest request,
            com.nereusstream.delay.store.TargetMigrationArchiveReceived received,
            LongSupplier clock) {}

    private volatile ArchiveActivation archiveActivation;
    private volatile TargetPayloadSummaryLegacyPrefix payloadSummaryLegacyPrefix;

    synchronized void configurePayloadSummaryLegacyPrefix(TargetPayloadSummaryLegacyPrefix original) {
        if (!recoveryOnly || sourceSubmissionStarted || payloadSummaryLegacyPrefix != null) {
            throw new IllegalStateException(
                    "finite old payload prefix belongs only to original pre-submission controlled recovery");
        }
        Objects.requireNonNull(original).bind(this, store, scope, lineage, assignment, lease);
        payloadSummaryLegacyPrefix = original;
    }

    private TargetPayloadSummaryLegacyPrefix.EventPermit legacyEvent(SourceReplayEntry entry) {
        final var original = payloadSummaryLegacyPrefix;
        return original == null ? null : original.permit(this, entry);
    }

    void requirePayloadSummaryPrefixLocal(TargetPayloadSummaryLegacyPrefix original, OwnerLease owner, long now) {
        final var current = lease;
        if (payloadSummaryLegacyPrefix != original
                || !recoveryOnly
                || fenced
                || !current.sameIdentity(owner)
                || current.state() != ShardLifecycleState.CATCHING_UP
                || store.nativeExposureFenceRaised()
                || store.localOpenedOwnerEpoch() != current.ownerEpoch()) {
            throw new IllegalStateException("finite payload prefix lost its actual local recovery Owner/Store");
        }
        synchronized (ownerStateLock) {
            if (fenced || now < lastOwnerTime || !lease.sameIdentity(owner) || !lease.validAt(now)) {
                throw new IllegalStateException("finite payload prefix local Owner expired or changed");
            }
            lastOwnerTime = now;
        }
    }

    private boolean authorityRefresh;
    private TargetSourceAuthorityPreparation.Family authorityRefreshFamily;
    private SourceReplaySuccessor activeSourceSuccessor;
    private boolean sourceSubmissionStarted;
    private TargetWorkerRecoverySource recoveryReader;
    private SourcePosition recoveryReaderCut;
    private volatile TargetMigrationCompatibilityRuntime migrationCompatibility;

    synchronized void configureMigration(
            TargetMigrationCompatibilityRuntime original, TargetStoreBootstrap.RecoveryHistory history) {
        if (sourceSubmissionStarted || migrationCompatibility != null && migrationCompatibility != original) {
            throw new IllegalStateException("migration compatibility must bind before original Source submission");
        }
        Objects.requireNonNull(original).bind(this, store, history);
        migrationCompatibility = original;
    }

    void requireMigrationLocalCurrent() {
        final var current = lease;
        if (fenced
                || store.isCloseStarted()
                || store.runtimeMetadata().lastOpenedOwnerEpoch() != current.ownerEpoch()
                || recoveryOnly && current.state() != ShardLifecycleState.CATCHING_UP
                || !recoveryOnly && current.state() != ShardLifecycleState.ACTIVE_FOR_COMMANDS) {
            throw new IllegalStateException("migration compatibility lost its actual local Source Owner/Store");
        }
    }

    /** Only the original protected recovery can qualify a reopened active Source for E4 work. */
    synchronized void bindRecoveredSloQualification(TargetOwnerRecoveryCoordinator.SloRecoveryQualification proof) {
        if (recoveryOnly
                || sloInitialization != null
                || sloReopening == null
                || fenced
                || sourceSubmissionStarted
                || recoveredSloQualificationBound) {
            throw new IllegalStateException("SLO recovery qualification binds once before reopened active Source work");
        }
        if (proof != null) {
            proof.requireRuntimeBinding(sloReopening, store, assignment, lease);
            proof.requireCurrent();
        }
        recoveredSloQualification = proof;
        recoveredSloQualificationBound = true;
    }

    boolean sloScopeQualified() {
        if (sloInitialization != null || recoveryOnly) {
            return true;
        }
        final var proof = recoveredSloQualification;
        if (proof == null) {
            return false;
        }
        proof.requireScope(store, scope, lineage, assignment, lease);
        proof.requireCurrent();
        return true;
    }

    /** Stage configuration and newly supplied Control material never replace original recovery qualification. */
    void requireSloScopeQualified() {
        if (!sloScopeQualified()) {
            throw new TargetSourceAuthorityPreparation.InputUnavailable(
                    "reopened Target SLO scope requires original protected recovery qualification");
        }
    }

    synchronized void bindRecoveryReader(TargetWorkerRecoverySource source, SourcePosition cut) {
        if (!recoveryOnly || fenced || sourceSubmissionStarted || recoveryReader != null) {
            throw new IllegalStateException("independent reader binds only before original Target recovery work");
        }
        source.requireReaderBinding(assignment, cut);
        recoveryReader = source;
        recoveryReaderCut = Objects.requireNonNull(cut);
    }

    synchronized void bindActiveSourceSuccessor(java.util.function.Supplier<SourceReplaySuccessor> actual) {
        if (recoveryOnly || fenced || sourceSubmissionStarted || activeSourceSuccessor != null) {
            throw new IllegalStateException("active Source successor must bind once before original Source work");
        }
        activeSourceSuccessor =
                Objects.requireNonNull(Objects.requireNonNull(actual).get());
    }

    /** Installs the root's complete content/history graph before this runtime can submit Source work. */
    public synchronized void configureAuthorityPreparation(
            TargetSourceAuthorityPreparation selected, LongSupplier clock) {
        configureAuthorityPreparation(selected, clock, null);
    }

    private volatile com.nereusstream.delay.store.RecoveryCatalogAuthority originalEvidenceCatalog;

    public synchronized void configureAuthorityPreparation(
            TargetSourceAuthorityPreparation selected,
            LongSupplier clock,
            com.nereusstream.delay.store.RecoveryCatalogAuthority catalog) {
        if (authorityPreparation != null || fenced) {
            throw new IllegalStateException("Source preparation is already configured or fenced");
        }
        Objects.requireNonNull(clock, "ownerClock");
        Objects.requireNonNull(selected)
                .bind(
                        authorities,
                        () -> {
                            if (recoveryOnly) {
                                recoveryProtection.run();
                            }
                            synchronized (ownerStateLock) {
                                final long now = clock.getAsLong();
                                final boolean wrongState = recoveryOnly
                                        ? lease.state() != ShardLifecycleState.ACQUIRING
                                                && lease.state() != ShardLifecycleState.CATCHING_UP
                                                && lease.state() != ShardLifecycleState.ACTIVE_FOR_COMMANDS
                                        : lease.state() != ShardLifecycleState.ACTIVE_FOR_COMMANDS;
                                if (fenced
                                        || store.isCloseStarted()
                                        || now < lastOwnerTime
                                        || !lease.validAt(now)
                                        || store.runtimeMetadata().lastOpenedOwnerEpoch() != lease.ownerEpoch()
                                        || wrongState) {
                                    throw new IllegalStateException(
                                            "Source preparation lost its original local Owner/Store");
                                }
                            }
                        },
                        this,
                        clock);
        originalEvidenceCatalog = catalog;
        final var planInputs = selected.sourcePlanInputs();
        if (planInputs != null) {
            backend.bindSourceOperationEnvelope(planInputs);
            planInputs.bindSourceRuntime(this);
        }
        authorityPreparation = selected;
    }

    synchronized void bindOriginalEvidenceCatalog(
            com.nereusstream.delay.store.OxiaSyncCheckpointPublicationBackend catalog) {
        if (originalEvidenceCatalog != null && originalEvidenceCatalog != catalog) {
            if (!(originalEvidenceCatalog
                    instanceof com.nereusstream.delay.store.OxiaSyncCheckpointPublicationBackend previous)) {
                throw new IllegalStateException("original Source recovery publication authority is not managed");
            }
            previous.requireSameOriginalEvidenceAuthority(catalog);
        } else {
            originalEvidenceCatalog = Objects.requireNonNull(catalog);
        }
    }
    /** Installs only the actual Store's bounded kernel; every prefix still needs its independent original paid loan. */
    public synchronized com.nereusstream.delay.runtime.TargetSloWriterOrigin configureWriterOrigin(
            com.nereusstream.delay.runtime.TargetSloWriterOrigin.Limits originalLimits,
            OwnerIdentity actualOwner,
            LongSupplier clock) {
        if (writerOrigin != null) {
            throw new IllegalStateException("Source already owns its actual writer origin");
        }
        Objects.requireNonNull(clock);
        Objects.requireNonNull(actualOwner);
        requireOwner(clock);
        if (actualOwner.ownerEpoch() != lease.ownerEpoch()
                || !Bytes.constantTimeEquals(actualOwner.leaseFencingDigest(), lease.leaseToken())) {
            throw new IllegalStateException("writer origin changed its actual Source Owner");
        }
        final var original = lease;
        final Runnable local = () -> {
            final var current = lease;
            final long now = clock.getAsLong();
            if (fenced
                    || store.closeFenceRaised()
                    || current == null
                    || !current.sameIdentity(original)
                    || now < lastOwnerTime
                    || !current.validAt(now)
                    || (recoveryOnly
                            ? current.state() != ShardLifecycleState.ACQUIRING
                                    && current.state() != ShardLifecycleState.CATCHING_UP
                            : current.state() != ShardLifecycleState.ACTIVE_FOR_COMMANDS)) {
                throw new IllegalStateException("writer origin lost its actual Source Owner/Store");
            }
        };
        final var selected = new com.nereusstream.delay.runtime.TargetSloWriterOrigin(
                store,
                backend,
                scope,
                lineage,
                actualOwner,
                local,
                Objects.requireNonNull(originalLimits),
                monotonicClock);
        backend.installWriterOrigin(selected);
        writerOrigin = selected;
        return selected;
    }

    com.nereusstream.delay.runtime.TargetSloWriterOrigin.Preparation beginWriterPreparation(
            SourceReplayEntry original,
            com.nereusstream.delay.runtime.TargetSloWriterOrigin.PreparationRequired requested,
            com.nereusstream.delay.runtime.TargetSloWriterOrigin.Protection protection,
            LongSupplier clock) {
        requireWriterPrelude(original, requested, clock);
        final var kernel = Objects.requireNonNull(writerOrigin, "actual Source writer kernel");
        return kernel.prepare(requested, protection, reads(original, clock));
    }

    void requireWriterPrelude(
            SourceReplayEntry original,
            com.nereusstream.delay.runtime.TargetSloWriterOrigin.PreparationRequired requested,
            LongSupplier clock) {
        authorityPreparation.requireOriginalEntry(original);
        requireOwner(clock);
        if (requested.origin() != writerOrigin) {
            throw new IllegalStateException("writer request changed its actual Store kernel");
        }
        requested.origin().requireStore(store);
    }

    WorkClassExecutionRegistry preparationClasses() {
        return Objects.requireNonNull(workClasses, "original Source WorkClass registry");
    }

    long preparationTaskBytes(SourceReplayEntry original, long heldBytes) {
        if (heldBytes < 0) {
            throw new IllegalArgumentException("original Source held input bytes are negative");
        }
        final int frame = original instanceof SourceReplayRecord command
                ? com.nereusstream.delay.protocol.CommandCodec.encodeFrame(command.command()).length
                : ((SourceReplayMutation) original).mutation().encodeFrame().length;
        return Math.addExact(heldBytes, Math.addExact(frame, original.position().canonicalBytes().length));
    }

    com.nereusstream.delay.runtime.TargetMigrationArchiveStore.AppliedTakeover readCommittedArchiveTakeover(
            SourceReplayEntry actual,
            com.nereusstream.delay.protocol.TargetMigrationArchiveRequest request,
            LongSupplier clock) {
        final var budget =
                new BoundedReadBudget(limits.records(), limits.bytes(), limits.elapsedNanos(), monotonicClock);
        final var read = backend.prepareRead(budget, reader -> {
            if (reader.source() == null
                    || !Arrays.equals(
                            reader.source().canonicalBytes(), actual.position().canonicalBytes())) {
                throw new IllegalStateException("archive activation is not the actual committed Source frontier");
            }
            final var root = com.nereusstream.delay.runtime.TargetMigrationStore.requireActivated(
                    reader,
                    java.util.List.of(),
                    scope,
                    lineage,
                    reader.aggregate().mutation());
            final var retirement =
                    Objects.requireNonNull(com.nereusstream.delay.runtime.TargetMigrationRetirementStore.selected(
                            reader,
                            java.util.List.of(),
                            root,
                            reader.aggregate().mutation()));
            request.requireRetirement(root, retirement);
            return root.plan();
        });
        final var plan = backend.completeRead(read, reads(actual, clock));
        final var takeover = Objects.requireNonNull(
                com.nereusstream.delay.runtime.TargetMigrationArchiveStore.readAppliedTakeover(
                        backend, scope, lineage, plan, budget, reads(actual, clock)),
                "actual committed archive takeover");
        if (!takeover.request().equals(request)
                || !Arrays.equals(
                        takeover.takeoverAt().source().canonicalBytes(),
                        actual.position().canonicalBytes())) {
            throw new IllegalStateException("archive activation changed its original exact Source takeover");
        }
        return takeover;
    }

    ConfirmationRead confirmationRead(SourceReplayEntry entry, LongSupplier clock) {
        return entry instanceof SourceReplayMutation mutation
                        && mutation.mutation().type() == SystemMutationType.RESOURCE_DELETE_CONFIRMED
                ? new ConfirmationRead(this, mutation, Objects.requireNonNull(clock))
                : null;
    }

    ReclaimRead reclaimRead(SourceReplayEntry entry, LongSupplier clock) {
        return entry instanceof SourceReplayMutation mutation
                        && (mutation.mutation().type() == SystemMutationType.TARGET_RESOURCE_RECLAIM
                                || mutation.mutation().type() == SystemMutationType.RESOURCE_RETIRE_INTENT
                                || mutation.mutation().type() == SystemMutationType.RESOURCE_DELETE_CONFIRMED)
                ? new ReclaimRead(this, mutation, Objects.requireNonNull(clock))
                : null;
    }
    /** Privately minted actual Source/Store/Owner context, including cold replay under a successor Owner. */
    public static final class ReclaimRead {
        private final TargetSourceApplyRuntime runtime;
        private final SourceReplayMutation entry;
        private final LongSupplier clock;

        private ReclaimRead(TargetSourceApplyRuntime runtime, SourceReplayMutation entry, LongSupplier clock) {
            this.runtime = runtime;
            this.entry = entry;
            this.clock = clock;
        }

        public SourceReplayMutation entry() {
            requireCurrent();
            return entry;
        }

        public void requireBackend(TargetStoreBackend backend) {
            requireCurrent();
            if (runtime.backend != backend) {
                throw new IllegalArgumentException("reclaim changed original Source Native Store");
            }
        }
        /**
         * Actual selected input and native read authority; the complete-flight capacity comes only from its held
         * admission.
         */
        public com.nereusstream.delay.runtime.TargetRetirementPreparation beginPreparation(
                com.nereusstream.delay.runtime.TargetRetirementPreparation.Protection protection) {
            requireCurrent();
            runtime.requireOwner(clock);
            final var result = com.nereusstream.delay.runtime.TargetRetirementPreparation.begin(
                    runtime.backend,
                    runtime.scope,
                    runtime.lineage,
                    entry.mutation(),
                    entry.position(),
                    runtime.reads(entry, clock),
                    Objects.requireNonNull(protection),
                    runtime.monotonicClock);
            requireCurrent();
            return result;
        }

        public boolean advancePreparation(com.nereusstream.delay.runtime.TargetRetirementPreparation original) {
            requireCurrent();
            runtime.requireOwner(clock);
            final boolean ready = original.advance(
                    new BoundedReadBudget(
                            runtime.limits.records(),
                            runtime.limits.bytes(),
                            runtime.limits.elapsedNanos(),
                            runtime.monotonicClock),
                    runtime.limits.records());
            requireCurrent();
            runtime.requireOwner(clock);
            return ready;
        }

        public com.nereusstream.delay.store.OxiaSyncCheckpointPublicationBackend catalog() {
            requireCurrent();
            if (!(runtime.originalEvidenceCatalog
                    instanceof com.nereusstream.delay.store.OxiaSyncCheckpointPublicationBackend actual)) {
                throw new TargetSourceAuthorityPreparation.InputUnavailable(
                        "original Native reclaim publication Catalog is unavailable");
            }
            return actual;
        }

        public void requireCurrent() {
            runtime.authorityPreparation.requireOriginalEntry(entry);
            synchronized (runtime.ownerStateLock) {
                final long now = clock.getAsLong();
                final var lease = runtime.lease;
                if (runtime.fenced
                        || runtime.store.isCloseStarted()
                        || now < runtime.lastOwnerTime
                        || !lease.validAt(now)
                        || runtime.store.runtimeMetadata().lastOpenedOwnerEpoch() != lease.ownerEpoch()
                        || lease.state()
                                != (runtime.recoveryOnly
                                        ? ShardLifecycleState.CATCHING_UP
                                        : ShardLifecycleState.ACTIVE_FOR_COMMANDS)) {
                    throw new IllegalStateException("original reclaim Source Owner/Store is no longer held");
                }
            }
        }

        public com.nereusstream.delay.runtime.TargetResourceReclaimStore.Protection protectUnused(
                java.util.List<com.nereusstream.delay.store.TargetCheckpointRootVerifier.AuthenticatedImage> images,
                long maximumBytes,
                Runnable originalHeld) {
            requireCurrent();
            if (com.nereusstream.delay.protocol.TargetResourceReclaimBody.decode(
                                    entry.mutation().canonicalBody())
                            .inlinePayloadRelease()
                    || com.nereusstream.delay.protocol.TargetResourceReclaimBody.decode(
                                    entry.mutation().canonicalBody())
                            .nativeRetainedReclaim()) {
                throw new IllegalArgumentException("unused protection entry cannot select inline capability");
            }
            return protectReclaim(images, maximumBytes, originalHeld);
        }

        public com.nereusstream.delay.runtime.TargetResourceReclaimStore.Protection protectReclaim(
                java.util.List<com.nereusstream.delay.store.TargetCheckpointRootVerifier.AuthenticatedImage> images,
                long maximumBytes,
                Runnable originalHeld) {
            requireCurrent();
            return com.nereusstream.delay.runtime.TargetResourceReclaimStore.Protection.collect(
                    this,
                    images,
                    new BoundedReadBudget(
                            runtime.limits.records(),
                            runtime.limits.bytes(),
                            runtime.limits.elapsedNanos(),
                            runtime.monotonicClock),
                    maximumBytes,
                    originalHeld);
        }

        public boolean matchesExpected() {
            return readNative(reader -> com.nereusstream.delay.runtime.TargetResourceReclaimStore.matchesExpected(
                    reader,
                    com.nereusstream.delay.protocol.TargetResourceReclaimBody.decode(
                            entry.mutation().canonicalBody())));
        }
        /** The original Native prefix must have replayed a newer Floor that still precedes this selected event. */
        public void requireReplayedFloor(com.nereusstream.delay.protocol.RecoveryFloorRef floor) {
            requireCurrent();
            if (!Arrays.equals(floor.recoveryLineageId(), runtime.lineage)
                    || !floor.appliedSourcePosition().shardId().equals(runtime.scope.shard())
                    || floor.appliedSourcePosition().compareTo(entry.position()) >= 0) {
                throw new IllegalArgumentException("replay Floor is not before the original Source event");
            }
            readNative(reader -> {
                if (reader.source() == null
                        || floor.appliedSourcePosition().compareTo(reader.source()) > 0
                        || floor.appliedSourcePosition().compareTo(reader.source()) == 0
                                && !floor.appliedSourcePosition().equals(reader.source())
                        || Long.compareUnsigned(floor.includedMutationSequence(), reader.sourceSequence()) > 0) {
                    throw new TargetSourceAuthorityPreparation.InputUnavailable(
                            "original Source prefix has not replayed the advanced Floor");
                }
                return Boolean.TRUE;
            });
        }

        public void requireClosedUnused(
                com.nereusstream.delay.runtime.TargetResourceReclaimStore.Protection protection) {
            readNative(reader -> {
                com.nereusstream.delay.runtime.TargetResourceReclaimStore.requireClosedUnused(
                        reader, runtime.scope, runtime.lineage, entry.mutation(), entry.position(), protection);
                return Boolean.TRUE;
            });
        }

        public void requireClosedInline(
                com.nereusstream.delay.runtime.TargetResourceReclaimStore.Protection protection) {
            readNative(reader -> {
                com.nereusstream.delay.runtime.TargetResourceReclaimStore.requireClosedInline(
                        reader, runtime.scope, runtime.lineage, entry.mutation(), entry.position(), protection);
                return Boolean.TRUE;
            });
        }

        public java.util.Optional<com.nereusstream.delay.adapter.PayloadUncommittedDelete.Observation>
                uncommittedDeletion() {
            requireCurrent();
            final var original = runtime.resourceReclaimMaintenance;
            return original == null ? java.util.Optional.empty() : original.uncommittedDeletionFor(entry.mutation());
        }

        public java.util.Optional<com.nereusstream.delay.adapter.PayloadObjectDelete.Observation> objectDeletion() {
            requireCurrent();
            final var original = runtime.resourceReclaimMaintenance;
            return original == null ? java.util.Optional.empty() : original.objectDeletionFor(entry.mutation());
        }

        public void requireClosedObject(
                com.nereusstream.delay.runtime.TargetResourceReclaimStore.Protection protection) {
            readNative(reader -> {
                com.nereusstream.delay.runtime.TargetResourceReclaimStore.requireClosedObject(
                        reader, runtime.scope, runtime.lineage, entry.mutation(), entry.position(), protection);
                return Boolean.TRUE;
            });
        }

        public void requireClosedNative(
                com.nereusstream.delay.runtime.TargetResourceReclaimStore.Protection protection) {
            readNative(reader -> {
                com.nereusstream.delay.runtime.TargetResourceReclaimStore.requireClosedNative(
                        reader, runtime.scope, runtime.lineage, entry.mutation(), entry.position(), protection);
                return Boolean.TRUE;
            });
        }

        private <T> T readNative(java.util.function.Function<TargetStoreBackend.Reader, T> read) {
            synchronized (runtime) {
                requireCurrent();
                runtime.requireOwner(clock);
                final TargetStoreBackend.ReadAuthority authority = (metadata, scope) -> {
                    requireCurrent();
                    final var original = runtime.authorities.reads().acquire(metadata, scope);
                    return new TargetStoreBackend.CommitGuard() {
                        public void requireCurrent() {
                            ReclaimRead.this.requireCurrent();
                            original.requireCurrent();
                        }

                        public void close() {
                            original.close();
                        }
                    };
                };
                final var result = runtime.backend.guardedRead(
                        new BoundedReadBudget(
                                runtime.limits.records(),
                                runtime.limits.bytes(),
                                runtime.limits.elapsedNanos(),
                                runtime.monotonicClock),
                        read,
                        authority);
                runtime.requireOwner(clock);
                requireCurrent();
                return result;
            }
        }
    }
    /** Actual selected Source/recovery input, minted only by its runtime and owning preparation task. */
    public static final class ConfirmationRead {
        private final TargetSourceApplyRuntime runtime;
        private final SourceReplayMutation entry;
        private final LongSupplier clock;

        private ConfirmationRead(TargetSourceApplyRuntime runtime, SourceReplayMutation entry, LongSupplier clock) {
            this.runtime = runtime;
            this.entry = entry;
            this.clock = clock;
        }

        public SourceReplayMutation entry() {
            requireCurrent();
            return entry;
        }

        public void requireResources(com.nereusstream.delay.store.SharedRocksDbResources resources) {
            requireCurrent();
            if (runtime.store.sharedResources() != resources) {
                throw new IllegalArgumentException("historical confirmation uses another original process Store");
            }
        }

        public com.nereusstream.delay.store.OxiaSyncCheckpointPublicationBackend catalog() {
            requireCurrent();
            final var actual = runtime.originalEvidenceCatalog;
            if (!(actual instanceof com.nereusstream.delay.store.OxiaSyncCheckpointPublicationBackend managed)) {
                throw new TargetSourceAuthorityPreparation.InputUnavailable(
                        "original Source checkpoint publication configuration is unavailable");
            }
            return managed;
        }
        /** Local held checks only; safe at Native commit. Actual lease I/O is confined to readIntent. */
        public void requireCurrent() {
            runtime.authorityPreparation.requireOriginalEntry(entry);
            synchronized (runtime.ownerStateLock) {
                final long now = clock.getAsLong();
                final var lease = runtime.lease;
                if (runtime.fenced
                        || runtime.store.isCloseStarted()
                        || now < runtime.lastOwnerTime
                        || !lease.validAt(now)
                        || runtime.store.runtimeMetadata().lastOpenedOwnerEpoch() != lease.ownerEpoch()
                        || lease.state()
                                != (runtime.recoveryOnly
                                        ? ShardLifecycleState.CATCHING_UP
                                        : ShardLifecycleState.ACTIVE_FOR_COMMANDS)) {
                    throw new IllegalStateException("original historical Source Owner/Store is no longer held");
                }
            }
        }

        public com.nereusstream.delay.runtime.TargetEvidenceRetirementStore.AppliedIntent readIntent(
                BoundedReadBudget reads,
                com.nereusstream.delay.runtime.TargetEvidenceRetirementStore.SourceHistory history,
                TargetRetirementAuthorizationHistory.Grant grant) {
            throw new TargetSourceAuthorityPreparation.InputUnavailable(
                    "historical confirmation needs its completed original retirement preparation");
        }

        public com.nereusstream.delay.runtime.TargetEvidenceRetirementStore.AppliedIntent readIntent(
                BoundedReadBudget reads,
                com.nereusstream.delay.runtime.TargetEvidenceRetirementStore.SourceHistory history,
                TargetRetirementAuthorizationHistory.Grant grant,
                com.nereusstream.delay.runtime.TargetRetirementPreparation.Proof prepared) {
            Objects.requireNonNull(prepared);
            final long rows = reads.actualRecords(), bytes = reads.actualBytes();
            try {
                return readOriginalIntent(reads, history, grant, prepared);
            } finally {
                prepared.debitReads(reads.actualRecords() - rows, reads.actualBytes() - bytes);
            }
        }

        private com.nereusstream.delay.runtime.TargetEvidenceRetirementStore.AppliedIntent readOriginalIntent(
                BoundedReadBudget reads,
                com.nereusstream.delay.runtime.TargetEvidenceRetirementStore.SourceHistory history,
                TargetRetirementAuthorizationHistory.Grant grant,
                com.nereusstream.delay.runtime.TargetRetirementPreparation.Proof prepared) {
            requireCurrent();
            runtime.requireOwner(clock);
            final TargetStoreBackend.ReadAuthority authority = (actual, scope) -> {
                requireCurrent();
                final var original = runtime.authorities.reads().acquire(actual, scope);
                return new TargetStoreBackend.CommitGuard() {
                    public void requireCurrent() {
                        ConfirmationRead.this.requireCurrent();
                        original.requireCurrent();
                    }

                    public void close() {
                        original.close();
                    }
                };
            };
            final var result =
                    com.nereusstream.delay.runtime.TargetEvidenceRetirementStore.readHistoricalConfirmationIntent(
                            runtime.backend,
                            reads,
                            runtime.scope,
                            runtime.lineage,
                            entry.mutation(),
                            entry.position(),
                            history,
                            grant,
                            authority,
                            prepared);
            runtime.requireOwner(clock);
            requireCurrent();
            return result;
        }
    }

    @FunctionalInterface
    interface SloFinalContinuations {
        TargetSloFinalContinuation create(
                java.util.List<com.nereusstream.delay.runtime.TargetSloFinalCandidates.Candidate> candidates,
                com.nereusstream.delay.protocol.TargetQuotaMutation inspectedAt,
                SourceReplayEntry entry,
                SourceReplayOutcome outcome);
    }

    private SloFinalContinuations sloFinalContinuations;
    private volatile TargetSloFinalContinuation activeSloFinal;
    private volatile SourcePosition sloFinalSourceBarrier;

    synchronized void configureSloFinalContinuations(SloFinalContinuations selected) {
        if (sloFinalContinuations != null) {
            throw new IllegalStateException("SLO Final Source continuation already configured");
        }
        sloFinalContinuations = Objects.requireNonNull(selected);
    }

    @Override
    synchronized FinalContinuation beginFinalContinuation(
            SourceReplayEntry entry, SourceReplayOutcome outcome, LongSupplier clock) {
        if (entry instanceof SourceReplayMutation mutation
                && mutation.mutation().type() != SystemMutationType.TARGET_PUBLISH_ADMISSION) {
            return null;
        }
        requireSloFinalContinuation(entry, outcome, null, clock);
        final var candidates = backend.guardedRead(
                new BoundedReadBudget(limits.records(), limits.bytes(), limits.elapsedNanos(), monotonicClock),
                reader -> {
                    final byte[] key = entry instanceof SourceReplayRecord command
                            ? Bytes.concat(
                                    new byte[] {TargetKeyCodec.RESULT_COMMAND_TAG, TargetKeyCodec.KEY_FORMAT},
                                    command.command().commandId().bytes())
                            : Bytes.concat(
                                    new byte[] {TargetKeyCodec.RESULT_SYSTEM_TAG, TargetKeyCodec.KEY_FORMAT},
                                    ((SourceReplayMutation) entry).mutation().systemMutationId());
                    var raw = reader.get(ColumnFamily.DEDUPE, key);
                    if (raw == null && entry instanceof SourceReplayRecord command) {
                        final var position = Bytes.concat(
                                new byte[] {TargetKeyCodec.RESULT_POSITION_TAG, TargetKeyCodec.KEY_FORMAT},
                                entry.position().canonicalBytes());
                        raw = reader.get(ColumnFamily.DEDUPE, position);
                        if (raw == null) {
                            throw new IllegalStateException(
                                    "post-sync Command lost actual first and physical expiry POSITION");
                        }
                        final var expired =
                                com.nereusstream.delay.runtime.TargetResultRecord.decode(TargetValueEnvelope.decode(
                                                raw, com.nereusstream.delay.runtime.TargetResultRecord.VALUE_TYPE)
                                        .payload());
                        if (expired.kind()
                                != com.nereusstream.delay.runtime.TargetResultRecord.Kind.POSITION_COMMAND_EXPIRED) {
                            throw new IllegalStateException(
                                    "missing Command first is not an original standalone physical expiry");
                        }
                        expired.requireExpiredCommand(command.command());
                    }
                    if (raw == null) {
                        throw new IllegalStateException("post-sync SLO Source lost its actual first");
                    }
                    final var first =
                            com.nereusstream.delay.runtime.TargetResultRecord.decode(TargetValueEnvelope.decode(
                                            raw, com.nereusstream.delay.runtime.TargetResultRecord.VALUE_TYPE)
                                    .payload());
                    if (!Arrays.equals(
                            first.mutation().source().canonicalBytes(),
                            entry.position().canonicalBytes())) {
                        return java.util.List.<com.nereusstream.delay.runtime.TargetSloFinalCandidates.Candidate>of();
                    }
                    return entry instanceof SourceReplayRecord
                            ? com.nereusstream.delay.runtime.TargetSloFinalCandidates.forCommand(
                                    reader, scope, lineage, first)
                            : com.nereusstream.delay.runtime.TargetSloFinalCandidates.forAdmission(
                                    reader, scope, lineage, ((SourceReplayMutation) entry).mutation(), first);
                },
                reads(entry, clock));
        if (candidates.isEmpty()) {
            return null;
        }
        requireIncomingSloScopeQualified();
        if (activeSloFinal != null) {
            throw new IllegalStateException("another original Source still retains Final continuation");
        }
        final var factory =
                Objects.requireNonNull(sloFinalContinuations, "required original post-sync Final Source provider");
        final var inspected = candidates.getFirst().syncedFirst().mutation();
        requireSloFinalContinuation(entry, outcome, inspected, clock);
        activeSloFinal = Objects.requireNonNull(factory.create(candidates, inspected, entry, outcome));
        return activeSloFinal;
    }

    synchronized void requireSloFinalContinuation(
            SourceReplayEntry entry,
            SourceReplayOutcome outcome,
            com.nereusstream.delay.protocol.TargetQuotaMutation inspected,
            LongSupplier clock) {
        requireGcOwner(clock);
        if (!Arrays.equals(outcome.position().canonicalBytes(), entry.position().canonicalBytes())
                || !Arrays.equals(
                        store.appliedShardLogPosition().canonicalBytes(),
                        entry.position().canonicalBytes())
                || inspected != null
                        && !Arrays.equals(
                                inspected.source().canonicalBytes(),
                                entry.position().canonicalBytes())) {
            throw new IllegalStateException("SLO Final continuation lost its original applied Source cut");
        }
        try (var held = reads(entry, clock).acquire(store.metadata(), scope)) {
            held.requireCurrent();
        }
    }

    private volatile TargetSloCustodyExportMaintenance sloCustodyExport;

    synchronized void registerSloCustodyExport(TargetSloCustodyExportMaintenance exporter) {
        if (sloCustodyExport != null) {
            throw new IllegalStateException("Target SLO custody exporter already configured");
        }
        sloCustodyExport = Objects.requireNonNull(exporter);
    }

    private volatile TargetSloFinalMaintenance sloFinalMaintenance;

    synchronized void registerSloFinalMaintenance(TargetSloFinalMaintenance maintenance) {
        if (sloFinalMaintenance != null) {
            throw new IllegalStateException("Target SLO Final maintenance already configured");
        }
        sloFinalMaintenance = Objects.requireNonNull(maintenance);
    }

    private boolean sloServiceConfigured() {
        return sloFinalContinuations != null && sloCustodyExport != null && sloFinalMaintenance != null;
    }

    synchronized boolean sloFinalMaintenanceSourceSettled(LongSupplier clock) {
        requireGcOwner(clock);
        final var maintenance = sloFinalMaintenance;
        final var through = maintenance == null ? null : maintenance.persistedThrough();
        if (through == null) {
            return true;
        }
        return backend.guardedRead(
                new BoundedReadBudget(limits.records(), limits.bytes(), limits.elapsedNanos(), monotonicClock),
                reader -> {
                    final var source = Objects.requireNonNull(reader.source(), "actual SLO Final Source frontier");
                    if (!through.sameSourceIdentity(source)) {
                        throw new IllegalStateException("SLO Final drain changed physical Source");
                    }
                    return source.compareTo(through) >= 0;
                },
                workerReads(clock));
    }

    synchronized TargetSloFinalMaintenance.Page captureSloFinalPage(
            BoundedReadBudget budget,
            TargetSloFinalMaintenance.Cursor after,
            TargetSloFinalMaintenance.Limits pageLimits,
            LongSupplier clock) {
        requireGcOwner(clock);
        requireSloScopeQualified();
        final var page = backend.guardedRead(
                budget,
                reader -> {
                    requireSloFinalSourceSettlement(reader);
                    final var cut = reader.aggregate().mutation();
                    cut.requireSourceApplied();
                    final var source = Objects.requireNonNull(reader.source(), "actual SLO Final Source cut");
                    if (!Arrays.equals(source.canonicalBytes(), cut.source().canonicalBytes())) {
                        throw new IllegalStateException("SLO Final census requires its actual aggregate/Source cut");
                    }
                    if (after != null
                            && (!scope.equals(after.scope())
                                    || !Arrays.equals(lineage, after.lineage())
                                    || !source.sameSourceIdentity(after.sweepSource())
                                    || after.sweepSource().compareTo(source) > 0)) {
                        throw new IllegalArgumentException(
                                "SLO Final cursor crossed Scope, lineage or physical Source");
                    }
                    final var sweepSource = after == null ? source : after.sweepSource();
                    final var prefix = new byte[] {TargetKeyCodec.SLO_SAMPLE_TAG, TargetKeyCodec.KEY_FORMAT};
                    final var upper =
                            new byte[] {TargetKeyCodec.SLO_SAMPLE_TAG, (byte) (TargetKeyCodec.KEY_FORMAT + 1)};
                    byte[] last = after == null ? null : after.afterSampleKey();
                    byte[] lower = last == null ? prefix : Bytes.concat(last, new byte[] {0});
                    final long bytes = TargetSloFinalMaintenance.Page.minimumCanonicalBytes(null, null);
                    if (bytes >= pageLimits.maximumCanonicalBytes()) {
                        throw new IllegalArgumentException("SLO Final page cannot retain its actual cut");
                    }
                    boolean advanced = false;
                    for (int visited = 0; visited < pageLimits.maximumRows(); visited++) {
                        try {
                            reader.requireWithinElapsedBudget();
                            final var row = reader.first(ColumnFamily.META, lower, upper, java.util.List.of());
                            if (row == null) {
                                return new TargetSloFinalMaintenance.Page(null, null, true, bytes);
                            }
                            final var sample =
                                    com.nereusstream.delay.protocol.TargetSloObservationSample.decodeForStore(
                                            row.key(),
                                            TargetValueEnvelope.decode(
                                                            row.value(),
                                                            com.nereusstream.delay.protocol.TargetSloObservationSample
                                                                    .VALUE_TYPE)
                                                    .payload(),
                                            scope,
                                            lineage);
                            if (!sample.primary(row.key())) {
                                throw new IllegalStateException("SLO Final census selected a non-primary sample");
                            }
                            final var result = com.nereusstream.delay.runtime.TargetSloTimeoutCandidates.inspect(
                                    reader, scope, lineage, cut, sample);
                            final var nextCursor =
                                    new TargetSloFinalMaintenance.Cursor(scope, lineage, sweepSource, row.key());
                            if (result
                                    != com.nereusstream.delay.runtime.TargetSloTimeoutCandidates.Result.CURRENT_FINAL) {
                                final var generation = Objects.requireNonNull(
                                        com.nereusstream.delay.runtime.TargetSloObservationVerifier.readGeneration(
                                                reader, scope, lineage, sample.generation()),
                                        "actual SLO Final generation");
                                final var candidate =
                                        new TargetSloFinalMaintenance.Candidate(generation, sample, cut, result);
                                final long retained =
                                        TargetSloFinalMaintenance.Page.minimumCanonicalBytes(candidate, nextCursor);
                                if (retained > pageLimits.maximumCanonicalBytes()) {
                                    throw new IllegalArgumentException(
                                            "one SLO Final candidate exceeds its finite page envelope");
                                }
                                return new TargetSloFinalMaintenance.Page(candidate, nextCursor, false, retained);
                            }
                            last = row.key();
                            lower = Bytes.concat(last, new byte[] {0});
                            advanced = true;
                        } catch (ReadIncompleteException incomplete) {
                            if (!advanced) {
                                throw incomplete;
                            }
                            final var cursor = new TargetSloFinalMaintenance.Cursor(scope, lineage, sweepSource, last);
                            return new TargetSloFinalMaintenance.Page(
                                    null,
                                    cursor,
                                    false,
                                    TargetSloFinalMaintenance.Page.minimumCanonicalBytes(null, cursor));
                        }
                    }
                    final var cursor = new TargetSloFinalMaintenance.Cursor(scope, lineage, sweepSource, last);
                    return new TargetSloFinalMaintenance.Page(
                            null, cursor, false, TargetSloFinalMaintenance.Page.minimumCanonicalBytes(null, cursor));
                },
                workerReads(clock));
        if (page.canonicalBytes() > pageLimits.maximumCanonicalBytes()) {
            throw new IllegalArgumentException("SLO Final page exceeded its original finite envelope");
        }
        requireGcOwner(clock);
        requireSloScopeQualified();
        return page;
    }
    /** Rechecks the actual current sample before a new native attempt; an old UNKNOWN keeps its original bytes. */
    synchronized boolean sloFinalCandidateCurrent(
            TargetSloFinalMaintenance.Candidate candidate,
            TargetSloObservationEventMutationFactory.Prepared exact,
            LongSupplier clock) {
        requireGcOwner(clock);
        requireSloScopeQualified();
        return backend.guardedRead(
                new BoundedReadBudget(limits.records(), limits.bytes(), limits.elapsedNanos(), monotonicClock),
                reader -> {
                    requireSloFinalSourceSettlement(reader);
                    candidate.inspectedAt().requireAtOrBefore(reader.aggregate().mutation());
                    final var original = candidate.sample();
                    if (!scope.equals(original.scope()) || !Arrays.equals(lineage, original.lineage())) {
                        throw new IllegalArgumentException("SLO Final candidate changed Scope/lineage");
                    }
                    final var raw = reader.get(ColumnFamily.META, original.key());
                    if (raw == null) {
                        throw new IllegalStateException("SLO Final candidate lost its protected sample");
                    }
                    final var current = com.nereusstream.delay.protocol.TargetSloObservationSample.decodeForStore(
                            original.key(),
                            TargetValueEnvelope.decode(
                                            raw, com.nereusstream.delay.protocol.TargetSloObservationSample.VALUE_TYPE)
                                    .payload(),
                            scope,
                            lineage);
                    if (current.generation() != original.generation()
                            || !Arrays.equals(current.bindingDigest(), original.bindingDigest())) {
                        throw new IllegalStateException("SLO Final candidate changed its frozen binding");
                    }
                    if (current.observation().finalObservation() != null) {
                        return false;
                    }
                    final var body = com.nereusstream.delay.protocol.TargetSloObservationEventBody.decode(
                            exact.mutation().canonicalBody());
                    body.evidence().requireSample(current);
                    final var classification = com.nereusstream.delay.runtime.TargetSloTimeoutCandidates.inspect(
                            reader, scope, lineage, reader.aggregate().mutation(), current);
                    return body.evidence().kind() != com.nereusstream.delay.protocol.TargetSloFinalEvidence.Kind.TIMEOUT
                            || classification
                                    == com.nereusstream.delay.runtime.TargetSloTimeoutCandidates.Result
                                            .NO_KNOWN_ADMISSION_AT_CUT;
                },
                workerReads(clock));
    }

    synchronized com.nereusstream.delay.runtime.TargetSloExportPageReader.Page captureSloExportPage(
            BoundedReadBudget budget,
            com.nereusstream.delay.runtime.TargetSloExportPageReader.Cursor cursor,
            com.nereusstream.delay.runtime.TargetSloExportPageReader.Limits pageLimits,
            LongSupplier clock) {
        requireGcOwner(clock);
        requireSloScopeQualified();
        final var page = backend.guardedRead(
                budget,
                reader -> com.nereusstream.delay.runtime.TargetSloExportPageReader.read(
                        reader, scope, lineage, cursor, pageLimits),
                workerReads(clock));
        requireGcOwner(clock);
        requireSloScopeQualified();
        return page;
    }

    synchronized void requireSloExportContext(
            com.nereusstream.delay.protocol.TargetQuotaMutation cut, LongSupplier clock) {
        requireGcOwner(clock);
        requireSloScopeQualified();
        if (cut != null) {
            backend.guardedRead(
                    new BoundedReadBudget(limits.records(), limits.bytes(), limits.elapsedNanos(), monotonicClock),
                    reader -> {
                        cut.requireAtOrBefore(reader.aggregate().mutation());
                        if (!cut.source().sameSourceIdentity(reader.source())) {
                            throw new IllegalStateException("SLO export cut changed physical Source");
                        }
                        return Boolean.TRUE;
                    },
                    workerReads(clock));
        }
        requireGcOwner(clock);
        requireSloScopeQualified();
    }

    synchronized boolean hasSloCustody(
            com.nereusstream.delay.protocol.TargetSloObservationExport export, LongSupplier clock) {
        requireGcOwner(clock);
        if (!scope.equals(export.sample().scope())
                || !Arrays.equals(lineage, export.sample().lineage())) {
            throw new IllegalArgumentException("SLO custody lookup changed scope/lineage");
        }
        return backend.guardedRead(
                new BoundedReadBudget(limits.records(), limits.bytes(), limits.elapsedNanos(), monotonicClock),
                reader -> {
                    final var key = com.nereusstream.delay.protocol.TargetSloCustodyRecord.key(
                            export.sample().observation().sampleId(),
                            export.sample().digest());
                    final var raw = reader.get(ColumnFamily.META, key);
                    if (raw == null) {
                        return false;
                    }
                    final var custody = com.nereusstream.delay.protocol.TargetSloCustodyRecord.decodeForStore(
                            key,
                            TargetValueEnvelope.decode(
                                            raw, com.nereusstream.delay.protocol.TargetSloCustodyRecord.VALUE_TYPE)
                                    .payload(),
                            scope,
                            lineage);
                    final var root = new com.nereusstream.delay.protocol.TargetQuotaIdentity(
                            com.nereusstream.delay.protocol.TargetQuotaIdentity.Kind.SHARD,
                            scope.shard(),
                            reader.aggregate().accountingIncarnation(),
                            null,
                            null);
                    com.nereusstream.delay.runtime.TargetSloObservationEventStore.requireCustodyOrigin(
                            reader,
                            java.util.List.of(),
                            scope,
                            lineage,
                            root,
                            custody,
                            reader.aggregate().mutation());
                    return true;
                },
                workerReads(clock));
    }

    synchronized com.nereusstream.delay.runtime.TargetSloWriterEpochStore.Applied observeSloWriterEpoch(
            com.nereusstream.delay.protocol.TargetSloWriterContract.Reference reference, LongSupplier clock) {
        requireGcOwner(clock);
        requireSloScopeQualified();
        final var epochs = new com.nereusstream.delay.runtime.TargetSloWriterEpochStore(
                backend, scope, lineage, limits.counters(), limits.domains());
        final TargetStoreBackend.ReadAuthority reads = (actual, actualScope) -> {
            requireOwner(clock); // External lease observation precedes the local Store view.
            requireSloScopeQualified();
            if (!scope.equals(actualScope) || !Arrays.equals(metadata.encode(), actual.encode())) {
                throw new IllegalStateException("SLO signing read changed its original Store/scope");
            }
            final var captured = lease;
            final var held = Objects.requireNonNull(authorities.reads().acquire(actual, actualScope));
            return new TargetStoreBackend.CommitGuard() {
                public void requireCurrent() {
                    requireSloScopeQualified();
                    synchronized (ownerStateLock) {
                        final long now = clock.getAsLong();
                        if (fenced
                                || store.isCloseStarted()
                                || !lease.sameIdentity(captured)
                                || lease.state() != ShardLifecycleState.ACTIVE_FOR_COMMANDS
                                || store.runtimeMetadata().lastOpenedOwnerEpoch() != captured.ownerEpoch()
                                || now < lastOwnerTime
                                || !lease.validAt(now)) {
                            throw new IllegalStateException("SLO signing read lost its actual local Owner/Store");
                        }
                        lastOwnerTime = now;
                    }
                    held.requireCurrent();
                    requireSloScopeQualified();
                }

                public void close() {
                    held.close();
                }
            };
        };
        return epochs.applied(
                () -> new BoundedReadBudget(limits.records(), limits.bytes(), limits.elapsedNanos(), monotonicClock),
                reads,
                reference);
    }

    /**
     * Actual Native facts and the original read-authority handle, acquired before their consumer runs.
     * The handle does not establish history retention, registry authority or physical Source protection.
     */
    public static final class NativeExposureHold implements AutoCloseable, CheckpointInputFuture.Cleanup {
        private final TargetSourceApplyRuntime runtime;
        private final ShardStore originalStore;
        private final OwnerLease originalOwner;
        private final TargetOwnerRecoveryCoordinator.SloRecoveryQualification originalSloQualification;
        private final LongSupplier clock;
        private final Runnable localAdmission;
        private final TargetSourceAuthorityPreparation originalIoOwner;
        private final boolean sdkExposure;
        private final java.util.concurrent.CompletableFuture<Void> captureExit =
                new java.util.concurrent.CompletableFuture<>();
        private TargetStoreBackend.CommitGuard originalGuard;
        private NativeExposureSnapshot snapshot;
        private OwnedCheckpointIo<Boolean> closing;
        private java.util.concurrent.CompletableFuture<Void> closeObservation;
        private Throwable submissionFailure;
        private Throwable captureCleanupFailure;
        private boolean captureExited, closeRequested, closeSubmissionAttempted;
        private boolean closed;

        private NativeExposureHold(
                TargetSourceApplyRuntime runtime,
                OwnerLease originalOwner,
                TargetOwnerRecoveryCoordinator.SloRecoveryQualification originalSloQualification,
                LongSupplier clock,
                Runnable localAdmission,
                TargetSourceAuthorityPreparation originalIoOwner,
                boolean sdkExposure) {
            this.runtime = runtime;
            originalStore = runtime.store;
            this.originalOwner = originalOwner;
            this.originalSloQualification = originalSloQualification;
            this.clock = clock;
            this.localAdmission = localAdmission;
            this.originalIoOwner = originalIoOwner;
            this.sdkExposure = sdkExposure;
        }

        public synchronized com.nereusstream.delay.protocol.TargetSloControlScopeHeader.Reference reference() {
            final var paid = value().paidScope();
            return paid == null ? null : paid.reference();
        }

        public synchronized com.nereusstream.delay.protocol.TargetSloWriterEpoch writerEpoch() {
            return value().writerEpoch();
        }

        public synchronized com.nereusstream.delay.protocol.TargetScopeControlObligation paidScope() {
            return value().paidScope();
        }

        public synchronized com.nereusstream.delay.protocol.TargetQuotaMutation cut() {
            return value().cut();
        }

        public synchronized SystemMutation exactInput() {
            return SystemMutation.decodeFrame(value().exactFrame());
        }

        public synchronized byte[] exactFrame() {
            return value().exactFrame().clone();
        }

        public TargetQuotaScope scope() {
            return runtime.scope;
        }

        public byte[] lineage() {
            return runtime.lineage.clone();
        }

        public synchronized long retainedBytes() {
            return value().retainedBytes();
        }

        public synchronized long closedIngressDeadlineThrough() {
            return value().closedIngressDeadlineThrough();
        }
        /** Payment lookups carry the actual funding input as evidence, never as an SDK submission. */
        public synchronized boolean exposureFrame() {
            return value().exposureFrame();
        }

        public synchronized void requireExposureFrame() {
            if (!value().exposureFrame()) {
                throw new IllegalArgumentException("Native payment lookup is not an SDK exposure frame");
            }
        }
        /**
         * Actual remaining Native duties only; qualified time, signatures and physical closure coverage stay
         * independent.
         */
        public synchronized boolean closureDischarge() {
            return value().closure() != NativeClosureDischarge.NONE;
        }

        public synchronized boolean requiredFinalDischarge() {
            return value().closure() == NativeClosureDischarge.REQUIRED_FINAL;
        }

        public synchronized boolean currentRevisionCustodyDischarge() {
            return value().closure() == NativeClosureDischarge.CURRENT_REVISION_CUSTODY;
        }
        /** True only after observing a real original REGISTER with no admission Scope. */
        public synchronized boolean legacyUnscoped() {
            return value().writerEpoch() != null && value().paidScope() == null;
        }

        /** Local identity, admission and lease validity only; never re-enters the original read guard. */
        public void requireLocalCurrent() {
            synchronized (this) {
                value();
            }
            runtime.requireNativeExposureLocal(this);
            synchronized (this) {
                value();
            }
        }

        private NativeExposureSnapshot value() {
            if (closeRequested || closed || snapshot == null) {
                throw new IllegalStateException("Native exposure capture is incomplete or released");
            }
            return snapshot;
        }

        @Override
        public synchronized void close() {
            closeRequested = true;
            observeClose();
            if (!closed && captureExited && !closeSubmissionAttempted) {
                try {
                    submitClose();
                } catch (RuntimeException | Error failure) {
                    submissionFailure = failure;
                }
            }
            observeClose();
            if (!closed) {
                throw new NativeExposureCleanup(this, nativeReadCleanupFailure());
            }
        }

        @Override
        public synchronized boolean cleanupComplete() {
            observeClose();
            return closed;
        }

        @Override
        public synchronized java.util.concurrent.CompletableFuture<Void> retryCleanup() {
            if (!closeRequested) {
                return java.util.concurrent.CompletableFuture.failedFuture(
                        new IllegalStateException("original Native read consumer has not requested release"));
            }
            observeClose();
            if (closed) {
                return java.util.concurrent.CompletableFuture.completedFuture(null);
            }
            if (!captureExited) {
                return captureExit;
            }
            try {
                if (closing == null) {
                    submitClose();
                } else if (closing.operationExited()) {
                    if (!closing.ioExited()) {
                        // OwnedCheckpointIo retains the exact failure Cleanup, retry I/O and returned future.
                        closing.retryCleanup();
                    } else {
                        // The previous method and every child cleanup have exited before retrying this same guard.
                        submitClose();
                    }
                }
                observeClose();
                return closed
                        ? java.util.concurrent.CompletableFuture.completedFuture(null)
                        : Objects.requireNonNull(closeObservation, "original Native cleanup observation");
            } catch (RuntimeException | Error failure) {
                submissionFailure = failure;
                return java.util.concurrent.CompletableFuture.failedFuture(failure);
            }
        }

        private void submitClose() {
            closeSubmissionAttempted = true;
            if (originalGuard == null && captureCleanupFailure == null) {
                closed = true;
                return;
            }
            final var sameGuard = originalGuard;
            final var originalFailure = captureCleanupFailure;
            final var actual = originalIoOwner.submitNativeReadCleanup(() -> {
                if (originalFailure instanceof CheckpointInputFuture.Cleanup cleanup && !cleanup.cleanupComplete()) {
                    if (originalFailure instanceof Error fatal) {
                        throw fatal;
                    }
                    throw (RuntimeException) originalFailure;
                }
                if (sameGuard != null) {
                    sameGuard.close();
                }
            });
            closing = actual;
            closeObservation = actual.receipt().thenApply(ignored -> null);
            submissionFailure = null;
        }

        private void observeClose() {
            if (!closed && closeRequested && captureExited) {
                if (originalGuard == null && captureCleanupFailure == null) {
                    closed = true;
                } else if (closing != null
                        && closing.operationExited()
                        && closing.ioExited()
                        && closing.completedValue().orElse(false)) {
                    closed = true;
                }
            }
        }

        private synchronized void captureFinished() {
            captureExited = true;
            captureExit.complete(null);
            if (closeRequested && !closeSubmissionAttempted) {
                try {
                    submitClose();
                } catch (RuntimeException | Error failure) {
                    submissionFailure = failure;
                }
            }
        }

        private synchronized void retainCaptureCleanup(Throwable failure) {
            if (failure instanceof CheckpointInputFuture.Cleanup) {
                captureCleanupFailure = failure;
            }
        }

        /** Preparation may drive already requested release, never close a consumer's live SDK loan. */
        synchronized void retryRequestedNativeReadCleanup() {
            if (closeRequested && !cleanupComplete()) {
                retryCleanup();
            }
        }

        synchronized boolean nativeReadIoExited() {
            return captureExited && (!closeRequested || cleanupComplete());
        }

        synchronized Throwable nativeReadCleanupFailure() {
            if (submissionFailure != null) {
                return submissionFailure;
            }
            return closing == null ? null : CheckpointInputFuture.ownedFailure(closeObservation);
        }
    }

    private record NativeExposureSnapshot(
            byte[] exactFrame,
            com.nereusstream.delay.protocol.TargetSloWriterEpoch writerEpoch,
            com.nereusstream.delay.protocol.TargetScopeControlObligation paidScope,
            com.nereusstream.delay.protocol.TargetQuotaMutation cut,
            long closedIngressDeadlineThrough,
            long retainedBytes,
            boolean exposureFrame,
            NativeClosureDischarge closure) {}

    private enum NativeClosureDischarge {
        NONE,
        REQUIRED_FINAL,
        CURRENT_REVISION_CUSTODY
    }

    private static final class NativeExposureCleanup extends RuntimeException implements CheckpointInputFuture.Cleanup {
        private static final long serialVersionUID = 1L;
        private final transient NativeExposureHold original;

        private NativeExposureCleanup(NativeExposureHold original, Throwable failure) {
            super("original Native exposure read guard still requires cleanup", failure);
            this.original = original;
        }

        @Override
        public boolean cleanupComplete() {
            return original.cleanupComplete();
        }

        @Override
        public java.util.concurrent.CompletableFuture<Void> retryCleanup() {
            return original.retryCleanup();
        }
    }

    /** Reader lifetime ends here; only bounded immutable facts and the same original authority handle escape. */
    NativeExposureHold captureNativeExposure(
            SystemMutation exact, long maximumRetainedBytes, LongSupplier clock, Runnable localAdmission) {
        return captureNativeFacts(
                Objects.requireNonNull(exact, "exact input"),
                null,
                NativeFactPurpose.SDK_EXPOSURE,
                maximumRetainedBytes,
                clock,
                localAdmission);
    }

    /** Actual Source payment for manager use; its original funding input cannot authorize an SDK frame. */
    NativeExposureHold capturePaidScope(
            com.nereusstream.delay.protocol.TargetSloControlScopeHeader.Reference reference,
            long maximumRetainedBytes,
            LongSupplier clock,
            Runnable localAdmission) {
        return captureNativeFacts(
                null,
                Objects.requireNonNull(reference, "actual paid Scope reference"),
                NativeFactPurpose.PAID_SCOPE,
                maximumRetainedBytes,
                clock,
                localAdmission);
    }

    /** The exact Source frame selects historical fee origin; this does not authorize another SDK append. */
    NativeExposureHold captureScopeFeeOrigin(
            SystemMutation exact, long maximumRetainedBytes, LongSupplier clock, Runnable localAdmission) {
        return captureNativeFacts(
                Objects.requireNonNull(exact, "exact fee input"),
                null,
                NativeFactPurpose.SCOPE_FEE,
                maximumRetainedBytes,
                clock,
                localAdmission);
    }

    private enum NativeFactPurpose {
        SDK_EXPOSURE,
        SCOPE_FEE,
        PAID_SCOPE
    }

    private NativeExposureHold captureNativeFacts(
            SystemMutation exact,
            com.nereusstream.delay.protocol.TargetSloControlScopeHeader.Reference paidReference,
            NativeFactPurpose purpose,
            long maximumRetainedBytes,
            LongSupplier clock,
            Runnable localAdmission) {
        final boolean inputFromFrame = purpose != NativeFactPurpose.PAID_SCOPE;
        final boolean exposureFrame = purpose == NativeFactPurpose.SDK_EXPOSURE;
        Objects.requireNonNull(clock, "owner clock");
        Objects.requireNonNull(localAdmission, "local Worker admission");
        if (maximumRetainedBytes < 1
                || maximumRetainedBytes == Long.MAX_VALUE
                || inputFromFrame
                        && (exact.canonicalBodyLength() > maximumRetainedBytes
                                || exact.canonicalBodyLength() > limits.bytes())) {
            throw new IllegalArgumentException("Native exposure requires a finite complete input envelope");
        }
        final var originalIoOwner = authorityPreparation;
        if (originalIoOwner == null) {
            throw new TargetSourceAuthorityPreparation.InputUnavailable(
                    "Native read capture requires its original bounded Source I/O owner");
        }
        localAdmission.run();
        if (exposureFrame) {
            requireGcOwner(clock);
        } else {
            requireOwner(clock);
        }
        requireSloScopeQualified();
        if (inputFromFrame && !scope.shard().equals(exact.shardId())) {
            throw new IllegalArgumentException("Native exposure changed its actual Shard");
        }
        final NativeExposureHold held;
        synchronized (ownerStateLock) {
            held = new NativeExposureHold(
                    this, lease, recoveredSloQualification, clock, localAdmission, originalIoOwner, exposureFrame);
        }
        originalIoOwner.retainNativeReadLoan(this, held);
        try {
            requireNativeExposureLocal(held);
            final var actualMetadata = store.metadata();
            if (!Arrays.equals(metadata.encode(), actualMetadata.encode())) {
                throw new IllegalStateException("Native exposure changed its original Store identity");
            }
            held.originalGuard = Objects.requireNonNull(
                    authorities.reads().acquire(actualMetadata, scope), "actual Native read guard");
            final var budget =
                    new BoundedReadBudget(limits.records(), limits.bytes(), limits.elapsedNanos(), monotonicClock);
            final byte[] submittedFrame = inputFromFrame ? exact.encodeFrame() : null;
            if (inputFromFrame) {
                chargeNativeExposureFrame(budget, submittedFrame, maximumRetainedBytes);
            }
            held.snapshot = backend.guardedRead(
                    budget,
                    reader -> {
                        final var aggregate = reader.aggregate();
                        final var cut = aggregate.mutation();
                        if (cut == null || reader.source() == null) {
                            throw new TargetSourceAuthorityPreparation.InputUnavailable(
                                    "Native exposure lacks its actual Source cut");
                        }
                        cut.requireSourceApplied();
                        if (cut.sequence() != reader.sourceSequence()
                                || !Arrays.equals(
                                        cut.source().canonicalBytes(),
                                        reader.source().canonicalBytes())) {
                            throw new IllegalStateException(
                                    "Native exposure cut differs from its actual Source frontier");
                        }
                        final var root = new com.nereusstream.delay.protocol.TargetQuotaIdentity(
                                com.nereusstream.delay.protocol.TargetQuotaIdentity.Kind.SHARD,
                                scope.shard(),
                                aggregate.accountingIncarnation(),
                                null,
                                null);
                        com.nereusstream.delay.protocol.TargetSloWriterEpoch epoch = null;
                        final com.nereusstream.delay.protocol.TargetSloControlScopeHeader.Reference payer;
                        if (!inputFromFrame) {
                            payer = paidReference;
                        } else if (exact.type() == SystemMutationType.TARGET_SLO_OBSERVATION) {
                            final var body = com.nereusstream.delay.protocol.TargetSloObservationEventBody.decode(
                                    exact.canonicalBody());
                            if (!scope.equals(body.scope())
                                    || !Arrays.equals(lineage, body.lineage())
                                    || body.writerEpoch() == null
                                    || AuthorIdentity.decode(exact.authorIdentity())
                                                    .kind()
                                            != AuthorIdentity.Kind.SERVICE) {
                                throw new IllegalArgumentException(
                                        "Native exposure changed its exact SERVICE writer/scope/lineage");
                            }
                            epoch = com.nereusstream.delay.runtime.TargetSloWriterEpochStore.readEpoch(
                                    reader, scope, lineage, body.writerEpoch());
                            if (epoch == null) {
                                throw new TargetSourceAuthorityPreparation.InputUnavailable(
                                        "Native exposure lacks its actual original writer epoch");
                            }
                            com.nereusstream.delay.runtime.TargetSloWriterEpochStore.requireOrigin(
                                    nativeExposureEvidence(reader),
                                    java.util.List.of(),
                                    scope,
                                    lineage,
                                    root,
                                    epoch,
                                    cut);
                            if (!Arrays.equals(epoch.contract().service().canonicalBytes(), exact.authorIdentity())
                                    || epoch.contract().keyVersion() != exact.signingKeyVersion()) {
                                throw new IllegalArgumentException(
                                        "Native exposure changed its original registered SERVICE/key");
                            }
                            payer = epoch.register().body().admissionScope();
                        } else {
                            payer = TargetSloControlScopeAuthority.reference(exact)
                                    .orElseThrow(() -> new IllegalArgumentException(
                                            "Native exposure requires the exact Control admission Scope"));
                            final TargetQuotaScope inputScope;
                            final byte[] inputLineage;
                            if (com.nereusstream.delay.protocol.TargetSloWriterControlBody.isControl(exact)) {
                                final var request = com.nereusstream.delay.protocol.TargetSloWriterControlBody.decode(
                                                exact.canonicalBody())
                                        .request();
                                inputScope = request.scope();
                                inputLineage = request.lineage();
                            } else {
                                final var request =
                                        com.nereusstream.delay.protocol.TargetSloObservationControlBody.decode(
                                                        exact.canonicalBody())
                                                .request();
                                inputScope = request.scope();
                                inputLineage = request.lineage();
                            }
                            if (!scope.equals(inputScope)
                                    || !Arrays.equals(lineage, inputLineage)
                                    || AuthorIdentity.decode(exact.authorIdentity())
                                                    .kind()
                                            != AuthorIdentity.Kind.CONTROL) {
                                throw new IllegalArgumentException(
                                        "Native exposure changed its original Control scope/lineage/author");
                            }
                        }
                        final var paid = payer == null
                                ? null
                                : com.nereusstream.delay.runtime.TargetScopeControlObligationStore.requirePaidScope(
                                        reader, scope, lineage, payer);
                        if (exposureFrame
                                && paid != null
                                && (paid.definition().header().schemaVersion() != 2
                                        || paid.definition().plan().schemaVersion()
                                                != com.nereusstream.delay.protocol.TargetSloScopeNativePlan
                                                        .EXPOSURE_VERSION)) {
                            throw new IllegalStateException(
                                    "Native exposure requires its actual Header2/Plan3 payment");
                        }
                        final var closure = exposureFrame && epoch != null
                                ? nativeClosureDischarge(reader, exact, root, cut)
                                : NativeClosureDischarge.NONE;
                        final byte[] frame;
                        if (inputFromFrame) {
                            frame = submittedFrame;
                        } else {
                            frame = Objects.requireNonNull(paid, "actual Source-paid Scope")
                                    .funding()
                                    .input()
                                    .encodeFrame();
                            chargeNativeExposureFrame(budget, frame, maximumRetainedBytes);
                        }
                        long retained = Math.addExact(frame.length, metadata.encode().length);
                        retained =
                                Math.addExact(retained, Math.addExact(scope.canonicalBytes().length, lineage.length));
                        retained = Math.addExact(retained, Math.addExact(cut.canonicalBytes().length, Long.BYTES + 2L));
                        if (epoch != null) {
                            retained = Math.addExact(retained, epoch.canonicalBytes().length);
                        }
                        if (paid != null) {
                            retained = Math.addExact(retained, paid.canonicalBytes().length);
                        }
                        if (retained > maximumRetainedBytes) {
                            throw new IllegalArgumentException(
                                    "Native exposure facts exceed their original retained envelope");
                        }
                        reader.requireWithinElapsedBudget();
                        return new NativeExposureSnapshot(
                                frame,
                                epoch,
                                paid,
                                cut,
                                reader.closedIngressDeadlineThrough(),
                                retained,
                                exposureFrame,
                                closure);
                    },
                    (actual, actualScope) -> {
                        if (!scope.equals(actualScope) || !Arrays.equals(actualMetadata.encode(), actual.encode())) {
                            throw new IllegalStateException("Native exposure guard changed its original Store/scope");
                        }
                        return new TargetStoreBackend.CommitGuard() {
                            @Override
                            public void requireCurrent() {
                                requireNativeExposureLocal(held);
                                held.originalGuard.requireCurrent();
                                requireSloScopeQualified();
                                requireNativeExposureLocal(held);
                            }
                            // Ownership remains with held even after guardedRead returns exceptionally.
                            @Override
                            public void close() {}
                        };
                    });
            held.requireLocalCurrent();
            return held;
        } catch (RuntimeException | Error failure) {
            held.retainCaptureCleanup(failure);
            try {
                held.close();
            } catch (RuntimeException | Error cleanup) {
                final var retained = new NativeExposureCleanup(held, failure);
                retained.addSuppressed(cleanup);
                throw retained;
            }
            throw failure;
        } finally {
            held.captureFinished();
        }
    }

    private static void chargeNativeExposureFrame(BoundedReadBudget budget, byte[] frame, long maximumRetainedBytes) {
        if (frame.length > maximumRetainedBytes) {
            throw new IllegalArgumentException("Native fact input frame exceeds its retained envelope");
        }
        if (!budget.beforeRead() || !budget.tryCharge(0, frame.length)) {
            throw budget.incomplete();
        }
    }

    private NativeClosureDischarge nativeClosureDischarge(
            TargetStoreBackend.Reader reader,
            SystemMutation exact,
            com.nereusstream.delay.protocol.TargetQuotaIdentity root,
            com.nereusstream.delay.protocol.TargetQuotaMutation cut) {
        reader.requireWithinElapsedBudget();
        // An already settled exact input is an extra append attempt, even if its old result was a rejection.
        final var firstKey = Bytes.concat(
                new byte[] {TargetKeyCodec.RESULT_SYSTEM_TAG, TargetKeyCodec.KEY_FORMAT}, exact.systemMutationId());
        if (reader.get(ColumnFamily.DEDUPE, firstKey) != null) {
            return NativeClosureDischarge.NONE;
        }
        final var body = com.nereusstream.delay.protocol.TargetSloObservationEventBody.decode(exact.canonicalBody());
        final var generation = com.nereusstream.delay.runtime.TargetSloObservationVerifier.readGeneration(
                reader, scope, lineage, body.generation());
        final var sampleKey = com.nereusstream.delay.protocol.TargetSloObservationSample.key(body.sampleId());
        final var sampleRaw = reader.get(ColumnFamily.META, sampleKey);
        if (generation == null || sampleRaw == null) {
            throw new TargetSourceAuthorityPreparation.InputUnavailable(
                    "Native closure lacks its actual original sample/generation");
        }
        final var sample = com.nereusstream.delay.protocol.TargetSloObservationSample.decodeForStore(
                sampleKey,
                TargetValueEnvelope.decode(
                                sampleRaw, com.nereusstream.delay.protocol.TargetSloObservationSample.VALUE_TYPE)
                        .payload(),
                scope,
                lineage);
        if (sample.generation() != body.generation()
                || !Arrays.equals(sample.bindingDigest(), body.bindingDigest())
                || generation.counts().reservation() == null) {
            return NativeClosureDischarge.NONE;
        }
        final var evidence = nativeExposureEvidence(reader);
        com.nereusstream.delay.runtime.TargetSloObservationSamples.requireOrigin(
                evidence, java.util.List.of(), scope, lineage, root, sample, cut);
        final boolean custodied = com.nereusstream.delay.runtime.TargetSloObservationReservations.currentCustodied(
                reader, java.util.List.of(), scope, lineage, sample);
        final var outstanding = com.nereusstream.delay.runtime.TargetSloObservationReservations.forSample(
                generation, sample, custodied);
        // The actual persisted reservation must still cover this exact sample's remaining duties.
        generation.counts().reservation().minus(outstanding);
        if (body.isCustody()) {
            if (custodied || !Arrays.equals(body.exportedSample().canonicalBytes(), sample.canonicalBytes())) {
                return NativeClosureDischarge.NONE;
            }
            body.custody().requireSample(generation, sample);
            final var after =
                    com.nereusstream.delay.runtime.TargetSloObservationReservations.forSample(generation, sample, true);
            final var discharged = outstanding.minus(after);
            return discharged.records() == 1 && discharged.bytes() > 0
                    ? NativeClosureDischarge.CURRENT_REVISION_CUSTODY
                    : NativeClosureDischarge.NONE;
        }
        if (sample.observation().finalObservation() != null || !body.isSourceAssigned() || body.evidence() == null) {
            return NativeClosureDischarge.NONE;
        }
        final var incoming = body.incomingFor(sample);
        incoming.validateAgainst(sample.observation().start());
        sample.observation()
                .mergeFinal(incoming, sample.declaration().objective().direction());
        com.nereusstream.delay.runtime.TargetSloObservationEventStore.requireEvidenceOrigin(
                evidence, java.util.List.of(), scope, lineage, sample, body, incoming, cut);
        if (body.evidence().kind() == com.nereusstream.delay.protocol.TargetSloFinalEvidence.Kind.TIMEOUT
                && com.nereusstream.delay.runtime.TargetSloTimeoutCandidates.inspect(
                                reader, scope, lineage, cut, sample)
                        != com.nereusstream.delay.runtime.TargetSloTimeoutCandidates.Result.NO_KNOWN_ADMISSION_AT_CUT) {
            return NativeClosureDischarge.NONE;
        }
        reader.requireWithinElapsedBudget();
        // forSample reserves this first Final and its ensuing current-revision custody together.
        return outstanding.records() >= 2 && outstanding.bytes() > 0
                ? NativeClosureDischarge.REQUIRED_FINAL
                : NativeClosureDischarge.NONE;
    }

    private static com.nereusstream.delay.runtime.TargetRecordAccounting.View nativeExposureEvidence(
            TargetStoreBackend.Reader reader) {
        return new com.nereusstream.delay.runtime.TargetRecordAccounting.View() {
            public com.nereusstream.delay.protocol.ShardId shardId() {
                return reader.shardId();
            }

            public com.nereusstream.delay.runtime.TargetSloWriterOrigin.Context writerOriginContext() {
                return reader.writerOriginContext();
            }

            public byte[] projected(ColumnFamily family, byte[] key, java.util.List<TargetStoreBackend.Edit> overlay) {
                final var raw = reader.projected(family, key, overlay);
                if (raw == null) {
                    throw new TargetSourceAuthorityPreparation.InputUnavailable(
                            "Native exposure lacks an actual original Source dependency");
                }
                return raw;
            }

            public ShardStore.KeyValue first(
                    ColumnFamily family, byte[] lower, byte[] upper, java.util.List<TargetStoreBackend.Edit> overlay) {
                return reader.first(family, lower, upper, overlay);
            }
        };
    }

    private void requireNativeExposureLocal(NativeExposureHold held) {
        held.localAdmission.run();
        if (recoveryOnly && !held.sdkExposure) {
            final var local = recoveryLocalProtection;
            if (local == null) {
                throw new TargetSourceAuthorityPreparation.InputUnavailable(
                        "original actual reader/Held has no local recovery protection");
            }
            local.requireCurrent();
        }
        backend.requireStore(held.originalStore);
        final boolean storeClosed = store.nativeExposureFenceRaised();
        final long storeOwner = store.localOpenedOwnerEpoch();
        synchronized (ownerStateLock) {
            final var current = lease;
            final long now = held.clock.getAsLong();
            final boolean wrongState = recoveryOnly
                    ? current.state() != ShardLifecycleState.CATCHING_UP
                    : current.state() != ShardLifecycleState.ACTIVE_FOR_COMMANDS;
            if (fenced
                    || held.sdkExposure && recoveryOnly
                    || storeClosed
                    || storeOwner != held.originalOwner.ownerEpoch()
                    || !current.sameIdentity(held.originalOwner)
                    || wrongState
                    || now < lastOwnerTime
                    || !current.validAt(now)
                    || recoveredSloQualification != held.originalSloQualification) {
                throw new IllegalStateException("Native exposure lost its original local Owner/Store/SLO admission");
            }
            if (!recoveryOnly && sloInitialization == null) {
                if (held.originalSloQualification == null) {
                    throw new IllegalStateException("Native exposure lost its original local SLO qualification");
                }
                held.originalSloQualification.requireScope(store, scope, lineage, assignment, current);
            }
            lastOwnerTime = now;
        }
        held.localAdmission.run();
        if (store.nativeExposureFenceRaised() || store.localOpenedOwnerEpoch() != held.originalOwner.ownerEpoch()) {
            throw new IllegalStateException("Native exposure lost its original Store owner/write certainty");
        }
    }

    void configureRecoveryLocalProtection(TargetOwnerRecoveryCoordinator.LocalRecoveryProtection actual) {
        if (!recoveryOnly || recoveryLocalProtection != null) {
            throw new IllegalStateException("local recovery protection belongs to one original replay runtime");
        }
        Objects.requireNonNull(actual).requireBinding(store, scope, lineage, assignment, lease);
        actual.requireCurrent();
        recoveryLocalProtection = actual;
    }

    boolean hasAuthorityPreparation() {
        return authorityPreparation != null;
    }

    boolean nativeReadLoansExited() {
        final var selected = authorityPreparation;
        return selected == null || selected.nativeReadLoansExited();
    }

    void stopAuthorityPreparation() {
        final var writer = writerOrigin;
        if (writer != null) {
            writer.requestStop();
        }
        final var prefix = payloadSummaryLegacyPrefix;
        if (prefix != null) {
            prefix.requestStop();
        }
        final var migration = migrationCompatibility;
        if (migration != null) {
            migration.stopBinding(this);
        }
        final var maintenance = sloFinalMaintenance;
        if (maintenance != null) {
            maintenance.requestStop();
        }
        final var exporter = sloCustodyExport;
        if (exporter != null) {
            exporter.requestStop();
        }
        final var finals = activeSloFinal;
        if (finals != null) {
            finals.requestStop();
        }
        final var selected = authorityPreparation;
        if (selected != null) {
            selected.requestStop();
        }
    }

    void retryAuthorityCleanup() {
        final var prefix = payloadSummaryLegacyPrefix;
        if (prefix != null) {
            prefix.retryCleanup();
        }
        final var migration = migrationCompatibility;
        if (migration != null) {
            migration.ioExited(this);
        }
        final var maintenance = sloFinalMaintenance;
        if (maintenance != null) {
            maintenance.retryCleanup();
        }
        final var exporter = sloCustodyExport;
        if (exporter != null) {
            exporter.retryCleanup();
        }
        final var finals = activeSloFinal;
        if (finals != null) {
            finals.retryCleanup();
        }
        final var selected = authorityPreparation;
        if (selected != null) {
            selected.retryCleanup();
        }
    }

    boolean authorityIoExited() {
        final var selected = authorityPreparation;
        return (writerOrigin == null || writerOrigin.exited())
                && (payloadSummaryLegacyPrefix == null || payloadSummaryLegacyPrefix.ioExited())
                && (migrationCompatibility == null || migrationCompatibility.ioExited(this))
                && (selected == null || selected.ioExited())
                && (activeSloFinal == null || activeSloFinal.ioExited())
                && (sloCustodyExport == null || sloCustodyExport.ioExited())
                && (sloFinalMaintenance == null || sloFinalMaintenance.ioExited());
    }

    Throwable authorityIoFailure() {
        final var selected = authorityPreparation;
        final var failure = selected == null ? null : selected.pendingIoFailure();
        final var finals = activeSloFinal == null ? null : activeSloFinal.pendingIoFailure();
        final var maintenance = sloFinalMaintenance == null ? null : sloFinalMaintenance.pendingIoFailure();
        return failure != null
                ? failure
                : finals != null
                        ? finals
                        : maintenance != null
                                ? maintenance
                                : sloCustodyExport != null && sloCustodyExport.pendingIoFailure() != null
                                        ? sloCustodyExport.pendingIoFailure()
                                        : migrationCompatibility == null ? null : migrationCompatibility.failure(this);
    }

    boolean operationEnvelopeReady() {
        return !fenced
                && serviceEnvelopeVerified
                && store.localOpenedOwnerEpoch() == lease.ownerEpoch()
                && backend.sourceOperationEnvelopeReady();
    }

    void bindSourceFrameDecode(SourceRecordConsumer actual) {
        final var selected = authorityPreparation;
        if (selected == null || selected.sourcePlanInputs() == null) {
            throw new TargetSourceAuthorityPreparation.InputUnavailable(
                    "Source consumer lacks its original shared frame reservation");
        }
        selected.sourcePlanInputs().bindSourceConsumer(actual);
    }

    TargetWorkerSourceRuntimeFactory.SourceFrameContract sourceFrameContract() {
        final var selected = authorityPreparation;
        if (selected == null || selected.sourcePlanInputs() == null) {
            throw new TargetSourceAuthorityPreparation.InputUnavailable(
                    "actual Source has no original frame reservation");
        }
        return selected.sourcePlanInputs().sourceFrameContract();
    }

    void requireSourcePlanStore(ShardStore actual) {
        backend.requireStore(actual);
    }

    OwnerLease frameOwnerLease() {
        if (fenced) {
            throw new IllegalStateException("original Source frame runtime is fenced");
        }
        return lease;
    }

    void bindArchiveSourceEnvelope(TargetStoreBackend actual) {
        actual.shareSourceOperationEnvelope(backend);
    }

    boolean prepareServiceEnvelope() {
        if (operationEnvelopeReady()) {
            return true;
        }
        final var selected = authorityPreparation;
        if (selected == null) {
            throw new TargetSourceAuthorityPreparation.InputUnavailable(
                    "original Source service-envelope I/O owner unavailable");
        }
        if (!selected.prepareServiceEnvelope()) {
            return false;
        }
        if (!backend.sourceOperationEnvelopeReady()) {
            throw new IllegalStateException("Source service qualification lost its actual Native reservation");
        }
        serviceEnvelopeVerified = true;
        return true;
    }

    void verifyServiceEnvelope(LongSupplier clock) {
        try {
            requireOwner(clock);
            backend.verifySourceOperationEnvelope(
                    new BoundedReadBudget(limits.records(), limits.bytes(), limits.elapsedNanos(), monotonicClock),
                    authorities.reads());
            requireOwner(clock);
        } catch (RuntimeException | Error failure) {
            fence();
            throw failure;
        }
    }

    @Override
    synchronized boolean prepareAuthorities(SourceReplayEntry entry, LongSupplier clock, boolean recovery) {
        final var preparation = authorityPreparation;
        final var tail = preparation == null ? null : preparation.archiveTail(entry);
        return backend.withArchiveTail(tail, () -> prepareAuthoritiesWithArchive(entry, clock, recovery));
    }

    private boolean prepareAuthoritiesWithArchive(SourceReplayEntry entry, LongSupplier clock, boolean recovery) {
        if (!prepareServiceEnvelope()) {
            return false;
        }
        final var oldPrefix = payloadSummaryLegacyPrefix;
        if (oldPrefix != null && !oldPrefix.prepare(this, entry)) {
            return false;
        }
        final var selected = authorityPreparation;
        final var envelope = operationEnvelopeRequest;
        if (envelope != null) {
            if (selected == null) {
                throw new TargetSourceAuthorityPreparation.InputUnavailable(
                        "original Source envelope I/O owner unavailable");
            }
            envelope.requireBackend(backend);
            try {
                if (!selected.prepareOperationEnvelope(entry, envelope)) {
                    return false;
                }
            } catch (RuntimeException | Error failure) {
                fence();
                throw failure;
            }
            operationEnvelopeRequest = null;
            return true;
        }
        if (selected == null && (sloInitialization != null || recoveryOnly)) {
            return true;
        }
        requireSubmission(entry, recovery);
        requireOwner(clock);
        final var migration = migrationCompatibility;
        if (migration != null) {
            final var route = migration.route(this, entry);
            if (route == TargetMigrationCompatibilityRuntime.Route.LEGACY
                    || route == TargetMigrationCompatibilityRuntime.Route.LEGACY_FIRST) {
                return migration.prepare(this, entry);
            }
            if (route == TargetMigrationCompatibilityRuntime.Route.ARCHIVE_LOOKUP
                    || route == TargetMigrationCompatibilityRuntime.Route.ARCHIVE_FIRST
                    || route == TargetMigrationCompatibilityRuntime.Route.ARCHIVE_CLOSED) {
                return migration.prepare(this, entry);
            }
        }
        if (authorityRefresh) {
            if (selected != null
                    && !(authorityRefreshFamily == null
                            ? selected.complete(entry)
                            : selected.refresh(entry, authorityRefreshFamily))) {
                return false;
            }
            authorityRefresh = false;
            authorityRefreshFamily = null;
        }
        final var writerRequest = writerPreparationRequest;
        if (writerRequest != null) {
            if (selected == null) {
                throw new TargetSourceAuthorityPreparation.InputUnavailable(
                        "original writer preparation I/O owner unavailable");
            }
            final boolean ready = selected.prepareWriter(entry, contentFamily(entry), writerRequest);
            if (ready) {
                writerPreparationRequest = null;
            }
            return ready;
        }
        final var tailRequest = archiveTailRequest;
        if (tailRequest != null) {
            if (selected == null) {
                throw new TargetSourceAuthorityPreparation.InputUnavailable(
                        "original archive tail preparation I/O owner unavailable");
            }
            final boolean ready =
                    selected.prepareArchiveTail(entry, TargetSourceAuthorityPreparation.Family.SCOPE_FEES, tailRequest);
            if (ready) {
                archiveTailRequest = null;
            }
            return ready;
        }
        final var budget =
                new BoundedReadBudget(limits.records(), limits.bytes(), limits.elapsedNanos(), monotonicClock);
        try {
            if (entry instanceof SourceReplayRecord command) {
                final var permit =
                        migrationCompatibility == null ? null : migrationCompatibility.nativeCommand(this, command);
                final var replayed = permit == null
                        ? commandReplay.prepareReplayOrExpired(budget, command.command(), entry.position(), () -> {
                            throw new TargetSourceAuthorityPreparation.Required();
                        })
                        : commandReplay.prepareMigrationReplayOrExpired(
                                budget,
                                command.command(),
                                entry.position(),
                                () -> {
                                    throw new TargetSourceAuthorityPreparation.Required();
                                },
                                permit);
                if (replayed.isPresent()) {
                    return true;
                }
            } else {
                final var mutation = ((SourceReplayMutation) entry).mutation();
                if (prepareSystemReplay(budget, (SourceReplayMutation) entry).isPresent()) {
                    return true;
                }
                if (mutation.type() == SystemMutationType.TARGET_RESOURCE_RECLAIM
                        && !new com.nereusstream.delay.runtime.TargetResourceReclaimStore(
                                        backend, scope, lineage, limits.counters(), limits.domains())
                                .requiresInputs(budget, mutation, entry.position())) {
                    return true;
                }
                if (mutation.type() == SystemMutationType.RESOURCE_DELETE_CONFIRMED
                        && !new com.nereusstream.delay.runtime.TargetEvidenceRetirementStore(
                                        backend, scope, lineage, limits.counters(), limits.domains())
                                .requiresConfirmationInputs(budget, mutation, entry.position())) {
                    return true;
                }
            }
        } catch (ReadIncompleteException incomplete) {
            throw new ReadYield(incomplete);
        } catch (com.nereusstream.delay.runtime.TargetMigrationArchivePreparation.TailPreparationRequired requested) {
            archiveTailRequest = requested;
            if (selected == null) {
                throw new TargetSourceAuthorityPreparation.InputUnavailable(
                        "original archive tail preparation I/O owner unavailable");
            }
            final boolean ready =
                    selected.prepareArchiveTail(entry, TargetSourceAuthorityPreparation.Family.SCOPE_FEES, requested);
            if (ready) {
                archiveTailRequest = null;
            }
            return ready;
        } catch (com.nereusstream.delay.runtime.TargetSloWriterOrigin.PreparationRequired requested) {
            writerPreparationRequest = requested;
            if (selected == null) {
                throw new TargetSourceAuthorityPreparation.InputUnavailable(
                        "original writer preparation I/O owner unavailable");
            }
            final boolean ready = selected.prepareWriter(entry, contentFamily(entry), requested);
            if (ready) {
                writerPreparationRequest = null;
            }
            return ready;
        } catch (TargetSourceAuthorityPreparation.Required required) {
            if (required.family() != null) {
                if (required.getCause() != null) {
                    authorityRefresh = true;
                    authorityRefreshFamily = required.family();
                    if (selected != null && !selected.refresh(entry, required.family())) {
                        return false;
                    }
                    authorityRefresh = false;
                    authorityRefreshFamily = null;
                }
                return selected == null || selected.prepare(entry, required.family());
            }
            if (sloFirstRequiresQualification(entry, budget) && !sloScopeQualified()) {
                return false;
            }
            return selected == null || selected.prepare(entry, contentFamily(entry));
        }
        if (sloFirstRequiresQualification(entry, budget) && !sloScopeQualified()) {
            return false;
        }
        return selected == null || selected.prepare(entry, contentFamily(entry));
    }

    /** This selects a wait, never a Source rejection or a substitute for the original first/expiry rules. */
    private boolean sloFirstRequiresQualification(SourceReplayEntry entry, BoundedReadBudget budget) {
        if (sloInitialization != null || recoveryOnly) {
            return false;
        }
        if (entry instanceof SourceReplayMutation mutation
                && !isSloMutation(mutation.mutation())
                && mutation.mutation().type() != SystemMutationType.TARGET_PUBLISH_ADMISSION) {
            return false;
        }
        try {
            return backend.prepareRead(budget, reader -> {
                        if (entry instanceof SourceReplayMutation mutation && isSloMutation(mutation.mutation())) {
                            // These are the existing verifiers' actual expiry facts, independent of E4 qualification.
                            return !sloInputExpired(reader, mutation);
                        }
                        if (entry instanceof SourceReplayRecord
                                || entry instanceof SourceReplayMutation mutation
                                        && mutation.mutation().type() == SystemMutationType.TARGET_PUBLISH_ADMISSION) {
                            final var state = com.nereusstream.delay.runtime.TargetSloObservationVerifier.readState(
                                    reader, scope, lineage);
                            return state != null && state.active();
                        }
                        return false;
                    })
                    .value();
        } catch (ReadIncompleteException incomplete) {
            throw new ReadYield(incomplete);
        }
    }

    private static boolean sloInputExpired(TargetStoreBackend.Reader reader, SourceReplayMutation entry) {
        return reader.closedIngressDeadlineThrough() >= entry.mutation().retryUntilEpochMs()
                || entry.position().brokerPersistenceTimeEpochMs()
                        > entry.mutation().retryUntilEpochMs();
    }

    private boolean sloInputExpired(SourceReplayMutation entry, BoundedReadBudget budget) {
        try {
            return backend.prepareRead(budget, reader -> sloInputExpired(reader, entry))
                    .value();
        } catch (ReadIncompleteException incomplete) {
            throw new ReadYield(incomplete);
        }
    }

    private void requireIncomingSloScopeQualified() {
        if (!sloScopeQualified()) {
            throw new TargetSourceAuthorityPreparation.Required();
        }
    }

    private com.nereusstream.delay.runtime.TargetSloObservationSamples.Authority qualifiedSloSamples(
            com.nereusstream.delay.runtime.TargetSloObservationSamples.Authority original) {
        return new com.nereusstream.delay.runtime.TargetSloObservationSamples.Authority() {
            public void requireSample(
                    com.nereusstream.delay.protocol.TargetSloObservationGeneration generation,
                    com.nereusstream.delay.protocol.TargetSloObservationSample sample,
                    long maximumRetainedBytes) {
                requireIncomingSloScopeQualified();
                original.requireSample(generation, sample, maximumRetainedBytes);
            }

            public void requireCurrent() {
                requireIncomingSloScopeQualified();
                original.requireCurrent();
            }

            public TargetScopeFeeAuthority scopeFees() {
                return original.scopeFees();
            }
        };
    }

    private static boolean needsScopeFees(SystemMutation input) {
        if (isSloWriterControl(input)) {
            return com.nereusstream.delay.protocol.TargetSloWriterControlBody.decode(input.canonicalBody())
                            .admissionScope()
                    != null;
        }
        if (isSloObservationControl(input)) {
            return com.nereusstream.delay.protocol.TargetSloObservationControlBody.decode(input.canonicalBody())
                            .admissionScope()
                    != null;
        }
        return input.type() == SystemMutationType.TARGET_SLO_OBSERVATION
                && com.nereusstream.delay.protocol.TargetSloObservationEventBody.decode(input.canonicalBody())
                                .writerEpoch()
                        != null;
    }

    /** Resolution stays lazy: absent firsts and same-position read-only replay acquire no fee-only material. */
    private ScopeFeeUse scopeFees(SourceReplayMutation entry) {
        return needsScopeFees(entry.mutation()) ? new ScopeFeeUse(entry) : null;
    }

    private final class ScopeFeeUse implements TargetScopeFeeAuthority {
        private final SourceReplayMutation entry;
        private boolean used;

        private ScopeFeeUse(SourceReplayMutation entry) {
            this.entry = entry;
        }

        private TargetScopeFeeAuthority selected() {
            used = true;
            return Objects.requireNonNull(authorities.scopeFees().resolve(entry));
        }

        private TargetStoreBackend.CommitAuthority protect(TargetStoreBackend.CommitAuthority physical) {
            try {
                final var preparation = authorityPreparation;
                return preparation == null ? physical : preparation.protectScopeFees(entry, physical);
            } catch (com.nereusstream.delay.runtime.TargetScopeNativeSettlement.Unavailable unavailable) {
                throw new TargetSourceAuthorityPreparation.Required(
                        TargetSourceAuthorityPreparation.Family.SCOPE_FEES, unavailable);
            } catch (TargetSourceAuthorityPreparation.InputUnavailable unavailable) {
                throw new TargetSourceAuthorityPreparation.Required(
                        TargetSourceAuthorityPreparation.Family.SCOPE_FEES, unavailable);
            }
        }

        public SystemMutation occurrenceInput(
                SystemMutation firstInput,
                com.nereusstream.delay.runtime.TargetResultRecord first,
                com.nereusstream.delay.runtime.TargetResultRecord position) {
            final var held = selected();
            held.requireCurrent();
            final var actual = Objects.requireNonNull(held.occurrenceInput(firstInput, first, position));
            held.requireCurrent();
            return actual;
        }

        public void requireScope(com.nereusstream.delay.protocol.TargetScopeControlObligation scope) {
            final var held = selected();
            held.requireCurrent();
            held.requireScope(scope);
            held.requireCurrent();
        }

        public Payment requireOccurrence(Occurrence occurrence) {
            final var held = selected();
            held.requireCurrent();
            final var payment = Objects.requireNonNull(held.requireOccurrence(occurrence));
            held.requireCurrent();
            return payment;
        }

        public void requireCurrent() {
            try {
                selected().requireCurrent();
            } catch (com.nereusstream.delay.runtime.TargetScopeNativeSettlement.Unavailable unavailable) {
                throw new TargetSourceAuthorityPreparation.Required(
                        TargetSourceAuthorityPreparation.Family.SCOPE_FEES, unavailable);
            } catch (TargetSourceAuthorityPreparation.InputUnavailable unavailable) {
                throw new TargetSourceAuthorityPreparation.Required(
                        TargetSourceAuthorityPreparation.Family.SCOPE_FEES, unavailable);
            }
        }
    }

    private Optional<TargetSystemReplayStore.Prepared> prepareSystemReplay(
            BoundedReadBudget budget, SourceReplayMutation entry) {
        return prepareSystemReplay(budget, entry, scopeFees(entry));
    }

    private Optional<TargetSystemReplayStore.Prepared> prepareSystemReplay(
            BoundedReadBudget budget, SourceReplayMutation entry, ScopeFeeUse fees) {
        try {
            return replay.prepareIfPresent(
                    budget,
                    entry.mutation(),
                    entry.position(),
                    fees == null ? TargetScopeFeeAuthority.UNAVAILABLE : fees);
        } catch (com.nereusstream.delay.runtime.TargetScopeNativeSettlement.Unavailable unavailable) {
            if (needsScopeFees(entry.mutation())) {
                throw new TargetSourceAuthorityPreparation.Required(
                        TargetSourceAuthorityPreparation.Family.SCOPE_FEES, unavailable);
            }
            throw unavailable;
        } catch (TargetSourceAuthorityPreparation.InputUnavailable unavailable) {
            if (needsScopeFees(entry.mutation())) {
                throw new TargetSourceAuthorityPreparation.Required(
                        TargetSourceAuthorityPreparation.Family.SCOPE_FEES, unavailable);
            }
            throw unavailable;
        }
    }

    private static boolean isSloMutation(SystemMutation mutation) {
        return mutation.type() == SystemMutationType.TARGET_SLO_OBSERVATION
                || isSloWriterControl(mutation)
                || isSloObservationControl(mutation);
    }

    @Override
    boolean completeAuthorities(SourceReplayEntry entry) {
        final var migration = migrationCompatibility;
        final var activation = archiveActivation;
        if (activation != null) {
            if (activation.entry() != entry) {
                throw new IllegalStateException("archive activation changed its committed Source event");
            }
            final var preparation =
                    Objects.requireNonNull(authorityPreparation, "original archive activation I/O owner");
            final var actual = preparation.committedArchive(entry, activation.request(), activation.clock());
            if (actual == null) {
                return false;
            }
            if (!Objects.requireNonNull(migration, "original compatibility graph for actual archive transfer")
                    .activateArchive(this, entry, actual, activation.received())) {
                return false;
            }
            archiveActivation = null;
        }
        if (migration != null && !migration.complete(this, entry)) {
            return false;
        }
        final var oldPrefix = payloadSummaryLegacyPrefix;
        if (oldPrefix != null && !oldPrefix.complete(this, entry)) {
            return false;
        }
        final var selected = authorityPreparation;
        if (selected != null && !selected.complete(entry)) {
            return false;
        }
        final var finals = activeSloFinal;
        if (finals != null) {
            if (!finals.complete() || !finals.ioExited()) {
                return false;
            }
            final var through =
                    Objects.requireNonNull(finals.persistedThrough(), "completed original Final Source settlement");
            synchronized (this) {
                if (activeSloFinal != finals) {
                    throw new IllegalStateException("original Final continuation changed before custody transfer");
                }
                if (sloFinalSourceBarrier != null && !through.sameSourceIdentity(sloFinalSourceBarrier)) {
                    throw new IllegalStateException("Final Source settlement changed physical identity");
                }
                if (sloFinalSourceBarrier == null || through.compareTo(sloFinalSourceBarrier) > 0) {
                    sloFinalSourceBarrier = through;
                }
                activeSloFinal = null;
            }
        }
        return true;
    }

    /** Local custody of frames produced by this runtime; previous incarnations still require protected recovery. */
    private void requireSloFinalSourceSettlement(TargetStoreBackend.Reader reader) {
        if (activeSloFinal != null) {
            throw new TargetSourceAuthorityPreparation.InputUnavailable(
                    "original Final continuation has not settled its exact frames");
        }
        final var original = sloFinalSourceBarrier;
        final var maintenance = sloFinalMaintenance;
        final var pending = maintenance == null ? null : maintenance.persistedThrough();
        if (original != null && pending != null && !original.sameSourceIdentity(pending)) {
            throw new IllegalStateException("SLO Final settlement changed physical Source");
        }
        final var through =
                original == null ? pending : pending != null && pending.compareTo(original) > 0 ? pending : original;
        if (through == null) {
            return;
        }
        final var applied = Objects.requireNonNull(reader.source(), "actual Final Source frontier");
        if (!applied.sameSourceIdentity(through) || applied.compareTo(through) < 0) {
            throw new TargetSourceAuthorityPreparation.InputUnavailable(
                    "original persisted Final frames have not reached actual Source apply");
        }
        if (sloFinalSourceBarrier == original) {
            sloFinalSourceBarrier = null;
        }
    }

    @Override
    boolean isAuthorityPreparationRequired(Throwable failure) {
        return failure instanceof TargetSourceAuthorityPreparation.Required
                || failure instanceof com.nereusstream.delay.runtime.TargetSloWriterOrigin.PreparationRequired
                || failure instanceof com.nereusstream.delay.runtime.TargetRetirementPreparation.ViewChanged
                || failure
                        instanceof
                        com.nereusstream.delay.runtime.TargetMigrationArchivePreparation.TailPreparationRequired
                || failure instanceof com.nereusstream.delay.runtime.TargetPayloadObligationSummaryBootstrap.ViewChanged
                || failure instanceof com.nereusstream.delay.runtime.TargetQuotaCapacitySnapshot.ViewChanged;
    }

    private static TargetSourceAuthorityPreparation.Family contentFamily(SourceReplayEntry entry) {
        if (entry instanceof SourceReplayRecord) {
            return TargetSourceAuthorityPreparation.Family.COMMAND;
        }
        final var mutation = ((SourceReplayMutation) entry).mutation();
        if (com.nereusstream.delay.protocol.TargetPayloadSummaryInitializationBody.isControl(mutation)) {
            return TargetSourceAuthorityPreparation.Family.PAYLOAD_SUMMARY;
        }
        if (com.nereusstream.delay.protocol.TargetMigrationControlBody.isControl(mutation)) {
            return TargetSourceAuthorityPreparation.Family.MIGRATION;
        }
        if (mutation.type() == SystemMutationType.TIME_FENCE) {
            return TargetSourceAuthorityPreparation.Family.FENCE;
        }
        if (mutation.type() == SystemMutationType.EXPIRE_GENERATION) {
            return TargetSourceAuthorityPreparation.Family.EXPIRY;
        }
        if (mutation.type() == SystemMutationType.TARGET_PUBLISH_ADMISSION) {
            return TargetSourceAuthorityPreparation.Family.ADMISSION;
        }
        if (mutation.type() == SystemMutationType.PUBLISH_OUTCOME
                || mutation.type() == SystemMutationType.EVIDENCE_RESOLUTION) {
            return TargetSourceAuthorityPreparation.Family.OUTCOME;
        }
        if (mutation.type() == SystemMutationType.RESOURCE_RETIRE_INTENT
                || mutation.type() == SystemMutationType.RESOURCE_DELETE_CONFIRMED) {
            return TargetSourceAuthorityPreparation.Family.RETIREMENT;
        }
        if (mutation.type() == SystemMutationType.TARGET_RESOURCE_RECLAIM) {
            return TargetSourceAuthorityPreparation.Family.RECLAIM;
        }
        if (mutation.type() == SystemMutationType.TARGET_SLO_OBSERVATION) {
            return TargetSourceAuthorityPreparation.Family.SLO_EVENT;
        }
        if (com.nereusstream.delay.protocol.TargetParentControlCreditBody.isControl(mutation)) {
            return TargetSourceAuthorityPreparation.Family.PARENT_CONTROL_CREDIT;
        }
        if (com.nereusstream.delay.protocol.TargetScopeControlObligationBody.isControl(mutation)) {
            return TargetSourceAuthorityPreparation.Family.SCOPE_OBLIGATION;
        }
        if (isProtocolActivation(mutation)) {
            return TargetSourceAuthorityPreparation.Family.ACTIVATION;
        }
        if (isSloWriterControl(mutation)) {
            return TargetSourceAuthorityPreparation.Family.SLO_WRITER;
        }
        if (isSloObservationControl(mutation)) {
            return TargetSourceAuthorityPreparation.Family.SLO_MODE;
        }
        if (isChannelControl(mutation)) {
            return TargetSourceAuthorityPreparation.Family.CHANNEL;
        }
        if (isTargetClose(mutation)) {
            return TargetSourceAuthorityPreparation.Family.CLOSE;
        }
        if (isMembershipControl(mutation)) {
            return TargetSourceAuthorityPreparation.Family.MEMBERSHIP;
        }
        if (isNativePolicyControl(mutation)) {
            return TargetSourceAuthorityPreparation.Family.NATIVE_POLICY;
        }
        return TargetSourceAuthorityPreparation.Family.GRANT;
    }

    /** Requires prior explicit activation, including persisted Owner epoch and the reached source barrier. */
    public TargetSourceApplyRuntime(
            final TargetStoreBootstrap.Initialized initialized,
            final ShardStore store,
            final SourceAssignment assignment,
            final OwnerLease lease,
            final Authorities authorities,
            final Limits limits,
            final LongSupplier monotonicClock) {
        this(
                Objects.requireNonNull(initialized, "initialized").backend(),
                initialized.root(),
                store,
                assignment,
                lease,
                authorities,
                limits,
                monotonicClock,
                false,
                () -> {},
                initialized,
                null);
    }

    /** Recovery composition uses only the root reconstructed from the persisted fixed Shard anchor. */
    public TargetSourceApplyRuntime(
            final TargetStoreBootstrap.Reopened reopened,
            final ShardStore store,
            final SourceAssignment assignment,
            final OwnerLease lease,
            final Authorities authorities,
            final Limits limits,
            final LongSupplier monotonicClock) {
        this(
                Objects.requireNonNull(reopened, "reopened").backend(),
                reopened.root(),
                store,
                assignment,
                lease,
                authorities,
                limits,
                monotonicClock,
                false,
                () -> {},
                null,
                reopened);
    }

    /** Internal replay target; never exposed as an active Worker, Publisher, GC or ACK source runtime. */
    static TargetSourceApplyRuntime recovery(
            TargetStoreBootstrap.Reopened reopened,
            ShardStore store,
            SourceAssignment assignment,
            OwnerLease lease,
            Authorities authorities,
            Limits limits,
            LongSupplier monotonicClock,
            Runnable protection) {
        Objects.requireNonNull(reopened, "reopened");
        return new TargetSourceApplyRuntime(
                reopened.backend(),
                reopened.root(),
                store,
                assignment,
                lease,
                authorities,
                limits,
                monotonicClock,
                true,
                Objects.requireNonNull(protection, "protection"),
                null,
                reopened);
    }

    private TargetSourceApplyRuntime(
            final TargetStoreBackend openedBackend,
            final TargetQuotaIncarnation root,
            final ShardStore store,
            final SourceAssignment assignment,
            final OwnerLease lease,
            final Authorities authorities,
            final Limits limits,
            final LongSupplier monotonicClock,
            final boolean recoveryOnly,
            final Runnable recoveryProtection,
            final TargetStoreBootstrap.Initialized sloInitialization,
            final TargetStoreBootstrap.Reopened sloReopening) {
        this.store = Objects.requireNonNull(store, "store");
        backend = Objects.requireNonNull(openedBackend, "backend");
        backend.requireStore(store);
        metadata = store.metadata();
        final var exactRoot = Objects.requireNonNull(root, "root");
        scope = exactRoot.scope();
        this.assignment = Objects.requireNonNull(assignment, "assignment");
        this.lease = Objects.requireNonNull(lease, "lease");
        this.authorities = Objects.requireNonNull(authorities, "authorities");
        this.limits = Objects.requireNonNull(limits, "limits");
        this.monotonicClock = Objects.requireNonNull(monotonicClock, "monotonicClock");
        this.recoveryOnly = recoveryOnly;
        this.recoveryProtection = recoveryProtection;
        this.sloReopening = sloReopening;
        final var install = store.recoveryMetadata().installState();
        if (!recoveryOnly
                && install != null
                && (install.phase() == com.nereusstream.delay.protocol.RecoveryInstallPhase.INSTALLED
                        || install.phase() == com.nereusstream.delay.protocol.RecoveryInstallPhase.STAGED)) {
            throw new IllegalStateException("Target active source requires completed checkpoint recovery");
        }
        if (!scope.shard().equals(lease.shardId())
                || !scope.shard().equals(assignment.shardId())
                || lease.context() == null
                || !Arrays.equals(lease.sourceAssignmentId(), assignment.assignmentId())
                || lease.sourceAssignmentEpoch() != assignment.assignmentEpoch()
                || lease.state()
                        != (recoveryOnly ? ShardLifecycleState.CATCHING_UP : ShardLifecycleState.ACTIVE_FOR_COMMANDS)
                || store.runtimeMetadata().lastOpenedOwnerEpoch() != lease.ownerEpoch()
                || !recoveryOnly && !assignment.activationBarrier().reachedBy(store.appliedShardLogPosition())) {
            throw new IllegalArgumentException("Target source runtime lacks exact active Owner/assignment/Store state");
        }
        boolean initializedAtCurrentSource = false;
        if (!recoveryOnly) {
            // ACTIVE lease alone cannot expose Claims left behind by a previous process or restore.
            final var claimCheck = backend.prepareRead(
                    new BoundedReadBudget(limits.records(), limits.bytes(), limits.elapsedNanos(), monotonicClock),
                    reader -> {
                        final var first = reader.first(
                                ColumnFamily.INFLIGHT,
                                new byte[] {TargetKeyCodec.CLAIM_TAG, TargetKeyCodec.KEY_FORMAT},
                                new byte[] {TargetKeyCodec.CLAIM_TAG + 1},
                                java.util.List.of());
                        if (first != null) {
                            throw new IllegalStateException(
                                    "Target startup must finish protected reversible Claim recovery before exposure");
                        }
                        reader.requireWithinElapsedBudget();
                        return sloInitialization != null
                                && reader.source() != null
                                && Arrays.equals(
                                        reader.source().canonicalBytes(),
                                        sloInitialization.result().appliedSourcePosition())
                                && Arrays.equals(
                                        reader.aggregate().accountingIncarnation(),
                                        exactRoot.identity().accountingIncarnation());
                    });
            initializedAtCurrentSource =
                    backend.completeRead(claimCheck, (actual, actualScope) -> new TargetStoreBackend.CommitGuard() {
                        @Override
                        public void requireCurrent() {
                            if (store.runtimeMetadata().lastOpenedOwnerEpoch() != lease.ownerEpoch()) {
                                throw new IllegalStateException("Target startup Owner epoch changed during Claim gate");
                            }
                        }

                        @Override
                        public void close() {}
                    });
        }
        // A retained bootstrap handle cannot qualify a Source that has since advanced through recovery or work.
        this.sloInitialization = initializedAtCurrentSource ? sloInitialization : null;
        lineage = exactRoot.recoveryLineage();
        grants = new TargetQuotaGrantStore(backend, scope, lineage, limits.counters(), limits.domains());
        targetAdmissions =
                new TargetPublishAdmissionStore(backend, scope, lineage, limits.counters(), 1, limits.domains());
        publishRecoveryDiscovery = new TargetPublishRecoveryDiscovery(backend, scope, lineage);
        reclaimDiscovery = new com.nereusstream.delay.runtime.TargetResourceReclaimDiscovery(backend, scope, lineage);
        targetOutcomes = new TargetPublishOutcomeStore(backend, scope, lineage, limits.counters(), 1, limits.domains());
        fences = new TargetTimeFenceStore(backend, scope, lineage, limits.counters(), limits.domains());
        expiryDiscovery = new TargetExpiryDiscoveryStore(backend, scope);
        expiries = new TargetExpireGenerationStore(backend, scope, lineage, limits.counters(), limits.domains());
        closes = new TargetCloseStore(backend, scope, lineage, limits.counters(), limits.domains());
        membershipControls =
                new TargetMembershipControlStore(backend, scope, lineage, limits.counters(), limits.domains());
        nativePolicyControls =
                new TargetNativePolicyControlStore(backend, scope, lineage, limits.counters(), limits.domains());
        channelControls = new com.nereusstream.delay.runtime.TargetChannelControlStore(
                backend, scope, lineage, limits.counters(), limits.domains());
        replay = new TargetSystemReplayStore(backend, scope, lineage, limits.counters(), limits.domains());
        commandReplay = new TargetCommandReplayStore(backend, scope, lineage, limits.counters(), limits.domains());
        commands = new TargetCommandStore(backend, scope, lineage, limits.counters(), limits.domains());
        backend.bindTargetQueueHeadCache(targetQueueHeadCache);
    }

    /** Requires a broker factory's accepted assignment to match this activated Target runtime exactly. */
    public void requireAcceptedAssignment(final SourceAssignment acceptedAssignment) {
        if (!assignment.sameIdentity(Objects.requireNonNull(acceptedAssignment, "acceptedAssignment"))) {
            throw new IllegalArgumentException("Target source runtime uses a different accepted assignment");
        }
    }

    /** Exact assignment whose activation barrier this runtime has validated against its Store frontier. */
    public SourceAssignment acceptedAssignment() {
        return assignment;
    }

    /** Additional local material-use check; existing authoritative Owner/Source guards remain responsible for I/O. */
    void requireLocalSourceTransportOwner(
            SourceAssignment expected, com.nereusstream.delay.protocol.OwnerIdentity owner, long now) {
        requireAcceptedAssignment(expected);
        synchronized (ownerStateLock) {
            if (fenced
                    || recoveryOnly
                    || lease.state() != ShardLifecycleState.ACTIVE_FOR_COMMANDS
                    || lease.ownerEpoch() != owner.ownerEpoch()
                    || !Bytes.constantTimeEquals(lease.leaseToken(), owner.leaseFencingDigest())
                    || now < lastOwnerTime
                    || !lease.validAt(now)) {
                throw new IllegalStateException("Source material use lost its original active Owner");
            }
        }
    }

    synchronized void bindTargetQueueChangeSignal(final TargetStoreBackend.TargetQueueChangeSignal signal) {
        backend.bindTargetQueueChangeSignal(signal);
    }

    synchronized void unbindTargetQueueChangeSignal(final TargetStoreBackend.TargetQueueChangeSignal signal) {
        backend.unbindTargetQueueChangeSignal(signal);
    }

    synchronized void configureTargetQueueHeadCache(final int maximumEntries) {
        targetQueueHeadCache.configure(maximumEntries);
    }

    @Override
    synchronized void bind(final WorkClassExecutionRegistry registry) {
        if (workClasses != null && workClasses != registry) {
            throw new IllegalStateException("Target source runtime is bound to another work-class registry");
        }
        store.sharedResources().bindWorkClassExecutionRegistry(registry);
        workClasses = registry;
    }

    /** Builds Close GC on this exact active Owner, Store and shared WorkClass graph. */
    public synchronized TargetReservationClosureWorkClassExecutor newCloseGcExecutor(
            final WorkClassExecutionRegistry registry,
            final TargetReservationControls.Authority controls,
            final TargetReservationClosureWorkClassExecutor.Limits gcLimits,
            final TargetStoreBackend.CommitAuthority physicalWrites,
            final TargetQuotaDelta.ReservationClosureAuthority closureQuota,
            final TargetQuotaDelta.ReservationExpiryAuthority expiryQuota,
            final TargetQuotaDelta.CloseCursorAuthority cursorQuota,
            final LongSupplier ownerClock) {
        if (workClasses == null || workClasses != Objects.requireNonNull(registry, "registry")) {
            throw new IllegalStateException("Close GC requires the bound Target source WorkClass graph");
        }
        Objects.requireNonNull(physicalWrites, "physicalWrites");
        final var clock = Objects.requireNonNull(ownerClock, "ownerClock");
        requireGcOwner(clock);
        return new TargetReservationClosureWorkClassExecutor(
                registry,
                backend,
                scope,
                lineage,
                limits.domains(),
                controls,
                gcLimits,
                () -> requireGcOwner(clock),
                (actual, actualScope) -> {
                    requireGcOwner(clock);
                    return gcGuard(authorities.reads().acquire(actual, actualScope), actual, actualScope, clock);
                },
                (actual, actualScope, mutation) -> {
                    final var stamp = mutation.quota().counters().mutation();
                    if (!stamp.reservationClosure() && !stamp.reservationExpiry() && !stamp.reservationCloseCursor()) {
                        throw new IllegalStateException("Close GC cannot commit another mutation kind");
                    }
                    requireGcOwner(clock);
                    return gcGuard(physicalWrites.acquire(actual, actualScope, mutation), actual, actualScope, clock);
                },
                closureQuota,
                expiryQuota,
                cursorQuota,
                monotonicClock);
    }

    /** Builds ordinary reservation expiry on the same exact Owner, Store and WorkClass graph. */
    public synchronized TargetReservationExpiryWorkClassExecutor newExpiryGcExecutor(
            final WorkClassExecutionRegistry registry,
            final TargetReservationControls.Authority controls,
            final TargetReservationExpiryWorkClassExecutor.Limits gcLimits,
            final TargetStoreBackend.CommitAuthority physicalWrites,
            final TargetQuotaDelta.ReservationExpiryAuthority expiryQuota,
            final LongSupplier ownerClock) {
        if (workClasses == null || workClasses != Objects.requireNonNull(registry, "registry")) {
            throw new IllegalStateException("expiry GC requires the bound Target source WorkClass graph");
        }
        Objects.requireNonNull(physicalWrites, "physicalWrites");
        final var clock = Objects.requireNonNull(ownerClock, "ownerClock");
        requireGcOwner(clock);
        return new TargetReservationExpiryWorkClassExecutor(
                registry,
                new TargetReservationExpiryStore(backend, scope, lineage, limits.domains(), controls),
                gcLimits,
                () -> requireGcOwner(clock),
                (actual, actualScope) -> {
                    requireGcOwner(clock);
                    return gcGuard(authorities.reads().acquire(actual, actualScope), actual, actualScope, clock);
                },
                (actual, actualScope, mutation) -> {
                    if (!mutation.quota().counters().mutation().reservationExpiry()) {
                        throw new IllegalStateException("expiry GC cannot commit another mutation kind");
                    }
                    requireGcOwner(clock);
                    return gcGuard(physicalWrites.acquire(actual, actualScope, mutation), actual, actualScope, clock);
                },
                expiryQuota,
                monotonicClock);
    }

    /** Provides one bounded alternating Close/expiry action per caller-driven maintenance turn. */
    public synchronized TargetReservationGcRuntime newReservationGcRuntime(
            final WorkClassExecutionRegistry registry,
            final TargetReservationControls.Authority controls,
            final TargetReservationClosureWorkClassExecutor.Limits closeLimits,
            final TargetReservationExpiryWorkClassExecutor.Limits expiryLimits,
            final TargetStoreBackend.CommitAuthority physicalWrites,
            final TargetQuotaDelta.ReservationClosureAuthority closureQuota,
            final TargetQuotaDelta.ReservationExpiryAuthority expiryQuota,
            final TargetQuotaDelta.CloseCursorAuthority cursorQuota,
            final LongSupplier ownerClock) {
        if (maintenanceRuntime != null) {
            throw new IllegalStateException("Target reservation GC runtime is already bound to this Owner");
        }
        final var closeGc = newCloseGcExecutor(
                registry, controls, closeLimits, physicalWrites, closureQuota, expiryQuota, cursorQuota, ownerClock);
        final var expiryGc =
                newExpiryGcExecutor(registry, controls, expiryLimits, physicalWrites, expiryQuota, ownerClock);
        maintenanceRuntime =
                new TargetReservationGcRuntime(registry, scope.shard(), lease.ownerEpoch(), closeGc, expiryGc);
        return maintenanceRuntime;
    }

    synchronized void requireWorkerStore(final ShardStore expectedStore, final SharedRocksDbResources resources) {
        if (store != Objects.requireNonNull(expectedStore, "store")
                || store.sharedResources() != Objects.requireNonNull(resources, "resources")) {
            throw new IllegalArgumentException("Target Worker requires the exact source Store resource graph");
        }
    }

    /** Borrows this active runtime's exact Native backend; no new root, Store or resource graph is created. */
    synchronized TargetStoreBackend migrationMaintenanceBackend(
            final ShardStore actualStore, final SharedRocksDbResources resources) {
        requireWorkerStore(actualStore, resources);
        if (recoveryOnly) {
            throw new IllegalStateException("Target recovery cannot lend an active migration maintenance backend");
        }
        requireMigrationLocalCurrent();
        backend.requireStore(actualStore);
        return backend;
    }

    /** Capture outside SDK locks; the returned original-owner token performs only local volatile checks. */
    public Runnable managementMaintenanceLocalGuard(
            final ShardStore actualStore,
            final SharedRocksDbResources resources,
            final OwnerIdentity actualOwner,
            final LongSupplier clock) {
        Objects.requireNonNull(clock, "management owner clock");
        final OwnerLease original;
        synchronized (this) {
            requireWorkerStore(actualStore, resources);
            backend.requireStore(actualStore);
            requirePublicationOwner(Objects.requireNonNull(actualOwner, "actual management Owner"), clock);
            if (recoveryOnly) {
                throw new IllegalStateException("recovery Source cannot lend an active management SDK token");
            }
            original = lease;
        }
        return () -> {
            final var current = lease;
            final long now = clock.getAsLong();
            if (fenced
                    || actualStore.closeFenceRaised()
                    || current == null
                    || !current.sameIdentity(original)
                    || current.state() != ShardLifecycleState.ACTIVE_FOR_COMMANDS
                    || now < lastOwnerTime
                    || !current.validAt(now)
                    || current.ownerEpoch() != actualOwner.ownerEpoch()
                    || !Bytes.constantTimeEquals(current.leaseToken(), actualOwner.leaseFencingDigest())) {
                throw new IllegalStateException("management SDK token lost its original active Source Owner");
            }
        };
    }

    Runnable migrationArchiveLocalGuard(
            final ShardStore actualStore, final SharedRocksDbResources resources, final LongSupplier clock) {
        final OwnerLease original;
        synchronized (this) {
            requireWorkerStore(actualStore, resources);
            backend.requireStore(actualStore);
            requireOwner(Objects.requireNonNull(clock));
            requireAcceptedAssignment(assignment);
            original = lease;
        }
        return () -> {
            final var current = lease;
            final long now = clock.getAsLong();
            if (fenced
                    || actualStore.closeFenceRaised()
                    || current == null
                    || !current.sameIdentity(original)
                    || current.state() != ShardLifecycleState.ACTIVE_FOR_COMMANDS
                            && current.state() != ShardLifecycleState.CATCHING_UP
                    || now < lastOwnerTime
                    || !current.validAt(now)) {
                throw new IllegalStateException("archive runtime lost its original local Source/Owner binding");
            }
        };
    }

    synchronized TargetStoreBackend.ReadAuthority migrationMaintenanceReads(final LongSupplier clock) {
        requireGcOwner(Objects.requireNonNull(clock, "migration maintenance owner clock"));
        return workerReads(clock);
    }

    synchronized void requireRuntimeLimits(final Limits expected) {
        if (!limits.equals(Objects.requireNonNull(expected, "expected"))) {
            throw new IllegalArgumentException("Target Source limits differ from the Worker configuration");
        }
    }

    synchronized TargetSourceBacklog.Cut captureSourceBacklogCut(final LongSupplier ownerClock) {
        requireGcOwner(ownerClock);
        final var applied = Objects.requireNonNull(store.appliedShardLogPosition(), "initialized Target Source");
        final var cut = new TargetSourceBacklog.Cut(applied, () -> {
            requireGcOwner(ownerClock);
            if (!Arrays.equals(
                    applied.canonicalBytes(),
                    Objects.requireNonNull(store.appliedShardLogPosition(), "initialized Target Source")
                            .canonicalBytes())) {
                throw new IllegalStateException("Target Source backlog cut advanced during observation");
            }
            requireGcOwner(ownerClock);
        });
        cut.requireCurrent();
        return cut;
    }

    /**
     * Commits one selected Target head under the active Owner and Store graph. The supplied write
     * authority must also protect current time, policy, permits and the complete Owner identity.
     */
    synchronized TargetClaimRecord claim(
            final BoundedReadBudget budget,
            final TargetHeadRef selected,
            final OwnerIdentity owner,
            final long nowEpochMs,
            final long deadlineEpochMs,
            final long executionBytes,
            final byte[] operationDigest,
            final TargetQuotaDelta.LocalClaimAuthority quota,
            final TargetStoreBackend.CommitAuthority physicalWrites,
            final LongSupplier ownerClock) {
        return claim(
                budget,
                selected,
                owner,
                nowEpochMs,
                deadlineEpochMs,
                executionBytes,
                operationDigest,
                quota,
                physicalWrites,
                ownerClock,
                null);
    }

    synchronized TargetClaimRecord claim(
            final BoundedReadBudget budget,
            final TargetHeadRef selected,
            final OwnerIdentity owner,
            final long nowEpochMs,
            final long deadlineEpochMs,
            final long executionBytes,
            final byte[] operationDigest,
            final TargetQuotaDelta.LocalClaimAuthority quota,
            final TargetStoreBackend.CommitAuthority physicalWrites,
            final LongSupplier ownerClock,
            final com.nereusstream.delay.protocol.HandoffPolicyHeadRef policyHead) {
        final var clock = Objects.requireNonNull(ownerClock, "ownerClock");
        requireGcOwner(clock);
        final var exactOwner = Objects.requireNonNull(owner, "owner");
        if (exactOwner.ownerEpoch() != lease.ownerEpoch()
                || !Bytes.constantTimeEquals(exactOwner.leaseFencingDigest(), lease.leaseToken())) {
            throw new IllegalStateException("Target Claim Owner identity differs from the active lease");
        }
        final var claims =
                new TargetClaimStore(backend, scope, lineage, limits.domains(), Objects.requireNonNull(quota, "quota"));
        final var prepared = claims.prepareClaim(
                budget, selected, exactOwner, nowEpochMs, deadlineEpochMs, executionBytes, operationDigest, policyHead);
        claims.commit(prepared, (actual, actualScope, mutation) -> {
            if (!mutation.quota().counters().mutation().isLocalClaim()) {
                throw new IllegalStateException("Target Claim cannot commit another mutation kind");
            }
            requireGcOwner(clock);
            return gcGuard(
                    Objects.requireNonNull(physicalWrites, "physicalWrites").acquire(actual, actualScope, mutation),
                    actual,
                    actualScope,
                    clock);
        });
        return prepared.claim();
    }

    /** Restores only an unadmitted, exact Claim under the same active Owner and Store guards. */
    synchronized boolean claimStillCurrent(
            final BoundedReadBudget budget,
            final TargetClaimRecord claim,
            final TargetQuotaDelta.LocalClaimAuthority quota,
            final LongSupplier clock) {
        requireGcOwner(clock);
        return new TargetClaimStore(backend, scope, lineage, limits.domains(), quota)
                .isCurrent(budget, claim, workerReads(clock));
    }

    synchronized void revokeClaim(
            final BoundedReadBudget budget,
            final TargetClaimRecord expected,
            final byte[] operationDigest,
            final TargetQuotaDelta.LocalClaimAuthority quota,
            final TargetStoreBackend.CommitAuthority physicalWrites,
            final LongSupplier ownerClock) {
        final var clock = Objects.requireNonNull(ownerClock, "ownerClock");
        requireGcOwner(clock);
        final var exact = Objects.requireNonNull(expected, "expected");
        if (exact.owner().ownerEpoch() != lease.ownerEpoch()
                || !Bytes.constantTimeEquals(exact.owner().leaseFencingDigest(), lease.leaseToken())) {
            throw new IllegalStateException("Target revoke Owner identity differs from the active lease");
        }
        final var claims =
                new TargetClaimStore(backend, scope, lineage, limits.domains(), Objects.requireNonNull(quota, "quota"));
        final var prepared = claims.prepareRevoke(budget, exact, exact.owner(), operationDigest);
        claims.commit(prepared, (actual, actualScope, mutation) -> {
            if (!mutation.quota().counters().mutation().isLocalClaim()) {
                throw new IllegalStateException("Target revoke cannot commit another mutation kind");
            }
            requireGcOwner(clock);
            return gcGuard(
                    Objects.requireNonNull(physicalWrites, "physicalWrites").acquire(actual, actualScope, mutation),
                    actual,
                    actualScope,
                    clock);
        });
    }

    /** Rebuilds bounded Target head summaries without granting Claim or Producer authority. */
    synchronized TargetQueueSnapshotReader.Page scanTargetQueues(
            final BoundedReadBudget budget,
            final TargetPartitionId after,
            final int maximumTargets,
            final LongSupplier ownerClock) {
        final var clock = Objects.requireNonNull(ownerClock, "ownerClock");
        requireGcOwner(clock);
        return new TargetQueueSnapshotReader(backend, limits.domains(), targetQueueHeadCache)
                .scan(budget, after, maximumTargets, workerReads(clock));
    }

    synchronized Optional<TargetQueueSnapshotReader.Entry> readTargetQueue(
            final BoundedReadBudget budget, final TargetPartitionId target, final LongSupplier ownerClock) {
        final var clock = Objects.requireNonNull(ownerClock, "ownerClock");
        requireGcOwner(clock);
        return new TargetQueueSnapshotReader(backend, limits.domains(), targetQueueHeadCache)
                .readTarget(budget, target, workerReads(clock));
    }

    synchronized TargetPublishAdmissionBody preparePublishAdmission(
            final BoundedReadBudget budget,
            final TargetClaimRecord claim,
            final com.nereusstream.delay.protocol.TargetChannelIdentity channel,
            final com.nereusstream.delay.protocol.ProfileRef capability,
            final byte[] artifacts,
            final long retryUntilEpochMs,
            final com.nereusstream.delay.protocol.CapacityVector commitment,
            final com.nereusstream.delay.protocol.CapacityVector allocated,
            final com.nereusstream.delay.protocol.TrustedUtcIntervalEvidence time,
            final com.nereusstream.delay.semantic.TargetNativePolicyAuthority policies,
            final LongSupplier clock) {
        return preparePublishAdmission(
                budget,
                claim,
                channel,
                capability,
                artifacts,
                retryUntilEpochMs,
                commitment,
                allocated,
                time,
                policies,
                null,
                clock);
    }

    synchronized TargetPublishAdmissionBody preparePublishAdmission(
            final BoundedReadBudget budget,
            final TargetClaimRecord claim,
            final com.nereusstream.delay.protocol.TargetChannelIdentity channel,
            final com.nereusstream.delay.protocol.ProfileRef capability,
            final byte[] artifacts,
            final long retryUntilEpochMs,
            final com.nereusstream.delay.protocol.CapacityVector commitment,
            final com.nereusstream.delay.protocol.CapacityVector allocated,
            final com.nereusstream.delay.protocol.TrustedUtcIntervalEvidence time,
            final com.nereusstream.delay.semantic.TargetNativePolicyAuthority policies,
            final com.nereusstream.delay.protocol.TargetKafkaReceiptBinding kafkaReceipt,
            final LongSupplier clock) {
        requireGcOwner(clock);
        if (claim.owner().ownerEpoch() != lease.ownerEpoch()
                || !Bytes.constantTimeEquals(claim.owner().leaseFencingDigest(), lease.leaseToken())) {
            throw new IllegalStateException("Admission Claim differs from the current Owner lease");
        }
        final var body = targetAdmissions.prepareBody(
                budget,
                claim,
                channel,
                capability,
                artifacts,
                retryUntilEpochMs,
                commitment,
                allocated,
                time,
                policies,
                kafkaReceipt,
                workerReads(clock));
        requireGcOwner(clock);
        return body;
    }

    synchronized void requireNativeOwnership(
            final BoundedReadBudget budget,
            final TargetPublishAdmissionStore.Applied applied,
            final com.nereusstream.delay.protocol.TrustedUtcIntervalEvidence time,
            final LongSupplier clock) {
        requireGcOwner(clock);
        final var owner = applied.body().owner();
        if (owner.ownerEpoch() != lease.ownerEpoch()
                || !Bytes.constantTimeEquals(owner.leaseFencingDigest(), lease.leaseToken())) {
            throw new IllegalStateException("Native first ownership belongs to another Owner lease");
        }
        targetAdmissions.requireNativeOwnership(budget, applied, time, workerReads(clock));
        requireGcOwner(clock);
    }

    synchronized TargetPublishAdmissionStore.Applied readAppliedAdmission(
            final BoundedReadBudget budget, final SystemMutation image, final LongSupplier ownerClock) {
        final var clock = Objects.requireNonNull(ownerClock, "ownerClock");
        requireGcOwner(clock);
        final var applied = targetAdmissions.readApplied(budget, image, workerReads(clock));
        final var owner = applied.body().owner();
        if (owner.ownerEpoch() != lease.ownerEpoch()
                || !Bytes.constantTimeEquals(owner.leaseFencingDigest(), lease.leaseToken())) {
            throw new IllegalStateException("Target first-send Admission belongs to another Owner");
        }
        requireGcOwner(clock);
        return applied;
    }

    synchronized com.nereusstream.delay.runtime.TargetPublishOutcomeStore.NegativeOutcome readNegativeOutcome(
            final BoundedReadBudget budget,
            final byte[] mappingId,
            final SystemMutation admission,
            final SystemMutation outcome,
            final com.nereusstream.delay.protocol.PulsarRecordTemplate template,
            final LongSupplier clock) {
        requireGcOwner(clock);
        final var proof =
                targetOutcomes.readNegativeOutcome(budget, mappingId, admission, outcome, template, workerReads(clock));
        requireGcOwner(clock);
        return proof;
    }

    synchronized TargetPublishAdmissionStore.Recovery readRecoveryAdmission(
            final BoundedReadBudget budget, final SystemMutation image, final LongSupplier ownerClock) {
        final var clock = Objects.requireNonNull(ownerClock, "ownerClock");
        requireGcOwner(clock);
        final var recovery = targetAdmissions.readRecovery(budget, image, workerReads(clock));
        requireGcOwner(clock);
        return recovery;
    }

    synchronized com.nereusstream.delay.runtime.TargetPublishOutcomeStore.KafkaUnknown readKafkaUnknown(
            BoundedReadBudget budget, SystemMutation admission, LongSupplier clock) {
        requireGcOwner(clock);
        final var result = targetOutcomes.readKafkaUnknown(budget, admission, workerReads(clock));
        requireGcOwner(clock);
        return result;
    }

    synchronized TargetPublishOutcomeStore.PulsarUnknown readPulsarUnknown(
            BoundedReadBudget budget, SystemMutation admission, LongSupplier clock) {
        requireGcOwner(clock);
        final var result = targetOutcomes.readPulsarUnknown(budget, admission, workerReads(clock));
        requireGcOwner(clock);
        return result;
    }

    synchronized TargetPublishOutcomeStore.KafkaRecoveryPending readKafkaRecoveryPending(
            BoundedReadBudget budget,
            SystemMutation admission,
            com.nereusstream.delay.protocol.TargetKafkaReceiptMapping mapping,
            LongSupplier clock) {
        requireGcOwner(clock);
        final var result = targetOutcomes.readKafkaRecoveryPending(budget, admission, mapping, workerReads(clock));
        requireGcOwner(clock);
        return result;
    }

    synchronized boolean kafkaMappingSettled(
            BoundedReadBudget budget,
            SystemMutation admission,
            com.nereusstream.delay.protocol.TargetKafkaReceiptMapping mapping,
            LongSupplier clock) {
        requireGcOwner(clock);
        final boolean result = targetOutcomes.kafkaMappingSettled(budget, admission, mapping, workerReads(clock));
        requireGcOwner(clock);
        return result;
    }

    synchronized TargetPublishRecoveryDiscovery.Page discoverPublishRecovery(
            final BoundedReadBudget budget,
            final TargetPublishRecoveryDiscovery.Cursor continuation,
            final int maximumRows,
            final LongSupplier ownerClock) {
        final var clock = Objects.requireNonNull(ownerClock, "ownerClock");
        requireGcOwner(clock);
        final var page = publishRecoveryDiscovery.scan(budget, continuation, maximumRows, workerReads(clock));
        requireGcOwner(clock);
        return page;
    }

    synchronized TargetPublishRecoveryDiscovery.Page discoverKafkaUnknown(
            BoundedReadBudget reads,
            TargetPublishRecoveryDiscovery.Cursor continuation,
            int maximumRows,
            LongSupplier clock) {
        requireGcOwner(clock);
        final var page =
                publishRecoveryDiscovery.scanKafkaUnknown(reads, continuation, maximumRows, workerReads(clock));
        requireGcOwner(clock);
        return page;
    }

    synchronized TargetPublishRecoveryDiscovery.Page discoverPulsarUnknown(
            BoundedReadBudget reads,
            TargetPublishRecoveryDiscovery.Cursor continuation,
            int maximumRows,
            LongSupplier clock) {
        requireGcOwner(clock);
        final var page =
                publishRecoveryDiscovery.scanPulsarUnknown(reads, continuation, maximumRows, workerReads(clock));
        requireGcOwner(clock);
        return page;
    }

    synchronized boolean publishRecoveryStillPending(
            BoundedReadBudget reads, TargetPublishRecoveryDiscovery.Reference reference, LongSupplier clock) {
        requireGcOwner(clock);
        final boolean current = publishRecoveryDiscovery.stillPending(reads, reference, workerReads(clock));
        requireGcOwner(clock);
        return current;
    }

    synchronized void requirePublishRecoveryOwner(final LongSupplier ownerClock) {
        requireGcOwner(Objects.requireNonNull(ownerClock, "ownerClock"));
    }

    synchronized TargetWorkerChannelInventory newChannelInventory(
            TargetWorkerChannelInventory.Limits limits, LongSupplier clock, LongSupplier nanos) {
        requireGcOwner(clock);
        return new TargetWorkerChannelInventory(this, lineage, limits, clock, nanos);
    }

    synchronized <T> T readChannelInventory(
            BoundedReadBudget budget,
            java.util.function.Function<TargetStoreBackend.Reader, T> reader,
            LongSupplier clock) {
        requireGcOwner(clock);
        final T value = backend.guardedRead(budget, reader, workerReads(clock));
        requireGcOwner(clock);
        return value;
    }

    synchronized com.nereusstream.delay.protocol.CanonicalTargetPartition requirePublicationChannel(
            com.nereusstream.delay.protocol.TargetChannelIdentity channel,
            boolean newWork,
            BoundedReadBudget reads,
            LongSupplier clock) {
        return readPublicationChannel(channel, newWork, false, reads, clock).physical();
    }

    synchronized com.nereusstream.delay.protocol.CanonicalTargetPartition requireRetainedPublicationChannel(
            com.nereusstream.delay.protocol.TargetChannelIdentity channel,
            BoundedReadBudget reads,
            LongSupplier clock) {
        return readPublicationChannel(channel, false, true, reads, clock).physical();
    }

    synchronized boolean publicationChannelOpen(
            com.nereusstream.delay.protocol.TargetChannelIdentity channel,
            BoundedReadBudget reads,
            LongSupplier clock) {
        return readPublicationChannel(channel, false, true, reads, clock).currentOpen();
    }

    private record PublicationChannelState(
            com.nereusstream.delay.protocol.CanonicalTargetPartition physical, boolean currentOpen) {}

    private PublicationChannelState readPublicationChannel(
            com.nereusstream.delay.protocol.TargetChannelIdentity channel,
            boolean newWork,
            boolean retained,
            BoundedReadBudget reads,
            LongSupplier clock) {
        requireGcOwner(clock);
        final var actual = backend.guardedRead(
                reads,
                reader -> {
                    final var slot = com.nereusstream.delay.runtime.TargetChannelControlVerifier.readSlot(
                            reader, channel, lineage);
                    if (slot == null) {
                        throw new IllegalStateException(
                                "publication startup lacks its actual APPLIED channel lifecycle");
                    }
                    if (newWork) {
                        slot.requireNewWork(channel);
                    } else if (!retained) {
                        slot.channel().requireExactFrozenIdentity(channel);
                    } else {
                        if (!java.util.Arrays.equals(
                                        slot.channel().context().producerIdentity(),
                                        channel.context().producerIdentity())
                                || Long.compareUnsigned(
                                                slot.channel().context().channelGeneration(),
                                                channel.context().channelGeneration())
                                        < 0) {
                            throw new IllegalStateException(
                                    "retained channel changed its Source stable producer scope");
                        }
                        final byte[] old =
                                reader.get(com.nereusstream.delay.store.ColumnFamily.META, channel.encodedKey());
                        if (old == null
                                || !java.util.Arrays.equals(
                                        com.nereusstream.delay.store.TargetValueEnvelope.decode(
                                                        old,
                                                        com.nereusstream.delay.protocol.TargetChannelIdentity
                                                                .VALUE_TYPE)
                                                .payload(),
                                        channel.canonicalBytes())) {
                            throw new IllegalStateException(
                                    "retained channel lacks its exact immutable Source identity");
                        }
                    }
                    final byte[] key = com.nereusstream.delay.store.TargetKeyCodec.identity(
                            channel.context().target());
                    final byte[] raw = reader.get(com.nereusstream.delay.store.ColumnFamily.META, key);
                    if (raw == null) {
                        throw new IllegalStateException("publication channel lacks its actual Target identity");
                    }
                    final var physical = com.nereusstream.delay.protocol.CanonicalTargetPartition.decodeForStore(
                            key,
                            com.nereusstream.delay.store.TargetValueEnvelope.decode(
                                            raw, com.nereusstream.delay.protocol.CanonicalTargetPartition.VALUE_TYPE)
                                    .payload());
                    reader.requireWithinElapsedBudget();
                    return new PublicationChannelState(
                            physical,
                            slot.phase() == com.nereusstream.delay.protocol.TargetChannelSlot.Phase.OPEN
                                    && java.util.Arrays.equals(
                                            slot.channel().canonicalBytes(), channel.canonicalBytes()));
                },
                workerReads(clock));
        requireGcOwner(clock);
        return actual;
    }

    synchronized com.nereusstream.delay.protocol.TargetQuotaAccounting readPublicationAccounting(
            BoundedReadBudget reads,
            com.nereusstream.delay.protocol.TargetChannelIdentity channel,
            LongSupplier clock) {
        requireGcOwner(clock);
        final var result = backend.guardedRead(
                reads,
                reader -> {
                    final var id = new com.nereusstream.delay.protocol.TargetQuotaIdentity(
                            com.nereusstream.delay.protocol.TargetQuotaIdentity.Kind.TARGET,
                            scope.shard(),
                            channel.context().accountingIncarnation(),
                            channel.context().target(),
                            null);
                    final byte[] key = id.key();
                    key[0] = com.nereusstream.delay.store.TargetKeyCodec.QUOTA_INCARNATION_TAG;
                    final byte[] raw = reader.get(com.nereusstream.delay.store.ColumnFamily.META, key);
                    if (raw == null) {
                        throw new IllegalStateException("publication has no frozen Target accounting descriptor");
                    }
                    final var owner = com.nereusstream.delay.protocol.TargetQuotaIncarnation.decodeForStore(
                            key,
                            com.nereusstream.delay.store.TargetValueEnvelope.decode(
                                            raw, com.nereusstream.delay.protocol.TargetQuotaIncarnation.VALUE_TYPE)
                                    .payload(),
                            scope.shard(),
                            scope.tenantScope());
                    if (!java.util.Arrays.equals(owner.recoveryLineage(), lineage)) {
                        throw new IllegalStateException("publication accounting lineage changed");
                    }
                    owner.latestMutation().requireAtOrBefore(reader.aggregate().mutation());
                    reader.requireWithinElapsedBudget();
                    return owner.accounting();
                },
                workerReads(clock));
        requireGcOwner(clock);
        return result;
    }

    synchronized OwnerIdentity requirePublicationOwner(OwnerIdentity expected, LongSupplier clock) {
        requireGcOwner(clock);
        if (Objects.requireNonNull(expected, "configured publication Owner").ownerEpoch() != lease.ownerEpoch()
                || !Bytes.constantTimeEquals(expected.leaseFencingDigest(), lease.leaseToken())) {
            throw new IllegalStateException("receipt provider belongs to another actual Source/Owner lease");
        }
        return expected;
    }

    synchronized com.nereusstream.delay.runtime.TargetExternalEvidenceStore.Adoption readExternalEvidenceAdoption(
            BoundedReadBudget reads,
            com.nereusstream.delay.protocol.TargetKafkaReceiptMapping mapping,
            LongSupplier clock) {
        requireGcOwner(clock);
        final var proof = com.nereusstream.delay.runtime.TargetExternalEvidenceStore.readAdoption(
                backend, reads, mapping, scope, lineage, workerReads(clock));
        requireGcOwner(clock);
        return proof;
    }

    synchronized com.nereusstream.delay.runtime.TargetRecoveryEvidenceStore.Adoption readRecoveryEvidenceAdoption(
            BoundedReadBudget reads,
            com.nereusstream.delay.runtime.OxiaSyncTargetKafkaReceiptProtectionCatalog.PreparedRecovery snapshot,
            SystemMutation mutation,
            LongSupplier clock) {
        requireGcOwner(clock);
        final var proof = com.nereusstream.delay.runtime.TargetRecoveryEvidenceStore.readAdoption(
                backend, reads, scope, lineage, snapshot, mutation, workerReads(clock));
        requireGcOwner(clock);
        return proof;
    }

    synchronized com.nereusstream.delay.runtime.TargetRecoveryEvidenceStore.ClosedUses readClosedRecoveryUses(
            BoundedReadBudget reads,
            com.nereusstream.delay.runtime.OxiaSyncTargetKafkaReceiptProtectionCatalog.ClosedObject closure,
            com.nereusstream.delay.runtime.TargetRecoveryEvidenceStore.Adoption applied,
            LongSupplier clock) {
        requireGcOwner(clock);
        final var actual = com.nereusstream.delay.runtime.TargetRecoveryEvidenceStore.readClosedUses(
                backend, reads, scope, lineage, closure, applied, workerReads(clock));
        requireGcOwner(clock);
        return actual;
    }

    synchronized com.nereusstream.delay.runtime.TargetExternalEvidenceStore.ControlClosure readControlReferenceClosure(
            BoundedReadBudget reads,
            com.nereusstream.delay.runtime.OxiaSyncTargetKafkaReceiptProtectionCatalog.ControlReferenceSnapshot
                    snapshot,
            LongSupplier clock) {
        requireGcOwner(clock);
        final var actual = com.nereusstream.delay.runtime.TargetExternalEvidenceStore.readControlClosure(
                backend, reads, scope, lineage, snapshot, workerReads(clock));
        requireGcOwner(clock);
        return actual;
    }

    synchronized com.nereusstream.delay.runtime.TargetExternalEvidenceStore.ClosedUses readClosedControlUses(
            BoundedReadBudget reads,
            com.nereusstream.delay.runtime.OxiaSyncTargetKafkaReceiptProtectionCatalog.ClosedObject closure,
            com.nereusstream.delay.runtime.TargetExternalEvidenceStore.Adoption applied,
            int kind,
            LongSupplier clock) {
        requireGcOwner(clock);
        final var actual = com.nereusstream.delay.runtime.TargetExternalEvidenceStore.readClosedControlUses(
                backend, reads, scope, lineage, closure, applied, kind, workerReads(clock));
        requireGcOwner(clock);
        return actual;
    }

    synchronized com.nereusstream.delay.runtime.TargetStagingEvidenceStore.ClosedUses readClosedStagingUses(
            BoundedReadBudget reads,
            com.nereusstream.delay.runtime.OxiaSyncTargetKafkaReceiptProtectionCatalog.ClosedObject closure,
            LongSupplier clock) {
        requireGcOwner(clock);
        final var actual = com.nereusstream.delay.runtime.TargetStagingEvidenceStore.readClosedUses(
                backend, reads, scope, lineage, closure, workerReads(clock));
        requireGcOwner(clock);
        return actual;
    }

    synchronized com.nereusstream.delay.runtime.TargetExternalEvidenceStore.ClosedUses readClosedControlUses(
            BoundedReadBudget reads,
            com.nereusstream.delay.runtime.OxiaSyncTargetKafkaReceiptProtectionCatalog.ClosedObject closure,
            com.nereusstream.delay.protocol.TargetExternalEvidenceOwner selected,
            LongSupplier clock) {
        requireGcOwner(clock);
        final var actual = com.nereusstream.delay.runtime.TargetExternalEvidenceStore.readClosedControlUses(
                backend, reads, scope, lineage, closure, selected, workerReads(clock));
        requireGcOwner(clock);
        return actual;
    }

    synchronized com.nereusstream.delay.runtime.TargetEvidenceRetirementStore.AppliedIntent readAppliedRetirementIntent(
            BoundedReadBudget reads, SystemMutation selected, LongSupplier clock) {
        requireGcOwner(clock);
        final var actual = com.nereusstream.delay.runtime.TargetEvidenceRetirementStore.readAppliedIntent(
                backend, reads, scope, lineage, selected, workerReads(clock));
        requireGcOwner(clock);
        return actual;
    }

    synchronized com.nereusstream.delay.runtime.TargetEvidenceRetirementStore.AppliedConfirmation
            readAppliedRetirementConfirmation(BoundedReadBudget reads, SystemMutation selected, LongSupplier clock) {
        requireGcOwner(clock);
        final var actual = com.nereusstream.delay.runtime.TargetEvidenceRetirementStore.readAppliedConfirmation(
                backend, reads, scope, lineage, selected, workerReads(clock));
        requireGcOwner(clock);
        return actual;
    }

    TargetPublishRecoveryDiscovery.Page discoverCheckpointInputs(
            final BoundedReadBudget budget,
            final TargetPublishRecoveryDiscovery.Cursor continuation,
            final int maximumRows,
            final LongSupplier ownerClock) {
        final var clock = Objects.requireNonNull(ownerClock, "ownerClock");
        final var checkpoint = checkpointReads(clock);
        if (checkpoint != null) {
            return publishRecoveryDiscovery.scanCheckpointInputs(budget, continuation, maximumRows, checkpoint);
        }
        requireGcOwner(clock);
        final var page =
                publishRecoveryDiscovery.scanRetainedInputs(budget, continuation, maximumRows, workerReads(clock));
        requireGcOwner(clock);
        return page;
    }

    synchronized boolean publishRecoveryStillAdmitted(
            final BoundedReadBudget budget,
            final TargetPublishRecoveryDiscovery.Reference reference,
            final LongSupplier ownerClock) {
        requireGcOwner(ownerClock);
        final boolean admitted = publishRecoveryDiscovery.stillAdmitted(budget, reference, workerReads(ownerClock));
        requireGcOwner(ownerClock);
        return admitted;
    }

    void requireCheckpointInputsCurrent(
            final BoundedReadBudget budget,
            final TargetPublishRecoveryDiscovery.Cursor cursor,
            final LongSupplier ownerClock) {
        final var clock = Objects.requireNonNull(ownerClock, "ownerClock");
        final var checkpoint = checkpointReads(clock);
        if (checkpoint != null) {
            publishRecoveryDiscovery.requireCheckpointCursorCurrent(budget, cursor, checkpoint);
            return;
        }
        requireGcOwner(clock);
        publishRecoveryDiscovery.requireRetainedCursorCurrent(budget, cursor, workerReads(clock));
        requireGcOwner(clock);
    }

    /** Read-only locators for the retained Admission cut. No partial ledger is exposed. */
    record CheckpointOutcomes(
            TargetSourceApplyRuntime owner,
            TargetQueueSnapshotReader.Cut view,
            TargetPublishRecoveryDiscovery.Cursor admissions,
            java.util.List<com.nereusstream.delay.store.TargetCheckpointDependencies.OutcomeReference> references) {}

    CheckpointOutcomes checkpointOutcomes(
            BoundedReadBudget budget,
            TargetCheckpointRootVerifier.LedgerAuditLimits limits,
            int maximum,
            TargetPublishRecoveryDiscovery.Cursor admissions,
            LongSupplier clock) {
        requireCheckpointInputsCurrent(budget, admissions, clock);
        return checkpointRead(
                budget,
                reader -> {
                    final var view = checkpointView(reader);
                    admissions.requireSameRetainedCut(view);
                    return new CheckpointOutcomes(
                            this, view, admissions, reader.checkpointOutcomeReferences(limits, maximum));
                },
                clock);
    }

    private static TargetQueueSnapshotReader.Cut checkpointView(TargetStoreBackend.Reader reader) {
        return new TargetQueueSnapshotReader.Cut(reader.metadata().storeIncarnation(), reader.nativeSequence());
    }

    TargetCheckpointControlInputs.Cut captureCheckpointControlInputs(
            final BoundedReadBudget budget,
            final com.nereusstream.delay.store.TargetCheckpointRootVerifier.LedgerAuditLimits ledgerLimits,
            final LongSupplier ownerClock) {
        return captureCheckpointControlInputs(budget, ledgerLimits, ownerClock, null, null);
    }

    TargetCheckpointControlInputs.Cut captureCheckpointControlInputs(
            BoundedReadBudget budget,
            TargetCheckpointRootVerifier.LedgerAuditLimits ledgerLimits,
            LongSupplier ownerClock,
            CheckpointOutcomes selected,
            TargetCheckpointRootVerifier.CollectedHistory history) {
        if (selected != null && selected.owner() != this || (selected == null) != (history == null)) {
            throw new IllegalArgumentException("checkpoint Outcome references belong to another Source");
        }
        final var captured = checkpointRead(
                budget,
                reader -> {
                    final var view = checkpointView(reader);
                    if (selected != null) {
                        // A changed physical view can restart a checkpoint planner under the original hold.
                        selected.admissions().requireSameRetainedCut(view);
                        if (!selected.view().equals(view)) {
                            throw new IllegalStateException("checkpoint Outcome references lost their physical cut");
                        }
                    }
                    final var bookkeeping =
                            com.nereusstream.delay.protocol.TargetQuotaBookkeeping.decode(TargetValueEnvelope.decode(
                                            reader.get(
                                                    ColumnFamily.META,
                                                    com.nereusstream.delay.protocol.TargetQuotaBookkeeping.keyFor(
                                                            scope.shard())),
                                            com.nereusstream.delay.protocol.TargetQuotaBookkeeping.VALUE_TYPE)
                                    .payload());
                    final byte[] rootKey = bookkeeping.owner().key();
                    rootKey[0] = TargetKeyCodec.QUOTA_INCARNATION_TAG;
                    final var root = TargetQuotaIncarnation.decodeForStore(
                            rootKey,
                            TargetValueEnvelope.decode(
                                            reader.get(ColumnFamily.META, rootKey), TargetQuotaIncarnation.VALUE_TYPE)
                                    .payload(),
                            scope.shard(),
                            scope.tenantScope());
                    final var aggregate = reader.aggregate();
                    if (!bookkeeping.owner().equals(root.identity())
                            || !Arrays.equals(bookkeeping.tenantScope(), scope.tenantScope())
                            || !Arrays.equals(
                                    bookkeeping.accounting().canonicalBytes(),
                                    root.accounting().canonicalBytes())
                            || !Arrays.equals(root.recoveryLineage(), lineage)
                            || aggregate.mutation() == null) {
                        throw new IllegalStateException("Control input cut has inconsistent root/bookkeeping/lineage");
                    }
                    root.latestMutation().requireAtOrBefore(aggregate.mutation());
                    bookkeeping.mutation().requireAtOrBefore(aggregate.mutation());
                    final var proof = new com.nereusstream.delay.store.TargetCheckpointRootVerifier.RootProof(
                            reader.metadata(),
                            aggregate.mutation().source(),
                            aggregate.mutation().sequence(),
                            root,
                            bookkeeping,
                            aggregate);
                    final var dependencies = history == null
                            ? TargetCheckpointRootVerifier.auditLiveStoreDependencies(
                                    store, proof, ledgerLimits, budget)
                            : history.audit(store, proof, ledgerLimits, budget);
                    reader.requireWithinElapsedBudget();
                    return new TargetCheckpointControlInputs.Cut(this, view, dependencies);
                },
                ownerClock);
        return captured;
    }

    void requireCheckpointControlInputsCurrent(
            final BoundedReadBudget budget,
            final TargetCheckpointControlInputs.Cut cut,
            final LongSupplier ownerClock) {
        if (cut.owner != this) {
            throw new IllegalArgumentException("Control history cut belongs to another Worker");
        }
        checkpointRead(
                budget,
                reader -> {
                    if (!cut.view.equals(new TargetQueueSnapshotReader.Cut(
                            reader.metadata().storeIncarnation(), reader.nativeSequence()))) {
                        throw new IllegalStateException("Control history cut changed its physical Store view");
                    }
                    reader.requireWithinElapsedBudget();
                    return Boolean.TRUE;
                },
                ownerClock);
    }

    synchronized void requireOutcomeWriter(final SystemMutation mutation, final LongSupplier clock) {
        requireGcOwner(clock);
        final var author = AuthorIdentity.decode(mutation.authorIdentity());
        if (!mutation.shardId().equals(scope.shard())) {
            throw new IllegalStateException("Target Outcome writer differs from current Source Shard");
        }
        if (mutation.type() == SystemMutationType.EVIDENCE_RESOLUTION) {
            if (author.kind() != AuthorIdentity.Kind.SERVICE) {
                throw new IllegalStateException("Target resolution requires its service writer");
            }
            return;
        }
        if (mutation.type() != SystemMutationType.PUBLISH_OUTCOME
                || author.kind() != AuthorIdentity.Kind.OWNER
                || !lease.matchesTargetPublishOwner(author.asOwnerIdentity())) {
            throw new IllegalStateException("Target Outcome writer differs from current Source/Owner");
        }
    }

    synchronized void requireAdmissionWriter(final SystemMutation mutation, final LongSupplier clock) {
        requireGcOwner(clock);
        final var author = AuthorIdentity.decode(mutation.authorIdentity());
        if (mutation.type() != SystemMutationType.TARGET_PUBLISH_ADMISSION
                || !mutation.shardId().equals(scope.shard())
                || author.kind() != AuthorIdentity.Kind.OWNER
                || !lease.matchesTargetPublishOwner(author.asOwnerIdentity())) {
            throw new IllegalStateException("Target Admission writer differs from current Source/Owner");
        }
        targetAdmissions.requireCurrentSubmission(
                new BoundedReadBudget(limits.records(), limits.bytes(), limits.elapsedNanos(), monotonicClock),
                mutation,
                workerReads(clock));
        requireGcOwner(clock);
    }

    synchronized Optional<SystemMutationResult> admissionMutationResult(
            final SystemMutation mutation, final LongSupplier ownerClock) {
        final var clock = Objects.requireNonNull(ownerClock, "ownerClock");
        requireGcOwner(clock);
        if (mutation.type() != SystemMutationType.TARGET_PUBLISH_ADMISSION
                || !mutation.shardId().equals(scope.shard())) {
            throw new IllegalArgumentException("Target Admission reconciliation requires its exact Source mutation");
        }
        return replay.appliedResult(
                new BoundedReadBudget(limits.records(), limits.bytes(), limits.elapsedNanos(), monotonicClock),
                mutation,
                workerReads(clock));
    }

    synchronized void requireTargetControlWriter(final SystemMutation mutation, final LongSupplier clock) {
        requireGcOwner(clock);
        if (isSloMutation(mutation)) {
            requireSloScopeQualified();
        }
        if (mutation.type() == SystemMutationType.TARGET_SLO_OBSERVATION) {
            final var body =
                    com.nereusstream.delay.protocol.TargetSloObservationEventBody.decode(mutation.canonicalBody());
            if (!scope.equals(body.scope())
                    || !Arrays.equals(lineage, body.lineage())
                    || !scope.shard().equals(mutation.shardId())
                    || AuthorIdentity.decode(mutation.authorIdentity()).kind() != AuthorIdentity.Kind.SERVICE) {
                throw new IllegalArgumentException("SLO observation writer changed original SERVICE/Shard/lineage");
            }
            final var tuple = body.tuple();
            final var compatible = store.controlSnapshot();
            if (compatible == null || !compatible.protocolTuples().contains(tuple)) {
                throw new IllegalStateException("SLO event lacks independently admitted readers");
            }
            backend.guardedRead(
                    new BoundedReadBudget(limits.records(), limits.bytes(), limits.elapsedNanos(), monotonicClock),
                    reader -> {
                        if (reader.closedIngressDeadlineThrough() >= mutation.retryUntilEpochMs()) {
                            throw new IllegalStateException("SLO Final writer retry window is already durably closed");
                        }
                        final var generation =
                                com.nereusstream.delay.runtime.TargetSloObservationVerifier.readGeneration(
                                        reader, scope, lineage, body.generation());
                        final var key = com.nereusstream.delay.protocol.TargetSloObservationSample.key(body.sampleId());
                        final var raw = reader.get(ColumnFamily.META, key);
                        if (generation == null || raw == null) {
                            throw new IllegalStateException("SLO event lost original retained generation/sample");
                        }
                        final var sample = com.nereusstream.delay.protocol.TargetSloObservationSample.decodeForStore(
                                key,
                                TargetValueEnvelope.decode(
                                                raw,
                                                com.nereusstream.delay.protocol.TargetSloObservationSample.VALUE_TYPE)
                                        .payload(),
                                scope,
                                lineage);
                        if (sample.generation() != body.generation()
                                || !Arrays.equals(sample.bindingDigest(), body.bindingDigest())) {
                            throw new IllegalStateException("SLO event changed original frozen binding");
                        }
                        final var policyTuple = generation.enable().body().tuple();
                        if (!compatible.protocolTuples().contains(policyTuple)) {
                            throw new IllegalStateException("SLO event lacks original policy readers");
                        }
                        for (var required : java.util.List.of(tuple, policyTuple)) {
                            final var activation = com.nereusstream.delay.runtime.TargetProtocolActivationStore.applied(
                                    reader, scope, lineage, required);
                            if (activation == null
                                    || activation.body().payload().descriptor().schemaVersion() < 15) {
                                throw new IllegalStateException("SLO event lacks original APPLIED activation");
                            }
                        }
                        if (body.writerEpoch() == null) {
                            if (generation.policy().requiresWriterEpoch()
                                    || !Arrays.equals(
                                            mutation.authorIdentity(),
                                            generation.policy().service().canonicalBytes())
                                    || mutation.signingKeyVersion()
                                            != generation.policy().keyVersion()) {
                                throw new IllegalStateException("SLO event lost its required original writer epoch");
                            }
                        } else {
                            final var writer = Objects.requireNonNull(
                                    com.nereusstream.delay.runtime.TargetSloWriterEpochStore.readEpoch(
                                            reader, scope, lineage, body.writerEpoch()),
                                    "actual SLO writer REGISTER");
                            final var contract = writer.contract();
                            if (writer.closed()
                                    || !Arrays.equals(
                                            mutation.authorIdentity(),
                                            contract.service().canonicalBytes())
                                    || mutation.signingKeyVersion() != contract.keyVersion()
                                    || mutation.retryUntilEpochMs() > contract.maximumRetryUntil()
                                    || mutation.encodeFrame().length
                                            > contract.limits().maximumFrameBytes()) {
                                throw new IllegalStateException("SLO append changed its open original writer contract");
                            }
                            contract.requireSource(reader.source());
                            final var root = new com.nereusstream.delay.protocol.TargetQuotaIdentity(
                                    com.nereusstream.delay.protocol.TargetQuotaIdentity.Kind.SHARD,
                                    scope.shard(),
                                    reader.aggregate().accountingIncarnation(),
                                    null,
                                    null);
                            com.nereusstream.delay.runtime.TargetSloWriterEpochStore.requireOrigin(
                                    reader,
                                    java.util.List.of(),
                                    scope,
                                    lineage,
                                    root,
                                    writer,
                                    reader.aggregate().mutation());
                        }
                        if (body.evidence() != null
                                        && (body.evidence().isRecoveryGap()
                                                || body.evidence().kind()
                                                        == com.nereusstream.delay.protocol.TargetSloFinalEvidence.Kind
                                                                .TIMEOUT)
                                || body.finalObservation() != null
                                        && body.finalObservation().outcome()
                                                == com.nereusstream.delay.protocol.SloFinalOutcome.BAD_TIMEOUT) {
                            requireSloFinalSourceSettlement(reader);
                        }
                        final long maximumRecord = body.isCustody()
                                ? com.nereusstream.delay.protocol.TargetSloCustodyRecord.maximumStoredBytes(
                                        mutation, reader.source())
                                : com.nereusstream.delay.protocol.TargetSloObservationEventRecord.maximumStoredBytes(
                                        mutation, sample, reader.source());
                        if (maximumRecord > generation.policy().limits().maximumRecordBytes()) {
                            throw new IllegalStateException(
                                    "exact SLO Source frame cannot fit frozen Native record cap");
                        }
                        if (body.isCustody()) {
                            body.custody().requireSample(generation, body.exportedSample());
                            com.nereusstream.delay.runtime.TargetSloObservationEventStore.requireStoredVersion(
                                    reader,
                                    java.util.List.of(),
                                    scope,
                                    lineage,
                                    sample,
                                    body.exportedSample(),
                                    reader.aggregate().mutation());
                        } else if (body.isSourceAssigned()) {
                            body.evidence().requireSample(sample);
                        } else {
                            body.finalObservation()
                                    .validateAgainst(sample.observation().start());
                        }
                        return Boolean.TRUE;
                    },
                    workerReads(clock));
            requireGcOwner(clock);
            return;
        }
        if (mutation.type() != SystemMutationType.APPLY_SHARD_CONTROL
                || !scope.shard().equals(mutation.shardId())
                || AuthorIdentity.decode(mutation.authorIdentity()).kind() != AuthorIdentity.Kind.CONTROL) {
            throw new IllegalArgumentException("Target Control writer belongs to another author/type/Shard");
        }
        if (com.nereusstream.delay.protocol.TargetScopeControlObligationBody.isControl(mutation)) {
            final var body =
                    com.nereusstream.delay.protocol.TargetScopeControlObligationBody.decode(mutation.canonicalBody());
            if (!scope.equals(body.request().scope())
                    || !Arrays.equals(lineage, body.request().lineage())) {
                throw new IllegalArgumentException("Scope obligation writer changed original Source scope");
            }
            if (store.controlSnapshot() == null
                    || !store.controlSnapshot().protocolTuples().contains(body.tuple())) {
                throw new IllegalStateException("Scope obligation writer lacks independent protocol readers");
            }
            backend.guardedRead(
                    new BoundedReadBudget(limits.records(), limits.bytes(), limits.elapsedNanos(), monotonicClock),
                    reader -> {
                        final var activation = com.nereusstream.delay.runtime.TargetProtocolActivationStore.applied(
                                reader, scope, lineage, body.tuple());
                        if (activation == null) {
                            throw new IllegalStateException(
                                    "Scope obligation writer lacks actual APPLIED protocol activation");
                        }
                        return Boolean.TRUE;
                    },
                    workerReads(clock));
        } else if (com.nereusstream.delay.protocol.TargetParentControlCreditBody.isControl(mutation)) {
            final var body =
                    com.nereusstream.delay.protocol.TargetParentControlCreditBody.decode(mutation.canonicalBody());
            if (!scope.equals(body.request().scope())
                    || !Arrays.equals(lineage, body.request().lineage())) {
                throw new IllegalArgumentException("parent credit writer changed original Source scope");
            }
            if (store.controlSnapshot() == null
                    || !store.controlSnapshot().protocolTuples().contains(body.tuple())) {
                throw new IllegalStateException("parent credit writer lacks independent protocol readers");
            }
            backend.guardedRead(
                    new BoundedReadBudget(limits.records(), limits.bytes(), limits.elapsedNanos(), monotonicClock),
                    reader -> {
                        final var activation = com.nereusstream.delay.runtime.TargetProtocolActivationStore.applied(
                                reader, scope, lineage, body.tuple());
                        if (activation == null) {
                            throw new IllegalStateException(
                                    "parent credit writer lacks actual APPLIED protocol activation");
                        }
                        return Boolean.TRUE;
                    },
                    workerReads(clock));
        } else if (isSloWriterControl(mutation)) {
            final var body =
                    com.nereusstream.delay.protocol.TargetSloWriterControlBody.decode(mutation.canonicalBody());
            if (body.request().operationKind()
                            == com.nereusstream.delay.protocol.ControlOperationKind.REGISTER_TARGET_SLO_WRITER_EPOCH
                    && !sloServiceConfigured()) {
                throw new IllegalStateException(
                        "certification writer REGISTER lacks original Final/timeout/custody maintenance");
            }
            if (!scope.equals(body.request().scope())
                    || !Arrays.equals(lineage, body.request().lineage())) {
                throw new IllegalArgumentException("SLO writer Control changed original Scope/lineage");
            }
            final var tuple = body.tuple();
            if (store.controlSnapshot() == null
                    || !store.controlSnapshot().protocolTuples().contains(tuple)) {
                throw new IllegalStateException("SLO writer Control lacks independent readers");
            }
            backend.guardedRead(
                    new BoundedReadBudget(limits.records(), limits.bytes(), limits.elapsedNanos(), monotonicClock),
                    reader -> {
                        final var activation = com.nereusstream.delay.runtime.TargetProtocolActivationStore.applied(
                                reader, scope, lineage, tuple);
                        if (activation == null
                                || activation.body().payload().descriptor().schemaVersion() < 15) {
                            throw new IllegalStateException("SLO writer Control lacks original APPLIED activation");
                        }
                        if (body.admissionScope() != null) {
                            com.nereusstream.delay.runtime.TargetScopeControlObligationStore.requirePaidScope(
                                    reader, scope, lineage, body.admissionScope());
                        }
                        return Boolean.TRUE;
                    },
                    workerReads(clock));
        } else if (isSloObservationControl(mutation)) {
            final var body =
                    com.nereusstream.delay.protocol.TargetSloObservationControlBody.decode(mutation.canonicalBody());
            if (body.request().operationKind()
                            == com.nereusstream.delay.protocol.ControlOperationKind.ENABLE_TARGET_SLO_CERTIFICATION
                    && !sloServiceConfigured()) {
                throw new IllegalStateException(
                        "certification writer lacks original Final/timeout/custody Source maintenance");
            }
            if (!scope.equals(body.request().scope())
                    || !Arrays.equals(lineage, body.request().lineage())) {
                throw new IllegalArgumentException("Target certification writer changed its frozen scope/lineage");
            }
            final var tuple = body.tuple();
            final var compatible = store.controlSnapshot();
            if (compatible == null || !compatible.protocolTuples().contains(tuple)) {
                throw new IllegalStateException("Target certification writer lacks independently admitted readers");
            }
            backend.guardedRead(
                    new BoundedReadBudget(limits.records(), limits.bytes(), limits.elapsedNanos(), monotonicClock),
                    reader -> {
                        final var activation = com.nereusstream.delay.runtime.TargetProtocolActivationStore.applied(
                                reader, scope, lineage, tuple);
                        if (activation == null
                                || activation.body().payload().descriptor().schemaVersion() < 15) {
                            throw new IllegalStateException(
                                    "Target certification writer lacks its original APPLIED activation");
                        }
                        if (body.admissionScope() != null) {
                            com.nereusstream.delay.runtime.TargetScopeControlObligationStore.requirePaidScope(
                                    reader, scope, lineage, body.admissionScope());
                        }
                        return Boolean.TRUE;
                    },
                    workerReads(clock));
        } else if (isChannelControl(mutation)) {
            final var body = TargetChannelControlBody.decode(mutation.canonicalBody());
            final var owner = body.request().owner();
            if (owner.ownerEpoch() != lease.ownerEpoch()
                    || !Bytes.constantTimeEquals(owner.leaseFencingDigest(), lease.leaseToken())) {
                throw new IllegalStateException("channel lifecycle writer requested another active Owner");
            }
        } else {
            throw new IllegalArgumentException("Target shared Control slot does not accept this operation");
        }
        requireGcOwner(clock);
    }

    synchronized Optional<SystemMutationResult> targetControlMutationResult(
            final SystemMutation mutation, final LongSupplier clock) {
        requireGcOwner(clock);
        if ((mutation.type() != SystemMutationType.TARGET_SLO_OBSERVATION
                        && (mutation.type() != SystemMutationType.APPLY_SHARD_CONTROL
                                || (!isChannelControl(mutation)
                                        && !isSloObservationControl(mutation)
                                        && !isSloWriterControl(mutation))))
                || !scope.shard().equals(mutation.shardId())) {
            throw new IllegalArgumentException("Target Control result lookup belongs to another operation/Shard");
        }
        return replay.appliedResult(
                new BoundedReadBudget(limits.records(), limits.bytes(), limits.elapsedNanos(), monotonicClock),
                mutation,
                workerReads(clock));
    }

    synchronized Optional<SystemMutationResult> outcomeMutationResult(
            final SystemMutation mutation, final LongSupplier ownerClock) {
        final var clock = Objects.requireNonNull(ownerClock, "ownerClock");
        requireGcOwner(clock);
        if ((mutation.type() != SystemMutationType.PUBLISH_OUTCOME
                        && mutation.type() != SystemMutationType.EVIDENCE_RESOLUTION)
                || !mutation.shardId().equals(scope.shard())) {
            throw new IllegalArgumentException("Target Outcome reconciliation requires its exact Source mutation");
        }
        return replay.appliedResult(
                new BoundedReadBudget(limits.records(), limits.bytes(), limits.elapsedNanos(), monotonicClock),
                mutation,
                workerReads(clock));
    }

    synchronized com.nereusstream.delay.runtime.TargetResourceReclaimDiscovery.Page discoverResourceReclaim(
            BoundedReadBudget reads,
            com.nereusstream.delay.runtime.TargetResourceReclaimDiscovery.Cursor cursor,
            int maximumRows,
            LongSupplier clock) {
        requireGcOwner(clock);
        if (maximumRows < 1
                || maximumRows > com.nereusstream.delay.protocol.TargetResourceReclaimBody.MAX_OPERATIONS
                || limits.counters() < 4) {
            throw new IllegalArgumentException(
                    "reclaim discovery requires a bounded page and Source root/owner counter window");
        }
        // A page may contain one distinct frozen owner per row, in addition to the Source root and all mirrors.
        final int serviceableRows = Math.min(maximumRows, (limits.counters() - 2) / 2);
        final boolean unused = resourceReclaimProtocolActive(
                com.nereusstream.delay.protocol.ProtocolTuple.targetResourceReclaim(), clock);
        final boolean inline = resourceReclaimProtocolActive(
                com.nereusstream.delay.protocol.ProtocolTuple.targetSelfContainedInlinePayloadReclaim(), clock);
        final boolean nativeRetained = resourceReclaimProtocolActive(
                com.nereusstream.delay.protocol.ProtocolTuple.targetNativeRetainedReclaim(), clock);
        final boolean object = resourceReclaimProtocolActive(
                com.nereusstream.delay.protocol.ProtocolTuple.targetObjectPayloadReclaim(), clock);
        final boolean uncommitted = resourceReclaimProtocolActive(
                com.nereusstream.delay.protocol.ProtocolTuple.targetUncommittedObjectReclaim(), clock);
        final boolean anchorAllocation = resourceReclaimProtocolActive(
                com.nereusstream.delay.protocol.ProtocolTuple.targetAnchorAllocationReclaim(), clock);
        final boolean incarnation = resourceReclaimProtocolActive(
                com.nereusstream.delay.protocol.ProtocolTuple.targetIncarnationReclaim(), clock);
        final boolean duplicatePosition = resourceReclaimProtocolActive(
                com.nereusstream.delay.protocol.ProtocolTuple.targetDuplicatePositionReclaim(), clock);
        return reclaimDiscovery.scan(
                reads,
                cursor,
                serviceableRows,
                workerReads(clock),
                unused,
                inline,
                nativeRetained,
                object,
                uncommitted,
                anchorAllocation,
                incarnation,
                duplicatePosition);
    }

    ReclaimPreparationRead reclaimPreparationRead(
            java.util.List<com.nereusstream.delay.runtime.TargetResourceReclaimDiscovery.Candidate> candidates,
            LongSupplier clock) {
        if (candidates.isEmpty()
                || candidates.size() > com.nereusstream.delay.protocol.TargetResourceReclaimBody.MAX_OPERATIONS) {
            throw new IllegalArgumentException("bounded original Native candidates required");
        }
        candidates.forEach(reclaimDiscovery::requireCandidate);
        final var tuple = candidates.getFirst().requiredTuple();
        if (candidates.stream().anyMatch(c -> !c.requiredTuple().equals(tuple))) {
            throw new IllegalArgumentException("reclaim preparation cannot mix body generations");
        }
        requireResourceReclaimProtocolActive(tuple, clock);
        final long primaryOwners = candidates.stream()
                .map(com.nereusstream.delay.runtime.TargetResourceReclaimDiscovery.Candidate::primaryIdentity)
                .distinct()
                .count();
        // Source root and each frozen Target owner need their independent tenant mirrors.
        if (2 + 2 * primaryOwners > limits.counters()) {
            throw new IllegalArgumentException("candidate group exceeds original Source counter window");
        }
        return new ReclaimPreparationRead(this, java.util.List.copyOf(candidates), clock);
    }
    /** Actual active GC context. It cannot stand in for the selected Source apply's separate ReclaimRead. */
    public static final class ReclaimPreparationRead {
        private final TargetSourceApplyRuntime runtime;
        private final java.util.List<com.nereusstream.delay.runtime.TargetResourceReclaimDiscovery.Candidate>
                candidates;
        private final LongSupplier clock;

        private ReclaimPreparationRead(
                TargetSourceApplyRuntime runtime,
                java.util.List<com.nereusstream.delay.runtime.TargetResourceReclaimDiscovery.Candidate> candidates,
                LongSupplier clock) {
            this.runtime = runtime;
            this.candidates = candidates;
            this.clock = clock;
        }

        void requireRuntime(TargetSourceApplyRuntime actual) {
            if (runtime != actual) {
                throw new IllegalArgumentException("prepared reclaim belongs to another Worker Source");
            }
        }

        public void requireCurrent() {
            synchronized (runtime.ownerStateLock) {
                final long now = clock.getAsLong();
                final var lease = runtime.lease;
                if (runtime.recoveryOnly
                        || runtime.fenced
                        || runtime.store.isCloseStarted()
                        || now < runtime.lastOwnerTime
                        || !lease.validAt(now)
                        || lease.state() != ShardLifecycleState.ACTIVE_FOR_COMMANDS
                        || runtime.store.runtimeMetadata().lastOpenedOwnerEpoch() != lease.ownerEpoch()) {
                    throw new IllegalStateException("original GC Source Owner/Store is no longer active");
                }
            }
        }

        public com.nereusstream.delay.store.OxiaSyncCheckpointPublicationBackend catalog() {
            requireCurrent();
            if (!(runtime.originalEvidenceCatalog
                    instanceof com.nereusstream.delay.store.OxiaSyncCheckpointPublicationBackend actual)) {
                throw new TargetSourceAuthorityPreparation.InputUnavailable(
                        "original GC managed publication Catalog is unavailable");
            }
            return actual;
        }

        com.nereusstream.delay.protocol.TargetResourceReclaimBody selectBody(
                byte[] root, long retryUntil, BoundedReadBudget reads, BoundedReadBudget nativeReads, Runnable held) {
            requireCurrent();
            held.run();
            final var operations =
                    new java.util.ArrayList<com.nereusstream.delay.protocol.TargetResourceReclaimBody.Operation>();
            for (var candidate : candidates) {
                if (candidate.needsObjectProof()) {
                    runtime.requireGcOwner(clock);
                    final var origin = runtime.backend.guardedRead(
                            nativeReads,
                            reader -> {
                                final var expected = candidate.objectSelection().expected();
                                final byte[] raw = reader.get(ColumnFamily.META, expected.key());
                                if (raw == null
                                        || !Arrays.equals(
                                                TargetValueEnvelope.decode(
                                                                raw,
                                                                com.nereusstream.delay.protocol.TargetQuotaPayloadOwner
                                                                        .VALUE_TYPE)
                                                        .payload(),
                                                expected.canonicalBytes())) {
                                    throw new IllegalStateException(
                                            "OBJECT selected owner changed before original Native acceptance read");
                                }
                                final var value = com.nereusstream.delay.runtime.TargetObjectPayloadAcceptance.collect(
                                        reader, expected);
                                held.run();
                                requireCurrent();
                                return value;
                            },
                            runtime.workerReads(clock));
                    runtime.requireGcOwner(clock);
                    held.run();
                    requireCurrent();
                    operations.add(candidate.withNativeOrigin(origin).operation());
                } else {
                    operations.add(candidate.operation());
                }
            }
            final var selected = catalog()
                    .selectNativeReclaimOperations(
                            runtime.scope, runtime.lineage, root, retryUntil, operations, reads, () -> {
                                requireCurrent();
                                held.run();
                            });
            runtime.requireResourceReclaimProtocolActive(selected.requiredTuple(), clock);
            return selected;
        }

        void requirePendingObjectProvider(
                com.nereusstream.delay.protocol.TargetPayloadObjectRetiringRecord pending,
                com.nereusstream.delay.store.OxiaSyncCheckpointPublicationBackend.NativeRecoveryProtection recovery,
                BoundedReadBudget reads,
                Runnable held) {
            throw new TargetSourceAuthorityPreparation.InputUnavailable(
                    "pending provider operation requires its completed original retirement preparation");
        }

        public com.nereusstream.delay.runtime.TargetRetirementPreparation beginPendingProtection(
                com.nereusstream.delay.protocol.TargetPayloadObjectRetiringRecord pending,
                com.nereusstream.delay.runtime.TargetRetirementPreparation.Protection protection,
                com.nereusstream.delay.store.OxiaSyncCheckpointPublicationBackend.NativeRecoveryProtection recovery) {
            requireCurrent();
            runtime.requireGcOwner(clock);
            return com.nereusstream.delay.runtime.TargetRetirementPreparation.beginPending(
                    runtime.backend,
                    runtime.scope,
                    runtime.lineage,
                    pending,
                    runtime.workerReads(clock),
                    Objects.requireNonNull(protection),
                    runtime.monotonicClock,
                    catalog(),
                    recovery);
        }

        public com.nereusstream.delay.runtime.TargetSloWriterOrigin.Preparation prepareWriterOrigin(
                com.nereusstream.delay.runtime.TargetSloWriterOrigin.PreparationRequired requested,
                com.nereusstream.delay.runtime.TargetSloWriterOrigin.Protection loan) {
            requireCurrent();
            runtime.requireGcOwner(clock);
            requested.origin().requireStore(runtime.store);
            if (requested.origin() != runtime.writerOrigin) {
                throw new IllegalStateException("GC writer request changed its actual Source kernel");
            }
            return requested.origin().prepare(requested, Objects.requireNonNull(loan), runtime.workerReads(clock));
        }

        public void consumePendingProvider(
                com.nereusstream.delay.protocol.TargetPayloadObjectRetiringRecord pending,
                com.nereusstream.delay.store.OxiaSyncCheckpointPublicationBackend.NativeRecoveryProtection recovery,
                BoundedReadBudget reads,
                Runnable held,
                com.nereusstream.delay.runtime.TargetRetirementPreparation.Proof prepared) {
            requireCurrent();
            held.run();
            recovery.requirePendingObject(pending);
            Objects.requireNonNull(prepared);
            runtime.requireGcOwner(clock);
            final long rows = reads.actualRecords(), bytes = reads.actualBytes();
            try {
                runtime.backend.guardedRead(
                        reads,
                        reader -> {
                            prepared.requirePending(reader, pending);
                            final var body = pending.body();
                            final byte[] raw = reader.get(ColumnFamily.META, pending.key());
                            if (raw == null
                                    || !Arrays.equals(
                                            TargetValueEnvelope.decode(
                                                            raw,
                                                            com.nereusstream.delay.protocol
                                                                    .TargetPayloadObjectRetiringRecord.VALUE_TYPE)
                                                    .payload(),
                                            pending.canonicalBytes())) {
                                throw new IllegalStateException(
                                        "live Native OBJECT intent changed before provider operation");
                            }
                            com.nereusstream.delay.runtime.TargetObjectPayloadReclaim.requirePending(
                                    reader,
                                    java.util.List.of(),
                                    pending,
                                    reader.aggregate().mutation());
                            held.run();
                            requireCurrent();
                            return Boolean.TRUE;
                        },
                        runtime.workerReads(clock));
                runtime.requireGcOwner(clock);
                recovery.requirePendingObject(pending);
                held.run();
                requireCurrent();
            } finally {
                prepared.debitReads(reads.actualRecords() - rows, reads.actualBytes() - bytes);
            }
        }

        void requireClosedDraft(
                SystemMutation input,
                com.nereusstream.delay.store.OxiaSyncCheckpointPublicationBackend.NativeRecoveryProtection recovery,
                BoundedReadBudget reads,
                Runnable held) {
            throw new TargetSourceAuthorityPreparation.InputUnavailable(
                    "reclaim draft requires its completed original cumulative preparation");
        }

        public com.nereusstream.delay.runtime.TargetRetirementPreparation beginRetirementPreparation(
                SystemMutation input,
                com.nereusstream.delay.runtime.TargetRetirementPreparation.Protection protection,
                com.nereusstream.delay.store.OxiaSyncCheckpointPublicationBackend.NativeRecoveryProtection recovery) {
            requireCurrent();
            runtime.requireGcOwner(clock);
            recovery.requireHeldFor(catalog(), input);
            return com.nereusstream.delay.runtime.TargetRetirementPreparation.begin(
                            runtime.backend,
                            runtime.scope,
                            runtime.lineage,
                            input,
                            null,
                            runtime.workerReads(clock),
                            Objects.requireNonNull(protection),
                            runtime.monotonicClock)
                    .recovery(catalog(), recovery);
        }

        public void consumeDraft(
                SystemMutation input,
                com.nereusstream.delay.store.OxiaSyncCheckpointPublicationBackend.NativeRecoveryProtection recovery,
                BoundedReadBudget reads,
                Runnable held,
                com.nereusstream.delay.runtime.TargetRetirementPreparation.Proof prepared) {
            requireCurrent();
            held.run();
            recovery.requireHeldFor(catalog(), input);
            Objects.requireNonNull(prepared);
            runtime.requireGcOwner(clock);
            final long rows = reads.actualRecords(), bytes = reads.actualBytes();
            try {
                runtime.backend.guardedRead(
                        reads,
                        reader -> {
                            prepared.requireDraft(reader, input);
                            if (com.nereusstream.delay.protocol.TargetResourceReclaimBody.decode(input.canonicalBody())
                                    .objectPayloadReclaim()) {
                                com.nereusstream.delay.runtime.TargetResourceReclaimStore.requireClosedObjectDraft(
                                        reader, runtime.scope, runtime.lineage, input, recovery, prepared);
                            } else if (com.nereusstream.delay.protocol.TargetResourceReclaimBody.decode(
                                            input.canonicalBody())
                                    .nativeRetainedReclaim()) {
                                com.nereusstream.delay.runtime.TargetResourceReclaimStore.requireClosedNativeDraft(
                                        reader, runtime.scope, runtime.lineage, input, recovery, prepared);
                            } else if (com.nereusstream.delay.protocol.TargetResourceReclaimBody.decode(
                                            input.canonicalBody())
                                    .inlinePayloadRelease()) {
                                com.nereusstream.delay.runtime.TargetResourceReclaimStore.requireClosedInlineDraft(
                                        reader, runtime.scope, runtime.lineage, input, recovery, prepared);
                            } else {
                                com.nereusstream.delay.runtime.TargetResourceReclaimStore.requireClosedUnusedDraft(
                                        reader, runtime.scope, runtime.lineage, input, recovery, prepared);
                            }
                            held.run();
                            requireCurrent();
                            return Boolean.TRUE;
                        },
                        runtime.workerReads(clock));
                runtime.requireGcOwner(clock);
                recovery.requireHeldFor(catalog(), input);
                held.run();
                requireCurrent();
            } finally {
                prepared.debitReads(reads.actualRecords() - rows, reads.actualBytes() - bytes);
            }
        }
    }

    synchronized Optional<SystemMutationResult> retirementMutationResult(SystemMutation mutation, LongSupplier clock) {
        requireGcOwner(clock);
        if ((mutation.type() != SystemMutationType.RESOURCE_RETIRE_INTENT
                        && mutation.type() != SystemMutationType.RESOURCE_DELETE_CONFIRMED
                        && mutation.type() != SystemMutationType.TARGET_RESOURCE_RECLAIM)
                || !scope.shard().equals(mutation.shardId())) {
            throw new IllegalArgumentException("retirement result requires its exact Source operation/Shard");
        }
        if (mutation.type() == SystemMutationType.RESOURCE_RETIRE_INTENT) {
            com.nereusstream.delay.protocol.TargetEvidenceRetireIntentBody.decode(mutation.canonicalBody());
        } else if (mutation.type() == SystemMutationType.RESOURCE_DELETE_CONFIRMED) {
            com.nereusstream.delay.protocol.TargetEvidenceDeleteConfirmedBody.decode(mutation.canonicalBody());
        } else {
            com.nereusstream.delay.protocol.TargetResourceReclaimBody.decode(mutation.canonicalBody());
        }
        return replay.appliedResult(
                new BoundedReadBudget(limits.records(), limits.bytes(), limits.elapsedNanos(), monotonicClock),
                mutation,
                workerReads(clock));
    }

    synchronized void requireRetirementWriter(SystemMutation mutation, LongSupplier clock) {
        requireGcOwner(clock);
        if ((mutation.type() != SystemMutationType.RESOURCE_RETIRE_INTENT
                        && mutation.type() != SystemMutationType.RESOURCE_DELETE_CONFIRMED
                        && mutation.type() != SystemMutationType.TARGET_RESOURCE_RECLAIM)
                || !scope.shard().equals(mutation.shardId())
                || AuthorIdentity.decode(mutation.authorIdentity()).kind() != AuthorIdentity.Kind.SERVICE) {
            throw new IllegalArgumentException("retirement writer changed Source/operation/SERVICE actor");
        }
        if (mutation.type() == SystemMutationType.TARGET_RESOURCE_RECLAIM) {
            final var body = com.nereusstream.delay.protocol.TargetResourceReclaimBody.decode(mutation.canonicalBody());
            if (!body.scope().equals(scope) || !Arrays.equals(body.lineage(), lineage)) {
                throw new IllegalArgumentException("reclaim writer changed Source scope/lineage");
            }
            requireResourceReclaimProtocolActive(body.requiredTuple(), clock);
        } else if (mutation.type() == SystemMutationType.RESOURCE_RETIRE_INTENT) {
            final var body =
                    com.nereusstream.delay.protocol.TargetEvidenceRetireIntentBody.decode(mutation.canonicalBody());
            requireRetirementProtocolActive(body.resource(), clock);
        } else {
            final var body =
                    com.nereusstream.delay.protocol.TargetEvidenceDeleteConfirmedBody.decode(mutation.canonicalBody());
            requireRetirementProtocolActive(body.resource(), body.markerRetained(), clock);
        }
    }

    synchronized void requireResourceReclaimProtocolActive(LongSupplier clock) {
        requireResourceReclaimProtocolActive(
                com.nereusstream.delay.protocol.ProtocolTuple.targetResourceReclaim(), clock);
    }

    private void requireResourceReclaimProtocolActive(
            com.nereusstream.delay.protocol.ProtocolTuple tuple, LongSupplier clock) {
        if (!resourceReclaimProtocolActive(tuple, clock)) {
            throw new IllegalStateException(
                    "reclaim writer requires its exact independently admitted/APPLIED capability "
                            + tuple.bodyVersion());
        }
    }

    private boolean resourceReclaimProtocolActive(
            com.nereusstream.delay.protocol.ProtocolTuple tuple, LongSupplier clock) {
        requireGcOwner(clock);
        final boolean migrated = tuple.equals(
                        com.nereusstream.delay.protocol.ProtocolTuple.targetMigrationObjectPayloadReclaim())
                || tuple.equals(
                        com.nereusstream.delay.protocol.ProtocolTuple.targetMigrationUncommittedObjectReclaim());
        final var activationTuple = tuple;
        return backend.guardedRead(
                new BoundedReadBudget(limits.records(), limits.bytes(), limits.elapsedNanos(), monotonicClock),
                reader -> {
                    if (!com.nereusstream.delay.runtime.TargetProtocolActivationStore.readerAuthorized(
                            reader, scope, lineage, tuple)) {
                        return Boolean.FALSE;
                    }
                    final var activation = com.nereusstream.delay.runtime.TargetProtocolActivationStore.applied(
                            reader, scope, lineage, activationTuple);
                    if (migrated) {
                        final var migration = com.nereusstream.delay.runtime.TargetMigrationStore.requireActivated(
                                reader,
                                java.util.List.of(),
                                scope,
                                lineage,
                                reader.aggregate().mutation());
                        if (!migration.activated()) {
                            return Boolean.FALSE;
                        }
                    }
                    if (activation == null
                            || !activation.body().payload().descriptor().supportsResourceReclaim()
                            || activationTuple.equals(
                                            com.nereusstream.delay.protocol.ProtocolTuple.targetInlinePayloadReclaim())
                                    && !activation.body().payload().descriptor().supportsInlinePayloadReclaim()
                            || activationTuple.equals(com.nereusstream.delay.protocol.ProtocolTuple
                                            .targetSelfContainedInlinePayloadReclaim())
                                    && !activation
                                            .body()
                                            .payload()
                                            .descriptor()
                                            .supportsSelfContainedInlinePayloadReclaim()
                            || activationTuple.equals(
                                            com.nereusstream.delay.protocol.ProtocolTuple
                                                    .targetDuplicatePositionReclaim())
                                    && !activation.body().payload().descriptor().supportsDuplicatePositionReclaim()
                            || activationTuple.equals(
                                            com.nereusstream.delay.protocol.ProtocolTuple.targetIncarnationReclaim())
                                    && !activation.body().payload().descriptor().supportsIncarnationReclaim()
                            || activationTuple.equals(
                                            com.nereusstream.delay.protocol.ProtocolTuple
                                                    .targetAnchorAllocationReclaim())
                                    && !activation.body().payload().descriptor().supportsAnchorAllocationReclaim()
                            || activationTuple.equals(
                                            com.nereusstream.delay.protocol.ProtocolTuple
                                                    .targetUncommittedObjectReclaim())
                                    && !activation
                                            .body()
                                            .payload()
                                            .descriptor()
                                            .supportsUncommittedObjectPayloadReclaim()
                            || activationTuple.equals(
                                            com.nereusstream.delay.protocol.ProtocolTuple.targetObjectPayloadReclaim())
                                    && !activation.body().payload().descriptor().supportsObjectPayloadReclaim()
                            || activationTuple.equals(
                                            com.nereusstream.delay.protocol.ProtocolTuple.targetNativeRetainedReclaim())
                                    && !activation.body().payload().descriptor().supportsNativeRetainedReclaim()) {
                        return Boolean.FALSE;
                    }
                    return Boolean.TRUE;
                },
                workerReads(clock));
    }

    synchronized void requireRetirementProtocolActive(LongSupplier clock) {
        requireRetirementProtocolActive(null, clock);
    }

    synchronized void requireRetirementProtocolActive(
            com.nereusstream.delay.protocol.TargetExternalEvidenceObjectResource resource, LongSupplier clock) {
        requireRetirementProtocolActive(resource, false, clock);
    }

    private void requireRetirementProtocolActive(
            com.nereusstream.delay.protocol.TargetExternalEvidenceObjectResource resource,
            boolean marker,
            LongSupplier clock) {
        requireGcOwner(clock);
        final var tuple = com.nereusstream.delay.protocol.ProtocolTuple.targetEvidenceRetirement();
        if (resource != null
                && (!scope.shard().equals(resource.shard())
                        || !Arrays.equals(scope.tenantScope(), resource.tenantScope())
                        || !Arrays.equals(lineage, resource.recoveryLineage()))) {
            throw new IllegalArgumentException("retirement writer changed actual Source SHARD/tenant/lineage");
        }
        final var compatible = store.controlSnapshot();
        if (compatible == null || !compatible.protocolTuples().contains(tuple)) {
            throw new IllegalStateException("retirement writer lacks independently admitted compatible tuple");
        }
        backend.guardedRead(
                new BoundedReadBudget(limits.records(), limits.bytes(), limits.elapsedNanos(), monotonicClock),
                reader -> {
                    final var activation = com.nereusstream.delay.runtime.TargetProtocolActivationStore.applied(
                            reader, scope, lineage, tuple);
                    if (activation == null
                            || !activation.body().payload().descriptor().supportsAcceptedHistoryTip()) {
                        throw new IllegalStateException(
                                "retirement writer requires actual Source APPLIED descriptor3/Native55 capability");
                    }
                    if (resource != null
                            && resource.provenance()
                                    instanceof
                                    com.nereusstream.delay.protocol.TargetExternalEvidenceObjectResource.ReservedStaging
                            && !activation.body().payload().descriptor().supportsCapacityOwnerStaging()) {
                        throw new IllegalStateException(
                                "staging writer requires actual Source APPLIED descriptor4 capacity-root capability");
                    }
                    if (marker && !activation.body().payload().descriptor().supportsRetainedMarkerConfirmation()) {
                        throw new IllegalStateException(
                                "marker confirmation writer requires actual APPLIED descriptor5 capability");
                    }
                    return Boolean.TRUE;
                },
                workerReads(clock));
    }

    synchronized OptionalLong readTargetActiveMessages(
            final BoundedReadBudget budget, final TargetPartitionId target, final LongSupplier ownerClock) {
        final var clock = Objects.requireNonNull(ownerClock, "ownerClock");
        requireGcOwner(clock);
        return new TargetQueueSnapshotReader(backend, limits.domains())
                .readActiveMessages(budget, target, workerReads(clock));
    }

    synchronized java.util.Optional<com.nereusstream.delay.runtime.TargetMessageMetadataStore.Snapshot>
            readMessageMetadata(
                    BoundedReadBudget budget,
                    com.nereusstream.delay.protocol.DelayMessageId id,
                    LongSupplier ownerClock) {
        requireGcOwner(ownerClock);
        return new com.nereusstream.delay.runtime.TargetMessageMetadataStore(backend, scope, lineage)
                .read(budget, id, workerReads(ownerClock));
    }

    synchronized TargetQueueSnapshotReader.Cut readTargetQueueCut(
            final BoundedReadBudget budget, final LongSupplier ownerClock) {
        final var clock = Objects.requireNonNull(ownerClock, "ownerClock");
        requireGcOwner(clock);
        return new TargetQueueSnapshotReader(backend, limits.domains()).readCut(budget, workerReads(clock));
    }

    synchronized TargetExpiryDiscoveryStore.Discovery discoverMessageExpiry(
            final BoundedReadBudget budget,
            final TargetExpiryDiscoveryStore.Cursor cursor,
            final TrustedUtcIntervalEvidence evidence,
            final LongSupplier ownerClock) {
        final var clock = Objects.requireNonNull(ownerClock, "ownerClock");
        requireGcOwner(clock);
        return expiryDiscovery.discover(budget, cursor, evidence, workerReads(clock));
    }

    synchronized void requireExpirySubmission(
            final TargetExpiryDiscoveryStore.Candidate candidate,
            final TrustedUtcIntervalEvidence evidence,
            final OwnerIdentity owner,
            final LongSupplier ownerClock) {
        final var clock = Objects.requireNonNull(ownerClock, "ownerClock");
        requireGcOwner(clock);
        final var work = Objects.requireNonNull(candidate, "candidate");
        final var proof = Objects.requireNonNull(evidence, "evidence");
        final var exactOwner = Objects.requireNonNull(owner, "owner");
        if (!scope.shard().equals(work.locator().messageId().routingId().shardId())
                || exactOwner.ownerEpoch() != lease.ownerEpoch()
                || !Bytes.constantTimeEquals(exactOwner.leaseFencingDigest(), Bytes.sha256(lease.leaseToken()))) {
            throw new IllegalArgumentException("Target expiry candidate or Owner differs from the active Shard");
        }
        proof.requireEarliestAtLeast(work.expireAtEpochMs());
    }

    synchronized void requireExpiryAuthoritativelyStrict(
            final TargetExpiryDiscoveryStore.Candidate candidate,
            final TrustedUtcIntervalEvidence evidence,
            final OwnerIdentity owner,
            final LongSupplier ownerClock) {
        requireExpirySubmission(candidate, evidence, owner, ownerClock);
    }

    synchronized void requireCurrentExpiryLogPosition(
            final SourcePosition position,
            final Long sourceConnectionGeneration,
            final byte[] guardAttestationDigest,
            final LongSupplier ownerClock) {
        final var clock = Objects.requireNonNull(ownerClock, "ownerClock");
        try {
            requireGcOwner(clock);
            final var persisted = Objects.requireNonNull(position, "persisted Source Position");
            if (!scope.shard().equals(persisted.shardId())) {
                throw new IllegalStateException("Target expiry appender returned a foreign Shard position");
            }
            assignment.activationBarrier().validatePosition(persisted);
            if (persisted instanceof PulsarSourcePosition) {
                if (!(assignment.activationBarrier() instanceof PulsarActivationBarrier barrier)
                        || sourceConnectionGeneration == null
                        || guardAttestationDigest == null) {
                    throw new IllegalStateException("Target expiry append lacks a Pulsar source connection proof");
                }
                barrier.validateSourceConnection(sourceConnectionGeneration, guardAttestationDigest);
            } else if (sourceConnectionGeneration != null || guardAttestationDigest != null) {
                throw new IllegalStateException("Kafka Target expiry append cannot carry a Pulsar connection proof");
            }
            final var applied =
                    Objects.requireNonNull(store.appliedShardLogPosition(), "initialized Target source position");
            if (!applied.sameSourceIdentity(persisted)) {
                throw new IllegalStateException("Target expiry position belongs to another assigned source");
            }
        } catch (RuntimeException | Error failure) {
            fence();
            throw failure;
        }
    }

    synchronized boolean expiryAppendApplied(final SourcePosition position, final LongSupplier ownerClock) {
        final var clock = Objects.requireNonNull(ownerClock, "ownerClock");
        requireGcOwner(clock);
        final var current = Objects.requireNonNull(store.appliedShardLogPosition(), "initialized Target source");
        return current.compareTo(Objects.requireNonNull(position, "expiry source position")) >= 0;
    }

    synchronized Optional<SystemMutationResult> expiryMutationResult(
            final com.nereusstream.delay.protocol.SystemMutation mutation, final LongSupplier ownerClock) {
        final var clock = Objects.requireNonNull(ownerClock, "ownerClock");
        requireGcOwner(clock);
        final var exact = Objects.requireNonNull(mutation, "mutation");
        if (exact.type() != SystemMutationType.EXPIRE_GENERATION) {
            throw new IllegalArgumentException("Target expiry reconciliation requires EXPIRE_GENERATION");
        }
        return replay.appliedResult(
                new BoundedReadBudget(limits.records(), limits.bytes(), limits.elapsedNanos(), monotonicClock),
                exact,
                workerReads(clock));
    }

    /** Validates one current head and its frozen byte cost only when the Worker selects it. */
    synchronized TargetHeadCostProbe.Cost probeSelectedHead(
            final BoundedReadBudget budget, final TargetHeadRef selected, final LongSupplier ownerClock) {
        final var clock = Objects.requireNonNull(ownerClock, "ownerClock");
        requireGcOwner(clock);
        return new TargetHeadCostProbe(backend, scope, limits.domains()).probe(budget, selected, workerReads(clock));
    }

    /** Builds historical Native trust from this Owner's exact source-applied Store view. */
    public synchronized TargetNativePolicyTrustStore nativePolicyTrustStore(final LongSupplier ownerClock) {
        final var clock = Objects.requireNonNull(ownerClock, "ownerClock");
        requireGcOwner(clock);
        return new TargetNativePolicyTrustStore(
                backend,
                scope,
                lineage,
                limits.records(),
                limits.bytes(),
                limits.elapsedNanos(),
                monotonicClock,
                nativePolicyReads(clock));
    }

    private TargetStoreBackend.ReadAuthority workerReads(final LongSupplier clock) {
        return (actual, actualScope) -> {
            requireGcOwner(clock);
            return gcGuard(authorities.reads().acquire(actual, actualScope), actual, actualScope, clock);
        };
    }

    void requireCheckpointReadCapability() {
        if (!(authorities.reads() instanceof TargetStoreBackend.CheckpointReadAuthority)) {
            throw new UnsupportedOperationException(
                    "checkpoint preparation requires original local read-hold authority");
        }
    }

    /**
     * Legacy providers remain confined to the original component path; configured services require the new capability.
     */
    private <T> T checkpointRead(
            final BoundedReadBudget budget,
            final java.util.function.Function<TargetStoreBackend.Reader, T> projection,
            final LongSupplier clock) {
        final var checkpoint = checkpointReads(clock);
        if (checkpoint != null) {
            return backend.checkpointRead(budget, projection, checkpoint);
        }
        requireGcOwner(clock);
        final var value = backend.guardedRead(budget, projection, workerReads(clock));
        requireGcOwner(clock);
        return value;
    }

    private TargetStoreBackend.CheckpointReadAuthority checkpointReads(final LongSupplier clock) {
        if (!(authorities.reads() instanceof TargetStoreBackend.CheckpointReadAuthority original)) {
            return null;
        }
        return (actual, actualScope) -> {
            requireGcOwner(clock);
            if (!scope.equals(actualScope) || !Arrays.equals(metadata.encode(), actual.encode())) {
                throw new IllegalStateException("checkpoint read hold belongs to another Source Store/scope");
            }
            final OwnerLease acquiredLease = lease;
            final var external = Objects.requireNonNull(
                    original.acquireCheckpointRead(actual, actualScope), "original checkpoint read hold");
            return new TargetStoreBackend.CheckpointReadHold() {
                private long lastNow = -1;

                @Override
                public void requireExternalCurrent() {
                    requireGcOwner(clock);
                    external.requireExternalCurrent();
                    requireGcOwner(clock);
                    requireLocalCurrent();
                }

                @Override
                public synchronized void requireLocalCurrent() {
                    requireLocalOwner();
                    external.requireLocalCurrent();
                    requireLocalOwner();
                }

                private void requireLocalOwner() {
                    final OwnerLease current = lease;
                    final long now = clock.getAsLong();
                    if (recoveryOnly
                            || fenced
                            || store.isCloseStarted()
                            || now < lastNow
                            || !acquiredLease.sameIdentity(current)
                            || !acquiredLease.validAt(now)
                            || !current.validAt(now)
                            || current.state() != ShardLifecycleState.ACTIVE_FOR_COMMANDS
                            || store.runtimeMetadata().lastOpenedOwnerEpoch() != acquiredLease.ownerEpoch()
                            || !scope.equals(actualScope)
                            || !Arrays.equals(metadata.encode(), actual.encode())) {
                        throw new IllegalStateException("checkpoint read lost its original local Source Owner/Store");
                    }
                    lastNow = now;
                }

                @Override
                public void close() {
                    external.close();
                }

                @Override
                public boolean cleanupComplete() {
                    return external.cleanupComplete();
                }

                @Override
                public java.util.concurrent.CompletableFuture<Void> retryCleanup() {
                    return external.retryCleanup();
                }
            };
        };
    }

    private TargetStoreBackend.ReadAuthority nativePolicyReads(final LongSupplier clock) {
        return (actual, actualScope) -> {
            requireGcOwner(clock);
            if (!scope.equals(actualScope) || !Arrays.equals(metadata.encode(), actual.encode())) {
                throw new IllegalStateException("Target Native trust belongs to another Store/scope");
            }
            final byte[] sourceFrontier = Objects.requireNonNull(
                            store.appliedShardLogPosition(), "initialized Target source")
                    .canonicalBytes();
            final var external = Objects.requireNonNull(
                    authorities.reads().acquire(actual, actualScope), "Target Native read guard");
            return new TargetStoreBackend.CommitGuard() {
                @Override
                public void requireCurrent() {
                    if (!scope.equals(actualScope) || !Arrays.equals(metadata.encode(), actual.encode())) {
                        throw new IllegalStateException("Target Native trust guard belongs to another Store/scope");
                    }
                    requireGcOwner(clock);
                    external.requireCurrent();
                    requireGcOwner(clock);
                    final var current =
                            Objects.requireNonNull(store.appliedShardLogPosition(), "initialized Target source");
                    if (!Arrays.equals(sourceFrontier, current.canonicalBytes())) {
                        throw new IllegalStateException("Target Native trust source frontier changed during read");
                    }
                }

                @Override
                public void close() {
                    external.close();
                }
            };
        };
    }

    /** Queues an unpublished candidate on this Owner's exact source/Store WorkClass graph. */
    public synchronized TargetCheckpointCandidateWorkClassExecutor.Submission submitLocalCheckpointCandidate(
            final WorkClassExecutionRegistry registry,
            final CheckpointUploadIntentAuthority intents,
            final LongSupplier ownerClock,
            final Path checkpointPath,
            final CheckpointUploadIntent pending,
            final CheckpointManifestLimits physicalLimits,
            final TargetCheckpointRootVerifier.QuotaAuditLimits quotaLimits,
            final TargetCheckpointRootVerifier.LedgerAuditLimits ledgerLimits) {
        return submitLocalCheckpointCandidate(
                registry,
                intents,
                ownerClock,
                checkpointPath,
                pending,
                physicalLimits,
                quotaLimits,
                ledgerLimits,
                () -> {});
    }

    synchronized TargetCheckpointCandidateWorkClassExecutor.Submission submitLocalCheckpointCandidate(
            final WorkClassExecutionRegistry registry,
            final CheckpointUploadIntentAuthority intents,
            final LongSupplier ownerClock,
            final Path checkpointPath,
            final CheckpointUploadIntent pending,
            final CheckpointManifestLimits physicalLimits,
            final TargetCheckpointRootVerifier.QuotaAuditLimits quotaLimits,
            final TargetCheckpointRootVerifier.LedgerAuditLimits ledgerLimits,
            final Runnable sourceCutGuard) {
        if (workClasses == null || workClasses != Objects.requireNonNull(registry, "registry")) {
            throw new IllegalStateException("Target checkpoint requires the bound source WorkClass graph");
        }
        final LongSupplier clock = Objects.requireNonNull(ownerClock, "ownerClock");
        final Runnable cut = Objects.requireNonNull(sourceCutGuard, "sourceCutGuard");
        requireGcOwner(clock);
        cut.run();
        final var executor = new TargetCheckpointCandidateWorkClassExecutor(
                registry, store, authorities.leases(), intents, clock, () -> {
                    requireGcOwner(clock);
                    cut.run();
                });
        return executor.submit(new TargetCheckpointCandidateWorkClassExecutor.Request(
                checkpointPath, pending, lease, physicalLimits, quotaLimits, ledgerLimits));
    }

    synchronized TargetCheckpointCandidateWorkClassExecutor.Submission submitSemanticCheckpointCandidate(
            final WorkClassExecutionRegistry registry,
            final CheckpointUploadIntentAuthority intents,
            final LongSupplier ownerClock,
            final Path checkpointPath,
            final CheckpointUploadIntent pending,
            final CheckpointManifestLimits physicalLimits,
            final TargetCheckpointRootVerifier.QuotaAuditLimits quotaLimits,
            final TargetCheckpointRootVerifier.LedgerAuditLimits ledgerLimits,
            final com.nereusstream.delay.store.TargetCheckpointSemanticSnapshot snapshot,
            final com.nereusstream.delay.store.TargetCheckpointSemanticSnapshot.Limits semanticLimits,
            final Runnable sourceCutGuard,
            final Runnable protectionGuard) {
        return submitSemanticCheckpointCandidate(
                registry,
                intents,
                ownerClock,
                checkpointPath,
                pending,
                physicalLimits,
                quotaLimits,
                ledgerLimits,
                snapshot,
                semanticLimits,
                sourceCutGuard,
                protectionGuard,
                null,
                null);
    }

    synchronized TargetCheckpointCandidateWorkClassExecutor.Submission submitSemanticCheckpointCandidate(
            WorkClassExecutionRegistry registry,
            CheckpointUploadIntentAuthority intents,
            LongSupplier ownerClock,
            Path checkpointPath,
            CheckpointUploadIntent pending,
            CheckpointManifestLimits physicalLimits,
            TargetCheckpointRootVerifier.QuotaAuditLimits quotaLimits,
            TargetCheckpointRootVerifier.LedgerAuditLimits ledgerLimits,
            com.nereusstream.delay.store.TargetCheckpointSemanticSnapshot snapshot,
            com.nereusstream.delay.store.TargetCheckpointSemanticSnapshot.Limits semanticLimits,
            Runnable sourceCutGuard,
            Runnable protectionGuard,
            TargetCheckpointCandidateWorkClassExecutor.PublicationPlan publication,
            SchedulerBudget settlementBudget) {
        if (workClasses == null || workClasses != Objects.requireNonNull(registry, "registry")) {
            throw new IllegalStateException("Target semantic candidate requires the bound source WorkClass graph");
        }
        final var clock = Objects.requireNonNull(ownerClock, "ownerClock");
        final var cut = Objects.requireNonNull(sourceCutGuard, "sourceCutGuard");
        final var protection = Objects.requireNonNull(protectionGuard, "protectionGuard");
        final Runnable guard = () -> {
            requireGcOwner(clock);
            cut.run();
            protection.run();
        };
        guard.run();
        final var executor = new TargetCheckpointCandidateWorkClassExecutor(
                registry, store, authorities.leases(), intents, clock, guard, settlementBudget);
        final var request = new TargetCheckpointCandidateWorkClassExecutor.SemanticRequest(
                new TargetCheckpointCandidateWorkClassExecutor.Request(
                        checkpointPath, pending, lease, physicalLimits, quotaLimits, ledgerLimits),
                snapshot,
                semanticLimits,
                guard);
        return publication == null
                ? executor.submitSemantic(request)
                : executor.submitSemanticPublication(request, publication);
    }

    synchronized TargetCheckpointCandidateWorkClassExecutor.Submission submitCollectedSemanticCheckpointCandidate(
            WorkClassExecutionRegistry registry,
            CheckpointUploadIntentAuthority intents,
            LongSupplier ownerClock,
            Path checkpointPath,
            CheckpointUploadIntent pending,
            CheckpointManifestLimits physicalLimits,
            TargetCheckpointRootVerifier.QuotaAuditLimits quotaLimits,
            TargetCheckpointRootVerifier.LedgerAuditLimits ledgerLimits,
            Supplier<Optional<com.nereusstream.delay.store.TargetCheckpointSemanticSnapshot>> inputs,
            com.nereusstream.delay.store.TargetCheckpointSemanticSnapshot.Limits semanticLimits,
            Runnable sourceCutGuard,
            Runnable protectionGuard,
            TargetCheckpointCandidateWorkClassExecutor.PublicationPlan publication,
            SchedulerBudget settlementBudget,
            TargetCheckpointCandidateWorkClassExecutor.IntentRegistration registration) {
        if (workClasses == null || workClasses != Objects.requireNonNull(registry, "registry")) {
            throw new IllegalStateException("Target semantic collection requires the bound source WorkClass graph");
        }
        final Runnable guard = () -> {
            requireGcOwner(ownerClock);
            sourceCutGuard.run();
            protectionGuard.run();
        };
        guard.run();
        final var executor = new TargetCheckpointCandidateWorkClassExecutor(
                registry, store, authorities.leases(), intents, ownerClock, guard, settlementBudget);
        return executor.submitCollectedSemantic(
                new TargetCheckpointCandidateWorkClassExecutor.Request(
                        checkpointPath, pending, lease, physicalLimits, quotaLimits, ledgerLimits),
                inputs,
                semanticLimits,
                guard,
                publication,
                registration);
    }

    OxiaOwnerLeaseStore drainAuthority() {
        return authorities.leases();
    }

    synchronized OwnerLease requireActiveDrainLease(final LongSupplier clock) {
        requireGcOwner(Objects.requireNonNull(clock, "clock"));
        return lease;
    }

    synchronized OwnerLease snapshotDrainLease() {
        return lease;
    }

    private TargetStoreBackend.CommitGuard gcGuard(
            final TargetStoreBackend.CommitGuard external,
            final StoreMetadata actual,
            final TargetQuotaScope actualScope,
            final LongSupplier clock) {
        final var delegate = Objects.requireNonNull(external, "Close GC authority guard");
        return new TargetStoreBackend.CommitGuard() {
            @Override
            public void requireCurrent() {
                if (!scope.equals(actualScope) || !Arrays.equals(metadata.encode(), actual.encode())) {
                    throw new IllegalStateException("Close GC guard belongs to another Store/scope");
                }
                requireGcOwner(clock);
                delegate.requireCurrent();
                requireGcOwner(clock);
            }

            @Override
            public void close() {
                delegate.close();
            }
        };
    }

    private void requireGcOwner(final LongSupplier clock) {
        try {
            if (recoveryOnly) {
                throw new IllegalStateException("Target recovery cannot perform active maintenance");
            }
            requireOwner(clock);
        } catch (RuntimeException | Error failure) {
            fence();
            throw failure;
        }
    }

    @Override
    synchronized void requireSubmission(final SourceReplayEntry entry, final boolean recovery) {
        if (!operationEnvelopeReady()) {
            throw new TargetSourceAuthorityPreparation.InputUnavailable(
                    "Source Native work precedes its completed actual service qualification");
        }
        if (fenced || recovery != recoveryOnly) {
            throw new IllegalStateException("Target source lifecycle does not match its apply submission");
        }
        validateEntry(entry);
        sourceSubmissionStarted = true;
    }

    @Override
    synchronized SourceReplayOutcome apply(
            final SourceReplayEntry entry, final LongSupplier clock, final boolean recovery) {
        final var preparation = authorityPreparation;
        final var tail = preparation == null ? null : preparation.archiveTail(entry);
        return backend.withArchiveTail(tail, () -> applyWithPreparedArchive(entry, clock, recovery));
    }

    private SourceReplayOutcome applyWithPreparedArchive(
            final SourceReplayEntry entry, final LongSupplier clock, final boolean recovery) {
        final var budget = beginSourceAction();
        try {
            requireSubmission(entry, recovery);
            requireOwner(clock);
            final var migration = migrationCompatibility;
            if (migration != null) {
                final var route = migration.route(this, entry);
                if (route == TargetMigrationCompatibilityRuntime.Route.LEGACY
                        || route == TargetMigrationCompatibilityRuntime.Route.LEGACY_FIRST) {
                    return completeSourceAction(
                            migration.apply(this, entry, writes(authorities.duplicateWrites(), entry, clock), budget));
                }
                if (route == TargetMigrationCompatibilityRuntime.Route.ARCHIVE_LOOKUP) {
                    throw new TargetSourceAuthorityPreparation.Required();
                }
                if (route == TargetMigrationCompatibilityRuntime.Route.ARCHIVE_CLOSED) {
                    final var original = migration.archiveClosed(this, entry);
                    final SourceReplayOutcome outcome;
                    final var frontier = Objects.requireNonNull(
                            store.appliedShardLogPosition(), "actual Source frontier for closed-contract replay");
                    if (entry.position().compareTo(frontier) <= 0) {
                        try {
                            outcome = com.nereusstream.delay.runtime.TargetMigrationArchiveStore.readPhysicalReplay(
                                    backend, scope, lineage, entry, budget, reads(entry, clock));
                        } catch (ReadIncompleteException incomplete) {
                            throw new ReadYield(incomplete);
                        }
                    } else {
                        final com.nereusstream.delay.runtime.TargetMigrationArchiveStore.PreparedReplay first;
                        try {
                            first = com.nereusstream.delay.runtime.TargetMigrationArchiveStore.prepareClosed(
                                    backend,
                                    scope,
                                    lineage,
                                    original.limits(),
                                    budget,
                                    original.takeover(),
                                    entry,
                                    original.decision(),
                                    original.inputs());
                        } catch (ReadIncompleteException incomplete) {
                            throw new ReadYield(incomplete);
                        }
                        outcome = com.nereusstream.delay.runtime.TargetMigrationArchiveStore.commitClosed(
                                first, writes(original.commits(), entry, clock));
                    }
                    return completeSourceAction(outcome);
                }
                if (route == TargetMigrationCompatibilityRuntime.Route.ARCHIVE_FIRST) {
                    final var original = migration.archiveReplay(this, entry);
                    final SourceReplayOutcome outcome;
                    final var frontier = Objects.requireNonNull(
                            store.appliedShardLogPosition(), "actual Source frontier for archive replay");
                    if (entry.position().compareTo(frontier) <= 0) {
                        try {
                            outcome = com.nereusstream.delay.runtime.TargetMigrationArchiveStore.readPhysicalReplay(
                                    backend, scope, lineage, entry, budget, reads(entry, clock));
                        } catch (ReadIncompleteException incomplete) {
                            throw new ReadYield(incomplete);
                        }
                    } else {
                        final com.nereusstream.delay.runtime.TargetMigrationArchiveStore.PreparedReplay first;
                        try {
                            first = com.nereusstream.delay.runtime.TargetMigrationArchiveStore.prepareReplay(
                                    backend,
                                    scope,
                                    lineage,
                                    original.limits(),
                                    budget,
                                    original.takeover(),
                                    original.logical(),
                                    entry,
                                    original.inputs());
                        } catch (ReadIncompleteException incomplete) {
                            throw new ReadYield(incomplete);
                        }
                        outcome = com.nereusstream.delay.runtime.TargetMigrationArchiveStore.commitReplay(
                                first, writes(original.commits(), entry, clock));
                    }
                    return completeSourceAction(outcome);
                }
            }
            if (entry instanceof SourceReplayRecord command) {
                return completeSourceAction(applyCommand(command, clock, budget));
            }
            final var mutation = (SourceReplayMutation) entry;
            final TargetSystemReplayStore.Prepared duplicate;
            final var replayFees = scopeFees(mutation);
            // Only backend preparation yields are retryable. External resolution and commit failures must fence.
            try {
                duplicate = prepareSystemReplay(budget, mutation, replayFees).orElse(null);
            } catch (ReadIncompleteException incomplete) {
                throw new ReadYield(incomplete);
            }
            final boolean requiresSloQualification = duplicate == null && sloFirstRequiresQualification(entry, budget);
            if (requiresSloQualification) {
                requireIncomingSloScopeQualified();
            }
            final SystemMutationResult result;
            if (duplicate != null) {
                result = replay.commit(
                        duplicate,
                        writes(
                                replayFees != null && replayFees.used
                                        ? replayFees.protect(authorities.duplicateWrites())
                                        : authorities.duplicateWrites(),
                                entry,
                                clock,
                                false,
                                replayFees != null && replayFees.used ? replayFees : null),
                        reads(entry, clock));
            } else if (mutation.mutation().type() == SystemMutationType.TIME_FENCE) {
                final var control = Objects.requireNonNull(authorities.fences().resolve(mutation), "fence control");
                final TargetTimeFenceStore.Prepared first;
                try {
                    first = fences.prepareFirst(budget, mutation.mutation(), entry.position(), control.authority());
                } catch (ReadIncompleteException incomplete) {
                    throw new ReadYield(incomplete);
                }
                result = fences.commit(first, writes(control.commit(), entry, clock));
            } else if (mutation.mutation().type() == SystemMutationType.EXPIRE_GENERATION) {
                final var control =
                        Objects.requireNonNull(authorities.expiries().resolve(mutation), "Target expiry control");
                final TargetExpireGenerationStore.Prepared first;
                try {
                    first = expiries.prepareFirst(
                            budget, mutation.mutation(), entry.position(), control.authority(), legacyEvent(entry));
                } catch (ReadIncompleteException incomplete) {
                    throw new ReadYield(incomplete);
                }
                result = expiries.commit(first, writes(control.commit(), entry, clock));
            } else if (mutation.mutation().type() == SystemMutationType.TARGET_PUBLISH_ADMISSION) {
                final var control = Objects.requireNonNull(
                        authorities.admissions().resolve(mutation), "Target Publish Admission authority");
                final TargetPublishAdmissionStore.Prepared first;
                try {
                    first = targetAdmissions.prepareFirst(
                            budget,
                            mutation.mutation(),
                            entry.position(),
                            control.authority(),
                            qualifiedSloSamples(control.samples()),
                            legacyEvent(entry));
                } catch (ReadIncompleteException incomplete) {
                    throw new ReadYield(incomplete);
                }
                result = targetAdmissions.commit(first, writes(control.commit(), entry, clock));
            } else if (mutation.mutation().type() == SystemMutationType.PUBLISH_OUTCOME
                    || mutation.mutation().type() == SystemMutationType.EVIDENCE_RESOLUTION) {
                final var control = Objects.requireNonNull(
                        authorities.outcomes().resolve(mutation), "Target Publish Outcome authority");
                final TargetPublishOutcomeStore.Prepared first;
                try {
                    first = targetOutcomes.prepareFirst(
                            budget, mutation.mutation(), entry.position(), control.authority(), legacyEvent(entry));
                } catch (ReadIncompleteException incomplete) {
                    throw new ReadYield(incomplete);
                }
                result = targetOutcomes.commit(first, writes(control.commit(), entry, clock));
            } else if (mutation.mutation().type() == SystemMutationType.TARGET_RESOURCE_RECLAIM) {
                final var reclaim = new com.nereusstream.delay.runtime.TargetResourceReclaimStore(
                        backend, scope, lineage, limits.counters(), limits.domains());
                final ReclaimControl control;
                final com.nereusstream.delay.runtime.TargetResourceReclaimStore.Prepared first;
                try {
                    control = !reclaim.requiresInputs(budget, mutation.mutation(), entry.position())
                            ? new ReclaimControl(
                                    new com.nereusstream.delay.runtime.TargetResourceReclaimStore.Authority() {
                                        public com.nereusstream.delay.runtime.TargetResourceReclaimStore.SourceHistory
                                                history(
                                                        TargetQuotaScope actual,
                                                        SystemMutation input,
                                                        SourcePosition source) {
                                            throw new TargetSourceAuthorityPreparation.Required();
                                        }

                                        public com.nereusstream.delay.runtime.TargetResourceReclaimStore.Protection
                                                protect(
                                                        TargetQuotaScope actual,
                                                        SystemMutation input,
                                                        SourcePosition source,
                                                        com.nereusstream.delay.protocol
                                                                        .TargetRetirementAuthorizationHistory.Grant
                                                                grant) {
                                            throw new TargetSourceAuthorityPreparation.Required();
                                        }
                                    },
                                    authorities.duplicateWrites())
                            : Objects.requireNonNull(
                                    authorities.reclaims().resolve(mutation), "original Native reclaim authority");
                    first = reclaim.prepareFirst(budget, mutation.mutation(), entry.position(), control.authority());
                } catch (ReadIncompleteException incomplete) {
                    throw new ReadYield(incomplete);
                }
                result = reclaim.commit(first, writes(control.commit(), entry, clock));
            } else if (mutation.mutation().type() == SystemMutationType.RESOURCE_RETIRE_INTENT
                    || mutation.mutation().type() == SystemMutationType.RESOURCE_DELETE_CONFIRMED) {
                // This operation needs four counters; existing smaller runtime limits retain their old scope.
                final var retirement = new com.nereusstream.delay.runtime.TargetEvidenceRetirementStore(
                        backend, scope, lineage, limits.counters(), limits.domains());
                final RetirementControl control;
                try {
                    control = mutation.mutation().type() == SystemMutationType.RESOURCE_DELETE_CONFIRMED
                                    && !retirement.requiresConfirmationInputs(
                                            budget, mutation.mutation(), entry.position())
                            ? new RetirementControl(
                                    new com.nereusstream.delay.runtime.TargetEvidenceRetirementStore.Authority() {
                                        public com.nereusstream.delay.runtime.TargetEvidenceRetirementStore.Approval
                                                resolve(
                                                        TargetQuotaScope actual,
                                                        AuthorIdentity actor,
                                                        SystemMutation input,
                                                        SourcePosition position) {
                                            throw new TargetSourceAuthorityPreparation.Required();
                                        }

                                        public com.nereusstream.delay.runtime.TargetEvidenceRetirementStore
                                                        .SourceHistory
                                                history(
                                                        TargetQuotaScope actual,
                                                        AuthorIdentity actor,
                                                        SystemMutation input,
                                                        SourcePosition position) {
                                            throw new TargetSourceAuthorityPreparation.Required();
                                        }
                                    },
                                    authorities.duplicateWrites())
                            : Objects.requireNonNull(
                                    authorities.retirements().resolve(mutation),
                                    "Target evidence retirement authority");
                } catch (ReadIncompleteException incomplete) {
                    throw new ReadYield(incomplete);
                }
                final com.nereusstream.delay.runtime.TargetEvidenceRetirementStore.Prepared first;
                try {
                    first = mutation.mutation().type() == SystemMutationType.RESOURCE_RETIRE_INTENT
                            ? retirement.prepareFirst(
                                    budget, mutation.mutation(), entry.position(), control.authority())
                            : retirement.prepareConfirmationFirst(
                                    budget, mutation.mutation(), entry.position(), control.authority());
                } catch (ReadIncompleteException incomplete) {
                    throw new ReadYield(incomplete);
                }
                result = retirement.commit(first, writes(control.commit(), entry, clock));
            } else if (com.nereusstream.delay.protocol.TargetPayloadSummaryInitializationBody.isControl(
                    mutation.mutation())) {
                final var preparation =
                        Objects.requireNonNull(authorityPreparation, "original summary Source input preparation");
                final var control = preparation.payloadSummary(mutation);
                final com.nereusstream.delay.runtime.TargetPayloadSummaryInitializationStore.Prepared first;
                try {
                    first = com.nereusstream.delay.runtime.TargetPayloadSummaryInitializationStore.prepareFirst(
                            backend,
                            scope,
                            lineage,
                            limits.counters(),
                            limits.domains(),
                            budget,
                            control.prepared(),
                            mutation.mutation(),
                            entry.position(),
                            control.authority());
                } catch (ReadIncompleteException incomplete) {
                    throw new ReadYield(incomplete);
                }
                result = com.nereusstream.delay.runtime.TargetPayloadSummaryInitializationStore.commit(
                        first, writes(control.commit(), entry, clock));
            } else if (com.nereusstream.delay.protocol.TargetMigrationControlBody.isControl(mutation.mutation())) {
                final var body = com.nereusstream.delay.protocol.TargetMigrationControlBody.decode(
                        mutation.mutation().canonicalBody());
                if (body.request() instanceof com.nereusstream.delay.protocol.TargetMigrationActivateRequest) {
                    throw new IllegalStateException(
                            "a new migration ACTIVATE requires its original fenced candidate bootstrap");
                }
                final var control = Objects.requireNonNull(
                        authorities.migrations().resolve(mutation), "original migration management authority");
                if (control.importLimits().maximumCounters() > limits.counters()
                        || control.importLimits().maximumDomains() > limits.domains()) {
                    throw new IllegalArgumentException("migration management exceeds original Source limits");
                }
                if (body.request() instanceof com.nereusstream.delay.protocol.TargetMigrationSettlementRequest) {
                    final com.nereusstream.delay.runtime.TargetMigrationStore.PreparedSettlement first;
                    try {
                        first = com.nereusstream.delay.runtime.TargetMigrationStore.prepareSettlement(
                                backend,
                                scope,
                                lineage,
                                control.importLimits(),
                                budget,
                                control.prepared(),
                                mutation.mutation(),
                                entry.position(),
                                control.authority(),
                                control.settlement(),
                                legacyEvent(entry));
                    } catch (ReadIncompleteException incomplete) {
                        throw new ReadYield(incomplete);
                    }
                    result = com.nereusstream.delay.runtime.TargetMigrationStore.commitSettlement(
                            first, writes(control.commit(), entry, clock));
                } else if (body.request() instanceof com.nereusstream.delay.protocol.TargetMigrationArchiveRequest) {
                    final var archive = Objects.requireNonNull(control.archive(), "actual original archive inputs");
                    final com.nereusstream.delay.runtime.TargetMigrationArchiveStore.Prepared first;
                    try {
                        first = com.nereusstream.delay.runtime.TargetMigrationArchiveStore.prepareFirst(
                                backend,
                                scope,
                                lineage,
                                control.importLimits(),
                                budget,
                                control.prepared(),
                                mutation.mutation(),
                                entry.position(),
                                control.authority(),
                                archive.copy(),
                                archive.takeover(),
                                archive.received(),
                                archive.original());
                    } catch (ReadIncompleteException incomplete) {
                        throw new ReadYield(incomplete);
                    }
                    result = com.nereusstream.delay.runtime.TargetMigrationArchiveStore.commit(
                            first, writes(control.commit(), entry, clock));
                    if (((com.nereusstream.delay.protocol.TargetMigrationArchiveRequest) body.request()).takeover()
                            && result.applyStatus() == com.nereusstream.delay.runtime.ApplyStatus.APPLIED) {
                        archiveActivation = new ArchiveActivation(
                                entry,
                                (com.nereusstream.delay.protocol.TargetMigrationArchiveRequest) body.request(),
                                Objects.requireNonNull(archive.received(), "actual new-owner received takeover"),
                                clock);
                    }
                } else {
                    final com.nereusstream.delay.runtime.TargetMigrationRetirementStore.Prepared first;
                    try {
                        first = com.nereusstream.delay.runtime.TargetMigrationRetirementStore.prepareFirst(
                                backend,
                                scope,
                                lineage,
                                control.importLimits(),
                                budget,
                                control.prepared(),
                                mutation.mutation(),
                                entry.position(),
                                control.authority(),
                                control.retirement());
                    } catch (ReadIncompleteException incomplete) {
                        throw new ReadYield(incomplete);
                    }
                    result = com.nereusstream.delay.runtime.TargetMigrationRetirementStore.commit(
                            first, writes(control.commit(), entry, clock));
                }
            } else if (isProtocolActivation(mutation.mutation())) {
                final var control = Objects.requireNonNull(
                        authorities.protocolActivations().resolve(mutation), "Target protocol activation authority");
                final var activations = new com.nereusstream.delay.runtime.TargetProtocolActivationStore(
                        backend, scope, lineage, limits.counters(), limits.domains());
                final com.nereusstream.delay.runtime.TargetProtocolActivationStore.Prepared first;
                try {
                    first = activations.prepareFirst(
                            budget, control.prepared(), mutation.mutation(), entry.position(), control.authority());
                } catch (ReadIncompleteException incomplete) {
                    throw new ReadYield(incomplete);
                }
                result = activations.commit(first, writes(control.commit(), entry, clock));
            } else if (com.nereusstream.delay.protocol.TargetScopeControlObligationBody.isControl(
                    mutation.mutation())) {
                final var control = Objects.requireNonNull(
                        authorities.scopeObligations().resolve(mutation), "original paid Scope obligation inputs");
                final var obligations = new com.nereusstream.delay.runtime.TargetScopeControlObligationStore(
                        backend, scope, lineage, limits.counters(), limits.domains());
                final com.nereusstream.delay.runtime.TargetScopeControlObligationStore.Prepared first;
                try {
                    first = obligations.prepareFirst(
                            budget, control.prepared(), mutation.mutation(), entry.position(), control.authority());
                } catch (ReadIncompleteException incomplete) {
                    throw new ReadYield(incomplete);
                }
                result = obligations.commit(first, writes(control.commit(), entry, clock));
            } else if (com.nereusstream.delay.protocol.TargetParentControlCreditBody.isControl(mutation.mutation())) {
                final var control = Objects.requireNonNull(
                        authorities.parentCredits().resolve(mutation), "original paid parent credit inputs");
                final var credits = new com.nereusstream.delay.runtime.TargetParentControlCreditStore(
                        backend, scope, lineage, limits.counters(), limits.domains());
                final com.nereusstream.delay.runtime.TargetParentControlCreditStore.Prepared first;
                try {
                    first = credits.prepareFirst(
                            budget, control.prepared(), mutation.mutation(), entry.position(), control.authority());
                } catch (ReadIncompleteException incomplete) {
                    throw new ReadYield(incomplete);
                }
                result = credits.commit(first, writes(control.commit(), entry, clock));
            } else if (mutation.mutation().type() == SystemMutationType.TARGET_SLO_OBSERVATION) {
                final var control = Objects.requireNonNull(
                        authorities.sloEvents().resolve(mutation), "original Target SLO event inputs");
                final var events = new com.nereusstream.delay.runtime.TargetSloObservationEventStore(
                        backend, scope, lineage, limits.counters(), limits.domains());
                final com.nereusstream.delay.runtime.TargetSloObservationEventStore.Prepared first;
                try {
                    first = events.prepareFirst(budget, mutation.mutation(), entry.position(), control.authority());
                } catch (ReadIncompleteException incomplete) {
                    throw new ReadYield(incomplete);
                }
                result = events.commit(first, writes(control.commit(), entry, clock, requiresSloQualification));
            } else if (isSloWriterControl(mutation.mutation())) {
                final var control = Objects.requireNonNull(
                        authorities.sloWriters().resolve(mutation), "original SLO writer Control inputs");
                if (!recoveryOnly
                        && com.nereusstream.delay.protocol.TargetSloWriterControlBody.decode(
                                                mutation.mutation().canonicalBody())
                                        .request()
                                        .operationKind()
                                == com.nereusstream.delay.protocol.ControlOperationKind.REGISTER_TARGET_SLO_WRITER_EPOCH
                        && !sloServiceConfigured()
                        && !sloInputExpired(mutation, budget)) {
                    throw new TargetSourceAuthorityPreparation.InputUnavailable(
                            "certification REGISTER lacks actual Final/timeout/custody maintenance");
                }
                final var writers = new com.nereusstream.delay.runtime.TargetSloWriterEpochStore(
                        backend, scope, lineage, limits.counters(), limits.domains());
                final com.nereusstream.delay.runtime.TargetSloWriterEpochStore.Prepared first;
                try {
                    first = writers.prepareFirst(
                            budget, control.prepared(), mutation.mutation(), entry.position(), control.authority());
                } catch (ReadIncompleteException incomplete) {
                    throw new ReadYield(incomplete);
                }
                result = writers.commit(first, writes(control.commit(), entry, clock, requiresSloQualification));
            } else if (isSloObservationControl(mutation.mutation())) {
                final var control = Objects.requireNonNull(
                        authorities.sloObservations().resolve(mutation), "original Target SLO Control inputs");
                if (!recoveryOnly
                        && com.nereusstream.delay.protocol.TargetSloObservationControlBody.decode(
                                                mutation.mutation().canonicalBody())
                                        .request()
                                        .operationKind()
                                == com.nereusstream.delay.protocol.ControlOperationKind.ENABLE_TARGET_SLO_CERTIFICATION
                        && !sloServiceConfigured()
                        && !sloInputExpired(mutation, budget)) {
                    throw new TargetSourceAuthorityPreparation.InputUnavailable(
                            "certification ENABLE lacks actual Final/timeout/custody maintenance");
                }
                final var mode = new com.nereusstream.delay.runtime.TargetSloObservationStore(
                        backend, scope, lineage, limits.counters(), limits.domains());
                final com.nereusstream.delay.runtime.TargetSloObservationStore.Prepared first;
                try {
                    first = mode.prepareFirst(
                            budget, control.prepared(), mutation.mutation(), entry.position(), control.authority());
                } catch (ReadIncompleteException incomplete) {
                    throw new ReadYield(incomplete);
                }
                result = mode.commit(first, writes(control.commit(), entry, clock, requiresSloQualification));
            } else if (isChannelControl(mutation.mutation())) {
                final var control = Objects.requireNonNull(
                        authorities.channelControls().resolve(mutation), "Target channel lifecycle authority");
                final var actualOwner = control.authority().currentOwner();
                if (actualOwner.ownerEpoch() != lease.ownerEpoch()
                        || !Bytes.constantTimeEquals(actualOwner.leaseFencingDigest(), lease.leaseToken())) {
                    throw new IllegalStateException("channel authority belongs to another active Owner");
                }
                final com.nereusstream.delay.runtime.TargetChannelControlStore.Prepared first;
                try {
                    first = channelControls.prepareFirst(
                            budget,
                            control.prepared(),
                            mutation.mutation(),
                            entry.position(),
                            control.authority(),
                            actualOwner);
                } catch (ReadIncompleteException incomplete) {
                    throw new ReadYield(incomplete);
                }
                result = channelControls.commit(first, writes(control.commit(), entry, clock));
            } else if (isTargetClose(mutation.mutation())) {
                final var control =
                        Objects.requireNonNull(authorities.closes().resolve(mutation), "Target Close control");
                final TargetCloseStore.Prepared first;
                try {
                    first = closes.prepareFirst(
                            budget, control.prepared(), mutation.mutation(), entry.position(), control.authority());
                } catch (ReadIncompleteException incomplete) {
                    throw new ReadYield(incomplete);
                }
                result = closes.commit(first, writes(control.commit(), entry, clock));
            } else if (isMembershipControl(mutation.mutation())) {
                final var control = Objects.requireNonNull(
                        authorities.membershipControls().resolve(mutation), "membership control");
                final TargetMembershipControlStore.Prepared first;
                try {
                    first = membershipControls.prepareFirst(
                            budget,
                            control.prepared(),
                            mutation.mutation(),
                            entry.position(),
                            control.physical(),
                            control.authority());
                } catch (ReadIncompleteException incomplete) {
                    throw new ReadYield(incomplete);
                }
                result = membershipControls.commit(first, writes(control.commit(), entry, clock));
            } else if (isNativePolicyControl(mutation.mutation())) {
                final var control = Objects.requireNonNull(
                        authorities.nativePolicyControls().resolve(mutation), "Target Native policy control");
                final TargetNativePolicyControlStore.Prepared first;
                try {
                    first = nativePolicyControls.prepareFirst(
                            budget, control.prepared(), mutation.mutation(), entry.position(), control.authority());
                } catch (ReadIncompleteException incomplete) {
                    throw new ReadYield(incomplete);
                }
                result = nativePolicyControls.commit(first, writes(control.commit(), entry, clock));
            } else {
                final var control = Objects.requireNonNull(authorities.grants().resolve(mutation), "grant control");
                final TargetQuotaGrantStore.Prepared first;
                try {
                    first = grants.prepareFirst(
                            budget, control.prepared(), mutation.mutation(), entry.position(), control.authority());
                } catch (ReadIncompleteException incomplete) {
                    throw new ReadYield(incomplete);
                }
                result = grants.commit(first, writes(control.commit(), entry, clock));
            }
            // Broker ACK carries this physical record's anchor, while the Store retains the first logical result.
            return completeSourceAction(SourceReplayOutcome.systemMutation(
                    entry.position(),
                    new SystemMutationResult(
                            result.mutationId(),
                            result.mutationHash(),
                            result.mutationType(),
                            result.retryUntilEpochMs(),
                            result.authorIdentity(),
                            result.applyStatus(),
                            result.stableCode(),
                            entry.position().canonicalBytes())));
        } catch (ReadYield incomplete) {
            if (envelopeRetryBudget != null) {
                fence();
                throw new IllegalStateException(
                        "complete Source activation replan exceeded its original cumulative service budget",
                        incomplete);
            }
            throw incomplete;
        } catch (TargetStoreBackend.SourceOperationEnvelopeRequired requested) {
            requested.requireBackend(backend);
            if (envelopeRetryBudget != null) {
                fence();
                throw new TargetSourceAuthorityPreparation.InputUnavailable(
                        "actual Source protocol enlargement is not serviceable in one reserved replan");
            }
            envelopeRetryBudget = budget;
            operationEnvelopeRequest = requested;
            throw new TargetSourceAuthorityPreparation.Required();
        } catch (com.nereusstream.delay.runtime.TargetMigrationArchivePreparation.TailPreparationRequired requested) {
            archiveTailRequest = requested;
            throw requested;
        } catch (com.nereusstream.delay.runtime.TargetRetirementPreparation.ViewChanged changed) {
            Objects.requireNonNull(authorityPreparation).invalidateRetirement(entry, changed);
            throw changed;
        } catch (com.nereusstream.delay.runtime.TargetSloWriterOrigin.PreparationRequired requested) {
            writerPreparationRequest = requested;
            throw new TargetSourceAuthorityPreparation.Required();
        } catch (com.nereusstream.delay.runtime.TargetMigrationImporter.ViewChanged changed) {
            final var migration = Objects.requireNonNull(migrationCompatibility);
            migration.rebuild(this, entry);
            throw new TargetSourceAuthorityPreparation.Required();
        } catch (TargetSourceAuthorityPreparation.Required
                | com.nereusstream.delay.runtime.TargetQuotaCapacitySnapshot.ViewChanged refresh) {
            authorityRefresh = true;
            authorityRefreshFamily =
                    refresh instanceof TargetSourceAuthorityPreparation.Required required ? required.family() : null;
            throw refresh;
        } catch (com.nereusstream.delay.runtime.TargetScopeNativeSettlement.Unavailable unavailable) {
            authorityRefresh = true;
            authorityRefreshFamily = contentFamily(entry);
            throw new TargetSourceAuthorityPreparation.Required(authorityRefreshFamily, unavailable);
        } catch (TargetSourceAuthorityPreparation.InputUnavailable unavailable) {
            if (entry instanceof SourceReplayMutation scoped && needsScopeFees(scoped.mutation())) {
                authorityRefresh = true;
                authorityRefreshFamily = contentFamily(entry);
                throw new TargetSourceAuthorityPreparation.Required(authorityRefreshFamily, unavailable);
            }
            fence();
            throw unavailable;
        } catch (RuntimeException | Error failure) {
            fence();
            throw failure;
        } finally {
            sourceActionBudget.remove();
        }
    }

    private SourceReplayOutcome applyCommand(
            final SourceReplayRecord entry, final LongSupplier clock, final BoundedReadBudget budget) {
        final var permit = migrationCompatibility == null ? null : migrationCompatibility.nativeCommand(this, entry);
        final TargetCommandReplayStore.Prepared prepared;
        try {
            prepared = (permit == null
                            ? commandReplay.prepareReplayOrExpired(
                                    budget,
                                    entry.command(),
                                    entry.position(),
                                    () -> qualifiedSloSamples(Objects.requireNonNull(
                                                    authorities.commands().resolve(entry),
                                                    "expired Source sample authority")
                                            .samples()))
                            : commandReplay.prepareMigrationReplayOrExpired(
                                    budget,
                                    entry.command(),
                                    entry.position(),
                                    () -> qualifiedSloSamples(Objects.requireNonNull(
                                                    authorities.commands().resolve(entry),
                                                    "old Source sample authority")
                                            .samples()),
                                    permit))
                    .orElse(null);
        } catch (ReadIncompleteException incomplete) {
            throw new ReadYield(incomplete);
        }
        final CommandResult result;
        if (prepared != null) {
            result = commandReplay.commit(
                    prepared, writes(authorities.duplicateWrites(), entry, clock), reads(entry, clock));
        } else {
            if (sloFirstRequiresQualification(entry, budget)) {
                requireIncomingSloScopeQualified();
            }
            // Resolve external snapshots outside the zero-write backend retry classifier.
            final var control = Objects.requireNonNull(authorities.commands().resolve(entry), "command control");
            final TargetCommandStore.Prepared first;
            try {
                if (permit != null) {
                    first = commands.prepareMigrationFirst(
                            budget,
                            entry.command(),
                            entry.position(),
                            control.policy(),
                            control.cancellations(),
                            control.reservationControls(),
                            control.schedules(),
                            control.payloadProofs(),
                            qualifiedSloSamples(control.samples()),
                            permit,
                            legacyEvent(entry));
                } else {
                    first = commands.prepareFirst(
                            budget,
                            entry.command(),
                            entry.position(),
                            control.policy(),
                            (reader, binding, source) -> {
                                try {
                                    return control.cancellations().closed(reader, binding, source);
                                } catch (ReadIncompleteException external) {
                                    throw new IllegalStateException(
                                            "external cancellation authority did not complete", external);
                                }
                            },
                            control.reservationControls(),
                            control.schedules(),
                            control.payloadProofs(),
                            qualifiedSloSamples(control.samples()),
                            legacyEvent(entry));
                }
            } catch (ReadIncompleteException incomplete) {
                throw new ReadYield(incomplete);
            }
            result = commands.commit(first, writes(control.commit(), entry, clock));
        }
        return SourceReplayOutcome.command(
                entry.position(),
                new CommandResult(
                        result.applyStatus(),
                        result.stableCode(),
                        result.generation(),
                        result.stateVersion(),
                        result.messageStatus(),
                        entry.position().canonicalBytes()));
    }

    private static byte[] sourceDigest(final SourceReplayEntry entry) {
        if (entry instanceof SourceReplayRecord command) {
            return command.command().canonicalFrameDigest();
        }
        return Bytes.sha256(((SourceReplayMutation) entry).mutation().canonicalEnvelope());
    }

    private TargetStoreBackend.CommitAuthority writes(
            final TargetStoreBackend.CommitAuthority external,
            final SourceReplayEntry entry,
            final LongSupplier clock) {
        return writes(external, entry, clock, false);
    }

    private TargetStoreBackend.CommitAuthority writes(
            final TargetStoreBackend.CommitAuthority external,
            final SourceReplayEntry entry,
            final LongSupplier clock,
            final boolean requiresSloQualification) {
        return writes(external, entry, clock, requiresSloQualification, null);
    }

    private TargetStoreBackend.CommitAuthority writes(
            TargetStoreBackend.CommitAuthority external,
            SourceReplayEntry entry,
            LongSupplier clock,
            boolean requiresSloQualification,
            TargetScopeFeeAuthority fees) {
        return (actual, actualScope, mutation) -> {
            final var stamp = mutation.quota().counters().mutation();
            if (stamp.isLocalMutation()
                    || !Arrays.equals(
                            stamp.source().canonicalBytes(), entry.position().canonicalBytes())
                    || !Arrays.equals(stamp.mutationDigest(), sourceDigest(entry))) {
                throw new IllegalStateException("Target source commit changed its exact source/envelope stamp");
            }
            requireOwner(clock);
            if (requiresSloQualification) {
                requireIncomingSloScopeQualified();
            }
            if (fees != null) {
                fees.requireCurrent();
            }
            final var oldEvent = legacyEvent(entry);
            if (oldEvent != null) {
                oldEvent.requireCommit(entry);
            }
            final var held = guard(external.acquire(actual, actualScope, mutation), actual, actualScope, entry, clock);
            if (!requiresSloQualification && fees == null && oldEvent == null) {
                return held;
            }
            return new TargetStoreBackend.CommitGuard() {
                public void requireCurrent() {
                    if (oldEvent != null) {
                        oldEvent.requireCommit(entry);
                    }
                    if (requiresSloQualification) {
                        requireIncomingSloScopeQualified();
                    }
                    if (fees != null) {
                        fees.requireCurrent();
                    }
                    held.requireCurrent();
                    if (fees != null) {
                        fees.requireCurrent();
                    }
                    if (requiresSloQualification) {
                        requireIncomingSloScopeQualified();
                    }
                    if (oldEvent != null) {
                        oldEvent.requireCommit(entry);
                    }
                }

                public void close() {
                    held.close();
                }
            };
        };
    }

    private TargetStoreBackend.ReadAuthority reads(final SourceReplayEntry entry, final LongSupplier clock) {
        return (actual, actualScope) -> {
            requireOwner(clock);
            return guard(authorities.reads().acquire(actual, actualScope), actual, actualScope, entry, clock);
        };
    }

    private TargetStoreBackend.CommitGuard guard(
            final TargetStoreBackend.CommitGuard external,
            final StoreMetadata actual,
            final TargetQuotaScope actualScope,
            final SourceReplayEntry entry,
            final LongSupplier clock) {
        Objects.requireNonNull(external, "external guard");
        return new TargetStoreBackend.CommitGuard() {
            @Override
            public void requireCurrent() {
                if (!scope.equals(actualScope) || !Arrays.equals(metadata.encode(), actual.encode())) {
                    throw new IllegalStateException("Target source guard belongs to another Store/scope");
                }
                validateEntry(entry);
                final SourcePosition prior =
                        Objects.requireNonNull(store.appliedShardLogPosition(), "initialized source");
                (activeSourceSuccessor == null ? authorities.successor() : activeSourceSuccessor)
                        .validate(prior, entry.position());
                external.requireCurrent();
                requireOwner(clock);
            }

            @Override
            public void close() {
                external.close();
            }
        };
    }

    @Override
    synchronized void beforeAcknowledgement(
            final SourceReplayEntry entry, final SourceReplayOutcome outcome, final LongSupplier clock) {
        beginSourceAction();
        try {
            try (var guard = reads(entry, clock).acquire(store.metadata(), scope)) {
                guard.requireCurrent();
                if (!Arrays.equals(
                        store.appliedShardLogPosition().canonicalBytes(),
                        entry.position().canonicalBytes())) {
                    throw new IllegalStateException("Target ACK no longer names the current durable source");
                }
            }
            requireSourceActionCurrent();
        } catch (RuntimeException | Error failure) {
            fence();
            throw failure;
        } finally {
            sourceActionBudget.remove();
        }
    }

    private BoundedReadBudget beginSourceAction() {
        if (sourceActionBudget.get() != null) {
            fence();
            throw new IllegalStateException("Target Source action cannot recursively replace its original deadline");
        }
        try {
            final var budget = envelopeRetryBudget == null
                    ? new BoundedReadBudget(limits.records(), limits.bytes(), limits.elapsedNanos(), monotonicClock)
                    : envelopeRetryBudget;
            sourceActionBudget.set(budget);
            return budget;
        } catch (RuntimeException | Error failure) {
            fence();
            throw failure;
        }
    }

    private void requireSourceActionCurrent() {
        final var budget = sourceActionBudget.get();
        if (budget != null && !budget.beforeTimedWork()) {
            throw new IllegalStateException("Target Source action exceeded its cumulative operation deadline");
        }
    }

    private SourceReplayOutcome completeSourceAction(final SourceReplayOutcome outcome) {
        requireSourceActionCurrent();
        envelopeRetryBudget = null;
        return outcome;
    }

    private void requireOwner(final LongSupplier clock) {
        if (recoveryOnly) {
            recoveryProtection.run();
        }
        final OwnerLease initialLease = lease;
        if (fenced || store.runtimeMetadata().lastOpenedOwnerEpoch() != initialLease.ownerEpoch()) {
            throw new IllegalStateException("Target source Owner/Store is fenced");
        }
        final LongSupplier ownerClock = Objects.requireNonNull(clock, "ownerClock");
        final long started = monotonicClock.getAsLong();
        for (int attempt = 0; attempt < 4; attempt++) {
            requireOwnerReadDeadline(started);
            final OwnerLease observedLease = lease;
            final OwnerLease current =
                    authorities.leases().current(scope.shard()).orElse(null);
            requireOwnerReadDeadline(started);
            synchronized (ownerStateLock) {
                final OwnerLease activeLease = lease;
                if (fenced || !activeLease.sameIdentity(initialLease)) {
                    throw new IllegalStateException("Target source Owner/Store is fenced");
                }
                if (current == null
                        || !activeLease.sameIdentity(current)
                        || current.state()
                                != (recoveryOnly
                                        ? ShardLifecycleState.CATCHING_UP
                                        : ShardLifecycleState.ACTIVE_FOR_COMMANDS)) {
                    throw new IllegalStateException("Target source authoritative lease/time changed");
                }
                if (current.expiresAtEpochMs() < activeLease.expiresAtEpochMs()) {
                    if (activeLease != observedLease) {
                        continue;
                    }
                    throw new IllegalStateException("Target source authoritative lease/time changed");
                }
                final long now = ownerClock.getAsLong();
                if (now < 0 || now < lastOwnerTime || !current.validAt(now)) {
                    throw new IllegalStateException("Target source authoritative lease/time changed");
                }
                lastOwnerTime = now;
                if (current.expiresAtEpochMs() > activeLease.expiresAtEpochMs()) {
                    lease = current;
                }
                return;
            }
        }
        throw new IllegalStateException("Target Source Owner renewal raced beyond its finite reread budget");
    }

    private void requireOwnerReadDeadline(long started) {
        if (sourceActionBudget.get() != null) {
            requireSourceActionCurrent();
            return;
        }
        final long elapsed = monotonicClock.getAsLong() - started;
        if (elapsed < 0 || elapsed >= limits.elapsedNanos()) {
            throw new IllegalStateException(
                    "Target Source authoritative Owner check exceeded its finite operation deadline");
        }
    }

    synchronized void requireRecoveryOwner(final LongSupplier clock) {
        if (!recoveryOnly) {
            throw new IllegalStateException("Target runtime is not a recovery target");
        }
        requireOwner(clock);
    }

    private void validateEntry(final SourceReplayEntry entry) {
        Objects.requireNonNull(entry, "entry");
        assignment.activationBarrier().validatePosition(entry.position());
        if (entry.position() instanceof PulsarSourcePosition) {
            if (!(assignment.activationBarrier() instanceof PulsarActivationBarrier barrier)
                    || entry.sourceConnectionGeneration() == null
                    || entry.guardAttestationDigest() == null) {
                throw new IllegalArgumentException("Target source lacks a Pulsar connection proof");
            }
            if (recoveryReader == null) {
                barrier.validateSourceConnection(entry.sourceConnectionGeneration(), entry.guardAttestationDigest());
            } else {
                recoveryReader.requireReaderEntry(entry, assignment, recoveryReaderCut);
            }
        } else if (entry.sourceConnectionGeneration() != null || entry.guardAttestationDigest() != null) {
            throw new IllegalArgumentException("Kafka source cannot carry Pulsar connection proof");
        }
        final var migration = migrationCompatibility;
        if (migration != null) {
            final var route = migration.route(this, entry);
            if (route == TargetMigrationCompatibilityRuntime.Route.LEGACY
                    || route == TargetMigrationCompatibilityRuntime.Route.LEGACY_FIRST) {
                return;
            }
        }
        if (entry instanceof SourceReplayRecord) {
            return;
        }
        if (entry instanceof SourceReplayMutation fence && fence.mutation().type() == SystemMutationType.TIME_FENCE) {
            return;
        }
        if (entry instanceof SourceReplayMutation expiry
                && expiry.mutation().type() == SystemMutationType.EXPIRE_GENERATION) {
            TargetExpireGenerationBody.decode(expiry.mutation().canonicalBody());
            return;
        }
        if (entry instanceof SourceReplayMutation admission
                && admission.mutation().type() == SystemMutationType.TARGET_PUBLISH_ADMISSION) {
            TargetPublishAdmissionBody.decode(admission.mutation().canonicalBody());
            return;
        }
        if (entry instanceof SourceReplayMutation outcome
                && (outcome.mutation().type() == SystemMutationType.PUBLISH_OUTCOME
                        || outcome.mutation().type() == SystemMutationType.EVIDENCE_RESOLUTION)) {
            if (outcome.mutation().type() == SystemMutationType.EVIDENCE_RESOLUTION) {
                PublishOutcomeBody.decodeEvidenceResolution(outcome.mutation().canonicalBody());
            } else {
                PublishOutcomeBody.decode(outcome.mutation().canonicalBody());
            }
            return;
        }
        if (entry instanceof SourceReplayMutation retirement
                && retirement.mutation().type() == SystemMutationType.RESOURCE_RETIRE_INTENT) {
            com.nereusstream.delay.protocol.TargetEvidenceRetireIntentBody.decode(
                    retirement.mutation().canonicalBody());
            return;
        }
        if (entry instanceof SourceReplayMutation confirmation
                && confirmation.mutation().type() == SystemMutationType.RESOURCE_DELETE_CONFIRMED) {
            com.nereusstream.delay.protocol.TargetEvidenceDeleteConfirmedBody.decode(
                    confirmation.mutation().canonicalBody());
            return;
        }
        if (entry instanceof SourceReplayMutation reclaim
                && reclaim.mutation().type() == SystemMutationType.TARGET_RESOURCE_RECLAIM) {
            com.nereusstream.delay.protocol.TargetResourceReclaimBody.decode(
                    reclaim.mutation().canonicalBody());
            return;
        }
        if (entry instanceof SourceReplayMutation event
                && event.mutation().type() == SystemMutationType.TARGET_SLO_OBSERVATION) {
            com.nereusstream.delay.protocol.TargetSloObservationEventBody.decode(
                    event.mutation().canonicalBody());
            return;
        }
        if (!(entry instanceof SourceReplayMutation mutation)
                || mutation.mutation().type() != SystemMutationType.APPLY_SHARD_CONTROL) {
            throw new IllegalArgumentException(
                    "Target source business branch is not wired yet; source must remain pending");
        }
        if (com.nereusstream.delay.protocol.TargetPayloadSummaryInitializationBody.isControl(mutation.mutation())) {
            com.nereusstream.delay.protocol.TargetPayloadSummaryInitializationBody.decode(
                    mutation.mutation().canonicalBody());
        } else if (com.nereusstream.delay.protocol.TargetMigrationControlBody.isControl(mutation.mutation())) {
            com.nereusstream.delay.protocol.TargetMigrationControlBody.decode(
                    mutation.mutation().canonicalBody());
        } else if (isProtocolActivation(mutation.mutation())) {
            com.nereusstream.delay.protocol.TargetProtocolActivationBody.decode(
                    mutation.mutation().canonicalBody());
        } else if (com.nereusstream.delay.protocol.TargetParentControlCreditBody.isControl(mutation.mutation())) {
            com.nereusstream.delay.protocol.TargetParentControlCreditBody.decode(
                    mutation.mutation().canonicalBody());
        } else if (com.nereusstream.delay.protocol.TargetScopeControlObligationBody.isControl(mutation.mutation())) {
            com.nereusstream.delay.protocol.TargetScopeControlObligationBody.decode(
                    mutation.mutation().canonicalBody());
        } else if (isSloWriterControl(mutation.mutation())) {
            com.nereusstream.delay.protocol.TargetSloWriterControlBody.decode(
                    mutation.mutation().canonicalBody());
        } else if (isSloObservationControl(mutation.mutation())) {
            com.nereusstream.delay.protocol.TargetSloObservationControlBody.decode(
                    mutation.mutation().canonicalBody());
        } else if (isChannelControl(mutation.mutation())) {
            TargetChannelControlBody.decode(mutation.mutation().canonicalBody());
        } else if (isTargetClose(mutation.mutation())) {
            TargetCloseBody.decode(mutation.mutation().canonicalBody());
        } else if (isMembershipControl(mutation.mutation())) {
            TargetMembershipControlBody.decode(mutation.mutation().canonicalBody());
        } else if (isNativePolicyControl(mutation.mutation())) {
            TargetNativePolicyControlBody.decode(mutation.mutation().canonicalBody());
        } else {
            TargetQuotaGrantControlBody.decode(mutation.mutation().canonicalBody());
        }
    }

    /** Bounded structural discriminator only; the selected full decoder must still validate every field. */
    private static boolean isTargetClose(com.nereusstream.delay.protocol.SystemMutation mutation) {
        return targetControlKind(mutation) == TargetCloseRequest.CONTROL_KIND;
    }

    private static boolean isMembershipControl(com.nereusstream.delay.protocol.SystemMutation mutation) {
        final int kind = targetControlKind(mutation);
        return kind == 15 || kind == 16;
    }

    private static boolean isProtocolActivation(com.nereusstream.delay.protocol.SystemMutation mutation) {
        return mutation.type() == SystemMutationType.APPLY_SHARD_CONTROL
                && targetControlKind(mutation) == 1
                && com.nereusstream.delay.protocol.TargetProtocolActivationBody.hasTargetPayload(
                        mutation.canonicalBody());
    }

    private static boolean isNativePolicyControl(com.nereusstream.delay.protocol.SystemMutation mutation) {
        final int kind = targetControlKind(mutation);
        return kind >= 19 && kind <= 23;
    }

    private static boolean isSloObservationControl(final SystemMutation mutation) {
        if (mutation.type() != SystemMutationType.APPLY_SHARD_CONTROL) {
            return false;
        }
        final int kind = targetControlKind(mutation);
        return kind == com.nereusstream.delay.protocol.TargetSloObservationControlRequest.ENABLE_CONTROL_KIND
                || kind == com.nereusstream.delay.protocol.TargetSloObservationControlRequest.STOP_CONTROL_KIND;
    }

    private static boolean isSloWriterControl(SystemMutation mutation) {
        return com.nereusstream.delay.protocol.TargetSloWriterControlBody.isControl(mutation);
    }

    private static boolean isChannelControl(final SystemMutation mutation) {
        final int kind = targetControlKind(mutation);
        return kind >= com.nereusstream.delay.protocol.TargetChannelControlRequest.CREATE_CONTROL_KIND
                && kind <= com.nereusstream.delay.protocol.TargetChannelControlRequest.STOP_CONTROL_KIND;
    }

    private static int targetControlKind(com.nereusstream.delay.protocol.SystemMutation mutation) {
        final byte[] body = mutation.canonicalBody();
        if (body.length > com.nereusstream.delay.protocol.TargetMigrationControlBody.MAX_CANONICAL_BYTES
                && body.length > com.nereusstream.delay.protocol.TargetSloWriterControlBody.MAX_CANONICAL_BYTES
                && body.length
                        > Math.max(
                                com.nereusstream.delay.protocol.TargetSloObservationControlBody.MAX_CANONICAL_BYTES,
                                Math.max(
                                        com.nereusstream.delay.protocol.TargetProtocolActivationBody.MAX_BYTES,
                                        Math.max(
                                                TargetNativePolicyControlBody.MAX_CANONICAL_BYTES,
                                                Math.max(
                                                        TargetMembershipControlBody.MAX_CANONICAL_BYTES,
                                                        Math.max(
                                                                TargetCloseBody.MAX_CANONICAL_BYTES,
                                                                TargetQuotaGrantControlBody.MAX_CANONICAL_BYTES)))))) {
            throw new IllegalArgumentException("Target control body exceeds activated codec bounds");
        }
        final var reader = new CanonicalProtobuf.Reader(body);
        for (int field = 0; field < 5 && reader.hasRemaining(); field++) {
            final var value = reader.next();
            if (value.number() == 11) {
                if (value.wireType() != 0) {
                    throw new IllegalArgumentException("Target control kind has a non-varint wire type");
                }
                return Math.toIntExact(value.unsignedValue());
            }
        }
        return -1;
    }

    @Override
    public synchronized void fence() {
        fenced = true;
        stopAuthorityPreparation();
    }

    public synchronized boolean fenced() {
        return fenced;
    }

    @Override
    boolean isReadIncomplete(final Throwable failure) {
        return failure instanceof ReadYield;
    }

    com.nereusstream.delay.store.BoundedReadBudget.Exhaustion sourceReadIncompleteReason(Throwable failure) {
        return failure instanceof ReadYield yield
                ? ((ReadIncompleteException) yield.getCause()).reason()
                : failure instanceof com.nereusstream.delay.runtime.HeadReadIncompleteException head
                        ? head.reason()
                        : null;
    }

    private static final class ReadYield extends RuntimeException {
        private static final long serialVersionUID = 1L;

        private ReadYield(final ReadIncompleteException cause) {
            super("Target source preparation yielded before commit", cause);
        }
    }
}
