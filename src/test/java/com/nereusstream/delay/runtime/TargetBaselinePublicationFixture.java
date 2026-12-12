package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.budget;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.bytes;
import static com.nereusstream.delay.runtime.TargetProtocolStoreTestFixture.guard;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.adapter.DestinationPublishResult;
import com.nereusstream.delay.adapter.TargetOrdinaryPublishRequest;
import com.nereusstream.delay.ownership.TargetChannelControlMutationFactory;
import com.nereusstream.delay.ownership.TargetPublishAdmissionMutationFactory;
import com.nereusstream.delay.ownership.WorkerPublishOutcomeMutationFactory;
import com.nereusstream.delay.protocol.AdapterKind;
import com.nereusstream.delay.protocol.AdapterMetadata;
import com.nereusstream.delay.protocol.ArtifactGenerationSet;
import com.nereusstream.delay.protocol.AuthorIdentity;
import com.nereusstream.delay.protocol.BrokerResourceIdentity;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CanonicalProtobuf;
import com.nereusstream.delay.protocol.CanonicalScheduleIntent;
import com.nereusstream.delay.protocol.CanonicalTargetPartition;
import com.nereusstream.delay.protocol.CapacityDimension;
import com.nereusstream.delay.protocol.CapacityVector;
import com.nereusstream.delay.protocol.ControlAuthor;
import com.nereusstream.delay.protocol.ControlAuthorizationContext;
import com.nereusstream.delay.protocol.ControlOperationAuthorization;
import com.nereusstream.delay.protocol.ControlOperationRequest;
import com.nereusstream.delay.protocol.ControlRef;
import com.nereusstream.delay.protocol.ControlRole;
import com.nereusstream.delay.protocol.ControlRoleSet;
import com.nereusstream.delay.protocol.ControlTargetKind;
import com.nereusstream.delay.protocol.ControlTargetRef;
import com.nereusstream.delay.protocol.CredentialBinding;
import com.nereusstream.delay.protocol.CredentialBindingHead;
import com.nereusstream.delay.protocol.CredentialBindingProtection;
import com.nereusstream.delay.protocol.CredentialUseKind;
import com.nereusstream.delay.protocol.CredentialUseLease;
import com.nereusstream.delay.protocol.DeliveryCapabilitySemantic;
import com.nereusstream.delay.protocol.DestinationProfileSemantic;
import com.nereusstream.delay.protocol.DlqExportMode;
import com.nereusstream.delay.protocol.KafkaMetadata;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.NativeDeliveryPolicy;
import com.nereusstream.delay.protocol.OrderingMode;
import com.nereusstream.delay.protocol.OutcomeCapability;
import com.nereusstream.delay.protocol.OwnerIdentity;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.PreparedControlOperation;
import com.nereusstream.delay.protocol.ProfileAcceptance;
import com.nereusstream.delay.protocol.ProfileBindingControlState;
import com.nereusstream.delay.protocol.ProfileKind;
import com.nereusstream.delay.protocol.ProfileRef;
import com.nereusstream.delay.protocol.ProfileSemanticEnvelope;
import com.nereusstream.delay.protocol.ProtocolTuple;
import com.nereusstream.delay.protocol.PublishAdmissionBody;
import com.nereusstream.delay.protocol.PublishEvidence;
import com.nereusstream.delay.protocol.PublishOutcomeBody;
import com.nereusstream.delay.protocol.PulsarMetadata;
import com.nereusstream.delay.protocol.RetryJitter;
import com.nereusstream.delay.protocol.RetryPolicyRef;
import com.nereusstream.delay.protocol.RetryPolicySemantic;
import com.nereusstream.delay.protocol.ScheduleCommandBody;
import com.nereusstream.delay.protocol.ShardId;
import com.nereusstream.delay.protocol.ShardSubject;
import com.nereusstream.delay.protocol.SourcePosition;
import com.nereusstream.delay.protocol.StableCode;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.protocol.SystemMutationType;
import com.nereusstream.delay.protocol.TargetChannelControlRequest;
import com.nereusstream.delay.protocol.TargetChannelIdentity;
import com.nereusstream.delay.protocol.TargetChannelSlot;
import com.nereusstream.delay.protocol.TargetControlScope;
import com.nereusstream.delay.protocol.TargetControlSnapshotInput;
import com.nereusstream.delay.protocol.TargetDispatchCompatibility;
import com.nereusstream.delay.protocol.TargetMembershipControlBody;
import com.nereusstream.delay.protocol.TargetMembershipControlRequest;
import com.nereusstream.delay.protocol.TargetMembershipGrant;
import com.nereusstream.delay.protocol.TargetMembershipPolicy;
import com.nereusstream.delay.protocol.TargetPartitionHashInput;
import com.nereusstream.delay.protocol.TargetPartitionPolicy;
import com.nereusstream.delay.protocol.TargetPublishAdmissionBody;
import com.nereusstream.delay.protocol.TargetQueueState;
import com.nereusstream.delay.protocol.TargetQuotaAttemptBudget;
import com.nereusstream.delay.protocol.TargetQuotaGrant;
import com.nereusstream.delay.protocol.TargetQuotaGrantActivation;
import com.nereusstream.delay.protocol.TargetQuotaGrantControlRequest;
import com.nereusstream.delay.protocol.TargetQuotaUsage;
import com.nereusstream.delay.protocol.TargetScheduleBinding;
import com.nereusstream.delay.protocol.TrustedUtcIntervalEvidence;
import com.nereusstream.delay.protocol.UncertainPolicy;
import com.nereusstream.delay.store.ColumnFamily;
import com.nereusstream.delay.store.ShardStore;
import com.nereusstream.delay.store.ShardStoreConfig;
import com.nereusstream.delay.store.SharedRocksDbResources;
import com.nereusstream.delay.store.TargetCheckpointControlAuthority;
import com.nereusstream.delay.store.TargetCheckpointDependencies;
import com.nereusstream.delay.store.TargetCheckpointSemanticSnapshot;
import com.nereusstream.delay.store.TargetKeyCodec;
import com.nereusstream.delay.store.TargetStoreBackend;
import com.nereusstream.delay.store.TargetValueEnvelope;
import com.nereusstream.delay.store.WorkerRuntimeTestSupport;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.UUID;

/** Shared signed publication Store fixture; all deployment authorities remain explicit test inputs. */
final class TargetBaselinePublicationFixture implements AutoCloseable {
    record OriginalControl(
            TargetCheckpointDependencies.ControlImage input,
            PreparedControlOperation registration,
            TargetCheckpointControlAuthority.Authorization authorization) {}

    record OriginalProfileUse(
            ProfileSemanticEnvelope profile, SourcePosition source, ProfileBindingControlState visibility) {
        OriginalProfileUse {
            if (visibility.firstBindingAcceptance(profile.ref(), source)
                    != ProfileAcceptance.ACTIVE_FOR_FIRST_BINDING) {
                throw new IllegalArgumentException("fixture Profile was not visible at this original use");
            }
        }
    }

    record OriginalRetryUse(RetryPolicyRef reference, SourcePosition source) {}

    interface Source {
        KafkaSourcePosition append(SystemMutation mutation) throws Exception;

        KafkaSourcePosition append(PreparedCommand command) throws Exception;
    }

    @FunctionalInterface
    interface OwnerOpening {
        OwnerIdentity activate(
                ShardStore store,
                TargetStoreBootstrap.Initialized root,
                SystemMutation image,
                KafkaSourcePosition source)
                throws Exception;
    }

    @FunctionalInterface
    interface ChannelOpening {
        TargetChannelIdentity create(
                TargetChannelIdentity.Context context, ProfileSemanticEnvelope profile, long validUntilEpochMs)
                throws Exception;
    }

    record KafkaReceiptPreparation(
            com.nereusstream.delay.protocol.TargetKafkaReceiptBinding binding,
            CapacityVector allocated,
            java.util.function.Consumer<SystemMutation> bindPrepared,
            java.util.function.BiFunction<
                            SystemMutation,
                            KafkaSourcePosition,
                            TargetPublishAdmissionVerifier.MaterializationAuthority>
                    materialization) {}

    record OpenedShard(
            TargetStoreBackend backend, KafkaSourcePosition rootSource, OwnerIdentity owner, OriginalControl root) {}

    private static final long WINDOW_MS = 240_000;
    private static final long CLOCK_DIVERGENCE_MS = 1_000;
    private static final long ENQUEUE_AGE_MS = 30_000;
    private final SharedRocksDbResources resources;
    private final ShardStore store;
    private final TargetStoreBackend backend;
    private final TargetProtocolStoreTestFixture fixture;
    private final Source source;
    private final ArtifactGenerationSet artifacts;
    private final TargetNativePublicationTestPolicy nativePolicy;
    private final CanonicalTargetPartition physical;
    private final TargetDispatchCompatibility dispatch;
    private final TargetControlScope controls;
    private final ProfileSemanticEnvelope destination;
    private final ProfileSemanticEnvelope capability;
    private final OwnerIdentity owner;
    private final TargetChannelIdentity channel;
    private final Queue queue;
    private final int maximumDomains;
    private final KafkaSourcePosition rootSource;
    private final List<OriginalControl> originalControls = new ArrayList<>();
    private final List<OriginalProfileUse> originalProfileUses = new ArrayList<>();
    private final RetryPolicySemantic retryPolicy = new RetryPolicySemantic(
            Bytes.utf8("baseline-publication-retry"),
            1,
            10,
            100,
            3,
            60_000,
            UncertainPolicy.HOLD_FOR_EVIDENCE,
            0,
            DlqExportMode.NOT_CONFIGURED,
            0,
            0,
            0,
            0,
            false,
            bytes(32, 0xa3));
    private PreparedCommand currentSchedule;
    private KafkaSourcePosition currentScheduleSource;
    private SystemMutation admission;
    private KafkaSourcePosition admissionSource;
    private SystemMutation outcome;
    private KafkaSourcePosition outcomeSource;
    private DestinationPublishResult authenticatedResult;
    private WorkerPublishOutcomeMutationFactory.OutcomeContext authenticatedContext;
    private TargetCheckpointDependencies.AdmissionImage admissionInput;
    private TargetPublishAdmissionVerifier.Authorization admissionAuthorization;
    private TargetQuotaAttemptBudget admittedBudget;
    private TargetCheckpointDependencies.OutcomeImage outcomeInput;
    private TargetPublishOutcomeVerifier.Authorization outcomeAuthorization;

    static TargetBaselinePublicationFixture open(
            Path root, CanonicalTargetPartition physical, ArtifactGenerationSet artifacts, Source source)
            throws Exception {
        return open(root, physical, artifacts, source, null, null, null, null);
    }

    static TargetBaselinePublicationFixture openManagedPulsar(
            Path root,
            CanonicalTargetPartition physical,
            ArtifactGenerationSet artifacts,
            Source source,
            DeliveryCapabilitySemantic managedCapability)
            throws Exception {
        java.util.Objects.requireNonNull(managedCapability, "original managed Pulsar capability");
        if (physical.resource().kind() != BrokerResourceIdentity.Kind.PULSAR
                || managedCapability.adapterKind() != AdapterKind.PULSAR
                || managedCapability.outcomeCapability() != OutcomeCapability.PULSAR_BROKER_DEDUP) {
            throw new IllegalArgumentException("managed Pulsar fixture requires its bound Target/Journal capability");
        }
        return open(root, physical, artifacts, source, managedCapability, null, null, null);
    }

    static TargetBaselinePublicationFixture openNative(
            Path root,
            CanonicalTargetPartition physical,
            ArtifactGenerationSet artifacts,
            Source source,
            DeliveryCapabilitySemantic managedCapability,
            TargetNativePublicationTestPolicy nativePolicy)
            throws Exception {
        return open(root, physical, artifacts, source, managedCapability, nativePolicy, null, null);
    }

    static TargetBaselinePublicationFixture openNative(
            Path root,
            CanonicalTargetPartition physical,
            ArtifactGenerationSet artifacts,
            Source source,
            DeliveryCapabilitySemantic managedCapability,
            TargetNativePublicationTestPolicy nativePolicy,
            OwnerOpening owner)
            throws Exception {
        return open(root, physical, artifacts, source, managedCapability, nativePolicy, owner, null);
    }

    static TargetBaselinePublicationFixture open(
            Path root,
            CanonicalTargetPartition physical,
            ArtifactGenerationSet artifacts,
            Source source,
            DeliveryCapabilitySemantic managedCapability,
            TargetNativePublicationTestPolicy nativePolicy,
            OwnerOpening owner,
            ChannelOpening channelOpening)
            throws Exception {
        return open(
                root,
                freshFixture(),
                physical,
                artifacts,
                source,
                managedCapability,
                nativePolicy,
                owner,
                channelOpening);
    }

    static TargetProtocolStoreTestFixture freshFixture() throws Exception {
        final long deadline = Math.addExact(System.currentTimeMillis(), WINDOW_MS);
        return new TargetProtocolStoreTestFixture(deadline, deadline);
    }

    static TargetBaselinePublicationFixture open(
            Path root,
            TargetProtocolStoreTestFixture fixture,
            CanonicalTargetPartition physical,
            ArtifactGenerationSet artifacts,
            Source source,
            DeliveryCapabilitySemantic managedCapability,
            TargetNativePublicationTestPolicy nativePolicy,
            OwnerOpening owner,
            ChannelOpening channelOpening)
            throws Exception {
        return open(
                root,
                fixture,
                physical,
                artifacts,
                source,
                managedCapability,
                nativePolicy,
                owner,
                channelOpening,
                null);
    }

    static TargetBaselinePublicationFixture open(
            Path root,
            TargetProtocolStoreTestFixture fixture,
            CanonicalTargetPartition physical,
            ArtifactGenerationSet artifacts,
            Source source,
            DeliveryCapabilitySemantic managedCapability,
            TargetNativePublicationTestPolicy nativePolicy,
            OwnerOpening owner,
            ChannelOpening channelOpening,
            String firstOrderingKey)
            throws Exception {
        final var config = ShardStoreConfig.defaults(root);
        final var resources = WorkerRuntimeTestSupport.openWithSyntheticObservation(config);
        ShardStore store = null;
        try {
            store = ShardStore.createTarget(config, fixture.scope.shard(), resources);
            final var opened = openShard(store, fixture, source, owner);
            return new TargetBaselinePublicationFixture(
                    resources,
                    store,
                    fixture,
                    opened,
                    physical,
                    artifacts,
                    source,
                    managedCapability,
                    nativePolicy,
                    channelOpening,
                    defaultQueueSeed(fixture, firstOrderingKey),
                    "member",
                    0x91);
        } catch (Exception | Error failure) {
            try {
                if (store != null) {
                    store.close();
                }
            } catch (Exception cleanup) {
                failure.addSuppressed(cleanup);
            }
            try {
                resources.close();
            } catch (Exception cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    static OpenedShard openShard(
            ShardStore store, TargetProtocolStoreTestFixture fixture, Source source, OwnerOpening ownerOpening)
            throws Exception {
        final var rootAuthorization =
                controlAuthorization(fixture.rootOperation.control(), fixture.actor, fixture.rootScopeProof);
        final var rootSource = source.append(fixture.rootOperation.mutation());
        final var root = new OriginalControl(
                new TargetCheckpointDependencies.ControlImage(rootSource, fixture.rootOperation.mutation()),
                fixture.rootOperation.control(),
                rootAuthorization);
        final var initialized = fixture.bootstrap(
                store, new TargetStoreBackend.WriteLimits(128, 4 << 20), rootSource, rootAuthorization.scope());
        final var owner = ownerOpening == null
                ? new OwnerIdentity(bytes(16, 0xd1), bytes(16, 0xd2), 1, bytes(32, 0xd3))
                : ownerOpening.activate(store, initialized, fixture.rootOperation.mutation(), rootSource);
        return new OpenedShard(initialized.backend(), rootSource, owner, root);
    }

    static TargetBaselinePublicationFixture onShard(
            ShardStore store,
            TargetProtocolStoreTestFixture fixture,
            OpenedShard shard,
            CanonicalTargetPartition physical,
            ArtifactGenerationSet artifacts,
            Source source,
            DeliveryCapabilitySemantic managedCapability,
            QueueSeed seed,
            String member,
            int channelOperation)
            throws Exception {
        return new TargetBaselinePublicationFixture(
                null,
                store,
                fixture,
                shard,
                physical,
                artifacts,
                source,
                managedCapability,
                null,
                null,
                seed,
                member,
                channelOperation);
    }

    private TargetBaselinePublicationFixture(
            SharedRocksDbResources resources,
            ShardStore store,
            TargetProtocolStoreTestFixture fixture,
            OpenedShard opened,
            CanonicalTargetPartition physical,
            ArtifactGenerationSet artifacts,
            Source source,
            DeliveryCapabilitySemantic managedCapability,
            TargetNativePublicationTestPolicy nativePolicy,
            ChannelOpening channelOpening,
            QueueSeed seed,
            String member,
            int channelOperation)
            throws Exception {
        this.resources = resources;
        this.store = store;
        this.fixture = fixture;
        this.physical = physical;
        this.artifacts = artifacts;
        this.source = source;
        this.nativePolicy = nativePolicy;
        maximumDomains = seed.maximumDomains();
        final var profiles = queueProfiles(
                physical,
                fixture.scope.shard(),
                managedCapability,
                member,
                nativePolicy == null ? 0 : TargetNativePublicationTestPolicy.LEAD_CAP);
        dispatch = profiles.dispatch();
        controls = seed.previous() == null
                ? profiles.controls()
                : new TargetControlScope(
                        physical.id(),
                        fixture.scope.shard(),
                        List.of(),
                        List.of(Bytes.sha256(Bytes.utf8("independent-permit-group"), physical.canonicalBytes())));
        destination = profiles.destination();
        capability = profiles.capability();
        final var actor = new ControlAuthorizationContext(
                fixture.actor.actorIdHash(),
                ControlRoleSet.of(ControlRole.TENANT_POLICY_ADMINISTRATOR, ControlRole.PLATFORM_OPERATOR),
                fixture.actor.tenantResourceScopeHash());
        rootSource = opened.rootSource();
        originalControls.add(opened.root());
        backend = opened.backend();
        owner = opened.owner();
        queue = createQueue(
                fixture,
                backend,
                store,
                actor,
                physical,
                dispatch,
                controls,
                destination,
                capability,
                source,
                rootSource,
                System.currentTimeMillis(),
                WINDOW_MS,
                nativePolicy != null ? TargetNativePublicationTestPolicy.LEAD : seed.previous() == null ? 1_000 : 1_200,
                WINDOW_MS,
                retryPolicy.ref(),
                seed,
                nativePolicy);
        originalControls.add(queue.targetControl());
        originalControls.add(queue.membershipControl());
        currentSchedule = queue.command();
        currentScheduleSource = queue.source();
        if (nativePolicy != null) {
            originalControls.addAll(nativePolicy.originalControls());
        }
        originalProfileUses.addAll(queue.profileUses());
        final var templateChannel = channel(
                fixture,
                destination,
                dispatch,
                controls,
                queue.allocation(),
                1,
                message().locator().domain());
        final var oldLease = templateChannel.credentialLease();
        channel = channelOpening == null
                ? new TargetChannelIdentity(
                        templateChannel.context(),
                        new CredentialUseLease(
                                destination.ref(),
                                CredentialUseKind.DESTINATION_CHANNEL,
                                templateChannel.context().credentialHolderScope(),
                                oldLease.secretGeneration(),
                                oldLease.credentialBindingDigest(),
                                oldLease.resolvedCredentialFingerprintDigest(),
                                clock(System.currentTimeMillis()),
                                fixture.sourceRetryUntil,
                                oldLease.protectionRevision()))
                : channelOpening.create(templateChannel.context(), destination, fixture.sourceRetryUntil);
        final var createRequest = TargetChannelControlRequest.create(channel, owner);
        final var createScope = controlScope(createRequest.operationRequest(), fixture.scope.shard());
        final var created = new TargetChannelControlMutationFactory(1, fixture.keys.getPrivate(), 1, 1 << 20)
                .prepare(
                        bytes(32, channelOperation),
                        createRequest,
                        actor,
                        createScope,
                        fixture.registrationRetryUntil,
                        fixture.sourceRetryUntil);
        fixture.registrations.register(created.control());
        final var channelAuthorization = controlAuthorization(created.control(), actor, createScope);
        final var at = source.append(created.mutation());
        originalProfileUses.add(new OriginalProfileUse(destination, at, queue.profiles()));
        originalProfileUses.add(new OriginalProfileUse(capability, at, queue.profiles()));
        originalControls.add(new OriginalControl(
                new TargetCheckpointDependencies.ControlImage(at, created.mutation()),
                created.control(),
                channelAuthorization));
        final var channelInputs =
                channelAuthority(fixture, actor, owner, physical, dispatch, controls, destination, rootSource, channel);
        final var channelAuthority = new TargetChannelControlVerifier.Authority(
                channelInputs.registrations(),
                channelInputs.keys(),
                actor,
                channelAuthorization.scope(),
                channelInputs.materialization(),
                channelInputs.activatedChannelSlots(),
                owner);
        apply(
                new TargetChannelControlStore(backend, fixture.scope, fixture.lineage, 16, maximumDomains),
                store,
                created,
                at,
                channelAuthority,
                owner,
                StableCode.OK,
                store.shardMutationSequence() + 1);
        requireNewWork(backend, channel, fixture);
    }

    void requireNativeOwnership(TargetPublishAdmissionStore.Applied applied, TrustedUtcIntervalEvidence at) {
        admissions().requireNativeOwnership(budget(), applied, at, (a, b) -> guard());
    }

    void requireNativeCurrent(TargetPublishAdmissionStore.Applied applied) {
        applied.requireSame(currentApplied());
        applied.body().nativePublication().channel().requireExactFrozenIdentity(channel);
        requireNewWork(backend, channel, fixture);
    }

    ShardStore store() {
        return store;
    }

    SharedRocksDbResources resources() {
        return resources;
    }

    TargetStoreBackend backend() {
        return backend;
    }

    TargetProtocolStoreTestFixture fixture() {
        return fixture;
    }

    TargetChannelIdentity channel() {
        return channel;
    }

    OwnerIdentity owner() {
        return owner;
    }

    ArtifactGenerationSet artifacts() {
        return artifacts;
    }

    TargetMessageRecord message() {
        return message(store, currentSchedule);
    }

    long deliverAtEpochMs() {
        return message().deliverAtEpochMs();
    }

    SystemMutation admission() {
        return admission;
    }

    KafkaSourcePosition admissionSource() {
        return admissionSource;
    }

    SystemMutation outcome() {
        return outcome;
    }

    KafkaSourcePosition outcomeSource() {
        return outcomeSource;
    }

    List<OriginalControl> controls() {
        return List.copyOf(originalControls);
    }

    List<TargetCheckpointDependencies.ControlImage> controlInputs() {
        return originalControls.stream().map(OriginalControl::input).toList();
    }

    List<TargetCheckpointDependencies.AdmissionImage> admissionInputs() {
        return List.of(java.util.Objects.requireNonNull(admissionInput, "original Admission input"));
    }

    List<TargetCheckpointDependencies.OutcomeImage> outcomeInputs() {
        return List.of(java.util.Objects.requireNonNull(outcomeInput, "original Outcome input"));
    }

    ProfileBindingControlState profileBindings() {
        return queue.profiles();
    }

    List<OriginalProfileUse> profileUses() {
        return List.copyOf(originalProfileUses);
    }

    Queue queue() {
        return queue;
    }

    PreparedCommand schedule() {
        return currentSchedule;
    }

    KafkaSourcePosition scheduleSource() {
        return currentScheduleSource;
    }

    void scheduleNextKafkaReceiptMessage() throws Exception {
        assertPublished();
        assertEquals(
                6, TargetPublishAdmissionBody.decode(admission.canonicalBody()).bodyVersion());
        final var intent =
                ScheduleCommandBody.decode(currentSchedule.canonicalBody()).intent();
        final long now = System.currentTimeMillis();
        final var next = CanonicalScheduleIntent.create(
                intent.profile(),
                intent.retryPolicy(),
                now + 1_000,
                now + WINDOW_MS,
                intent.deliveryMode(),
                intent.orderingMode(),
                intent.orderingKey(),
                bytes(4, 0x32),
                null,
                intent.adapterMetadata(),
                intent.businessKey(),
                intent.eventTimeEpochMs(),
                intent.nativeDeliveryPolicy());
        final var command = PreparedCommand.schedule(
                fixture.scope.shard(),
                new UUID((now << 16) | 0x7003L, 0x8000000000000003L),
                new UUID((now << 16) | 0x7004L, 0x8000000000000004L),
                next,
                now + WINDOW_MS);
        final var at = source.append(command);
        commitSchedule(fixture, backend, command, at, queue.commandPolicy(), queue.schedules(), maximumDomains);
        assertEquals(at, store.appliedShardLogPosition());
        assertEquals(GenerationAggregateState.SCHEDULED, message(store, command).aggregateState());
        originalProfileUses.add(new OriginalProfileUse(destination, at, queue.profiles()));
        originalProfileUses.add(new OriginalProfileUse(capability, at, queue.profiles()));
        currentSchedule = command;
        currentScheduleSource = at;
        admission = null;
        admissionSource = null;
        outcome = null;
        outcomeSource = null;
        authenticatedResult = null;
        authenticatedContext = null;
        admissionInput = null;
        admissionAuthorization = null;
        admittedBudget = null;
        outcomeInput = null;
        outcomeAuthorization = null;
    }

    KafkaSourcePosition membershipSource() {
        return queue.membershipSource();
    }

    ProfileSemanticEnvelope destination() {
        return destination;
    }

    ProfileSemanticEnvelope capability() {
        return capability;
    }

    RetryPolicySemantic retryPolicy() {
        return retryPolicy;
    }

    TargetControlSnapshotInput initialSnapshot() {
        return fixture.appliedInitialSnapshot();
    }

    TargetPublishAdmissionVerifier.Authorization admissionAuthorization() {
        return java.util.Objects.requireNonNull(admissionAuthorization, "original Admission authority");
    }

    TargetPublishOutcomeVerifier.Authorization outcomeAuthorization() {
        return java.util.Objects.requireNonNull(outcomeAuthorization, "original Outcome authority");
    }

    TargetCheckpointControlAuthority.SourceAuthority originalControlAuthority(Runnable protection) {
        final var originals = controls();
        return (registered, input) -> {
            protection.run();
            final var original = originals.stream()
                    .filter(value -> Arrays.equals(value.input().canonicalBytes(), input.canonicalBytes()))
                    .findFirst()
                    .orElseThrow(() -> new IllegalStateException("Control has no original fixture Source authority"));
            assertArrayEquals(original.registration().canonicalBytes(), registered.canonicalBytes());
            ControlOperationAuthorization.authorize(
                    registered,
                    original.authorization().actor(),
                    original.authorization().scope());
            protection.run();
            return original.authorization();
        };
    }

    TargetQuotaGrantControlVerifier.KeyAuthority originalControlKeys(Runnable protection) {
        final var originals = controls();
        return (version, at) -> {
            protection.run();
            if (originals.stream()
                    .noneMatch(value -> value.input().source().equals(at)
                            && value.input().image().signingKeyVersion() == version)) {
                throw new IllegalStateException("Control key is not captured at this original Source");
            }
            protection.run();
            return fixture.keys.getPublic();
        };
    }

    TargetPublishAdmissionVerifier.Authority originalAdmissionAuthority(Runnable protection) {
        final var input = java.util.Objects.requireNonNull(admissionInput, "original Admission input");
        final var authorization =
                java.util.Objects.requireNonNull(admissionAuthorization, "original Admission authority");
        return (scope, writer, image, at) -> {
            protection.run();
            requireWriter(scope, writer, image, input.image(), at, (KafkaSourcePosition) input.source());
            protection.run();
            return authorization;
        };
    }

    TargetPublishOutcomeVerifier.Authority originalOutcomeAuthority(Runnable protection) {
        final var input = java.util.Objects.requireNonNull(outcomeInput, "original Outcome input");
        final var authorization = java.util.Objects.requireNonNull(outcomeAuthorization, "original Outcome authority");
        return (scope, writer, image, at) -> {
            protection.run();
            requireWriter(scope, writer, image, input.image(), at, (KafkaSourcePosition) input.source());
            protection.run();
            return authorization;
        };
    }

    TargetStoreBootstrap.InitialControlAuthority initialControlAuthority(Runnable protection) {
        final var original = fixture.appliedInitialAuthority();
        return (input, control, mutation, at) -> {
            protection.run();
            final var key = original.authenticate(input, control, mutation, at);
            protection.run();
            return key;
        };
    }

    ProfileCatalog profileCatalog(Runnable protection) {
        final var original = queue.profileCatalog();
        return new ProfileCatalog() {
            @Override
            public ProfileSemanticEnvelope resolve(ProfileRef ref) {
                protection.run();
                final var value = original.resolve(ref);
                if (value == null) {
                    throw new IllegalStateException("Profile is outside the original fixture catalog");
                }
                protection.run();
                return value;
            }

            @Override
            public CredentialBinding resolveBinding(ProfileRef ref, long generation) {
                throw new AssertionError("checkpoint semantics cannot obtain private fixture credentials");
            }

            @Override
            public CredentialBindingHead resolveHead(ProfileRef ref) {
                throw new AssertionError("checkpoint semantics cannot obtain a current credential head");
            }

            @Override
            public CredentialBindingProtection resolveProtection(ProfileRef ref, long generation) {
                throw new AssertionError("checkpoint semantics cannot mint credential protection");
            }
        };
    }

    TargetCheckpointSemanticSnapshot.ProfileAuthority profileAuthority(Runnable protection) {
        final var uses = profileUses();
        return (reference, at) -> {
            protection.run();
            final var original = uses.stream()
                    .filter(use -> use.profile().ref().equals(reference)
                            && use.source().equals(at))
                    .findFirst()
                    .orElseThrow(() -> new IllegalStateException("Profile lacks original permission: "
                            + HexFormat.of().formatHex(reference.canonicalBytes()) + " at " + at));
            if (original.visibility().firstBindingAcceptance(reference, at)
                    != ProfileAcceptance.ACTIVE_FOR_FIRST_BINDING) {
                throw new IllegalStateException("Profile is not visible at its original use");
            }
            protection.run();
            return original.profile();
        };
    }

    RetryPolicyCatalog retryPolicies(Runnable protection) {
        final var use = queue.retryUse();
        return (reference, at) -> {
            protection.run();
            if (!use.reference().equals(reference) || !use.source().equals(at) || !reference.matches(retryPolicy)) {
                throw new IllegalStateException("Retry Policy lacks permission at this original Schedule Source");
            }
            protection.run();
            return retryPolicy;
        };
    }

    PayloadProofTrustSetControlCatalog trustSets(Runnable protection) {
        return reference -> {
            protection.run();
            throw new AssertionError("inline BASELINE fixture has no original Trust Set");
        };
    }

    @Override
    public void close() {
        if (resources == null) {
            return;
        }
        try {
            store.close();
        } finally {
            resources.close();
        }
    }

    TargetPublishAdmissionStore.Applied admit(long now) throws Exception {
        return admit(now, null);
    }

    TargetPublishAdmissionStore.Applied admit(long now, KafkaReceiptPreparation kafka) throws Exception {
        if (admission != null) {
            throw new IllegalStateException("fixture admits its one original message only once");
        }
        final var queueState = backend.guardedRead(
                budget(),
                reader -> TargetQueueState.decode(TargetValueEnvelope.decode(
                                reader.get(ColumnFamily.META, TargetKeyCodec.state(physical.id())),
                                TargetQueueState.VALUE_TYPE)
                        .payload()),
                (a, b) -> guard());
        final var domain = queueState.domains().get(channel.context().domain().slot());
        final var head = nativePolicy == null ? domain.ordinaryHead() : domain.nativeHead();
        assertNotNull(head);
        final var cost = new TargetHeadCostProbe(backend, fixture.scope, maximumDomains)
                .probe(budget(), head, (a, b) -> guard());
        final var priorSource = store.appliedShardLogPosition();
        final var claims =
                new TargetClaimStore(backend, fixture.scope, fixture.lineage, maximumDomains, (kind, delta) -> {
                    assertEquals(TargetQuotaDelta.LocalClaimKind.CLAIM, kind);
                    assertEquals(priorSource, delta.mutation().source());
                    if (!delta.mutation().isLocalClaim()) {
                        throw new IllegalStateException("Claim must retain the original Source frontier");
                    }
                });
        final var time = clock(now);
        final var currentPolicy = nativePolicy == null ? null : nativePolicy.currentPolicy();
        final var publication = nativePolicy == null
                ? null
                : currentPolicy.requireCurrent(nativePolicy.scope().digest());
        final var claim = nativePolicy == null
                ? claims.prepareClaim(budget(), head, owner, now, now + 30_000, cost.executionBytes(), bytes(32, 0x95))
                : claims.prepareClaim(
                        budget(),
                        head,
                        owner,
                        now,
                        now + 10_000,
                        cost.executionBytes(),
                        bytes(32, 0x95),
                        nativeDecision(cost, publication, priorSource, time).policyHeadRef());
        claims.commit(claim, (a, b, c) -> guard());
        return admitClaim(claim.claim(), time, kafka, currentPolicy, publication, priorSource);
    }

    TargetPublishAdmissionStore.Applied admitOrdinaryClaim(TargetClaimRecord claim) throws Exception {
        if (admission != null || nativePolicy != null || !owner.equals(claim.owner())) {
            throw new IllegalStateException("expected the original ordinary Claim of this Owner");
        }
        claim.requireCurrent(message());
        return admitClaim(claim, clock(System.currentTimeMillis()), null, null, null, store.appliedShardLogPosition());
    }

    private TargetPublishAdmissionStore.Applied admitClaim(
            TargetClaimRecord claim,
            TrustedUtcIntervalEvidence time,
            KafkaReceiptPreparation kafka,
            com.nereusstream.delay.semantic.TargetNativePolicyAuthority currentPolicy,
            com.nereusstream.delay.semantic.TargetNativePolicyAuthority.Publication publication,
            SourcePosition priorSource)
            throws Exception {
        assertEquals(CurrentSendWorkKind.CLAIMED, message().runtime().currentWorkKind());
        final long[] reserve = new long[CapacityDimension.COUNT];
        reserve[CapacityDimension.RESULT_BYTES.wireValue() - 1] = 64 << 10;
        final var allocated = kafka == null ? CapacityVector.empty() : kafka.allocated();
        final var admissions = admissions();
        final var body = admissions.prepareBody(
                budget(),
                claim,
                channel,
                capability.ref(),
                artifacts.setDigest(),
                fixture.sourceRetryUntil,
                new CapacityVector(reserve).add(allocated),
                allocated,
                time,
                currentPolicy,
                kafka == null ? null : kafka.binding(),
                (a, b) -> guard());
        admission = new TargetPublishAdmissionMutationFactory(1, fixture.keys.getPrivate(), 1 << 20).sign(body);
        if (kafka != null) {
            kafka.bindPrepared().accept(admission);
        }
        admissionSource = source.append(admission);
        admissionInput = new TargetCheckpointDependencies.AdmissionImage(admissionSource, admission);
        originalProfileUses.add(new OriginalProfileUse(destination, admissionSource, queue.profiles()));
        originalProfileUses.add(new OriginalProfileUse(capability, admissionSource, queue.profiles()));
        final var originalSource = admissionSource;
        final TargetPublishAdmissionVerifier.MaterializationAuthority originalMaterial = kafka != null
                ? kafka.materialization().apply(admission, originalSource)
                : nativePolicy == null
                        ? (actual, p) -> {
                            assertArrayEquals(body.canonicalBytes(), actual.canonicalBytes());
                            assertEquals(originalSource, p);
                            actual.channel().requireExactFrozenIdentity(channel);
                            assertArrayEquals(
                                    artifacts.setDigest(), actual.publication().artifactGenerationSetDigest());
                            assertEquals(physical, actual.publication().physical());
                        }
                        : nativePolicy.captureAdmission(body, originalSource, priorSource, publication);
        admissionAuthorization = new TargetPublishAdmissionVerifier.Authorization(
                fixture.keys.getPublic(),
                kafka != null
                        ? ProtocolTuple.targetKafkaReceiptPublishAdmission()
                        : nativePolicy == null
                                ? ProtocolTuple.targetMaterializedPublishAdmission()
                                : ProtocolTuple.targetNativeMaterializedPublishAdmission(),
                1,
                CLOCK_DIVERGENCE_MS,
                ENQUEUE_AGE_MS,
                (s, w, p, evidence) -> time.equals(evidence) && originalSource.equals(p),
                originalMaterial,
                currentPolicy);
        final var result = admissions.commit(
                admissions.prepareFirst(budget(), admission, admissionSource, (scope, writer, image, at) -> {
                    requireWriter(scope, writer, image, admission, at, admissionSource);
                    return admissionAuthorization;
                }),
                (a, b, c) -> guard());
        assertEquals(
                ApplyStatus.APPLIED, result.applyStatus(), result.stableCode().toString());
        assertEquals(StableCode.OK, result.stableCode());
        assertSystemResult(store, admission, admissionSource);
        admittedBudget = attemptBudget();
        assertEquals(TargetQuotaAttemptBudget.Phase.ADMITTED, admittedBudget.phase());
        return currentApplied();
    }

    private com.nereusstream.delay.scheduler.TargetNativePolicyChecks.Decision nativeDecision(
            TargetHeadCostProbe.Cost cost,
            com.nereusstream.delay.semantic.TargetNativePolicyAuthority.Publication publication,
            SourcePosition priorSource,
            TrustedUtcIntervalEvidence time) {
        final var intent = cost.nativeProjection();
        assertEquals(nativePolicy.scope(), intent.scope());
        final var selected = com.nereusstream.delay.scheduler.TargetNativePolicyChecks.resolve(
                intent.scope(),
                true,
                deliverAtEpochMs(),
                intent.work().ordinaryEligibilityAtEpochMs(),
                publication,
                nativePolicy.trust(),
                priorSource,
                time);
        assertEquals(
                com.nereusstream.delay.scheduler.TargetNativePolicyChecks.Action.NATIVE_CANDIDATE,
                selected.action(),
                selected.toString());
        return selected;
    }

    TargetPublishAdmissionStore.Applied currentApplied() {
        if (admission == null) {
            throw new IllegalStateException("fixture has no actual Admission");
        }
        return admissions().readApplied(budget(), admission, (a, b) -> guard());
    }

    void requireCurrent(TargetOrdinaryPublishRequest request) {
        if (request.artifacts() != artifacts) {
            throw new IllegalStateException("fixture lost its original Artifact object");
        }
        request.applied().requireSame(currentApplied());
        backend.guardedRead(
                budget(),
                reader -> {
                    final var slot = TargetChannelControlVerifier.readSlot(reader, channel, fixture.lineage);
                    assertNotNull(slot);
                    slot.requireNewWork(request.publication().channel());
                    return slot;
                },
                (a, b) -> guard());
    }

    WorkerPublishOutcomeMutationFactory.OutcomeContext outcomeContext(
            TargetOrdinaryPublishRequest request, DestinationPublishResult actualResult) {
        requireCurrent(request);
        final boolean unknown = actualResult.disposition() == DestinationPublishResult.Disposition.UNKNOWN;
        if (unknown) {
            assertTrue(actualResult.evidence() == null || actualResult.evidence().length == 0);
        } else {
            assertEquals(DestinationPublishResult.Disposition.PUBLISHED, actualResult.disposition());
            assertEquals(physical.resource(), actualResult.brokerResource());
            assertEquals(physical.physicalPartition(), Integer.toUnsignedLong(actualResult.brokerPartition()));
            assertArrayEquals(request.publication().publishAttemptId(), actualResult.externalDeliveryIdentity());
            PublishEvidence.decode(actualResult.evidence())
                    .requireOrdinaryTargetPublishedBinding(request.publication());
        }
        return outcomeContext(request.applied(), actualResult);
    }

    WorkerPublishOutcomeMutationFactory.OutcomeContext nativeOutcomeContext(
            TargetPublishAdmissionStore.Applied applied, DestinationPublishResult actualResult) {
        requireNativeCurrent(applied);
        assertEquals(DestinationPublishResult.Disposition.PUBLISHED, actualResult.disposition());
        assertEquals(physical.resource(), actualResult.brokerResource());
        assertEquals(physical.physicalPartition(), Integer.toUnsignedLong(actualResult.brokerPartition()));
        assertArrayEquals(applied.body().publishAttemptId(), actualResult.externalDeliveryIdentity());
        PublishEvidence.decode(actualResult.evidence())
                .requireNativeTargetPublishedBinding(applied.body().nativePublication());
        return outcomeContext(applied, actualResult);
    }

    private WorkerPublishOutcomeMutationFactory.OutcomeContext outcomeContext(
            TargetPublishAdmissionStore.Applied applied, DestinationPublishResult actualResult) {
        final boolean unknown = actualResult.disposition() == DestinationPublishResult.Disposition.UNKNOWN;
        if (authenticatedResult != null && authenticatedResult != actualResult) {
            throw new IllegalStateException("fixture Outcome replaced its independently authenticated response");
        }
        authenticatedResult = actualResult;
        if (authenticatedContext == null) {
            final var body = applied.body();
            final var observed =
                    clock(Math.max(System.currentTimeMillis(), actualResult.brokerPersistenceTimeEpochMs()));
            final long firstAt = body.decisionTime().latestEpochMs();
            final byte[] decision = CanonicalProtobuf.message(out -> {
                CanonicalProtobuf.uint32(out, 1, unknown ? 5 : 1);
                CanonicalProtobuf.bytes(out, 2, retryPolicy.ref().canonicalBytes());
                CanonicalProtobuf.uint32(out, 3, body.attemptNo());
                CanonicalProtobuf.int64(out, 4, firstAt);
                CanonicalProtobuf.int64(
                        out, 5, Math.min(message().expireAtEpochMs(), firstAt + retryPolicy.maxRetryDurationMs()));
                CanonicalProtobuf.uint32(out, 7, 1);
                CanonicalProtobuf.uint32(out, 8, actualResult.stableCode().wireValue());
                CanonicalProtobuf.uint32(out, 9, RetryJitter.MESSAGE_PUBLISH);
            });
            final byte[] transfer = unknown
                    ? new PublishAdmissionBody.ChargeVector(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)
                            .canonicalBytes()
                    : body.outcomeTransfer();
            authenticatedContext = new WorkerPublishOutcomeMutationFactory.OutcomeContext(
                    fixture.sourceRetryUntil, unknown ? 4 : 0, transfer, observed, decision);
        }
        return authenticatedContext;
    }

    SystemMutationResult applyOutcome(SystemMutation signed, DestinationPublishResult actualResult) throws Exception {
        if (actualResult != authenticatedResult || authenticatedContext == null || outcome != null) {
            throw new IllegalStateException("Outcome requires its one actual authenticated SDK result/context");
        }
        final var body = PublishOutcomeBody.decode(signed.canonicalBody());
        final boolean unknown = actualResult.disposition() == DestinationPublishResult.Disposition.UNKNOWN;
        if (unknown) {
            assertTrue(actualResult.evidence() == null || actualResult.evidence().length == 0);
            assertEquals(0, body.evidence().length);
            assertEquals(3, body.sideEffect());
            assertEquals(4, body.disposition());
            assertEquals(5, body.retryDecision().kind());
            assertFalse(body.retryDecision().hasNextRetryAt());
        } else {
            assertArrayEquals(actualResult.evidence(), body.evidence());
        }
        assertArrayEquals(authenticatedContext.transfer(), body.transfer());
        assertArrayEquals(
                authenticatedContext.retryDecision(), body.retryDecision().canonicalBytes());
        assertEquals(authenticatedContext.observedAt(), body.observedAt());
        assertArrayEquals(currentApplied().body().publishAttemptId(), body.publishAttemptId());
        outcome = signed;
        outcomeSource = source.append(signed);
        outcomeInput = new TargetCheckpointDependencies.OutcomeImage(outcomeSource, signed);
        final var originalOutcomeSource = outcomeSource;
        final var originalAdmissionSource = admissionSource;
        final var originalAdmission = admission;
        final var originalBody = TargetPublishAdmissionBody.decode(originalAdmission.canonicalBody());
        final var nativePublication = originalBody.nativePublication();
        final var nativeEvidence = nativePublication == null
                ? null
                : nativeOutcomeEvidence(
                        nativePublication, originalAdmissionSource, originalOutcomeSource, actualResult);
        final var originalObservation = authenticatedContext.observedAt();
        outcomeAuthorization = new TargetPublishOutcomeVerifier.Authorization(
                fixture.keys.getPublic(),
                ProtocolTuple.currentSystemMutation(),
                owner,
                1,
                CLOCK_DIVERGENCE_MS,
                ENQUEUE_AGE_MS,
                (s, w, p, evidence) -> originalObservation.equals(evidence) && originalOutcomeSource.equals(p),
                new TargetPublishOutcomeVerifier.RetryContext(originalAdmission, originalAdmission, retryPolicy),
                unknown
                        ? null
                        : nativeEvidence != null
                                ? TargetPublishOutcomeVerifier.EvidenceContext.nativeContext(
                                        originalAdmission, nativeEvidence, null)
                                : new TargetPublishOutcomeVerifier.EvidenceContext(
                                        originalAdmission, (publication, evidence, admissionAt, outcomeAt) -> {
                                            assertArrayEquals(
                                                    originalBody.publication().canonicalBytes(),
                                                    publication.canonicalBytes());
                                            assertArrayEquals(actualResult.evidence(), evidence.canonicalBytes());
                                            assertEquals(originalAdmissionSource, admissionAt);
                                            assertEquals(originalOutcomeSource, outcomeAt);
                                            evidence.requireOrdinaryTargetPublishedBinding(publication);
                                        }));
        final var outcomes =
                new TargetPublishOutcomeStore(backend, fixture.scope, fixture.lineage, 16, 1, maximumDomains);
        final var result = outcomes.commit(
                outcomes.prepareFirst(budget(), signed, outcomeSource, (scope, writer, image, at) -> {
                    requireWriter(scope, writer, image, signed, at, outcomeSource);
                    return outcomeAuthorization;
                }),
                (a, b, c) -> guard());
        assertEquals(ApplyStatus.APPLIED, result.applyStatus());
        assertEquals(actualResult.stableCode(), result.stableCode());
        if (unknown) {
            assertUnknown();
        } else {
            assertResolved(
                    originalBody.nativePublication() == null
                            ? GenerationAggregateState.PUBLISHED
                            : GenerationAggregateState.HANDED_OFF);
        }
        return result;
    }

    private TargetPublishOutcomeVerifier.NativeEvidenceAuthority nativeOutcomeEvidence(
            com.nereusstream.delay.protocol.TargetNativePublicationBinding publication,
            KafkaSourcePosition admissionAt,
            KafkaSourcePosition outcomeAt,
            DestinationPublishResult actualResult) {
        // Capture the original signed authority before entering the Outcome's own bounded read plan.
        final var activation = nativePolicy
                .trust()
                .requireTrusted(publication.policyScope(), publication.policySnapshot(), admissionAt);
        final var permission = nativePolicy
                .trust()
                .publisher(
                        activation.scope().digest(),
                        activation.snapshot().issuerKeyGeneration(),
                        activation.activeFrom())
                .orElseThrow();
        return (actual, evidence, admitted, settled) -> {
            assertEquals(publication, actual);
            assertEquals(activation.scope(), actual.policyScope());
            assertEquals(activation.snapshot(), actual.policySnapshot());
            assertTrue(actual.policySnapshot().verifySignature(permission.key()));
            assertArrayEquals(actualResult.evidence(), evidence.canonicalBytes());
            assertEquals(admissionAt, admitted);
            assertEquals(outcomeAt, settled);
            evidence.requireNativeTargetPublishedBinding(actual);
        };
    }

    void assertPublished() {
        assertResolved(GenerationAggregateState.PUBLISHED);
    }

    private void assertResolved(GenerationAggregateState state) {
        assertEquals(state, message().aggregateState());
        assertEquals(CurrentSendWorkKind.NONE, message().runtime().currentWorkKind());
        assertEquals(List.of(), message().runtime().attemptObligations());
        final byte[] key = Bytes.concat(
                new byte[] {TargetKeyCodec.QUOTA_ATTEMPT_BUDGET_TAG, TargetKeyCodec.KEY_FORMAT},
                TargetPublishAdmissionBody.decode(admission.canonicalBody()).publishAttemptId());
        final var budget = TargetQuotaAttemptBudget.decode(
                TargetValueEnvelope.decode(store.get(ColumnFamily.META, key), TargetQuotaAttemptBudget.VALUE_TYPE)
                        .payload());
        assertEquals(TargetQuotaAttemptBudget.Phase.RESOLVED_AWAITING_FLOOR, budget.phase());
        assertEquals(0, budget.effectiveCharge().amount(CapacityDimension.INFLIGHT_MESSAGES));
        assertEquals(outcomeSource, store.appliedShardLogPosition());
        assertSystemResult(store, outcome, outcomeSource);
    }

    void assertUnknown() {
        assertEquals(DestinationPublishResult.Disposition.UNKNOWN, authenticatedResult.disposition());
        final var admitted =
                com.nereusstream.delay.protocol.TargetPublishAdmissionBody.decode(admission.canonicalBody());
        final var body = PublishOutcomeBody.decode(outcome.canonicalBody());
        assertEquals(3, body.sideEffect());
        assertEquals(4, body.disposition());
        assertEquals(authenticatedResult.stableCode(), body.stableCode());
        assertEquals(0, body.evidence().length);
        assertTrue(body.retryDecision().hasFullShape());
        assertEquals(5, body.retryDecision().kind());
        assertFalse(body.retryDecision().hasNextRetryAt());
        assertEquals(GenerationAggregateState.UNCERTAIN, message().aggregateState());
        assertEquals(CurrentSendWorkKind.NONE, message().runtime().currentWorkKind());
        assertEquals(
                List.of(admitted.obligation().uncertain()), message().runtime().attemptObligations());
        final var budget = attemptBudget();
        assertEquals(TargetQuotaAttemptBudget.Phase.UNKNOWN, budget.phase());
        assertEquals(admittedBudget.commitment(), budget.commitment());
        assertEquals(admittedBudget.allocated(), budget.allocated());
        assertEquals(admittedBudget.effectiveCharge(), budget.effectiveCharge());
        assertEquals(1, budget.effectiveCharge().amount(CapacityDimension.INFLIGHT_MESSAGES));
        assertEquals(
                admittedBudget.executionBytes(), budget.effectiveCharge().amount(CapacityDimension.INFLIGHT_BYTES));
        assertNull(budget.resolvedAt());
        assertNull(budget.floorDigest());
        assertEquals(outcomeSource, budget.mutation().source());
        assertEquals(outcomeSource, store.appliedShardLogPosition());
        assertSystemResult(store, outcome, outcomeSource, authenticatedResult.stableCode());
    }

    TargetQuotaAttemptBudget attemptBudget() {
        final byte[] key = Bytes.concat(
                new byte[] {TargetKeyCodec.QUOTA_ATTEMPT_BUDGET_TAG, TargetKeyCodec.KEY_FORMAT},
                TargetPublishAdmissionBody.decode(admission.canonicalBody()).publishAttemptId());
        return TargetQuotaAttemptBudget.decode(
                TargetValueEnvelope.decode(store.get(ColumnFamily.META, key), TargetQuotaAttemptBudget.VALUE_TYPE)
                        .payload());
    }

    private TargetPublishAdmissionStore admissions() {
        return new TargetPublishAdmissionStore(backend, fixture.scope, fixture.lineage, 16, 1, maximumDomains);
    }

    private void requireWriter(
            com.nereusstream.delay.protocol.TargetQuotaScope scope,
            AuthorIdentity writer,
            SystemMutation actual,
            SystemMutation expected,
            com.nereusstream.delay.protocol.SourcePosition at,
            KafkaSourcePosition expectedAt) {
        assertEquals(fixture.scope, scope);
        assertEquals(owner, writer.asOwnerIdentity());
        assertArrayEquals(expected.canonicalEnvelope(), actual.canonicalEnvelope());
        assertEquals(expectedAt, at);
        if (!rootSource.sameSourceIdentity(at) || !actual.verifySignature(fixture.keys.getPublic())) {
            throw new IllegalStateException("fixture writer changed its original Source/key authority");
        }
    }

    static TrustedUtcIntervalEvidence clock(long now) {
        return new TrustedUtcIntervalEvidence(
                now,
                now + 1,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("baseline-publication-fixture-clock"),
                1,
                1,
                1,
                bytes(32, 0x44),
                0,
                null);
    }

    static TargetMessageRecord message(ShardStore store, PreparedCommand command) {
        return TargetMessageRecord.decode(TargetValueEnvelope.decode(
                        store.get(ColumnFamily.ID, TargetKeyCodec.message(command.delayMessageId())),
                        TargetMessageRecord.VALUE_TYPE)
                .payload());
    }

    static void assertSystemResult(ShardStore store, SystemMutation image, KafkaSourcePosition source) {
        assertSystemResult(store, image, source, StableCode.OK);
    }

    static void assertSystemResult(
            ShardStore store, SystemMutation image, KafkaSourcePosition source, StableCode code) {
        final var first = result(
                store,
                Bytes.concat(
                        new byte[] {TargetKeyCodec.RESULT_SYSTEM_TAG, TargetKeyCodec.KEY_FORMAT},
                        image.systemMutationId()));
        final var position = result(
                store,
                Bytes.concat(
                        new byte[] {TargetKeyCodec.RESULT_POSITION_TAG, TargetKeyCodec.KEY_FORMAT},
                        source.canonicalBytes()));
        position.requireFirst(first);
        assertEquals(TargetResultRecord.Kind.SYSTEM, first.kind());
        assertEquals(TargetResultRecord.Kind.POSITION_SYSTEM, position.kind());
        final var actual = SystemMutationResult.decode(first.typedPayload());
        assertEquals(ApplyStatus.APPLIED, actual.applyStatus());
        assertEquals(code, actual.stableCode());
        assertArrayEquals(image.mutationHash(), actual.mutationHash());
        assertArrayEquals(source.canonicalBytes(), actual.appliedSourcePosition());
    }

    static TargetCheckpointControlAuthority.Authorization controlAuthorization(
            PreparedControlOperation original,
            ControlAuthorizationContext actor,
            ControlOperationAuthorization.TargetScopeProof scope) {
        ControlOperationAuthorization.authorize(original, actor, scope);
        return new TargetCheckpointControlAuthority.Authorization(actor, scope);
    }

    private static ControlOperationAuthorization.TargetScopeProof controlScope(
            ControlOperationRequest request, ShardId shard) {
        return prepared -> prepared.request().equals(request)
                && prepared.targets().size() == 1
                && new ShardSubject(shard).equals(prepared.targets().getFirst().shard());
    }

    record QueueProfiles(
            TargetDispatchCompatibility dispatch,
            TargetControlScope controls,
            ProfileSemanticEnvelope destination,
            ProfileSemanticEnvelope capability) {}

    static QueueProfiles queueProfiles(
            CanonicalTargetPartition physical, ShardId shard, DeliveryCapabilitySemantic managedCapability)
            throws Exception {
        return queueProfiles(physical, shard, managedCapability, "member");
    }

    static QueueProfiles queueProfiles(
            CanonicalTargetPartition physical,
            ShardId shard,
            DeliveryCapabilitySemantic managedCapability,
            String memberName)
            throws Exception {
        return queueProfiles(physical, shard, managedCapability, memberName, 0);
    }

    static QueueProfiles queueProfiles(
            CanonicalTargetPartition physical,
            ShardId shard,
            DeliveryCapabilitySemantic managedCapability,
            String memberName,
            long handoffLeadMs)
            throws Exception {
        final String baseline =
                switch (physical.resource().kind()) {
                    case KAFKA -> "kafka";
                    case PULSAR -> "pulsar";
                };
        final String dispatchVector = managedCapability == null
                ? baseline + ".baseline.dispatch"
                : managedCapability.outcomeCapability() == OutcomeCapability.KAFKA_TRANSACTIONAL_RECEIPT
                        ? "kafka.receipt.dispatch"
                        : "pulsar.journal.dispatch";
        final var template = TargetDispatchCompatibility.decode(vector("target-compatibility", dispatchVector));
        final var dispatch = new TargetDispatchCompatibility(
                physical.id(),
                template.authorizationScope(),
                template.adapterEncodingVersion(),
                managedCapability == null ? template.capability() : managedCapability,
                template.targetPrerequisitePolicyDigest(),
                template.minimumTargetTopicTtlMs(),
                template.minimumTargetTopicRetentionMs());
        final var controls = new TargetControlScope(physical.id(), shard, List.of(), List.of());
        final var capability = new ProfileSemanticEnvelope(
                ProfileKind.DELIVERY_CAPABILITY, Bytes.utf8("cap"), 1, dispatch.capability());
        final var destination = new ProfileSemanticEnvelope(
                ProfileKind.DESTINATION,
                Bytes.utf8(memberName),
                1,
                new DestinationProfileSemantic(
                        dispatch.capability().adapterKind(),
                        physical.resource(),
                        (int) physical.physicalPartition() + 1,
                        TargetPartitionPolicy.EXPLICIT_ONLY,
                        TargetPartitionHashInput.DELAY_MESSAGE_ID,
                        List.of((int) physical.physicalPartition()),
                        capability.ref(),
                        3,
                        handoffLeadMs,
                        dispatch.authorizationScope(),
                        20_000,
                        10_000,
                        10_000,
                        1,
                        Bytes.utf8(memberName),
                        dispatch.minimumTargetTopicTtlMs(),
                        dispatch.minimumTargetTopicRetentionMs(),
                        dispatch.adapterEncodingVersion(),
                        dispatch.targetPrerequisitePolicyDigest()));
        return new QueueProfiles(dispatch, controls, destination, capability);
    }

    static byte[] createQueue(
            TargetProtocolStoreTestFixture fixture,
            TargetStoreBackend backend,
            ShardStore store,
            ControlAuthorizationContext actor,
            CanonicalTargetPartition physical,
            TargetDispatchCompatibility dispatch,
            TargetControlScope controls,
            ProfileSemanticEnvelope destination,
            ProfileSemanticEnvelope capability)
            throws Exception {
        final Source local = new Source() {
            private long next;

            @Override
            public KafkaSourcePosition append(SystemMutation mutation) {
                return source(fixture, next++);
            }

            @Override
            public KafkaSourcePosition append(PreparedCommand command) {
                return source(fixture, next++);
            }
        };
        return createQueue(
                        fixture,
                        backend,
                        store,
                        actor,
                        physical,
                        dispatch,
                        controls,
                        destination,
                        capability,
                        local,
                        fixture.earlier,
                        source(fixture, 2).brokerPersistenceTimeEpochMs(),
                        1000,
                        100,
                        2000,
                        null)
                .allocation();
    }

    record Queue(
            byte[] allocation,
            PreparedCommand command,
            KafkaSourcePosition source,
            OriginalControl targetControl,
            OriginalControl membershipControl,
            ProfileBindingControlState profiles,
            List<OriginalProfileUse> profileUses,
            OriginalRetryUse retryUse,
            KafkaSourcePosition membershipSource,
            ProfileCatalog profileCatalog,
            TargetCommandStore.Policy commandPolicy,
            TargetCommandStore.Schedules schedules) {
        Queue {
            allocation = Bytes.copy(allocation);
            profileUses = List.copyOf(profileUses);
        }

        @Override
        public byte[] allocation() {
            return Bytes.copy(allocation);
        }
    }

    static Queue createQueue(
            TargetProtocolStoreTestFixture fixture,
            TargetStoreBackend backend,
            ShardStore store,
            ControlAuthorizationContext actor,
            CanonicalTargetPartition physical,
            TargetDispatchCompatibility dispatch,
            TargetControlScope controls,
            ProfileSemanticEnvelope destination,
            ProfileSemanticEnvelope capability,
            Source source,
            KafkaSourcePosition rootAt,
            long time,
            long commandWindow,
            long deliverDelay,
            long lifetime,
            RetryPolicyRef retry)
            throws Exception {
        return createQueue(
                fixture,
                backend,
                store,
                actor,
                physical,
                dispatch,
                controls,
                destination,
                capability,
                source,
                rootAt,
                time,
                commandWindow,
                deliverDelay,
                lifetime,
                retry,
                defaultQueueSeed(fixture));
    }

    static QueueSeed defaultQueueSeed(TargetProtocolStoreTestFixture fixture) {
        return defaultQueueSeed(fixture, null);
    }

    private static QueueSeed defaultQueueSeed(TargetProtocolStoreTestFixture fixture, String firstOrderingKey) {
        final var amounts = fixture.rootRequest.next().limit().resources().amounts();
        Arrays.fill(amounts, 50, 55, 0);
        return new QueueSeed(
                new TargetQuotaUsage(new CapacityVector(amounts), 1, 64, 64, 64),
                bytes(32, 0x81),
                bytes(32, 0x82),
                bytes(32, 0x83),
                1,
                1,
                null,
                firstOrderingKey);
    }

    record QueueSeed(
            TargetQuotaUsage limit,
            byte[] grantId,
            byte[] grantOperation,
            byte[] membershipOperation,
            long messageSuffix,
            int maximumDomains,
            TargetBaselinePublicationFixture previous,
            String firstOrderingKey) {
        QueueSeed(
                TargetQuotaUsage limit,
                byte[] grantId,
                byte[] grantOperation,
                byte[] membershipOperation,
                long messageSuffix,
                int maximumDomains,
                TargetBaselinePublicationFixture previous) {
            this(limit, grantId, grantOperation, membershipOperation, messageSuffix, maximumDomains, previous, null);
        }

        QueueSeed(
                TargetQuotaUsage limit,
                byte[] grantId,
                byte[] grantOperation,
                byte[] membershipOperation,
                long messageSuffix) {
            this(limit, grantId, grantOperation, membershipOperation, messageSuffix, 1, null);
        }
    }

    static Queue createQueue(
            TargetProtocolStoreTestFixture fixture,
            TargetStoreBackend backend,
            ShardStore store,
            ControlAuthorizationContext actor,
            CanonicalTargetPartition physical,
            TargetDispatchCompatibility dispatch,
            TargetControlScope controls,
            ProfileSemanticEnvelope destination,
            ProfileSemanticEnvelope capability,
            Source source,
            KafkaSourcePosition rootAt,
            long time,
            long commandWindow,
            long deliverDelay,
            long lifetime,
            RetryPolicyRef retry,
            QueueSeed seed)
            throws Exception {
        return createQueue(
                fixture,
                backend,
                store,
                actor,
                physical,
                dispatch,
                controls,
                destination,
                capability,
                source,
                rootAt,
                time,
                commandWindow,
                deliverDelay,
                lifetime,
                retry,
                seed,
                null);
    }

    static Queue createQueue(
            TargetProtocolStoreTestFixture fixture,
            TargetStoreBackend backend,
            ShardStore store,
            ControlAuthorizationContext actor,
            CanonicalTargetPartition physical,
            TargetDispatchCompatibility dispatch,
            TargetControlScope controls,
            ProfileSemanticEnvelope destination,
            ProfileSemanticEnvelope capability,
            Source source,
            KafkaSourcePosition rootAt,
            long time,
            long commandWindow,
            long deliverDelay,
            long lifetime,
            RetryPolicyRef retry,
            QueueSeed seed,
            TargetNativePublicationTestPolicy nativePolicy)
            throws Exception {
        final long sequenceBefore = store.shardMutationSequence();
        final var targetControl = seed.previous() == null
                ? grantTarget(fixture, backend, actor, physical, source, seed)
                : seed.previous().queue.targetControl();
        final var policy = new TargetMembershipPolicy(
                fixture.scope.tenantScope(),
                destination.ref(),
                dispatch.digest(),
                dispatch,
                controls,
                actor.tenantResourceScopeHash());
        final byte[] operation = seed.membershipOperation();
        final byte[] registration = TargetMembershipGrant.prepareRegistration(
                fixture.scope.tenantScope(),
                destination.ref(),
                dispatch,
                dispatch,
                controls,
                policy.digest(),
                operation);
        final var request = TargetMembershipControlRequest.issue(policy, registration);
        final var memberScope = controlScope(request.operationRequest(), fixture.scope.shard());
        final var signed = signMembership(fixture, request, operation, actor);
        fixture.registrations.register(signed.control());
        final var membershipAuthorization = controlAuthorization(signed.control(), actor, memberScope);
        final var memberAt = source.append(signed.mutation());
        final var membershipControl = new OriginalControl(
                new TargetCheckpointDependencies.ControlImage(memberAt, signed.mutation()),
                signed.control(),
                membershipAuthorization);
        final var profiles = seed.previous() == null
                ? ProfileBindingControlState.empty()
                        .activate(destination.ref(), rootAt)
                        .activate(capability.ref(), memberAt)
                : seed.previous().queue.profiles();
        final var profileUses = new ArrayList<OriginalProfileUse>();
        profileUses.add(new OriginalProfileUse(destination, memberAt, profiles));
        profileUses.add(new OriginalProfileUse(capability, memberAt, profiles));
        final var originalProfiles = profiles(destination, capability);
        final var memberships =
                new TargetMembershipControlStore(backend, fixture.scope, fixture.lineage, 16, seed.maximumDomains());
        final var authority = new TargetMembershipControlVerifier.Authority(
                fixture.registrations,
                (ref, at, kind) -> {
                    assertArrayEquals(policy.digest(), ref);
                    assertEquals(memberAt, at);
                    assertEquals(request.operationKind(), kind);
                    return policy;
                },
                (version, at) -> version == 1 && memberAt.equals(at) ? fixture.keys.getPublic() : null,
                originalProfiles,
                actor,
                membershipAuthorization.scope());
        assertEquals(
                StableCode.OK,
                memberships
                        .commit(
                                memberships.prepareFirst(
                                        budget(), signed.control(), signed.mutation(), memberAt, physical, authority),
                                (a, b, c) -> guard())
                        .stableCode());
        final var membership = TargetMembershipGrant.fromRegistration(
                registration, signed.mutation().mutationHash(), memberAt);
        final byte[] activationKey = Bytes.concat(
                new byte[] {TargetKeyCodec.QUOTA_GRANT_ACTIVATION_TAG, TargetKeyCodec.KEY_FORMAT},
                fixture.scope.forTarget(physical.id()).keySuffix());
        final var activation = TargetQuotaGrantActivation.decode(TargetValueEnvelope.decode(
                        store.get(ColumnFamily.META, activationKey), TargetQuotaGrantActivation.VALUE_TYPE)
                .payload());
        final byte[] allocation = activation.allocation().identity().accountingIncarnation();
        final var nativeScope = nativePolicy == null
                ? null
                : nativePolicy.install(
                        fixture, backend, store, actor, source, physical, allocation, dispatch, controls, membership);
        final var sample = TargetScheduleBinding.decode(vector("target-binding-channel", "binding.best"))
                .intent();
        final byte[] strictKey = seed.firstOrderingKey() == null ? null : Bytes.utf8(seed.firstOrderingKey());
        final var metadata =
                switch (dispatch.capability().adapterKind()) {
                    case KAFKA -> AdapterMetadata.kafka(new KafkaMetadata(null, List.of()));
                    case PULSAR ->
                        AdapterMetadata.pulsar(new PulsarMetadata(
                                null,
                                null,
                                strictKey,
                                List.of(new PulsarMetadata.Property("application", "baseline-component"))));
                };
        final var intent = CanonicalScheduleIntent.create(
                destination.ref(),
                retry == null ? sample.retryPolicy() : retry,
                time + deliverDelay,
                time + lifetime,
                sample.deliveryMode(),
                strictKey == null ? OrderingMode.BEST_EFFORT : OrderingMode.DELIVERY_TIME_FIFO,
                strictKey == null ? sample.orderingKey() : strictKey,
                bytes(4, 0x31),
                null,
                metadata,
                null,
                null,
                nativeScope == null ? NativeDeliveryPolicy.FORBID : NativeDeliveryPolicy.ALLOW_MANAGED_HANDOFF);
        final var command = PreparedCommand.schedule(
                fixture.scope.shard(),
                new UUID((time << 16) | 0x7001L, 0x8000000000000000L | seed.messageSuffix()),
                new UUID((time << 16) | 0x7002L, 0x8000000000000000L | (seed.messageSuffix() + 1)),
                intent,
                time + commandWindow);
        final var scheduleAt = source.append(command);
        profileUses.add(new OriginalProfileUse(destination, scheduleAt, profiles));
        profileUses.add(new OriginalProfileUse(capability, scheduleAt, profiles));
        final var retryUse = new OriginalRetryUse(intent.retryPolicy(), scheduleAt);
        final var commandPolicy = new TargetCommandStore.Policy(
                fixture.scope,
                commandWindow,
                commandWindow,
                10,
                Set.of(ProtocolTuple.managedCommand()),
                new TargetCommandStore.DeliveryWindow(Math.max(100_000, lifetime), 1, Math.max(100_000, lifetime)));
        final var domain = seed.maximumDomains() == 1
                ? new TargetKeyCodec.Domain(0, 1)
                : planDomain(fixture, backend, physical, allocation, dispatch, controls, seed);
        final TargetCommandStore.Schedules schedules = (incoming, at) -> new TargetCommandStore.ScheduleAdmission(
                StableCode.OK,
                new TargetScheduleRegistration.Authority(
                        new TargetScheduleBinding(
                                incoming.delayMessageId(),
                                incoming.type(),
                                incoming.canonicalBody(),
                                at,
                                physical.id(),
                                domain,
                                allocation,
                                membership.required().digest(),
                                membership.offered().digest(),
                                membership.controls().digest(),
                                membership.digest(),
                                nativeScope == null ? null : nativeScope.digest(),
                                strictKey == null
                                        ? null
                                        : Bytes.sha256(
                                                fixture.scope
                                                        .forTarget(physical.id())
                                                        .digest(),
                                                membership.digest(),
                                                ScheduleCommandBody.decode(incoming.canonicalBody())
                                                        .intent()
                                                        .orderingKey())),
                        physical,
                        destination,
                        capability,
                        profiles,
                        nativeScope == null ? 0 : nativeScope.fixedLeadCapMs()),
                TargetOrderState.OrderingContract.ADMISSION_WATERMARK);
        commitSchedule(fixture, backend, command, scheduleAt, commandPolicy, schedules, seed.maximumDomains());
        assertEquals(scheduleAt, store.appliedShardLogPosition());
        assertEquals(
                sequenceBefore + (nativeScope != null ? 6 : seed.previous() == null ? 3 : 2),
                store.shardMutationSequence());
        return new Queue(
                allocation,
                command,
                scheduleAt,
                targetControl,
                membershipControl,
                profiles,
                profileUses,
                retryUse,
                memberAt,
                originalProfiles,
                commandPolicy,
                schedules);
    }

    private static OriginalControl grantTarget(
            TargetProtocolStoreTestFixture fixture,
            TargetStoreBackend backend,
            ControlAuthorizationContext actor,
            CanonicalTargetPartition physical,
            Source source,
            QueueSeed seed)
            throws Exception {
        final var target = new TargetQuotaGrantControlRequest(
                new TargetQuotaGrant(
                        fixture.scope.forTarget(physical.id()),
                        seed.grantId(),
                        1,
                        fixture.rootRequest.next().accounting(),
                        seed.limit(),
                        fixture.rootRequest.next().tenantPolicyVersion(),
                        fixture.rootRequest.next().tenantPolicyHash()),
                null,
                null);
        final var targetScope = controlScope(target.operationRequest(), fixture.scope.shard());
        final var signedTarget = TargetProtocolStoreTestFixture.signed(
                target,
                seed.grantOperation(),
                actor,
                fixture.keys,
                fixture.registrationRetryUntil,
                fixture.sourceRetryUntil);
        fixture.registrations.register(signedTarget.control());
        final var targetAuthorization = controlAuthorization(signedTarget.control(), actor, targetScope);
        final var targetAt = source.append(signedTarget.mutation());
        final var targetControl = new OriginalControl(
                new TargetCheckpointDependencies.ControlImage(targetAt, signedTarget.mutation()),
                signedTarget.control(),
                targetAuthorization);
        final var grants = new TargetQuotaGrantStore(backend, fixture.scope, fixture.lineage, 16, 1);
        final var grantInputs = TargetProtocolStoreTestFixture.authority(
                fixture.registrations, fixture.keys, actor, targetAt, target, (body, view, at, allocation) -> {
                    assertEquals(target, body.request());
                    assertEquals(targetAt, at);
                    assertNotNull(allocation);
                    assertEquals(physical.id(), allocation.identity().target());
                });
        final var grantAuthority = new TargetQuotaGrantControlVerifier.Authority(
                grantInputs.registrations(),
                grantInputs.keys(),
                grantInputs.routes(),
                grantInputs.capacity(),
                actor,
                targetAuthorization.scope());
        assertEquals(
                StableCode.OK,
                grants.commit(
                                grants.prepareFirst(
                                        budget(),
                                        signedTarget.control(),
                                        signedTarget.mutation(),
                                        targetAt,
                                        grantAuthority),
                                (a, b, c) -> guard())
                        .stableCode());
        return targetControl;
    }

    private static TargetKeyCodec.Domain planDomain(
            TargetProtocolStoreTestFixture fixture,
            TargetStoreBackend backend,
            CanonicalTargetPartition physical,
            byte[] allocation,
            TargetDispatchCompatibility dispatch,
            TargetControlScope controls,
            QueueSeed seed) {
        final var previous = seed.previous();
        // Membership installs the physical identity before the first Schedule creates a queue.
        final var queue = previous == null
                ? new TargetQueueState(
                        physical.id(), 1, 1, TargetQueueState.AdmissionState.OPEN, allocation, 0, List.of())
                : new TargetQueueSnapshotReader(backend, seed.maximumDomains())
                        .readTarget(budget(), physical.id(), (metadata, scope) -> guard())
                        .orElseThrow()
                        .queue();
        final List<TargetDomainRegistration.BoundDomain> bound = previous == null
                ? List.of()
                : List.of(new TargetDomainRegistration.BoundDomain(
                        previous.message().locator().domain(),
                        new TargetDomainRegistration.Requirements(previous.dispatch, previous.controls, null)));
        final var plan = TargetDomainRegistration.plan(
                physical,
                queue,
                fixture.scope.shard(),
                bound,
                new TargetDomainRegistration.Requirements(dispatch, controls, null),
                seed.maximumDomains());
        assertEquals(TargetDomainRegistration.Action.BIND_DOMAIN, plan.action());
        return plan.domain();
    }

    private static void commitSchedule(
            TargetProtocolStoreTestFixture fixture,
            TargetStoreBackend backend,
            PreparedCommand command,
            KafkaSourcePosition scheduleAt,
            TargetCommandStore.Policy policy,
            TargetCommandStore.Schedules schedules,
            int maximumDomains) {
        final var commands = new TargetCommandStore(backend, fixture.scope, fixture.lineage, 16, maximumDomains);
        assertEquals(
                StableCode.SCHEDULED,
                commands.commit(
                                commands.prepareFirst(
                                        budget(),
                                        command,
                                        scheduleAt,
                                        policy,
                                        (reader, binding, position) -> false,
                                        (reader, binding) -> Optional.empty(),
                                        schedules,
                                        (binding, at) -> {
                                            throw new AssertionError("inline Schedule cannot resolve payload proof");
                                        }),
                                (a, b, c) -> guard())
                        .stableCode());
    }

    static TargetProtocolStoreTestFixture.Signed signMembership(
            TargetProtocolStoreTestFixture fixture,
            TargetMembershipControlRequest request,
            byte[] operation,
            ControlAuthorizationContext actor) {
        final var body = new TargetMembershipControlBody(
                fixture.scope.shard(),
                fixture.sourceRetryUntil,
                new ControlRef(
                        operation,
                        PreparedControlOperation.requestHash(request.operationKind(), request.operationRequest()),
                        0),
                request);
        final var mutation = SystemMutation.signed(
                body.shard(),
                SystemMutationType.APPLY_SHARD_CONTROL,
                body.retryUntil(),
                body.logicalIdentity(),
                body.canonicalBytes(),
                AuthorIdentity.control(actor.actorIdHash(), actor.roleSet().digest(), actor.tenantResourceScopeHash())
                        .canonicalBytes(),
                1,
                fixture.keys.getPrivate());
        final var control = PreparedControlOperation.prepare(
                operation,
                request.operationKind(),
                new ControlAuthor(actor.actorIdHash(), actor.roleSet().digest(), actor.tenantResourceScopeHash()),
                request.operationRequest(),
                List.of(new ControlTargetRef(
                        0,
                        ControlTargetKind.SHARD,
                        new ShardSubject(body.shard()),
                        mutation.systemMutationId(),
                        mutation.mutationHash())),
                1,
                fixture.registrationRetryUntil,
                1,
                fixture.keys.getPrivate());
        return new TargetProtocolStoreTestFixture.Signed(control, mutation);
    }

    static TargetChannelIdentity channel(
            TargetProtocolStoreTestFixture fixture,
            ProfileSemanticEnvelope destination,
            TargetDispatchCompatibility dispatch,
            TargetControlScope controls,
            byte[] allocation,
            long generation)
            throws Exception {
        return channel(
                fixture, destination, dispatch, controls, allocation, generation, new TargetKeyCodec.Domain(0, 1));
    }

    private static TargetChannelIdentity channel(
            TargetProtocolStoreTestFixture fixture,
            ProfileSemanticEnvelope destination,
            TargetDispatchCompatibility dispatch,
            TargetControlScope controls,
            byte[] allocation,
            long generation,
            TargetKeyCodec.Domain domain)
            throws Exception {
        final String baseline =
                switch (dispatch.capability().adapterKind()) {
                    case KAFKA -> "kafka";
                    case PULSAR -> "pulsar";
                };
        final var template = TargetChannelIdentity.decode(vector(
                "target-binding-channel",
                switch (dispatch.capability().outcomeCapability()) {
                    case KAFKA_TRANSACTIONAL_RECEIPT -> "channel.kafka.receipt";
                    case PULSAR_BROKER_DEDUP -> "channel.pulsar.journal";
                    default -> "channel." + baseline + ".baseline";
                }));
        final var context = new TargetChannelIdentity.Context(
                fixture.scope.shard(),
                dispatch.target(),
                domain,
                allocation,
                dispatch.digest(),
                controls.digest(),
                template.context().kind(),
                0,
                generation,
                template.context().evidenceGeneration(),
                template.context().resourceGuardAttestationDigest());
        final var lease = template.credentialLease();
        return new TargetChannelIdentity(
                context,
                new CredentialUseLease(
                        destination.ref(),
                        CredentialUseKind.DESTINATION_CHANNEL,
                        context.credentialHolderScope(),
                        lease.secretGeneration(),
                        lease.credentialBindingDigest(),
                        lease.resolvedCredentialFingerprintDigest(),
                        lease.issuedAt(),
                        lease.validUntilEpochMs(),
                        lease.protectionRevision()));
    }

    static TargetChannelControlMutationFactory.Prepared prepare(
            TargetChannelControlMutationFactory factory,
            TargetProtocolStoreTestFixture fixture,
            ControlAuthorizationContext actor,
            TargetChannelControlRequest request,
            int operation) {
        final var prepared = factory.prepare(
                bytes(32, operation),
                request,
                actor,
                scopeProof(fixture),
                fixture.registrationRetryUntil,
                fixture.sourceRetryUntil);
        fixture.registrations.register(prepared.control());
        return prepared;
    }

    static ControlOperationAuthorization.TargetScopeProof scopeProof(TargetProtocolStoreTestFixture fixture) {
        return prepared -> prepared.request().branch() instanceof TargetChannelControlRequest request
                && request.channel().context().sourceShard().equals(fixture.scope.shard())
                && Arrays.equals(prepared.author().tenantResourceScopeHash(), fixture.actor.tenantResourceScopeHash())
                && prepared.targets().size() == 1
                && new ShardSubject(fixture.scope.shard())
                        .equals(prepared.targets().getFirst().shard());
    }

    static TargetChannelControlVerifier.Authority channelAuthority(
            TargetProtocolStoreTestFixture fixture,
            ControlAuthorizationContext actor,
            OwnerIdentity owner,
            CanonicalTargetPartition physical,
            TargetDispatchCompatibility dispatch,
            TargetControlScope controls,
            ProfileSemanticEnvelope destination,
            TargetChannelIdentity... authorized) {
        return channelAuthority(
                fixture, actor, owner, physical, dispatch, controls, destination, fixture.origin, authorized);
    }

    static TargetChannelControlVerifier.Authority channelAuthority(
            TargetProtocolStoreTestFixture fixture,
            ControlAuthorizationContext actor,
            OwnerIdentity owner,
            CanonicalTargetPartition physical,
            TargetDispatchCompatibility dispatch,
            TargetControlScope controls,
            ProfileSemanticEnvelope destination,
            KafkaSourcePosition originalSource,
            TargetChannelIdentity... authorized) {
        return new TargetChannelControlVerifier.Authority(
                fixture.registrations,
                (version, at) ->
                        version == 1 && originalSource.sameSourceIdentity(at) ? fixture.keys.getPublic() : null,
                actor,
                scopeProof(fixture),
                (request, at) -> {
                    assertEquals(owner, request.owner());
                    assertEquals(fixture.scope.shard(), at.shardId());
                    if (Arrays.stream(authorized).noneMatch(request.channel()::equals)) {
                        throw new IllegalStateException("channel differs from captured fixture material");
                    }
                    request.channel().requireProjection(physical, dispatch, controls, destination);
                    assertArrayEquals(
                            request.channel().context().credentialHolderScope(),
                            request.channel().credentialLease().holderScopeDigest());
                },
                1,
                owner);
    }

    static void apply(
            TargetChannelControlStore channels,
            ShardStore store,
            TargetChannelControlMutationFactory.Prepared operation,
            KafkaSourcePosition at,
            TargetChannelControlVerifier.Authority authority,
            OwnerIdentity owner,
            StableCode code,
            long sequence) {
        final var result = channels.commit(
                channels.prepareFirst(budget(), operation.control(), operation.mutation(), at, authority, owner),
                (a, b, c) -> guard());
        assertEquals(code, result.stableCode());
        assertEquals(code == StableCode.OK ? ApplyStatus.APPLIED : ApplyStatus.REJECTED, result.applyStatus());
        assertEquals(sequence, store.shardMutationSequence());
        assertEquals(at, store.appliedShardLogPosition());
        assertResult(store, operation, at, code);
    }

    static void assertResult(
            ShardStore store,
            TargetChannelControlMutationFactory.Prepared operation,
            KafkaSourcePosition at,
            StableCode code) {
        final var first = result(
                store,
                Bytes.concat(
                        new byte[] {TargetKeyCodec.RESULT_SYSTEM_TAG, TargetKeyCodec.KEY_FORMAT},
                        operation.mutation().systemMutationId()));
        final var position = result(
                store,
                Bytes.concat(
                        new byte[] {TargetKeyCodec.RESULT_POSITION_TAG, TargetKeyCodec.KEY_FORMAT},
                        at.canonicalBytes()));
        assertEquals(TargetResultRecord.Kind.SYSTEM, first.kind());
        assertEquals(TargetResultRecord.Kind.POSITION_SYSTEM, position.kind());
        position.requireFirst(first);
        final var outcome = SystemMutationResult.decode(first.typedPayload());
        assertEquals(code, outcome.stableCode());
        assertEquals(code == StableCode.OK ? ApplyStatus.APPLIED : ApplyStatus.REJECTED, outcome.applyStatus());
        assertArrayEquals(operation.mutation().systemMutationId(), outcome.mutationId());
        assertArrayEquals(operation.mutation().mutationHash(), outcome.mutationHash());
        assertArrayEquals(at.canonicalBytes(), outcome.appliedSourcePosition());
        assertEquals(at, first.mutation().source());
        assertEquals(at, position.mutation().source());
    }

    static TargetResultRecord result(ShardStore store, byte[] key) {
        return TargetResultRecord.decode(
                TargetValueEnvelope.decode(store.get(ColumnFamily.DEDUPE, key), TargetResultRecord.VALUE_TYPE)
                        .payload());
    }

    static TargetChannelSlot readSlot(
            TargetStoreBackend backend, TargetChannelIdentity channel, TargetProtocolStoreTestFixture fixture) {
        return backend.guardedRead(
                budget(),
                reader -> TargetChannelControlVerifier.readSlot(reader, channel, fixture.lineage),
                (a, b) -> guard());
    }

    static void requireNewWork(
            TargetStoreBackend backend, TargetChannelIdentity channel, TargetProtocolStoreTestFixture fixture) {
        backend.guardedRead(
                budget(),
                reader -> {
                    final var slot = TargetChannelControlVerifier.readSlot(reader, channel, fixture.lineage);
                    assertNotNull(slot);
                    slot.requireNewWork(channel);
                    return slot;
                },
                (a, b) -> guard());
    }

    static int channelSlotCount(ShardStore store) {
        return store.scan(
                        ColumnFamily.META,
                        new byte[] {TargetKeyCodec.CHANNEL_SLOT_TAG},
                        new byte[] {(byte) (TargetKeyCodec.CHANNEL_SLOT_TAG + 1)},
                        2)
                .size();
    }

    static KafkaSourcePosition source(TargetProtocolStoreTestFixture fixture, long offset) {
        return TargetProtocolStoreTestFixture.source(
                fixture.origin, fixture.origin.offset() + offset, fixture.origin.brokerLogAppendTimeEpochMs() + offset);
    }

    static ProfileCatalog profiles(ProfileSemanticEnvelope destination, ProfileSemanticEnvelope capability) {
        return new ProfileCatalog() {
            @Override
            public ProfileSemanticEnvelope resolve(ProfileRef ref) {
                return ref.equals(destination.ref()) ? destination : ref.equals(capability.ref()) ? capability : null;
            }

            @Override
            public CredentialBinding resolveBinding(ProfileRef ref, long generation) {
                throw new AssertionError("membership cannot resolve private credentials");
            }

            @Override
            public CredentialBindingHead resolveHead(ProfileRef ref) {
                throw new AssertionError("membership cannot resolve private credentials");
            }

            @Override
            public CredentialBindingProtection resolveProtection(ProfileRef ref, long generation) {
                throw new AssertionError("membership cannot resolve private credentials");
            }
        };
    }

    static byte[] vector(String name, String key) throws Exception {
        final var values = new Properties();
        try (var stream =
                TargetChannelControlStoreTest.class.getResourceAsStream("/ndip3/" + name + "-vectors.properties")) {
            values.load(stream);
        }
        return HexFormat.of().parseHex(values.getProperty(key));
    }
}
