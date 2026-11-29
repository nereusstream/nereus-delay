package com.nereusstream.delay.protocol;

import com.nereusstream.delay.runtime.AdmissionGate;
import com.nereusstream.delay.runtime.RuntimeReadiness;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;

/**
 * Canonical active branch of the Registry {@code LaneRecord} value.
 *
 * <p>The ready-certificate field is intentionally retained as canonical nested
 * bytes here. The certificate's provider/channel evidence type is owned by
 * the transport protocol, while this state codec owns presence, digest and
 * Lane-level cross-field rules. A future persistence cutover can therefore
 * replace the legacy adapter without changing the outer branch or digest.</p>
 */
public final class ActiveLaneState {
    public static final int VERSION = 1;
    public static final int HASH_LENGTH = 32;
    public static final int INCARNATION_LENGTH = 16;
    private static final int READY_KEY_LENGTH = 2 + 8 + DestinationLaneId.LENGTH + 8;
    private static final int MAX_TUPLE_BYTES = 1 << 20;
    private static final byte[] DIGEST_DOMAIN = Bytes.utf8("nereus-delay-active-lane-state\0");

    private final DestinationLaneId laneId;
    private final byte[] laneIncarnation;
    private final AdmissionGate admissionGate;
    private final RuntimeReadiness runtimeReadiness;
    private final LaneRuntimeBlockReason runtimeBlockReason;
    private final long laneControlVersion;
    private final long laneVersion;
    private final ProfileRef destinationProfile;
    private final ProfileRef capabilityProfile;
    private final byte[] canonicalLaneTuple;
    private final byte[] canonicalLaneTupleSha256;
    private final long schedulerWeight;
    private final PublishAdmissionBody.ChargeVector laneUsage;
    private final Long earliestActionAtEpochMs;
    private final Long nextEligibleAtEpochMs;
    private final LaneCircuitState circuitState;
    private final long circuitOpenUntilEpochMs;
    private final long consecutiveFailures;
    private final long laneRetryBackoffUntilEpochMs;
    private final long executorRetryAtEpochMs;
    private final byte[] encodedReadyKey;
    private final byte[] readyKeySha256;
    private final byte[] readyCertificate;
    private final LaneRetirementProgress retirement;
    private final byte[] stateDigest;

    public ActiveLaneState(
            final DestinationLaneId laneId,
            final byte[] laneIncarnation,
            final AdmissionGate admissionGate,
            final RuntimeReadiness runtimeReadiness,
            final LaneRuntimeBlockReason runtimeBlockReason,
            final long laneControlVersion,
            final long laneVersion,
            final ProfileRef destinationProfile,
            final ProfileRef capabilityProfile,
            final byte[] canonicalLaneTuple,
            final long schedulerWeight,
            final PublishAdmissionBody.ChargeVector laneUsage,
            final Long earliestActionAtEpochMs,
            final Long nextEligibleAtEpochMs,
            final LaneCircuitState circuitState,
            final long circuitOpenUntilEpochMs,
            final long consecutiveFailures,
            final long laneRetryBackoffUntilEpochMs,
            final long executorRetryAtEpochMs,
            final byte[] encodedReadyKey,
            final byte[] readyCertificate,
            final LaneRetirementProgress retirement) {
        this.laneId = Objects.requireNonNull(laneId, "laneId");
        this.laneIncarnation = fixed(laneIncarnation, INCARNATION_LENGTH, "laneIncarnation");
        this.admissionGate = Objects.requireNonNull(admissionGate, "admissionGate");
        if (admissionGate == AdmissionGate.ABSENT || admissionGate == AdmissionGate.RETIRED) {
            throw new IllegalArgumentException("ActiveLaneState cannot carry ABSENT or RETIRED gate");
        }
        this.runtimeReadiness = Objects.requireNonNull(runtimeReadiness, "runtimeReadiness");
        if ((runtimeReadiness == RuntimeReadiness.BLOCKED) != (runtimeBlockReason != null)) {
            throw new IllegalArgumentException("runtime block reason presence must match BLOCKED readiness");
        }
        this.runtimeBlockReason = runtimeBlockReason;
        if (laneControlVersion == 0 || laneVersion == 0) {
            throw new IllegalArgumentException("Lane versions must be positive");
        }
        this.laneControlVersion = laneControlVersion;
        this.laneVersion = laneVersion;
        this.destinationProfile = requireProfile(destinationProfile, ProfileKind.DESTINATION, "destinationProfile");
        this.capabilityProfile =
                requireProfile(capabilityProfile, ProfileKind.DELIVERY_CAPABILITY, "capabilityProfile");
        this.canonicalLaneTuple = tuple(canonicalLaneTuple);
        CanonicalLaneTuple.requireProfileProjection(
                this.canonicalLaneTuple, this.destinationProfile, this.capabilityProfile);
        if (!laneId.equals(DestinationLaneId.derive(this.canonicalLaneTuple))) {
            throw new IllegalArgumentException("Lane identity does not match canonical tuple");
        }
        this.canonicalLaneTupleSha256 = Bytes.sha256(this.canonicalLaneTuple);
        this.schedulerWeight = nonZero(schedulerWeight, "schedulerWeight");
        this.laneUsage = Objects.requireNonNull(laneUsage, "laneUsage");
        this.earliestActionAtEpochMs = nonNegativeOptional(earliestActionAtEpochMs, "earliestActionAtEpochMs");
        this.nextEligibleAtEpochMs = nonNegativeOptional(nextEligibleAtEpochMs, "nextEligibleAtEpochMs");
        this.circuitState = Objects.requireNonNull(circuitState, "circuitState");
        if (circuitState == LaneCircuitState.OPEN && circuitOpenUntilEpochMs <= 0) {
            throw new IllegalArgumentException("OPEN circuit must have a positive open-until time");
        }
        if (circuitState == LaneCircuitState.CLOSED && circuitOpenUntilEpochMs != 0) {
            throw new IllegalArgumentException("CLOSED circuit must have circuitOpenUntil=0");
        }
        this.circuitOpenUntilEpochMs = nonNegative(circuitOpenUntilEpochMs, "circuitOpenUntilEpochMs");
        this.consecutiveFailures = consecutiveFailures;
        this.laneRetryBackoffUntilEpochMs = nonNegative(laneRetryBackoffUntilEpochMs, "laneRetryBackoffUntilEpochMs");
        this.executorRetryAtEpochMs = nonNegative(executorRetryAtEpochMs, "executorRetryAtEpochMs");
        final long minimumNextEligibleAt = Math.max(
                earliestActionAtEpochMs == null ? 0 : earliestActionAtEpochMs,
                Math.max(
                        circuitState == LaneCircuitState.OPEN ? this.circuitOpenUntilEpochMs : 0,
                        Math.max(this.laneRetryBackoffUntilEpochMs, this.executorRetryAtEpochMs)));
        if (nextEligibleAtEpochMs != null && nextEligibleAtEpochMs < minimumNextEligibleAt) {
            throw new IllegalArgumentException("nextEligibleAtEpochMs precedes a Lane eligibility gate");
        }
        this.encodedReadyKey = optionalBytes(encodedReadyKey, "encodedReadyKey");
        this.readyKeySha256 = this.encodedReadyKey == null ? null : Bytes.sha256(this.encodedReadyKey);
        if (runtimeReadiness == RuntimeReadiness.READY
                && admissionGate != AdmissionGate.OPEN
                && admissionGate != AdmissionGate.ADMIN_PAUSED) {
            throw new IllegalArgumentException("READY Lane must have an OPEN or ADMIN_PAUSED admission gate");
        }
        final boolean hasAnyTimingProjection = earliestActionAtEpochMs != null || nextEligibleAtEpochMs != null;
        final boolean hasCompleteTimingProjection = earliestActionAtEpochMs != null && nextEligibleAtEpochMs != null;
        if (hasAnyTimingProjection != hasCompleteTimingProjection) {
            throw new IllegalArgumentException("Lane action/eligibility projection must be complete or absent");
        }
        if (runtimeReadiness == RuntimeReadiness.READY && readyCertificate == null) {
            throw new IllegalArgumentException("READY Lane must carry a Ready Certificate");
        }
        if (encodedReadyKey != null
                && (admissionGate != AdmissionGate.OPEN || runtimeReadiness != RuntimeReadiness.READY)) {
            throw new IllegalArgumentException("physical READY key requires an OPEN and READY Lane");
        }
        if (encodedReadyKey != null && !hasCompleteTimingProjection) {
            throw new IllegalArgumentException("physical READY key requires action and eligibility times");
        }
        if (encodedReadyKey != null) {
            validateReadyKeyProjection(encodedReadyKey, laneId, laneVersion, nextEligibleAtEpochMs);
        }
        if (runtimeReadiness != RuntimeReadiness.READY && readyCertificate != null) {
            throw new IllegalArgumentException("non-READY Lane cannot carry ready projections");
        }
        if (readyCertificate != null) {
            final ReadyCertificate certificate = ReadyCertificate.decode(readyCertificate);
            if (!Arrays.equals(certificate.destinationLaneId(), laneId.bytes())
                    || !Arrays.equals(certificate.laneIncarnation(), this.laneIncarnation)) {
                throw new IllegalArgumentException("ReadyCertificate identity does not match ActiveLaneState");
            }
        }
        this.readyCertificate = optionalCanonicalBytes(readyCertificate, "readyCertificate");
        this.retirement = retirement;
        this.stateDigest = Bytes.sha256(DIGEST_DOMAIN, fieldsOneToTwentyFive());
    }

    public DestinationLaneId laneId() {
        return laneId;
    }

    public byte[] laneIncarnation() {
        return Bytes.copy(laneIncarnation);
    }

    public AdmissionGate admissionGate() {
        return admissionGate;
    }

    public RuntimeReadiness runtimeReadiness() {
        return runtimeReadiness;
    }

    public LaneRuntimeBlockReason runtimeBlockReason() {
        return runtimeBlockReason;
    }

    public long laneControlVersion() {
        return laneControlVersion;
    }

    public long laneVersion() {
        return laneVersion;
    }

    public ProfileRef destinationProfile() {
        return destinationProfile;
    }

    public ProfileRef capabilityProfile() {
        return capabilityProfile;
    }

    public byte[] canonicalLaneTuple() {
        return Bytes.copy(canonicalLaneTuple);
    }

    public byte[] canonicalLaneTupleSha256() {
        return Bytes.copy(canonicalLaneTupleSha256);
    }

    public long schedulerWeight() {
        return schedulerWeight;
    }

    public PublishAdmissionBody.ChargeVector laneUsage() {
        return laneUsage;
    }

    public Long earliestActionAtEpochMs() {
        return earliestActionAtEpochMs;
    }

    public Long nextEligibleAtEpochMs() {
        return nextEligibleAtEpochMs;
    }

    public LaneCircuitState circuitState() {
        return circuitState;
    }

    public long circuitOpenUntilEpochMs() {
        return circuitOpenUntilEpochMs;
    }

    public long consecutiveFailures() {
        return consecutiveFailures;
    }

    public long laneRetryBackoffUntilEpochMs() {
        return laneRetryBackoffUntilEpochMs;
    }

    public long executorRetryAtEpochMs() {
        return executorRetryAtEpochMs;
    }

    public byte[] encodedReadyKey() {
        return optionalCopy(encodedReadyKey);
    }

    public byte[] readyKeySha256() {
        return optionalCopy(readyKeySha256);
    }

    public byte[] readyCertificate() {
        return optionalCopy(readyCertificate);
    }

    public LaneRetirementProgress retirement() {
        return retirement;
    }

    public byte[] stateDigest() {
        return Bytes.copy(stateDigest);
    }

    /**
     * Returns the same typed state with the local scheduler/admission
     * projection replaced. Immutable Profile, capability, tuple, circuit,
     * certificate and retirement fields are deliberately retained. The
     * runtime uses this only when it has a complete typed projection; callers
     * that cannot supply a BLOCKED reason or a READY certificate fail through
     * the constructor instead of inventing a lossy compatibility value.
     */
    public ActiveLaneState withLocalProjection(
            final AdmissionGate nextAdmissionGate,
            final RuntimeReadiness nextRuntimeReadiness,
            final LaneRuntimeBlockReason nextRuntimeBlockReason,
            final long nextLaneControlVersion,
            final long nextLaneVersion,
            final long nextSchedulerWeight,
            final PublishAdmissionBody.ChargeVector nextLaneUsage,
            final Long nextEarliestActionAtEpochMs,
            final Long nextEligibleAtEpochMs,
            final byte[] nextEncodedReadyKey) {
        return withLocalProjection(
                nextAdmissionGate,
                nextRuntimeReadiness,
                nextRuntimeBlockReason,
                nextLaneControlVersion,
                nextLaneVersion,
                nextSchedulerWeight,
                nextLaneUsage,
                nextEarliestActionAtEpochMs,
                nextEligibleAtEpochMs,
                nextEncodedReadyKey,
                nextRuntimeReadiness == RuntimeReadiness.READY ? readyCertificate : null);
    }

    /**
     * Replaces the local projection and, for a newly proven READY state,
     * installs the exact externally-issued Ready Certificate in the same
     * immutable typed value. The certificate is never synthesized from a
     * readiness enum or retained across a transition away from READY.
     */
    public ActiveLaneState withLocalProjection(
            final AdmissionGate nextAdmissionGate,
            final RuntimeReadiness nextRuntimeReadiness,
            final LaneRuntimeBlockReason nextRuntimeBlockReason,
            final long nextLaneControlVersion,
            final long nextLaneVersion,
            final long nextSchedulerWeight,
            final PublishAdmissionBody.ChargeVector nextLaneUsage,
            final Long nextEarliestActionAtEpochMs,
            final Long nextEligibleAtEpochMs,
            final byte[] nextEncodedReadyKey,
            final byte[] nextReadyCertificate) {
        return new ActiveLaneState(
                laneId,
                laneIncarnation,
                nextAdmissionGate,
                nextRuntimeReadiness,
                nextRuntimeBlockReason,
                nextLaneControlVersion,
                nextLaneVersion,
                destinationProfile,
                capabilityProfile,
                canonicalLaneTuple,
                nextSchedulerWeight,
                nextLaneUsage,
                nextEarliestActionAtEpochMs,
                nextEligibleAtEpochMs,
                circuitState,
                circuitOpenUntilEpochMs,
                consecutiveFailures,
                laneRetryBackoffUntilEpochMs,
                executorRetryAtEpochMs,
                nextEncodedReadyKey,
                nextReadyCertificate,
                retirement);
    }

    public byte[] canonicalBytes() {
        return CanonicalProtobuf.message(output -> {
            output.writeBytes(fieldsOneToTwentyFive());
            CanonicalProtobuf.bytes(output, 26, stateDigest);
        });
    }

    public static ActiveLaneState decode(final byte[] encoded) {
        final List<CanonicalProtobuf.Reader.Field> fields = QueryCodecSupport.read(encoded, "ActiveLaneState");
        if (fields.size() < 19
                || fields.get(0).number() != 1
                || fields.get(fields.size() - 1).number() != 26) {
            throw new IllegalArgumentException("ActiveLaneState has invalid field count/order");
        }
        int index = 0;
        final long version = QueryCodecSupport.uint(fields.get(index), 1);
        if (version != VERSION) {
            throw new IllegalArgumentException("unsupported ActiveLaneState version");
        }
        index++;
        final DestinationLaneId laneId =
                new DestinationLaneId(QueryCodecSupport.fixed(fields.get(index++), 2, DestinationLaneId.LENGTH));
        final byte[] laneIncarnation = QueryCodecSupport.fixed(fields.get(index++), 3, INCARNATION_LENGTH);
        final AdmissionGate gate = AdmissionGate.fromWire(QueryCodecSupport.uint32(fields.get(index++), 4));
        final RuntimeReadiness readiness = RuntimeReadiness.fromWire(QueryCodecSupport.uint32(fields.get(index++), 5));
        LaneRuntimeBlockReason blockReason = null;
        if (fields.get(index).number() == 6) {
            blockReason = LaneRuntimeBlockReason.fromWire(QueryCodecSupport.uint(fields.get(index++), 6));
        }
        final long controlVersion = QueryCodecSupport.uint64Bits(fields.get(index++), 7);
        final long laneVersion = QueryCodecSupport.uint64Bits(fields.get(index++), 8);
        final ProfileRef destination = ProfileRef.decode(QueryCodecSupport.nested(fields.get(index++), 9));
        final ProfileRef capability = ProfileRef.decode(QueryCodecSupport.nested(fields.get(index++), 10));
        final byte[] tuple = QueryCodecSupport.bytes(fields.get(index++), 11);
        final byte[] tupleDigest = QueryCodecSupport.fixed(fields.get(index++), 12, HASH_LENGTH);
        final long weight = QueryCodecSupport.uint64Bits(fields.get(index++), 13);
        final PublishAdmissionBody.ChargeVector usage =
                PublishAdmissionBody.ChargeVector.decodeCanonical(QueryCodecSupport.nested(fields.get(index++), 14));
        final Long earliest = optionalLong(fields, index, 15);
        if (earliest != null) {
            index++;
        }
        final Long next = optionalLong(fields, index, 16);
        if (next != null) {
            index++;
        }
        final LaneCircuitState circuit = LaneCircuitState.fromWire(QueryCodecSupport.uint(fields.get(index++), 17));
        final long circuitUntil = QueryCodecSupport.uint(fields.get(index++), 18);
        final long failures = QueryCodecSupport.uint64Bits(fields.get(index++), 19);
        final long laneRetry = QueryCodecSupport.uint(fields.get(index++), 20);
        final long executorRetry = QueryCodecSupport.uint(fields.get(index++), 21);
        byte[] readyKey = null;
        byte[] readyKeyDigest = null;
        if (index < fields.size() - 1 && fields.get(index).number() == 22) {
            readyKey = QueryCodecSupport.bytes(fields.get(index++), 22);
            readyKeyDigest = QueryCodecSupport.fixed(fields.get(index++), 23, HASH_LENGTH);
        }
        byte[] certificate = null;
        if (index < fields.size() - 1 && fields.get(index).number() == 24) {
            certificate = QueryCodecSupport.bytes(fields.get(index++), 24);
        }
        LaneRetirementProgress retirement = null;
        if (index < fields.size() - 1 && fields.get(index).number() == 25) {
            retirement = LaneRetirementProgress.decode(QueryCodecSupport.nested(fields.get(index++), 25));
        }
        if (index != fields.size() - 1) {
            throw new IllegalArgumentException("ActiveLaneState has unexpected optional fields");
        }
        final byte[] stateDigest = QueryCodecSupport.fixed(fields.get(index), 26, HASH_LENGTH);
        final ActiveLaneState result = new ActiveLaneState(
                laneId,
                laneIncarnation,
                gate,
                readiness,
                blockReason,
                controlVersion,
                laneVersion,
                destination,
                capability,
                tuple,
                weight,
                usage,
                earliest,
                next,
                circuit,
                circuitUntil,
                failures,
                laneRetry,
                executorRetry,
                readyKey,
                certificate,
                retirement);
        if (!Bytes.constantTimeEquals(tupleDigest, result.canonicalLaneTupleSha256())) {
            throw new IllegalArgumentException("canonical Lane tuple digest mismatch");
        }
        if (readyKey == null
                ? readyKeyDigest != null
                : !Bytes.constantTimeEquals(readyKeyDigest, Bytes.sha256(readyKey))) {
            throw new IllegalArgumentException("ready-key digest mismatch");
        }
        if (!Bytes.constantTimeEquals(stateDigest, result.stateDigest)) {
            throw new IllegalArgumentException("ActiveLaneState digest mismatch");
        }
        QueryCodecSupport.requireCanonical(encoded, result.canonicalBytes(), "ActiveLaneState");
        return result;
    }

    private byte[] fieldsOneToTwentyFive() {
        return CanonicalProtobuf.message(output -> {
            CanonicalProtobuf.uint32(output, 1, VERSION);
            CanonicalProtobuf.bytes(output, 2, laneId.bytes());
            CanonicalProtobuf.bytes(output, 3, laneIncarnation);
            CanonicalProtobuf.uint32(output, 4, admissionGate.wireValue());
            CanonicalProtobuf.uint32(output, 5, runtimeReadiness.wireValue());
            if (runtimeBlockReason != null) {
                CanonicalProtobuf.uint32(output, 6, runtimeBlockReason.wireValue());
            }
            CanonicalProtobuf.uint64Bits(output, 7, laneControlVersion);
            CanonicalProtobuf.uint64Bits(output, 8, laneVersion);
            CanonicalProtobuf.bytes(output, 9, destinationProfile.canonicalBytes());
            CanonicalProtobuf.bytes(output, 10, capabilityProfile.canonicalBytes());
            CanonicalProtobuf.bytes(output, 11, canonicalLaneTuple);
            CanonicalProtobuf.bytes(output, 12, canonicalLaneTupleSha256);
            CanonicalProtobuf.uint64Bits(output, 13, schedulerWeight);
            CanonicalProtobuf.bytes(output, 14, laneUsage.canonicalBytes());
            if (earliestActionAtEpochMs != null) {
                CanonicalProtobuf.int64(output, 15, earliestActionAtEpochMs);
            }
            if (nextEligibleAtEpochMs != null) {
                CanonicalProtobuf.int64(output, 16, nextEligibleAtEpochMs);
            }
            CanonicalProtobuf.uint32(output, 17, circuitState.wireValue());
            CanonicalProtobuf.int64(output, 18, circuitOpenUntilEpochMs);
            CanonicalProtobuf.uint64Bits(output, 19, consecutiveFailures);
            CanonicalProtobuf.int64(output, 20, laneRetryBackoffUntilEpochMs);
            CanonicalProtobuf.int64(output, 21, executorRetryAtEpochMs);
            if (encodedReadyKey != null) {
                CanonicalProtobuf.bytes(output, 22, encodedReadyKey);
                CanonicalProtobuf.bytes(output, 23, readyKeySha256);
            }
            if (readyCertificate != null) {
                CanonicalProtobuf.bytes(output, 24, readyCertificate);
            }
            if (retirement != null) {
                CanonicalProtobuf.bytes(output, 25, retirement.canonicalBytes());
            }
        });
    }

    private static Long optionalLong(
            final List<CanonicalProtobuf.Reader.Field> fields, final int index, final int number) {
        if (index >= fields.size() - 1 || fields.get(index).number() != number) {
            return null;
        }
        return QueryCodecSupport.uint(fields.get(index), number);
    }

    private static ProfileRef requireProfile(final ProfileRef value, final ProfileKind expected, final String name) {
        ProfileRef result = Objects.requireNonNull(value, name);
        if (result.profileKind() != expected) {
            throw new IllegalArgumentException(name + " has wrong ProfileKind");
        }
        return result;
    }

    private static byte[] tuple(final byte[] value) {
        Objects.requireNonNull(value, "canonicalLaneTuple");
        if (value.length == 0 || value.length > MAX_TUPLE_BYTES) {
            throw new IllegalArgumentException("canonicalLaneTuple has invalid length");
        }
        return Bytes.copy(value);
    }

    private static byte[] fixed(final byte[] value, final int length, final String name) {
        Bytes.requireLength(value, length, name);
        return Bytes.copy(value);
    }

    private static long nonZero(final long value, final String name) {
        if (value == 0) {
            throw new IllegalArgumentException(name + " must be nonzero");
        }
        return value;
    }

    private static long nonNegative(final long value, final String name) {
        if (value < 0) {
            throw new IllegalArgumentException(name + " must be non-negative");
        }
        return value;
    }

    private static Long nonNegativeOptional(final Long value, final String name) {
        return value == null ? null : nonNegative(value, name);
    }

    private static byte[] optionalBytes(final byte[] value, final String name) {
        if (value == null) {
            return null;
        }
        if (value.length == 0) {
            throw new IllegalArgumentException(name + " must not be empty");
        }
        return Bytes.copy(value);
    }

    private static byte[] optionalCanonicalBytes(final byte[] value, final String name) {
        final byte[] result = optionalBytes(value, name);
        if (result != null) {
            final List<CanonicalProtobuf.Reader.Field> fields = QueryCodecSupport.read(result, name);
            final byte[] canonical = CanonicalProtobuf.message(output -> {
                for (CanonicalProtobuf.Reader.Field field : fields) {
                    if (field.wireType() == 0) {
                        CanonicalProtobuf.uint64Bits(output, field.number(), field.unsignedValue());
                    } else {
                        CanonicalProtobuf.bytes(output, field.number(), field.rawValue());
                    }
                }
            });
            QueryCodecSupport.requireCanonical(result, canonical, name);
            if ("readyCertificate".equals(name)) {
                ReadyCertificate.decode(result);
            }
        }
        return result;
    }

    /**
     * Verifies the Registry {@code timeline/READY} key projection at the
     * typed-value boundary. Runtime discovery repeats the check against the
     * physical index, but a typed value must not be able to persist a key for
     * another Lane, version, or eligibility time in the first place.
     */
    private static void validateReadyKeyProjection(
            final byte[] encodedReadyKey,
            final DestinationLaneId laneId,
            final long laneVersion,
            final Long nextEligibleAtEpochMs) {
        if (nextEligibleAtEpochMs == null) {
            throw new IllegalArgumentException("encodedReadyKey requires nextEligibleAtEpochMs");
        }
        final byte[] expected = Bytes.concat(
                new byte[] {3, 1}, Bytes.u64be(nextEligibleAtEpochMs), laneId.bytes(), Bytes.u64beBits(laneVersion));
        if (encodedReadyKey.length != READY_KEY_LENGTH || !Arrays.equals(encodedReadyKey, expected)) {
            throw new IllegalArgumentException("encodedReadyKey does not match the typed Lane projection");
        }
    }

    private static byte[] optionalCopy(final byte[] value) {
        return value == null ? null : Bytes.copy(value);
    }

    @Override
    public boolean equals(final Object other) {
        return other instanceof ActiveLaneState that
                && laneControlVersion == that.laneControlVersion
                && laneVersion == that.laneVersion
                && schedulerWeight == that.schedulerWeight
                && circuitOpenUntilEpochMs == that.circuitOpenUntilEpochMs
                && consecutiveFailures == that.consecutiveFailures
                && laneRetryBackoffUntilEpochMs == that.laneRetryBackoffUntilEpochMs
                && executorRetryAtEpochMs == that.executorRetryAtEpochMs
                && laneId.equals(that.laneId)
                && Arrays.equals(laneIncarnation, that.laneIncarnation)
                && admissionGate == that.admissionGate
                && runtimeReadiness == that.runtimeReadiness
                && runtimeBlockReason == that.runtimeBlockReason
                && destinationProfile.equals(that.destinationProfile)
                && capabilityProfile.equals(that.capabilityProfile)
                && Arrays.equals(canonicalLaneTuple, that.canonicalLaneTuple)
                && laneUsage.equals(that.laneUsage)
                && Objects.equals(earliestActionAtEpochMs, that.earliestActionAtEpochMs)
                && Objects.equals(nextEligibleAtEpochMs, that.nextEligibleAtEpochMs)
                && circuitState == that.circuitState
                && Arrays.equals(encodedReadyKey, that.encodedReadyKey)
                && Arrays.equals(readyCertificate, that.readyCertificate)
                && Objects.equals(retirement, that.retirement)
                && Arrays.equals(stateDigest, that.stateDigest);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                laneId,
                Arrays.hashCode(laneIncarnation),
                admissionGate,
                runtimeReadiness,
                runtimeBlockReason,
                laneControlVersion,
                laneVersion,
                destinationProfile,
                capabilityProfile,
                Arrays.hashCode(canonicalLaneTuple),
                schedulerWeight,
                laneUsage,
                earliestActionAtEpochMs,
                nextEligibleAtEpochMs,
                circuitState,
                circuitOpenUntilEpochMs,
                consecutiveFailures,
                laneRetryBackoffUntilEpochMs,
                executorRetryAtEpochMs,
                Arrays.hashCode(encodedReadyKey),
                Arrays.hashCode(readyCertificate),
                retirement,
                Arrays.hashCode(stateDigest));
    }
}
