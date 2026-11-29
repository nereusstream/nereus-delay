package com.nereusstream.delay.runtime;

import com.nereusstream.delay.protocol.TrustedUtcIntervalEvidence;
import java.util.Objects;

/**
 * Local Worker clock guard for the Trusted UTC Interval contract.
 *
 * <p>The guard consumes approved interval samples and advances them with a
 * caller-supplied monotonic reading. It never reads {@code currentTimeMillis}
 * itself, so a caller cannot accidentally turn an unqualified wall clock into
 * a due or pre-expiry decision. The external time source/signature authority
 * remains outside this class.</p>
 */
public final class TrustedUtcClock {
    private static final long NANOS_PER_MILLISECOND = 1_000_000L;

    private final Config config;
    private final LocalTime localTime;
    private volatile Sample sample;
    private boolean hasHealthySince;
    private long healthySinceMonotonicNs;
    private long sampleRevision;

    public TrustedUtcClock(final Config config) {
        this(config, false);
    }

    private TrustedUtcClock(final Config config, boolean processMonotonicTime) {
        this.config = Objects.requireNonNull(config, "config");
        localTime = processMonotonicTime ? new LocalTime(this) : null;
    }

    /** The sample authority must anchor approved observations in this process's System.nanoTime domain. */
    public static TrustedUtcClock forProcessMonotonicTime(Config config) {
        return new TrustedUtcClock(config, true);
    }

    /** Read-only access to the original clock, with no authority to observe or replace its samples. */
    public LocalTime localTime() {
        return Objects.requireNonNull(localTime, "clock is not bound to the process monotonic time domain");
    }

    private record Sample(TrustedUtcIntervalEvidence evidence, boolean healthy, boolean qualified) {}

    /**
     * Installs one approved sample and returns its projected interval. A
     * wide, regressing, stale or step-inconsistent sample closes the gate and
     * starts a fresh stabilization window instead of throwing a business
     * result or making an unsafe timing decision.
     */
    public synchronized TrustedUtcInterval observe(final TrustedUtcIntervalEvidence evidence) {
        Objects.requireNonNull(evidence, "evidence");
        try {
            sampleRevision = Math.incrementExact(sampleRevision);
        } catch (ArithmeticException exhausted) {
            sample = null;
            throw exhausted;
        }
        final var prior = sample;
        boolean healthy = intervalWithinBound(evidence);
        if (healthy && prior != null && prior.healthy()) {
            healthy = sampleIsFreshAt(prior.evidence(), evidence.monotonicAnchorNs())
                    && monotonicAndWallProgressIsConsistent(prior.evidence(), evidence);
        }
        boolean qualified = false;
        if (!healthy) {
            hasHealthySince = false;
        } else {
            if (!hasHealthySince) {
                healthySinceMonotonicNs = evidence.monotonicAnchorNs();
                hasHealthySince = true;
            }
            qualified = config.stabilizationWindowMs() == 0
                    || elapsedMilliseconds(evidence.monotonicAnchorNs(), healthySinceMonotonicNs)
                            >= config.stabilizationWindowMs();
        }
        sample = new Sample(evidence, healthy, qualified);
        return current(evidence.monotonicAnchorNs());
    }

    /** Returns the conservative interval projected at a monotonic reading. */
    public synchronized TrustedUtcInterval current(final long monotonicNowNs) {
        return project(sample, monotonicNowNs);
    }

    private TrustedUtcInterval project(final Sample observed, final long monotonicNowNs) {
        if (observed == null) {
            return nullInterval();
        }
        final var evidence = observed.evidence();
        final long elapsedNs = elapsedNanoseconds(monotonicNowNs, evidence.monotonicAnchorNs());
        final long elapsedMs = Math.max(0, elapsedNs) / NANOS_PER_MILLISECOND;
        final long earliest = earliestAt(evidence, elapsedMs);
        final long latest = latestAt(evidence, elapsedMs);
        return new TrustedUtcInterval(
                earliest,
                latest,
                elapsedNs >= 0 && projectionQualified(observed, elapsedMs, earliest, latest),
                evidence);
    }

    private boolean withinCredentialLease(Sample observed, long now, long issuedAtLatestMs, long validUntilMs) {
        final var evidence = observed.evidence();
        final long elapsedNs = elapsedNanoseconds(now, evidence.monotonicAnchorNs());
        if (elapsedNs < 0) {
            return false;
        }
        final long elapsedMs = elapsedNs / NANOS_PER_MILLISECOND;
        final long earliest = earliestAt(evidence, elapsedMs);
        final long latest = latestAt(evidence, elapsedMs);
        return projectionQualified(observed, elapsedMs, earliest, latest)
                && earliest >= issuedAtLatestMs
                && latest < validUntilMs;
    }

    private boolean projectionQualified(Sample observed, long elapsedMs, long earliest, long latest) {
        return observed.qualified()
                && elapsedMs <= config.maxSampleAgeMs()
                && latest - earliest <= config.maxUncertaintyMs();
    }

    public static final class LocalTime {
        private final TrustedUtcClock clock;

        private LocalTime(TrustedUtcClock clock) {
            this.clock = clock;
        }

        public CredentialWindow beginCredentialAuthorization(long issuedAtLatestMs, long validUntilMs, long maxAgeNs) {
            if (issuedAtLatestMs < 0 || validUntilMs <= issuedAtLatestMs || maxAgeNs <= 0) {
                throw new IllegalArgumentException("invalid credential authorization bounds");
            }
            final var observed = clock.sample;
            final long start = System.nanoTime();
            return new CredentialWindow(
                    clock,
                    observed != null && clock.withinCredentialLease(observed, start, issuedAtLatestMs, validUntilMs)
                            ? observed
                            : null,
                    start,
                    issuedAtLatestMs,
                    validUntilMs,
                    maxAgeNs);
        }
    }

    /** A single attempt's local validation window. Any sample replacement closes the outstanding authorization. */
    public static final class CredentialWindow {
        private final TrustedUtcClock clock;
        private final Sample observed;
        private final long start, issuedAtLatestMs, validUntilMs, maxAgeNs;

        private CredentialWindow(
                TrustedUtcClock clock,
                Sample observed,
                long start,
                long issuedAtLatestMs,
                long validUntilMs,
                long maxAgeNs) {
            this.clock = clock;
            this.observed = observed;
            this.start = start;
            this.issuedAtLatestMs = issuedAtLatestMs;
            this.validUntilMs = validUntilMs;
            this.maxAgeNs = maxAgeNs;
        }

        /** Bounded and lock-free. Safe to call immediately before native library ownership. */
        public boolean allowsHandoff() {
            if (observed == null || clock.sample != observed) {
                return false;
            }
            final long now = System.nanoTime();
            final long age = elapsedNanoseconds(now, start);
            return age >= 0
                    && age < maxAgeNs
                    && clock.withinCredentialLease(observed, now, issuedAtLatestMs, validUntilMs)
                    && clock.sample == observed;
        }
    }

    public synchronized boolean isQualified(final long monotonicNowNs) {
        return current(monotonicNowNs).qualified();
    }

    /**
     * Captures the original clock's qualified projection for a native custody boundary. The process
     * must already hold the independent authority which approved this clock's samples. This token
     * proves continuity of this clock instance, not authenticity of a caller-provided time source.
     */
    public synchronized CustodyTime captureCustodyTime(final long monotonicNowNs) {
        final var interval = current(monotonicNowNs);
        if (!interval.qualified() || interval.latestEpochMs() == Long.MAX_VALUE) {
            throw new IllegalStateException("native custody requires the original qualified finite UTC clock");
        }
        return new CustodyTime(this, sampleRevision, monotonicNowNs, interval);
    }

    public static final class CustodyTime {
        private final TrustedUtcClock clock;
        private final long sampleRevision;
        private final long monotonicNs;
        private final TrustedUtcInterval interval;

        private CustodyTime(TrustedUtcClock clock, long sampleRevision, long monotonicNs, TrustedUtcInterval interval) {
            this.clock = clock;
            this.sampleRevision = sampleRevision;
            this.monotonicNs = monotonicNs;
            this.interval = interval;
        }

        public TrustedUtcInterval interval() {
            return interval;
        }

        /** A changed sample, qualification loss/recovery or monotonic regression cannot bridge custody. */
        public void requireContinuousTo(CustodyTime after) {
            Objects.requireNonNull(after);
            if (clock != after.clock
                    || sampleRevision != after.sampleRevision
                    || elapsedNanoseconds(after.monotonicNs, monotonicNs) < 0
                    || !interval.qualified()
                    || !after.interval.qualified()) {
                throw new IllegalStateException(
                        "native custody changed its original qualified UTC authority or sample");
            }
            synchronized (clock) {
                if (clock.sampleRevision != sampleRevision) {
                    throw new IllegalStateException("native custody clock sample changed before admission completed");
                }
            }
        }
    }

    public Config config() {
        return config;
    }

    private boolean intervalWithinBound(final TrustedUtcIntervalEvidence evidence) {
        final long rawWidth = evidence.latestEpochMs() - evidence.earliestEpochMs();
        final long divergenceWidth;
        try {
            divergenceWidth = Math.multiplyExact(config.maxWallMonotonicDivergenceMs(), 2L);
            return Math.addExact(rawWidth, divergenceWidth) <= config.maxUncertaintyMs();
        } catch (ArithmeticException overflow) {
            return false;
        }
    }

    private boolean sampleIsFreshAt(TrustedUtcIntervalEvidence prior, final long monotonicNowNs) {
        final long elapsedNs = elapsedNanoseconds(monotonicNowNs, prior.monotonicAnchorNs());
        return elapsedNs >= 0 && elapsedNs / NANOS_PER_MILLISECOND <= config.maxSampleAgeMs();
    }

    private boolean monotonicAndWallProgressIsConsistent(
            final TrustedUtcIntervalEvidence prior, final TrustedUtcIntervalEvidence next) {
        final long monotonicDeltaNs = elapsedNanoseconds(next.monotonicAnchorNs(), prior.monotonicAnchorNs());
        if (monotonicDeltaNs < 0) {
            return false;
        }
        if (monotonicDeltaNs == 0) {
            return prior.equals(next);
        }
        final long priorMidpoint = midpoint(prior.earliestEpochMs(), prior.latestEpochMs());
        final long nextMidpoint = midpoint(next.earliestEpochMs(), next.latestEpochMs());
        final long wallDelta;
        try {
            wallDelta = Math.subtractExact(nextMidpoint, priorMidpoint);
        } catch (ArithmeticException overflow) {
            return false;
        }
        final long monotonicDeltaMs = monotonicDeltaNs / NANOS_PER_MILLISECOND;
        final long divergence;
        try {
            divergence = Math.subtractExact(wallDelta, monotonicDeltaMs);
        } catch (ArithmeticException overflow) {
            return false;
        }
        return divergence <= config.maxWallMonotonicDivergenceMs()
                && divergence >= -config.maxWallMonotonicDivergenceMs();
    }

    private long earliestAt(TrustedUtcIntervalEvidence evidence, long elapsedMs) {
        return subtractFloor(
                addSaturating(evidence.earliestEpochMs(), elapsedMs), config.maxWallMonotonicDivergenceMs());
    }

    private long latestAt(TrustedUtcIntervalEvidence evidence, long elapsedMs) {
        return addSaturating(addSaturating(evidence.latestEpochMs(), elapsedMs), config.maxWallMonotonicDivergenceMs());
    }

    private TrustedUtcInterval nullInterval() {
        final TrustedUtcIntervalEvidence empty = new TrustedUtcIntervalEvidence(
                0,
                0,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                new byte[] {1},
                0,
                0,
                0,
                new byte[TrustedUtcIntervalEvidence.HASH_LENGTH],
                0,
                new byte[0]);
        return new TrustedUtcInterval(0, 0, false, empty);
    }

    private static long elapsedNanoseconds(final long current, final long prior) {
        try {
            return Math.subtractExact(current, prior);
        } catch (ArithmeticException overflow) {
            return -1;
        }
    }

    private static long elapsedMilliseconds(final long current, final long prior) {
        final long elapsedNs = elapsedNanoseconds(current, prior);
        return elapsedNs < 0 ? 0 : elapsedNs / NANOS_PER_MILLISECOND;
    }

    private static long midpoint(final long lower, final long upper) {
        return lower + (upper - lower) / 2;
    }

    private static long addSaturating(final long value, final long amount) {
        return value > Long.MAX_VALUE - amount ? Long.MAX_VALUE : value + amount;
    }

    private static long subtractFloor(final long value, final long amount) {
        return value <= amount ? 0 : value - amount;
    }

    /** Required Worker clock safety bounds; values are deliberately not defaulted by the current design. */
    public record Config(
            long maxUncertaintyMs, long maxSampleAgeMs, long maxWallMonotonicDivergenceMs, long stabilizationWindowMs) {
        public Config {
            if (maxUncertaintyMs < 0
                    || maxSampleAgeMs <= 0
                    || maxWallMonotonicDivergenceMs < 0
                    || stabilizationWindowMs < 0) {
                throw new IllegalArgumentException("invalid trusted UTC clock bounds");
            }
            try {
                if (Math.multiplyExact(maxWallMonotonicDivergenceMs, 2L) > maxUncertaintyMs) {
                    throw new IllegalArgumentException("trusted UTC uncertainty must cover wall/monotonic divergence");
                }
            } catch (ArithmeticException overflow) {
                throw new IllegalArgumentException("trusted UTC divergence bound overflows", overflow);
            }
        }
    }
}
