package com.nereusstream.delay.runtime;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.protocol.TrustedUtcIntervalEvidence;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;

class TrustedUtcClockTest {
    @Test
    void requiresHealthyStabilizationBeforeOpeningTimingGate() {
        final TrustedUtcClock clock = new TrustedUtcClock(new TrustedUtcClock.Config(20, 1_000, 0, 100));

        assertFalse(clock.observe(evidence(1_000, 1_005, 0)).qualified());
        final TrustedUtcInterval qualified = clock.observe(evidence(1_100, 1_105, 100_000_000));

        assertTrue(qualified.qualified());
        assertTrue(qualified.provesDue(1_100));
        assertTrue(qualified.provesBeforeExpiry(1_106));
        assertFalse(qualified.provesBeforeExpiry(1_105));
    }

    @Test
    void wideSampleAndWallClockStepCloseGateUntilFreshHealthySample() {
        final TrustedUtcClock clock = new TrustedUtcClock(new TrustedUtcClock.Config(10, 1_000, 5, 0));

        assertFalse(clock.observe(evidence(1_000, 1_020, 0)).qualified());
        assertTrue(clock.observe(evidence(1_000, 1_000, 0)).qualified());
        assertFalse(clock.observe(evidence(5_000, 5_000, 1_000_000_000)).qualified());
        assertTrue(clock.observe(evidence(6_000, 6_000, 2_000_000_000)).qualified());
    }

    @Test
    void staleOrRegressingMonotonicReadCannotProveTimingBoundary() {
        final TrustedUtcClock clock = new TrustedUtcClock(new TrustedUtcClock.Config(20, 50, 0, 0));
        clock.observe(evidence(1_000, 1_000, 1_000_000_000));

        assertFalse(clock.current(900_000_000).qualified());
        assertFalse(clock.current(1_051_000_000).qualified());
    }

    @Test
    void projectedIntervalWidensConservativelyWithConfiguredDivergence() {
        final TrustedUtcClock clock = new TrustedUtcClock(new TrustedUtcClock.Config(20, 1_000, 5, 0));
        clock.observe(evidence(1_000, 1_000, 0));

        final TrustedUtcInterval current = clock.current(100_000_000);

        assertTrue(current.qualified());
        assertTrue(current.earliestEpochMs() <= 1_100);
        assertTrue(current.latestEpochMs() >= 1_100);
        assertTrue(current.allowsAdmission(current.earliestEpochMs(), current.latestEpochMs() + 1));
    }

    @Test
    void dueProofNeverUsesTheLatestEdgeToAdmitEarly() {
        final TrustedUtcIntervalEvidence sample = evidence(999, 1_005, 0);
        final TrustedUtcInterval beforeBoundary = new TrustedUtcInterval(999, 1_005, true, sample);
        final TrustedUtcInterval atBoundary = new TrustedUtcInterval(1_000, 1_005, true, sample);

        assertFalse(beforeBoundary.provesDue(1_000));
        assertTrue(atBoundary.provesDue(1_000));
    }

    @Test
    void uncertaintyBudgetIncludesBothDivergenceSides() {
        assertThrows(IllegalArgumentException.class, () -> new TrustedUtcClock.Config(9, 1_000, 5, 0));

        final TrustedUtcClock clock = new TrustedUtcClock(new TrustedUtcClock.Config(10, 1_000, 5, 0));
        assertFalse(clock.observe(evidence(1_000, 1_001, 0)).qualified());
    }

    @Test
    void localCredentialAuthorizationRequiresTheSameQualifiedSample() {
        final var clock = TrustedUtcClock.forProcessMonotonicTime(new TrustedUtcClock.Config(10, 10_000, 0, 0));
        final var time = clock.localTime();
        final long maxAgeNs = TimeUnit.SECONDS.toNanos(5);
        assertFalse(time.beginCredentialAuthorization(1_000, 6_000, maxAgeNs).allowsHandoff());

        final var sample = evidence(1_000, 1_000, System.nanoTime());
        assertTrue(clock.observe(sample).qualified());
        final var original = time.beginCredentialAuthorization(1_000, 6_000, maxAgeNs);
        assertTrue(original.allowsHandoff());

        assertTrue(clock.observe(sample).qualified());
        assertFalse(original.allowsHandoff());
        final var renewed = time.beginCredentialAuthorization(1_000, 6_000, maxAgeNs);
        assertTrue(renewed.allowsHandoff());

        assertFalse(clock.observe(evidence(1_000, 1_011, sample.monotonicAnchorNs()))
                .qualified());
        assertFalse(renewed.allowsHandoff());
        assertFalse(time.beginCredentialAuthorization(1_000, 6_000, maxAgeNs).allowsHandoff());
    }

    private static TrustedUtcIntervalEvidence evidence(
            final long earliest, final long latest, final long monotonicAnchorNs) {
        return new TrustedUtcIntervalEvidence(
                earliest,
                latest,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                new byte[] {1},
                1,
                1,
                monotonicAnchorNs,
                new byte[TrustedUtcIntervalEvidence.HASH_LENGTH],
                0,
                new byte[0]);
    }
}
