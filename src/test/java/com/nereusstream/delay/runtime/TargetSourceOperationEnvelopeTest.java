package com.nereusstream.delay.runtime;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.ownership.TargetSourceAuthorityPreparation;
import com.nereusstream.delay.protocol.CommandCodec;
import com.nereusstream.delay.protocol.CommandId;
import com.nereusstream.delay.protocol.CommandType;
import com.nereusstream.delay.protocol.DelayMessageId;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.RouteIncarnation;
import com.nereusstream.delay.protocol.SelfRoutingId;
import com.nereusstream.delay.protocol.ShardId;
import com.nereusstream.delay.protocol.ShardLogFrame;
import com.nereusstream.delay.protocol.TargetMigrationArchiveSourceFrame;
import com.nereusstream.delay.runtime.TargetSourceOperationEnvelope.Reads;
import com.nereusstream.delay.runtime.TargetSourceOperationEnvelope.Row;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class TargetSourceOperationEnvelopeTest {
    private static final Duration CALCULATION_TIMEOUT = Duration.ofSeconds(5);

    @Test
    void basicCalculationTerminatesButFixedTermsDoNotQualifySourceService() {
        final var fixed = assertTimeoutPreemptively(CALCULATION_TIMEOUT, TargetSourceOperationEnvelope::basic);

        assertTrue(fixed.readRecords() > 0);
        assertTrue(fixed.writeRecords() > 0);
        assertTrue(fixed.fixedReadBytes() > 0);
        assertTrue(fixed.fixedWriteBytes() > 0);
        assertEquals(fixed.fixedReadBytes(), fixed.readBytes());
        assertEquals(fixed.fixedWriteBytes(), fixed.writeBytes());
        assertTrue(fixed.requiresSourceFrameQualification());
        assertFalse(fixed.includes(fixed));
        assertThrows(TargetSourceAuthorityPreparation.InputUnavailable.class, fixed::allocatedBytes);
        assertThrows(TargetSourceAuthorityPreparation.InputUnavailable.class, fixed::retainedBytes);
        assertThrows(TargetSourceAuthorityPreparation.InputUnavailable.class, fixed::maximumFrameBytes);

        final var covering = fixed.covering(fixed);
        assertEquals(fixed.readRecords(), covering.readRecords());
        assertEquals(fixed.fixedReadBytes(), covering.fixedReadBytes());
        assertEquals(fixed.writeRecords(), covering.writeRecords());
        assertEquals(fixed.fixedWriteBytes(), covering.fixedWriteBytes());
        assertEquals(fixed.fixedRetainedBytes(), covering.fixedRetainedBytes());
        assertEquals(fixed.fixedMaximumFrameBytes(), covering.fixedMaximumFrameBytes());
        assertTrue(covering.requiresSourceFrameQualification());
        assertFalse(covering.includes(fixed));
        assertFalse(fixed.includes(covering));
        assertThrows(TargetSourceAuthorityPreparation.InputUnavailable.class, covering::retainedBytes);
    }

    @Test
    void payloadEditsExcludeOnlyProvenUnreleasedTransitions() throws ReflectiveOperationException {
        // Inspect the calculated branches: the public maximum can hide a missing history allowance.
        final var envelope = TargetSourceOperationEnvelope.class;
        final var capabilities = Class.forName(envelope.getName() + "$Capabilities");
        final var constructor = capabilities.getDeclaredConstructor();
        constructor.setAccessible(true);
        final var defaults = constructor.newInstance();
        final var commandFamilies = envelope.getDeclaredMethod("commandFamilies", capabilities);
        commandFamilies.setAccessible(true);
        final var plans = new HashMap<String, Object>();
        for (var plan : (List<?>) commandFamilies.invoke(null, defaults)) {
            plans.put((String) member(plan, "source"), plan);
        }

        final var payloadRows = plans.keySet().stream()
                .filter(label -> label.startsWith("command/commit/PAYLOAD") && label.endsWith("/1/no-sample"))
                .map(label -> label.split("/")[2])
                .toList();
        assertEquals(2, payloadRows.size());
        for (String payload : payloadRows) {
            assertEquals(0, historyReads(plans.get("command/commit/" + payload + "/1/no-sample"), defaults));
            assertEquals(
                    0,
                    historyReads(
                            plans.get("command/commit/" + payload + "/1/retained-other-barrier/no-sample"), defaults));
            // OBJECT proof reads its RELEASED history and the matching history of its first decision.
            assertEquals(
                    2,
                    historyReads(
                            plans.get("command/commit-existing-reservation-result/" + payload + "/no-sample"),
                            defaults));
            final var unchanged = plans.get("command/reservation-unchanged/" + payload + "/no-sample");
            assertEquals(2, historyReads(unchanged, defaults));
            assertEquals(4, countReads(planReads(unchanged, defaults), "TOTAL"));
        }
        for (String payload : payloadRows) {
            for (String path : List.of(
                    "command/cancel-reservation/" + payload + "/no-sample",
                    "command/cancel/" + payload + "/1/true/true/no-sample",
                    "command/cancel/" + payload + "/1/false/true/retained-other-barrier/no-sample",
                    "expiry/current/" + payload + "/1/true/true",
                    "expiry/retained-other-barrier/" + payload + "/true")) {
                assertEquals(0, historyReads(plans.get(path), defaults), path);
                assertTrue(countReads(planReads(plans.get(path), defaults), "DESCRIPTOR") > 0, path);
            }
            final var conflict =
                    planReads(plans.get("command/ingress-identity-conflict/" + payload + "/no-sample"), defaults);
            assertTrue(countReads(conflict, "HISTORY") >= 1);
            assertEquals(4, countReads(conflict, "TOTAL"));
            assertEquals(1, countReads(conflict, "RESERVATION"));
            assertTrue(countReads(conflict, "MESSAGE") > 0);
        }
        for (String path : List.of("schedule", "prepare")) {
            for (String outcome : List.of("/no-sample", "/quota-rejected/no-sample")) {
                final var plan = plans.get("command/" + path + "/0/false/false" + outcome);
                assertEquals(0, historyReads(plan, defaults));
            }
        }
        final var registration = plans.get("command/registration-closed/no-sample");
        final var closed = planReads(registration, defaults);
        assertTrue(countReads(closed, "HISTORY") >= 2);
        final var branches = (Object[]) ((List<?>) member(member(registration, "direct"), "alternatives")).getFirst();
        boolean draining = false, retired = false;
        for (var branch : branches) {
            if (misses(branch, "DESCRIPTOR") == 0) {
                draining |= countReads(branch, "ACTIVATION") > 0 && countReads(branch, "HISTORY") > 0;
            } else if (countReads(branch, "COUNTER") > 1) {
                retired |= countReads(branch, "HISTORY") >= 2 && countReads(branch, "POSITION") >= 2;
            }
        }
        assertTrue(draining && retired);
        assertEquals(0, countReads(closed, "TOTAL"));
        assertEquals(0, countReads(closed, "QUEUE"));
    }

    @Test
    void genericPayloadEditsAndActualReleaseStillBudgetHistory() throws ReflectiveOperationException {
        final var type = Class.forName(TargetSourceOperationEnvelope.class.getName() + "$Capabilities");
        final var constructor = type.getDeclaredConstructor();
        constructor.setAccessible(true);
        final var c = constructor.newInstance();
        final var generation = type.getDeclaredField("generation");
        generation.setAccessible(true);
        generation.setInt(c, 11);
        final var plans = plans(c, "commandFamilies", "retirementFamilies", "attemptFamilies");
        for (String label : List.of(
                "self-contained INLINE release",
                "OBJECT confirmed release",
                "uncommitted OBJECT confirmed release",
                "outcome-definitive-0-strict-false-transport-0-recovery-false")) {
            final var plan = plans.get(label);
            assertTrue(historyReads(plan, c) > countReads(member(plan, "direct"), "HISTORY"), label);
        }
        for (String label : List.of(
                "command/released-current/PAYLOAD/no-sample",
                "command/ingress-identity-conflict/PAYLOAD/no-sample",
                "command/reservation-unchanged/PAYLOAD/no-sample",
                "command/commit-existing-reservation-result/PAYLOAD/no-sample")) {
            assertTrue(historyReads(plans.get(label), c) >= 3, label);
        }
    }

    @Test
    void sourceFrontiersAndGrantChecksFollowTheActualAccountingPasses() throws ReflectiveOperationException {
        final var envelope = TargetSourceOperationEnvelope.class;
        final var type = Class.forName(envelope.getName() + "$Capabilities");
        final var constructor = type.getDeclaredConstructor();
        constructor.setAccessible(true);
        final var capabilities = constructor.newInstance();
        final var slo = type.getDeclaredField("slo");
        slo.setAccessible(true);
        slo.setBoolean(capabilities, true);
        final var plans =
                plans(capabilities, "commandFamilies", "attemptFamilies", "sourceReplayFamilies", "controlFamilies");
        // One sequence to stamp each projection, one frontier pair for its Delta, an independent pair
        // per grant check and one pair on the final backend.prepare. A probe has no accounting pass.
        for (var label : List.of("command/later-logical-replay", "source/time-fence/true")) {
            final var reads = planReads(plans.get(label), capabilities);
            assertEquals(3, countReads(reads, "STORE_SEQUENCE"), label);
            assertEquals(2, countReads(reads, "STORE_SOURCE"), label);
            assertEquals(0, countReads(reads, "GRANT"), label);
        }
        final var probe = planReads(plans.get("source/same-system-position"), capabilities);
        assertEquals(0, countReads(probe, "STORE_SEQUENCE") + countReads(probe, "STORE_SOURCE"));
        final var bootstrap = planReads(plans.get("control/root-bootstrap-with-initial"), capabilities);
        assertEquals(0, countReads(bootstrap, "STORE_SOURCE") + countReads(bootstrap, "STORE_SEQUENCE"));
        assertEquals(6, misses(bootstrap, "STORE_SEQUENCE"));
        assertEquals(5, misses(bootstrap, "STORE_SOURCE"));

        // Include the independent replay probe and business decision before the first accounting pass.
        final var unchanged = planReads(plans.get("expiry/rejected-or-unchanged"), capabilities);
        assertEquals(5, countReads(unchanged, "STORE_SOURCE"));
        assertEquals(4, countReads(unchanged, "STORE_SEQUENCE"));
        assertEquals(0, countReads(unchanged, "GRANT"));
        assertEquals(0, countReads(unchanged, "TOTAL"));
        assertFrontier(plans, capabilities, "expiry/current/PAYLOAD/1/true/true", 6, 5);
        assertFrontier(plans, capabilities, "command/terminal-current/PAYLOAD/no-sample", 6, 6);
        assertFrontier(plans, capabilities, "command/commit-existing-reservation-result/PAYLOAD/no-sample", 15, 6);
        assertFrontier(
                plans,
                capabilities,
                "command/commit-strict-rejected-after-reservation-projection/PAYLOAD/no-sample",
                7,
                6);
        for (var label : List.of(
                "admission-1-strict-false-new-artifacts-0",
                "outcome-unknown-0-strict-false",
                "outcome-definitive-0-strict-false-transport-0-recovery-false")) {
            final var reads = planReads(plans.get(label), capabilities);
            assertEquals(4, countReads(reads, "STORE_SEQUENCE"), label);
            assertEquals(3, countReads(reads, "STORE_SOURCE"), label);
            assertEquals(4, countReads(reads, "TOTAL"), label);
        }
        final var resolution = "resolution-0-strict-false-transport-0-recovery-false";
        assertFrontier(plans, capabilities, resolution, 6, 5);
        final var resolved = planReads(plans.get(resolution), capabilities);
        assertEquals(3, countReads(resolved, "CURSORS"));
        assertEquals(2, countReads(resolved, "FENCE"));
        final var root = planReads(plans.get("command/rejected-or-not-found/no-sample"), capabilities);
        assertEquals(1, countReads(root, "GRANT"));
        assertEquals(0, countReads(root, "TOTAL"));
        final var sampled = planReads(plans.get("command/schedule/0/false/false/samples-2"), capabilities);
        assertEquals(9, countReads(sampled, "STORE_SEQUENCE"));
        assertEquals(13, countReads(sampled, "STORE_SOURCE"));
        assertEquals(0, countReads(sampled, "HISTORY"));
        final var rejected =
                planReads(plans.get("command/schedule/0/false/false/quota-rejected/samples-1"), capabilities);
        assertEquals(14, countReads(rejected, "STORE_SEQUENCE"));
        assertEquals(15, countReads(rejected, "STORE_SOURCE"));
        assertEquals(0, countReads(rejected, "HISTORY"));
        // The two result-only passes after hard rejection never acquire another Target grant.
        final var noSample =
                planReads(plans.get("command/schedule/0/false/false/quota-rejected/no-sample"), capabilities);
        assertEquals(1, countReads(rejected, "GRANT") - countReads(noSample, "GRANT"));

        final var scoped = type.getDeclaredField("scoped");
        scoped.setAccessible(true);
        scoped.setBoolean(capabilities, true);
        final var paid = plans(capabilities, "commandFamilies");
        for (String label : List.of(
                "command/schedule/0/false/false/samples-2",
                "command/schedule/0/false/false/quota-rejected/samples-1")) {
            final var unscopedReads = label.endsWith("samples-2") ? sampled : rejected;
            final var paidReads = planReads(paid.get(label), capabilities);
            // One append and one settlement regardless of how many samples are appended together.
            assertEquals(4, countReads(paidReads, "STORE_SOURCE") - countReads(unscopedReads, "STORE_SOURCE"));
            assertEquals(2, countReads(paidReads, "STORE_SEQUENCE") - countReads(unscopedReads, "STORE_SEQUENCE"));
            assertEquals(3, countReads(paidReads, "AGGREGATE") - countReads(unscopedReads, "AGGREGATE"));
        }
    }

    @Test
    void onlyAProtocolEnlargementReservesASecondPreparationAndNeverASecondWrite() throws ReflectiveOperationException {
        // Exercise the arithmetic with a frame size. No contract, authorization or Store is manufactured.
        final var type = Class.forName(TargetSourceOperationEnvelope.class.getName() + "$Capabilities");
        final var constructor = type.getDeclaredConstructor();
        constructor.setAccessible(true);
        final var maximum = type.getDeclaredField("sourceFrameBytes");
        final var migration = type.getDeclaredField("migration");
        maximum.setAccessible(true);
        migration.setAccessible(true);
        for (boolean migrated : List.of(false, true)) {
            final var c = constructor.newInstance();
            migration.setBoolean(c, migrated);
            final var plans = plans(c, "controlFamilies", "migrationFamilies", "sourceReplayFamilies");
            final var activation = plans.get("control/protocol-activate");
            final var fixed = planCost(activation, c);
            final var rejected = plans.get("control/protocol-rejected");
            final var rejectedFixed = planReads(rejected, c);
            maximum.setLong(c, 4096);
            final var combined = planCost(activation, c);
            final var reads = member(combined, "reads");
            // Each round checks service twice, selector binding twice, and the Root pair once.
            // 3 Source + 1 sequence for the decision, 1 + 2 for assembly and 13 + 1 for service.
            // The second round alone reaches the backend's final frontier pair and write.
            assertEquals(2 * (3 + 1 + 13) + 1, countReads(reads, "STORE_SOURCE"));
            assertEquals(2 * (1 + 2 + 1) + 1, countReads(reads, "STORE_SEQUENCE"));
            assertEquals(2 * 3, countReads(reads, "FENCE"));
            assertEquals(member(fixed, "writeRecords"), member(combined, "writeRecords"));
            assertEquals(member(fixed, "writeBytes"), member(combined, "writeBytes"));
            assertEquals(
                    countReads(rejectedFixed, "STORE_SOURCE") + 4, countReads(planReads(rejected, c), "STORE_SOURCE"));
            assertEquals(0, countReads(planReads(plans.get("control/root-bootstrap-with-initial"), c), "STORE_SOURCE"));
            assertEquals(0, countReads(planReads(plans.get("source/same-system-position"), c), "STORE_SOURCE"));
            if (migrated) {
                assertEquals(2, countReads(planReads(plans.get("migration/A/2"), c), "STORE_SOURCE"));
            }
        }
    }

    private static Map<String, Object> plans(Object capabilities, String... families)
            throws ReflectiveOperationException {
        final var plans = new HashMap<String, Object>();
        for (var name : families) {
            final var family = TargetSourceOperationEnvelope.class.getDeclaredMethod(name, capabilities.getClass());
            family.setAccessible(true);
            for (var plan : (List<?>) family.invoke(null, capabilities)) {
                plans.put((String) member(plan, "source"), plan);
            }
        }
        return plans;
    }

    private static void assertFrontier(
            Map<String, Object> plans, Object capabilities, String label, long sources, long sequences)
            throws ReflectiveOperationException {
        final var reads = planReads(plans.get(label), capabilities);
        assertEquals(sources, countReads(reads, "STORE_SOURCE"), label);
        assertEquals(sequences, countReads(reads, "STORE_SEQUENCE"), label);
        assertEquals(4, countReads(reads, "TOTAL"), label);
    }

    private static long misses(Object reads, String name) throws ReflectiveOperationException {
        final var rows = (Map<?, ?>) member(reads, "rows");
        return ((long[]) rows.get(TargetSourceOperationEnvelope.Row.valueOf(name)))[0];
    }

    @Test
    void importedReservationCommandsShareTheBindingProofAcrossProjections() throws ReflectiveOperationException {
        final var ordinary = directReads("commandFamilies", false);
        final var migrated = directReads("commandFamilies", true);
        for (var path : List.of(
                "command/commit/PAYLOAD/1/no-sample",
                "command/commit/PAYLOAD_V1/1/retained-other-barrier/no-sample",
                "command/commit-strict-rejected-after-reservation-projection/PAYLOAD/no-sample",
                "command/commit-existing-reservation-result/PAYLOAD/no-sample",
                "command/cancel-reservation/PAYLOAD/no-sample",
                "command/reservation-unchanged/PAYLOAD_V1/no-sample")) {
            final var reads = migrated.get(path);
            final var base = ordinary.get(path);
            assertEquals(25, records(reads) - records(base), path);
            assertEquals(1, countReads(reads, "MIGRATION"), path);
            assertEquals(1, countReads(reads, "MIGRATION_PREFIX"), path);
            assertEquals(2, countReads(reads, "BINDING"), path);
            assertEquals(10, countReads(reads, "MIGRATION_ORIGIN"), path);
            assertEquals(4, countReads(reads, "RESERVATION") - countReads(base, "RESERVATION"), path);
            final boolean releasedHistory = path.startsWith("command/commit-existing-reservation-result/")
                    || path.startsWith("command/reservation-unchanged/");
            assertEquals(releasedHistory ? 2 : 0, countReads(reads, "HISTORY"), path);
            assertEquals(releasedHistory ? 7 : 6, countReads(base, "AGGREGATE"), path);
            assertEquals(2, countReads(reads, "AGGREGATE") - countReads(base, "AGGREGATE"), path);
        }
    }

    @Test
    void importedCancellationBudgetsTheAllocationAndPrefixProofEvenForAnExistingTerminal() throws Exception {
        final var envelope = TargetSourceOperationEnvelope.class;
        final var type = Class.forName(envelope.getName() + "$Capabilities");
        final var constructor = type.getDeclaredConstructor();
        constructor.setAccessible(true);
        final var migration = type.getDeclaredField("migration");
        migration.setAccessible(true);
        final var capabilities = constructor.newInstance();
        migration.setBoolean(capabilities, true);
        final var families = envelope.getDeclaredMethod("commandFamilies", type);
        families.setAccessible(true);
        final var plans = new HashMap<String, Object>();
        for (var plan : (List<?>) families.invoke(null, capabilities)) {
            plans.put((String) member(plan, "source"), member(plan, "direct"));
        }
        for (String path : List.of(
                "command/cancel/PAYLOAD/0/false/true/no-sample", "command/terminal-current/PAYLOAD/no-sample")) {
            final var reads = plans.get(path);
            // The payload attribution and the drain proof each join five origins. The payer adds one.
            assertTrue(countReads(reads, "MIGRATION_ORIGIN") >= 11);
            assertTrue(countReads(reads, "MIGRATION_PREFIX") >= 1);
            assertTrue(countReads(reads, "AGGREGATE") >= 2);
        }
    }

    @Test
    void nativeAdmissionBudgetsItsConsumedClaimActivationRecord() throws ReflectiveOperationException {
        final var envelope = TargetSourceOperationEnvelope.class;
        final var capabilities = Class.forName(envelope.getName() + "$Capabilities");
        final var constructor = capabilities.getDeclaredConstructor();
        constructor.setAccessible(true);
        final var defaults = constructor.newInstance();
        final var admission =
                envelope.getDeclaredMethod("attemptAdmission", capabilities, int.class, boolean.class, int.class);
        admission.setAccessible(true);
        final var plan = admission.invoke(null, defaults, 2, false, 0);
        final var nativeClaim = plan.getClass().getDeclaredField("nativeClaim");
        nativeClaim.setAccessible(true);
        assertTrue(nativeClaim.getBoolean(plan));
        final var withClaim = planReads(plan, defaults);
        nativeClaim.setBoolean(plan, false);
        final var withoutClaim = planReads(plan, defaults);
        assertEquals(1, countReads(withClaim, "NATIVE_CONTROL") - countReads(withoutClaim, "NATIVE_CONTROL"));
        assertEquals(0, countReads(withClaim, "NATIVE_SNAPSHOT"));
    }

    @Test
    void expiryVerifiesTheImportedPayerOnceEvenWhenTheQueuePreventsExpiry() throws ReflectiveOperationException {
        final var ordinary = directReads("commandFamilies", false);
        final var migrated = directReads("commandFamilies", true);
        for (var path : List.of(
                "expiry/current/PAYLOAD/1/true/true",
                "expiry/retained-other-barrier/PAYLOAD/false",
                "expiry/rejected-or-unchanged")) {
            final var reads = migrated.get(path);
            assertEquals(17, records(reads) - records(ordinary.get(path)), path);
            assertEquals(6, countReads(reads, "MIGRATION_ORIGIN"), path);
            assertEquals(1, countReads(reads, "MIGRATION_PREFIX"), path);
            assertEquals(2, countReads(reads, "BINDING"), path);
            // Even unchanged decisions return a MessageStore projection for final preservation.
            assertEquals(6, countReads(reads, "AGGREGATE"), path);
        }
        final var unchanged = migrated.get("expiry/rejected-or-unchanged");
        assertEquals(1, countReads(unchanged, "PAYLOAD"));
        assertEquals(2, countReads(unchanged, "DESCRIPTOR"));
        assertEquals(1, countReads(unchanged, "QUEUE"));
        assertEquals(0, countReads(unchanged, "CLAIM"));
        assertEquals(0, countReads(migrated.get("expiry/later-logical-replay"), "MIGRATION_ORIGIN"));
    }

    @Test
    void importedOrdinaryAttemptsPayForTheOriginalPayerAndCurrentAdmissionProof() throws ReflectiveOperationException {
        final var ordinary = directReads("attemptFamilies", false);
        final var migrated = directReads("attemptFamilies", true);
        final String admission = "admission-1-strict-false-new-artifacts-0";
        assertEquals(6, countReads(migrated.get(admission), "MIGRATION_ORIGIN"));
        assertEquals(1, countReads(migrated.get(admission), "MIGRATION_PREFIX"));
        assertEquals(17, records(migrated.get(admission)) - records(ordinary.get(admission)));
        for (int transport : List.of(2, 3)) {
            final var reads = migrated.get("admission-" + transport + "-strict-false-new-artifacts-0");
            assertEquals(5, countReads(reads, "MIGRATION_ORIGIN"));
        }

        for (int phase : List.of(0, 1, 2)) {
            final var definitive = "outcome-definitive-" + phase + "-strict-false-transport-0-recovery-false";
            final var unknown = "outcome-unknown-" + phase + "-strict-false";
            // Binding proof, Admission POS/root and Target descriptor. UNKNOWN also reads the v2 owner
            // and both aggregate frontiers.
            assertEquals(21, records(migrated.get(definitive)) - records(ordinary.get(definitive)));
            assertEquals(24, records(migrated.get(unknown)) - records(ordinary.get(unknown)));
            assertEquals(2, countReads(migrated.get(definitive), "POSITION"));
            assertEquals(6, countReads(migrated.get(unknown), "MIGRATION_ORIGIN"));
        }
        final var legacy = directReads("attemptFamilies", true, false);
        for (int phase : List.of(0, 2, 4, 5)) {
            final var path = "resolution-" + phase + "-strict-false-transport-0-recovery-false";
            final var reads = migrated.get(path);
            assertEquals(phase == 2 ? 21 : 20, records(reads) - records(ordinary.get(path)), path);
            assertEquals(6, countReads(reads, "MIGRATION_ORIGIN"), path);
            assertEquals(1, countReads(reads, "MIGRATION_PREFIX"), path);
            assertEquals(3, countReads(reads, "POSITION"), path);
            // Both A1 and A2 may still encounter a protected v1 event. Eight actual permit checks
            // cover owner retention and the accounting recheck, independent of the imported payer.
            for (var input : List.of(reads, legacy.get(path))) {
                assertEquals(phase == 2 ? 32 : 30, countReads(input, "AGGREGATE"), path);
                assertTrue(countReads(input, "PAYLOAD_V1") >= 8, path);
                assertEquals(2, countReads(input, "MIGRATION_GUARD"), path);
                assertEquals(6, countReads(input, "MIGRATION_ORIGIN"), path);
            }
        }
        for (var path : List.of(
                "admission-0-strict-false-new-artifacts-0",
                "outcome-unknown-3-strict-false",
                "outcome-definitive-3-strict-false-transport-0-recovery-false",
                "outcome-definitive-0-strict-false-transport-1-recovery-false",
                "outcome-definitive-0-strict-false-transport-2-recovery-false",
                "resolution-1-strict-false-transport-0-recovery-false",
                "resolution-3-strict-false-transport-0-recovery-false",
                "resolution-6-strict-false-transport-0-recovery-false",
                "resolution-7-strict-false-transport-0-recovery-false",
                "resolution-8-strict-false-transport-0-recovery-false",
                "resolution-0-strict-false-transport-1-recovery-false",
                "resolution-0-strict-false-transport-2-recovery-false")) {
            assertEquals(0, countReads(migrated.get(path), "MIGRATION_ORIGIN"), path);
        }
    }

    private static Map<String, Object> directReads(String name, boolean migrated) throws ReflectiveOperationException {
        return directReads(name, migrated, true);
    }

    private static Map<String, Object> directReads(String name, boolean migrated, boolean payloadV2)
            throws ReflectiveOperationException {
        final var envelope = TargetSourceOperationEnvelope.class;
        final var type = Class.forName(envelope.getName() + "$Capabilities");
        final var constructor = type.getDeclaredConstructor();
        constructor.setAccessible(true);
        final var capabilities = constructor.newInstance();
        final var migration = type.getDeclaredField("migration");
        migration.setAccessible(true);
        migration.setBoolean(capabilities, migrated);
        final var summary = type.getDeclaredField("payloadV2");
        summary.setAccessible(true);
        summary.setBoolean(capabilities, payloadV2);
        final var families = envelope.getDeclaredMethod(name, type);
        families.setAccessible(true);
        final var plans = new HashMap<String, Object>();
        for (var plan : (List<?>) families.invoke(null, capabilities)) {
            plans.put((String) member(plan, "source"), member(plan, "direct"));
        }
        return plans;
    }

    private static long records(Object reads) throws ReflectiveOperationException {
        final var records = reads.getClass().getDeclaredMethod("records");
        records.setAccessible(true);
        return (long) records.invoke(reads);
    }

    private static long historyReads(Object plan, Object capabilities) throws ReflectiveOperationException {
        return countReads(planReads(plan, capabilities), "HISTORY");
    }

    private static Object planReads(Object plan, Object capabilities) throws ReflectiveOperationException {
        return member(planCost(plan, capabilities), "reads");
    }

    private static Object planCost(Object plan, Object capabilities) throws ReflectiveOperationException {
        final var envelope = TargetSourceOperationEnvelope.class;
        final var costs = Class.forName(envelope.getName() + "$ReadCosts");
        final var constructor = costs.getDeclaredConstructor(long.class);
        constructor.setAccessible(true);
        final var planCost = envelope.getDeclaredMethod("planCost", plan.getClass(), capabilities.getClass(), costs);
        planCost.setAccessible(true);
        final long frame = Math.max(0, (long) member(capabilities, "sourceFrameBytes"));
        return planCost.invoke(null, plan, capabilities, constructor.newInstance(frame));
    }

    private static long countReads(Object reads, String rowName) throws ReflectiveOperationException {
        long total = 0;
        for (var row : ((Map<?, ?>) member(reads, "rows")).entrySet()) {
            if (rowName.equals(((Enum<?>) row.getKey()).name())) {
                total = ((long[]) row.getValue())[1];
            }
        }
        for (var alternatives : (List<?>) member(reads, "alternatives")) {
            long maximum = 0;
            for (var choice : (Object[]) alternatives) {
                maximum = Math.max(maximum, countReads(choice, rowName));
            }
            total = Math.addExact(total, maximum);
        }
        return total;
    }

    private static Object member(Object receiver, String name) throws ReflectiveOperationException {
        final var field = receiver.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(receiver);
    }

    @Test
    void repeatedChoicesChargeEveryOccurrenceAndRecomputeForNewInput() {
        final var archive = new Reads().add(Row.ARCHIVE_ROW, 1);
        final var choice = Reads.either(archive, new Reads().add(Row.STORE_SEQUENCE, 2));
        final var other = Reads.either(new Reads().add(Row.FENCE, 3), new Reads());
        final var all = new Reads().add(choice).add(choice).add(other).add(choice);
        assertEquals(9, all.records());
        for (long frame : new long[] {4096, 64L << 20}) {
            assertEquals(3 * archive.bytes(frame) + other.bytes(frame), all.bytes(frame));
            assertEquals(3 * archive.rawArrays(frame) + other.rawArrays(frame), all.rawArrays(frame));
        }
        archive.add(Row.ARCHIVE_ROW, 3);
        assertEquals(15, all.records());
        final var large = Reads.either(new Reads().add(Row.FENCE, Long.MAX_VALUE / 2 + 1), new Reads());
        assertThrows(
                ArithmeticException.class,
                () -> new Reads().add(large).add(large).records());
    }

    @Test
    void actualFrameDecodeIsBoundedMonotonicAndCoversTheRealFramingCopies() {
        // decodeFrame accepts the exact opaque body; the typed managed-body decoder is a later step.
        final byte[] body = new byte[4096];
        final var shard = new ShardId(new RouteIncarnation(new byte[RouteIncarnation.LENGTH]), 1);
        final var commandId = new CommandId(
                SelfRoutingId.fromLogicalUuid(shard, UUID.fromString("00000000-0064-7000-8000-000000000001"))
                        .bytes());
        final var messageId = new DelayMessageId(
                SelfRoutingId.fromLogicalUuid(shard, UUID.fromString("00000000-0064-7000-8000-000000000002"))
                        .bytes());
        final var command = PreparedCommand.create(shard, commandId, messageId, CommandType.SCHEDULE, 100, body);
        final byte[] actualFrame = CommandCodec.encodeFrame(command);
        assertArrayEquals(body, CommandCodec.decodeFrame(actualFrame).canonicalBody());

        assertTimeoutPreemptively(CALCULATION_TIMEOUT, () -> {
            TargetSourceOperationEnvelope.FrameDecodeBounds previous = null;
            for (long frame :
                    new long[] {actualFrame.length, 64L * 1024 * 1024, TargetMigrationArchiveSourceFrame.MAX_FRAME_BYTES
                    }) {
                final var current = TargetSourceOperationEnvelope.frameDecode(frame);
                final long envelope = frame - ShardLogFrame.HEADER_LENGTH - ShardLogFrame.TRAILER_LENGTH;
                // The original input F remains owned. ShardLogFrame.decode makes copyOfRange,
                // Decoded's owned copy, and canonicalEnvelope()'s accessor copy of the envelope.
                final long framingAllocated = frame + 3 * envelope;
                final long framingRetained = frame + 2 * envelope;
                assertEquals(frame, current.maximumFrameBytes());
                assertTrue(current.allocatedBytes() >= framingAllocated);
                assertTrue(current.retainedBytes() >= framingRetained);
                assertTrue(current.allocatedBytes() >= current.retainedBytes());
                // CommandCodec reads the two outer fields and all eight ClientCommand fields.
                assertTrue(current.fieldVisits() >= 10);
                assertTrue(current.arrayObjects() >= 4);
                if (previous != null) {
                    assertTrue(current.allocatedBytes() >= previous.allocatedBytes());
                    assertTrue(current.retainedBytes() >= previous.retainedBytes());
                    assertTrue(current.fieldVisits() >= previous.fieldVisits());
                    assertTrue(current.arrayObjects() >= previous.arrayObjects());
                }
                previous = current;
            }
        });
    }

    @Test
    void actualFrameDecodeRejectsLengthsOutsideTheCompleteRepresentation() {
        for (long invalid : new long[] {
            -1,
            0,
            ShardLogFrame.HEADER_LENGTH + ShardLogFrame.TRAILER_LENGTH - 1L,
            (long) TargetMigrationArchiveSourceFrame.MAX_FRAME_BYTES + 1,
            Long.MAX_VALUE
        }) {
            assertThrows(IllegalArgumentException.class, () -> TargetSourceOperationEnvelope.frameDecode(invalid));
        }
    }
}
