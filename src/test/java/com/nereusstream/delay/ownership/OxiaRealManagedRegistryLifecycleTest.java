package com.nereusstream.delay.ownership;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CapacityDimension;
import com.nereusstream.delay.protocol.CapacityVector;
import com.nereusstream.delay.protocol.DlqExportMode;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.RetryPolicySemantic;
import com.nereusstream.delay.protocol.RouteIncarnation;
import com.nereusstream.delay.protocol.ShardId;
import com.nereusstream.delay.protocol.ShardSubject;
import com.nereusstream.delay.protocol.UncertainPolicy;
import com.nereusstream.delay.route.OxiaSignedRouteSnapshotProvider;
import com.nereusstream.delay.runtime.CredentialAttestationTrustSet;
import com.nereusstream.delay.runtime.OxiaSyncRetryPolicyCatalog;
import com.nereusstream.delay.scheduler.BoundedAsyncMetricExporter;
import com.nereusstream.delay.store.RocksDbUsageLimits;
import com.nereusstream.delay.store.WorkerRuntimeResourceProbe;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.security.KeyPairGenerator;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;
import java.util.function.BooleanSupplier;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Real Linux Process startup/stop plus the original Oxia subroot's exact native/input accounting. */
@Tag("real-service")
class OxiaRealManagedRegistryLifecycleTest {
    private static final long MIB = 1L << 20;
    private static final long GIB = 1L << 30;
    // A declared local ledger share, not a measured SDK physical-memory peak or deployment quota.
    private static final long CLIENT_NATIVE_BYTES = 8 * MIB;

    @TempDir
    Path directory;

    @Test
    void actualProcessAndManagedRegistryRetainInputsUntilNativeCleanupExits() throws Exception {
        final String endpoint = System.getenv("NEREUS_DELAY_OXIA_ENDPOINT");
        Assumptions.assumeTrue(endpoint != null && !endpoint.isBlank(), "NEREUS_DELAY_OXIA_ENDPOINT missing");
        assertEquals("Linux", System.getProperty("os.name"), "this case requires the original Linux resource probe");
        final String namespace = System.getenv().getOrDefault("NEREUS_DELAY_OXIA_NAMESPACE", "default");
        final String prefix = "managed-registry-lifecycle/" + UUID.randomUUID();
        final KeyPair keys = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        try (var independent = OxiaSyncOwnerLeaseBackend.connect(
                endpoint,
                namespace,
                "managed-registry-independent",
                Duration.ofSeconds(15),
                Duration.ofSeconds(5),
                prefix + "/independent")) {
            processLifecycle(endpoint, namespace, prefix + "/process", keys, independent);
            nativeAndInputLifecycle(endpoint, namespace, prefix + "/runtime", keys, independent);
        }
        System.out.println("Real managed Registry lifecycle passed: formal Linux Process startup/stop without assembly "
                + "borrow; separate original OxiaRuntime graph checked native/input retention and idempotent cleanup. "
                + "No Host, Source/M, FreshAllocation or deployment quota qualification.");
    }

    private void processLifecycle(
            String endpoint,
            String namespace,
            String prefix,
            KeyPair keys,
            OxiaSyncOwnerLeaseBackend.ClientHandle independent)
            throws Exception {
        final Path root = Files.createDirectories(directory.resolve("process"));
        final var worker = worker(root);
        final var connection = connection(endpoint, namespace, prefix);
        final var configuration = new TargetWorkerProcessRuntime.Configuration(
                worker,
                new TargetWorkerProcessRuntime.Limits(
                        2, 16, MIB, MIB, new BoundedAsyncMetricExporter.Limits(16, 16 << 10)),
                connection,
                new TargetWorkerProcessRuntime.ResourceMonitoring(
                        Duration.ofSeconds(1),
                        Duration.ofSeconds(1),
                        new RocksDbUsageLimits(
                                MIB, 2 * MIB, 16, 32, MIB, 2 * MIB, 16, 32, MIB, 2 * MIB, 16, 32, 4 * MIB, 16 * MIB,
                                MIB, 2 * MIB, 16),
                        64 << 10));
        System.out.println("Actual Linux Process resource observation: " + WorkerRuntimeResourceProbe.observe(root));
        final var exported = new AtomicInteger();
        TargetWorkerProcessRuntime process = null;
        List<String> markers = List.of();
        try {
            process = TargetWorkerProcessRuntime.open(
                    configuration,
                    registries(prefix, keys),
                    null,
                    System::currentTimeMillis,
                    System::nanoTime,
                    event -> exported.incrementAndGet(),
                    () -> {});
            final var original = process;
            await(original::advanceStartup, "formal Process Oxia startup");
            assertTrue(original.host().isEmpty());
            assertTrue(original.firstFailure().isEmpty(), () -> original.firstFailure()
                    .toString());
            markers = markers(independent, connection);
            assertEquals(2, markers.size());
            System.out.println(
                    "Formal Process ready without assembly borrow; independently read session markers=" + markers);
        } catch (TargetWorkerProcessRuntime.StartupFailure failed) {
            process = failed.root();
            throw failed;
        } finally {
            if (process != null) {
                final var original = process;
                original.stopBeforeAssembly();
                await(
                        () -> {
                            original.retryCleanup();
                            return original.cleanupComplete();
                        },
                        "formal Process actual cleanup");
            }
        }
        assertNotNull(process);
        process.stopBeforeAssembly();
        process.retryCleanup();
        assertTrue(process.cleanupComplete());
        assertTrue(process.host().isEmpty());
        assertTrue(process.firstFailure().isEmpty(), process.firstFailure().toString());
        assertEquals(0, exported.get());
        final var originalMarkers = markers;
        await(
                () -> originalMarkers.stream()
                        .allMatch(key -> independent.client().get(key) == null),
                "formal Process ephemeral session marker removal");
        System.out.println("Formal Process stopped with no Host and no failure; repeated cleanup complete.");
    }

    private void nativeAndInputLifecycle(
            String endpoint,
            String namespace,
            String prefix,
            KeyPair keys,
            OxiaSyncOwnerLeaseBackend.ClientHandle independent)
            throws Exception {
        final Path root = Files.createDirectories(directory.resolve("runtime"));
        final var worker = worker(root);
        final var connection = connection(endpoint, namespace, prefix);
        final var registry = registries(prefix, keys);
        System.out.println(
                "Actual Linux OxiaRuntime resource observation: " + WorkerRuntimeResourceProbe.observe(root));
        try (var resources = worker.openResources()) {
            final var classes = worker.newWorkClasses(System::nanoTime);
            final var baseline = resources.nativeResourceLedger().snapshot();
            final var io = new ThreadPoolExecutor(
                    2, 2, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(16), new ThreadPoolExecutor.AbortPolicy());
            TargetWorkerOxiaRuntime runtime = null;
            TargetDestinationSdkBudget.Client registryInput = null;
            final var release = new CountDownLatch(1);
            final var parked = new ArrayList<Future<?>>();
            final var registryKeys = new ArrayList<String>();
            try {
                runtime = TargetWorkerOxiaRuntime.open(
                        connection,
                        registry,
                        null,
                        worker,
                        classes,
                        resources,
                        io,
                        System::currentTimeMillis,
                        System::nanoTime,
                        () -> {});
                final var original = runtime;
                await(original::advanceStartup, "original OxiaRuntime startup");
                final var providers = original.providers();
                assertTrue(providers.hasManagedRegistryInputOwner());
                final var ready = resources.nativeResourceLedger().snapshot();
                assertEquals(baseline.otherNativeBytes() + 3 * CLIENT_NATIVE_BYTES, ready.otherNativeBytes());
                assertEquals(baseline.activeAllocations() + 3, ready.activeAllocations());
                assertEquals(baseline.rocksDbUsage(), ready.rocksDbUsage());
                // This Source-position-shaped visibility input is a Registry fixture, not an applied Source claim.
                final var at = new KafkaSourcePosition(
                        new ShardId(RouteIncarnation.random(), 0),
                        "registry-lifecycle-fixture",
                        UUID.randomUUID(),
                        0,
                        null,
                        System.currentTimeMillis());
                final var policy = new RetryPolicySemantic(
                        Bytes.utf8("managed-registry-policy"),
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
                        new byte[32]);
                final byte[] policyInput = policy.canonicalBytes();
                final byte[] visibilityInput = at.canonicalBytes();
                final long retainedInputBytes = Math.addExact(policyInput.length, visibilityInput.length);
                assertTrue(
                        retainedInputBytes <= worker.hardCaps().amount(CapacityDimension.BUFFERED_BYTES),
                        "actual Registry inputs exceed their configured buffered-input cap");
                final var cost = inputCost(retainedInputBytes);
                final long[] fixed = new long[CapacityDimension.COUNT];
                fixed[CapacityDimension.ADAPTER_PRODUCERS.wireValue() - 1] =
                        worker.systemWriter().writers();
                final var budget = new TargetDestinationSdkBudget(
                        worker,
                        List.of(),
                        new CapacityVector(fixed),
                        CapacityVector.empty(),
                        cost,
                        1,
                        classes,
                        resources);
                final var input = budget.reserve("actual-registry-input", cost);
                registryInput = input;
                input.requireCovers(inputCost(retainedInputBytes));
                input.beginConstruction();
                providers.retries().publish(policy, at);
                final var reread = new OxiaSyncRetryPolicyCatalog(
                        independent, registry.prefixes().retries());
                assertEquals(policy, reread.resolve(policy.ref(), at));
                System.out.println("Real Registry policy publish/independent readback; original canonical input bytes="
                        + retainedInputBytes + ", bounded native input share=4096, declared native share/client="
                        + CLIENT_NATIVE_BYTES
                        + "; visibility is catalog metadata fixture, not an actual Source event.");
                final String registryKey = registry.prefixes().retries() + "/retry-policy/"
                        + Bytes.hex(new ShardSubject(at.shardId()).canonicalBytes()) + "/"
                        + Bytes.hex(policy.ref().policyId()) + "/"
                        + Long.toUnsignedString(policy.ref().version());
                final var persisted = independent.client().get(registryKey);
                assertNotNull(persisted);
                assertEquals(registryKey, persisted.key());
                registryKeys.add(registryKey);
                // The original owner retains this operation's input share, not a newly invented SDK-buffer owner.
                providers.retainClosedRegistryClientInputs(input);
                assertFalse(input.released());
                assertEquals(cost, budget.usage());
                assertEquals(1, budget.clients());
                assertArrayEquals(policyInput, policy.canonicalBytes());
                assertArrayEquals(visibilityInput, at.canonicalBytes());
                final var held = resources.nativeResourceLedger().snapshot();
                assertEquals(
                        ready.otherNativeBytes() + cost.amount(CapacityDimension.OTHER_NATIVE_BYTES),
                        held.otherNativeBytes());
                assertEquals(ready.activeAllocations() + 1, held.activeAllocations());
                providers.routes().stopNotificationIo();
                await(providers.routes()::notificationIoExited, "original Route notification I/O exit");
                final var entered = new CountDownLatch(2);
                for (int i = 0; i < 2; i++) {
                    parked.add(io.submit(() -> {
                        entered.countDown();
                        try {
                            if (!release.await(60, TimeUnit.SECONDS)) {
                                throw new IllegalStateException("original I/O cleanup barrier was not released");
                            }
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                            throw new IllegalStateException(interrupted);
                        }
                    }));
                }
                assertTrue(entered.await(10, TimeUnit.SECONDS));
                original.stopUnattached();
                original.retryCleanup();
                assertFalse(original.cleanupComplete());
                assertEquals(held, resources.nativeResourceLedger().snapshot());
                assertFalse(input.released());
                assertEquals(cost, budget.usage());
                assertEquals(1, budget.clients());
                System.out.println("Actual Oxia native close queued behind original I/O barrier; ledger=" + held
                        + ", Registry input retained=" + budget.usage());
                release.countDown();
                for (var task : parked) {
                    task.get(10, TimeUnit.SECONDS);
                }
                await(
                        () -> {
                            original.retryCleanup();
                            return original.cleanupComplete();
                        },
                        "original Oxia native and input cleanup");
                assertEquals(baseline, resources.nativeResourceLedger().snapshot());
                assertTrue(input.released());
                assertEquals(CapacityVector.empty(), budget.usage());
                assertEquals(0, budget.clients());
                original.stopUnattached();
                original.retryCleanup();
                assertTrue(original.cleanupComplete());
                assertEquals(baseline, resources.nativeResourceLedger().snapshot());
                assertTrue(original.firstFailure().isEmpty(), () -> original.firstFailure()
                        .toString());
                System.out.println("Actual Oxia native/input cleanup returned to baseline=" + baseline);
            } catch (TargetWorkerOxiaRuntime.StartupFailure failed) {
                runtime = failed.root();
                throw failed;
            } finally {
                release.countDown();
                if (runtime != null) {
                    final var original = runtime;
                    original.stopUnattached();
                    await(
                            () -> {
                                original.retryCleanup();
                                return original.cleanupComplete();
                            },
                            "retained Oxia cleanup on test exit");
                }
                // A failed operation may precede the owner handoff; actual SDK exit must still precede release.
                if (registryInput != null) {
                    assertNotNull(runtime);
                    assertTrue(runtime.cleanupComplete());
                    registryInput.closed();
                }
                io.shutdown();
                assertTrue(
                        io.awaitTermination(30, TimeUnit.SECONDS), "original bounded I/O executor did not terminate");
                for (var key : registryKeys) {
                    independent.client().delete(key, Set.of());
                }
            }
        }
    }

    private static List<String> markers(
            OxiaSyncOwnerLeaseBackend.ClientHandle independent, TargetWorkerOxiaRuntime.Connection connection) {
        final var result = new ArrayList<String>();
        for (var role : List.of("owner", "route")) {
            final String prefix = role.equals("owner")
                    ? connection.ownerPrefix() + "/session/"
                    : connection.routeSessionPrefix() + "/sessions/";
            // Oxia sorts '/' after other bytes; replacing it with '0' would reverse this range.
            final var keys = independent.client().list(prefix, prefix + '\uffff');
            assertEquals(1, keys.size(), "one actual ephemeral marker is expected for " + prefix);
            final var marker = independent.client().get(keys.getFirst());
            assertNotNull(marker);
            assertNotNull(marker.version());
            assertTrue(marker.version().sessionId().isPresent());
            assertEquals(
                    connection.clientIdentifier() + '-' + role,
                    marker.version().clientIdentifier().orElseThrow());
            assertArrayEquals(HexFormat.of().parseHex(keys.getFirst().substring(prefix.length())), marker.value());
            assertEquals(32, marker.value().length);
            result.add(keys.getFirst());
        }
        return result;
    }

    private static TargetWorkerOxiaRuntime.Connection connection(String endpoint, String namespace, String prefix) {
        return new TargetWorkerOxiaRuntime.Connection(
                endpoint,
                namespace,
                "managed-registry-" + UUID.randomUUID(),
                prefix + "/owner",
                prefix + "/route",
                Duration.ofSeconds(15),
                Duration.ofSeconds(5),
                Duration.ofSeconds(60),
                Duration.ofSeconds(2),
                CLIENT_NATIVE_BYTES);
    }

    private static TargetWorkerOxiaRuntime.Registries registries(String prefix, KeyPair keys) {
        return new TargetWorkerOxiaRuntime.Registries(
                new TargetWorkerOxiaProviders.Prefixes(
                        prefix + "/registry/routes",
                        prefix + "/registry/assignments",
                        prefix + "/registry/capabilities",
                        prefix + "/registry/operations",
                        prefix + "/registry/registrations",
                        prefix + "/registry/credentials",
                        prefix + "/registry/profiles",
                        prefix + "/registry/retries",
                        prefix + "/registry/trusts"),
                keys.getPublic(),
                CredentialAttestationTrustSet.single(
                        1,
                        Bytes.utf8("managed-registry-verifier"),
                        1,
                        keys.getPublic(),
                        1,
                        System.currentTimeMillis() + 120_000),
                30_000,
                30_000,
                4096,
                new OxiaSignedRouteSnapshotProvider.RefreshLimits(16, MIB, TimeUnit.SECONDS.toNanos(10)));
    }

    private static CapacityVector inputCost(long inputBytes) {
        final long[] cost = new long[CapacityDimension.COUNT];
        cost[CapacityDimension.ADAPTER_CONNECTIONS.wireValue() - 1] = 1;
        cost[CapacityDimension.ADAPTER_THREADS.wireValue() - 1] = 1;
        cost[CapacityDimension.BUFFERED_MESSAGES.wireValue() - 1] = 1;
        cost[CapacityDimension.BUFFERED_BYTES.wireValue() - 1] = inputBytes;
        cost[CapacityDimension.OTHER_NATIVE_BYTES.wireValue() - 1] = 4096;
        return new CapacityVector(cost);
    }

    private static TargetWorkerRuntimeConfig worker(Path root) {
        return TargetWorkerRuntimeConfigLoader.load(workerValues(root));
    }

    private static void await(BooleanSupplier complete, String operation) {
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
        while (!complete.getAsBoolean()) {
            if (System.nanoTime() - deadline >= 0) {
                throw new IllegalStateException(operation + " did not complete in its finite test budget");
            }
            LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(2));
            if (Thread.currentThread().isInterrupted()) {
                throw new IllegalStateException(operation + " was interrupted");
            }
        }
    }

    private static Map<String, String> workerValues(Path root) {
        final var values = TargetWorkerRuntimeConfigTest.values(root);
        // Keep the original finite Source/checkpoint/WorkClass recipe; override only this Linux resource envelope.
        values.put("worker.heapBytes", Long.toString(512 * MIB));
        values.put("worker.directBytes", Long.toString(256 * MIB));
        values.put("worker.sharedBlockCacheBytes", Long.toString(8 * MIB));
        values.put("worker.sharedWriteBufferBudgetBytes", Long.toString(8 * MIB));
        values.put("worker.maxWriteBufferBytesPerDb", Long.toString(MIB));
        values.put("worker.rocksDbNativeBytes", Long.toString(16 * MIB));
        values.put("worker.otherNativeBytes", Long.toString(128 * MIB));
        values.put("worker.controlMemoryHeadroomBytes", Long.toString(64 * MIB));
        values.put("worker.processRssBytes", Long.toString(2 * GIB));
        values.put("worker.containerHeadroomBytes", Long.toString(128 * MIB));
        values.put("worker.cgroupBytes", Long.toString(4 * GIB));
        values.put("worker.processOpenFiles", "4096");
        values.put("worker.fdHeadroom", "64");
        values.put("worker.filesystemBytes", Long.toString(GIB));
        values.put("worker.diskSafetyWatermarkBytes", Long.toString(16 * MIB));
        values.put("recovery.checkpointRestoreTempBytes", Long.toString(16 * MIB));
        values.put("recovery.compactionTempBytes", Long.toString(16 * MIB));
        values.put("worker.hardCap.ROCKSDB_NATIVE_BYTES", Long.toString(16 * MIB));
        values.put("worker.hardCap.DIRECT_BUFFER_BYTES", Long.toString(256 * MIB));
        values.put("worker.hardCap.OTHER_NATIVE_BYTES", Long.toString(128 * MIB));
        return values;
    }
}
