package com.nereusstream.delay.transport;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import com.google.gson.JsonParser;
import com.nereusstream.delay.adapter.PulsarJournalResource;
import com.nereusstream.delay.ownership.LocalBrokerMtlsResolver;
import com.nereusstream.delay.ownership.TargetDestinationSdkBudget;
import com.nereusstream.delay.ownership.TargetSdkArtifactIdentity;
import com.nereusstream.delay.ownership.TargetWorkerRuntimeConfigLoader;
import com.nereusstream.delay.ownership.TargetWorkerRuntimeConfigTest;
import com.nereusstream.delay.protocol.AdapterKind;
import com.nereusstream.delay.protocol.BrokerResourceIdentity;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.CanonicalProtobuf;
import com.nereusstream.delay.protocol.CanonicalTargetPartition;
import com.nereusstream.delay.protocol.CapacityDimension;
import com.nereusstream.delay.protocol.CapacityVector;
import com.nereusstream.delay.protocol.ChannelKind;
import com.nereusstream.delay.protocol.CredentialBinding;
import com.nereusstream.delay.protocol.CredentialBindingHead;
import com.nereusstream.delay.protocol.CredentialBindingProtection;
import com.nereusstream.delay.protocol.CredentialEquivalenceAttestation;
import com.nereusstream.delay.protocol.CredentialUseKind;
import com.nereusstream.delay.protocol.CredentialUseLease;
import com.nereusstream.delay.protocol.DeliveryCapabilitySemantic;
import com.nereusstream.delay.protocol.DestinationProfileSemantic;
import com.nereusstream.delay.protocol.OutcomeCapability;
import com.nereusstream.delay.protocol.ProfileKind;
import com.nereusstream.delay.protocol.ProfileRef;
import com.nereusstream.delay.protocol.ProfileSemanticEnvelope;
import com.nereusstream.delay.protocol.PulsarBrokerResourceIdentity;
import com.nereusstream.delay.protocol.PulsarSourceLock;
import com.nereusstream.delay.protocol.RouteIncarnation;
import com.nereusstream.delay.protocol.ShardId;
import com.nereusstream.delay.protocol.TargetChannelIdentity;
import com.nereusstream.delay.protocol.TargetPartitionHashInput;
import com.nereusstream.delay.protocol.TargetPartitionPolicy;
import com.nereusstream.delay.protocol.TimingCapability;
import com.nereusstream.delay.protocol.TrustedUtcIntervalEvidence;
import com.nereusstream.delay.runtime.CredentialAttestationTrustSet;
import com.nereusstream.delay.runtime.ProfileCatalog;
import com.nereusstream.delay.store.SharedRocksDbResources;
import com.nereusstream.delay.store.TargetKeyCodec;
import com.nereusstream.delay.store.WorkerRuntimeResourceObservation;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.KeyPairGenerator;
import java.security.KeyStore;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.Base64;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.TrustManagerFactory;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;
import org.apache.pulsar.client.api.TopicResourceGuard;
import org.apache.pulsar.client.api.TopicResourceGuardAttestation;
import org.apache.pulsar.client.impl.auth.AuthenticationTls;
import org.apache.pulsar.common.protocol.Commands;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Real P1 Broker TLS with test-scoped registration and Worker resource inputs. */
public class TargetPulsarMtlsRealTest {
    private static final int TIMEOUT_MS = 10_000;
    private static final long MIB = 1L << 20;
    private static final String ROLE = "delay-p1-target";

    @TempDir
    Path data;

    @Test
    @Tag("real-service")
    void resolvedCredentialAuthenticatesOwnedClientAndReturnsItsBudget() throws Exception {
        final var root = Path.of(required("ROOT"));
        TargetSdkArtifactIdentity.requireExact(
                PulsarClient.class,
                Bytes.hexToBytes("431f95cf24d15604ed98329f0ad53748a6665c4712dac000c0ca3c800719d905"));
        TargetSdkArtifactIdentity.requireExact(
                Commands.class, Bytes.hexToBytes("94a865b5d858ea62ec980bdad70316c3cba576a7ce37009a20f4acae89f2d8e8"));
        final var endpoint = required("URL");
        final var topic = required("TOPIC");
        final var reference = URI.create(required("REFERENCE"));
        final var ca = root.resolve("ca.pem");
        final var material = root.resolve("credentials").resolve(reference.getHost() + reference.getPath());
        final var cert = material.resolve("client-cert-chain.pem");
        final var key = material.resolve("client-key.pk8.pem");
        assertEquals(PosixFilePermissions.fromString("rw-------"), Files.getPosixFilePermissions(key));
        final var physical = originalTarget(root, topic, "topic", 0, Set.of("consume"));
        final var leaf = certificate(cert);
        assertEquals("CN=" + ROLE, leaf.getSubjectX500Principal().getName());
        final var probe = verifierProbe(endpoint, topic, physical, ca, cert, key);
        final var authorization = authorize(physical, endpoint, reference, leaf, material, probe);
        final var receipt = resolve(root, endpoint, physical, authorization);
        receipt.requireChannel(authorization.channel(), now());
        useOwnedClient(endpoint, topic, authorization, receipt);
        requireClientCertificate(endpoint, certificate(ca));
        System.out.println("P1 Target verified mTLS: exact topic metadata returned through the owned client as " + ROLE
                + "; same listener rejected a certificate-less handshake; native exit and budget return verified");
    }

    private static CanonicalTargetPartition originalTarget(
            Path root, String topic, String kind, int partition, Set<String> actions) throws Exception {
        final var clusters = JsonParser.parseString(Files.readString(root.resolve("clusters.json")))
                .getAsJsonArray();
        assertEquals(1, clusters.size());
        assertEquals("standalone", clusters.get(0).getAsString());
        final var permissions = JsonParser.parseString(Files.readString(root.resolve(kind + "-permissions.json")))
                .getAsJsonObject();
        assertEquals(Set.of(ROLE), permissions.keySet());
        final var role = permissions.getAsJsonArray(ROLE);
        assertEquals(actions.size(), role.size());
        role.forEach(action -> assertTrue(actions.contains(action.getAsString())));
        final var properties = JsonParser.parseString(Files.readString(root.resolve(kind + "-properties.json")))
                .getAsJsonObject();
        assertEquals("1", properties.get("nereus.resource.guard.version").getAsString());
        return new CanonicalTargetPartition(
                BrokerResourceIdentity.pulsar(new PulsarBrokerResourceIdentity(
                        "standalone",
                        Base64.getUrlDecoder()
                                .decode(properties
                                        .get("nereus.resource.incarnation")
                                        .getAsString()),
                        topic,
                        properties.get("nereus.resource.created-at").getAsLong())),
                partition);
    }

    private static LocalBrokerMtlsResolver.Receipt resolve(
            Path root, String endpoint, CanonicalTargetPartition physical, Authorization authorization) {
        final var ca = root.resolve("ca.pem");
        final var resolver = new LocalBrokerMtlsResolver(
                root.resolve("credentials"),
                ca,
                ca,
                new LocalBrokerMtlsResolver.Limits(16_384, 32_768, 3, 1, 64 * 1024),
                new LocalBrokerMtlsResolver.EndpointPolicy(Set.of(), Set.of(endpoint)));
        return resolver.resolve(
                authorization.channel(), physical, authorization, authorization.trust(), TargetPulsarMtlsRealTest::now);
    }

    private static void requireClientCertificate(String endpoint, X509Certificate ca) throws Exception {
        final var trust = KeyStore.getInstance(KeyStore.getDefaultType());
        trust.load(null, null);
        trust.setCertificateEntry("broker-ca", ca);
        final var managers = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        managers.init(trust);
        final var tls = SSLContext.getInstance("TLS");
        tls.init(null, managers.getTrustManagers(), null);
        final var service = URI.create(endpoint);
        try (var socket = (SSLSocket) tls.getSocketFactory().createSocket()) {
            socket.connect(new InetSocketAddress(service.getHost(), service.getPort()), TIMEOUT_MS);
            socket.setSoTimeout(TIMEOUT_MS);
            socket.setEnabledProtocols(new String[] {"TLSv1.2"});
            final var parameters = socket.getSSLParameters();
            parameters.setEndpointIdentificationAlgorithm("HTTPS");
            socket.setSSLParameters(parameters);
            // The Linux peer may surface the authenticated alert as a socket close.
            // The runner also requires the Broker's explicit missing-client-certificate reason.
            assertThrows(IOException.class, socket::startHandshake);
        }
    }

    private static byte[] verifierProbe(
            String endpoint, String topic, CanonicalTargetPartition physical, Path ca, Path cert, Path key)
            throws Exception {
        final List<String> actual;
        try (var client = PulsarClient.builder()
                .serviceUrl(endpoint)
                .authentication(new AuthenticationTls(cert.toString(), key.toString()))
                .enableTlsHostnameVerification(true)
                .allowTlsInsecureConnection(false)
                .tlsTrustCertsFilePath(ca.toString())
                .ioThreads(1)
                .listenerThreads(1)
                .operationTimeout(TIMEOUT_MS, TimeUnit.MILLISECONDS)
                .build()) {
            actual = client.getPartitionsForTopic(topic, false).get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
        }
        assertEquals(List.of(topic), actual);
        return CanonicalProtobuf.message(out -> {
            CanonicalProtobuf.bytes(out, 1, Bytes.utf8(endpoint));
            CanonicalProtobuf.bytes(out, 2, physical.canonicalBytes());
            CanonicalProtobuf.bytes(out, 3, Bytes.utf8(actual.getFirst()));
            CanonicalProtobuf.bytes(out, 4, Bytes.utf8(ROLE));
        });
    }

    private static Authorization authorize(
            CanonicalTargetPartition physical,
            String endpoint,
            URI reference,
            X509Certificate leaf,
            Path material,
            byte[] probe)
            throws Exception {
        final byte[] prerequisite = Bytes.sha256(probe);
        final var capability = new ProfileSemanticEnvelope(
                ProfileKind.DELIVERY_CAPABILITY,
                Bytes.utf8("real-p1-mtls"),
                1,
                new DeliveryCapabilitySemantic(
                        AdapterKind.PULSAR,
                        OutcomeCapability.AT_LEAST_ONCE,
                        TimingCapability.ORDINARY_MANAGED,
                        null,
                        0,
                        0,
                        0,
                        0,
                        prerequisite,
                        PulsarSourceLock.digest(),
                        0,
                        0));
        final byte[] scope = Bytes.sha256(physical.canonicalBytes(), Bytes.utf8(endpoint), Bytes.utf8(ROLE));
        final var destination = new ProfileSemanticEnvelope(
                ProfileKind.DESTINATION,
                Bytes.utf8("real-p1-mtls"),
                1,
                new DestinationProfileSemantic(
                        AdapterKind.PULSAR,
                        physical.resource(),
                        1,
                        TargetPartitionPolicy.EXPLICIT_ONLY,
                        TargetPartitionHashInput.DELAY_MESSAGE_ID,
                        List.of(0),
                        capability.ref(),
                        1,
                        0,
                        scope,
                        16_384,
                        4096,
                        4096,
                        1,
                        Bytes.utf8("real-p1-mtls"),
                        0,
                        0,
                        1,
                        prerequisite));
        final var use = new TargetChannelIdentity.Context(
                new ShardId(RouteIncarnation.random(), 0),
                physical.id(),
                new TargetKeyCodec.Domain(0, 1),
                Bytes.utf8("mtls-probe-scope"),
                capability.ref().semanticHash(),
                scope,
                ChannelKind.BASELINE_PRODUCER,
                0,
                1,
                null,
                prerequisite);
        return authorize(
                use,
                destination,
                reference,
                leaf,
                material,
                probe,
                now().latestEpochMs() + TimeUnit.MINUTES.toMillis(2));
    }

    private static Authorization authorize(
            TargetChannelIdentity.Context use,
            ProfileSemanticEnvelope destination,
            URI reference,
            X509Certificate leaf,
            Path material,
            byte[] probe,
            long validUntil)
            throws Exception {
        final byte[] scope = ((DestinationProfileSemantic) destination.body()).credentialAuthorizationScopeDigest();
        final byte[] ref = Bytes.utf8(reference.toString());
        final byte[] fingerprint = Bytes.sha256(leaf.getEncoded());
        final byte[] chain = Bytes.sha256(Bytes.lp32(leaf.getEncoded()));
        final byte[] secretDigest = Bytes.sha256(Files.readAllBytes(material.resolve("client-key.pk8.pem")));
        final byte[] evidence = CanonicalProtobuf.message(out -> {
            CanonicalProtobuf.uint32(out, 1, 1);
            CanonicalProtobuf.bytes(out, 2, Bytes.hexToBytes(reference.getHost()));
            CanonicalProtobuf.bytes(out, 3, Bytes.hexToBytes(reference.getPath().substring(1)));
            CanonicalProtobuf.bytes(out, 4, destination.ref().canonicalBytes());
            CanonicalProtobuf.uint64Bits(out, 5, 1);
            CanonicalProtobuf.bytes(out, 6, Bytes.sha256(ref));
            CanonicalProtobuf.bytes(out, 7, scope);
            CanonicalProtobuf.bytes(out, 8, fingerprint);
            CanonicalProtobuf.bytes(out, 9, chain);
            CanonicalProtobuf.bytes(out, 10, Bytes.sha256(leaf.getPublicKey().getEncoded()));
            CanonicalProtobuf.bytes(out, 11, Bytes.sha256(probe));
            CanonicalProtobuf.bytes(out, 12, probe);
            CanonicalProtobuf.bytes(out, 13, secretDigest);
        });
        Files.write(material.resolve("verifier-evidence.bin"), evidence);
        final var issuer = KeyPairGenerator.getInstance("Ed25519").generateKeyPair();
        final byte[] verifierId = Bytes.utf8(LocalBrokerMtlsResolver.VERIFIER_ID);
        final var at = now();
        final var attestation = CredentialEquivalenceAttestation.signed(
                destination.ref(),
                1,
                Bytes.sha256(ref),
                scope,
                fingerprint,
                LocalBrokerMtlsResolver.VERIFIER_VERSION,
                verifierId,
                at,
                validUntil,
                Bytes.sha256(evidence),
                1,
                issuer.getPrivate());
        final var binding = CredentialBinding.create(destination.ref(), 1, ref, attestation);
        final var lease = new CredentialUseLease(
                destination.ref(),
                CredentialUseKind.DESTINATION_CHANNEL,
                use.credentialHolderScope(),
                1,
                binding.bindingDigest(),
                fingerprint,
                at,
                validUntil,
                1);
        return new Authorization(
                destination,
                binding,
                CredentialBindingProtection.forBinding(binding, validUntil, 0, 0, 0, 1),
                new TargetChannelIdentity(use, lease),
                CredentialAttestationTrustSet.single(
                        LocalBrokerMtlsResolver.VERIFIER_VERSION, verifierId, 1, issuer.getPublic(), 0, validUntil));
    }

    /** Broker-provisioned mTLS resources for the actual Native publication experiment. */
    public static final class PublishingTls {
        private final Path root = Path.of(required("ROOT"));
        private final URI reference = URI.create(required("REFERENCE"));
        private final Path material = root.resolve("credentials").resolve(reference.getHost() + reference.getPath());
        private final String endpoint = required("URL");
        private final CanonicalTargetPartition physical;
        private final CanonicalTargetPartition journal;

        public PublishingTls(int journalPartition) throws Exception {
            final var actions = Set.of("consume", "produce");
            physical = originalTarget(root, required("TOPIC"), "topic", 0, actions);
            journal = originalTarget(root, required("JOURNAL"), "journal", journalPartition, actions);
        }

        public CanonicalTargetPartition physical() {
            return physical;
        }

        public PulsarJournalResource journalResource() {
            final var broker = journal.resource().pulsar();
            return new PulsarJournalResource(
                    broker.authenticatedClusterId(),
                    broker.resourceIncarnation(),
                    broker.physicalTopic(),
                    broker.physicalTopicCreationTimestamp(),
                    Math.toIntExact(journal.physicalPartition()));
        }

        public BrokerResourceIdentity journalBrokerResource() {
            return journal.resource();
        }

        public void requireJournalRetention(long minimumMs) throws IOException {
            final var policy = JsonParser.parseString(Files.readString(root.resolve("retention.json")))
                    .getAsJsonObject();
            assertTrue(TimeUnit.MINUTES.toMillis(
                            policy.get("retentionTimeInMinutes").getAsLong())
                    >= minimumMs);
            assertEquals(-1L, policy.get("retentionSizeInMB").getAsLong());
            assertEquals(
                    0,
                    JsonParser.parseString(Files.readString(root.resolve("ttl.json")))
                            .getAsInt());
        }

        public PublishingCredential authorize(
                TargetChannelIdentity.Context template, ProfileSemanticEnvelope profile, long validUntil)
                throws Exception {
            final var target = physical.resource().pulsar();
            final var guard = new TopicResourceGuard(
                    target.authenticatedClusterId(),
                    target.resourceIncarnation(),
                    target.physicalTopicCreationTimestamp());
            final int partition = Math.toIntExact(physical.physicalPartition());
            final var guardDigest = PulsarClientArtifactSourceRecordConsumer.attestationDigest(
                    new TopicResourceGuardAttestation(guard, target.physicalTopic(), partition));
            final var context = new TargetChannelIdentity.Context(
                    template.sourceShard(),
                    template.target(),
                    template.domain(),
                    template.accountingIncarnation(),
                    template.dispatchCompatibilityRef(),
                    template.controlScopeRef(),
                    template.kind(),
                    template.channelSlot(),
                    template.channelGeneration(),
                    template.evidenceGeneration(),
                    guardDigest);
            final var cert = material.resolve("client-cert-chain.pem");
            final var key = material.resolve("client-key.pk8.pem");
            assertEquals(PosixFilePermissions.fromString("rw-------"), Files.getPosixFilePermissions(key));
            final var leaf = certificate(cert);
            assertEquals("CN=" + ROLE, leaf.getSubjectX500Principal().getName());
            final var producerName = new String(context.producerIdentity(), java.nio.charset.StandardCharsets.UTF_8);
            final var original = journalResource();
            final byte[] probe;
            try (var client = clientBuilder(endpoint)
                            .authentication(new AuthenticationTls(cert.toString(), key.toString()))
                            .tlsTrustCertsFilePath(root.resolve("ca.pem").toString())
                            .build();
                    var business = PulsarClientArtifactProducerFactory.create(
                            client,
                            target.authenticatedClusterId(),
                            target.resourceIncarnation(),
                            target.physicalTopic(),
                            target.physicalTopicCreationTimestamp(),
                            producerName);
                    var writer = PulsarClientArtifactProducerFactory.createExclusiveJournal(
                            client,
                            original.authenticatedClusterId(),
                            original.resourceIncarnation(),
                            original.physicalTopic(),
                            original.physicalTopicCreationTimestamp(),
                            "native-journal-probe")) {
                assertEquals(producerName, business.getProducerName());
                assertEquals(target.physicalTopic(), business.getTopic());
                assertEquals(original.physicalTopic(), writer.getTopic());
                probe = CanonicalProtobuf.message(out -> {
                    CanonicalProtobuf.bytes(out, 1, Bytes.utf8(endpoint));
                    CanonicalProtobuf.bytes(out, 2, physical.canonicalBytes());
                    CanonicalProtobuf.bytes(out, 3, Bytes.utf8(business.getProducerName()));
                    CanonicalProtobuf.bytes(out, 4, journal.canonicalBytes());
                    CanonicalProtobuf.bytes(out, 5, Bytes.utf8(writer.getProducerName()));
                    CanonicalProtobuf.bytes(out, 6, Bytes.utf8(ROLE));
                });
            }
            final var authorization =
                    TargetPulsarMtlsRealTest.authorize(context, profile, reference, leaf, material, probe, validUntil);
            return new PublishingCredential(
                    authorization.channel(), resolve(root, endpoint, physical, authorization), endpoint);
        }
    }

    public record PublishingCredential(
            TargetChannelIdentity channel, LocalBrokerMtlsResolver.Receipt receipt, String endpoint) {
        public PulsarClient openClient() throws PulsarClientException {
            requireActive();
            receipt.requirePulsarEndpoint(endpoint);
            final byte[] cert = receipt.certificateChainPem();
            final byte[] key = receipt.privateKeyPem();
            final byte[] ca = receipt.serverTrustPem();
            return clientBuilder(endpoint)
                    .authentication(new AuthenticationTls(
                            () -> new ByteArrayInputStream(cert),
                            () -> new ByteArrayInputStream(key),
                            () -> new ByteArrayInputStream(ca)))
                    .build();
        }

        public void requireActive() {
            receipt.requireChannel(channel, now());
        }
    }

    private static org.apache.pulsar.client.api.ClientBuilder clientBuilder(String endpoint) {
        return PulsarClient.builder()
                .serviceUrl(endpoint)
                .enableTlsHostnameVerification(true)
                .allowTlsInsecureConnection(false)
                .ioThreads(1)
                .listenerThreads(1)
                .operationTimeout(TIMEOUT_MS, TimeUnit.MILLISECONDS);
    }

    private void useOwnedClient(
            String endpoint, String topic, Authorization authorization, LocalBrokerMtlsResolver.Receipt receipt)
            throws Exception {
        final var workerValues = TargetWorkerRuntimeConfigTest.values(data);
        workerValues.put("worker.hardCap.BUFFERED_BYTES", Long.toString(16 * MIB));
        workerValues.put("worker.hardCap.OTHER_NATIVE_BYTES", Long.toString(16 * MIB));
        workerValues.put("worker.otherNativeBytes", Long.toString(16 * MIB));
        final long rss = Long.parseLong(workerValues.get("worker.processRssBytes")) + 16 * MIB;
        workerValues.put("worker.processRssBytes", Long.toString(rss));
        workerValues.put("worker.cgroupBytes", Long.toString(rss + 64));
        final var worker = TargetWorkerRuntimeConfigLoader.load(workerValues);
        final var envelope = worker.resources();
        final var observation = new WorkerRuntimeResourceObservation(
                envelope.certifiedJvmHeapBytes(),
                envelope.maxDirectMemoryBytes(),
                1,
                envelope.effectiveCgroupMemoryLimitBytes(),
                envelope.maxProcessOpenFiles(),
                envelope.maxFilesystemBytes(),
                envelope.maxFilesystemBytes());
        final var io = new ThreadPoolExecutor(
                1, 1, 0, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(8), new ThreadPoolExecutor.AbortPolicy());
        try (var resources = new SharedRocksDbResources(worker.store(), envelope, observation)) {
            final var classes = worker.newWorkClasses(System::nanoTime);
            final var baseline = resources.nativeResourceLedger().snapshot();
            final long[] amounts = new long[CapacityDimension.COUNT];
            amounts[CapacityDimension.OPEN_FILES.wireValue() - 1] = 2;
            amounts[CapacityDimension.ADAPTER_CONNECTIONS.wireValue() - 1] = 2;
            amounts[CapacityDimension.ADAPTER_THREADS.wireValue() - 1] = 8;
            amounts[CapacityDimension.BUFFERED_BYTES.wireValue() - 1] = 8 * MIB + receipt.retainedBytes();
            amounts[CapacityDimension.OTHER_NATIVE_BYTES.wireValue() - 1] = MIB;
            final var cost = new CapacityVector(amounts);
            final long[] fixed = new long[CapacityDimension.COUNT];
            fixed[CapacityDimension.ADAPTER_PRODUCERS.wireValue() - 1] =
                    worker.systemWriter().writers();
            final var budget = new TargetDestinationSdkBudget(
                    worker, List.of(), new CapacityVector(fixed), CapacityVector.empty(), cost, 1, classes, resources);
            final var settings = new PulsarClientArtifactOwnedBackendGroup.Settings(
                    "target-mtls", endpoint, "standalone", 1, 1, 1, 2, 1, 8 * MIB, TIMEOUT_MS, 2);
            final var group = PulsarClientArtifactOwnedBackendGroup.openVerifiedMtls(
                    settings,
                    authorization.binding(),
                    Bytes.hexToBytes("5b29e7a099ade49348d7f1eb1a78e51d1a1fb6ff8ecd7b538ddc588f697092fc"),
                    receipt,
                    TargetPulsarMtlsRealTest::now,
                    () -> receipt.requireChannel(authorization.channel(), now()),
                    budget,
                    cost,
                    classes,
                    resources,
                    io);
            try {
                final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(TIMEOUT_MS);
                while (!group.finishStartup()) {
                    if (System.nanoTime() - deadline >= 0) {
                        throw new IllegalStateException("owned P1 startup did not complete");
                    }
                    LockSupport.parkNanos(TimeUnit.MILLISECONDS.toNanos(2));
                }
                assertSame(receipt, group.credentialReceipt());
                assertEquals(cost, budget.usage());
                assertEquals(1, budget.clients());
                assertEquals(
                        baseline.otherNativeBytes() + MIB,
                        resources.nativeResourceLedger().snapshot().otherNativeBytes());
                final var client = group.nativeClientForFactory();
                assertEquals(
                        List.of(topic),
                        client.getPartitionsForTopic(topic, false).get(TIMEOUT_MS, TimeUnit.MILLISECONDS));
            } finally {
                group.closeBeforeHostBinding().get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
            }
            assertTrue(group.nativeResourcesTerminated());
            assertTrue(group.resourcesTerminated());
            assertNull(group.cleanupFailure());
            group.closeBeforeHostBinding().get(TIMEOUT_MS, TimeUnit.MILLISECONDS);
            assertEquals(0, budget.clients());
            assertEquals(CapacityVector.empty(), budget.usage());
            assertEquals(baseline, resources.nativeResourceLedger().snapshot());
        } finally {
            io.shutdown();
            assertTrue(io.awaitTermination(TIMEOUT_MS, TimeUnit.MILLISECONDS));
        }
    }

    private static TrustedUtcIntervalEvidence now() {
        final long millis = System.currentTimeMillis();
        return new TrustedUtcIntervalEvidence(
                millis,
                millis,
                TrustedUtcIntervalEvidence.Source.CERTIFIED_HOST_CLOCK,
                Bytes.utf8("p1-mtls-test"),
                1,
                1,
                1,
                Bytes.sha256(Bytes.utf8("test clock")),
                0,
                null);
    }

    private static X509Certificate certificate(Path file) throws Exception {
        try (var in = Files.newInputStream(file)) {
            return (X509Certificate) CertificateFactory.getInstance("X.509").generateCertificate(in);
        }
    }

    private static String required(String key) {
        return Objects.requireNonNull(System.getenv("NEREUS_DELAY_P1_MTLS_" + key), key);
    }

    private record Authorization(
            ProfileSemanticEnvelope profile,
            CredentialBinding binding,
            CredentialBindingProtection protection,
            TargetChannelIdentity channel,
            CredentialAttestationTrustSet trust)
            implements ProfileCatalog {
        @Override
        public ProfileSemanticEnvelope resolve(ProfileRef reference) {
            return profile.ref().equals(reference) ? profile : null;
        }

        @Override
        public CredentialBinding resolveBinding(ProfileRef reference, long generation) {
            return profile.ref().equals(reference) && generation == binding.secretGeneration() ? binding : null;
        }

        @Override
        public CredentialBindingHead resolveHead(ProfileRef reference) {
            return null;
        }

        @Override
        public CredentialBindingProtection resolveProtection(ProfileRef reference, long generation) {
            return resolveBinding(reference, generation) == null ? null : protection;
        }
    }
}
