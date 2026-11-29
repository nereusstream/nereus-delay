package com.nereusstream.delay.runtime;

import com.nereusstream.delay.ownership.OxiaControlTargetRegistrationAuthority;
import com.nereusstream.delay.ownership.OxiaSyncControlTargetRegistrationBackend;
import com.nereusstream.delay.ownership.OxiaSyncOwnerLeaseBackend;
import com.nereusstream.delay.ownership.TargetReceiptCurrentManagement;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.ControlAuthorizationContext;
import com.nereusstream.delay.protocol.ControlRole;
import com.nereusstream.delay.protocol.ControlRoleSet;
import com.nereusstream.delay.protocol.PreparedControlOperation;
import com.nereusstream.delay.protocol.SourcePosition;
import com.nereusstream.delay.protocol.TargetKafkaReceiptControlArtifact;
import com.nereusstream.delay.protocol.TargetKafkaReceiptManagementImage;
import com.nereusstream.delay.protocol.TargetKafkaReceiptProtection;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyFactory;
import java.security.PublicKey;
import java.security.spec.X509EncodedKeySpec;
import java.time.Duration;
import java.util.Arrays;
import java.util.Properties;
import java.util.concurrent.atomic.AtomicReference;

/** Writer probe compiled against the actual pre-guard classes and launched in a separate JVM. */
public final class TargetKafkaLegacyCatalogFixture {
    static final int KEY_VERSION = 1;
    static final long POLICY_VERSION = 1;
    static final ControlRoleSet ROLES =
            ControlRoleSet.of(ControlRole.PLATFORM_OPERATOR, ControlRole.TENANT_POLICY_ADMINISTRATOR);
    static final OxiaSyncTargetKafkaReceiptProtectionCatalog.Limits LIMITS =
            new OxiaSyncTargetKafkaReceiptProtectionCatalog.Limits(
                    32 << 20, 128, 8, 4, 4, Bytes.sha256(Bytes.utf8("isolated K2 catalog capacity")));

    private TargetKafkaLegacyCatalogFixture() {}

    public static void main(String[] args) throws Exception {
        if (args.length != 3) {
            throw new IllegalArgumentException("expected isolated endpoint, catalog prefix and fixture directory");
        }
        final var identity = new Properties();
        try (var input = OxiaSyncTargetKafkaReceiptProtectionCatalog.class.getResourceAsStream(
                "/META-INF/nereus-delay-source-identity.properties")) {
            identity.load(java.util.Objects.requireNonNull(input, "original legacy runtime identity"));
        }
        if (!"6036f0d0d7ceb730f520f6d4fa4700518755e7f5".equals(identity.getProperty("sourceCommit"))
                || !"true".equals(identity.getProperty("trackedSourceClean"))) {
            throw new IllegalStateException("legacy writer classes must come from the clean pre-guard source lock");
        }
        final var directory = Path.of(args[2]);
        final var artifact =
                TargetKafkaReceiptControlArtifact.decode(Files.readAllBytes(directory.resolve("management.artifact")));
        final var key = KeyFactory.getInstance("Ed25519")
                .generatePublic(new X509EncodedKeySpec(Files.readAllBytes(directory.resolve("control.pub"))));
        try (var handle = connect(args[0], args[1] + "/legacy-session")) {
            final byte[] session = handle.sessionIdentity();
            final var catalog = new OxiaSyncTargetKafkaReceiptProtectionCatalog(
                    handle, args[1], trust(handle, args[1], directory, artifact, key), LIMITS);
            final var installation = catalog.beginManagement(artifact);
            final var managed = installation.management();
            if (!installation.fresh()
                    || managed.state() != OxiaSyncTargetKafkaReceiptProtectionCatalog.INSTALLING
                    || managed.revision() != 1
                    || !Arrays.equals(managed.artifact().canonicalBytes(), artifact.canonicalBytes())) {
                throw new IllegalStateException("pre-guard writer did not establish the original INSTALLING row");
            }
            final String rootKey = args[1] + "/target-kafka-receipt-storage";
            final var root = handle.client().get(rootKey);
            if (root == null
                    || root.version().sessionId().isPresent()
                    || handle.client().get(rootKey + "-guard") != null) {
                throw new IllegalStateException("pre-guard writer did not leave an unguarded persistent Root");
            }
            Files.writeString(
                    directory.resolve("legacy-root.txt"),
                    root.key() + "\n"
                            + root.version().versionId() + "\n"
                            + Bytes.hex(Bytes.sha256(root.value())) + "\n"
                            + Bytes.hex(Bytes.sha256(managed.installationId())) + "\n"
                            + Bytes.hex(Bytes.sha256(session)) + "\n");
        }
    }

    static OxiaSyncOwnerLeaseBackend.ClientHandle connect(String endpoint, String prefix) throws Exception {
        return OxiaSyncOwnerLeaseBackend.connect(
                endpoint, "default", "legacy-receipt-catalog", Duration.ofSeconds(15), Duration.ofSeconds(5), prefix);
    }

    static OxiaControlTargetRegistrationAuthority registrations(
            OxiaSyncOwnerLeaseBackend.ClientHandle handle, String prefix) {
        return new OxiaControlTargetRegistrationAuthority(
                new OxiaSyncControlTargetRegistrationBackend(handle, prefix + "/registrations"));
    }

    static ControlAuthorizationContext actor(TargetKafkaReceiptControlArtifact artifact) {
        final var author = artifact.control().author();
        if (!Arrays.equals(author.authenticatedRoleSetHash(), ROLES.digest())) {
            throw new IllegalStateException("fixture authorization does not carry its exact original roles");
        }
        return new ControlAuthorizationContext(author.operationActorIdHash(), ROLES, author.tenantResourceScopeHash());
    }

    static TargetKafkaReceiptProtectionTrust trust(
            OxiaSyncOwnerLeaseBackend.ClientHandle handle,
            String prefix,
            Path directory,
            TargetKafkaReceiptControlArtifact artifact,
            PublicKey key)
            throws Exception {
        final var actor = actor(artifact);
        final var current = new AtomicReference<TargetReceiptCurrentManagement>();
        final Runnable requireCurrent = () -> {
            handle.backend().assertConnectedSession();
            if (!artifact.verifySignature(key)
                    || System.currentTimeMillis() >= artifact.control().registrationRetryUntil()) {
                throw new IllegalStateException("fixture operator lease or authenticated deployment expired");
            }
        };
        current.set(TargetReceiptCurrentManagement.load(
                TargetReceiptCurrentManagement.prepare(directory.resolve("current.properties")),
                () -> snapshot(actor, POLICY_VERSION, current.get().policyDigest(), requireCurrent),
                requireCurrent));
        return new TargetKafkaReceiptProtectionTrust(
                registrations(handle, prefix),
                (version, at) -> version == KEY_VERSION && at.equals(artifact.authorizedAt()) ? key : null,
                (operation, at) -> exact(operation, at, artifact) ? actor : null,
                new TargetKafkaReceiptProtectionTrust.ReceiptScope() {
                    @Override
                    public void requireCovered(
                            TargetKafkaReceiptProtection protection,
                            PreparedControlOperation operation,
                            ControlAuthorizationContext caller,
                            SourcePosition at) {
                        throw new IllegalStateException("fixture has no protection publication authority");
                    }

                    @Override
                    public void requireManagementCovered(
                            TargetKafkaReceiptManagementImage image,
                            PreparedControlOperation operation,
                            ControlAuthorizationContext caller,
                            SourcePosition at) {
                        if (!exact(operation, at, artifact)
                                || !caller.equals(actor)
                                || !Arrays.equals(image.canonicalBytes(), artifact.image())) {
                            throw new IllegalStateException("fixture loses the exact acquired management scope");
                        }
                    }
                },
                (protection, operation, at) -> {
                    throw new IllegalStateException("fixture has no original active management protection");
                },
                current.get());
    }

    private static boolean exact(
            PreparedControlOperation operation, SourcePosition at, TargetKafkaReceiptControlArtifact artifact) {
        return Arrays.equals(operation.canonicalBytes(), artifact.control().canonicalBytes())
                && at.equals(artifact.authorizedAt());
    }

    static TargetReceiptCurrentManagement.Snapshot snapshot(
            ControlAuthorizationContext actor, long version, byte[] digest, Runnable requireCurrent) {
        return new TargetReceiptCurrentManagement.Snapshot() {
            @Override
            public ControlAuthorizationContext context() {
                return actor;
            }

            @Override
            public long policyVersion() {
                return version;
            }

            @Override
            public byte[] policyDigest() {
                return Bytes.copy(digest);
            }

            @Override
            public void requireCurrent() {
                requireCurrent.run();
            }
        };
    }
}
