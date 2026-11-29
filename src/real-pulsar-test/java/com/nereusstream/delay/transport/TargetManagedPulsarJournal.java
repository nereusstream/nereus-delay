package com.nereusstream.delay.transport;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.nereusstream.delay.adapter.PulsarJournalResource;
import com.nereusstream.delay.protocol.BrokerResourceIdentity;
import com.nereusstream.delay.protocol.PulsarBrokerResourceIdentity;
import com.nereusstream.delay.protocol.ShardId;
import java.net.http.HttpClient;
import java.net.http.HttpResponse;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.Base64;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.pulsar.client.api.PulsarClient;
import org.apache.pulsar.client.api.PulsarClientException;

/** One disposable, actually partitioned Target Journal; the Source/Owner authority is a held fixture input. */
public final class TargetManagedPulsarJournal implements AutoCloseable {
    private static final int PARTITIONS = 4;
    private static final Duration IO_TIMEOUT = Duration.ofSeconds(15);
    private final ShardId shard;
    private final PulsarJournalResource resource;
    private final BrokerResourceIdentity brokerResource;
    private final String parentPath;
    private final String physicalPath;
    private final String writerName;
    private final String replaySubscription;
    private final JsonObject properties;
    private final HttpClient admin;
    private final PulsarClient client;
    private boolean parentCreated;
    private boolean resourceBound;
    private volatile boolean closing;
    private CompletableFuture<Void> clientClose;

    public TargetManagedPulsarJournal(String serviceUrl, String adminUrl, String topic, ShardId shard)
            throws Exception {
        this.shard = Objects.requireNonNull(shard, "original Source Shard");
        if (shard.partition() != 3 || topic == null || !topic.matches("[A-Za-z0-9._-]+")) {
            throw new IllegalArgumentException("component Journal requires Source Shard 3 and one unique topic name");
        }
        final String cluster = PulsarClientArtifactClientBuilder.clusterId();
        final byte[] incarnation = new byte[32];
        new SecureRandom().nextBytes(incarnation);
        final long createdAt = System.currentTimeMillis();
        final String physicalTopic = "persistent://public/default/" + topic + "-partition-3";
        resource = new PulsarJournalResource(cluster, incarnation, physicalTopic, createdAt, shard.partition());
        brokerResource = BrokerResourceIdentity.pulsar(
                new PulsarBrokerResourceIdentity(cluster, incarnation, physicalTopic, createdAt));
        parentPath = (adminUrl.endsWith("/") ? adminUrl.substring(0, adminUrl.length() - 1) : adminUrl)
                + "/admin/v2/persistent/public/default/" + topic;
        physicalPath = parentPath + "-partition-3";
        writerName = "managed-journal-writer-" + topic;
        replaySubscription = "managed-journal-replay-" + topic;
        properties = new JsonObject();
        properties.addProperty("nereus.resource.guard.version", "1");
        properties.addProperty(
                "nereus.resource.incarnation",
                Base64.getUrlEncoder().withoutPadding().encodeToString(incarnation));
        properties.addProperty("nereus.resource.created-at", Long.toUnsignedString(createdAt));
        admin = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
        try {
            createParent();
            requirePartitionCount();
            final var guarded = request(physicalPath + "/resourceGuard", "PUT", properties.toString());
            if (guarded.statusCode() < 200 || guarded.statusCode() >= 300) {
                throw failure("bind this exact physical Journal guard", guarded);
            }
            requirePhysicalProperties();
            resourceBound = true;
            client = PulsarClientArtifactClientBuilder.builder(serviceUrl).build();
        } catch (Exception | Error failure) {
            if (parentCreated) {
                try {
                    deleteParent();
                } catch (Exception | Error cleanup) {
                    failure.addSuppressed(cleanup);
                }
            }
            admin.close();
            throw failure;
        }
    }

    public PulsarJournalResource resource() {
        return resource;
    }

    public BrokerResourceIdentity brokerResource() {
        return brokerResource;
    }

    /** Configures only the disposable Journal topic. Admission may be signed after the effective policy is read. */
    public void configureResolutionRetention(long minimumMs) throws Exception {
        final int minutes = Math.toIntExact(Math.ceilDiv(minimumMs, TimeUnit.MINUTES.toMillis(1)));
        final var retention = request(
                parentPath + "/retention",
                "POST",
                "{\"retentionTimeInMinutes\":" + minutes + ",\"retentionSizeInMB\":-1}");
        final var ttl = request(parentPath + "/messageTTL?messageTTL=0", "POST", "");
        if (retention.statusCode() / 100 != 2 || ttl.statusCode() / 100 != 2) {
            throw new IllegalStateException("cannot bind this Journal's retention and TTL policies: "
                    + retention.statusCode() + "/" + ttl.statusCode());
        }
        for (int attempt = 0; attempt < 40; attempt++) {
            if (effectiveResolutionRetention(minimumMs)) {
                requireResolutionRetention(minimumMs);
                return;
            }
            TimeUnit.MILLISECONDS.sleep(250);
        }
        throw new IllegalStateException("original Journal retention and TTL policies did not converge");
    }

    public void requireResolutionRetention(long minimumMs) throws Exception {
        requireOpen();
        requirePartitionCount();
        requirePhysicalProperties();
        if (!effectiveResolutionRetention(minimumMs)) {
            throw new IllegalStateException(
                    "original Journal policy does not protect the admitted retention range " + minimumMs + " ms");
        }
    }

    private boolean effectiveResolutionRetention(long minimumMs) throws Exception {
        final var retention = request(parentPath + "/retention?applied=true", "GET", "");
        final var ttl = request(parentPath + "/messageTTL?applied=true", "GET", "");
        if (retention.statusCode() != 200
                || ttl.statusCode() != 200
                || !ttl.body().strip().equals("0")) {
            return false;
        }
        final var applied = JsonParser.parseString(retention.body()).getAsJsonObject();
        return TimeUnit.MINUTES.toMillis(applied.get("retentionTimeInMinutes").getAsInt()) >= minimumMs
                && applied.get("retentionSizeInMB").getAsLong() == -1;
    }

    /** The original SDK owns its producer/readers; callers close that Journal before reopening the same names. */
    public PulsarClientArtifactAttemptJournal open(Runnable originalSourceProtection) throws PulsarClientException {
        final Runnable protection = Objects.requireNonNull(originalSourceProtection, "original Source protection");
        requireOpen();
        protection.run();
        return PulsarClientArtifactAttemptJournal.openTarget(
                client,
                shard,
                resource,
                writerName,
                replaySubscription,
                IO_TIMEOUT,
                16,
                4L << 20,
                (actualShard, actualResource) -> {
                    requireOpen();
                    if (!shard.equals(actualShard) || !resource.sameIdentity(actualResource)) {
                        throw new IllegalStateException("Target Journal writer changed its original Source/resource");
                    }
                    protection.run();
                    requireOpen();
                });
    }

    public void requireOpen() {
        if (closing || !parentCreated || !resourceBound || client.isClosed()) {
            throw new IllegalStateException("original managed Journal resource/client rights are no longer held");
        }
    }

    private void createParent() throws Exception {
        for (int attempt = 0; attempt < 40; attempt++) {
            final var response = request(parentPath + "/partitions", "PUT", Integer.toString(PARTITIONS));
            if (response.statusCode() >= 200 && response.statusCode() < 300) {
                parentCreated = true;
                return;
            }
            if (response.statusCode() != 412 && response.statusCode() != 503) {
                throw failure("create this unique partitioned Journal", response);
            }
            TimeUnit.MILLISECONDS.sleep(250);
        }
        throw new IllegalStateException("original P1 partitioned Journal creation did not converge");
    }

    private void requirePartitionCount() throws Exception {
        final var response = request(parentPath + "/partitions", "GET", "");
        if (response.statusCode() != 200) {
            throw failure("read this Journal's actual partition metadata", response);
        }
        final var metadata = JsonParser.parseString(response.body()).getAsJsonObject();
        if (metadata.get("partitions").getAsInt() != PARTITIONS) {
            throw new IllegalStateException("actual Journal parent does not contain the original four partitions");
        }
    }

    private void requirePhysicalProperties() throws Exception {
        final var response = request(physicalPath + "/properties", "GET", "");
        if (response.statusCode() != 200) {
            throw failure("read this exact physical Journal guard", response);
        }
        final var actual = JsonParser.parseString(response.body()).getAsJsonObject();
        for (var property : properties.entrySet()) {
            if (!property.getValue().equals(actual.get(property.getKey()))) {
                throw new IllegalStateException("physical Journal guard differs at " + property.getKey());
            }
        }
    }

    private HttpResponse<String> request(String path, String method, String body) throws Exception {
        return PulsarClientArtifactAdminHttp.request(admin, path, method, body, IO_TIMEOUT);
    }

    private void deleteParent() throws Exception {
        requirePartitionCount();
        if (resourceBound) {
            requirePhysicalProperties();
        }
        final var response = request(parentPath + "/partitions?force=true", "DELETE", "");
        if (response.statusCode() >= 300 && response.statusCode() != 404) {
            throw failure("delete only this original Journal parent/partitions", response);
        }
        parentCreated = false;
        resourceBound = false;
    }

    private static IllegalStateException failure(String operation, HttpResponse<String> response) {
        return new IllegalStateException(
                operation + " failed with HTTP " + response.statusCode() + ": " + response.body());
    }

    private static void await(CompletableFuture<Void> original) {
        try {
            original.get(30, TimeUnit.SECONDS);
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(
                    "original Journal client close was interrupted before actual completion", failure);
        } catch (ExecutionException | TimeoutException failure) {
            throw new IllegalStateException("original Journal client close has not completed successfully", failure);
        }
    }

    @Override
    public void close() {
        closing = true;
        if (clientClose == null) {
            clientClose = client.closeAsync();
        }
        await(clientClose);
        try {
            if (parentCreated) {
                try {
                    deleteParent();
                } catch (Exception failure) {
                    throw new IllegalStateException("original partitioned Journal cleanup failed", failure);
                }
            }
        } finally {
            admin.close();
        }
    }
}
