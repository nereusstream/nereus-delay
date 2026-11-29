package com.nereusstream.delay.runtime;

import static com.nereusstream.delay.runtime.TargetBaselinePublicationRealKafkaTest.required;
import static org.junit.jupiter.api.Assertions.assertEquals;
import com.nereusstream.delay.ownership.TargetSdkArtifactIdentity;
import com.nereusstream.delay.protocol.Bytes;
import com.nereusstream.delay.protocol.KafkaSourcePosition;
import com.nereusstream.delay.protocol.PreparedCommand;
import com.nereusstream.delay.protocol.PublishEvidence;
import com.nereusstream.delay.protocol.PublishEvidenceKind;
import com.nereusstream.delay.protocol.SystemMutation;
import com.nereusstream.delay.transport.TargetBaselineKafkaBroker;
import com.nereusstream.delay.transport.TargetBaselinePulsarBroker;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import org.apache.pulsar.client.api.GuardedMessageId;
import org.apache.pulsar.client.impl.ProducerImpl;
import org.apache.pulsar.common.api.proto.CommandSendReceipt;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Actual Kafka Source and guarded P1 ordinary destination; deployment/material permissions remain test inputs. */
class TargetBaselinePulsarPublicationRealTest {
    @TempDir
    Path directory;

    @Test
    @Tag("real-service")
    void sourceAppliedBaselineAdmissionPublishesToPulsarAndSettlesOriginalOutcome() throws Exception {
        TargetBaselinePublicationRealKafkaTest.requireSdk();
        requirePulsarSdk();
        final var identity = new TargetProtocolStoreTestFixture();
        try (var source = new TargetBaselineKafkaBroker(
                        required("kafkaBootstrap"),
                        required("kafkaSourceTopic"),
                        required("kafkaTargetTopic"),
                        identity.scope.shard());
                var target = new TargetBaselinePulsarBroker(
                        required("pulsarServiceUrl"), required("pulsarAdminUrl"), required("pulsarTargetTopic"));
                var state = TargetBaselinePublicationFixture.open(
                        directory,
                        target.target(),
                        TargetBaselinePublicationRealKafkaTest.artifacts(),
                        new TargetBaselinePublicationFixture.Source() {
                            @Override
                            public KafkaSourcePosition append(SystemMutation mutation) throws Exception {
                                return source.append(mutation);
                            }

                            @Override
                            public KafkaSourcePosition append(PreparedCommand command) throws Exception {
                                return source.append(command);
                            }
                        })) {
            final var delivered = TargetBaselinePublicationRealKafkaTest.deliver(
                    state, target.target(), () -> target.adapter(state.channel()), target::requirePublished);
            assertEquals(
                    PublishEvidenceKind.PULSAR_SEND_ACK,
                    PublishEvidence.decode(delivered.actualResult().evidence()).evidenceKind());
            assertEquals(5, state.admissionSource().offset());
            assertEquals(6, state.outcomeSource().offset());
            source.requireOriginal(state.admission(), state.admissionSource());
            source.requireOriginal(state.outcome(), state.outcomeSource());
            state.assertPublished();
            System.out.println("P1 Target ordinary BASELINE: real Kafka Source Admission5 -> guarded Pulsar SEND/"
                    + "independent native record -> original signed Source Outcome6 APPLIED; retained budget and "
                    + "inflight=0 verified. No Managed Journal/Native or full Host/M qualification.");
        }
    }

    private static void requirePulsarSdk() throws Exception {
        final String[] jars = required("pulsarClientClasspath").split(java.io.File.pathSeparator);
        if (jars.length != 3) {
            throw new IllegalStateException("P1 fixture requires the three explicitly locked SDK artifacts");
        }
        final Class<?>[] origins = {ProducerImpl.class, GuardedMessageId.class, CommandSendReceipt.class};
        for (int index = 0; index < jars.length; index++) {
            final byte[] hash = Bytes.sha256(Files.readAllBytes(Path.of(jars[index])));
            TargetSdkArtifactIdentity.requireExact(origins[index], hash);
            System.out.println("P1 actual SDK " + origins[index].getName() + ": "
                    + HexFormat.of().formatHex(hash) + " from "
                    + origins[index].getProtectionDomain().getCodeSource().getLocation());
        }
    }
}
