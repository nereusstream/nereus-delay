package com.nereusstream.delay.transport;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.impl.BatchMessageIdImpl;
import org.apache.pulsar.client.impl.ChunkMessageIdImpl;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.junit.jupiter.api.Test;

class PulsarClientArtifactAttemptJournalTailTest {
    @Test
    void recognizesOnlyGlobalOrExactPartitionEarliest() {
        assertTrue(PulsarClientArtifactAttemptJournal.emptyNativeTail(MessageId.earliest, 3));
        assertTrue(PulsarClientArtifactAttemptJournal.emptyNativeTail(new MessageIdImpl(-1, -1, 3), 3));
        assertFalse(PulsarClientArtifactAttemptJournal.emptyNativeTail(new MessageIdImpl(-1, -1, 2), 3));
        assertFalse(PulsarClientArtifactAttemptJournal.emptyNativeTail(new MessageIdImpl(9, -1, 3), 3));
        assertFalse(PulsarClientArtifactAttemptJournal.emptyNativeTail(new MessageIdImpl(9, 0, 3), 3));
        assertFalse(PulsarClientArtifactAttemptJournal.emptyNativeTail(MessageId.latest, 3));
        assertFalse(PulsarClientArtifactAttemptJournal.emptyNativeTail(new BatchMessageIdImpl(-1, -1, 3, 0), 3));
        final var firstChunk = new MessageIdImpl(9, 0, 3);
        assertFalse(PulsarClientArtifactAttemptJournal.emptyNativeTail(
                new ChunkMessageIdImpl(firstChunk, new MessageIdImpl(-1, -1, -1)), 3));
        assertFalse(PulsarClientArtifactAttemptJournal.emptyNativeTail(
                new ChunkMessageIdImpl(firstChunk, new MessageIdImpl(-1, -1, 3)), 3));
        assertFalse(PulsarClientArtifactAttemptJournal.emptyNativeTail(null, 3));
    }
}
