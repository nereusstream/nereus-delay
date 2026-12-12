package com.nereusstream.delay.store;

import com.nereusstream.delay.runtime.TargetSourceOperationEnvelope;
import org.rocksdb.RocksDBException;

/** Test-only bridge for Target backend failure boundaries. */
public final class TargetStoreBackendFailureTestBridge {
    private TargetStoreBackendFailureTestBridge() {}

    /** Fixed costs only. This has neither the original frame authority nor a Process reservation. */
    public static TargetStoreBackend.ReadPlan<TargetSourceOperationEnvelope.Bounds> fixedServicePlan(
            TargetStoreBackend backend, BoundedReadBudget budget, TargetStoreBackend.CommitGuard physical) {
        return backend.readServicePlan(budget, physical, reader -> {
            final var computed = TargetSourceOperationEnvelope.required(reader);
            reader.requireWithinElapsedBudget();
            return computed;
        });
    }

    public static void failNextCommitAfterNativeWrite(final TargetStoreBackend backend) {
        backend.injectNextNativeWriteForTesting((db, writeOptions, batch) -> {
            db.write(writeOptions, batch);
            throw new RocksDBException("synthetic Target native write response loss");
        });
    }
}
