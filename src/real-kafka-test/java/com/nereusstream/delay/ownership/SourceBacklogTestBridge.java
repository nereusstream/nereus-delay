package com.nereusstream.delay.ownership;

import java.util.function.Function;

/** Captures the active Store cut on the cache executor without constructing a Worker. */
public final class SourceBacklogTestBridge {
    private SourceBacklogTestBridge() {}

    public static boolean refresh(
            TargetSourceApplyRuntime source,
            TargetSourceBacklogCache cache,
            Function<TargetSourceBacklog.Cut, TargetSourceBacklogRead> factory) {
        return cache.refresh(
                source.acceptedAssignment().shardId(),
                () -> source.captureSourceBacklogCut(System::currentTimeMillis),
                factory);
    }
}
