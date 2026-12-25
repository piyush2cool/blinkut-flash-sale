package com.blinkut.common;

import java.time.Instant;
import java.util.UUID;

public record EventEnvelope(
        int schema_version,
        UUID event_id,
        String event_type,
        Instant occurred_at,
        String aggregate_type,
        String aggregate_id,
        long aggregate_sequence,
        String partition_key,
        String correlation_id,
        Object payload) {
}
