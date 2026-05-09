package dev.aura.common.model;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

public record EventEnvelope(
        UUID eventId,
        String eventType,
        int schemaVersion,
        Instant occurredAt,
        String entityType,
        String entityId,
        String sourceService,
        String correlationId,
        UUID causationId,
        Map<String, Object> payload
) {
}

