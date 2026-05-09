package dev.aura.conflictdetector.service;

import dev.aura.common.kafka.Topics;
import dev.aura.common.model.EventEnvelope;
import dev.aura.common.model.EventTypes;
import dev.aura.common.util.Json;
import dev.aura.conflictdetector.db.CatalogItemRepository;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
public class DesiredChangeConsumer {
    private static final Duration WINDOW = Duration.ofSeconds(10);

    private final CatalogItemRepository catalog;
    private final KafkaTemplate<String, String> kafka;

    private final Map<String, Pending> pendingByEntity = new ConcurrentHashMap<>();

    public DesiredChangeConsumer(CatalogItemRepository catalog, KafkaTemplate<String, String> kafka) {
        this.catalog = catalog;
        this.kafka = kafka;
    }

    @KafkaListener(topics = Topics.CATALOG_DESIRED_V1, containerFactory = "kafkaListenerContainerFactory")
    public void onDesired(String key, String raw, Acknowledgment ack) {
        EventEnvelope env;
        try {
            env = Json.mapper().readValue(raw, EventEnvelope.class);
        } catch (Exception e) {
            ack.acknowledge();
            return;
        }

        String entityId = env.entityId();
        if (entityId == null) {
            ack.acknowledge();
            return;
        }

        long currentVersion = catalog.findById(entityId).map(e -> e.getStateVersion()).orElse(0L);
        Long expected = null;
        Object expectedObj = env.payload().get("expectedStateVersion");
        if (expectedObj instanceof Number n) expected = n.longValue();

        boolean versionMismatch = expected != null && expected != currentVersion;

        Pending prev = pendingByEntity.get(entityId);
        Instant now = Instant.now();
        if (versionMismatch) {
            publishConflict(entityId, List.of(env.eventId()), List.of("VERSION_MISMATCH"));
            ack.acknowledge();
            return;
        }

        if (prev != null && Duration.between(prev.at, now).compareTo(WINDOW) <= 0) {
            publishConflict(entityId, List.of(prev.eventId, env.eventId()), List.of("FIELD_COLLISION"));
            pendingByEntity.remove(entityId);
            ack.acknowledge();
            return;
        }

        // v1: always start a "session", even for single desired change, so the system is uniform.
        publishConflict(entityId, List.of(env.eventId()), List.of("NO_CONFLICT"));
        pendingByEntity.put(entityId, new Pending(env.eventId(), now));
        ack.acknowledge();
    }

    private void publishConflict(String entityId, List<UUID> candidateEventIds, List<String> reasonCodes) {
        Map<String, Object> payload = new HashMap<>();
        payload.put("conflictId", UUID.randomUUID().toString());
        payload.put("conflictReasonCodes", reasonCodes);
        payload.put("candidateDesiredEventIds", candidateEventIds.stream().map(UUID::toString).toList());
        payload.put("deadlineAt", Instant.now().plusSeconds(20).toString());

        EventEnvelope out = new EventEnvelope(
                UUID.randomUUID(),
                EventTypes.CATALOG_CONFLICT_V1,
                1,
                Instant.now(),
                "CATALOG_ITEM",
                entityId,
                "conflict-detector",
                UUID.randomUUID().toString(),
                null,
                payload
        );
        kafka.send(Topics.CATALOG_CONFLICT_V1, entityId, Json.toString(out));
    }

    private record Pending(UUID eventId, Instant at) {}
}
