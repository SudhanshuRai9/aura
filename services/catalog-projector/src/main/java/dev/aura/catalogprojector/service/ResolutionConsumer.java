package dev.aura.catalogprojector.service;

import com.fasterxml.jackson.databind.JsonNode;
import dev.aura.catalogprojector.db.CatalogItemEntity;
import dev.aura.catalogprojector.db.CatalogItemRepository;
import dev.aura.catalogprojector.db.ProcessedEventEntity;
import dev.aura.catalogprojector.db.ProcessedEventRepository;
import dev.aura.common.model.EventEnvelope;
import dev.aura.common.util.Json;
import dev.aura.common.util.JsonPatchUtil;
import java.time.Instant;
import java.util.UUID;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

@Component
public class ResolutionConsumer {
    private static final String CONSUMER = "catalog-projector";

    private final CatalogItemRepository catalogItems;
    private final ProcessedEventRepository processed;
    private final CatalogValidator validator;

    public ResolutionConsumer(CatalogItemRepository catalogItems, ProcessedEventRepository processed, CatalogValidator validator) {
        this.catalogItems = catalogItems;
        this.processed = processed;
        this.validator = validator;
    }

    @KafkaListener(topics = dev.aura.common.kafka.Topics.CATALOG_RESOLUTION_V1, containerFactory = "kafkaListenerContainerFactory")
    @Transactional
    public void onResolution(String key, String raw, Acknowledgment ack) {
        EventEnvelope env;
        try {
            env = Json.mapper().readValue(raw, EventEnvelope.class);
        } catch (Exception e) {
            ack.acknowledge();
            return;
        }

        String eventId = env.eventId() != null ? env.eventId().toString() : null;
        if (eventId == null || processed.existsByConsumerNameAndEventId(CONSUMER, eventId)) {
            ack.acknowledge();
            return;
        }

        String productId = env.entityId();
        CatalogItemEntity current = catalogItems.findById(productId)
                .orElseGet(() -> new CatalogItemEntity(productId, 0L, "{\"productId\":\"" + productId + "\",\"price\":100.0,\"stock\":10}", Instant.now()));

        JsonNode currentState;
        try {
            currentState = Json.mapper().readTree(current.getStateJson());
        } catch (Exception e) {
            currentState = Json.mapper().createObjectNode();
        }

        Object patchObj = env.payload().get("finalPatch");
        JsonNode patchNode = Json.mapper().valueToTree(patchObj);
        JsonNode nextState = JsonPatchUtil.apply(currentState, patchNode);

        var violations = validator.validate(nextState);
        if (!violations.isEmpty()) {
            // Resolution events should already be valid; if not, drop (v1 behavior).
            processed.save(new ProcessedEventEntity(CONSUMER, eventId, Instant.now()));
            ack.acknowledge();
            return;
        }

        current.setStateJson(nextState.toString());
        current.setStateVersion(current.getStateVersion() + 1);
        current.setUpdatedAt(Instant.now());
        catalogItems.save(current);
        processed.save(new ProcessedEventEntity(CONSUMER, eventId, Instant.now()));
        ack.acknowledge();
    }
}

