package dev.aura.inventory.web;

import dev.aura.common.kafka.Topics;
import dev.aura.common.model.EventEnvelope;
import dev.aura.common.model.EventTypes;
import dev.aura.common.util.Json;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
public class DemoController {
    private final KafkaTemplate<String, String> kafka;

    public DemoController(KafkaTemplate<String, String> kafka) {
        this.kafka = kafka;
    }

    @PostMapping("/demo/propose")
    public Map<String, Object> propose(@RequestParam String productId) throws Exception {
        Map<String, Object> payload = new HashMap<>();
        payload.put("expectedStateVersion", null);
        payload.put("patch", Json.mapper().readTree("""[{"op":"replace","path":"/price","value":129.99},{"op":"replace","path":"/stock","value":2}]"""));
        payload.put("objectiveTag", "OPS");
        payload.put("priority", 60);
        payload.put("ttlMs", 30000);

        EventEnvelope env = new EventEnvelope(
                UUID.randomUUID(),
                EventTypes.CATALOG_DESIRED_CHANGE_V1,
                1,
                Instant.now(),
                "CATALOG_ITEM",
                productId,
                "inventory-service",
                UUID.randomUUID().toString(),
                null,
                payload
        );
        kafka.send(Topics.CATALOG_DESIRED_V1, productId, Json.toString(env));
        return Map.of("published", true, "productId", productId);
    }
}

