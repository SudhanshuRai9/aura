package dev.aura.agentcompliance.service;

import com.fasterxml.jackson.databind.JsonNode;
import dev.aura.common.kafka.Topics;
import dev.aura.common.model.EventEnvelope;
import dev.aura.common.model.EventTypes;
import dev.aura.common.util.Json;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Semaphore;
import org.springframework.ai.chat.client.ChatClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

@Component
public class ComplianceAgent {
    private static final String AGENT_ID = "compliance-agent";
    private final KafkaTemplate<String, String> kafka;
    private final RestClient rest = RestClient.create();
    private final ChatClient llm;
    private final Semaphore llmGate = new Semaphore(1);

    @Value("${aura.projector.baseUrl:http://localhost:8083}")
    private String projectorBaseUrl;

    @Value("${aura.agent.useLlm:false}")
    private boolean useLlm;

    @Value("${aura.constraints.priceFloor:1.0}")
    private double priceFloor;

    @Value("${aura.constraints.priceCeiling:9999.0}")
    private double priceCeiling;

    public ComplianceAgent(KafkaTemplate<String, String> kafka, ChatClient.Builder chatClientBuilder) {
        this.kafka = kafka;
        this.llm = chatClientBuilder.build();
    }

    @KafkaListener(topics = Topics.CATALOG_ARGUMENT_REQUEST_V1, containerFactory = "kafkaListenerContainerFactory")
    public void onRequest(String key, String raw, Acknowledgment ack) {
        EventEnvelope env;
        try {
            env = Json.mapper().readValue(raw, EventEnvelope.class);
        } catch (Exception e) {
            ack.acknowledge();
            return;
        }

        String productId = env.entityId();
        String conflictId = String.valueOf(env.payload().get("conflictId"));

        JsonNode recommendedPatch = heuristicPatch(productId);
        Map<String, Double> scores = Map.of("profit", 0.5, "cx", 0.5, "ops", 0.5, "compliance", 1.0);
        String rationale = "Clamp state within global constraints.";
        double confidence = 0.7;

        if (useLlm) {
            LlmBid bid = llmBid(productId, conflictId);
            if (bid != null) {
                recommendedPatch = bid.patch();
                scores = bid.scores();
                confidence = bid.confidence();
                rationale = bid.rationale();
            }
        }

        Map<String, Object> payload = new HashMap<>();
        payload.put("conflictId", conflictId);
        payload.put("agentId", AGENT_ID);
        payload.put("recommendedPatch", recommendedPatch);
        payload.put("utilityScores", scores);
        payload.put("confidence", confidence);
        payload.put("rationale", rationale);

        EventEnvelope out = new EventEnvelope(
                UUID.randomUUID(),
                EventTypes.CATALOG_ARGUMENT_BID_V1,
                1,
                Instant.now(),
                "CATALOG_ITEM",
                productId,
                "agent-compliance",
                env.correlationId(),
                env.eventId(),
                payload
        );
        kafka.send(Topics.CATALOG_ARGUMENT_BID_V1, productId, Json.toString(out));
        ack.acknowledge();
    }

    private JsonNode heuristicPatch(String productId) {
        try {
            JsonNode state = rest.get().uri(projectorBaseUrl + "/catalog/" + productId).retrieve().body(JsonNode.class);
            double price = state.path("state").path("price").asDouble(100.0);
            double clamped = Math.min(priceCeiling, Math.max(priceFloor, price));
            int stock = state.path("state").path("stock").asInt(10);
            int stockClamped = Math.max(0, stock);
            return Json.mapper().readTree("""
                    [
                      {"op":"replace","path":"/price","value":%s},
                      {"op":"replace","path":"/stock","value":%s}
                    ]
                    """.formatted(clamped, stockClamped));
        } catch (Exception e) {
            return Json.mapper().createArrayNode();
        }
    }

    private LlmBid llmBid(String productId, String conflictId) {
        if (!llmGate.tryAcquire()) return null;
        try {
            String prompt = """
                    You are %s. Produce a bid for conflictId=%s productId=%s.
                    Return ONLY JSON: {"patch":[...RFC6902...],"scores":{"profit":0..1,"cx":0..1,"ops":0..1,"compliance":0..1},"confidence":0..1,"rationale":"..."}.
                    Ensure patches keep price within [%s,%s] and stock >= 0.
                    """.formatted(AGENT_ID, conflictId, productId, priceFloor, priceCeiling);
            String raw = llm.prompt(prompt).call().content();
            JsonNode node = Json.mapper().readTree(raw);
            JsonNode patch = node.path("patch");
            Map<String, Double> scores = Map.of(
                    "profit", node.path("scores").path("profit").asDouble(0.5),
                    "cx", node.path("scores").path("cx").asDouble(0.5),
                    "ops", node.path("scores").path("ops").asDouble(0.5),
                    "compliance", node.path("scores").path("compliance").asDouble(1.0)
            );
            double conf = node.path("confidence").asDouble(0.7);
            String rationale = node.path("rationale").asText("LLM rationale");
            return new LlmBid(patch, scores, conf, rationale);
        } catch (Exception e) {
            return null;
        } finally {
            llmGate.release();
        }
    }

    private record LlmBid(JsonNode patch, Map<String, Double> scores, double confidence, String rationale) {}
}

