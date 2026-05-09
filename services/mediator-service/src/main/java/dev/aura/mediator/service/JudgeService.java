package dev.aura.mediator.service;

import com.fasterxml.jackson.databind.JsonNode;
import dev.aura.common.model.EventEnvelope;
import dev.aura.common.model.EventTypes;
import dev.aura.common.util.Json;
import dev.aura.mediator.db.DecisionRecordEntity;
import dev.aura.mediator.db.DecisionRecordRepository;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.ai.chat.client.ChatClient;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClient;

@Service
public class JudgeService {
    private final KafkaTemplate<String, String> kafka;
    private final DecisionRecordRepository decisions;
    private final RestClient rest;
    private final ChatClient judgeModel;

    @Value("${aura.projector.baseUrl:http://localhost:8083}")
    private String projectorBaseUrl;

    public JudgeService(KafkaTemplate<String, String> kafka, DecisionRecordRepository decisions, ChatClient.Builder chatClientBuilder) {
        this.kafka = kafka;
        this.decisions = decisions;
        this.rest = RestClient.create();
        this.judgeModel = chatClientBuilder.build();
    }

    public ResolutionResult judge(JudgeRequest request) {
        long start = System.currentTimeMillis();
        String productId = request.entityId();

        List<AgentBid> validBids = request.bids().stream().filter(b -> isValidPatch(productId, b.recommendedPatch())).toList();
        if (validBids.isEmpty()) {
            AgentBid fallback = request.bids().isEmpty() ? null : request.bids().getFirst();
            JsonNode fallbackPatch = fallback == null ? Json.mapper().createArrayNode() : fallback.recommendedPatch();
            return publishResolution(request, fallbackPatch, "NO_VALID_BIDS", List.of());
        }

        AgentBid best = pickByScore(validBids);
        double bestScore = score(best);
        AgentBid second = validBids.stream().filter(b -> b != best).findFirst().orElse(best);
        double secondScore = score(second);

        AgentBid winner = best;
        if (Math.abs(bestScore - secondScore) < 0.05 && validBids.size() > 1) {
            winner = llmTieBreak(request, validBids, best.agentId());
        }

        ResolutionResult result = publishResolution(request, winner.recommendedPatch(), "CHOSEN_" + winner.agentId(), List.of(winner.agentId()));
        long latency = System.currentTimeMillis() - start;
        decisions.save(new DecisionRecordEntity(
                request.conflictId(),
                Json.toString(Map.of("conflict", request)),
                Json.toString(request.bids()),
                Json.toString(result),
                Instant.now(),
                latency
        ));
        return result;
    }

    private ResolutionResult publishResolution(JudgeRequest request, JsonNode finalPatch, String explanation, List<String> winners) {
        Map<String, Object> payload = new HashMap<>();
        payload.put("conflictId", request.conflictId());
        payload.put("acceptedDesiredEventIds", request.candidateDesiredEventIds());
        payload.put("rejectedDesiredEventIds", List.of());
        payload.put("finalPatch", finalPatch);
        payload.put("explanation", explanation);
        payload.put("winningArguments", winners.stream().map(a -> Map.of("agentId", a)).toList());

        EventEnvelope out = new EventEnvelope(
                UUID.randomUUID(),
                EventTypes.CATALOG_RESOLUTION_V1,
                1,
                Instant.now(),
                "CATALOG_ITEM",
                request.entityId(),
                "mediator-service",
                request.correlationId(),
                null,
                payload
        );
        kafka.send(dev.aura.common.kafka.Topics.CATALOG_RESOLUTION_V1, request.entityId(), Json.toString(out));
        return new ResolutionResult(request.conflictId(), request.entityId(), finalPatch, explanation);
    }

    private boolean isValidPatch(String productId, JsonNode patch) {
        try {
            ValidateResponse resp = rest.post()
                    .uri(projectorBaseUrl + "/catalog/" + productId + "/validatePatch")
                    .body(patch)
                    .retrieve()
                    .body(ValidateResponse.class);
            return resp != null && resp.valid();
        } catch (Exception e) {
            // v1: if projector is unavailable, treat as invalid to be safe.
            return false;
        }
    }

    private AgentBid pickByScore(List<AgentBid> bids) {
        AgentBid best = bids.getFirst();
        double bestScore = score(best);
        for (AgentBid b : bids) {
            double s = score(b);
            if (s > bestScore) {
                best = b;
                bestScore = s;
            }
        }
        return best;
    }

    private double score(AgentBid bid) {
        // compliance is a gate in v1; if we got here, patch is valid.
        double profit = bid.utilityScores().getOrDefault("profit", 0.0);
        double cx = bid.utilityScores().getOrDefault("cx", 0.0);
        double ops = bid.utilityScores().getOrDefault("ops", 0.0);
        return (0.35 * profit) + (0.35 * cx) + (0.30 * ops);
    }

    private AgentBid llmTieBreak(JudgeRequest request, List<AgentBid> candidates, String defaultAgentId) {
        String prompt = """
                You are the mediator judge. Pick the single best agentId to resolve a conflict.
                Return ONLY a JSON object: {"winnerAgentId":"...","reason":"..."}.

                conflictId: %s
                entityId: %s
                candidates: %s
                defaultWinnerIfUnsure: %s
                """.formatted(request.conflictId(), request.entityId(), Json.toString(candidates), defaultAgentId);

        String raw = judgeModel.prompt(prompt).call().content();
        try {
            JsonNode node = Json.mapper().readTree(raw);
            String winner = node.path("winnerAgentId").asText(defaultAgentId);
            return candidates.stream().filter(c -> c.agentId().equals(winner)).findFirst().orElse(candidates.getFirst());
        } catch (Exception e) {
            return candidates.getFirst();
        }
    }

    public record JudgeRequest(
            String conflictId,
            String entityId,
            String correlationId,
            List<String> candidateDesiredEventIds,
            List<AgentBid> bids
    ) {}

    public record AgentBid(
            String agentId,
            JsonNode recommendedPatch,
            Map<String, Double> utilityScores,
            double confidence,
            String rationale
    ) {}

    public record ResolutionResult(String conflictId, String entityId, JsonNode finalPatch, String explanation) {}

    public record ValidateResponse(boolean valid, List<String> violations) {}
}

