package dev.aura.catalogprojector.web;

import com.fasterxml.jackson.databind.JsonNode;
import dev.aura.catalogprojector.db.CatalogItemEntity;
import dev.aura.catalogprojector.db.CatalogItemRepository;
import dev.aura.catalogprojector.service.CatalogValidator;
import dev.aura.common.util.Json;
import dev.aura.common.util.JsonPatchUtil;
import java.util.List;
import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping(path = "/catalog", produces = MediaType.APPLICATION_JSON_VALUE)
public class CatalogController {
    private final CatalogItemRepository catalogItems;
    private final CatalogValidator validator;

    public CatalogController(CatalogItemRepository catalogItems, CatalogValidator validator) {
        this.catalogItems = catalogItems;
        this.validator = validator;
    }

    @GetMapping("/{productId}")
    public CatalogItemResponse get(@PathVariable String productId) {
        CatalogItemEntity entity = catalogItems.findById(productId).orElse(null);
        if (entity == null) {
            return new CatalogItemResponse(productId, 0L, Json.mapper().createObjectNode());
        }
        try {
            return new CatalogItemResponse(productId, entity.getStateVersion(), Json.mapper().readTree(entity.getStateJson()));
        } catch (Exception e) {
            return new CatalogItemResponse(productId, entity.getStateVersion(), Json.mapper().createObjectNode());
        }
    }

    @PostMapping("/{productId}/validatePatch")
    public ValidateResponse validatePatch(@PathVariable String productId, @RequestBody JsonNode patch) throws Exception {
        CatalogItemEntity entity = catalogItems.findById(productId).orElse(null);
        JsonNode current = entity == null ? Json.mapper().createObjectNode() : Json.mapper().readTree(entity.getStateJson());
        JsonNode next = JsonPatchUtil.apply(current, patch);
        List<String> violations = validator.validate(next);
        return new ValidateResponse(violations.isEmpty(), violations);
    }

    @GetMapping("/{productId}/history")
    public HistoryResponse history(@PathVariable String productId, @RequestParam(defaultValue = "20") int limit) {
        // v1: decision history lives in mediator DB; projector exposes only current state.
        return new HistoryResponse(productId, Math.min(limit, 50));
    }

    public record CatalogItemResponse(String productId, long stateVersion, JsonNode state) {}
    public record ValidateResponse(boolean valid, List<String> violations) {}
    public record HistoryResponse(String productId, int limit) {}
}

