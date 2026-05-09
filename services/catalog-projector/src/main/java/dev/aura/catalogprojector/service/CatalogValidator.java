package dev.aura.catalogprojector.service;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.List;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

@Component
public class CatalogValidator {
    @Value("${aura.constraints.priceFloor:0.0}")
    private double priceFloor;

    @Value("${aura.constraints.priceCeiling:1000000.0}")
    private double priceCeiling;

    public List<String> validate(JsonNode candidateState) {
        List<String> violations = new ArrayList<>();
        JsonNode price = candidateState.at("/price");
        if (price.isNumber()) {
            double v = price.asDouble();
            if (v < priceFloor) violations.add("PRICE_BELOW_FLOOR");
            if (v > priceCeiling) violations.add("PRICE_ABOVE_CEILING");
        }
        JsonNode stock = candidateState.at("/stock");
        if (stock.isNumber() && stock.asInt() < 0) violations.add("NEGATIVE_STOCK");
        return violations;
    }
}

