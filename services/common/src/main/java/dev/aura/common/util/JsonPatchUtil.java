package dev.aura.common.util;

import com.fasterxml.jackson.databind.JsonNode;
import com.github.fge.jsonpatch.JsonPatch;
import com.github.fge.jsonpatch.JsonPatchException;

public final class JsonPatchUtil {
    private JsonPatchUtil() {}

    public static JsonNode apply(JsonNode target, JsonNode patchNode) {
        try {
            JsonPatch patch = JsonPatch.fromJson(patchNode);
            return patch.apply(target);
        } catch (JsonPatchException e) {
            throw new IllegalArgumentException("Invalid JSON Patch", e);
        }
    }
}

