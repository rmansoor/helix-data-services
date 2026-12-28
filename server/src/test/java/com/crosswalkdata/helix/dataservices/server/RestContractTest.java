package com.crosswalkdata.helix.dataservices.server;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.util.Iterator;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.junit.jupiter.api.Test;

/** CWDI-496: api/openapi.yaml and DataServicesResource describe the same query endpoints. */
class RestContractTest {

  /** Endpoints that are console helpers, not part of the public query contract. */
  static final Set<String> NOT_IN_CONTRACT = Set.of("GET /history", "GET /driver", "GET /connection",
      "GET /connect");

  @Test
  void theContractAndTheResourceAgree() throws Exception {
    java.nio.file.Path file = java.nio.file.Path.of("..", "api", "openapi.yaml");
    JsonNode api = new ObjectMapper(new YAMLFactory()).readTree(Files.readAllBytes(file));
    assertEquals("3.1.0", api.path("openapi").asText());

    Set<String> contract = new TreeSet<>();
    for (Iterator<Map.Entry<String, JsonNode>> it = api.path("paths").fields(); it.hasNext(); ) {
      Map.Entry<String, JsonNode> p = it.next();
      for (Iterator<String> m = p.getValue().fieldNames(); m.hasNext(); ) {
        contract.add(m.next().toUpperCase(Locale.ROOT) + " " + p.getKey());
      }
    }
    Set<String> code = new TreeSet<>();
    for (Method m : DataServicesResource.class.getMethods()) {
      Path p = m.getAnnotation(Path.class);
      if (p == null) continue;
      String verb = m.isAnnotationPresent(POST.class) ? "POST" : m.isAnnotationPresent(GET.class) ? "GET" : "?";
      String key = verb + " " + p.value();
      if (!NOT_IN_CONTRACT.contains(key)) code.add(key);
    }
    assertEquals(contract, code);

    // every error response is problem+json
    api.path("components").path("responses").forEach(r ->
        assertTrue(r.path("content").has("application/problem+json"), r.toString()));
  }
}
