package com.crosswalkdata.helix.dataservices.catalog;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.io.IOException;

/** Reads and writes {@code .hds} files: small, stable, pretty-printed JSON. */
public final class DefinitionJson {
  private DefinitionJson() {}

  static final ObjectMapper MAPPER = JsonMapper.builder()
      .addModule(new JavaTimeModule())
      .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
      .enable(SerializationFeature.INDENT_OUTPUT)
      .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
      .build();

  public static byte[] write(ServiceDefinition d) {
    try {
      return MAPPER.writeValueAsBytes(d);
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }

  public static ServiceDefinition read(byte[] json) {
    ServiceDefinition d;
    try {
      d = MAPPER.readValue(json, ServiceDefinition.class);
    } catch (IOException e) {
      throw new PublishException("HDS-DEFINITION", "not a valid service definition: " + e.getMessage().lines().findFirst().orElse(""));
    }
    if (d.format() != ServiceDefinition.FORMAT) {
      throw new PublishException("HDS-DEFINITION", "unsupported definition format " + d.format());
    }
    return d;
  }
}
