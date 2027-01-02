package com.crosswalkdata.helix.dataservices.server;

import com.crosswalkdata.helix.dataservices.catalog.PipelineField;
import com.crosswalkdata.helix.dataservices.catalog.ServiceDefinition;
import com.crosswalkdata.helix.dataservices.catalog.SqlType;
import com.crosswalkdata.helix.dataservices.catalog.TypeMapping;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.DefaultValue;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Supplier;

/**
 * Studio Pipelines' data service panel (CWDI-500), under {@code /plugin/helix-data-services/api/v1/authoring}: check a
 * draft, test SQL on it, publish, unpublish and usage. The manifest guards the path with "Query data services";
 * {@link Authoring} checks the rest (write access to the pipeline, Execute, "Manage data services" to publish).
 */
@Path("/helix-data-services/api/v1/authoring")
public class DataServicesAuthoringResource {
  private static final Logger LOG = Logger.getLogger(DataServicesAuthoringResource.class.getName());

  static final int MAX_BODY = 1024 * 1024;
  private static final ObjectMapper JSON = new ObjectMapper().registerModule(new JavaTimeModule())
      .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);

  private final Supplier<HelixServer> server;
  private final Supplier<Authoring> authoring;

  public DataServicesAuthoringResource() {
    this(PentahoHelixServer::new, () -> {
      DataServicesRuntime r = DataServicesRuntime.current();
      return r == null ? null : r.authoring();
    });
  }

  DataServicesAuthoringResource(Supplier<HelixServer> server, Supplier<Authoring> authoring) {
    this.server = server;
    this.authoring = authoring;
  }

  @GET
  @Path("/status")
  @Produces(MediaType.APPLICATION_JSON)
  public Response status() {
    return call(a -> {
      Map<String, Object> m = new LinkedHashMap<>();
      m.put("running", a != null);
      if (a != null) m.putAll(a.status());
      return m;
    }, false);
  }

  @GET
  @Path("/services")
  @Produces(MediaType.APPLICATION_JSON)
  public Response services(@QueryParam("pipeline") String pipeline) {
    return call(a -> Map.of("services", a.servicesOf(pipeline)), true);
  }

  @POST
  @Path("/check")
  @Consumes(MediaType.APPLICATION_JSON)
  @Produces(MediaType.APPLICATION_JSON)
  public Response check(String body) {
    return call(a -> {
      Authoring.Checked c = a.check(draft(read(body)));
      Map<String, Object> m = new LinkedHashMap<>();
      m.put("service", c.definition().qualifiedName());
      m.put("version", c.definition().pipeline().version());
      m.put("definition", c.path());
      m.put("replaces", c.replaces());
      m.put("columns", c.definition().columns().stream().map(col -> Map.of("name", col.name(),
          "type", col.type().toString(), "nullable", col.nullable())).toList());
      m.put("lineage", c.definition().lineage());
      m.put("pushDown", c.definition().sources());
      m.put("warnings", c.warnings());
      m.put("parameters", Authoring.parameters(c.definition().parameters()));
      m.put("columnParameters", Authoring.columnParameters(c.definition().columnParameters()));
      List<Map<String, Object>> declared = new ArrayList<>();
      c.pipelineParameters().forEach((k, v) -> {
        Map<String, Object> pm = new LinkedHashMap<>();
        pm.put("name", k);
        pm.put("default", v);
        declared.add(pm);
      });
      m.put("pipelineParameters", declared);
      int slash = c.path().lastIndexOf('/');
      m.put("sharing", Map.of("folder", slash <= 0 ? "/" : c.path().substring(0, slash),
          "note", "the service takes the sharing of the pipeline's folder"));
      return m;
    }, true);
  }

  @POST
  @Path("/test")
  @Consumes(MediaType.APPLICATION_JSON)
  @Produces(MediaType.APPLICATION_JSON)
  public Response test(String body) {
    return call(a -> {
      JsonNode n = read(body);
      return a.test(draft(n), n.path("sql").asText(null), n.path("maxRows").asInt(Authoring.MAX_TEST_ROWS));
    }, true);
  }

  @POST
  @Path("/publish")
  @Consumes(MediaType.APPLICATION_JSON)
  @Produces(MediaType.APPLICATION_JSON)
  public Response publish(String body) {
    return call(a -> {
      JsonNode n = read(body);
      return a.publish(draft(n), n.path("confirm").asBoolean(false));
    }, true);
  }

  @POST
  @Path("/unpublish")
  @Produces(MediaType.APPLICATION_JSON)
  public Response unpublish(@QueryParam("project") String project, @QueryParam("name") String name) {
    return call(a -> {
      a.unpublish(project, name);
      return Map.of("unpublished", project + "." + name);
    }, true);
  }

  /** Clears the service's result cache: its publisher or "Manage data services"; audited (CWDI-497). */
  @POST
  @Path("/cache/clear")
  @Produces(MediaType.APPLICATION_JSON)
  public Response clearCache(@QueryParam("project") String project, @QueryParam("name") String name) {
    return call(a -> {
      if (project == null || name == null) throw new BadRequest("project and name are required");
      return a.clearCache(project, name);
    }, true);
  }

  @GET
  @Path("/usage")
  @Produces(MediaType.APPLICATION_JSON)
  public Response usage(@QueryParam("project") String project, @QueryParam("name") String name,
                        @QueryParam("days") @DefaultValue("7") int days) {
    return call(a -> a.usage(project, name, days), true);
  }

  // ------------------------------------------------------------------ plumbing

  interface Work {
    Object apply(Authoring a) throws IOException;
  }

  private Response call(Work work, boolean needsEndpoint) {
    HelixServer s = server.get();
    if (!s.isAllowed(PlatformAccess.QUERY) && !s.isAllowed(PlatformAccess.ADMIN)) {
      return error(403, "HDS-PERMISSION", "needs the \"Query data services\" permission");
    }
    Authoring a = authoring.get();
    if (a == null && needsEndpoint) {
      return error(409, "HDS-OFF", "data services are off on this server (flight.enabled=false)");
    }
    try {
      return Response.ok(JSON.writeValueAsString(work.apply(a)), MediaType.APPLICATION_JSON)
          .header("Cache-Control", "no-store").build();
    } catch (Authoring.Refused e) {
      return error(e.status, e.code, e.getMessage());
    } catch (BadRequest e) {
      return error(400, "HDS-REQUEST", e.getMessage());
    } catch (IOException e) {
      LOG.log(Level.WARNING, "Helix Data Services: an authoring call failed", e);
      return error(500, "HDS-INTERNAL", e.getMessage());
    } catch (RuntimeException e) {
      // Not left to the platform, which would answer with its HTML error page and log nothing.
      LOG.log(Level.WARNING, "Helix Data Services: an authoring call failed", e);
      return error(500, "HDS-INTERNAL", "the server could not answer; the reason is in the server log");
    }
  }

  static Response error(int status, String code, String message) {
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("error", code);
    m.put("message", message);
    try {
      return Response.status(status).type(MediaType.APPLICATION_JSON).entity(JSON.writeValueAsString(m)).build();
    } catch (IOException e) {
      return Response.status(status).build();
    }
  }

  static final class BadRequest extends RuntimeException {
    BadRequest(String m) {
      super(m);
    }
  }

  static JsonNode read(String body) {
    if (body == null || body.isBlank()) throw new BadRequest("the request has no body");
    if (body.length() > MAX_BODY) throw new BadRequest("the request is larger than 1 MB");
    try {
      JsonNode n = JSON.readTree(body);
      if (n == null || !n.isObject()) throw new BadRequest("the request must be a JSON object");
      return n;
    } catch (IOException e) {
      throw new BadRequest("the request is not JSON: " + e.getMessage());
    }
  }

  /** The draft from the panel's JSON. Field types may be the pipeline's names ("String", "Integer", ...). */
  static Authoring.Draft draft(JsonNode n) {
    List<PipelineField> fields = new ArrayList<>();
    for (JsonNode f : n.path("fields")) {
      String name = f.path("name").asText(null);
      PipelineField.PipelineFieldType type = fieldType(f.path("type").asText(""));
      Integer length = f.hasNonNull("length") && f.path("length").asInt() >= 0 ? f.path("length").asInt() : null;
      Integer precision = f.hasNonNull("precision") && f.path("precision").asInt() >= 0
          ? f.path("precision").asInt() : null;
      fields.add(new PipelineField(name, type, length, precision, f.path("notNull").asBoolean(false)));
    }
    Map<String, TypeMapping.Declared> declared = new LinkedHashMap<>();
    for (Iterator<Map.Entry<String, JsonNode>> it = n.path("declared").fields(); it.hasNext(); ) {
      Map.Entry<String, JsonNode> e = it.next();
      try {
        declared.put(e.getKey(), TypeMapping.Declared.valueOf(e.getValue().asText().toUpperCase(Locale.ROOT)));
      } catch (IllegalArgumentException x) {
        throw new BadRequest("unknown declared type " + e.getValue().asText() + " for " + e.getKey());
      }
    }
    Map<String, List<String>> sources = new LinkedHashMap<>();
    for (Iterator<Map.Entry<String, JsonNode>> it = n.path("sourceFields").fields(); it.hasNext(); ) {
      Map.Entry<String, JsonNode> e = it.next();
      List<String> names = new ArrayList<>();
      e.getValue().forEach(v -> names.add(v.asText()));
      sources.put(e.getKey(), names);
    }
    ServiceDefinition.Cache cache = n.has("cache")
        ? new ServiceDefinition.Cache(n.path("cache").path("enabled").asBoolean(false),
            n.path("cache").path("ttlSeconds").asLong(0))
        : null;
    List<ServiceDefinition.Parameter> parameters = new ArrayList<>();
    for (JsonNode p : n.path("parameters")) {
      String name = p.path("name").asText(null);
      SqlType type = null;
      if (p.hasNonNull("type")) {
        try {
          type = SqlType.parse(p.path("type").asText());
        } catch (RuntimeException x) {
          throw new BadRequest("unknown SQL type " + p.path("type").asText() + " for parameter " + name);
        }
      }
      String def = p.hasNonNull("default") && !p.path("default").asText().isEmpty() ? p.path("default").asText()
          : null;
      parameters.add(new ServiceDefinition.Parameter(name, type, p.path("pipelineParameter").asText(null), def));
    }
    List<ServiceDefinition.ColumnParameter> columnParameters = new ArrayList<>();
    for (JsonNode m : n.path("columnParameters")) {
      columnParameters.add(new ServiceDefinition.ColumnParameter(m.path("column").asText(null),
          m.path("pipelineParameter").asText(null)));
    }
    return new Authoring.Draft(n.path("pipeline").asText(null), n.path("step").asText(null),
        n.path("project").asText(null), n.path("name").asText(null),
        n.hasNonNull("description") ? n.path("description").asText() : null, fields, declared, sources, cache,
        n.hasNonNull("onRowLimit") ? n.path("onRowLimit").asText() : null, parameters, columnParameters);
  }

  static PipelineField.PipelineFieldType fieldType(String t) {
    String k = t.trim().toUpperCase(Locale.ROOT).replace(' ', '_');
    return switch (k) {
      case "STRING" -> PipelineField.PipelineFieldType.STRING;
      case "INTEGER" -> PipelineField.PipelineFieldType.INTEGER;
      case "NUMBER" -> PipelineField.PipelineFieldType.NUMBER;
      case "BIGNUMBER", "BIG_NUMBER" -> PipelineField.PipelineFieldType.BIGNUMBER;
      case "DATE" -> PipelineField.PipelineFieldType.DATE;
      case "TIMESTAMP" -> PipelineField.PipelineFieldType.TIMESTAMP;
      case "BOOLEAN" -> PipelineField.PipelineFieldType.BOOLEAN;
      case "BINARY" -> PipelineField.PipelineFieldType.BINARY;
      case "INTERNET_ADDRESS", "INET" -> PipelineField.PipelineFieldType.INTERNET_ADDRESS;
      default -> throw new BadRequest("unknown field type '" + t + "'");
    };
  }
}
