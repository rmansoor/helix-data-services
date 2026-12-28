package com.crosswalkdata.helix.dataservices.engine;

import com.crosswalkdata.helix.dataservices.catalog.ServiceCatalog;
import com.crosswalkdata.helix.dataservices.catalog.ServiceDefinition;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * What a client may know about a published service: its columns with SQL types, parameters and annotations. One shape
 * for every protocol: the Flight SQL action {@code helix.service.annotations} and REST
 * {@code GET services/{project}/{name}} (design 6.4).
 */
public final class ServiceDescriptions {

  private ServiceDescriptions() {}

  /** The service as JSON-ready maps, in a stable order. */
  public static Map<String, Object> describe(ServiceCatalog.Entry e) {
    ServiceDefinition d = e.definition();
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("catalog", QueryPlanner.CATALOG);
    out.put("project", d.project());
    out.put("name", d.name());
    out.put("description", d.description());
    out.put("version", e.stamp());
    out.put("publishedBy", d.publishedBy());
    out.put("publishedAt", d.publishedAt() == null ? null : d.publishedAt().toString());
    List<Map<String, Object>> cols = new ArrayList<>();
    for (ServiceDefinition.Column c : d.columns()) {
      Map<String, Object> m = new LinkedHashMap<>();
      m.put("name", c.name());
      m.put("type", c.type().sql());
      m.put("nullable", c.nullable());
      d.lineage().stream().filter(l -> l.column().equalsIgnoreCase(c.name())).findFirst()
          .ifPresent(l -> m.put("pushDown", l.transparent() && l.barrier() == null));
      cols.add(m);
    }
    out.put("columns", cols);
    List<Map<String, Object>> params = new ArrayList<>();
    for (ServiceDefinition.Parameter p : d.parameters()) {
      Map<String, Object> m = new LinkedHashMap<>();
      m.put("name", p.name());
      m.put("type", p.type().sql());
      m.put("default", p.defaultValue());
      params.add(m);
    }
    out.put("parameters", params);
    out.put("cache", d.cache());
    out.put("onRowLimit", d.cutsAtRowLimit() ? ServiceDefinition.CUT_AT_ROW_LIMIT : "fail");
    return out;
  }
}
