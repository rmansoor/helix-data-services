package com.crosswalkdata.helix.dataservices.catalog;

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * The admin-managed list of projects (user decision, 27 Dec 2026). A project is a service's SQL schema and its Tray
 * project for fair sharing. {@code main} always exists and is the default.
 */
public final class ProjectList {
  public static final String DEFAULT = "main";
  private final Map<String, String> projects = Collections.synchronizedMap(new LinkedHashMap<>());

  public ProjectList() {
    projects.put(Names.key(DEFAULT), DEFAULT);
  }

  public ProjectList(Collection<String> names) {
    this();
    names.forEach(this::add);
  }

  public void add(String name) {
    Names.check("Project", name);
    projects.putIfAbsent(Names.key(name), name);
  }

  /** Removes a project. Refused for {@code main}, and while services still use it. */
  public void remove(String name, ServiceCatalog catalog) {
    if (Names.key(name).equals(DEFAULT)) throw new PublishException("HDS-PROJECT", "the main project cannot be removed");
    if (catalog != null && !catalog.list(name, null, e -> true).isEmpty()) {
      throw new PublishException("HDS-PROJECT", "project " + name + " still has published services");
    }
    projects.remove(Names.key(name));
  }

  /** The project's name as the admin wrote it, or null when it is not in the list. */
  public String find(String name) {
    return name == null ? null : projects.get(Names.key(name));
  }

  public List<String> names() {
    synchronized (projects) {
      return List.copyOf(projects.values());
    }
  }
}
