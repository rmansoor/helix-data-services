package com.crosswalkdata.helix.dataservices.server;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Properties;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.pentaho.platform.api.engine.IPluginLifecycleListener;

/**
 * Starts and stops Helix Data Services with the plugin (plugin.xml {@code lifecycle-listener}). Starting waits for the
 * repository in a background thread, so the server's start is never held up, and a problem (bad settings, a busy
 * port) is logged and leaves the rest of the server running.
 */
public class DataServicesLifecycle implements IPluginLifecycleListener {

  private static final Logger LOG = Logger.getLogger(DataServicesLifecycle.class.getName());
  private Thread starter;

  @Override
  public void init() {
    // nothing before the plugin is registered
  }

  @Override
  public synchronized void loaded() {
    starter = new Thread(DataServicesLifecycle::startWhenReady, "helix-data-services-start");
    starter.setDaemon(true);
    starter.start();
  }

  @Override
  public synchronized void unLoaded() {
    if (starter != null) starter.interrupt();
    DataServicesRuntime.stopCurrent();
  }

  static void startWhenReady() {
    try {
      HelixServer server = new PentahoHelixServer();
      PluginSettings settings = read(server);
      if (!settings.enabled()) {
        LOG.info("Helix Data Services: the Flight SQL endpoint is off (flight.enabled=false in "
            + PluginSettings.FILE + "). The JDBC driver download works without it.");
        return;
      }
      Path work = server.pluginFolder().resolveSibling("tmp").resolve(PentahoHelixServer.PLUGIN_ID);
      for (int attempt = 1; ; attempt++) {
        try {
          DataServicesRuntime.start(server, settings, work);
          return;
        } catch (IllegalStateException e) {
          // the repository isn't up yet: try again for up to five minutes
          if (attempt >= 60) throw e;
          Thread.sleep(5_000);
        }
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    } catch (Exception e) {
      LOG.log(Level.SEVERE, "Helix Data Services did not start: " + e.getMessage(), e);
    }
  }

  static PluginSettings read(HelixServer server) throws IOException {
    Path file = server.pluginFolder().resolve(PluginSettings.FILE);
    Properties p = new Properties();
    if (Files.isRegularFile(file)) {
      try (InputStream in = Files.newInputStream(file)) {
        p.load(in);
      }
    }
    return PluginSettings.from(p, server.pluginFolder(), server::decrypt);
  }
}
