package com.crosswalkdata.helix.dataservices.connector;

import com.crosswalkdata.helix.jdbc.HelixDriver;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermissions;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.util.Properties;
import org.pentaho.helix.connector.spi.ConnectionSettings;
import org.pentaho.helix.connector.spi.ConnectorContext;
import org.pentaho.helix.connector.spi.ConnectorException;
import org.pentaho.helix.connector.spi.ConnectorSession;
import org.pentaho.helix.connector.spi.SecretResolver;
import org.pentaho.helix.connector.spi.SourceConnector;

/**
 * The Helix Data Services connector (design section 4, "Helix connector"): data-access datasets read published
 * services as tables. One session is one signed-in connection to the server's Flight SQL endpoint through the thin
 * JDBC driver, which ships in this connector's own {@code lib/}.
 */
public class HelixServicesConnector implements SourceConnector {

  @Override
  public ConnectorSession open(ConnectionSettings settings, SecretResolver secrets, ConnectorContext context) {
    String host = settings.required("host").trim();
    if (!host.matches("[A-Za-z0-9.\\-:\\[\\]]{1,253}")) {
      throw new ConnectorException(ConnectorException.Reason.CONFIG, "The server name isn't a host name");
    }
    int port;
    try {
      port = Integer.parseInt(settings.get("port").orElse("32010").trim());
    } catch (NumberFormatException e) {
      throw new ConnectorException(ConnectorException.Reason.CONFIG, "The port must be a number");
    }
    if (port < 1 || port > 65_535) throw new ConnectorException(ConnectorException.Reason.CONFIG, "The port is out of range");
    String project = settings.get("project").map(String::trim).orElse(null);

    Properties p = new Properties();
    String user = settings.get("user").map(String::trim).orElse(null);
    if (user != null) {
      String password = secrets.secret("password");
      if (password == null || password.isEmpty()) {
        throw new ConnectorException(ConnectorException.Reason.CONFIG, "The connection has a user name but no password");
      }
      p.setProperty("user", user);
      p.setProperty("password", password);
    } else {
      String token = secrets.secret("token");
      if (token == null || token.isEmpty()) {
        throw new ConnectorException(ConnectorException.Reason.CONFIG,
            "The connection needs a user name and password, or an API token");
      }
      p.setProperty("token", token);
    }
    Duration timeout = context.timeout();
    if (timeout != null && !timeout.isZero() && !timeout.isNegative()) {
      p.setProperty("queryTimeout", String.valueOf(Math.max(1, timeout.toSeconds())));
    }
    Path ca = null;
    String pem = settings.get("caCertificate").orElse(null);
    try {
      if (pem != null) {
        if (!pem.contains("-----BEGIN CERTIFICATE-----")) {
          throw new ConnectorException(ConnectorException.Reason.CONFIG, "The certificate authority must be PEM text");
        }
        try {
          ca = Files.createTempFile("helix-ds-ca", ".pem", PosixFilePermissions.asFileAttribute(
              PosixFilePermissions.fromString("rw-------")));
        } catch (UnsupportedOperationException notPosix) {
          ca = Files.createTempFile("helix-ds-ca", ".pem"); // Windows: the user's own temporary folder
        }
        Files.writeString(ca, pem, StandardCharsets.US_ASCII);
        p.setProperty("tlsRootCerts", ca.toString());
      }
      String url = "jdbc:helix://" + host + ":" + port;
      Connection c = new HelixDriver().connect(url, p);
      return new HelixServicesSession(c, project, context);
    } catch (SQLException e) {
      throw HelixServicesSession.translate(e, "connect to Helix Data Services at " + host + ":" + port);
    } catch (IOException e) {
      throw new ConnectorException(ConnectorException.Reason.CONFIG, "Can't use the certificate authority: "
          + e.getClass().getSimpleName());
    } finally {
      if (ca != null) {
        try {
          Files.deleteIfExists(ca); // read when the channel is made, not later
        } catch (IOException ignored) {
          // a temporary file of the session's own
        }
      }
    }
  }
}
