package com.crosswalkdata.helix.dataservices.server;

import com.crosswalkdata.platform.access.PlatformAccess;
import org.pentaho.platform.api.engine.IPentahoSession;
import org.pentaho.platform.engine.core.system.StandaloneSession;
import com.crosswalkdata.helix.dataservices.catalog.DefinitionStore;
import jakarta.servlet.http.HttpServletRequest;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.Callable;
import org.pentaho.platform.api.engine.IAuthorizationPolicy;
import org.pentaho.platform.api.repository2.unified.Converter;
import org.pentaho.platform.api.repository2.unified.IUnifiedRepository;
import org.pentaho.platform.api.repository2.unified.RepositoryFile;
import org.pentaho.platform.api.repository2.unified.RepositoryFileTree;
import org.pentaho.platform.api.repository2.unified.RepositoryRequest;
import org.pentaho.platform.api.repository2.unified.data.simple.SimpleRepositoryFileData;
import com.crosswalkdata.platform.security.tokens.AccessToken;
import com.crosswalkdata.platform.security.tokens.AccessTokenStore;
import com.crosswalkdata.platform.security.tokens.RepositoryAccessTokenPersistence;
import org.pentaho.platform.util.PasswordHelper;
import org.springframework.security.authentication.ProviderManager;
import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.Authentication;
import org.springframework.security.core.AuthenticationException;
import org.springframework.web.context.request.RequestAttributes;
import org.springframework.web.context.request.RequestContextHolder;
import org.springframework.web.context.request.ServletRequestAttributes;

/** The real {@link HelixServer}: the Helix (Pentaho platform) APIs the plugin uses, in one place. */
final class PentahoHelixServer implements HelixServer {

  /** The audit logger area {@code data-services} (design section 10), next to the server's audit trail. */
  private static final java.util.logging.Logger AUDIT = java.util.logging.Logger.getLogger("data-services");

  static final String PLUGIN_ID = "helix-data-services";
  /** Where helix-sso keeps API tokens, and the folder holding its seal key. */
  static final String TOKENS = "/etc/helix-sso/tokens";
  static final String TOKENS_SYSTEM = "system/helix-sso";
  /** In the details of a sign-in with a scoped API token (helix-sso). */
  static final String DETAIL_SCOPES = "helix.sso.scopes";

  private final Path folder;
  private volatile AccessTokenStore tokens;

  PentahoHelixServer() {
    folder = Path.of(PlatformAccess.applicationContext().getSolutionPath("system/" + PLUGIN_ID));
  }

  @Override
  public Path pluginFolder() {
    return folder;
  }

  @Override
  public <T> T asSystem(Callable<T> work) throws Exception {
    return PlatformAccess.security().runAsSystem(work);
  }

  @Override
  public <T> T asUser(String user, Callable<T> work) throws Exception {
    return PlatformAccess.security().runAsUser(user, work);
  }

  /**
   * The plugin's permissions are declared in its manifest ({@code helix-plugin.json}); the server registers them as
   * authorization actions and enforces the manifest's guards (CWBA-1112). Here the plugin asks for itself, through
   * helix-plugin-core's {@code PermissionService} when the server offers one, else through the server's authorization
   * policy, which knows the same registered permissions. Either way a permission no installed plugin declares is never
   * held, and an error means "not held".
   */
  @Override
  public boolean isAllowed(String permission) {
    try {
      com.crosswalkdata.helix.permissions.PermissionService service =
          PlatformAccess.get(com.crosswalkdata.helix.permissions.PermissionService.class);
      if (service != null) return service.isAllowed(permission);
    } catch (RuntimeException | LinkageError e) {
      // a server without plugin-declared permissions: ask the policy below
    }
    try {
      IAuthorizationPolicy policy = PlatformAccess.get(IAuthorizationPolicy.class);
      return policy != null && policy.isAllowed(permission);
    } catch (RuntimeException e) {
      return false;
    }
  }

  /** Pipelines larger than this are not read for the publish-time analysis. */
  static final int MAX_PIPELINE_BYTES = 32 * 1024 * 1024;

  @Override
  public Optional<PipelineFile> pipelineFile(String path) throws IOException {
    IUnifiedRepository repo = PlatformAccess.get(IUnifiedRepository.class);
    if (repo == null || path == null || !path.startsWith("/")) return Optional.empty();
    RepositoryFile f;
    try {
      f = repo.getFile(path); // as the signed-in user: null when they may not read it
    } catch (RuntimeException e) {
      return Optional.empty();
    }
    if (f == null || f.isFolder()) return Optional.empty();
    if (f.getFileSize() > MAX_PIPELINE_BYTES) throw new IOException("the pipeline file is larger than 32 MB");
    byte[] bytes = null;
    // Transformations and jobs are kept as repository nodes: the platform's PDI converter gives them as Kettle
    // writes them (as Studio Pipelines reads them). A file kept as plain data is read as it is.
    Converter converter = converter(path);
    if (converter != null) {
      try (InputStream in = converter.convert(f.getId())) {
        if (in != null) bytes = in.readNBytes(MAX_PIPELINE_BYTES + 1);
      } catch (RuntimeException e) {
        bytes = null;
      }
    }
    if (bytes == null) {
      SimpleRepositoryFileData data = repo.getDataForRead(f.getId(), SimpleRepositoryFileData.class);
      try (InputStream in = data.getInputStream()) {
        bytes = in.readNBytes(MAX_PIPELINE_BYTES + 1);
      }
    }
    if (bytes.length > MAX_PIPELINE_BYTES) throw new IOException("the pipeline file is larger than 32 MB");
    String version = f.getVersionId() == null ? null : f.getVersionId().toString();
    return Optional.of(new PipelineFile(f.getPath(), version, bytes));
  }

  @Override
  public boolean mayWrite(String path) {
    try {
      IUnifiedRepository repo = PlatformAccess.get(IUnifiedRepository.class);
      return repo != null && path != null && repo.hasAccess(path,
          java.util.EnumSet.of(org.pentaho.platform.api.repository2.unified.RepositoryFilePermission.WRITE));
    } catch (RuntimeException e) {
      return false;
    }
  }

  @Override
  public String currentUser() {
    IPentahoSession session = PlatformAccess.session();
    return session == null ? null : session.getName();
  }

  @Override
  public void audit(String type, AuditOutcome outcome, String actor, String target, String detail) {
    try {
      com.crosswalkdata.platform.api.audit.IAuditLog log = PlatformAccess.get(com.crosswalkdata.platform.api.audit.IAuditLog.class);
      com.crosswalkdata.platform.api.audit.AuditEvent event = com.crosswalkdata.platform.api.audit.AuditEvent.of(type)
          .outcome(com.crosswalkdata.platform.api.audit.AuditEvent.Outcome.valueOf(outcome.name()))
          .actor(actor).target(target).detail(detail).build();
      if (log != null) log.record(event);
      AUDIT.info(event.toString());
    } catch (RuntimeException | LinkageError e) {
      AUDIT.warning("an audit line was dropped: " + e);
    }
  }

  @Override
  public boolean canRead(String path) {
    IUnifiedRepository repo = PlatformAccess.get(IUnifiedRepository.class);
    return repo != null && repo.getFile(path) != null; // the repository hides what the current user may not read
  }

  @Override
  public String decrypt(String value) {
    // TODO CWBA-1290: PasswordHelper is a core class; look up IPasswordService instead.
    return value == null ? null : new PasswordHelper().getPassword(value);
  }

  // ---------------------------------------------------------------- sign-in

  /**
   * The server's own authentication manager, as the REST API's Basic sign-in uses it. helix-sso's API-token provider
   * only answers a Basic sign-in from an HTTP request, and keys its lock-out on the client's address, so the check runs
   * with a stand-in request that says exactly that: Basic, from {@code address}. It carries no credentials.
   */
  @Override
  public Optional<SignedIn> signIn(String user, String password, String address) {
    ProviderManager manager = PlatformAccess.get(ProviderManager.class, "authenticationManager", null);
    if (manager == null) return Optional.empty();
    RequestAttributes before = RequestContextHolder.getRequestAttributes();
    RequestContextHolder.setRequestAttributes(new ServletRequestAttributes(basicRequestFrom(address)));
    // The server's sign-in listeners write to the thread's session. A Flight thread may hold a session that has
    // ended (inherited from the thread that started it), so each check gets a fresh one, dropped afterwards.
    IPentahoSession sessionBefore = PlatformAccess.session();
    // TODO CWBA-1290: StandaloneSession is a core class; build the session through an api interface instead.
    StandaloneSession session = new StandaloneSession("helix-data-services sign-in");
    PlatformAccess.setSession(session);
    try {
      Authentication a = manager.authenticate(UsernamePasswordAuthenticationToken.unauthenticated(user, password));
      if (a == null || !a.isAuthenticated()) return Optional.empty();
      boolean scoped = a.getDetails() instanceof Map<?, ?> m && m.get(DETAIL_SCOPES) != null;
      return Optional.of(new SignedIn(a.getName(), scoped));
    } catch (AuthenticationException e) {
      return Optional.empty();
    } finally {
      PlatformAccess.setSession(sessionBefore);
      session.destroy();
      if (before == null) RequestContextHolder.resetRequestAttributes();
      else RequestContextHolder.setRequestAttributes(before);
    }
  }

  static HttpServletRequest basicRequestFrom(String address) {
    return (HttpServletRequest) Proxy.newProxyInstance(PentahoHelixServer.class.getClassLoader(),
        new Class<?>[] {HttpServletRequest.class}, (proxy, method, args) -> {
          switch (method.getName()) {
            case "getHeader":
              return args != null && "Authorization".equalsIgnoreCase(String.valueOf(args[0])) ? "Basic" : null;
            case "getRemoteAddr":
            case "getRemoteHost":
              return address;
            case "getMethod":
              return "POST";
            case "getRequestURI":
              return "/plugin/" + PLUGIN_ID + "/flight-sql";
            case "toString":
              return "Flight SQL sign-in from " + address;
            case "hashCode":
              return System.identityHashCode(proxy);
            case "equals":
              return proxy == args[0];
            default:
              Class<?> r = method.getReturnType();
              if (r == boolean.class) return false;
              if (r == int.class || r == long.class) return r == int.class ? (Object) 0 : (Object) 0L;
              if (r == java.util.Enumeration.class) return java.util.Collections.emptyEnumeration();
              return null;
          }
        });
  }

  /**
   * The owner of a helix-sso API token. helix-sso keeps only each token's hash, so the hash is looked up; the token
   * itself is then checked by {@link #signIn} like any password. Without helix-sso there are no API tokens.
   */
  @Override
  public Optional<String> tokenOwner(String token) {
    if (token == null || !token.startsWith(AccessTokenStore.PREFIX)) return Optional.empty();
    AccessTokenStore store = tokens();
    if (store == null) return Optional.empty();
    byte[] want = AccessTokenStore.hash(token).getBytes(StandardCharsets.UTF_8);
    String owner = null;
    for (AccessToken t : store.all()) {
      if (t.getHash() != null && MessageDigest.isEqual(want, t.getHash().getBytes(StandardCharsets.UTF_8))) {
        owner = t.getUser();
      }
    }
    return Optional.ofNullable(owner);
  }

  private AccessTokenStore tokens() {
    AccessTokenStore t = tokens;
    if (t == null) {
      Path sso = Path.of(PlatformAccess.applicationContext().getSolutionPath(TOKENS_SYSTEM));
      if (!Files.isDirectory(sso)) return null;
      synchronized (this) {
        if (tokens == null) tokens = new AccessTokenStore(new RepositoryAccessTokenPersistence(TOKENS, TOKENS_SYSTEM));
        t = tokens;
      }
    }
    return t;
  }

  // ---------------------------------------------------------------- repository

  @Override
  public RepositoryDefinitionStore.Repository repository() {
    return new RepositoryDefinitionStore.Repository() {
      private IUnifiedRepository repo() {
        IUnifiedRepository r = PlatformAccess.get(IUnifiedRepository.class);
        if (r == null) throw new IllegalStateException("the repository is not available");
        return r;
      }

      @Override
      public List<DefinitionStore.Listed> definitionFiles() {
        RepositoryFileTree tree = repo().getTree(new RepositoryRequest("/", true, -1, "*" + DefinitionStore.EXTENSION
            + "|FILES"));
        List<DefinitionStore.Listed> out = new ArrayList<>();
        walk(tree, out);
        return out;
      }

      private void walk(RepositoryFileTree tree, List<DefinitionStore.Listed> out) {
        if (tree == null) return;
        RepositoryFile f = tree.getFile();
        if (f != null && !f.isFolder() && f.getName().toLowerCase(Locale.ROOT).endsWith(DefinitionStore.EXTENSION)) {
          out.add(new DefinitionStore.Listed(f.getPath(), stamp(f)));
        }
        if (tree.getChildren() != null) {
          for (RepositoryFileTree c : tree.getChildren()) walk(c, out);
        }
      }

      @Override
      public Optional<DefinitionStore.Stored> read(String path) {
        RepositoryFile f = repo().getFile(path);
        if (f == null || f.isFolder()) return Optional.empty();
        SimpleRepositoryFileData data = repo().getDataForRead(f.getId(), SimpleRepositoryFileData.class);
        try (InputStream in = data.getInputStream()) {
          return Optional.of(new DefinitionStore.Stored(path, stamp(f), in.readAllBytes()));
        } catch (IOException e) {
          throw new UncheckedIOException(e);
        }
      }

      @Override
      public String write(String path, byte[] content) {
        SimpleRepositoryFileData data = new SimpleRepositoryFileData(new ByteArrayInputStream(content), "UTF-8",
            "application/json");
        RepositoryFile existing = repo().getFile(path);
        RepositoryFile saved;
        if (existing != null) {
          saved = repo().updateFile(existing, data, "Helix Data Services: publish");
        } else {
          int slash = path.lastIndexOf('/');
          RepositoryFile parent = repo().getFile(slash == 0 ? "/" : path.substring(0, slash));
          if (parent == null || !parent.isFolder()) {
            throw new IllegalArgumentException("no folder for " + path);
          }
          saved = repo().createFile(parent.getId(), new RepositoryFile.Builder(path.substring(slash + 1)).build(), data,
              "Helix Data Services: publish");
        }
        return stamp(saved);
      }

      @Override
      public void delete(String path) {
        RepositoryFile f = repo().getFile(path);
        if (f != null) repo().deleteFile(f.getId(), true, "Helix Data Services: unpublish");
      }
    };
  }

  static String stamp(RepositoryFile f) {
    if (f.getVersionId() != null) return "v:" + f.getVersionId();
    return "t:" + (f.getLastModifiedDate() == null ? 0 : f.getLastModifiedDate().getTime()) + ":" + f.getFileSize();
  }

  /** The platform's PDI stream converter for a .ktr or .kjb path, or null on a server without one. */
  private static Converter converter(String path) {
    String name = path.toLowerCase(java.util.Locale.ROOT).endsWith(".kjb") ? "PDIJobStreamConverter"
        : "PDITransformationStreamConverter";
    try {
      return PlatformAccess.get(Converter.class, null, java.util.Map.of("name", name));
    } catch (RuntimeException e) {
      return null;
    }
  }
}
