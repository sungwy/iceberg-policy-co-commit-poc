/*
 * Atomic Policy Updates POC. See CLAUDE.md / rfc-policy-co-commit.md.
 */
package dev.poc.atomicpolicy.server;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import org.apache.iceberg.rest.responses.ConfigResponse;
import org.apache.iceberg.rest.responses.ConfigResponseParser;

/**
 * Minimal REST catalog server for the POC, built on the JDK's {@link HttpServer} (no Jetty needed).
 *
 * <p>Currently serves only {@code GET /v1/config} (a plain config — V1 proposes NO capability
 * handshake; a policy-supporting catalog is trusted out of band and rejects a policy it cannot
 * honor). Enough for the Step-0 smoke test. The headline atomicity proof drives {@code
 * CatalogHandlers} directly (no HTTP), so full REST routing is intentionally deferred until the
 * Spark-interop path needs it.
 */
public final class PocCatalogServer implements AutoCloseable {

  private final HttpServer http;

  private PocCatalogServer(HttpServer http) {
    this.http = http;
  }

  public static PocCatalogServer start(int port) {
    try {
      HttpServer http = HttpServer.create(new InetSocketAddress(port), 0);
      http.createContext(
          "/v1/config",
          exchange -> {
            byte[] body =
                ConfigResponseParser.toJson(ConfigResponse.builder().build(), true)
                    .getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
              os.write(body);
            }
          });
      http.start();
      return new PocCatalogServer(http);
    } catch (IOException e) {
      throw new RuntimeException("Failed to start POC catalog server", e);
    }
  }

  public int port() {
    return http.getAddress().getPort();
  }

  public String baseUri() {
    return "http://localhost:" + port();
  }

  @Override
  public void close() {
    http.stop(0);
  }

  public static void main(String[] args) {
    int port = args.length > 0 ? Integer.parseInt(args[0]) : 8181;
    PocCatalogServer server = PocCatalogServer.start(port);
    System.out.println("POC catalog server listening on " + server.baseUri() + "/v1/config");
  }
}
