/*
 * Atomic Policy Updates POC. See CLAUDE.md / rfc-policy-co-commit.md.
 *
 * Step 5: a minimal real-HTTP REST catalog server, so a STOCK Iceberg `rest` SparkCatalog can do
 * standard DDL against the same H2-backed policy catalog. It bridges the JDK HttpServer to Iceberg's
 * own RESTCatalogAdapter (the exact routing the production server uses) — this class lives in
 * package org.apache.iceberg.rest only to reach the adapter's protected buildRequest/execute and the
 * Route table, mirroring what RESTCatalogServlet does for Jetty.
 */
package org.apache.iceberg.rest;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;
import java.util.function.Consumer;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.exceptions.RESTException;
import org.apache.iceberg.rest.HTTPRequest.HTTPMethod;
import org.apache.iceberg.rest.responses.ErrorResponse;
import org.apache.iceberg.util.Pair;

public final class PocRestServer implements AutoCloseable {

  private final HttpServer http;
  private final RESTCatalogAdapter adapter;
  private final ObjectMapper mapper = RESTObjectMapper.mapper();

  private PocRestServer(HttpServer http, RESTCatalogAdapter adapter) {
    this.http = http;
    this.adapter = adapter;
  }

  public static PocRestServer start(Catalog catalog) {
    try {
      RESTCatalogAdapter adapter = new RESTCatalogAdapter(catalog);
      HttpServer http = HttpServer.create(new InetSocketAddress(0), 0);
      PocRestServer server = new PocRestServer(http, adapter);
      http.createContext("/", server::handle);
      http.start();
      return server;
    } catch (IOException e) {
      throw new RuntimeException("Failed to start POC REST server", e);
    }
  }

  public String uri() {
    return "http://localhost:" + http.getAddress().getPort();
  }

  @Override
  public void close() {
    http.stop(0);
  }

  private void handle(HttpExchange exchange) throws IOException {
    try {
      HTTPMethod method = HTTPMethod.valueOf(exchange.getRequestMethod());
      String path = exchange.getRequestURI().getPath().substring(1); // strip leading '/'
      Pair<Route, Map<String, String>> routeAndVars = Route.from(method, path);

      if (routeAndVars == null) {
        writeJson(exchange, 400, errorJson(400, "No route for " + method + " " + path));
        return;
      }

      Route route = routeAndVars.first();
      Object body = null;
      if (route.requestClass() != null) {
        body = mapper.readValue(exchange.getRequestBody(), route.requestClass());
      }

      Map<String, String> queryParams = parseQuery(exchange.getRequestURI());
      Map<String, String> headers = new HashMap<>();
      exchange.getRequestHeaders().forEach((k, v) -> headers.put(k, v.isEmpty() ? "" : v.get(0)));

      HTTPRequest request = adapter.buildRequest(method, path, queryParams, headers, body);

      boolean head = method == HTTPMethod.HEAD;
      boolean[] responded = {false};
      Map<String, String> responseHeaders = new HashMap<>();

      // The adapter calls this on an error and then throws RESTException, mirroring the production
      // client's throwing handler. So we MUST write the error response here (not after execute).
      Consumer<ErrorResponse> errorHandler =
          error -> {
            responded[0] = true;
            try {
              if (head) {
                sendStatusOnly(exchange, error.code());
              } else {
                writeJson(exchange, error.code(), toJson(error));
              }
            } catch (IOException io) {
              throw new UncheckedIOException(io);
            }
          };

      Object responseBody =
          adapter.execute(request, route.responseClass(), errorHandler, responseHeaders::putAll);

      if (!responded[0]) {
        if (head) {
          sendStatusOnly(exchange, 204); // exists
        } else if (responseBody != null) {
          writeJson(exchange, 200, toJson(responseBody));
        } else {
          sendStatusOnly(exchange, noBodyStatus(route));
        }
      }
    } catch (RESTException e) {
      // The adapter throws this after the error handler already wrote the response; ignore.
    } catch (Exception e) {
      e.printStackTrace();
      try {
        writeJson(exchange, 500, errorJson(500, String.valueOf(e.getMessage())));
      } catch (IOException ignore) {
        // response may already be committed
      }
    }
  }

  private static int noBodyStatus(Route route) {
    if (route == Route.LOAD_TABLE) {
      return 304;
    }
    switch (route) {
      case NAMESPACE_EXISTS:
      case TABLE_EXISTS:
      case DROP_NAMESPACE:
      case DROP_TABLE:
      case RENAME_TABLE:
        return 204;
      default:
        return 200;
    }
  }

  private Map<String, String> parseQuery(URI uri) {
    Map<String, String> params = new HashMap<>();
    String query = uri.getRawQuery();
    if (query == null || query.isEmpty()) {
      return params;
    }
    for (String pair : query.split("&")) {
      int eq = pair.indexOf('=');
      if (eq > 0) {
        params.put(
            URLDecoder.decode(pair.substring(0, eq), StandardCharsets.UTF_8),
            URLDecoder.decode(pair.substring(eq + 1), StandardCharsets.UTF_8));
      }
    }
    return params;
  }

  private String toJson(Object value) {
    try {
      return mapper.writeValueAsString(value);
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  private String errorJson(int code, String message) {
    return toJson(ErrorResponse.builder().responseCode(code).withMessage(message).build());
  }

  private void sendStatusOnly(HttpExchange exchange, int status) throws IOException {
    exchange.sendResponseHeaders(status, -1);
    exchange.close();
  }

  private void writeJson(HttpExchange exchange, int status, String json) throws IOException {
    byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
    exchange.getResponseHeaders().add("Content-Type", "application/json");
    exchange.sendResponseHeaders(status, bytes.length);
    try (OutputStream os = exchange.getResponseBody()) {
      os.write(bytes);
    }
  }
}
