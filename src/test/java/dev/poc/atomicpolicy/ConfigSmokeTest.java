/*
 * Atomic Policy Updates POC. See CLAUDE.md / rfc-policy-co-commit.md.
 *
 * Step 0 smoke: the server boots and GET /v1/config returns a valid config. V1 proposes NO
 * capability handshake — a policy-supporting catalog is trusted out of band, and the only protocol
 * requirement is that a catalog reject a policy it cannot honor (proven by PolicyContractTest /
 * AmendmentNegativeTests N4). So there is deliberately no capability block to advertise or assert.
 */
package dev.poc.atomicpolicy;

import static org.assertj.core.api.Assertions.assertThat;

import dev.poc.atomicpolicy.server.PocCatalogServer;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import org.apache.iceberg.rest.responses.ConfigResponse;
import org.apache.iceberg.rest.responses.ConfigResponseParser;
import org.junit.jupiter.api.Test;

class ConfigSmokeTest {

  @Test
  void getConfig_bootsAndReturnsAValidConfig() throws Exception {
    try (PocCatalogServer server = PocCatalogServer.start(0)) {
      HttpResponse<String> response =
          HttpClient.newHttpClient()
              .send(
                  HttpRequest.newBuilder(URI.create(server.baseUri() + "/v1/config")).GET().build(),
                  HttpResponse.BodyHandlers.ofString());

      assertThat(response.statusCode()).isEqualTo(200);

      // The body round-trips through Iceberg's real (stock) ConfigResponse model — no custom fields.
      ConfigResponse parsed = ConfigResponseParser.fromJson(response.body());
      assertThat(parsed).isNotNull();
    }
  }
}
