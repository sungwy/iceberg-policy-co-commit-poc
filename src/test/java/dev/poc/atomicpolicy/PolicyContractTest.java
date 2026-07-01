/*
 * Atomic Policy Updates POC. See CLAUDE.md / rfc-policy-co-commit.md.
 *
 * Step 1 contract checkpoint: the policy is a SIBLING field on UpdateTableRequest (not an `updates`
 * member), it round-trips through the request parser, and a catalog that cannot co-commit a policy
 * REJECTS the commit rather than silently dropping it (capability negotiation is the safety net).
 */
package dev.poc.atomicpolicy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.poc.atomicpolicy.client.PolicyCommits;
import java.util.Collections;
import java.util.List;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.rest.CatalogHandlers;
import org.apache.iceberg.rest.policy.PolicyUpdate;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequestParser;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

class PolicyContractTest {

  // mask_pii_regional(event_id) masking ssn — references manifest = [ssn, event_id].
  private static final String MASK_TRANSFORM =
      "{\"type\":\"apply\",\"func-name\":\"mask_pii_regional\","
          + "\"arguments\":[{\"type\":\"reference\",\"name\":\"event_id\"}]}";

  @Test
  void policyIsSiblingField_andRoundTripsThroughTheRequestParser() {
    List<PolicyUpdate> policyUpdates =
        PolicyCommits.boundToNewSchema().columnMask("ssn", MASK_TRANSFORM).build();

    UpdateTableRequest request =
        UpdateTableRequest.create(
            TableIdentifier.of("db", "events"),
            Collections.singletonList(new UpdateRequirement.AssertCurrentSchemaID(0)),
            Collections.singletonList(new MetadataUpdate.SetCurrentSchema(-1)),
            policyUpdates);

    String json = UpdateTableRequestParser.toJson(request, true);
    JsonNode tree = readTree(json);

    // The policy is a TOP-LEVEL sibling `policy-updates` list, NOT a member of the `updates` array.
    assertThat(tree.has("policy-updates")).isTrue();
    JsonNode first = tree.path("policy-updates").path(0);
    assertThat(first.path("address").asText()).isEqualTo("apply-column-masks");
    // New shape: a references manifest (by name), and no bind-schema-id on the wire.
    assertThat(first.path("references").toString()).contains("event_id").contains("ssn");
    assertThat(json).doesNotContain("bind-schema-id");
    for (JsonNode update : tree.path("updates")) {
      assertThat(update.path("action").asText())
          .as("the updates union is untouched — no policy action leaked into it")
          .isNotEqualTo("apply-column-masks");
    }

    UpdateTableRequest parsed = UpdateTableRequestParser.fromJson(json);
    assertThat(parsed.policyUpdates()).hasSize(1);
    assertThat(parsed.policyUpdates().get(0).address()).isEqualTo("apply-column-masks");
    assertThat(parsed.updates()).hasSize(1);
  }

  @Test
  void catalogWithoutPolicySupport_rejectsTheCommit_ratherThanDroppingThePolicy() {
    // InMemoryCatalog's TableOperations does NOT implement SupportsPolicyCommit.
    InMemoryCatalog catalog = new InMemoryCatalog();
    catalog.initialize("plain", Collections.emptyMap());
    catalog.createNamespace(Namespace.of("db"));
    TableIdentifier ident = TableIdentifier.of("db", "events");
    Schema schema =
        new Schema(Types.NestedField.required(1, "event_id", Types.IntegerType.get()));
    Table table = catalog.buildTable(ident, schema).create();

    List<PolicyUpdate> policyUpdates =
        PolicyCommits.boundToNewSchema()
            .columnMask(
                "event_id",
                "{\"type\":\"apply\",\"func-name\":\"mask_pii_regional\",\"arguments\":[]}")
            .build();
    UpdateTableRequest request =
        UpdateTableRequest.create(
            ident,
            Collections.singletonList(
                new UpdateRequirement.AssertCurrentSchemaID(table.schema().schemaId())),
            Collections.emptyList(),
            policyUpdates);

    assertThatThrownBy(() -> CatalogHandlers.updateTable(catalog, ident, request))
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("does not support policy co-commit");
  }

  private static JsonNode readTree(String json) {
    try {
      return new ObjectMapper().readTree(json);
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }
}
