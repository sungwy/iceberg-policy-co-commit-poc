/*
 * Atomic Policy Updates POC. See CLAUDE.md / rfc-policy-co-commit.md.
 *
 * The HEADLINE proof (Step 2): a policy change rides inside an Iceberg REST commit and lands
 * atomically with the metadata change, with column references bound to field-ids server-side
 * against the committed schema. Atomicity is proven by a REAL JDBC rollback in both directions.
 *
 * Expressed over the column-mask payload: add-column ssn + apply-column-masks masking ssn with
 * mask_pii_regional(ts) — binding resolves the in-flight `ssn` (added this commit) and the existing
 * `ts`, references-only, function opaque.
 */
package dev.poc.atomicpolicy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.poc.atomicpolicy.catalog.BoundColumnMask;
import dev.poc.atomicpolicy.catalog.CommitFault;
import dev.poc.atomicpolicy.catalog.H2PolicyCatalog;
import dev.poc.atomicpolicy.client.PolicyCommits;
import java.util.List;
import org.apache.iceberg.Table;
import org.apache.iceberg.rest.CatalogHandlers;
import org.apache.iceberg.rest.policy.PolicyUpdate;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequestParser;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class AtomicPolicyCommitTest {

  // mask_pii_regional(ts) — opaque function reading the existing `ts` column, masking the new `ssn`.
  private static String maskTransform(String usingColumn) {
    return "{\"type\":\"apply\",\"func-name\":\"mask_pii_regional\","
        + "\"arguments\":[{\"type\":\"reference\",\"name\":\""
        + usingColumn
        + "\"}]}";
  }

  private H2PolicyCatalog catalog;
  private String tableKey;

  @BeforeEach
  void setUp() {
    catalog = TestSupport.freshCatalog();
    TestSupport.createEventsAtS0(catalog);
    tableKey = TestSupport.EVENTS.toString();
  }

  /** Build the fused commit: add-column ssn + apply-column-masks masking ssn with mask(ts). */
  private UpdateTableRequest fusedCommit() {
    Table table = catalog.loadTable(TestSupport.EVENTS); // S0
    List<PolicyUpdate> policyUpdates =
        PolicyCommits.boundToNewSchema().columnMask("ssn", maskTransform("ts")).build();
    UpdateTableRequest request =
        UpdateTableRequest.create(
            TestSupport.EVENTS,
            TestSupport.assertCurrentSchema(table),
            TestSupport.addSsnColumn(TestSupport.eventsWithSsn(table)),
            policyUpdates);
    // Round-trip through the wire parser to prove the policy rides inside the REST commit request.
    String json = UpdateTableRequestParser.toJson(request, true);
    assertThat(json).contains("policy-updates").contains("apply-column-masks").contains("ssn");
    return UpdateTableRequestParser.fromJson(json);
  }

  @Test
  void happyPath_metadataAndMaskLand_ssnBoundToPostCommitFieldId() throws Exception {
    UpdateTableRequest request = fusedCommit();
    assertThat(request.policyUpdates()).as("policy survives the wire round-trip").isNotEmpty();

    CatalogHandlers.updateTable(catalog, TestSupport.EVENTS, request);

    // metadata landed: ssn is now a column
    Table reloaded = catalog.loadTable(TestSupport.EVENTS);
    assertThat(reloaded.schema().findField("ssn")).isNotNull();
    int ssnFieldId = reloaded.schema().findField("ssn").fieldId();
    int tsFieldId = reloaded.schema().findField("ts").fieldId();

    // mask landed, bound by field-id against the post-commit schema (ssn was created THIS commit)
    List<BoundColumnMask> masks = catalog.store().columnMasks(tableKey);
    assertThat(masks).hasSize(1);
    assertThat(masks.get(0).maskedFieldId())
        .as("ssn binds to its NEW field-id from the in-commit schema")
        .isEqualTo(ssnFieldId);

    JsonNode bound = new ObjectMapper().readTree(masks.get(0).boundJson());
    assertThat(bound.path("column").path("id").asInt()).isEqualTo(ssnFieldId);
    assertThat(bound.path("transform").path("arguments").get(0).path("id").asInt())
        .as("the existing `ts` mask input binds to its field-id")
        .isEqualTo(tsFieldId);
    assertThat(bound.path("transform").path("func-name").asText()).isEqualTo("mask_pii_regional");
  }

  @Test
  void atomicRollback_policyFailure_neitherMetadataNorMaskPersist() {
    catalog.setFault(CommitFault.policySide());

    assertThatThrownBy(() -> CatalogHandlers.updateTable(catalog, TestSupport.EVENTS, fusedCommit()))
        .isInstanceOf(RuntimeException.class);

    assertNeitherLanded();
  }

  @Test
  void atomicRollback_metadataFailure_neitherMetadataNorMaskPersist() {
    catalog.setFault(CommitFault.metadataSide());

    assertThatThrownBy(() -> CatalogHandlers.updateTable(catalog, TestSupport.EVENTS, fusedCommit()))
        .isInstanceOf(RuntimeException.class);

    assertNeitherLanded();
  }

  @Test
  void absentColumn_wholeCommitRejected_nothingPersisted() {
    Table table = catalog.loadTable(TestSupport.EVENTS);
    // Mask input references a column that neither exists nor is added by this commit.
    List<PolicyUpdate> policyUpdates =
        PolicyCommits.boundToNewSchema()
            .columnMask("ssn", maskTransform("does_not_exist"))
            .build();
    UpdateTableRequest request =
        UpdateTableRequest.create(
            TestSupport.EVENTS,
            TestSupport.assertCurrentSchema(table),
            TestSupport.addSsnColumn(TestSupport.eventsWithSsn(table)),
            policyUpdates);

    assertThatThrownBy(() -> CatalogHandlers.updateTable(catalog, TestSupport.EVENTS, request))
        .isInstanceOf(RuntimeException.class)
        .hasMessageContaining("does_not_exist");

    assertNeitherLanded();
  }

  /** S0 invariant: the ssn column was NOT added and the mask store is empty for the table. */
  private void assertNeitherLanded() {
    Table reloaded = catalog.loadTable(TestSupport.EVENTS);
    assertThat(reloaded.schema().findField("ssn"))
        .as("metadata change rolled back: ssn column absent")
        .isNull();
    assertThat(catalog.store().columnMasks(tableKey))
        .as("policy change rolled back: no masks persisted")
        .isEmpty();
  }
}
