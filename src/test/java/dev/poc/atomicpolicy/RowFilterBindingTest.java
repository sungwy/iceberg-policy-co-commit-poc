/*
 * Atomic Policy Updates POC. See CLAUDE.md / rfc-policy-co-commit.md.
 *
 * Step 4b: binding-at-commit works over a STRUCTURED multi-column predicate in the standardized
 * Iceberg Expression form — not just a flat grant. The filter references a column the SAME commit
 * adds (the case a pre-staged taxonomy cannot express). The write path is the binding-at-commit
 * PRODUCER of the bound field-id references that FGAC consumes on read.
 */
package dev.poc.atomicpolicy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.poc.atomicpolicy.catalog.BoundRowFilter;
import dev.poc.atomicpolicy.catalog.CommitFault;
import dev.poc.atomicpolicy.catalog.H2PolicyCatalog;
import dev.poc.atomicpolicy.client.PolicyCommits;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.rest.CatalogHandlers;
import org.apache.iceberg.rest.policy.PolicyUpdate;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequestParser;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class RowFilterBindingTest {

  // clearance <= user_clearance() AND event_id > 0  — authored with UNBOUND (by-name) references.
  // `clearance` is the column this very commit adds; `event_id` already exists. Multi-column +
  // structured (an `apply` function call), so a pre-staged taxonomy cannot express it.
  private static final String UNBOUND_FILTER =
      "{\"type\":\"and\","
          + "\"left\":{\"type\":\"lt-eq\","
          + "\"left\":{\"type\":\"reference\",\"name\":\"clearance\"},"
          + "\"right\":{\"type\":\"apply\",\"func-name\":\"user_clearance\",\"arguments\":[]}},"
          + "\"right\":{\"type\":\"gt\","
          + "\"left\":{\"type\":\"reference\",\"name\":\"event_id\"},"
          + "\"right\":{\"type\":\"literal\",\"value\":0}}}";

  private H2PolicyCatalog catalog;
  private String tableKey;

  @BeforeEach
  void setUp() {
    catalog = TestSupport.freshCatalog();
    TestSupport.createEventsAtS0(catalog);
    tableKey = TestSupport.EVENTS.toString();
  }

  /** Commit: ADD COLUMN clearance INT + apply-row-filter referencing clearance and event_id. */
  private UpdateTableRequest commitWithRowFilter() {
    Table table = catalog.loadTable(TestSupport.EVENTS);
    List<Types.NestedField> columns = new ArrayList<>(table.schema().columns());
    columns.add(Types.NestedField.optional(3, "clearance", Types.IntegerType.get()));
    Schema withClearance = new Schema(columns);

    List<MetadataUpdate> updates = new ArrayList<>();
    updates.add(new MetadataUpdate.AddSchema(withClearance));
    updates.add(new MetadataUpdate.SetCurrentSchema(-1));

    List<PolicyUpdate> policyUpdates =
        PolicyCommits.boundToNewSchema().rowFilter(UNBOUND_FILTER).build();

    UpdateTableRequest request =
        UpdateTableRequest.create(
            TestSupport.EVENTS,
            Collections.singletonList(
                new UpdateRequirement.AssertCurrentSchemaID(table.schema().schemaId())),
            updates,
            policyUpdates);
    // Round-trip through the wire parser (the predicate rides the sibling policy field).
    return UpdateTableRequestParser.fromJson(UpdateTableRequestParser.toJson(request, true));
  }

  @Test
  void rowFilter_boundToInFlightFieldId_referencesOnly_noTypeFreeze() throws Exception {
    CatalogHandlers.updateTable(catalog, TestSupport.EVENTS, commitWithRowFilter());

    Table reloaded = catalog.loadTable(TestSupport.EVENTS);
    int clearanceId = reloaded.schema().findField("clearance").fieldId();
    int eventIdId = reloaded.schema().findField("event_id").fieldId();

    List<BoundRowFilter> filters = catalog.store().rowFilters(tableKey);
    assertThat(filters).hasSize(1);

    JsonNode bound = new ObjectMapper().readTree(filters.get(0).boundJson());
    JsonNode clearanceRef = bound.path("left").path("left");
    JsonNode eventIdRef = bound.path("right").path("left");

    // Unbound (name) references were rewritten to bound (id) references against THIS commit's schema.
    assertThat(clearanceRef.path("id").asInt())
        .as("clearance binds to the field-id created by this same commit")
        .isEqualTo(clearanceId);
    assertThat(clearanceRef.has("name")).isFalse();
    assertThat(eventIdRef.path("id").asInt()).isEqualTo(eventIdId);

    // The apply (function) node is preserved structurally.
    assertThat(bound.path("left").path("right").path("func-name").asText())
        .isEqualTo("user_clearance");

    // References only — no data-type was frozen onto any literal during binding.
    assertThat(filters.get(0).boundJson()).doesNotContain("data-type");
    assertThat(bound.path("right").path("right").path("value").asInt()).isEqualTo(0);
  }

  @Test
  void rowFilter_atomicRollback_neitherColumnNorFilterPersists() {
    catalog.setFault(CommitFault.policySide()); // fault after policy rows, before the pointer advances

    assertThatThrownBy(
            () -> CatalogHandlers.updateTable(catalog, TestSupport.EVENTS, commitWithRowFilter()))
        .isInstanceOf(RuntimeException.class);

    Table reloaded = catalog.loadTable(TestSupport.EVENTS);
    assertThat(reloaded.schema().findField("clearance"))
        .as("rollback: the clearance column was not added")
        .isNull();
    assertThat(catalog.store().rowFilters(tableKey))
        .as("rollback: the row filter was not persisted")
        .isEmpty();
  }

  @Test
  void absentColumn_rowFilterRejected_nothingPersisted() {
    Table table = catalog.loadTable(TestSupport.EVENTS);
    // Filter references a column that neither exists nor is added by this commit.
    String badFilter =
        "{\"type\":\"is-null\",\"child\":{\"type\":\"reference\",\"name\":\"nope\"}}";
    List<PolicyUpdate> policyUpdates =
        PolicyCommits.boundToNewSchema().rowFilter(badFilter).build();
    UpdateTableRequest request =
        UpdateTableRequest.create(
            TestSupport.EVENTS,
            Collections.singletonList(
                new UpdateRequirement.AssertCurrentSchemaID(table.schema().schemaId())),
            Collections.singletonList(new MetadataUpdate.SetCurrentSchema(0)),
            policyUpdates);

    assertThatThrownBy(() -> CatalogHandlers.updateTable(catalog, TestSupport.EVENTS, request))
        .isInstanceOf(RuntimeException.class)
        .hasMessageContaining("nope");

    assertThat(catalog.store().rowFilters(tableKey)).isEmpty();
  }
}
