/*
 * Amendment 01, Task 2 — the must-fail / all-or-nothing behaviors, expressed over the column-mask
 * payload. Each is server-side binder behavior (driven through CatalogHandlers) unless noted (N4).
 * "Verified" = run and confirmed.
 */
package dev.poc.atomicpolicy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.poc.atomicpolicy.catalog.H2PolicyCatalog;
import dev.poc.atomicpolicy.client.PolicyCommits;
import java.util.ArrayList;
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
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class AmendmentNegativeTests {

  private static final TableIdentifier EVENTS = TestSupport.EVENTS;

  private H2PolicyCatalog catalog;
  private String tableKey;

  @BeforeEach
  void setUp() {
    catalog = TestSupport.freshCatalog();
    TestSupport.createEventsAtS0(catalog); // event_id (1), ts (2) @ schema-id 0
    tableKey = EVENTS.toString();
  }

  // mask_pii_regional(usingCols...) — an opaque function over the named columns (unbound, by name).
  private static String maskTransform(String... usingCols) {
    StringBuilder args = new StringBuilder();
    for (int i = 0; i < usingCols.length; i++) {
      if (i > 0) {
        args.append(',');
      }
      args.append("{\"type\":\"reference\",\"name\":\"").append(usingCols[i]).append("\"}");
    }
    return "{\"type\":\"apply\",\"func-name\":\"mask_pii_regional\",\"arguments\":[" + args + "]}";
  }

  private List<UpdateRequirement> assertBase(Table table) {
    return Collections.singletonList(
        new UpdateRequirement.AssertCurrentSchemaID(table.schema().schemaId()));
  }

  private List<MetadataUpdate> addColumn(Schema withColumn) {
    List<MetadataUpdate> updates = new ArrayList<>();
    updates.add(new MetadataUpdate.AddSchema(withColumn));
    updates.add(new MetadataUpdate.SetCurrentSchema(-1));
    return updates;
  }

  /** S0 invariant: no schema change and no policy persisted. */
  private void assertNeitherLanded() {
    Table reloaded = catalog.loadTable(EVENTS);
    assertThat(reloaded.schema().findField("ssn")).as("schema change rolled back").isNull();
    assertThat(catalog.store().columnMasks(tableKey)).as("no masks persisted").isEmpty();
    assertThat(catalog.store().rowFilters(tableKey)).as("no row filters persisted").isEmpty();
  }

  // N1 — Unmatched name rejects the whole commit (discharges rejects-vs-skips: reject, never skip).
  @Test
  void n1_unmatchedName_rejectsWholeCommit() {
    Table table = catalog.loadTable(EVENTS);
    // add-column(ssn) + a mask whose input references a name that does not exist (Xx).
    List<PolicyUpdate> policy =
        PolicyCommits.boundToNewSchema().columnMask("ssn", maskTransform("Xx")).build();
    UpdateTableRequest request =
        UpdateTableRequest.create(
            EVENTS, assertBase(table), addColumn(TestSupport.eventsWithSsn(table)), policy);

    assertThatThrownBy(() -> CatalogHandlers.updateTable(catalog, EVENTS, request))
        .as("unmatched reference must REJECT loudly, never silently skip")
        .isInstanceOf(RuntimeException.class)
        .hasMessageContaining("Xx");

    assertNeitherLanded();
  }

  // N2 — Reference to a column dropped in the SAME commit rejects (binds against RESULTING schema).
  @Test
  void n2_referenceToSameCommitDroppedColumn_rejects() {
    Table table = catalog.loadTable(EVENTS);
    // drop ts: resulting schema = {event_id} only. ts exists in BASE but not the RESULTING schema.
    Schema withoutTs =
        new Schema(Types.NestedField.required(1, "event_id", Types.IntegerType.get()));
    // mask event_id using ts — ts is gone in the resulting schema.
    List<PolicyUpdate> policy =
        PolicyCommits.boundToNewSchema().columnMask("event_id", maskTransform("ts")).build();
    UpdateTableRequest request =
        UpdateTableRequest.create(EVENTS, assertBase(table), addColumn(withoutTs), policy);

    assertThatThrownBy(() -> CatalogHandlers.updateTable(catalog, EVENTS, request))
        .as("binding is against the resulting schema, not the base; ts is gone there")
        .isInstanceOf(RuntimeException.class)
        .hasMessageContaining("ts");

    // commit rejected -> ts still present (drop did not persist), no policy persisted.
    Table reloaded = catalog.loadTable(EVENTS);
    assertThat(reloaded.schema().findField("ts")).as("drop rolled back").isNotNull();
    assertThat(catalog.store().columnMasks(tableKey)).isEmpty();
  }

  // N3 — Partial-failure atomicity: one valid + one invalid PolicyUpdate -> neither, and no schema.
  @Test
  void n3_partialFailure_neitherPolicyNorSchemaPersists() {
    Table table = catalog.loadTable(EVENTS);
    List<PolicyUpdate> policy = new ArrayList<>();
    policy.addAll(
        PolicyCommits.boundToNewSchema().columnMask("ssn", maskTransform("ts")).build()); // valid
    policy.addAll(
        PolicyCommits.boundToNewSchema().columnMask("ssn", maskTransform("Zzz")).build()); // invalid
    UpdateTableRequest request =
        UpdateTableRequest.create(
            EVENTS, assertBase(table), addColumn(TestSupport.eventsWithSsn(table)), policy);

    assertThatThrownBy(() -> CatalogHandlers.updateTable(catalog, EVENTS, request))
        .isInstanceOf(RuntimeException.class)
        .hasMessageContaining("Zzz");

    assertNeitherLanded(); // binding never partially applies
  }

  // N4 — No silent loss: the SERVER is reached with an unhonored policy field -> reject loudly.
  // (Co-commit scope: add-column + policy. The catalog's ops does NOT implement SupportsPolicyCommit.
  //  The client silent-drop path is pinned separately by PolicyOnlyCommitProbeTest; held, not fixed.)
  @Test
  void n4_serverReachedWithUnhonoredField_rejectsNotDrops() {
    InMemoryCatalog plain = new InMemoryCatalog();
    plain.initialize("plain", Collections.emptyMap());
    plain.createNamespace(Namespace.of("db"));
    Schema base = new Schema(Types.NestedField.required(1, "event_id", Types.IntegerType.get()));
    Table table = plain.buildTable(EVENTS, base).create();

    List<Types.NestedField> cols = new ArrayList<>(table.schema().columns());
    cols.add(Types.NestedField.optional(2, "ssn", Types.StringType.get()));
    List<PolicyUpdate> policy =
        PolicyCommits.boundToNewSchema().columnMask("ssn", maskTransform("event_id")).build();
    UpdateTableRequest request =
        UpdateTableRequest.create(
            EVENTS,
            Collections.singletonList(
                new UpdateRequirement.AssertCurrentSchemaID(table.schema().schemaId())),
            addColumn(new Schema(cols)),
            policy);

    assertThatThrownBy(() -> CatalogHandlers.updateTable(plain, EVENTS, request))
        .as("a server that cannot honor policy must reject, never silently drop")
        .isInstanceOf(UnsupportedOperationException.class)
        .hasMessageContaining("does not support policy co-commit");

    assertThat(plain.loadTable(EVENTS).schema().findField("ssn"))
        .as("nothing persisted on reject")
        .isNull();
  }

  // N5 — Multi-policy-one-column atomicity: two masks on the SAME new column ssn (one using ts, one
  // using event_id). Both bind ssn to the same resulting field-id and persist atomically; if either
  // fails to bind, neither persists.
  private List<PolicyUpdate> twoMasksOnSsn(String secondUsingColumn) {
    List<PolicyUpdate> policy = new ArrayList<>();
    policy.addAll(PolicyCommits.boundToNewSchema().columnMask("ssn", maskTransform("ts")).build());
    policy.addAll(
        PolicyCommits.boundToNewSchema()
            .columnMask("ssn", maskTransform(secondUsingColumn))
            .build());
    return policy;
  }

  @Test
  void n5_positive_bothMasksBindSameFieldId_andPersistAtomically() {
    Table table = catalog.loadTable(EVENTS);
    UpdateTableRequest request =
        UpdateTableRequest.create(
            EVENTS,
            assertBase(table),
            addColumn(TestSupport.eventsWithSsn(table)),
            twoMasksOnSsn("event_id"));

    CatalogHandlers.updateTable(catalog, EVENTS, request);

    int ssnFieldId = catalog.loadTable(EVENTS).schema().findField("ssn").fieldId();
    assertThat(catalog.store().columnMasks(tableKey)).hasSize(2);
    assertThat(catalog.store().columnMasks(tableKey))
        .as("both masks bound to the SAME resulting field-id for ssn")
        .allSatisfy(m -> assertThat(m.maskedFieldId()).isEqualTo(ssnFieldId));
  }

  @Test
  void n5_negative_corruptOneReference_neitherPersists() {
    Table table = catalog.loadTable(EVENTS);
    // first mask on ssn is valid; the second mask references nope (does not resolve).
    UpdateTableRequest request =
        UpdateTableRequest.create(
            EVENTS,
            assertBase(table),
            addColumn(TestSupport.eventsWithSsn(table)),
            twoMasksOnSsn("nope"));

    assertThatThrownBy(() -> CatalogHandlers.updateTable(catalog, EVENTS, request))
        .isInstanceOf(RuntimeException.class)
        .hasMessageContaining("nope");

    assertNeitherLanded(); // the valid mask did NOT land either
  }
}
