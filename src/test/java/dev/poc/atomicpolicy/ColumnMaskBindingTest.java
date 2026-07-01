/*
 * Atomic Policy Updates POC. See CLAUDE.md / rfc-policy-co-commit.md.
 *
 * Column-mask binding-at-commit. Headline payload for the spike: an opaque masking function applied
 * to a column the SAME commit adds, reading an input column that already exists — so binding must
 * resolve BOTH a brand-new in-flight field-id (the masked column) and an existing one (the mask
 * input), against the resulting schema, over the standardized Iceberg Expression form. The catalog
 * binds references ONLY; the mask function name stays opaque. This is the write-side PRODUCER of the
 * field-id-bound mask expressions that FGAC consumes on read.
 *
 * Models the vendor surface statement:
 *   ALTER TABLE persons ADD COLUMN ssn STRING MASK mask_pii_regional USING COLUMNS (region)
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
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.CatalogHandlers;
import org.apache.iceberg.rest.policy.PolicyUpdate;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.rest.requests.UpdateTableRequestParser;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ColumnMaskBindingTest {

  private static final TableIdentifier PERSONS = TableIdentifier.of("db", "persons");

  // mask_pii_regional(region) — an opaque function reading the existing `region` column, applied to
  // the freshly-added `ssn`. Authored UNBOUND (by name).
  private static final String UNBOUND_TRANSFORM =
      "{\"type\":\"apply\",\"func-name\":\"mask_pii_regional\","
          + "\"arguments\":[{\"type\":\"reference\",\"name\":\"region\"}]}";

  private H2PolicyCatalog catalog;
  private String tableKey;

  @BeforeEach
  void setUp() {
    catalog = TestSupport.freshCatalog();
    // persons @ S0: id (1), region (2) — region is the mask input that already exists.
    Schema schema =
        new Schema(
            Types.NestedField.required(1, "id", Types.IntegerType.get()),
            Types.NestedField.optional(2, "region", Types.StringType.get()));
    catalog.buildTable(PERSONS, schema).create();
    tableKey = PERSONS.toString();
  }

  /** Commit: ADD COLUMN ssn STRING + apply-column-masks masking ssn with mask_pii_regional(region). */
  private UpdateTableRequest commitWithMask() {
    Table table = catalog.loadTable(PERSONS);
    List<Types.NestedField> columns = new ArrayList<>(table.schema().columns());
    columns.add(Types.NestedField.optional(3, "ssn", Types.StringType.get()));
    Schema withSsn = new Schema(columns);

    List<MetadataUpdate> updates = new ArrayList<>();
    updates.add(new MetadataUpdate.AddSchema(withSsn));
    updates.add(new MetadataUpdate.SetCurrentSchema(-1));

    List<PolicyUpdate> policyUpdates =
        PolicyCommits.boundToNewSchema().columnMask("ssn", UNBOUND_TRANSFORM).build();

    UpdateTableRequest request =
        UpdateTableRequest.create(
            PERSONS,
            Collections.singletonList(
                new UpdateRequirement.AssertCurrentSchemaID(table.schema().schemaId())),
            updates,
            policyUpdates);
    // Round-trip through the wire parser (the mask rides the sibling policy-updates field).
    return UpdateTableRequestParser.fromJson(UpdateTableRequestParser.toJson(request, true));
  }

  @Test
  void mask_bindsInFlightAndExistingFieldIds_opaqueFunctionPreserved_noTypeFreeze() throws Exception {
    CatalogHandlers.updateTable(catalog, PERSONS, commitWithMask());

    Table reloaded = catalog.loadTable(PERSONS);
    int ssnId = reloaded.schema().findField("ssn").fieldId();
    int regionId = reloaded.schema().findField("region").fieldId();

    List<BoundColumnMask> masks = catalog.store().columnMasks(tableKey);
    assertThat(masks).hasSize(1);

    BoundColumnMask mask = masks.get(0);
    // Masked column bound to the field-id THIS SAME commit created.
    assertThat(mask.maskedFieldId())
        .as("ssn (masked column) binds to the field-id created by this same commit")
        .isEqualTo(ssnId);

    JsonNode bound = new ObjectMapper().readTree(mask.boundJson());
    JsonNode columnRef = bound.path("column");
    JsonNode argRef = bound.path("transform").path("arguments").get(0);

    // column reference rewritten name -> id (new in-flight field-id).
    assertThat(columnRef.path("id").asInt()).isEqualTo(ssnId);
    assertThat(columnRef.has("name")).isFalse();
    // mask input `region` rewritten name -> id (existing field-id).
    assertThat(argRef.path("id").asInt()).isEqualTo(regionId);
    assertThat(argRef.has("name")).isFalse();

    // The opaque mask function is carried through untouched (the catalog never interprets it).
    assertThat(bound.path("transform").path("func-name").asText()).isEqualTo("mask_pii_regional");
    // References only — no data-type frozen during binding.
    assertThat(mask.boundJson()).doesNotContain("data-type");
  }

  @Test
  void mask_atomicRollback_neitherColumnNorMaskPersists() {
    catalog.setFault(CommitFault.policySide()); // fault after policy rows, before the pointer advances

    assertThatThrownBy(() -> CatalogHandlers.updateTable(catalog, PERSONS, commitWithMask()))
        .isInstanceOf(RuntimeException.class);

    Table reloaded = catalog.loadTable(PERSONS);
    assertThat(reloaded.schema().findField("ssn"))
        .as("rollback: the ssn column was not added")
        .isNull();
    assertThat(catalog.store().columnMasks(tableKey))
        .as("rollback: the column mask was not persisted")
        .isEmpty();
  }

  @Test
  void mask_inputColumnAbsent_rejected_nothingPersisted() {
    Table table = catalog.loadTable(PERSONS);
    // Mask input references a column that neither exists nor is added by this commit.
    String badTransform =
        "{\"type\":\"apply\",\"func-name\":\"mask_pii_regional\","
            + "\"arguments\":[{\"type\":\"reference\",\"name\":\"nope\"}]}";
    List<PolicyUpdate> policyUpdates =
        PolicyCommits.boundToNewSchema().columnMask("id", badTransform).build();
    UpdateTableRequest request =
        UpdateTableRequest.create(
            PERSONS,
            Collections.singletonList(
                new UpdateRequirement.AssertCurrentSchemaID(table.schema().schemaId())),
            Collections.singletonList(new MetadataUpdate.SetCurrentSchema(0)),
            policyUpdates);

    assertThatThrownBy(() -> CatalogHandlers.updateTable(catalog, PERSONS, request))
        .isInstanceOf(RuntimeException.class)
        .hasMessageContaining("nope");

    assertThat(catalog.store().columnMasks(tableKey)).isEmpty();
  }
}
