/*
 * Atomic Policy Updates POC. See CLAUDE.md / rfc-policy-co-commit.md.
 *
 * Gap #2b: the sibling policy rides the UpdateTableRequest that Iceberg's OWN client commit builder
 * (RESTTableOperations) emits — not a request assembled by an extension exec. A policy staged on the
 * table's operations is carried on a plain `updateSchema().commit()`, travels over real HTTP to the
 * server, and co-commits atomically with the metadata change through CatalogHandlers.
 *
 * This is in package org.apache.iceberg.rest to reach the package-private RESTTableOperations seam.
 */
package org.apache.iceberg.rest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import dev.poc.atomicpolicy.catalog.BoundColumnMask;
import dev.poc.atomicpolicy.catalog.CommitFault;
import dev.poc.atomicpolicy.catalog.H2PolicyCatalog;
import dev.poc.atomicpolicy.client.PolicyCommits;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.BaseTable;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.policy.PolicyUpdate;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class EngineCommitPolicyOverWireTest {

  private static final TableIdentifier EVENTS = TableIdentifier.of("db", "events");

  private H2PolicyCatalog serverCatalog;
  private PocRestServer server;
  private RESTCatalog client;

  @BeforeEach
  void setUp() {
    serverCatalog =
        new H2PolicyCatalog(
            "rest_poc", "jdbc:h2:mem:poc_gap2b_" + System.nanoTime() + ";DB_CLOSE_DELAY=-1");
    server = PocRestServer.start(serverCatalog);

    client = new RESTCatalog();
    client.initialize(
        "c",
        Map.of(
            CatalogProperties.URI, server.uri(),
            CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO"));
    client.createNamespace(Namespace.of("db"));
    client.createTable(
        EVENTS,
        new org.apache.iceberg.Schema(
            Types.NestedField.required(1, "event_id", Types.IntegerType.get()),
            Types.NestedField.required(2, "ts", Types.LongType.get())));
  }

  @AfterEach
  void tearDown() throws Exception {
    if (client != null) {
      client.close();
    }
    if (server != null) {
      server.close();
    }
  }

  // mask ssn (the column this commit adds) with mask_pii_regional(ts); references = [ssn, ts].
  private static final String MASK_TRANSFORM =
      "{\"type\":\"apply\",\"func-name\":\"mask_pii_regional\","
          + "\"arguments\":[{\"type\":\"reference\",\"name\":\"ts\"}]}";

  private void stagePolicyOnNextCommit(Table table, java.util.List<PolicyUpdate> policies) {
    ((RESTTableOperations) ((BaseTable) table).operations()).stagePolicies(policies);
  }

  @Test
  void policyRidesIcebergClientCommit_overTheWire_coCommitsAtomically() {
    Table table = client.loadTable(EVENTS);
    // Mask references ssn, the column this very commit adds; bound at the server against the
    // committed schema.
    stagePolicyOnNextCommit(
        table, PolicyCommits.boundToNewSchema().columnMask("ssn", MASK_TRANSFORM).build());

    // A PLAIN Iceberg commit — no extension exec, no hand-assembled request.
    table.updateSchema().addColumn("ssn", Types.StringType.get()).commit();

    // Server (source of truth) shows the column AND the mask landed together.
    Table serverTable = serverCatalog.loadTable(EVENTS);
    assertThat(serverTable.schema().findField("ssn")).isNotNull();
    int ssnFieldId = serverTable.schema().findField("ssn").fieldId();

    List<BoundColumnMask> masks = serverCatalog.store().columnMasks(EVENTS.toString());
    assertThat(masks).hasSize(1);
    assertThat(masks.get(0).maskedColumnName()).isEqualTo("ssn");
    assertThat(masks.get(0).maskedFieldId())
        .as("ssn bound to its in-flight field-id, via Iceberg's own client commit over HTTP")
        .isEqualTo(ssnFieldId);
  }

  @Test
  void policyRidesIcebergClientCommit_atomicRollback_overTheWire() {
    serverCatalog.setFault(CommitFault.policySide());

    Table table = client.loadTable(EVENTS);
    stagePolicyOnNextCommit(
        table, PolicyCommits.boundToNewSchema().columnMask("ssn", MASK_TRANSFORM).build());

    assertThatThrownBy(
            () -> table.updateSchema().addColumn("ssn", Types.StringType.get()).commit())
        .isInstanceOf(RuntimeException.class);

    // Server rolled back BOTH halves.
    Table serverTable = serverCatalog.loadTable(EVENTS);
    assertThat(serverTable.schema().findField("ssn"))
        .as("over-the-wire rollback: column not added")
        .isNull();
    assertThat(serverCatalog.store().columnMasks(EVENTS.toString()))
        .as("over-the-wire rollback: no masks persisted")
        .isEqualTo(Collections.emptyList());
  }
}
