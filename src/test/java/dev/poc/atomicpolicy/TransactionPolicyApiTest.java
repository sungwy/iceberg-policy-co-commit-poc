/*
 * Atomic Policy Updates POC. See CLAUDE.md / rfc-policy-co-commit.md.
 *
 * The first-class client API: policy as a pending update on a Transaction. A policy authored via
 * `transaction.updatePolicy().add(address, references, body)` rides the SAME single commit as
 * `updateSchema().addColumn(...)` — Iceberg's own machinery builds and POSTs the one
 * UpdateTableRequest with the sibling policy, and the server binds + co-commits atomically. The
 * builder is payload-agnostic (it mirrors the wire PolicyUpdate); here it carries a column mask.
 */
package dev.poc.atomicpolicy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.poc.atomicpolicy.catalog.BoundColumnMask;
import dev.poc.atomicpolicy.catalog.CommitFault;
import dev.poc.atomicpolicy.catalog.H2PolicyCatalog;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.PocRestServer;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class TransactionPolicyApiTest {

  private static final TableIdentifier EVENTS = TableIdentifier.of("db", "events");

  // apply-column-masks body masking ssn with mask_pii_regional(ts); references manifest = [ssn, ts].
  private static final String MASK_BODY =
      "{\"masks\":[{\"column\":{\"type\":\"reference\",\"name\":\"ssn\"},"
          + "\"transform\":{\"type\":\"apply\",\"func-name\":\"mask_pii_regional\","
          + "\"arguments\":[{\"type\":\"reference\",\"name\":\"ts\"}]}}]}";

  private H2PolicyCatalog serverCatalog;
  private PocRestServer server;
  private RESTCatalog client;

  @BeforeEach
  void setUp() {
    serverCatalog =
        new H2PolicyCatalog(
            "rest_poc", "jdbc:h2:mem:poc_txnapi_" + System.nanoTime() + ";DB_CLOSE_DELAY=-1");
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
        new Schema(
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

  @Test
  void updatePolicy_onTransaction_coCommitsMaskWithSchemaChange() throws Exception {
    Transaction txn = client.loadTable(EVENTS).newTransaction();

    txn.updateSchema().addColumn("ssn", Types.StringType.get()).commit();
    txn.updatePolicy().add("apply-column-masks", List.of("ssn", "ts"), MASK_BODY).commit();

    txn.commitTransaction(); // ONE UpdateTableRequest: schema updates + sibling policy

    Table serverTable = serverCatalog.loadTable(EVENTS);
    assertThat(serverTable.schema().findField("ssn")).isNotNull();
    int ssnFieldId = serverTable.schema().findField("ssn").fieldId();

    List<BoundColumnMask> masks = serverCatalog.store().columnMasks(EVENTS.toString());
    assertThat(masks).hasSize(1);
    assertThat(masks.get(0).maskedFieldId())
        .as("ssn bound to its in-flight field-id, via Transaction.updatePolicy() over HTTP")
        .isEqualTo(ssnFieldId);
    JsonNode bound = new ObjectMapper().readTree(masks.get(0).boundJson());
    assertThat(bound.path("transform").path("func-name").asText()).isEqualTo("mask_pii_regional");
  }

  @Test
  void updatePolicy_onTransaction_atomicRollback() {
    serverCatalog.setFault(CommitFault.policySide());

    Transaction txn = client.loadTable(EVENTS).newTransaction();
    txn.updateSchema().addColumn("ssn", Types.StringType.get()).commit();
    txn.updatePolicy().add("apply-column-masks", List.of("ssn", "ts"), MASK_BODY).commit();

    assertThatThrownBy(txn::commitTransaction).isInstanceOf(RuntimeException.class);

    Table serverTable = serverCatalog.loadTable(EVENTS);
    assertThat(serverTable.schema().findField("ssn")).as("rollback: column not added").isNull();
    assertThat(serverCatalog.store().columnMasks(EVENTS.toString()))
        .as("rollback: no masks")
        .isEmpty();
  }

  @Test
  void updatePolicy_emptyReferences_rejected() {
    Transaction txn = client.loadTable(EVENTS).newTransaction();
    txn.updateSchema().addColumn("ssn", Types.StringType.get()).commit();
    // The envelope requires a non-empty references manifest (every change binds at least one column).
    assertThatThrownBy(
            () ->
                txn.updatePolicy()
                    .add("apply-column-masks", List.of(), MASK_BODY)
                    .commit())
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("non-empty");
  }
}
