/*
 * PROBE (review aid): how does a policy-only commit (no schema/metadata change) behave,
 * (A) server-side through CatalogHandlers directly, and (B) through the realistic client path
 * (Transaction.updatePolicy() with no updateSchema)? Findings reported in the review thread.
 */
package dev.poc.atomicpolicy;

import static org.assertj.core.api.Assertions.assertThat;

import dev.poc.atomicpolicy.catalog.BoundColumnMask;
import dev.poc.atomicpolicy.catalog.H2PolicyCatalog;
import dev.poc.atomicpolicy.client.PolicyCommits;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.Transaction;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.CatalogHandlers;
import org.apache.iceberg.rest.PocRestServer;
import org.apache.iceberg.rest.RESTCatalog;
import org.apache.iceberg.rest.policy.PolicyUpdate;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.Test;

class PolicyOnlyCommitProbeTest {

  private static final TableIdentifier EVENTS = TableIdentifier.of("db", "events");

  // Mask event_id with an opaque no-arg function; references manifest = [event_id] (the masked col).
  private static final String NOARG_TRANSFORM =
      "{\"type\":\"apply\",\"func-name\":\"mask_pii_regional\",\"arguments\":[]}";
  private static final String MASK_BODY =
      "{\"masks\":[{\"column\":{\"type\":\"reference\",\"name\":\"event_id\"},"
          + "\"transform\":"
          + NOARG_TRANSFORM
          + "}]}";

  /** (A) Server-side: build a policy-only UpdateTableRequest and hand it straight to CatalogHandlers. */
  @Test
  void serverSide_policyOnly_throughCatalogHandlers() {
    H2PolicyCatalog catalog = TestSupport.freshCatalog();
    TestSupport.createEventsAtS0(catalog);
    Table s0 = catalog.loadTable(EVENTS);

    List<PolicyUpdate> policyUpdates =
        PolicyCommits.boundToNewSchema() // bound against the resulting (== current) schema
            .columnMask("event_id", NOARG_TRANSFORM)
            .build();
    UpdateTableRequest req =
        UpdateTableRequest.create(
            EVENTS,
            Collections.singletonList(new UpdateRequirement.AssertCurrentSchemaID(s0.schema().schemaId())),
            Collections.emptyList(), // NO metadata updates
            policyUpdates);

    String pointerBefore = catalog.store().pointer(EVENTS.toString());
    CatalogHandlers.updateTable(catalog, EVENTS, req);
    String pointerAfter = catalog.store().pointer(EVENTS.toString());

    List<BoundColumnMask> masks = catalog.store().columnMasks(EVENTS.toString());
    System.out.println("[PROBE-A] masks persisted = " + masks.size());
    System.out.println("[PROBE-A] pointer changed = " + !pointerBefore.equals(pointerAfter)
        + "  (before=" + pointerBefore + " after=" + pointerAfter + ")");

    assertThat(masks).as("policy-only commit landed server-side").hasSize(1);
    assertThat(pointerAfter)
        .as("OBSERVE: did a policy-only commit churn the metadata pointer?")
        .isNotEqualTo(pointerBefore);
  }

  /** (B) Realistic client path: a transaction with ONLY a policy update, no schema change. */
  @Test
  void clientSide_policyOnly_throughTransactionUpdatePolicy() throws Exception {
    H2PolicyCatalog serverCatalog =
        new H2PolicyCatalog("rest_poc", "jdbc:h2:mem:poc_probe_" + System.nanoTime() + ";DB_CLOSE_DELAY=-1");
    PocRestServer server = PocRestServer.start(serverCatalog);
    RESTCatalog client = new RESTCatalog();
    client.initialize(
        "c",
        Map.of(
            CatalogProperties.URI, server.uri(),
            CatalogProperties.FILE_IO_IMPL, "org.apache.iceberg.inmemory.InMemoryFileIO"));
    client.createNamespace(Namespace.of("db"));
    client.createTable(
        EVENTS,
        new Schema(Types.NestedField.required(1, "event_id", Types.IntegerType.get())));

    try {
      Transaction txn = client.loadTable(EVENTS).newTransaction();
      // ONLY a policy update — NO updateSchema()/addColumn().
      txn.updatePolicy().add("apply-column-masks", List.of("event_id"), MASK_BODY).commit();
      txn.commitTransaction();

      List<BoundColumnMask> masks = serverCatalog.store().columnMasks(EVENTS.toString());
      System.out.println("[PROBE-B] masks persisted on server = " + masks.size());
      // KNOWN GAP (pinned): a transaction carrying ONLY a policy update is SILENTLY DROPPED.
      // BaseTransaction.commitSimpleTransaction() early-returns on `base == current` (no metadata
      // change), so the staged policy is never flushed and never POSTed — no error, no commit.
      // The first-class updatePolicy() API therefore does not yet support policy-only commits.
      assertThat(masks)
          .as("current behavior: policy-only via Transaction.updatePolicy() is dropped (no carrier)")
          .isEmpty();
    } finally {
      client.close();
      server.close();
    }
  }
}
