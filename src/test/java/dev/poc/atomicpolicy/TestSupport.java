/*
 * Atomic Policy Updates POC. See CLAUDE.md / rfc-policy-co-commit.md.
 */
package dev.poc.atomicpolicy;

import dev.poc.atomicpolicy.catalog.H2PolicyCatalog;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.types.Types;

/** Shared fixtures: a fresh H2-backed catalog and the {@code db.events @ S0} table. */
final class TestSupport {

  static final Namespace DB = Namespace.of("db");
  static final TableIdentifier EVENTS = TableIdentifier.of("db", "events");

  private static final AtomicLong DB_COUNTER = new AtomicLong();

  private TestSupport() {}

  /** A fresh catalog over a private in-memory H2 database (isolated per call). */
  static H2PolicyCatalog freshCatalog() {
    String url = "jdbc:h2:mem:poc_" + DB_COUNTER.incrementAndGet() + ";DB_CLOSE_DELAY=-1";
    H2PolicyCatalog catalog = new H2PolicyCatalog("poc", url);
    catalog.createNamespace(DB, Collections.emptyMap());
    return catalog;
  }

  /** Create {@code db.events} at S0 with columns event_id (1) and ts (2). */
  static Table createEventsAtS0(H2PolicyCatalog catalog) {
    Schema schema =
        new Schema(
            Types.NestedField.required(1, "event_id", Types.IntegerType.get()),
            Types.NestedField.required(2, "ts", Types.LongType.get()));
    return catalog.buildTable(EVENTS, schema).create();
  }

  /** The schema of {@code db.events} with a new {@code ssn} column at field-id 3. */
  static Schema eventsWithSsn(Table eventsAtS0) {
    List<Types.NestedField> columns = new ArrayList<>(eventsAtS0.schema().columns());
    columns.add(Types.NestedField.optional(3, "ssn", Types.StringType.get()));
    return new Schema(columns);
  }

  /** Metadata updates that add the {@code ssn} column and make the new schema current. */
  static List<MetadataUpdate> addSsnColumn(Schema withSsn) {
    List<MetadataUpdate> updates = new ArrayList<>();
    updates.add(new MetadataUpdate.AddSchema(withSsn));
    updates.add(new MetadataUpdate.SetCurrentSchema(-1));
    return updates;
  }

  /** The requirement asserting the commit is based on the table's current schema. */
  static List<UpdateRequirement> assertCurrentSchema(Table table) {
    List<UpdateRequirement> requirements = new ArrayList<>();
    requirements.add(new UpdateRequirement.AssertCurrentSchemaID(table.schema().schemaId()));
    return requirements;
  }
}
