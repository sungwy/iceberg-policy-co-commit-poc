/*
 * Atomic Policy Updates POC. See CLAUDE.md / rfc-policy-co-commit.md.
 *
 * Step 5 (claim #5): a STOCK Iceberg `rest` SparkCatalog interoperates with the same server for
 * standard DDL. A real HTTP REST server (PocRestServer over the H2-backed policy catalog) is driven
 * over the wire by an unmodified `type=rest` SparkCatalog. Proves the server speaks the REST dialect
 * a vanilla client expects — the policy co-commit machinery rides the same server without breaking
 * ordinary clients.
 */
package dev.poc.atomicpolicy;

import static org.assertj.core.api.Assertions.assertThat;

import dev.poc.atomicpolicy.catalog.H2PolicyCatalog;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.PocRestServer;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

class RestCatalogInteropTest {

  private static H2PolicyCatalog serverCatalog;
  private static PocRestServer server;
  private static SparkSession spark;

  @BeforeAll
  static void startAll() {
    serverCatalog =
        new H2PolicyCatalog("rest_poc", "jdbc:h2:mem:poc_step5;DB_CLOSE_DELAY=-1");
    serverCatalog.createNamespace(
        org.apache.iceberg.catalog.Namespace.of("db"), java.util.Collections.emptyMap());
    server = PocRestServer.start(serverCatalog);

    spark =
        SparkSession.builder()
            .master("local[1]")
            .appName("atomic-policy-poc-rest")
            .config("spark.sql.catalog.r", "org.apache.iceberg.spark.SparkCatalog")
            .config("spark.sql.catalog.r.type", "rest")
            .config("spark.sql.catalog.r.uri", server.uri())
            .config("spark.sql.catalog.r.io-impl", "org.apache.iceberg.inmemory.InMemoryFileIO")
            .config("spark.sql.catalog.r.cache-enabled", "false")
            .config("spark.ui.enabled", "false")
            .getOrCreate();
  }

  @AfterAll
  static void stopAll() {
    if (spark != null) {
      spark.stop();
    }
    if (server != null) {
      server.close();
    }
  }

  @Test
  void stockRestSparkCatalog_doesStandardDdl_overTheWire() {
    spark.sql("CREATE TABLE r.db.events (event_id int, ts bigint) USING iceberg");
    spark.sql("ALTER TABLE r.db.events ADD COLUMN region string");

    // The server-side catalog (same instance the REST server wraps) reflects the over-the-wire DDL.
    Table table = serverCatalog.loadTable(TableIdentifier.of("db", "events"));
    assertThat(table.schema().findField("event_id")).isNotNull();
    assertThat(table.schema().findField("ts")).isNotNull();
    assertThat(table.schema().findField("region"))
        .as("ALTER ADD COLUMN from a stock rest SparkCatalog landed server-side")
        .isNotNull();

    // And the client sees the evolved schema too.
    assertThat(java.util.Arrays.asList(spark.table("r.db.events").schema().fieldNames()))
        .contains("event_id", "ts", "region");
  }
}
