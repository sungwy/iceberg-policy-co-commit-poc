/*
 * Atomic Policy Updates POC. See CLAUDE.md / rfc-policy-co-commit.md.
 *
 * The vendor side-loaded grammar, end to end through the REAL Spark parser:
 *   ALTER TABLE persons ADD COLUMN ssn STRING MASK mask_pii_regional USING COLUMNS (region)
 *
 * Proves: (1) a side-loaded grammar attaches via spark.sql.extensions/injectParser with NO change to
 * Iceberg's grammar; (2) it compiles to ONE UpdateTableRequest (metadata + sibling policy) that
 * co-commits atomically with in-flight field-id binding; (3) parse-based matching DELEGATES cleanly
 * for non-MASK statements (no conflict with Iceberg/Spark); (4) SQL-driven atomic rollback.
 */
package dev.poc.atomicpolicy.spark

import java.util.Collections
import java.util.concurrent.atomic.AtomicLong

import dev.poc.atomicpolicy.catalog.{CommitFault, H2PolicyCatalog}
import dev.poc.atomicpolicy.grammar.MaskAuthoringProvider
import org.apache.iceberg.Schema
import org.apache.iceberg.catalog.{Namespace, TableIdentifier => IcebergTableIdentifier}
import org.apache.iceberg.rest.CatalogHandlers
import org.apache.iceberg.rest.requests.{UpdateTableRequest, UpdateTableRequestParser}
import org.apache.iceberg.types.Types
import org.apache.spark.sql.SparkSession
import org.junit.jupiter.api.Assertions._
import org.junit.jupiter.api.TestInstance.Lifecycle
import org.junit.jupiter.api.function.Executable
import org.junit.jupiter.api.{AfterAll, BeforeAll, BeforeEach, Test, TestInstance}

@TestInstance(Lifecycle.PER_CLASS)
class MaskSqlCommitTest {

  private val MASK_SQL =
    "ALTER TABLE db.persons ADD COLUMN ssn STRING MASK mask_pii_regional USING COLUMNS (region)"

  private val counter = new AtomicLong()
  private val PERSONS = IcebergTableIdentifier.of("db", "persons")

  private var spark: SparkSession = _
  private var catalog: H2PolicyCatalog = _

  @BeforeAll
  def startSpark(): Unit = {
    spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("atomic-policy-poc-mask")
      // Iceberg FIRST, vendor MASK grammar LAST -> the MASK parser is OUTERMOST and gets first crack,
      // delegating non-MASK statements down to Iceberg's parser (then base Spark).
      .config(
        "spark.sql.extensions",
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions," +
          "dev.poc.atomicpolicy.spark.MaskGrammarExtensions")
      .config("spark.ui.enabled", "false")
      .getOrCreate()
  }

  @AfterAll
  def stopSpark(): Unit = if (spark != null) spark.stop()

  @BeforeEach
  def setUp(): Unit = {
    val url = "jdbc:h2:mem:masktest_" + counter.incrementAndGet() + ";DB_CLOSE_DELAY=-1"
    catalog = new H2PolicyCatalog("poc", url)
    catalog.createNamespace(Namespace.of("db"), Collections.emptyMap[String, String]())
    // persons @ S0: id (1), region (2) — region is the existing mask input.
    val schema = new Schema(
      Types.NestedField.required(1, "id", Types.IntegerType.get()),
      Types.NestedField.optional(2, "region", Types.StringType.get()))
    catalog.buildTable(PERSONS, schema).create()
  }

  /** Parse the MASK SQL with the REAL Spark parser and assemble the single commit it compiles to. */
  private def parseAndAssemble(): UpdateTableRequest = {
    val plan = spark.sessionState.sqlParser.parsePlan(MASK_SQL)
    assertTrue(
      plan.isInstanceOf[AddColumnWithMask],
      "the MASK statement parses into ONE AddColumnWithMask node (the side-loaded grammar claimed it)")
    val node = plan.asInstanceOf[AddColumnWithMask]
    assertEquals("ssn", node.parsed.columnName)
    assertEquals("mask_pii_regional", node.parsed.maskFunction)

    val base = catalog.loadTable(PERSONS).schema()
    val req = MaskAuthoringProvider.toCommit(PERSONS, base, node.parsed)
    assertEquals(2, req.updates().size(), "add-schema + set-current-schema")
    assertFalse(req.policyUpdates().isEmpty, "the one commit carries the sibling policy")
    // Round-trip through the wire parser (the mask rides the sibling policy-updates field).
    UpdateTableRequestParser.fromJson(UpdateTableRequestParser.toJson(req, true))
  }

  @Test
  def maskStatement_compilesToOneCommit_bindsInFlightAndExistingFieldIds(): Unit = {
    CatalogHandlers.updateTable(catalog, PERSONS, parseAndAssemble())

    val reloaded = catalog.loadTable(PERSONS)
    val ssnId = reloaded.schema().findField("ssn").fieldId()
    val regionId = reloaded.schema().findField("region").fieldId()

    val masks = catalog.store().columnMasks(PERSONS.toString)
    assertEquals(1, masks.size())
    assertEquals(ssnId, masks.get(0).maskedFieldId(), "ssn binds to the field-id THIS statement added")
    // region (mask input) bound to its existing field-id; opaque function preserved.
    assertTrue(masks.get(0).boundJson().contains("\"id\":" + regionId))
    assertTrue(masks.get(0).boundJson().contains("mask_pii_regional"))
  }

  @Test
  def nonMaskStatement_delegatesCleanly_noConflictWithIcebergOrSpark(): Unit = {
    // Parse-based matching: the vendor parser does NOT claim a plain query; it delegates.
    val plan = spark.sessionState.sqlParser.parsePlan("SELECT 1")
    assertFalse(
      plan.isInstanceOf[AddColumnWithMask],
      "a non-MASK statement is delegated to Iceberg/Spark, not stolen by the vendor grammar")
  }

  @Test
  def maskStatement_atomicRollback_neitherColumnNorMaskPersists(): Unit = {
    catalog.setFault(CommitFault.policySide())

    assertThrows(
      classOf[RuntimeException],
      new Executable {
        override def execute(): Unit =
          CatalogHandlers.updateTable(catalog, PERSONS, parseAndAssemble())
      })

    val reloaded = catalog.loadTable(PERSONS)
    assertNull(reloaded.schema().findField("ssn"), "SQL-driven rollback: ssn column not added")
    assertTrue(catalog.store().columnMasks(PERSONS.toString).isEmpty, "rollback: mask not persisted")
  }
}
