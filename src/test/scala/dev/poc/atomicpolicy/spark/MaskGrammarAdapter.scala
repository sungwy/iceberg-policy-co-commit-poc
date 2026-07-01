/*
 * Atomic Policy Updates POC. See CLAUDE.md / rfc-policy-co-commit.md.
 *
 * The VENDOR side-loaded grammar add-on for Spark. NONE of this lives in Iceberg core or in the
 * Iceberg Spark extension — it is a separate package a client chooses to load. It attaches to the
 * Spark parser purely through Spark's own `injectParser` hook (registered via
 * `spark.sql.extensions`), so Iceberg's grammar (`IcebergSqlExtensions.g4`) is never touched.
 *
 * Matching is PARSE-BASED, not substring-based: the wrapped parser asks the engine-agnostic
 * `MaskAuthoringProvider` whether the text IS the MASK statement; if not, it delegates verbatim. The
 * only way to conflict with another grammar is for both to fully parse the same text — which a
 * distinctive `ADD COLUMN ... MASK ... USING COLUMNS (...)` clause does not, against Iceberg/Spark.
 */
package dev.poc.atomicpolicy.spark

import dev.poc.atomicpolicy.grammar.MaskAuthoringProvider
import org.apache.spark.sql.{SparkSession, SparkSessionExtensions}
import org.apache.spark.sql.catalyst.{FunctionIdentifier, TableIdentifier}
import org.apache.spark.sql.catalyst.expressions.{Attribute, Expression}
import org.apache.spark.sql.catalyst.parser.ParserInterface
import org.apache.spark.sql.catalyst.plans.logical.{LeafNode, LogicalPlan}
import org.apache.spark.sql.types.{DataType, StructType}

/**
 * Logical node a parsed MASK statement compiles to. Carries the parsed statement so the commit
 * assembler (`MaskAuthoringProvider.toCommit`) can turn it into ONE `UpdateTableRequest` once the
 * base schema is known. A leaf node (no children, empty output) — it is never executed by Spark in
 * this POC; the test extracts it and drives the single commit through `CatalogHandlers`.
 */
case class AddColumnWithMask(parsed: MaskAuthoringProvider.ParsedMask) extends LeafNode {
  override def output: Seq[Attribute] = Nil
}

/**
 * Parser wrapper installed via `injectParser`. `parsePlan` claims the statement only when the
 * vendor grammar fully parses it; everything else delegates to the wrapped Spark/Iceberg parser.
 */
class MaskSqlParser(delegate: ParserInterface) extends ParserInterface {

  override def parsePlan(sqlText: String): LogicalPlan = {
    val parsed = MaskAuthoringProvider.tryParse(sqlText)
    if (parsed.isPresent) AddColumnWithMask(parsed.get) else delegate.parsePlan(sqlText)
  }

  // Everything below is not this grammar's concern — delegate verbatim.
  override def parseExpression(sqlText: String): Expression = delegate.parseExpression(sqlText)
  override def parseTableIdentifier(sqlText: String): TableIdentifier =
    delegate.parseTableIdentifier(sqlText)
  override def parseFunctionIdentifier(sqlText: String): FunctionIdentifier =
    delegate.parseFunctionIdentifier(sqlText)
  override def parseMultipartIdentifier(sqlText: String): Seq[String] =
    delegate.parseMultipartIdentifier(sqlText)
  override def parseTableSchema(sqlText: String): StructType = delegate.parseTableSchema(sqlText)
  override def parseDataType(sqlText: String): DataType = delegate.parseDataType(sqlText)
  override def parseQuery(sqlText: String): LogicalPlan = delegate.parseQuery(sqlText)
}

/**
 * The vendor entry point named in `spark.sql.extensions`. Spark applies it at session start; it
 * installs the parse-based MASK parser into the parser chain. This is the ENTIRE attachment surface
 * — a runtime add-on requiring no change to Iceberg.
 */
class MaskGrammarExtensions extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit =
    extensions.injectParser((_: SparkSession, delegate: ParserInterface) => new MaskSqlParser(delegate))
}
