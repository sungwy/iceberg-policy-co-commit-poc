/*
 * Atomic Policy Updates POC. See CLAUDE.md / rfc-policy-co-commit.md.
 */
package dev.poc.atomicpolicy.grammar;

import dev.poc.atomicpolicy.client.PolicyCommits;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import org.apache.iceberg.MetadataUpdate;
import org.apache.iceberg.Schema;
import org.apache.iceberg.UpdateRequirement;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.rest.policy.PolicyUpdate;
import org.apache.iceberg.rest.requests.UpdateTableRequest;
import org.apache.iceberg.types.Types;

/**
 * The VENDOR side-loaded grammar (surface syntax → agreed write form). This is the unit a client
 * brings into its environment by choice; it is engine-agnostic — the Spark adapter ({@code
 * MaskSqlParser}) calls it, and so could a plain Java/REST client (no Spark, no {@code
 * injectParser}).
 *
 * <p>Parses ONE fused statement:
 *
 * <pre>ALTER TABLE &lt;table&gt; ADD COLUMN &lt;col&gt; &lt;type&gt; MASK &lt;fn&gt; USING COLUMNS (&lt;c1&gt;, &lt;c2&gt;, ...)</pre>
 *
 * and assembles it into a SINGLE {@link UpdateTableRequest}: the standard {@code add-schema} +
 * {@code set-current-schema} metadata updates AND the sibling {@code apply-column-masks} {@link
 * PolicyUpdate} — so one user statement produces one co-commit.
 *
 * <p>Matching is PARSE-BASED, not substring-based: {@link #tryParse(String)} returns empty when the
 * text is not this grammar's statement, so a parser chain delegates cleanly with no risk of stealing
 * a statement that merely contains the word {@code MASK}. The column/mask references are authored
 * UNBOUND (by name); the catalog binds them to field-ids at commit.
 */
public final class MaskAuthoringProvider {

  /** The agreed write-form address this grammar emits (understood by the catalog out of band). */
  public static final String ADDRESS = "apply-column-masks";

  // ALTER TABLE <table> ADD COLUMN <col> <type> MASK <fn> USING COLUMNS (<cols>)
  private static final Pattern STATEMENT =
      Pattern.compile(
          "^\\s*ALTER\\s+TABLE\\s+(?<table>[\\w.]+)\\s+"
              + "ADD\\s+COLUMN\\s+(?<col>\\w+)\\s+(?<type>\\w+)\\s+"
              + "MASK\\s+(?<fn>\\w+)\\s+"
              + "USING\\s+COLUMNS\\s*\\(\\s*(?<cols>\\w+(?:\\s*,\\s*\\w+)*)\\s*\\)\\s*;?\\s*$",
          Pattern.CASE_INSENSITIVE);

  /** A parsed mask statement, independent of any engine. */
  public static final class ParsedMask {
    public final List<String> tableParts;
    public final String columnName;
    public final String columnType;
    public final String maskFunction;
    public final List<String> usingColumns;

    ParsedMask(
        List<String> tableParts,
        String columnName,
        String columnType,
        String maskFunction,
        List<String> usingColumns) {
      this.tableParts = tableParts;
      this.columnName = columnName;
      this.columnType = columnType;
      this.maskFunction = maskFunction;
      this.usingColumns = usingColumns;
    }
  }

  private MaskAuthoringProvider() {}

  /** Parse-based match: present iff the text IS this grammar's statement; empty → delegate. */
  public static Optional<ParsedMask> tryParse(String sql) {
    Matcher m = STATEMENT.matcher(sql);
    if (!m.matches()) {
      return Optional.empty();
    }
    List<String> tableParts = new ArrayList<>();
    for (String part : m.group("table").split("\\.")) {
      tableParts.add(part);
    }
    List<String> using = new ArrayList<>();
    for (String c : m.group("cols").split(",")) {
      using.add(c.trim());
    }
    return Optional.of(
        new ParsedMask(
            tableParts, m.group("col"), m.group("type"), m.group("fn"), using));
  }

  /**
   * Assemble the parsed statement into ONE commit request against {@code baseSchema}. The new column
   * is appended at the next field-id; the mask transform is {@code fn(usingColumns...)} authored with
   * UNBOUND references (the catalog binds them at commit, against the resulting schema).
   */
  public static UpdateTableRequest toCommit(
      TableIdentifier identifier, Schema baseSchema, ParsedMask parsed) {
    List<Types.NestedField> columns = new ArrayList<>(baseSchema.columns());
    int newFieldId = baseSchema.highestFieldId() + 1;
    columns.add(
        Types.NestedField.optional(newFieldId, parsed.columnName, icebergType(parsed.columnType)));
    Schema resulting = new Schema(columns);

    List<MetadataUpdate> updates = new ArrayList<>();
    updates.add(new MetadataUpdate.AddSchema(resulting));
    updates.add(new MetadataUpdate.SetCurrentSchema(-1));

    List<PolicyUpdate> policyUpdates =
        PolicyCommits.boundToNewSchema()
            .columnMask(parsed.columnName, transformJson(parsed.maskFunction, parsed.usingColumns))
            .build();

    List<UpdateRequirement> requirements = new ArrayList<>();
    requirements.add(new UpdateRequirement.AssertCurrentSchemaID(baseSchema.schemaId()));

    return UpdateTableRequest.create(identifier, requirements, updates, policyUpdates);
  }

  // Iceberg Expression `apply` (opaque function call) over the USING columns, unbound by name.
  private static String transformJson(String fn, List<String> usingColumns) {
    StringBuilder args = new StringBuilder();
    for (int i = 0; i < usingColumns.size(); i++) {
      if (i > 0) {
        args.append(',');
      }
      args.append("{\"type\":\"reference\",\"name\":\"").append(usingColumns.get(i)).append("\"}");
    }
    return "{\"type\":\"apply\",\"func-name\":\""
        + fn
        + "\",\"arguments\":["
        + args
        + "]}";
  }

  private static org.apache.iceberg.types.Type icebergType(String sqlType) {
    switch (sqlType.toUpperCase(Locale.ROOT)) {
      case "STRING":
        return Types.StringType.get();
      case "INT":
      case "INTEGER":
        return Types.IntegerType.get();
      case "LONG":
      case "BIGINT":
        return Types.LongType.get();
      case "BOOLEAN":
        return Types.BooleanType.get();
      default:
        throw new IllegalArgumentException("Unsupported column type in MASK grammar: " + sqlType);
    }
  }
}
