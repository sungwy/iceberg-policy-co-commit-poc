/*
 * Atomic Policy Updates POC. See CLAUDE.md / rfc-policy-co-commit.md.
 */
package dev.poc.atomicpolicy.client;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.apache.iceberg.rest.policy.PolicyUpdate;

/**
 * Thin client-side builder for the {@code policy-updates} list (new RFC shape). Each authored change
 * becomes one {@link PolicyUpdate} = {@code {address, references, ...body}}, where {@code references}
 * is the manifest of column names the change depends on (authored UNBOUND, by name); the catalog
 * binds them to field-ids at commit. There is no bind-schema-id: binding is always against the
 * resulting schema (implicit rule).
 */
public final class PolicyCommits {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  private final List<JsonNode> rowFilters = new ArrayList<>();
  private final ArrayNode columnMasks = MAPPER.createArrayNode();

  private PolicyCommits() {}

  /** Begin authoring policy changes (bound against the schema this commit produces). */
  public static PolicyCommits boundToNewSchema() {
    return new PolicyCommits();
  }

  /**
   * Author a row-filter predicate in standardized Iceberg Expression form, with UNBOUND (by-name)
   * references. The references manifest is derived from the {@code reference} nodes in the predicate.
   *
   * @param expressionJson e.g. {@code {"type":"lt-eq","left":{"type":"reference","name":"clearance"},
   *     "right":{"type":"apply","func-name":"user_clearance","arguments":[]}}}
   */
  public PolicyCommits rowFilter(String expressionJson) {
    try {
      rowFilters.add(MAPPER.readTree(expressionJson));
    } catch (Exception e) {
      throw new IllegalArgumentException("Invalid row-filter expression JSON", e);
    }
    return this;
  }

  /**
   * Author a column mask: the masked column (by name, unbound) and a transform expression in
   * standardized Iceberg Expression form (typically an opaque {@code apply} function call reading one
   * or more input columns, also by-name/unbound). The catalog binds all references to field-ids at
   * commit; the function name stays opaque.
   *
   * @param maskedColumn the column whose values the mask rewrites (e.g. {@code ssn})
   * @param transformJson e.g. {@code {"type":"apply","func-name":"mask_pii_regional",
   *     "arguments":[{"type":"reference","name":"region"}]}}
   */
  public PolicyCommits columnMask(String maskedColumn, String transformJson) {
    try {
      ObjectNode column = MAPPER.createObjectNode();
      column.put("type", "reference");
      column.put("name", maskedColumn);

      ObjectNode mask = MAPPER.createObjectNode();
      mask.set("column", column);
      mask.set("transform", MAPPER.readTree(transformJson));
      columnMasks.add(mask);
    } catch (Exception e) {
      throw new IllegalArgumentException("Invalid column-mask transform JSON", e);
    }
    return this;
  }

  /**
   * Build the {@code policy-updates} list: one {@code apply-row-filter} PolicyUpdate per authored
   * filter, plus one {@code apply-column-masks} PolicyUpdate when masks were added. Each carries its
   * own {@code references} manifest (derived from the body's by-name references).
   */
  public List<PolicyUpdate> build() {
    List<PolicyUpdate> updates = new ArrayList<>();

    for (JsonNode filter : rowFilters) {
      Set<String> refs = new LinkedHashSet<>();
      collectReferenceNames(filter, refs);
      ObjectNode node = MAPPER.createObjectNode();
      node.put("address", "apply-row-filter");
      node.set("references", toArray(refs));
      node.set("filter", filter);
      updates.add(new PolicyUpdate(node));
    }

    if (!columnMasks.isEmpty()) {
      Set<String> refs = new LinkedHashSet<>();
      collectReferenceNames(columnMasks, refs); // masked column ref(s) + transform input refs
      ObjectNode node = MAPPER.createObjectNode();
      node.put("address", "apply-column-masks");
      node.set("references", toArray(refs));
      node.set("masks", columnMasks);
      updates.add(new PolicyUpdate(node));
    }

    return updates;
  }

  /** Convenience for tests that author a single PolicyUpdate. */
  public PolicyUpdate buildOne() {
    List<PolicyUpdate> updates = build();
    if (updates.size() != 1) {
      throw new IllegalStateException("Expected exactly one PolicyUpdate, got " + updates.size());
    }
    return updates.get(0);
  }

  private ArrayNode toArray(Set<String> names) {
    ArrayNode array = MAPPER.createArrayNode();
    names.forEach(array::add);
    return array;
  }

  // Collect unbound {type:reference, name} column names from an Iceberg Expression tree.
  private static void collectReferenceNames(JsonNode node, Set<String> out) {
    if (node.isObject()) {
      JsonNode type = node.get("type");
      if (type != null && "reference".equals(type.asText()) && node.hasNonNull("name")) {
        out.add(node.get("name").asText());
      }
      node.fields().forEachRemaining(e -> collectReferenceNames(e.getValue(), out));
    } else if (node.isArray()) {
      node.forEach(child -> collectReferenceNames(child, out));
    }
  }
}
