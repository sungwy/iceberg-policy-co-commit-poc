/*
 * Atomic Policy Updates POC. See CLAUDE.md / rfc-policy-co-commit.md.
 */
package dev.poc.atomicpolicy.catalog;

import com.fasterxml.jackson.databind.JsonNode;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import org.apache.iceberg.Schema;
import org.apache.iceberg.rest.policy.PolicyUpdate;
import org.apache.iceberg.types.Types;

/**
 * Server-side binder for the {@code policy-updates} list. For each {@link PolicyUpdate}, enforce the
 * envelope invariants and bind references-at-commit, or reject the whole commit (never silently
 * skip):
 *
 * <ol>
 *   <li>reject if the {@code address} is unsupported;
 *   <li>reject if {@code references} is empty (every co-committed change binds at least one column);
 *   <li>reject if {@code references} does not equal, as a set, the columns the body references;
 *   <li>reject if any name in {@code references} does not resolve against the RESULTING schema;
 *   <li>dispatch to the address-specific body binder ({@link RowFilters} / {@link ColumnMasks}).
 * </ol>
 *
 * Binding never partially applies: any failure throws, and the caller rolls back the whole commit.
 */
public final class PolicyBinder {

  private PolicyBinder() {}

  /** Bound output of a {@code policy-updates} list. */
  public static final class BoundPolicies {
    private final List<BoundRowFilter> filters;
    private final List<BoundColumnMask> masks;

    BoundPolicies(List<BoundRowFilter> filters, List<BoundColumnMask> masks) {
      this.filters = filters;
      this.masks = masks;
    }

    public List<BoundRowFilter> filters() {
      return filters;
    }

    public List<BoundColumnMask> masks() {
      return masks;
    }
  }

  /** Bind every PolicyUpdate against the resulting schema, or reject the whole commit. */
  public static BoundPolicies bind(List<PolicyUpdate> policyUpdates, Schema resultingSchema) {
    List<BoundRowFilter> filters = new ArrayList<>();
    List<BoundColumnMask> masks = new ArrayList<>();

    for (PolicyUpdate update : policyUpdates) {
      String address = update.address();

      // (1) reject unsupported address before anything else (never skip).
      if (!RowFilters.ADDRESS.equals(address) && !ColumnMasks.ADDRESS.equals(address)) {
        throw new IllegalArgumentException(
            "Unsupported policy address: '"
                + address
                + "'. The catalog must REJECT (never silently skip) a PolicyUpdate whose address it "
                + "does not support.");
      }

      // (2) the references manifest must be non-empty.
      List<String> references = update.references();
      if (references.isEmpty()) {
        throw new IllegalArgumentException(
            "Cannot bind policy ('"
                + address
                + "'): the references manifest is empty. Every co-committed policy change must bind "
                + "at least one column.");
      }

      // (3) the references manifest must equal, as a set, the columns the body references.
      Set<String> manifest = new LinkedHashSet<>(references);
      Set<String> bodyRefs = collectBodyReferenceNames(update.node());
      if (!manifest.equals(bodyRefs)) {
        throw new IllegalArgumentException(
            "Cannot bind policy ('"
                + address
                + "'): the references manifest "
                + manifest
                + " does not equal the columns the body references "
                + bodyRefs
                + " (as a set). The manifest is the audit/binding surface and must match the body.");
      }

      // (4) every referenced name must resolve against the resulting schema.
      for (String name : references) {
        Types.NestedField field = resultingSchema.findField(name);
        if (field == null) {
          throw new IllegalArgumentException(
              "Cannot bind policy ('"
                  + address
                  + "'): referenced column '"
                  + name
                  + "' does not resolve against the resulting schema (schema-id "
                  + resultingSchema.schemaId()
                  + "). Rejecting the whole commit (never silently skip).");
        }
      }

      // (5) dispatch to the address-specific body binder.
      if (RowFilters.ADDRESS.equals(address)) {
        filters.add(RowFilters.bind(update, resultingSchema));
      } else {
        masks.addAll(ColumnMasks.bind(update, resultingSchema));
      }
    }

    return new BoundPolicies(filters, masks);
  }

  // Collect every unbound {type:reference, name} column name in the PolicyUpdate body. The
  // `references` manifest itself is an array of plain strings (not reference objects), so it is
  // naturally skipped — leaving exactly the body's references, to compare against the manifest.
  private static Set<String> collectBodyReferenceNames(JsonNode node) {
    Set<String> out = new LinkedHashSet<>();
    collectInto(node, out);
    return out;
  }

  private static void collectInto(JsonNode node, Set<String> out) {
    if (node.isObject()) {
      JsonNode type = node.get("type");
      if (type != null && "reference".equals(type.asText()) && node.hasNonNull("name")) {
        out.add(node.get("name").asText());
      }
      node.fields().forEachRemaining(e -> collectInto(e.getValue(), out));
    } else if (node.isArray()) {
      node.forEach(child -> collectInto(child, out));
    }
  }
}
