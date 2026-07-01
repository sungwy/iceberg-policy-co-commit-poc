/*
 * Atomic Policy Updates POC. See CLAUDE.md / rfc-policy-co-commit.md.
 */
package dev.poc.atomicpolicy.catalog;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.ArrayList;
import java.util.List;
import org.apache.iceberg.Schema;
import org.apache.iceberg.rest.policy.PolicyUpdate;

/**
 * Binds one {@code apply-column-masks} {@link PolicyUpdate}. The body carries a {@code masks} array;
 * each entry is {@code {"column": <unbound-reference>, "transform": <Iceberg Expression>}}, where the
 * transform is typically an opaque {@code apply} (function call) reading one or more input columns —
 * e.g. {@code mask_pii_regional(region)} masking {@code ssn}.
 *
 * <p>Binding-at-commit (references only): the masked {@code column} reference and every {@code
 * reference} inside the {@code transform} are rewritten from by-name to by-field-id against the
 * RESULTING schema (reusing {@link ExpressionBinder}). The mask function name stays opaque — the
 * catalog never interprets it; it only resolves column references — so this is the binding-at-commit
 * PRODUCER of the same field-id-bound mask expressions FGAC consumes on read. A referenced column
 * absent from the resulting schema fails the whole commit.
 */
public final class ColumnMasks {

  public static final String ADDRESS = "apply-column-masks";

  private ColumnMasks() {}

  /** Bind every mask entry in one apply-column-masks PolicyUpdate against the resulting schema. */
  public static List<BoundColumnMask> bind(PolicyUpdate policy, Schema schema) {
    JsonNode masks = policy.node().get("masks");
    if (masks == null || !masks.isArray()) {
      throw new IllegalArgumentException("apply-column-masks requires a 'masks' array");
    }

    List<BoundColumnMask> bound = new ArrayList<>();
    for (JsonNode mask : masks) {
      JsonNode column = mask.get("column");
      JsonNode transform = mask.get("transform");
      if (column == null || !ExpressionBinder.isUnboundReference(column)) {
        throw new IllegalArgumentException(
            "apply-column-masks: each mask requires an unbound 'column' reference (by name)");
      }
      if (transform == null || !transform.isObject()) {
        throw new IllegalArgumentException(
            "apply-column-masks: each mask requires a 'transform' expression object");
      }

      String maskedName = column.get("name").asText();
      ObjectNode boundColumn = ExpressionBinder.boundReference(maskedName, schema);
      JsonNode boundTransform = ExpressionBinder.bind(transform, schema);

      ObjectNode boundMask = ((ObjectNode) mask).objectNode();
      boundMask.set("column", boundColumn);
      boundMask.set("transform", boundTransform);

      bound.add(
          new BoundColumnMask(maskedName, boundColumn.get("id").asInt(), boundMask.toString()));
    }
    return bound;
  }
}
