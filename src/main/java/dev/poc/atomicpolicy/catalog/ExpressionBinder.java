/*
 * Atomic Policy Updates POC. See CLAUDE.md / rfc-policy-co-commit.md.
 */
package dev.poc.atomicpolicy.catalog;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.util.Iterator;
import java.util.Map;
import org.apache.iceberg.Schema;
import org.apache.iceberg.types.Types;

/**
 * The binding-at-commit primitive shared by every address whose body carries a standardized Iceberg
 * Expression tree (row filters, column masks, …). Recursively rewrites every unbound reference {@code
 * {"type":"reference","name":N}} to a bound reference {@code {"type":"reference","id":fieldId}}
 * against the resulting schema. References-only: scalar/literal nodes are left exactly as authored, so
 * NO {@code data-type} is frozen onto a literal (type alignment is a runtime concern, per "Extending
 * Iceberg Expressions"). A referenced column absent from the schema fails the whole commit.
 */
final class ExpressionBinder {

  private static final JsonNodeFactory NODES = JsonNodeFactory.instance;

  private ExpressionBinder() {}

  /** Rewrite all unbound (by-name) references in an expression tree to bound (by field-id) ones. */
  static JsonNode bind(JsonNode node, Schema schema) {
    if (node.isObject()) {
      if (isUnboundReference(node)) {
        return boundReference(node.get("name").asText(), schema);
      }
      ObjectNode copy = NODES.objectNode();
      Iterator<Map.Entry<String, JsonNode>> fields = node.fields();
      while (fields.hasNext()) {
        Map.Entry<String, JsonNode> entry = fields.next();
        copy.set(entry.getKey(), bind(entry.getValue(), schema));
      }
      return copy;
    }
    if (node.isArray()) {
      ArrayNode copy = NODES.arrayNode();
      node.forEach(element -> copy.add(bind(element, schema)));
      return copy;
    }
    return node; // scalar / literal value — left exactly as authored (no type frozen)
  }

  /** Resolve a single unbound reference name to a bound reference, or fail the commit. */
  static ObjectNode boundReference(String name, Schema schema) {
    Types.NestedField field = schema.findField(name);
    if (field == null) {
      throw new IllegalArgumentException(
          "Cannot bind expression: column '"
              + name
              + "' not found in resulting schema (schema-id "
              + schema.schemaId()
              + ")");
    }
    ObjectNode boundRef = NODES.objectNode();
    boundRef.put("type", "reference");
    boundRef.put("id", field.fieldId());
    return boundRef;
  }

  static boolean isUnboundReference(JsonNode node) {
    JsonNode type = node.get("type");
    return type != null
        && "reference".equals(type.asText())
        && node.hasNonNull("name")
        && !node.has("id");
  }
}
