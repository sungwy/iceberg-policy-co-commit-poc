/*
 * Atomic Policy Updates POC. See CLAUDE.md / rfc-policy-co-commit.md.
 */
package dev.poc.atomicpolicy.catalog;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.iceberg.Schema;
import org.apache.iceberg.rest.policy.PolicyUpdate;

/**
 * Binds one {@code apply-row-filter} {@link PolicyUpdate} (new shape): the body carries a {@code
 * filter} predicate in standardized Iceberg Expression form, references authored UNBOUND (by name).
 * Delegates to {@link ExpressionBinder} to rewrite every unbound reference to a bound (by field-id)
 * reference against the resulting schema. References-only: no literal {@code data-type} is frozen. A
 * referenced column absent from the schema fails the whole commit.
 */
public final class RowFilters {

  public static final String ADDRESS = "apply-row-filter";

  private RowFilters() {}

  /** Bind the filter predicate in one apply-row-filter PolicyUpdate against the resulting schema. */
  public static BoundRowFilter bind(PolicyUpdate policy, Schema schema) {
    JsonNode filter = policy.node().get("filter");
    if (filter == null || !filter.isObject()) {
      throw new IllegalArgumentException("apply-row-filter requires a 'filter' object");
    }
    return new BoundRowFilter(ExpressionBinder.bind(filter, schema).toString());
  }
}
