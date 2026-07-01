/*
 * Atomic Policy Updates POC. See CLAUDE.md / rfc-policy-co-commit.md.
 */
package dev.poc.atomicpolicy.catalog;

/**
 * A row-filter predicate after binding-at-commit: every unbound (by-name) reference in the authored
 * Iceberg Expression has been resolved to a bound (by field-id) reference against the committed
 * schema. {@link #boundJson()} is the persisted predicate in Iceberg Expression form — references
 * carry {@code id}, and NO {@code data-type} was frozen onto any literal (type alignment is a runtime
 * concern, per "Extending Iceberg Expressions").
 */
public final class BoundRowFilter {

  private final String boundJson;

  public BoundRowFilter(String boundJson) {
    this.boundJson = boundJson;
  }

  public String boundJson() {
    return boundJson;
  }

  @Override
  public String toString() {
    return boundJson;
  }
}
