/*
 * Atomic Policy Updates POC. See CLAUDE.md / rfc-policy-co-commit.md.
 */
package dev.poc.atomicpolicy.catalog;

/**
 * A column mask after binding-at-commit. The masked column and every column the mask transform reads
 * are authored UNBOUND (by name) and resolved to bound (by field-id) references against the committed
 * schema. The opaque mask function name (e.g. {@code mask_pii_regional}) is carried through
 * untouched — the catalog binds <em>references only</em>, it does not interpret the function. {@link
 * #boundJson()} is the persisted mask in Iceberg Expression form (references carry {@code id}; no
 * {@code data-type} frozen onto any literal).
 */
public final class BoundColumnMask {

  private final String maskedColumnName;
  private final int maskedFieldId;
  private final String boundJson;

  public BoundColumnMask(String maskedColumnName, int maskedFieldId, String boundJson) {
    this.maskedColumnName = maskedColumnName;
    this.maskedFieldId = maskedFieldId;
    this.boundJson = boundJson;
  }

  /** Name of the masked column, retained for observability (binding is by {@link #maskedFieldId()}). */
  public String maskedColumnName() {
    return maskedColumnName;
  }

  /** Field-id the masked column resolved to against the committed (resulting) schema. */
  public int maskedFieldId() {
    return maskedFieldId;
  }

  /** The persisted mask ({@code {column:{id}, transform:{…}}}) with all references bound by field-id. */
  public String boundJson() {
    return boundJson;
  }

  @Override
  public String toString() {
    return boundJson;
  }
}
