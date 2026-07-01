/*
 * Atomic Policy Updates POC. See CLAUDE.md / rfc-policy-co-commit.md.
 */
package dev.poc.atomicpolicy.catalog;

/**
 * Test-only fault injector for the atomicity proof. A fault is fired <em>after</em> its target rows
 * have been written to the open JDBC transaction but <em>before</em> {@code commit()}, so a genuine
 * {@code rollback()} must undo real, already-written rows — not an application-level no-op.
 *
 * <p>Commit order inside the single transaction is: write policy rows → {@link #maybeFailPolicy()} →
 * CAS the metadata pointer → {@link #maybeFailMetadata()} → {@code commit()}.
 *
 * <ul>
 *   <li>{@link #policySide()} models a failure on the policy apply (RFC atomicity test, direction 1):
 *       policy rows exist in the txn, pointer not yet advanced → rollback leaves neither.
 *   <li>{@link #metadataSide()} models a failure on the metadata side (direction 2): policy rows AND
 *       the advanced pointer both exist in the txn → rollback leaves neither.
 * </ul>
 */
public final class CommitFault {

  public enum Where {
    NONE,
    POLICY_SIDE,
    METADATA_SIDE
  }

  private final Where where;

  private CommitFault(Where where) {
    this.where = where;
  }

  public static CommitFault none() {
    return new CommitFault(Where.NONE);
  }

  /** Fail on the policy apply, after policy rows are written and before the pointer advances. */
  public static CommitFault policySide() {
    return new CommitFault(Where.POLICY_SIDE);
  }

  /** Fail on the metadata side, after the pointer is advanced and before the txn commits. */
  public static CommitFault metadataSide() {
    return new CommitFault(Where.METADATA_SIDE);
  }

  void maybeFailPolicy() {
    if (where == Where.POLICY_SIDE) {
      throw new InjectedCommitFailure(
          "Injected policy-side failure: policy rows written, metadata pointer not yet advanced");
    }
  }

  void maybeFailMetadata() {
    if (where == Where.METADATA_SIDE) {
      throw new InjectedCommitFailure(
          "Injected metadata-side failure: pointer advanced and policy rows written, before commit");
    }
  }

  /** Thrown by an injected fault so tests can assert on the typed failure. */
  public static final class InjectedCommitFailure extends RuntimeException {
    public InjectedCommitFailure(String message) {
      super(message);
    }
  }
}
