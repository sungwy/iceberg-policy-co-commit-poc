# Atomic Policy Co-Commit — Iceberg REST Catalog POC

A feasibility prototype for the RFC **"Co-Committing Access Policy with Schema Changes in Iceberg
REST Catalog."** It proves, with running code, that a **catalog-interpreted access policy can ride
inside an Iceberg REST table commit and land atomically with the schema change**, with the policy's
**column references authored by name and resolved server-side to field-ids against the schema the
commit produces** — including a column the same commit creates.

The companion Iceberg core/api change (the upstream-relevant seam) lives on a branch of the fork:
<https://github.com/sungwy/iceberg/tree/policy-co-commit>. This repo is the vendor/catalog side that
exercises it: a minimal REST catalog, the binder, a side-loaded SQL grammar, and the tests.

## What it proves

- **Atomicity is real, not asserted.** The catalog metadata pointer and the policy rows live in the
  same database and commit in **one JDBC transaction**. A deliberately injected mid-commit failure
  triggers a genuine `rollback()` that leaves *neither* the schema change nor the policy — proven in
  both directions (fault on the policy side, fault on the metadata side).
- **Binding-at-commit.** Column references are authored **unbound (by name)** and the catalog
  rewrites them to **field-id** references against the *resulting* schema — so a policy can reference
  a column the same commit adds. References only: no value types are frozen onto literals (type
  alignment is a runtime concern), so a later compatible type change cannot invalidate a policy.
- **The headline statement** is a column mask over a new column:

  ```sql
  ALTER TABLE persons ADD COLUMN ssn STRING MASK mask_pii_regional USING COLUMNS (region)
  ```

  It compiles to **one** commit: `ssn` binds to the field-id this statement creates, `region` (the
  mask input) binds to its existing field-id, and the opaque mask function is carried through
  uninterpreted.
- **The authoring grammar is a side-loaded vendor add-on** — it attaches to Spark purely through
  `spark.sql.extensions` + `injectParser`, with **no change to Iceberg's own grammar**, and delegates
  any statement it doesn't own.

## The payload

A policy change is an optional sibling `policy-updates` list on the commit request. Each entry is a
generic envelope — `{ address, references, …opaque body }`:

```json
{
  "address": "apply-column-masks",
  "references": ["ssn", "region"],
  "masks": [
    { "column": {"type": "reference", "name": "ssn"},
      "transform": {"type": "apply", "func-name": "mask_pii_regional",
                    "arguments": [{"type": "reference", "name": "region"}]} }
  ]
}
```

bound at commit to (references only — the function stays opaque):

```json
{ "column": {"type": "reference", "id": 3},
  "transform": {"type": "apply", "func-name": "mask_pii_regional",
                "arguments": [{"type": "reference", "id": 2}]} }
```

The `address` is the entire contract between the client-side grammar (which emits the payload) and
the catalog's binder (which interprets it); Iceberg core carries the body uninterpreted. Masks and
row filters use the **standardized Iceberg Expression representation** on the wire (the same form the
read side consumes). Grants are intentionally **not** part of co-commit — table-scoped, no-column
policies travel the existing channel.

### Binder rules (enforced, or the whole commit is rejected)

- `references` is required and non-empty.
- `references` must equal, as a **set**, the columns the body references.
- Every reference must resolve against the **resulting** schema.
- An unsupported `address` is rejected — never silently skipped.
- Binding never partially applies; acceptance implies every policy was bound and applied.

There is no `/v1/config` capability handshake: client/catalog trust is established out of band, and a
catalog reached with a policy it cannot honor **rejects** the commit rather than dropping it.

## Layout

```
src/main/java/dev/poc/atomicpolicy/
  catalog/    H2PolicyCatalog + H2Store (single-JDBC-txn co-commit), PolicyBinder,
              ExpressionBinder (the references→field-ids rewriter), ColumnMasks, RowFilters
  client/     PolicyCommits (builds policy-updates payloads)
  grammar/    MaskAuthoringProvider (engine-agnostic: MASK SQL → one UpdateTableRequest)
  server/     PocCatalogServer (minimal REST /v1/config)
src/test/java/…          the JUnit proofs
src/test/scala/…/spark/  MaskGrammarAdapter (vendor SparkSessionExtensions + injectParser parser)
                         + MaskSqlCommitTest driving the real Spark parser
```

The core/api seam it depends on (`PolicyUpdate` carrier, `SupportsPolicyCommit`,
`Transaction.updatePolicy()`) is in the Iceberg fork branch linked above.

## Key tests (30 total, all green)

- `AtomicPolicyCommitTest` — headline: co-commit + in-flight field-id binding + **rollback in both
  directions** via real JDBC.
- `ColumnMaskBindingTest` / `RowFilterBindingTest` — binding-at-commit over the Iceberg Expression
  form (mask and row filter), references-only.
- `MaskSqlCommitTest` — the side-loaded MASK grammar through the **real Spark parser** → one commit;
  a non-MASK statement delegates cleanly; SQL-driven rollback.
- `EngineCommitPolicyOverWireTest` — the policy rides Iceberg's own client commit **over HTTP**.
- `TransactionPolicyApiTest` — first-class `txn.updatePolicy().add(address, references, body)`.
- `AmendmentNegativeTests` (N1–N5) — reject-on-unmatched, resulting-schema binding, all-or-nothing,
  reject-if-unhonored, multi-policy-one-column atomicity.
- `PolicyContractTest` — the sibling-field round-trip and reject-if-cannot-honor.

## Running it

Requires **JDK 17** (Spark 3.5 does not run on Java 21) and the Iceberg fork checked out as a
**sibling directory** `../iceberg` on the `policy-co-commit` branch — the build compiles Iceberg from
source via a Gradle composite build (`includeBuild("../iceberg")`).

```bash
git clone https://github.com/sungwy/iceberg.git ../iceberg
git -C ../iceberg checkout policy-co-commit
./gradlew test        # 30 tests
./gradlew run         # boot the minimal REST server (GET /v1/config)
```

`gradle.properties` points the toolchain at a local JDK 17 and selects Spark 3.5 / Scala 2.12 for the
composite build; adjust the JDK path for your machine.

## Status

Feasibility POC supporting an RFC — optimized for a convincing end-to-end demonstration of the
*atomicity + binding-at-commit* premise, not for breadth or production use. Real authorization of the
policy op, enforcement/evaluation, multi-table commits, and a standardized DDL surface are out of
scope.
