rootProject.name = "atomic-policy-poc"

// Phase-2 composite build: compile against the locally-patched Iceberg source.
// Clone apache/iceberg as a SIBLING directory (../iceberg), check out the tag
// matching `icebergVersion` in build.gradle.kts, and patch it in place.
// The fork is NOT committed into this repo.
includeBuild("../iceberg")

