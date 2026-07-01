/*
 * Atomic Policy Updates POC. See CLAUDE.md / rfc-policy-co-commit.md.
 */
package dev.poc.atomicpolicy.catalog;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.apache.iceberg.BaseMetastoreCatalog;
import org.apache.iceberg.BaseMetastoreTableOperations;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableMetadata;
import org.apache.iceberg.TableOperations;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.NamespaceNotEmptyException;
import org.apache.iceberg.exceptions.NoSuchNamespaceException;
import org.apache.iceberg.inmemory.InMemoryFileIO;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.rest.policy.PolicyUpdate;
import org.apache.iceberg.rest.policy.SupportsPolicyCommit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Minimal, generic, catalog-agnostic REST-catalog backing for the POC. The metadata blob lives in an
 * in-memory {@link FileIO}; the metadata <em>pointer</em> and the grant rows live together in {@link
 * H2Store} so a policy can be co-committed with a metadata change in ONE JDBC transaction.
 *
 * <p>Its {@code TableOperations} implements {@link SupportsPolicyCommit}, which is the seam the
 * patched {@code CatalogHandlers} routes a sibling {@code policy} field through. Namespaces are kept
 * in memory (not part of the atomicity claim).
 */
public class H2PolicyCatalog extends BaseMetastoreCatalog implements SupportsNamespaces {

  private static final Logger LOG = LoggerFactory.getLogger(H2PolicyCatalog.class);

  /** Property key for the H2 JDBC URL when loaded by Spark via {@code catalog-impl}. */
  public static final String JDBC_URL = "jdbc-url";

  // Registry of instances by catalog name, so the Step-4 Spark test can reach the instance Spark
  // builds via catalog-impl (to inject a commit fault and read the grant store).
  private static final ConcurrentMap<String, H2PolicyCatalog> INSTANCES = new ConcurrentHashMap<>();

  private String catalogName;
  private H2Store store;
  private FileIO io;
  private String warehouse;
  private final ConcurrentMap<Namespace, Map<String, String>> namespaces = new ConcurrentHashMap<>();

  // Test-only fault injection for the atomicity proof; default is no fault.
  private volatile CommitFault fault = CommitFault.none();

  /** Direct construction for the API-direct tests. */
  public H2PolicyCatalog(String catalogName, String jdbcUrl) {
    configure(catalogName, jdbcUrl);
  }

  /** No-arg constructor for Spark's {@code catalog-impl} loading; {@link #initialize} wires it. */
  public H2PolicyCatalog() {}

  @Override
  public void initialize(String name, Map<String, String> properties) {
    String jdbcUrl = properties.get(JDBC_URL);
    if (jdbcUrl == null) {
      throw new IllegalArgumentException("H2PolicyCatalog requires the '" + JDBC_URL + "' property");
    }
    configure(name, jdbcUrl);
  }

  private void configure(String name, String jdbcUrl) {
    this.catalogName = name;
    this.store = new H2Store(jdbcUrl);
    this.io = new InMemoryFileIO();
    this.warehouse = "memory://" + name;
    INSTANCES.put(name, this);
  }

  /** Look up the instance Spark built for a given catalog name (Step-4 test harness). */
  public static H2PolicyCatalog lookup(String name) {
    return INSTANCES.get(name);
  }

  public H2Store store() {
    return store;
  }

  /** Set the fault to inject on the next policy co-commit (test harness for the rollback proof). */
  public void setFault(CommitFault fault) {
    this.fault = fault;
  }

  @Override
  public String name() {
    return catalogName;
  }

  @Override
  protected TableOperations newTableOps(TableIdentifier identifier) {
    return new H2PolicyTableOperations(identifier);
  }

  @Override
  protected String defaultWarehouseLocation(TableIdentifier identifier) {
    StringBuilder sb = new StringBuilder(warehouse);
    for (String level : identifier.namespace().levels()) {
      sb.append('/').append(level);
    }
    return sb.append('/').append(identifier.name()).toString();
  }

  private static String key(TableIdentifier identifier) {
    return identifier.toString();
  }

  @Override
  public List<TableIdentifier> listTables(Namespace namespace) {
    // Not exercised by the atomicity proof; the REST adapter calls loadTable/updateTable directly.
    return new ArrayList<>();
  }

  @Override
  public boolean dropTable(TableIdentifier identifier, boolean purge) {
    // Not exercised by the atomicity proof; minimal best-effort removal of the pointer is omitted.
    throw new UnsupportedOperationException("dropTable is not implemented in the POC catalog");
  }

  @Override
  public void renameTable(TableIdentifier from, TableIdentifier to) {
    throw new UnsupportedOperationException("renameTable is not implemented in the POC catalog");
  }

  // ---- SupportsNamespaces (in-memory; not part of the atomicity claim) ----

  @Override
  public void createNamespace(Namespace namespace, Map<String, String> metadata) {
    namespaces.putIfAbsent(namespace, new LinkedHashMap<>(metadata));
  }

  @Override
  public List<Namespace> listNamespaces(Namespace namespace) {
    return new ArrayList<>(namespaces.keySet());
  }

  @Override
  public Map<String, String> loadNamespaceMetadata(Namespace namespace) {
    Map<String, String> metadata = namespaces.get(namespace);
    if (metadata == null) {
      throw new NoSuchNamespaceException("Namespace does not exist: %s", namespace);
    }
    return new LinkedHashMap<>(metadata);
  }

  @Override
  public boolean dropNamespace(Namespace namespace) {
    return namespaces.remove(namespace) != null;
  }

  @Override
  public boolean setProperties(Namespace namespace, Map<String, String> properties) {
    Map<String, String> metadata = namespaces.get(namespace);
    if (metadata == null) {
      throw new NoSuchNamespaceException("Namespace does not exist: %s", namespace);
    }
    metadata.putAll(properties);
    return true;
  }

  @Override
  public boolean removeProperties(Namespace namespace, java.util.Set<String> properties) {
    Map<String, String> metadata = namespaces.get(namespace);
    if (metadata == null) {
      throw new NoSuchNamespaceException("Namespace does not exist: %s", namespace);
    }
    properties.forEach(metadata::remove);
    return true;
  }

  @Override
  public boolean namespaceExists(Namespace namespace) {
    return namespaces.containsKey(namespace);
  }

  /**
   * TableOperations whose policy-aware commit co-commits the metadata pointer and bound grants in one
   * JDBC transaction. The plain {@link #doCommit} path (no policy) reuses the same transactional
   * write with an empty grant list, so single and policy commits share one code path.
   */
  private class H2PolicyTableOperations extends BaseMetastoreTableOperations
      implements SupportsPolicyCommit {

    private final TableIdentifier identifier;
    private final String fullName;

    H2PolicyTableOperations(TableIdentifier identifier) {
      this.identifier = identifier;
      this.fullName = fullTableName(catalogName, identifier);
    }

    @Override
    protected String tableName() {
      return fullName;
    }

    @Override
    public FileIO io() {
      return io;
    }

    @Override
    protected void doRefresh() {
      String latest = store.pointer(key(identifier));
      if (latest == null) {
        disableRefresh();
      } else {
        refreshFromMetadataLocation(latest);
      }
    }

    @Override
    protected void doCommit(TableMetadata base, TableMetadata metadata) {
      writeAndCommit(base, metadata);
    }

    @Override
    public void commit(
        TableMetadata base, TableMetadata updated, List<PolicyUpdate> policyUpdates) {
      // Bind every PolicyUpdate's references manifest (by name, unbound) to field-ids against the
      // RESULTING schema this commit produces (no bind-schema-id on the wire), then co-commit the
      // bound policy with the metadata pointer in one transaction. PolicyBinder rejects the whole
      // commit on an unmatched reference or an unsupported address (never silently skips).
      Schema schema = updated.schema();
      PolicyBinder.BoundPolicies bound = PolicyBinder.bind(policyUpdates, schema);
      for (BoundRowFilter f : bound.filters()) {
        LOG.info("Bound row-filter predicate: {}", f.boundJson());
      }
      for (BoundColumnMask m : bound.masks()) {
        LOG.info(
            "Bound column mask: column '{}' -> field-id {}; mask {}",
            m.maskedColumnName(),
            m.maskedFieldId(),
            m.boundJson());
      }
      writeAndCommit(base, updated, bound.filters(), bound.masks());
      requestRefresh();
    }

    private void writeAndCommit(TableMetadata base, TableMetadata metadata) {
      writeAndCommit(
          base, metadata, java.util.Collections.emptyList(), java.util.Collections.emptyList());
    }

    private void writeAndCommit(
        TableMetadata base,
        TableMetadata metadata,
        List<BoundRowFilter> filters,
        List<BoundColumnMask> masks) {
      String newLocation = writeNewMetadataIfRequired(base == null, metadata);
      String expected = base == null ? null : base.metadataFileLocation();
      store.commit(key(identifier), expected, newLocation, filters, masks, fault);
    }
  }
}
