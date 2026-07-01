/*
 * Atomic Policy Updates POC. See CLAUDE.md / rfc-policy-co-commit.md.
 */
package dev.poc.atomicpolicy.catalog;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import org.apache.iceberg.exceptions.AlreadyExistsException;
import org.apache.iceberg.exceptions.CommitFailedException;

/**
 * H2-backed store holding BOTH the catalog metadata pointer and the grant rows in the SAME database,
 * so a commit can advance the pointer and persist grants in ONE JDBC transaction. This is the
 * load-bearing mechanism for the headline atomicity claim: the rollback test exercises a genuine
 * {@link Connection#rollback()}, not an application-level undo.
 *
 * <ul>
 *   <li>{@code table_pointer(ident, metadata_location)} — the transactional metadata pointer (the
 *       blob itself lives in a FileIO; only the pointer is transactional, exactly as a real catalog
 *       splits metadata file vs. pointer).
 *   <li>{@code grants(ident, field_id, ...)} — bound grants keyed by {@code (table, field-id)}.
 * </ul>
 */
public final class H2Store {

  private final String jdbcUrl;

  public H2Store(String jdbcUrl) {
    this.jdbcUrl = jdbcUrl;
    init();
  }

  private Connection open() throws SQLException {
    return DriverManager.getConnection(jdbcUrl);
  }

  private void init() {
    try (Connection conn = open();
        PreparedStatement p1 =
            conn.prepareStatement(
                "CREATE TABLE IF NOT EXISTS table_pointer ("
                    + "ident VARCHAR(512) PRIMARY KEY, metadata_location VARCHAR(2048) NOT NULL)");
        PreparedStatement p3 =
            conn.prepareStatement(
                "CREATE TABLE IF NOT EXISTS row_filters ("
                    + "ident VARCHAR(512) NOT NULL, filter_json VARCHAR(4096) NOT NULL)");
        PreparedStatement p4 =
            conn.prepareStatement(
                "CREATE TABLE IF NOT EXISTS column_masks ("
                    + "ident VARCHAR(512) NOT NULL, masked_field_id INT NOT NULL,"
                    + " masked_column VARCHAR(256), mask_json VARCHAR(4096) NOT NULL)")) {
      p1.execute();
      p3.execute();
      p4.execute();
    } catch (SQLException e) {
      throw new RuntimeException("Failed to initialize H2 store", e);
    }
  }

  /** Current metadata pointer for a table, or {@code null} if the table does not exist. */
  public String pointer(String ident) {
    try (Connection conn = open();
        PreparedStatement ps =
            conn.prepareStatement("SELECT metadata_location FROM table_pointer WHERE ident = ?")) {
      ps.setString(1, ident);
      try (ResultSet rs = ps.executeQuery()) {
        return rs.next() ? rs.getString(1) : null;
      }
    } catch (SQLException e) {
      throw new RuntimeException("Failed to read pointer for " + ident, e);
    }
  }

  /** All persisted row-filter predicates (bound Iceberg Expression form) for a table. */
  public List<BoundRowFilter> rowFilters(String ident) {
    List<BoundRowFilter> out = new ArrayList<>();
    try (Connection conn = open();
        PreparedStatement ps =
            conn.prepareStatement("SELECT filter_json FROM row_filters WHERE ident = ?")) {
      ps.setString(1, ident);
      try (ResultSet rs = ps.executeQuery()) {
        while (rs.next()) {
          out.add(new BoundRowFilter(rs.getString(1)));
        }
      }
    } catch (SQLException e) {
      throw new RuntimeException("Failed to read row filters for " + ident, e);
    }
    return out;
  }

  /** All persisted column masks (bound Iceberg Expression form) for a table. */
  public List<BoundColumnMask> columnMasks(String ident) {
    List<BoundColumnMask> out = new ArrayList<>();
    try (Connection conn = open();
        PreparedStatement ps =
            conn.prepareStatement(
                "SELECT masked_column, masked_field_id, mask_json FROM column_masks"
                    + " WHERE ident = ? ORDER BY masked_field_id")) {
      ps.setString(1, ident);
      try (ResultSet rs = ps.executeQuery()) {
        while (rs.next()) {
          out.add(new BoundColumnMask(rs.getString(1), rs.getInt(2), rs.getString(3)));
        }
      }
    } catch (SQLException e) {
      throw new RuntimeException("Failed to read column masks for " + ident, e);
    }
    return out;
  }

  /**
   * Co-commit the metadata pointer move and ALL bound policy rows (row filters, column masks) in a
   * SINGLE JDBC transaction.
   *
   * <p>Order: write policy rows → {@link CommitFault#maybeFailPolicy()} → CAS the pointer → {@link
   * CommitFault#maybeFailMetadata()} → {@code commit()}. Any failure triggers a real {@code
   * rollback()} that undoes both the policy rows and the pointer move — all-or-nothing.
   *
   * @param expectedLocation the pointer value the commit is based on ({@code null} = create), used
   *     for the compare-and-set that detects concurrent modification
   */
  public void commit(
      String ident,
      String expectedLocation,
      String newLocation,
      List<BoundRowFilter> filters,
      List<BoundColumnMask> masks,
      CommitFault fault) {
    Connection conn = null;
    try {
      conn = open();
      conn.setAutoCommit(false);
      try {
        writeFilters(conn, ident, filters);
        writeMasks(conn, ident, masks);
        fault.maybeFailPolicy();
        casPointer(conn, ident, expectedLocation, newLocation);
        fault.maybeFailMetadata();
        conn.commit();
      } catch (RuntimeException | SQLException e) {
        conn.rollback();
        if (e instanceof RuntimeException) {
          throw (RuntimeException) e;
        }
        throw new CommitFailedException(e, "Policy co-commit failed for %s", ident);
      }
    } catch (SQLException e) {
      throw new RuntimeException("JDBC error during co-commit for " + ident, e);
    } finally {
      close(conn);
    }
  }

  private void writeFilters(Connection conn, String ident, List<BoundRowFilter> filters)
      throws SQLException {
    if (filters.isEmpty()) {
      return;
    }
    try (PreparedStatement ps =
        conn.prepareStatement("INSERT INTO row_filters(ident, filter_json) VALUES (?, ?)")) {
      for (BoundRowFilter filter : filters) {
        ps.setString(1, ident);
        ps.setString(2, filter.boundJson());
        ps.addBatch();
      }
      ps.executeBatch();
    }
  }

  private void writeMasks(Connection conn, String ident, List<BoundColumnMask> masks)
      throws SQLException {
    if (masks.isEmpty()) {
      return;
    }
    try (PreparedStatement ps =
        conn.prepareStatement(
            "INSERT INTO column_masks(ident, masked_field_id, masked_column, mask_json)"
                + " VALUES (?, ?, ?, ?)")) {
      for (BoundColumnMask mask : masks) {
        ps.setString(1, ident);
        ps.setInt(2, mask.maskedFieldId());
        ps.setString(3, mask.maskedColumnName());
        ps.setString(4, mask.boundJson());
        ps.addBatch();
      }
      ps.executeBatch();
    }
  }

  private void casPointer(Connection conn, String ident, String expected, String next)
      throws SQLException {
    if (expected == null) {
      // create: INSERT, primary-key violation if the table already exists
      try (PreparedStatement ps =
          conn.prepareStatement(
              "INSERT INTO table_pointer(ident, metadata_location) VALUES (?, ?)")) {
        ps.setString(1, ident);
        ps.setString(2, next);
        try {
          ps.executeUpdate();
        } catch (SQLException e) {
          throw new AlreadyExistsException("Table already exists: %s", ident);
        }
      }
    } else {
      // update: compare-and-set on the expected current pointer
      try (PreparedStatement ps =
          conn.prepareStatement(
              "UPDATE table_pointer SET metadata_location = ?"
                  + " WHERE ident = ? AND metadata_location = ?")) {
        ps.setString(1, next);
        ps.setString(2, ident);
        ps.setString(3, expected);
        int rows = ps.executeUpdate();
        if (rows != 1) {
          throw new CommitFailedException(
              "Cannot commit %s: pointer was concurrently modified (expected %s)", ident, expected);
        }
      }
    }
  }

  private static void close(Connection conn) {
    if (conn != null) {
      try {
        conn.close();
      } catch (SQLException ignore) {
        // best-effort close
      }
    }
  }
}
