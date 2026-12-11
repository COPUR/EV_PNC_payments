package com.evpnc.payments.outbox;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import javax.sql.DataSource;
import org.springframework.jdbc.datasource.DataSourceUtils;

/** Executes versioned SQL migration scripts against the shared Spring {@link DataSource}. */
public final class OutboxSchemaMigrationRunner {
    private OutboxSchemaMigrationRunner() { }
    public static void migrate(DataSource ds) { migrate(ds, "/db/migration/V1__payments_outbox.sql"); }
    static void migrate(DataSource ds, String resource) {
        Objects.requireNonNull(ds, "dataSource"); List<String> stmts = loadStatements(resource);
        Connection conn = DataSourceUtils.getConnection(ds);
        boolean manage = !DataSourceUtils.isConnectionTransactional(conn, ds), prev = true; try {
            if (manage) { prev = conn.getAutoCommit(); if (prev) { conn.setAutoCommit(false); } }
            try (Statement st = conn.createStatement()) { for (String sql : stmts) { st.execute(sql); }
                if (manage) { conn.commit(); }
            } catch (SQLException ex) { if (manage) { conn.rollback(); } throw ex; }
        } catch (SQLException ex) { throw new IllegalStateException("Migration failed: " + resource, ex); } finally {
            if (manage) { try { if (conn.getAutoCommit() != prev) { conn.setAutoCommit(prev); } }
                catch (SQLException ignored) { /* best effort */ } } DataSourceUtils.releaseConnection(conn, ds); } }
    static List<String> loadStatements(String resource) {
        try (InputStream in = OutboxSchemaMigrationRunner.class.getResourceAsStream(resource)) {
            if (in == null) { throw new IllegalStateException("Missing SQL resource: " + resource); }
            return Arrays.stream(new String(in.readAllBytes(), StandardCharsets.UTF_8).split(";"))
                    .map(String::trim).filter(s -> !s.isEmpty()).toList();
        } catch (IOException ex) { throw new IllegalStateException("Failed reading SQL: " + resource, ex); } }
}
