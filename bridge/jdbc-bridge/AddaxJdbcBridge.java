import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.BufferedWriter;
import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.net.InetSocketAddress;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Properties;
import java.util.ServiceLoader;
import java.util.concurrent.Executors;
import java.util.logging.Logger;

/**
 * Shared resident JVM daemon for Addax Go Engine long-tail JDBC sources
 * (DM, Kingbase, DB2, Sybase, OceanBase, HBase/Phoenix, SAP HANA, etc.).
 *
 * Zero external dependencies: compiles and runs with plain JDK 17+.
 * Drop vendor JDBC driver JARs into --drivers-dir and start once; dozens of
 * concurrent `addax` Go processes share this single JVM.
 */
public final class AddaxJdbcBridge {

    public static void main(String[] args) throws Exception {
        String host = "127.0.0.1";
        int port = 17654;
        String driversDir = "./drivers";

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--host" -> host = args[++i];
                case "--port" -> port = Integer.parseInt(args[++i]);
                case "--drivers-dir" -> driversDir = args[++i];
                default -> { }
            }
        }

        loadDrivers(new File(driversDir));

        HttpServer server = HttpServer.create(new InetSocketAddress(host, port), 128);
        server.setExecutor(Executors.newVirtualThreadPerTaskExecutor());

        server.createContext("/health", ex -> respond(ex, 200, "{\"status\":\"ok\"}\n"));
        server.createContext("/v1/probe", AddaxJdbcBridge::handleProbe);
        server.createContext("/v1/read", AddaxJdbcBridge::handleRead);
        server.createContext("/v1/exec", AddaxJdbcBridge::handleExec);
        server.createContext("/v1/write", AddaxJdbcBridge::handleWrite);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> server.stop(2)));
        server.start();
        System.err.printf("addax-jdbc-bridge listening on http://%s:%d (drivers=%s)%n", host, port, driversDir);
    }

    private static void loadDrivers(File dir) throws Exception {
        if (!dir.isDirectory()) {
            return;
        }
        File[] jars = dir.listFiles((d, name) -> name.endsWith(".jar"));
        if (jars == null || jars.length == 0) {
            return;
        }
        URL[] urls = new URL[jars.length];
        for (int i = 0; i < jars.length; i++) {
            urls[i] = jars[i].toURI().toURL();
        }
        URLClassLoader cl = new URLClassLoader(urls, AddaxJdbcBridge.class.getClassLoader());
        for (Driver d : ServiceLoader.load(Driver.class, cl)) {
            DriverManager.registerDriver(new DriverShim(d));
        }
    }

    private static Connection openConn(String jdbcUrl, String driverClass, String user, String pass) throws Exception {
        if (driverClass != null && !driverClass.isBlank()) {
            Class.forName(driverClass);
        }
        return DriverManager.getConnection(jdbcUrl, user, pass);
    }

    private static void handleProbe(HttpExchange ex) throws IOException {
        try {
            String body = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            String jdbcUrl = jsonStr(body, "jdbcUrl");
            String driverClass = jsonStr(body, "driverClass");
            String user = jsonStr(body, "username");
            String pass = jsonStr(body, "password");
            String table = jsonStr(body, "table");
            String querySql = jsonStr(body, "querySql");

            String probeSql = (querySql != null && !querySql.isBlank())
                    ? "SELECT * FROM (" + querySql + ") _addax_p WHERE 1=0"
                    : "SELECT * FROM " + table + " WHERE 1=0";

            StringBuilder sb = new StringBuilder("{\"schema\":[");
            try (Connection conn = openConn(jdbcUrl, driverClass, user, pass);
                 Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery(probeSql)) {
                ResultSetMetaData md = rs.getMetaData();
                int count = md.getColumnCount();
                for (int i = 1; i <= count; i++) {
                    if (i > 1) sb.append(',');
                    sb.append("{\"name\":").append(quote(md.getColumnLabel(i)))
                      .append(",\"type\":").append(quote(mapSqlType(md.getColumnType(i)))).append('}');
                }
            }
            sb.append("],\"splits\":[]}");
            respond(ex, 200, sb.toString());
        } catch (Exception e) {
            respond(ex, 500, e.toString());
        }
    }

    private static void handleRead(HttpExchange ex) throws IOException {
        try {
            String body = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            String jdbcUrl = jsonStr(body, "jdbcUrl");
            String driverClass = jsonStr(body, "driverClass");
            String user = jsonStr(body, "username");
            String pass = jsonStr(body, "password");
            String query = jsonStr(body, "query");

            ex.getResponseHeaders().set("Content-Type", "application/x-ndjson");
            ex.sendResponseHeaders(200, 0);
            try (Connection conn = openConn(jdbcUrl, driverClass, user, pass);
                 Statement st = conn.createStatement();
                 ResultSet rs = st.executeQuery(query);
                 BufferedWriter bw = new BufferedWriter(new OutputStreamWriter(ex.getResponseBody(), StandardCharsets.UTF_8))) {
                int cols = rs.getMetaData().getColumnCount();
                while (rs.next()) {
                    bw.write('[');
                    for (int i = 1; i <= cols; i++) {
                        if (i > 1) bw.write(',');
                        Object v = rs.getObject(i);
                        bw.write(encodeJsonValue(v));
                    }
                    bw.write("]\n");
                }
            }
        } catch (Exception e) {
            respond(ex, 500, e.toString());
        }
    }

    private static void handleExec(HttpExchange ex) throws IOException {
        try {
            String body = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            String jdbcUrl = jsonStr(body, "jdbcUrl");
            String driverClass = jsonStr(body, "driverClass");
            String user = jsonStr(body, "username");
            String pass = jsonStr(body, "password");
            List<String> sqls = jsonStringArray(body, "sqls");

            try (Connection conn = openConn(jdbcUrl, driverClass, user, pass);
                 Statement st = conn.createStatement()) {
                for (String s : sqls) {
                    if (s != null && !s.isBlank()) {
                        st.execute(s);
                    }
                }
            }
            respond(ex, 200, "{\"ok\":true}");
        } catch (Exception e) {
            respond(ex, 500, e.toString());
        }
    }

    private static void handleWrite(HttpExchange ex) throws IOException {
        try {
            String body = new String(ex.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            String jdbcUrl = jsonStr(body, "jdbcUrl");
            String driverClass = jsonStr(body, "driverClass");
            String user = jsonStr(body, "username");
            String pass = jsonStr(body, "password");
            String table = jsonStr(body, "table");
            List<String> cols = jsonStringArray(body, "columns");

            String placeholders = String.join(",", Collections.nCopies(cols.size(), "?"));
            String sql = "INSERT INTO " + table + " (" + String.join(",", cols) + ") VALUES (" + placeholders + ")";
            List<List<Object>> rows = parseRows(body);

            try (Connection conn = openConn(jdbcUrl, driverClass, user, pass)) {
                conn.setAutoCommit(false);
                try (PreparedStatement ps = conn.prepareStatement(sql)) {
                    for (List<Object> row : rows) {
                        for (int i = 0; i < cols.size(); i++) {
                            ps.setObject(i + 1, i < row.size() ? row.get(i) : null);
                        }
                        ps.addBatch();
                    }
                    ps.executeBatch();
                    conn.commit();
                } catch (Exception e) {
                    conn.rollback();
                    throw e;
                }
            }
            respond(ex, 200, "{\"written\":" + rows.size() + "}");
        } catch (Exception e) {
            respond(ex, 500, e.toString());
        }
    }

    private static String mapSqlType(int sqlType) {
        return switch (sqlType) {
            case Types.TINYINT, Types.SMALLINT, Types.INTEGER, Types.BIGINT -> "long";
            case Types.FLOAT, Types.REAL, Types.DOUBLE -> "double";
            case Types.BOOLEAN, Types.BIT -> "bool";
            case Types.DATE -> "date";
            case Types.TIMESTAMP -> "timestamp";
            case Types.TIMESTAMP_WITH_TIMEZONE -> "timestamptz";
            case Types.BINARY, Types.VARBINARY, Types.LONGVARBINARY, Types.BLOB -> "bytes";
            default -> "string";
        };
    }

    private static void respond(HttpExchange ex, int status, String msg) throws IOException {
        byte[] bytes = msg.getBytes(StandardCharsets.UTF_8);
        ex.getResponseHeaders().set("Content-Type", "application/json");
        ex.sendResponseHeaders(status, bytes.length);
        try (OutputStream os = ex.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static String encodeJsonValue(Object v) {
        if (v == null) return "null";
        if (v instanceof Number || v instanceof Boolean) return v.toString();
        return quote(v.toString());
    }

    private static String quote(String s) {
        StringBuilder sb = new StringBuilder(s.length() + 2).append('"');
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"' -> sb.append("\\\"");
                case '\\' -> sb.append("\\\\");
                case '\n' -> sb.append("\\n");
                case '\r' -> sb.append("\\r");
                case '\t' -> sb.append("\\t");
                default -> sb.append(c);
            }
        }
        return sb.append('"').toString();
    }

    // Minimal JSON field extractors to keep the bridge dependency-free.
    private static String jsonStr(String json, String key) {
        String needle = "\"" + key + "\"";
        int idx = json.indexOf(needle);
        if (idx < 0) return "";
        int colon = json.indexOf(':', idx + needle.length());
        if (colon < 0) return "";
        int q1 = json.indexOf('"', colon + 1);
        if (q1 < 0) return "";
        StringBuilder sb = new StringBuilder();
        for (int i = q1 + 1; i < json.length(); i++) {
            char c = json.charAt(i);
            if (c == '\\' && i + 1 < json.length()) {
                sb.append(json.charAt(++i));
            } else if (c == '"') {
                return sb.toString();
            } else {
                sb.append(c);
            }
        }
        return "";
    }

    private static List<String> jsonStringArray(String json, String key) {
        List<String> out = new ArrayList<>();
        String needle = "\"" + key + "\"";
        int idx = json.indexOf(needle);
        if (idx < 0) return out;
        int start = json.indexOf('[', idx + needle.length());
        int end = json.indexOf(']', start + 1);
        if (start < 0 || end < 0) return out;
        String slice = json.substring(start + 1, end);
        boolean inStr = false;
        StringBuilder cur = new StringBuilder();
        for (int i = 0; i < slice.length(); i++) {
            char c = slice.charAt(i);
            if (inStr) {
                if (c == '\\' && i + 1 < slice.length()) {
                    cur.append(slice.charAt(++i));
                } else if (c == '"') {
                    out.add(cur.toString());
                    cur.setLength(0);
                    inStr = false;
                } else {
                    cur.append(c);
                }
            } else if (c == '"') {
                inStr = true;
            }
        }
        return out;
    }

    private static List<List<Object>> parseRows(String json) {
        List<List<Object>> rows = new ArrayList<>();
        int idx = json.indexOf("\"rows\"");
        if (idx < 0) return rows;
        int start = json.indexOf('[', idx);
        if (start < 0) return rows;
        int depth = 0;
        boolean inStr = false;
        StringBuilder tok = new StringBuilder();
        List<Object> curRow = null;
        boolean tokIsStr = false;
        for (int i = start; i < json.length(); i++) {
            char c = json.charAt(i);
            if (inStr) {
                if (c == '\\' && i + 1 < json.length()) {
                    tok.append(json.charAt(++i));
                } else if (c == '"') {
                    inStr = false;
                } else {
                    tok.append(c);
                }
                continue;
            }
            if (c == '"') {
                inStr = true;
                tokIsStr = true;
            } else if (c == '[') {
                depth++;
                if (depth == 2) curRow = new ArrayList<>();
            } else if (c == ']') {
                if (depth == 2 && curRow != null) {
                    flushCell(curRow, tok, tokIsStr);
                    tok.setLength(0);
                    tokIsStr = false;
                    rows.add(curRow);
                    curRow = null;
                }
                depth--;
                if (depth == 0) break;
            } else if (c == ',' && depth == 2 && curRow != null) {
                flushCell(curRow, tok, tokIsStr);
                tok.setLength(0);
                tokIsStr = false;
            } else if (depth == 2 && !Character.isWhitespace(c)) {
                tok.append(c);
            }
        }
        return rows;
    }

    private static void flushCell(List<Object> row, StringBuilder tok, boolean isStr) {
        String s = tok.toString();
        if (!isStr && s.isEmpty()) return;
        if (isStr) {
            row.add(s);
        } else if ("null".equals(s)) {
            row.add(null);
        } else if ("true".equals(s) || "false".equals(s)) {
            row.add(Boolean.parseBoolean(s));
        } else {
            row.add(s.contains(".") ? Double.parseDouble(s) : Long.parseLong(s));
        }
    }

    private record DriverShim(Driver delegate) implements Driver {
        @Override public Connection connect(String u, Properties p) throws java.sql.SQLException { return delegate.connect(u, p); }
        @Override public boolean acceptsURL(String u) throws java.sql.SQLException { return delegate.acceptsURL(u); }
        @Override public DriverPropertyInfo[] getPropertyInfo(String u, Properties p) throws java.sql.SQLException { return delegate.getPropertyInfo(u, p); }
        @Override public int getMajorVersion() { return delegate.getMajorVersion(); }
        @Override public int getMinorVersion() { return delegate.getMinorVersion(); }
        @Override public boolean jdbcCompliant() { return delegate.jdbcCompliant(); }
        @Override public Logger getParentLogger() throws SQLFeatureNotSupportedException { return delegate.getParentLogger(); }
    }
}
