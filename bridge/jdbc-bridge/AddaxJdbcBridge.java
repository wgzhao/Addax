import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import java.io.BufferedWriter;
import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.net.InetSocketAddress;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Properties;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Logger;

/**
 * Shared resident JVM daemon for Addax Go Engine long-tail JDBC sources
 * (DM, Kingbase, DB2, Sybase, OceanBase, HBase/Phoenix, SAP HANA, etc.).
 *
 * Zero external dependencies: compiles with `--release 8` and runs on any JRE 8+.
 * Drop vendor JDBC driver JARs into --drivers-dir and start once (or let Addax
 * auto-start it on demand); dozens of concurrent `addax` Go processes share
 * this single JVM with per-datasource bounded connection pooling and throttling.
 */
public final class AddaxJdbcBridge {

    private static volatile BoundedJdbcPool pool;
    private static volatile ClassLoader driverClassLoader = AddaxJdbcBridge.class.getClassLoader();
    private static final ConcurrentHashMap<String, Boolean> registeredDrivers = new ConcurrentHashMap<>();
    private static final AtomicInteger inflightRequests = new AtomicInteger(0);
    private static final AtomicLong lastActivityNanos = new AtomicLong(System.nanoTime());

    public static void main(String[] args) throws Exception {
        String host = "127.0.0.1";
        int port = 17654;
        String driversDir = "./drivers";
        int maxPoolSize = 16;
        int maxTotalConns = 64;
        long acquireTimeoutMs = 30_000;
        long idleTimeoutSec = 300;
        long idleExitSec = 0;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--host":
                    host = args[++i];
                    break;
                case "--port":
                    port = Integer.parseInt(args[++i]);
                    break;
                case "--drivers-dir":
                    driversDir = args[++i];
                    break;
                case "--max-pool-size":
                    maxPoolSize = Integer.parseInt(args[++i]);
                    break;
                case "--max-total-conns":
                    maxTotalConns = Integer.parseInt(args[++i]);
                    break;
                case "--acquire-timeout-ms":
                    acquireTimeoutMs = Long.parseLong(args[++i]);
                    break;
                case "--idle-timeout-sec":
                    idleTimeoutSec = Long.parseLong(args[++i]);
                    break;
                case "--idle-exit-sec":
                    idleExitSec = Long.parseLong(args[++i]);
                    break;
                default:
                    break;
            }
        }

        loadDrivers(new File(driversDir));
        pool = new BoundedJdbcPool(maxPoolSize, maxTotalConns, acquireTimeoutMs, idleTimeoutSec);

        HttpServer server = HttpServer.create(new InetSocketAddress(host, port), 128);
        int maxWorkers = Math.max(32, maxTotalConns * 2);
        ExecutorService httpExec = Executors.newFixedThreadPool(maxWorkers, r -> {
            Thread t = new Thread(r, "addax-bridge-http");
            t.setDaemon(true);
            return t;
        });
        server.setExecutor(httpExec);

        server.createContext("/health", AddaxJdbcBridge::handleHealth);
        server.createContext("/v1/probe", ex -> track(ex, AddaxJdbcBridge::handleProbe));
        server.createContext("/v1/inspect", ex -> track(ex, AddaxJdbcBridge::handleInspect));
        server.createContext("/v1/read", ex -> track(ex, AddaxJdbcBridge::handleRead));
        server.createContext("/v1/exec", ex -> track(ex, AddaxJdbcBridge::handleExec));
        server.createContext("/v1/write", ex -> track(ex, AddaxJdbcBridge::handleWrite));

        ScheduledExecutorService housekeeper = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "addax-bridge-housekeeper");
            t.setDaemon(true);
            return t;
        });
        housekeeper.scheduleAtFixedRate(() -> pool.evictIdle(), 30, 30, TimeUnit.SECONDS);

        if (idleExitSec > 0) {
            final long exitSec = idleExitSec;
            final long exitNanos = TimeUnit.SECONDS.toNanos(exitSec);
            housekeeper.scheduleAtFixedRate(() -> {
                if (inflightRequests.get() == 0 && (System.nanoTime() - lastActivityNanos.get()) >= exitNanos) {
                    System.err.printf("addax-jdbc-bridge idle for %ds, shutting down%n", exitSec);
                    server.stop(2);
                    pool.closeAll();
                    httpExec.shutdown();
                    housekeeper.shutdown();
                    System.exit(0);
                }
            }, 15, 15, TimeUnit.SECONDS);
        }

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            server.stop(2);
            pool.closeAll();
            httpExec.shutdownNow();
            housekeeper.shutdownNow();
        }));

        server.start();
        System.err.printf(
                "addax-jdbc-bridge listening on http://%s:%d (drivers=%s maxPoolSize=%d maxTotalConns=%d idleExitSec=%d)%n",
                host, port, driversDir, maxPoolSize, maxTotalConns, idleExitSec);
    }

    @FunctionalInterface
    private interface ExchangeHandler {
        void handle(HttpExchange ex) throws IOException;
    }

    private static void track(HttpExchange ex, ExchangeHandler fn) throws IOException {
        inflightRequests.incrementAndGet();
        lastActivityNanos.set(System.nanoTime());
        try {
            fn.handle(ex);
        } finally {
            lastActivityNanos.set(System.nanoTime());
            inflightRequests.decrementAndGet();
        }
    }

    private static void handleHealth(HttpExchange ex) throws IOException {
        lastActivityNanos.set(System.nanoTime());
        BoundedJdbcPool p = pool;
        String body = String.format(
                "{\"status\":\"ok\",\"activeConns\":%d,\"idleConns\":%d,\"pools\":%d,\"maxPoolSize\":%d,\"maxTotalConns\":%d}%n",
                p.activeCount(), p.idleCount(), p.poolCount(), p.maxPoolSize, p.maxTotalConns);
        respond(ex, 200, body);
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
        driverClassLoader = cl;
        for (Driver d : ServiceLoader.load(Driver.class, cl)) {
            DriverManager.registerDriver(new DriverShim(d));
            registeredDrivers.put(d.getClass().getName(), Boolean.TRUE);
        }
    }

    private static boolean isBlank(String s) {
        return s == null || s.trim().isEmpty();
    }

    private static String readAllUtf8(InputStream in) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buf = new byte[4096];
        int n;
        while ((n = in.read(buf)) != -1) {
            out.write(buf, 0, n);
        }
        return new String(out.toByteArray(), StandardCharsets.UTF_8);
    }

    private static void ensureDriverLoaded(String driverClass) throws Exception {
        if (isBlank(driverClass)) {
            return;
        }
        if (registeredDrivers.containsKey(driverClass)) {
            return;
        }
        // Load from the dynamic drivers classloader and register via DriverShim so
        // DriverManager accepts drivers loaded outside the application classloader.
        Class<?> cls = Class.forName(driverClass, true, driverClassLoader);
        if (Driver.class.isAssignableFrom(cls)) {
            synchronized (registeredDrivers) {
                if (!registeredDrivers.containsKey(driverClass)) {
                    Driver d = (Driver) cls.getDeclaredConstructor().newInstance();
                    DriverManager.registerDriver(new DriverShim(d));
                    registeredDrivers.put(driverClass, Boolean.TRUE);
                }
            }
        }
    }

    private static void handleProbe(HttpExchange ex) throws IOException {
        try {
            String body = readAllUtf8(ex.getRequestBody());
            String jdbcUrl = jsonStr(body, "jdbcUrl");
            String driverClass = jsonStr(body, "driverClass");
            String user = jsonStr(body, "username");
            String pass = jsonStr(body, "password");
            String table = jsonStr(body, "table");
            String querySql = jsonStr(body, "querySql");
            List<String> columns = jsonStringArray(body, "column");

            String selectCols = "*";
            if (!columns.isEmpty() && !(columns.size() == 1 && "*".equals(columns.get(0).trim()))) {
                selectCols = String.join(", ", columns);
            }
            String probeSql = !isBlank(querySql)
                    ? "SELECT * FROM (" + querySql + ") _addax_p WHERE 1=0"
                    : "SELECT " + selectCols + " FROM " + table + " WHERE 1=0";

            StringBuilder sb = new StringBuilder("{\"schema\":[");
            try (PooledConnection lease = pool.borrow(jdbcUrl, driverClass, user, pass);
                 Statement st = lease.conn().createStatement();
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
        } catch (PoolExhaustedException e) {
            respond(ex, 429, e.getMessage());
        } catch (Exception e) {
            respond(ex, 500, e.toString());
        }
    }

    private static void handleInspect(HttpExchange ex) throws IOException {
        try {
            String body = readAllUtf8(ex.getRequestBody());
            String action = jsonStr(body, "action");
            String jdbcUrl = jsonStr(body, "jdbcUrl");
            String driverClass = jsonStr(body, "driverClass");
            String user = jsonStr(body, "username");
            String pass = jsonStr(body, "password");
            String schema = jsonStr(body, "schema");
            String table = jsonStr(body, "table");

            try (PooledConnection lease = pool.borrow(jdbcUrl, driverClass, user, pass)) {
                Connection conn = lease.conn();
                if ("test".equalsIgnoreCase(action)) {
                    respond(ex, 200, "{\"ok\":true}");
                    return;
                }
                DatabaseMetaData md = conn.getMetaData();
                if ("schemas".equalsIgnoreCase(action)) {
                    Set<String> schemas = new LinkedHashSet<>();
                    try (ResultSet rs = md.getSchemas()) {
                        while (rs.next()) {
                            String s = rs.getString("TABLE_SCHEM");
                            if (!isBlank(s)) schemas.add(s.trim());
                        }
                    } catch (SQLException ignored) {
                        // Fall through to catalogs if driver does not support schemas.
                    }
                    if (schemas.isEmpty()) {
                        try (ResultSet rs = md.getCatalogs()) {
                            while (rs.next()) {
                                String c = rs.getString("TABLE_CAT");
                                if (!isBlank(c)) schemas.add(c.trim());
                            }
                        }
                    }
                    StringBuilder sb = new StringBuilder("{\"schemas\":[");
                    int i = 0;
                    for (String s : schemas) {
                        if (i++ > 0) sb.append(',');
                        sb.append(quote(s));
                    }
                    sb.append("]}");
                    respond(ex, 200, sb.toString());
                    return;
                }
                if ("tables".equalsIgnoreCase(action)) {
                    String catalog = null;
                    String schemaPattern = isBlank(schema) ? null : schema.trim();
                    StringBuilder sb = new StringBuilder("{\"tables\":[");
                    int count = 0;
                    try (ResultSet rs = md.getTables(catalog, schemaPattern, "%", new String[]{"TABLE", "VIEW"})) {
                        while (rs.next()) {
                            if (count++ > 0) sb.append(',');
                            String tSchema = rs.getString("TABLE_SCHEM");
                            if (isBlank(tSchema)) tSchema = rs.getString("TABLE_CAT");
                            String tName = rs.getString("TABLE_NAME");
                            String tType = rs.getString("TABLE_TYPE");
                            String tComment = rs.getString("REMARKS");
                            sb.append("{\"schema\":").append(quote(tSchema == null ? "" : tSchema))
                              .append(",\"name\":").append(quote(tName == null ? "" : tName))
                              .append(",\"type\":").append(quote(tType == null ? "TABLE" : tType))
                              .append(",\"comment\":").append(quote(tComment == null ? "" : tComment))
                              .append('}');
                        }
                    }
                    sb.append("]}");
                    respond(ex, 200, sb.toString());
                    return;
                }
                if ("describe".equalsIgnoreCase(action)) {
                    if (isBlank(table)) {
                        respond(ex, 400, "table is required for describe action");
                        return;
                    }
                    String schemaPattern = isBlank(schema) ? null : schema.trim();
                    String tableName = table.trim();
                    Set<String> pkCols = new HashSet<>();
                    try (ResultSet pkRs = md.getPrimaryKeys(null, schemaPattern, tableName)) {
                        while (pkRs.next()) {
                            String col = pkRs.getString("COLUMN_NAME");
                            if (!isBlank(col)) pkCols.add(col.trim().toLowerCase());
                        }
                    } catch (SQLException ignored) {
                        // Some JDBC drivers do not implement getPrimaryKeys.
                    }

                    StringBuilder colsJson = new StringBuilder("[");
                    List<String> primaryKeys = new ArrayList<>();
                    int count = 0;
                    try (ResultSet rs = md.getColumns(null, schemaPattern, tableName, "%")) {
                        while (rs.next()) {
                            if (count++ > 0) colsJson.append(',');
                            String colName = rs.getString("COLUMN_NAME");
                            String rawType = rs.getString("TYPE_NAME");
                            int dataType = rs.getInt("DATA_TYPE");
                            int colSize = rs.getInt("COLUMN_SIZE");
                            int decimalDigits = rs.getInt("DECIMAL_DIGITS");
                            int nullable = rs.getInt("NULLABLE");
                            String remarks = rs.getString("REMARKS");
                            boolean isPk = colName != null && pkCols.contains(colName.trim().toLowerCase());
                            if (isPk) primaryKeys.add(colName);
                            colsJson.append("{\"name\":").append(quote(colName == null ? "" : colName))
                                    .append(",\"rawType\":").append(quote(rawType == null ? "" : rawType))
                                    .append(",\"canonicalType\":").append(quote(mapSqlType(dataType)))
                                    .append(",\"nullable\":").append(nullable != DatabaseMetaData.columnNoNulls)
                                    .append(",\"primaryKey\":").append(isPk)
                                    .append(",\"length\":").append(colSize)
                                    .append(",\"precision\":").append(colSize)
                                    .append(",\"scale\":").append(decimalDigits)
                                    .append(",\"comment\":").append(quote(remarks == null ? "" : remarks))
                                    .append('}');
                        }
                    }
                    colsJson.append(']');

                    StringBuilder pkJson = new StringBuilder("[");
                    for (int i = 0; i < primaryKeys.size(); i++) {
                        if (i > 0) pkJson.append(',');
                        pkJson.append(quote(primaryKeys.get(i)));
                    }
                    pkJson.append(']');

                    String resp = "{\"schema\":" + quote(schemaPattern == null ? "" : schemaPattern)
                            + ",\"name\":" + quote(tableName)
                            + ",\"type\":\"TABLE\""
                            + ",\"columns\":" + colsJson
                            + ",\"primaryKeys\":" + pkJson + "}";
                    respond(ex, 200, resp);
                    return;
                }
                respond(ex, 400, "unsupported inspect action: " + action);
            }
        } catch (PoolExhaustedException e) {
            respond(ex, 429, e.getMessage());
        } catch (Exception e) {
            respond(ex, 500, e.toString());
        }
    }

    private static void handleRead(HttpExchange ex) throws IOException {
        boolean headersSent = false;
        try {
            String body = readAllUtf8(ex.getRequestBody());
            String jdbcUrl = jsonStr(body, "jdbcUrl");
            String driverClass = jsonStr(body, "driverClass");
            String user = jsonStr(body, "username");
            String pass = jsonStr(body, "password");
            String query = jsonStr(body, "query");
            int fetchSize = jsonInt(body, "fetchSize", 0);

            try (PooledConnection lease = pool.borrow(jdbcUrl, driverClass, user, pass);
                 Statement st = lease.conn().createStatement()) {
                if (fetchSize > 0) {
                    st.setFetchSize(fetchSize);
                }
                try (ResultSet rs = st.executeQuery(query)) {
                    ex.getResponseHeaders().set("Content-Type", "application/x-ndjson");
                    ex.sendResponseHeaders(200, 0);
                    headersSent = true;
                    try (BufferedWriter bw = new BufferedWriter(new OutputStreamWriter(ex.getResponseBody(), StandardCharsets.UTF_8))) {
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
                }
            }
        } catch (PoolExhaustedException e) {
            if (!headersSent) respond(ex, 429, e.getMessage());
        } catch (Exception e) {
            if (!headersSent) respond(ex, 500, e.toString());
        }
    }

    private static void handleExec(HttpExchange ex) throws IOException {
        try {
            String body = readAllUtf8(ex.getRequestBody());
            String jdbcUrl = jsonStr(body, "jdbcUrl");
            String driverClass = jsonStr(body, "driverClass");
            String user = jsonStr(body, "username");
            String pass = jsonStr(body, "password");
            List<String> sqls = jsonStringArray(body, "sqls");

            try (PooledConnection lease = pool.borrow(jdbcUrl, driverClass, user, pass);
                 Statement st = lease.conn().createStatement()) {
                for (String s : sqls) {
                    if (!isBlank(s)) {
                        st.execute(s);
                    }
                }
            }
            respond(ex, 200, "{\"ok\":true}");
        } catch (PoolExhaustedException e) {
            respond(ex, 429, e.getMessage());
        } catch (Exception e) {
            respond(ex, 500, e.toString());
        }
    }

    private static void handleWrite(HttpExchange ex) throws IOException {
        try {
            String body = readAllUtf8(ex.getRequestBody());
            String jdbcUrl = jsonStr(body, "jdbcUrl");
            String driverClass = jsonStr(body, "driverClass");
            String user = jsonStr(body, "username");
            String pass = jsonStr(body, "password");
            String table = jsonStr(body, "table");
            List<String> cols = jsonStringArray(body, "columns");

            String placeholders = String.join(",", Collections.nCopies(cols.size(), "?"));
            String sql = "INSERT INTO " + table + " (" + String.join(",", cols) + ") VALUES (" + placeholders + ")";
            List<List<Object>> rows = parseRows(body);

            try (PooledConnection lease = pool.borrow(jdbcUrl, driverClass, user, pass)) {
                Connection conn = lease.conn();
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
                    try {
                        conn.rollback();
                    } catch (SQLException ignored) {
                        lease.markBroken();
                    }
                    throw e;
                } finally {
                    try {
                        conn.setAutoCommit(true);
                    } catch (SQLException ignored) {
                        lease.markBroken();
                    }
                }
            }
            respond(ex, 200, "{\"written\":" + rows.size() + "}");
        } catch (PoolExhaustedException e) {
            respond(ex, 429, e.getMessage());
        } catch (Exception e) {
            respond(ex, 500, e.toString());
        }
    }

    // ---- Zero-dependency per-datasource bounded JDBC connection pool ----

    private static final class PoolExhaustedException extends RuntimeException {
        PoolExhaustedException(String msg) { super(msg); }
    }

    private static final class PoolKey {
        final String jdbcUrl;
        final String driverClass;
        final String username;

        PoolKey(String jdbcUrl, String driverClass, String username) {
            this.jdbcUrl = jdbcUrl;
            this.driverClass = driverClass;
            this.username = username;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (!(o instanceof PoolKey)) return false;
            PoolKey that = (PoolKey) o;
            return Objects.equals(jdbcUrl, that.jdbcUrl)
                    && Objects.equals(driverClass, that.driverClass)
                    && Objects.equals(username, that.username);
        }

        @Override
        public int hashCode() {
            return Objects.hash(jdbcUrl, driverClass, username);
        }
    }

    private static final class IdleEntry {
        final Connection conn;
        final long returnedAtNanos;

        IdleEntry(Connection conn) {
            this.conn = conn;
            this.returnedAtNanos = System.nanoTime();
        }
    }

    private static final class SubPool {
        final Semaphore permits;
        final ConcurrentLinkedDeque<IdleEntry> idle = new ConcurrentLinkedDeque<>();

        SubPool(int maxSize) {
            this.permits = new Semaphore(maxSize, true);
        }
    }

    private static final class PooledConnection implements AutoCloseable {
        private final BoundedJdbcPool owner;
        private final PoolKey key;
        private final SubPool sub;
        private final Connection conn;
        private boolean broken;
        private boolean closed;

        PooledConnection(BoundedJdbcPool owner, PoolKey key, SubPool sub, Connection conn) {
            this.owner = owner;
            this.key = key;
            this.sub = sub;
            this.conn = conn;
        }

        Connection conn() { return conn; }

        void markBroken() { this.broken = true; }

        @Override
        public void close() {
            if (closed) return;
            closed = true;
            owner.release(key, sub, conn, broken);
        }
    }

    private static final class BoundedJdbcPool {
        final int maxPoolSize;
        final int maxTotalConns;
        final long acquireTimeoutMs;
        final long idleTimeoutNanos;
        private final Semaphore globalPermits;
        private final ConcurrentHashMap<PoolKey, SubPool> pools = new ConcurrentHashMap<>();
        private final AtomicInteger activeConns = new AtomicInteger(0);

        BoundedJdbcPool(int maxPoolSize, int maxTotalConns, long acquireTimeoutMs, long idleTimeoutSec) {
            this.maxPoolSize = Math.max(1, maxPoolSize);
            this.maxTotalConns = Math.max(this.maxPoolSize, maxTotalConns);
            this.acquireTimeoutMs = Math.max(100, acquireTimeoutMs);
            this.idleTimeoutNanos = TimeUnit.SECONDS.toNanos(Math.max(10, idleTimeoutSec));
            this.globalPermits = new Semaphore(this.maxTotalConns, true);
        }

        PooledConnection borrow(String jdbcUrl, String driverClass, String user, String pass) throws Exception {
            PoolKey key = new PoolKey(
                    Objects.toString(jdbcUrl, ""),
                    Objects.toString(driverClass, ""),
                    Objects.toString(user, ""));
            SubPool sub = pools.computeIfAbsent(key, k -> new SubPool(maxPoolSize));

            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(acquireTimeoutMs);
            if (!globalPermits.tryAcquire(acquireTimeoutMs, TimeUnit.MILLISECONDS)) {
                throw new PoolExhaustedException("global JDBC connection pool exhausted (maxTotalConns=" + maxTotalConns + ")");
            }
            boolean gotSub = false;
            try {
                long remMs = Math.max(1, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime()));
                if (!sub.permits.tryAcquire(remMs, TimeUnit.MILLISECONDS)) {
                    throw new PoolExhaustedException("datasource JDBC connection pool exhausted (maxPoolSize=" + maxPoolSize + ")");
                }
                gotSub = true;

                Connection conn = takeValidIdle(sub);
                if (conn == null) {
                    ensureDriverLoaded(driverClass);
                    conn = DriverManager.getConnection(jdbcUrl, user, pass);
                }
                activeConns.incrementAndGet();
                return new PooledConnection(this, key, sub, conn);
            } catch (Exception e) {
                if (gotSub) sub.permits.release();
                globalPermits.release();
                throw e;
            }
        }

        private Connection takeValidIdle(SubPool sub) {
            long now = System.nanoTime();
            long validateAfterNanos = TimeUnit.SECONDS.toNanos(30);
            IdleEntry entry;
            while ((entry = sub.idle.pollFirst()) != null) {
                Connection c = entry.conn;
                try {
                    if (c.isClosed()) {
                        continue;
                    }
                    if ((now - entry.returnedAtNanos) > idleTimeoutNanos) {
                        closeQuietly(c);
                        continue;
                    }
                    if ((now - entry.returnedAtNanos) > validateAfterNanos && !c.isValid(2)) {
                        closeQuietly(c);
                        continue;
                    }
                    return c;
                } catch (SQLException ignored) {
                    closeQuietly(c);
                }
            }
            return null;
        }

        void release(PoolKey key, SubPool sub, Connection conn, boolean broken) {
            try {
                boolean reusable = !broken;
                if (reusable) {
                    try {
                        reusable = !conn.isClosed() && conn.getAutoCommit();
                    } catch (SQLException ignored) {
                        reusable = false;
                    }
                }
                if (reusable && sub.idle.size() < maxPoolSize) {
                    sub.idle.offerFirst(new IdleEntry(conn));
                } else {
                    closeQuietly(conn);
                }
            } finally {
                activeConns.decrementAndGet();
                sub.permits.release();
                globalPermits.release();
            }
        }

        void evictIdle() {
            long now = System.nanoTime();
            for (SubPool sub : pools.values()) {
                IdleEntry tail;
                while ((tail = sub.idle.peekLast()) != null && (now - tail.returnedAtNanos) > idleTimeoutNanos) {
                    if (sub.idle.remove(tail)) {
                        closeQuietly(tail.conn);
                    }
                }
            }
        }

        void closeAll() {
            for (SubPool sub : pools.values()) {
                IdleEntry entry;
                while ((entry = sub.idle.pollFirst()) != null) {
                    closeQuietly(entry.conn);
                }
            }
            pools.clear();
        }

        int activeCount() { return activeConns.get(); }

        int idleCount() {
            int total = 0;
            for (SubPool sub : pools.values()) {
                total += sub.idle.size();
            }
            return total;
        }

        int poolCount() { return pools.size(); }

        private static void closeQuietly(Connection c) {
            if (c != null) {
                try { c.close(); } catch (SQLException ignored) { }
            }
        }
    }

    private static String mapSqlType(int sqlType) {
        switch (sqlType) {
            case Types.TINYINT:
            case Types.SMALLINT:
            case Types.INTEGER:
            case Types.BIGINT:
                return "long";
            case Types.FLOAT:
            case Types.REAL:
            case Types.DOUBLE:
                return "double";
            case Types.BOOLEAN:
            case Types.BIT:
                return "bool";
            case Types.DATE:
                return "date";
            case Types.TIMESTAMP:
                return "timestamp";
            case Types.TIMESTAMP_WITH_TIMEZONE:
                return "timestamptz";
            case Types.BINARY:
            case Types.VARBINARY:
            case Types.LONGVARBINARY:
            case Types.BLOB:
                return "bytes";
            default:
                return "string";
        }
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
                case '"':
                    sb.append("\\\"");
                    break;
                case '\\':
                    sb.append("\\\\");
                    break;
                case '\n':
                    sb.append("\\n");
                    break;
                case '\r':
                    sb.append("\\r");
                    break;
                case '\t':
                    sb.append("\\t");
                    break;
                default:
                    sb.append(c);
                    break;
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

    private static int jsonInt(String json, String key, int defVal) {
        String needle = "\"" + key + "\"";
        int idx = json.indexOf(needle);
        if (idx < 0) return defVal;
        int colon = json.indexOf(':', idx + needle.length());
        if (colon < 0) return defVal;
        int i = colon + 1;
        while (i < json.length() && Character.isWhitespace(json.charAt(i))) i++;
        int start = i;
        if (i < json.length() && json.charAt(i) == '-') i++;
        while (i < json.length() && Character.isDigit(json.charAt(i))) i++;
        if (i == start) return defVal;
        try {
            return Integer.parseInt(json.substring(start, i));
        } catch (NumberFormatException e) {
            return defVal;
        }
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

    private static final class DriverShim implements Driver {
        private final Driver delegate;

        DriverShim(Driver delegate) {
            this.delegate = delegate;
        }

        @Override public Connection connect(String u, Properties p) throws SQLException { return delegate.connect(u, p); }
        @Override public boolean acceptsURL(String u) throws SQLException { return delegate.acceptsURL(u); }
        @Override public DriverPropertyInfo[] getPropertyInfo(String u, Properties p) throws SQLException { return delegate.getPropertyInfo(u, p); }
        @Override public int getMajorVersion() { return delegate.getMajorVersion(); }
        @Override public int getMinorVersion() { return delegate.getMinorVersion(); }
        @Override public boolean jdbcCompliant() { return delegate.jdbcCompliant(); }
        @Override public Logger getParentLogger() throws SQLFeatureNotSupportedException { return delegate.getParentLogger(); }
    }
}
