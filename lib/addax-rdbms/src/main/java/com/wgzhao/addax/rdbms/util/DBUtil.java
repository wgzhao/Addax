/*
 *
 *  * Licensed to the Apache Software Foundation (ASF) under one
 *  * or more contributor license agreements.  See the NOTICE file
 *  * distributed with this work for additional information
 *  * regarding copyright ownership.  The ASF licenses this file
 *  * to you under the Apache License, Version 2.0 (the
 *  * "License"); you may not use this file except in compliance
 *  * with the License.  You may obtain a copy of the License at
 *  *
 *  *   http://www.apache.org/licenses/LICENSE-2.0
 *  *
 *  * Unless required by applicable law or agreed to in writing,
 *  * software distributed under the License is distributed on an
 *  * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  * KIND, either express or implied.  See the License for the
 *  * specific language governing permissions and limitations
 *  * under the License.
 *
 */

package com.wgzhao.addax.rdbms.util;

import com.alibaba.druid.DbType;
import com.alibaba.druid.sql.parser.SQLParserUtils;
import com.alibaba.druid.sql.parser.SQLStatementParser;
import com.wgzhao.addax.core.base.Key;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.util.Configuration;
import com.wgzhao.addax.core.util.RetryUtil;
import org.apache.commons.dbcp2.BasicDataSource;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.wgzhao.addax.core.spi.ErrorCode.CONFIG_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.CONNECT_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.EXECUTE_FAIL;
import static com.wgzhao.addax.core.spi.ErrorCode.RUNTIME_ERROR;

/**
 * Utility class for database operations, including connection management, SQL validation,
 * privilege checks, and result set handling.
 */
public final class DBUtil
{
    private static final Logger LOG = LoggerFactory.getLogger(DBUtil.class);
    // default statement/login timeout in seconds; 3600 was the historical documented default
    private static final int DEFAULT_QUERY_TIMEOUT_SEC = 3600;
    // how long a pool borrow may wait for a free connection before failing (milliseconds)
    private static final long POOL_BORROW_TIMEOUT_MS = 30_000L;
    // how long a borrowed connection may take to validate itself (seconds)
    private static final int VALIDATION_TIMEOUT_SEC = 30;

    private static final Map<String, BasicDataSource> DS_CACHE = new ConcurrentHashMap<>();
    private static final AtomicBoolean SHUTDOWN_HOOK_REGISTERED = new AtomicBoolean(false);

    private DBUtil()
    {
        // Private constructor to prevent instantiation
    }

    /**
     * Validates JDBC URL connectivity with retry mechanism.
     *
     * @param dataBaseType The database type
     * @param driverClassName The configured driver class, or null to use the type's built-in driver
     * @param jdbcUrl The JDBC URL to validate
     * @param username Database username
     * @param password Database password
     * @param preSql List of pre-SQL statements to execute during validation
     * @throws AddaxException if connection validation fails after retries
     */
    public static void validJdbcUrl(DataBaseType dataBaseType, String driverClassName, String jdbcUrl, String username, String password, List<String> preSql)
    {
        try {
            RetryUtil.executeWithRetry(() -> {
                testConnWithoutRetry(dataBaseType, driverClassName, jdbcUrl, username, password, preSql);
                return null;
            }, 3, 1000L, true);
        }
        catch (Exception e) {
            throw AddaxException.asAddaxException(CONNECT_ERROR,
                    "Failed to connect the database server using " + jdbcUrl, e);
        }
    }

    /**
     * Validates JDBC URL connectivity without retry mechanism.
     *
     * @param dataBaseType The database type
     * @param driverClassName The configured driver class, or null to use the type's built-in driver
     * @param jdbcUrl The JDBC URL to validate
     * @param username Database username
     * @param password Database password
     * @param preSql List of pre-SQL statements to execute during validation
     * @throws AddaxException if connection validation fails
     */
    public static void validJdbcUrlWithoutRetry(DataBaseType dataBaseType, String driverClassName, String jdbcUrl, String username, String password, List<String> preSql)
    {
        try {
            testConnWithoutRetry(dataBaseType, driverClassName, jdbcUrl, username, password, preSql);
        }
        catch (Exception e) {
            throw AddaxException.asAddaxException(
                    CONNECT_ERROR, "Failed to connect the server using jdbcUrl " + jdbcUrl, e);
        }
    }

    /**
     * Checks if the specified user has INSERT privileges on the given tables.
     *
     * @param dataBaseType The database type
     * @param driverClassName The configured driver class, or null to use the type's built-in driver
     * @param jdbcURL The JDBC URL for connection
     * @param userName Database username
     * @param password Database password
     * @param tableList List of table names to check privileges for
     * @return true if user has INSERT privilege on all tables, false otherwise
     */
    public static boolean checkInsertPrivilege(DataBaseType dataBaseType, String driverClassName, String jdbcURL, String userName, String password, List<String> tableList)
    {
        try (Connection connection = getConnection(dataBaseType, driverClassName, jdbcURL, userName, password)) {
            String insertTemplate = "INSERT INTO %s (SELECT * FROM %s WHERE 1 = 2)";

            boolean hasInsertPrivilege = true;

            for (String tableName : tableList) {
                String checkInsertPrivilegeSql = String.format(insertTemplate, tableName, tableName);
                try (Statement insertStmt = connection.createStatement()) {
                    insertStmt.execute(checkInsertPrivilegeSql);
                }
                catch (Exception e) {
                    hasInsertPrivilege = false;
                    LOG.warn("Failed to insert into table [{}] with user [{}]: {}.", tableName, userName, e.getMessage());
                }
            }

            return hasInsertPrivilege;
        }
        catch (SQLException e) {
            LOG.error("Error checking insert privilege", e);
            return false;
        }
    }

    /**
     * Checks if the specified user has DELETE privileges on the given tables.
     *
     * @param dataBaseType The database type
     * @param driverClassName The configured driver class, or null to use the type's built-in driver
     * @param jdbcURL The JDBC URL for connection
     * @param userName Database username
     * @param password Database password
     * @param tableList List of table names to check privileges for
     * @return true if user has DELETE privilege on all tables, false otherwise
     */
    public static boolean checkDeletePrivilege(DataBaseType dataBaseType, String driverClassName, String jdbcURL, String userName, String password, List<String> tableList)
    {
        try (Connection connection = getConnection(dataBaseType, driverClassName, jdbcURL, userName, password)) {
            String deleteTemplate = "DELETE FROM %s WHERE 1 = 2";

            boolean hasDeletePrivilege = true;

            for (String tableName : tableList) {
                String checkDeletePrivilegeSQL = String.format(deleteTemplate, tableName);
                try (Statement deleteStmt = connection.createStatement()) {
                    deleteStmt.execute(checkDeletePrivilegeSQL);
                }
                catch (Exception e) {
                    hasDeletePrivilege = false;
                    LOG.warn("Failed to delete from table [{}] with user [{}]: {}.", tableName, userName, e.getMessage());
                }
            }

            return hasDeletePrivilege;
        }
        catch (SQLException e) {
            LOG.error("Error checking delete privilege", e);
            return false;
        }
    }

    /**
     * Determines if DELETE privilege check is needed by examining pre/post SQL statements.
     *
     * @param originalConfig The configuration containing pre/post SQL statements
     * @return true if any SQL statement contains DELETE operations, false otherwise
     */
    public static boolean needCheckDeletePrivilege(Configuration originalConfig)
    {
        return hasDeleteSql(originalConfig.getList(Key.PRE_SQL, String.class))
                || hasDeleteSql(originalConfig.getList(Key.POST_SQL, String.class));
    }

    private static boolean hasDeleteSql(List<String> sqls)
    {
        if (sqls == null || sqls.isEmpty()) {
            return false;
        }
        for (String sql : sqls) {
            if (StringUtils.isNotBlank(sql) && StringUtils.startsWithIgnoreCase(sql.trim(), "DELETE")) {
                return true;
            }
        }
        return false;
    }

    /**
     * Get a pooled JDBC connection with the default timeout.
     * <p>
     * The datasource is cached per driver/URL/user/password; the pool is created on first use
     * and its connections are closed when the JVM shuts down. Borrows are bounded by the pool's
     * maxWaitMillis so an exhausted pool fails fast instead of hanging forever.
     * </p>
     *
     * @param dataBaseType Database type
     * @param driverClassName The configured driver class, or null to use the type's built-in driver
     * @param jdbcUrl JDBC URL for connection
     * @param username Username for login
     * @param password Password to use when connecting to server
     * @return Connection instance
     * @throws RdbmsException if connection fails
     */
    public static Connection getConnection(DataBaseType dataBaseType, String driverClassName, String jdbcUrl, String username, String password)
    {
        return getConnection(dataBaseType, driverClassName, jdbcUrl, username, password, DEFAULT_QUERY_TIMEOUT_SEC);
    }

    /**
     * Get a pooled JDBC connection with the specified query timeout.
     *
     * @param dataBaseType Database type
     * @param driverClassName The configured driver class, or null to use the type's built-in driver
     * @param jdbcUrl JDBC URL for connection
     * @param username Username for login
     * @param password Password to use when connecting to server
     * @param timeoutSeconds Statement/login timeout in seconds
     * @return Connection instance
     * @throws RdbmsException if connection fails
     */
    public static Connection getConnection(DataBaseType dataBaseType, String driverClassName, String jdbcUrl, String username, String password, int timeoutSeconds)
    {
        try {
            if (jdbcUrl == null) {
                throw new IllegalArgumentException("jdbcUrl must not be null");
            }
            // Use shared cached datasource
            BasicDataSource ds = getOrCreateDataSource(dataBaseType, driverClassName, jdbcUrl, username, password, timeoutSeconds);
            return ds.getConnection();
        }
        catch (Exception e) {
            throw RdbmsException.asConnException(e, jdbcUrl);
        }
    }

    /**
     * Get a pooled JDBC connection with the default timeout.
     * <p>
     * Kept for compatibility; identical to {@link #getConnection(DataBaseType, String, String, String, String)}.
     * </p>
     *
     * @param dataBaseType The database type
     * @param driverClassName The configured driver class, or null to use the type's built-in driver
     * @param jdbcUrl JDBC URL for connection
     * @param username Username for login
     * @param password Password to use when connecting to server
     * @return Connection instance
     * @throws RdbmsException if connection fails
     */
    public static Connection getConnectionWithoutRetry(DataBaseType dataBaseType, String driverClassName, String jdbcUrl, String username, String password)
    {
        return getConnectionWithoutRetry(dataBaseType, driverClassName, jdbcUrl, username, password, DEFAULT_QUERY_TIMEOUT_SEC);
    }

    /**
     * Get a pooled JDBC connection with the specified query timeout.
     *
     * @param dataBaseType The database type
     * @param driverClassName The configured driver class, or null to use the type's built-in driver
     * @param jdbcUrl JDBC URL for connection
     * @param username Username for login
     * @param password Password to use when connecting to server
     * @param timeoutSeconds Statement/login timeout in seconds
     * @return Connection instance
     * @throws RdbmsException if connection fails
     */
    public static Connection getConnectionWithoutRetry(DataBaseType dataBaseType, String driverClassName, String jdbcUrl, String username, String password, int timeoutSeconds)
    {
        return DBUtil.getConnection(dataBaseType, driverClassName, jdbcUrl, username, password, timeoutSeconds);
    }

    /**
     * A wrapper method to execute SELECT-like SQL statements with default query timeout.
     *
     * @param conn Database connection
     * @param sql SQL statement to be executed
     * @param fetchSize Fetch size for each batch
     * @return A {@link ResultSet} containing query results
     * @throws SQLException if SQL execution fails
     */
    public static ResultSet query(Connection conn, String sql, int fetchSize)
            throws SQLException
    {
        return query(conn, sql, fetchSize, DEFAULT_QUERY_TIMEOUT_SEC);
    }

    /**
     * A wrapper method to execute SELECT-like SQL statements with configurable query timeout.
     *
     * @param conn Database connection
     * @param sql SQL statement to be executed
     * @param fetchSize Fetch size for each batch
     * @param queryTimeout Query timeout in seconds
     * @return A {@link ResultSet} containing query results
     * @throws SQLException if SQL execution fails
     */
    public static ResultSet query(Connection conn, String sql, int fetchSize, int queryTimeout)
            throws SQLException
    {
        // Make sure autocommit is off
        try {
            conn.setAutoCommit(false);
        }
        catch (SQLFeatureNotSupportedException ignore) {
            LOG.warn("The current database does not support AUTO_COMMIT property");
        }

        // Using try-with-resources for Statement would close it, but we need to return ResultSet
        Statement stmt;
        try {
            stmt = conn.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY); //NOSONAR
        }
        catch (SQLException ignore) {
            // Some databases do not support TYPE_FORWARD_ONLY/CONCUR_READ_ONLY
            LOG.warn("The current database does not support TYPE_FORWARD_ONLY/CONCUR_READ_ONLY");
            stmt = conn.createStatement(); //NOSONAR
        }
        try {
            stmt.setFetchSize(fetchSize);
            stmt.setQueryTimeout(queryTimeout);
            return stmt.executeQuery(sql);
        }
        catch (Throwable t) {
            closeDBResources(null, stmt, null);
            throw t;
        }
    }

    /**
     * Safely close database resources (ResultSet, Statement, Connection).
     * Handles null values and suppresses SQLExceptions during cleanup.
     *
     * @param rs ResultSet to close (can be null)
     * @param stmt Statement to close (can be null)
     * @param conn Connection to close (can be null)
     */
    public static void closeDBResources(ResultSet rs, Statement stmt, Connection conn)
    {
        Statement stmtToClose = stmt;
        if (rs != null) {
            try {
                // Try to capture the statement from the ResultSet if no explicit statement is provided
                if (stmtToClose == null) {
                    try {
                        stmtToClose = rs.getStatement();
                    }
                    catch (SQLException ignored) {
                        // ignore, we may not be able to get the statement
                    }
                }
                rs.close();
            }
            catch (SQLException ignored) {
                // Exception ignored during cleanup
            }
        }

        if (stmtToClose != null) {
            try {
                stmtToClose.close();
            }
            catch (SQLException ignored) {
                // Exception ignored during cleanup
            }
        }

        if (conn != null) {
            try {
                conn.close();
            }
            catch (SQLException ignored) {
                // Exception ignored during cleanup
            }
        }
    }

    /**
     * Convenience method to close Statement and Connection resources.
     *
     * @param stmt Statement to close (can be null)
     * @param conn Connection to close (can be null)
     */
    public static void closeDBResources(Statement stmt, Connection conn)
    {
        closeDBResources(null, stmt, conn);
    }

    /**
     * Returns the column names of a table.
     *
     * @param dataBaseType the database type
     * @param driverClassName the configured driver class, or null to use the type's built-in driver
     * @param jdbcUrl the JDBC URL to connect with
     * @param user the database user name
     * @param pass the database password
     * @param tableName the table to inspect
     * @return the column names of the table
     */
    public static List<String> getTableColumns(DataBaseType dataBaseType, String driverClassName, String jdbcUrl, String user, String pass, String tableName)
    {
        try (Connection conn = getConnection(dataBaseType, driverClassName, jdbcUrl, user, pass)) {
            return getTableColumnsByConn(conn, tableName, dataBaseType);
        }
        catch (SQLException e) {
            throw AddaxException.asAddaxException(CONNECT_ERROR, "Failed to get table columns", e);
        }
    }

    /**
     * Retrieves column names for a table using an existing connection.
     *
     * @param conn Database connection
     * @param tableName Name of the table to query
     * @return List of column names in the table
     */
    public static List<String> getTableColumnsByConn(Connection conn, String tableName, DataBaseType dataBaseType)
    {
        List<Map<String, Object>> rsMetaData = getColumnMetaData(conn, tableName, "*");

        // Using Stream API to transform metadata to column names
        return rsMetaData.stream()
                .skip(1) // Skip the first null element
                .map(map ->  dataBaseType.quoteColumnName(map.get("name").toString(), true))
                .toList();
    }

    /**
     * Retrieves detailed column metadata for a table.
     *
     * @param conn Database connection
     * @param tableName The table name
     * @param column The column specification (use "*" for all columns)
     * @return List of maps containing column metadata (name, type, label, typeName, precision, scale)
     * @throws AddaxException if metadata retrieval fails
     */
    public static List<Map<String, Object>> getColumnMetaData(Connection conn, String tableName, String column)
    {
        try (Statement statement = conn.createStatement();
                ResultSet rs = statement.executeQuery(buildColumnProbeSql(conn, tableName, column))) {
            ResultSetMetaData metaData = rs.getMetaData();
            int columnCount = metaData.getColumnCount();
            List<Map<String, Object>> result = new ArrayList<>(columnCount + 1);
            // Skip index 0, compliant with JDBC ResultSet and ResultSetMetaData
            result.add(null);
            for (int i = 1; i <= columnCount; i++) {
                Map<String, Object> map = new HashMap<>(8);
                map.put("name", metaData.getColumnName(i));
                map.put("type", metaData.getColumnType(i));
                map.put("label", metaData.getColumnLabel(i));
                map.put("typeName", metaData.getColumnTypeName(i));
                map.put("precision", metaData.getPrecision(i));
                map.put("scale", metaData.getScale(i));
                result.add(map);
            }

            return result;
        }
        catch (SQLException e) {
            throw AddaxException.asAddaxException(EXECUTE_FAIL, "Failed to obtain the fields of table " + tableName, e);
        }
    }

    /**
     * Builds a zero-row query used only to read column metadata. It never scans rows.
     */
    private static String buildColumnProbeSql(Connection conn, String tableName, String column)
            throws SQLException
    {
        // TDengine does not support the "1=2" clause
        return isTdengineConnection(conn)
                ? "SELECT " + column + " FROM " + tableName + " LIMIT 0"
                : "SELECT " + column + " FROM " + tableName + " WHERE 1 = 2";
    }

    /**
     * Reads the JDBC nullability of a column without scanning any row.
     * A NOT NULL column lets the split phase skip the NULL split key lookup entirely.
     *
     * @param conn Database connection
     * @param tableName The table name
     * @param column The column name, already quoted for the target database
     * @return {@link ResultSetMetaData#columnNoNulls}, {@link ResultSetMetaData#columnNullable}
     * or {@link ResultSetMetaData#columnNullableUnknown} when the driver cannot tell
     */
    public static int getColumnNullable(Connection conn, String tableName, String column)
    {
        try (Statement statement = conn.createStatement();
                ResultSet rs = statement.executeQuery(buildColumnProbeSql(conn, tableName, column))) {
            return rs.getMetaData().isNullable(1);
        }
        catch (SQLException e) {
            // Unknown nullability is safe: the caller falls back to checking the data.
            LOG.warn("Failed to determine nullability of column [{}] in table [{}], treating it as nullable.",
                    column, tableName, e);
            return ResultSetMetaData.columnNullableUnknown;
        }
    }

    /**
     * Tests database connection and executes pre-SQL statements without retry mechanism.
     *
     * @param dataBaseType Database type
     * @param driverClassName The configured driver class, or null to use the type's built-in driver
     * @param url JDBC URL
     * @param user Database username
     * @param pass Database password
     * @param preSql List of pre-SQL statements to execute
     * @throws AddaxException if connection test fails
     */
    public static void testConnWithoutRetry(DataBaseType dataBaseType, String driverClassName, String url, String user, String pass, List<String> preSql)
    {
        try (Connection connection = getConnection(dataBaseType, driverClassName, url, user, pass)) {
            if (preSql != null && !preSql.isEmpty()) {
                for (String pre : preSql) {
                    if (!doPreCheck(connection, pre)) {
                        LOG.warn("Failed to doPreCheck.");
                    }
                }
            }
        }
        catch (SQLException e) {
            throw AddaxException.asAddaxException(CONNECT_ERROR, "Failed to test connection", e);
        }
    }

    /**
     * Executes a SQL query and returns the ResultSet.
     *
     * @param conn Database connection
     * @param sql SQL statement to execute
     * @return ResultSet if query returns results, null otherwise
     * @throws SQLException if SQL execution fails
     */
    public static ResultSet query(Connection conn, String sql)
            throws SQLException
    {
        // Create the statement and return its ResultSet without closing the statement here.
        // Callers are expected to close the ResultSet and the Statement (or use closeDBResources)
        // to avoid closing the Statement before the ResultSet is consumed.
        Statement stmt = conn.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY); //NOSONAR
        try {
            stmt.setQueryTimeout(DEFAULT_QUERY_TIMEOUT_SEC);
            if (stmt.execute(sql)) {
                return stmt.getResultSet();
            }
            // no ResultSet produced, close the statement immediately
            closeDBResources(null, stmt, null);
            return null;
        }
        catch (Throwable t) {
            closeDBResources(null, stmt, null);
            throw t;
        }
    }

    /**
     * Executes a pre-check SQL statement and validates the result.
     *
     * @param conn Database connection
     * @param pre Pre-check SQL statement
     * @return true if pre-check passes (result is 0), false otherwise
     */
    private static boolean doPreCheck(Connection conn, String pre)
    {
        ResultSet rs = null;
        try {
            rs = query(conn, pre);
            if (rs == null) {
                LOG.warn("Pre-check SQL [{}] returned no ResultSet.", pre);
                return false;
            }
            int checkResult = -1;
            if (DBUtil.asyncResultSetNext(rs)) {
                Object obj = rs.getObject(1);
                if (obj instanceof Number) {
                    checkResult = ((Number) obj).intValue();
                }
                else if (obj != null) {
                    try {
                        checkResult = Integer.parseInt(obj.toString());
                    }
                    catch (NumberFormatException ignored) {
                        // leave checkResult as -1
                    }
                }
                if (DBUtil.asyncResultSetNext(rs)) {
                    LOG.warn("Failed to pre-check with [{}]. It should return 0.", pre);
                    return false;
                }
            }
            return checkResult == 0;
        }
        catch (Exception e) {
            LOG.warn("Failed to pre-check with [{}], errorMessage: [{}].", pre, e.getMessage());
            return false;
        }
        finally {
            DBUtil.closeDBResources(rs, null, null);
        }
    }

    /**
     * Handles session configuration for different database types.
     * Currently, supports Oracle, MySQL, and SQLServer session configurations.
     *
     * @param conn Database connection
     * @param config Configuration containing session settings
     * @param databaseType Database type
     * @param message Context message for logging
     */
    public static void dealWithSessionConfig(Connection conn, Configuration config, DataBaseType databaseType, String message)
    {
        switch (databaseType) {
            case Oracle, MySql, SQLServer -> {
                List<String> sessionConfig = config.getList(Key.SESSION, new ArrayList<>(), String.class);
                DBUtil.doDealWithSessionConfig(conn, sessionConfig, message);
            }
            default -> { /* No action needed */ }
        }
    }

    /**
     * Executes a list of session configuration SQL statements.
     *
     * @param conn Database connection
     * @param sessions List of session configuration SQL statements
     * @param message Context message for logging
     */
    private static void doDealWithSessionConfig(Connection conn, List<String> sessions, String message)
    {
        if (null == sessions || sessions.isEmpty()) {
            return;
        }

        try (Statement stmt = conn.createStatement()) {
            for (String sessionSql : sessions) {
                LOG.info("Executing SQL:[{}]", sessionSql);
                try {
                    stmt.execute(sessionSql);
                }
                catch (SQLException e) {
                    throw AddaxException.asAddaxException(CONFIG_ERROR, "Failed to set session with " + message, e);
                }
            }
        }
        catch (SQLException e) {
            throw AddaxException.asAddaxException(CONFIG_ERROR, "Failed to create statement for session config with " + message, e);
        }
    }

    /**
     * Validates SQL syntax using Druid SQL parser.
     *
     * @param sql SQL statement to validate
     * @param dataBaseType Database type for parser selection
     */
    public static void sqlValid(String sql, DataBaseType dataBaseType)
    {
        // createSQLStatementParser(String, String) falls back to DbType.valueOf, which throws for
        // any dialect Druid does not know; resolving with DbType.of first keeps unknown dialects
        // parseable instead of aborting the whole job
        DbType dbType = DbType.of(dataBaseType.getTypeName());
        SQLStatementParser statementParser =
                SQLParserUtils.createSQLStatementParser(sql, dbType == null ? DbType.other : dbType);
        statementParser.parseStatementList();
    }

    /**
     * Whether the given connection is served by a TDengine driver.
     * getDriverName() reports a display name such as "TSDB JDBC Driver", not the class
     * name, so detection also covers the class names of the native and RESTful taos
     * drivers and the connection implementation class.
     */
    private static boolean isTdengineConnection(Connection conn)
            throws SQLException
    {
        String driverName = conn.getMetaData().getDriverName();
        String driverNameLower = driverName == null ? "" : driverName.toLowerCase();
        return "com.taosdata.jdbc.TSDBDriver".equals(driverName)
                || "com.taosdata.jdbc.rs.RestfulDriver".equals(driverName)
                || driverNameLower.contains("taos")
                || driverNameLower.contains("tdengine")
                || conn.getClass().getName().startsWith("com.taosdata");
    }

    /**
     * Asynchronously advances ResultSet to next row with default timeout.
     * This method is designed for metadata queries, not for data reading.
     *
     * @param resultSet ResultSet to advance
     * @return true if there is a next row, false otherwise
     */
    public static boolean asyncResultSetNext(ResultSet resultSet)
    {
        try {
            return resultSet.next();
        }
        catch (SQLException e) {
            throw AddaxException.asAddaxException(RUNTIME_ERROR, "Failed to advance ResultSet.", e);
        }
    }

    /**
     * Loads database driver classes from plugin configuration.
     *
     * @param pluginType Type of plugin ("reader" or "writer")
     * @param pluginName Name of the plugin
     */
    public static void loadDriverClass(String pluginType, String pluginName)
    {
        try {
            String pluginJsonPath = String.join(File.separator,
                    System.getProperty("addax.home"),
                    "plugin",
                    pluginType,
                    pluginName + pluginType,
                    "plugin.json");

            Configuration configuration = Configuration.from(new File(pluginJsonPath));
            List<String> drivers = configuration.getList("drivers", String.class);
            if (drivers == null || drivers.isEmpty()) {
                return;
            }

            // Load drivers sequentially to avoid potential class loading conflicts
            for (String driver : drivers) {
                try {
                    Class.forName(driver);
                }
                catch (ClassNotFoundException e) {
                    throw new RuntimeException("Driver class not found: " + driver, e);
                }
            }
        }
        catch (RuntimeException e) {
            if (e.getCause() instanceof ClassNotFoundException) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        "Error loading database driver. Please confirm that the libs directory has the driver jar package "
                                + "and the drivers configuration in plugin.json is correct.", e.getCause());
            }
            throw e;
        }
    }

    /**
     * Resolves the JDBC driver class configured for a job and stores it as the internal
     * {@link Key#DRIVER_CLASS} item, so that it survives the removal of {@code connection}
     * during split/prepare and reaches every task without touching shared state.
     * <p>
     * {@code connection.driver} is the canonical key. The legacy top-level {@code driver}
     * is still honored with a deprecation warning and, like before, is moved into
     * {@code connection.driver}; when both are configured, {@code connection.driver} wins
     * and the legacy key is removed. The user-facing keys are resolved on every call, so
     * the internal item can never outrank {@code connection.driver}; it is only returned
     * when neither user-facing key exists (the generic reader's URL guess, for example).
     *
     * @param originalConfig the plugin job configuration (modified in-place)
     * @return the configured driver class, or null when the built-in driver should be used
     */
    public static String resolveDriverClass(Configuration originalConfig)
    {
        Configuration connConf = originalConfig.getConfiguration(Key.CONNECTION);
        String connDriver = connConf == null ? null : connConf.getString(Key.JDBC_DRIVER);
        String legacyDriver = originalConfig.getString(Key.JDBC_DRIVER);

        String driverClass;
        if (StringUtils.isNotBlank(connDriver)) {
            if (StringUtils.isNotBlank(legacyDriver)) {
                if (!connDriver.equals(legacyDriver)) {
                    LOG.warn("Both 'driver' [{}] and 'connection.driver' [{}] are configured, 'connection.driver' takes precedence.",
                            legacyDriver, connDriver);
                }
                originalConfig.remove(Key.JDBC_DRIVER);
            }
            driverClass = connDriver;
        }
        else if (StringUtils.isNotBlank(legacyDriver)) {
            LOG.warn("The top-level 'driver' is deprecated, move it to 'connection.driver'.");
            driverClass = legacyDriver;
            if (connConf != null) {
                // keep the connection.driver contract for outside readers; the internal item
                // below is what actually carries the value past the removal of 'connection'
                originalConfig.set(Key.CONNECTION + "." + Key.JDBC_DRIVER, legacyDriver);
                originalConfig.remove(Key.JDBC_DRIVER);
            }
        }
        else {
            return originalConfig.getString(Key.DRIVER_CLASS);
        }

        if (!driverClass.equals(originalConfig.getString(Key.DRIVER_CLASS))) {
            LOG.warn("Use specified driver class [{}]", driverClass);
            originalConfig.set(Key.DRIVER_CLASS, driverClass);
        }
        return driverClass;
    }

    private static String dsKey(String driver, String url, String user, String password) {
        // the password is part of the key so that a rotated credential no longer
        // silently borrows a connection authenticated with the old one
        return driver + "|" + url + "|" + (user == null ? "" : user) + "|" + (password == null ? "" : password);
    }

    private static BasicDataSource getOrCreateDataSource(DataBaseType dataBaseType, String driverClassName, String jdbcUrl, String username, String password, int timeoutSeconds) {
        String effectiveDriver;
        String effectiveUrl = jdbcUrl;
        if (effectiveUrl != null && effectiveUrl.contains("inceptor2")) {
            LOG.warn("Detected 'inceptor2' in jdbcUrl; replacing with 'hive2' and using HiveDriver.");
            effectiveUrl = effectiveUrl.replace("inceptor2", "hive2");
            effectiveDriver = "org.apache.hive.jdbc.HiveDriver";
        } else if (effectiveUrl != null && effectiveUrl.startsWith("jdbc:hive2")) {
            effectiveDriver = "org.apache.hive.jdbc.HiveDriver";
        } else {
            effectiveDriver = dataBaseType.effectiveDriverClass(driverClassName);
        }
        String key = dsKey(effectiveDriver, effectiveUrl, username, password);
        final String finalUrl = effectiveUrl;
        final String finalDriver = effectiveDriver;
        return DS_CACHE.computeIfAbsent(key, k -> {
            BasicDataSource ds = buildDataSource(dataBaseType, finalDriver, finalUrl, username, password, timeoutSeconds);
            registerShutdownHookOnce();
            return ds;
        });
    }

    private static BasicDataSource buildDataSource(DataBaseType dataBaseType, String driverClassName, String url, String username, String password, int timeoutSeconds) {
        BasicDataSource ds = new BasicDataSource();
        ds.setDriverClassName(driverClassName);
        ds.setUrl(url);
        ds.setUsername(username);
        ds.setPassword(password);
        // Pool config: reader/writer tasks hold a connection for their whole lifetime, so the
        // pool must admit at least the common channel counts; a bounded borrow wait makes an
        // exhausted pool fail fast with a clear error instead of hanging the job forever
        ds.setMinIdle(2);
        ds.setMaxTotal(32);
        ds.setMaxWaitMillis(POOL_BORROW_TIMEOUT_MS);
        ds.setMaxOpenPreparedStatements(200);
        // validate borrowed connections so a database restart does not hand out dead sockets
        ds.setTestOnBorrow(true);
        ds.setValidationQueryTimeout(VALIDATION_TIMEOUT_SEC);
        // Vendor-specific properties
        if (dataBaseType == DataBaseType.Oracle) {
            // oracle.jdbc.ReadTimeout is expressed in milliseconds
            ds.addConnectionProperty("oracle.jdbc.ReadTimeout", String.valueOf(timeoutSeconds * 1000L));
        }
        return ds;
    }

    private static void registerShutdownHookOnce() {
        if (SHUTDOWN_HOOK_REGISTERED.compareAndSet(false, true)) {
            Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                DS_CACHE.values().forEach(d -> {
                    try {
                        d.close();
                    }
                    catch (Exception ignore) {
                        // ignore during JVM shutdown
                    }
                });
            }, "addax-ds-shutdown"));
        }
    }
}
