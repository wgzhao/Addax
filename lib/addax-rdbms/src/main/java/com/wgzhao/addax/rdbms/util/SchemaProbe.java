/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package com.wgzhao.addax.rdbms.util;

import com.wgzhao.addax.core.exception.AddaxException;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

import static com.wgzhao.addax.core.spi.ErrorCode.CONNECT_ERROR;

/**
 * Schema introspection helpers used by the addax gen command and other tools
 * that need to discover tables, primary keys and column metadata at runtime.
 * <p>
 * All methods take a database name (catalog or schema) that is tried as the
 * JDBC catalog first and as the schema second, because drivers disagree on
 * where the database name lives in the metadata model.
 */
public class SchemaProbe
{

    /**
     * Column metadata gathered from JDBC ResultSetMetaData, plus primary key info.
     */
    public static class ColumnInfo
    {
        /** The String. */
        public final String name;
        /** The String. */
        public final String typeName;
        /** The Int. */
        public final int precision;
        /** The Int. */
        public final int scale;
        /** The Boolean. */
        public final boolean primaryKey;

        ColumnInfo(String name, String typeName, int precision, int scale, boolean primaryKey)
        {
            this.name = name;
            this.typeName = typeName;
            this.precision = precision;
            this.scale = scale;
            this.primaryKey = primaryKey;
        }
    }

    private SchemaProbe() {}

    /**
     * Loads the JDBC driver for the given database type so the connection
     * can be established. The driver jar is expected on the runtime classpath.
     */

    private static Connection connect(String jdbcUrl, String username, String password)
            throws SQLException
    {
        return java.sql.DriverManager.getConnection(jdbcUrl, username, password);
    }

    /** Loaddriver. */
    public static void loadDriver(DataBaseType dataBaseType)
    {
        try {
            Class.forName(dataBaseType.getDriverClassName());
        }
        catch (ClassNotFoundException e) {
            throw AddaxException.asAddaxException(CONNECT_ERROR,
                    "Driver class not found: " + dataBaseType.getDriverClassName()
                            + " — the driver jar must be present on the classpath", e);
        }
    }

    /**
     * Lists user tables in the given database. The database name is tried as
     * the JDBC catalog, then as the schema, then in both positions, then as a
     * last resort all tables across schemas (system schemas excluded), because
     * drivers disagree on where the database name lives in the metadata model.
 * @param dataBaseType the database type determining the JDBC driver
 * @param jdbcUrl the JDBC URL to connect with
 * @param username the database user name
 * @param password the database password
 * @param database the database name, tried as catalog and as schema
     * @return the table names found in the database
     */
    public static List<String> listTables(DataBaseType dataBaseType, String jdbcUrl,
            String username, String password, String database)
    {
        loadDriver(dataBaseType);
        // plain DriverManager connection instead of DBUtil's DBCP pool, because DBCP
        // scans every Driver on the classpath and fails on unrelated plugins' drivers
        try (Connection conn = connect(jdbcUrl, username, password)) {
            if (database == null) {
                return listTables(conn, null, null);
            }
            List<String> tables = listTables(conn, database, database);
            if (tables.isEmpty()) {
                tables = listTables(conn, null, database);
            }
            if (tables.isEmpty()) {
                tables = listTables(conn, database, null);
            }
            if (tables.isEmpty()) {
                tables = listTables(conn, null, null);
            }
            return tables;
        }
        catch (SQLException e) {
            throw AddaxException.asAddaxException(CONNECT_ERROR, "Failed to list tables", e);
        }
    }

    /**
     * Returns the primary key columns of a table, ordered by KEY_SEQ.
 * @param dataBaseType the database type determining the JDBC driver
 * @param jdbcUrl the JDBC URL to connect with
 * @param username the database user name
 * @param password the database password
 * @param database the database name
     * @param table the table to inspect
     * @return the primary key column names in KEY_SEQ order
     */
    public static List<String> getPrimaryKeys(DataBaseType dataBaseType, String jdbcUrl,
            String username, String password, String database, String table)
    {
        loadDriver(dataBaseType);
        // plain DriverManager connection instead of DBUtil's DBCP pool, because DBCP
        // scans every Driver on the classpath and fails on unrelated plugins' drivers
        try (Connection conn = connect(jdbcUrl, username, password)) {
            return getPrimaryKeys(conn, database, table);
        }
        catch (SQLException e) {
            throw AddaxException.asAddaxException(CONNECT_ERROR, "Failed to read primary key of table " + table, e);
        }
    }

    /**
     * Returns column metadata for a table, including primary key flags.
 * @param dataBaseType the database type determining the JDBC driver
 * @param jdbcUrl the JDBC URL to connect with
 * @param username the database user name
 * @param password the database password
 * @param database the database name
     * @param table the table to inspect
     * @return column metadata of the table
     */
    public static List<ColumnInfo> getColumns(DataBaseType dataBaseType, String jdbcUrl,
            String username, String password, String database, String table)
    {
        loadDriver(dataBaseType);
        // plain DriverManager connection instead of DBUtil's DBCP pool, because DBCP
        // scans every Driver on the classpath and fails on unrelated plugins' drivers
        try (Connection conn = connect(jdbcUrl, username, password)) {
            return getColumns(conn, database, table);
        }
        catch (SQLException e) {
            throw AddaxException.asAddaxException(CONNECT_ERROR, "Failed to read columns of table " + table, e);
        }
    }

    /**
     * Builds a map of column name to JDBC type name for quick name matching.
     *
     * @param columns the probed column metadata
     * @return a lower-cased column name to JDBC type name map
     */
    public static Map<String, String> columnTypes(List<ColumnInfo> columns)
    {
        Map<String, String> result = new HashMap<>();
        for (ColumnInfo column : columns) {
            result.put(column.name.toLowerCase(), column.typeName);
        }
        return result;
    }

    private static List<String> listTables(Connection conn, String catalog, String schema)
            throws SQLException
    {
        List<String> tables = new ArrayList<>();
        DatabaseMetaData metaData = conn.getMetaData();
        try (ResultSet rs = metaData.getTables(catalog, schema, "%", new String[] {"TABLE"})) {
            while (rs.next()) {
                String schemaName = rs.getString("TABLE_SCHEM");
                // skip system schemas when falling back to a full listing
                if (schema == null && schemaName != null
                        && (schemaName.startsWith("pg_") || "information_schema".equals(schemaName))) {
                    continue;
                }
                tables.add(rs.getString("TABLE_NAME"));
            }
        }
        return tables;
    }

    private static List<String> getPrimaryKeys(Connection conn, String database, String table)
            throws SQLException
    {
        if (database == null) {
            return readPrimaryKeys(conn, null, null, table);
        }
        // drivers disagree on where the database name lives (catalog vs schema)
        List<String> keys = readPrimaryKeys(conn, database, null, table);
        if (keys.isEmpty()) {
            keys = readPrimaryKeys(conn, null, database, table);
        }
        if (keys.isEmpty()) {
            keys = readPrimaryKeys(conn, null, null, table);
        }
        return keys;
    }

    private static List<String> readPrimaryKeys(Connection conn, String catalog, String schema, String table)
            throws SQLException
    {
        DatabaseMetaData metaData = conn.getMetaData();
        Map<Short, String> orderedKeys = new TreeMap<>();
        try (ResultSet rs = metaData.getPrimaryKeys(catalog, schema, table)) {
            while (rs.next()) {
                orderedKeys.put(rs.getShort("KEY_SEQ"), rs.getString("COLUMN_NAME"));
            }
        }
        return new ArrayList<>(orderedKeys.values());
    }

    private static List<ColumnInfo> getColumns(Connection conn, String database, String table)
            throws SQLException
    {
        List<String> pkList = getPrimaryKeys(conn, database, table);
        Set<String> pkColumns = new HashSet<>(pkList.size() * 2);
        for (String pk : pkList) {
            if (pk != null) {
                pkColumns.add(pk.toLowerCase());
            }
        }
        List<Map<String, Object>> meta = DBUtil.getColumnMetaData(conn, table, "*");
        List<ColumnInfo> columns = new ArrayList<>(Math.max(0, meta.size() - 1));
        // index 0 is a null placeholder kept by getColumnMetaData
        for (int i = 1; i < meta.size(); i++) {
            Map<String, Object> row = meta.get(i);
            String name = (String) row.get("name");
            columns.add(new ColumnInfo(
                    name,
                    (String) row.get("typeName"),
                    (Integer) row.get("precision"),
                    (Integer) row.get("scale"),
                    name != null && pkColumns.contains(name.toLowerCase())));
        }
        return columns;
    }
}
