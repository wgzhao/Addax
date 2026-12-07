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

import java.util.regex.Matcher;
import java.util.regex.Pattern;
import static com.wgzhao.addax.core.base.Constant.SQL_RESERVED_WORDS;

/**
 * Enumeration of supported database types with their corresponding JDBC drivers and type names.
 * Provides utility methods for JDBC URL manipulation and column name quoting.
 */
public enum DataBaseType
{
    /** MySQL database with modern Connector/J driver */
    MySql("mysql", "com.mysql.cj.jdbc.Driver"),

    /** Apache Doris via Arrow Flight SQL (MySQL-compatible SQL dialect) */
    Doris("mysql", "org.apache.arrow.driver.jdbc.ArrowFlightJdbcDriver"),

    /** Apache Hive data warehouse software using HiveServer2 */
    Hive("hive2", "org.apache.hive.jdbc.HiveDriver"),

    /** Oracle Database with native JDBC driver */
    Oracle("oracle", "oracle.jdbc.OracleDriver"),

    /** PrestoDB distributed SQL query engine */
    Presto("presto", "io.prestosql.jdbc.PrestoDriver"),

    /** ClickHouse columnar database management system */
    ClickHouse("clickhouse", "com.clickhouse.jdbc.ClickHouseDriver"),

    /** SQLite embedded relational database */
    SQLite("sqlite", "org.sqlite.JDBC"),

    /** Microsoft SQL Server database */
    SQLServer("sqlserver", "com.microsoft.sqlserver.jdbc.SQLServerDriver"),

    /** PostgreSQL open source relational database */
    PostgreSQL("postgresql", "org.postgresql.Driver"),

    /** Generic RDBMS type for common relational database operations */
    RDBMS("rdbms", DataBaseType.class.getName()),

    /** Generic RDBMS reader type for data reading operations */
    RDBMS_READER("rdbms_reader", DataBaseType.class.getName()),

    /** Generic RDBMS writer type for data writing operations */
    RDBMS_WRITER("rdbms_writer", DataBaseType.class.getName()),

    /** IBM DB2 database system */
    DB2("db2", "com.ibm.db2.jcc.DB2Driver"),

    /** Transwarp Inceptor2 Hadoop-based data platform */
    Inceptor2("inceptor2", "org.apache.hive.jdbc.HiveDriver"),

    /** InfluxDB time series database */
    InfluxDB("influxdb", "org.influxdb.influxdb-java"),

    /** Cloudera Impala massively parallel processing SQL query engine */
    Impala("impala", "com.cloudera.impala.jdbc41.Driver"),

    /** TDengine time-series database */
    TDengine("tdengine", "com.taosdata.jdbc.TSDBDriver"),

    /** Trino distributed SQL query engine (successor to PrestoDB) */
    Trino("trino", "io.trino.jdbc.TrinoDriver"),

    /** SAP Sybase database management system */
    Sybase("sybase", "com.sybase.jdbc4.jdbc.SybDriver"),

    /** Databend cloud-native data warehouse */
    Databend("databend", "com.databend.jdbc.DatabendDriver"),

    /** DuckDB embedded analytical database, backed by a single file or memory */
    DuckDB("duckdb", "org.duckdb.DuckDBDriver"),

    /** Microsoft Access database via UCanAccess driver */
    Access("access","net.ucanaccess.jdbc.UcanaccessDriver"),

    /** SAP HANA in-memory database platform */
    HANA("hana", "com.sap.db.jdbc.Driver");

    private static final Pattern jdbcUrlPattern = Pattern.compile("jdbc:[\\w-]+:(?:thin:url=|//|thin:@|)([\\w\\d.,-]+).*");

    /** Digit-only column names are never quoted */
    private static final Pattern DIGIT_ONLY = Pattern.compile("\\d+");

    private final String driverClassName;
    private final String typeName;

    /**
     * Constructor for DataBaseType enum.
     *
     * @param typeName The type name identifier
     * @param driverClassName The fully qualified JDBC driver class name
     */
    DataBaseType(String typeName, String driverClassName)
    {
        this.typeName = typeName;
        this.driverClassName = driverClassName;
    }

    /**
     * Extracts IP/host from JDBC URL, returns null if not recognized.
     * <p>
     * Examples of supported URL formats:
     * <ul>
     * <li>jdbc:phoenix:thin:url=dn01,dn02:6667</li>
     * <li>jdbc:phoenix:dn01,dn02,dn03:2181:/hbase-secure:trino@DOMAIN.COM:/etc/trino/trino.headless.keytab</li>
     * <li>jdbc:mysql://127.0.0.1:3306</li>
     * <li>jdbc:sqlserver://192.168.1.1:1433; DatabaseName=teammate_pro</li>
     * <li>jdbc:mysql://127.0.0.1</li>
     * <li>jdbc:oracle:thin:@192.168.1.11:1521/hgdb</li>
     * </ul>
     *
     * @param jdbcUrl JDBC URL to parse
     * @return IP address or host, null if pattern doesn't match
     */
    public static String parseIpFromJdbcUrl(String jdbcUrl)
    {
        if (jdbcUrl == null) {
            return null;
        }
        Matcher matcher = jdbcUrlPattern.matcher(jdbcUrl);
        return matcher.matches() ? matcher.group(1) : null;
    }

    /**
     * Gets the JDBC driver class name for this database type.
     *
     * @return The fully qualified driver class name
     */
    public String getDriverClassName()
    {
        return driverClassName;
    }

    /**
     * Returns the driver class configured for the job, falling back to this type's built-in driver.
     *
     * @param driverClassName the configured driver class, or null/blank to use the built-in driver
     * @return the driver class to load
     */
    String effectiveDriverClass(String driverClassName)
    {
        if (driverClassName != null && !driverClassName.isBlank()) {
            return driverClassName;
        }
        return this.driverClassName;
    }

    /**
     * Appends MySQL-specific JDBC parameters for reader operations.
     * Includes timezone, SSL, and date handling configurations.
     *
     * @param jdbc Original JDBC URL
     * @param driverClassName the driver class configured for the job, or null to use this type's built-in driver
     * @return JDBC URL with appended reader-specific parameters
     */
    public String appendJDBCSuffixForReader(String jdbc, String driverClassName)
    {
        if (this == DuckDB) {
            return appendDuckDbStreaming(jdbc);
        }

        if (this == MySql) {
            StringBuilder suffix = new StringBuilder();
            if (!jdbc.contains("yearIsDateType=")) {
                // Default YEAR columns to integer years rather than synthetic YYYY-01-01 dates,
                // while letting callers opt back in explicitly via the JDBC URL.
                suffix.append("yearIsDateType=false&");
            }
            suffix.append("zeroDateTimeBehavior=convertToNull&tinyInt1isBit=false&rewriteBatchedStatements=true");
            if (!"com.mysql.jdbc.Driver".equals(effectiveDriverClass(driverClassName)) && !jdbc.contains("useSSL=")) {
                suffix.append("&useSSL=false");
            }

            if (jdbc.contains("?")) {
                return jdbc + "&" + suffix;
            }
            else {
                return jdbc + "?" + suffix;
            }
        }
        return jdbc;
    }

    /**
     * Appends database-specific JDBC parameters for writer operations.
     * Optimizes for batch operations and data consistency.
     *
     * @param jdbc Original JDBC URL
     * @param driverClassName the driver class configured for the job, or null to use this type's built-in driver
     * @return JDBC URL with appended writer-specific parameters
     */
    public String appendJDBCSuffixForWriter(String jdbc, String driverClassName)
    {
        if (this == DuckDB) {
            return appendDuckDbStreaming(jdbc);
        }

        if (this == ClickHouse) {
            // clickhouse-jdbc 0.10.0 stopped forcing async_insert=0 on every connection, so a
            // batch rejected by the server would no longer raise SQLException here and the rows
            // would be lost without the one-row-at-a-time retry in CommonRdbmsWriter; keep the
            // synchronous behaviour the dirty record handling depends on, unless the URL asks
            // for asynchronous inserts explicitly
            if (jdbc.contains("async_insert")) {
                return jdbc;
            }
            String suffix = "clickhouse_setting_async_insert=0";
            if (jdbc.contains("?")) {
                return jdbc + "&" + suffix;
            }
            else {
                return jdbc + "?" + suffix;
            }
        }

        if (this == MySql) {
            String suffix;
            String effectiveDriver = effectiveDriverClass(driverClassName);
            if ("com.mysql.jdbc.Driver".equals(effectiveDriver) || "com.mysql.cj.jdbc.Driver".equals(effectiveDriver)) {
                suffix = "yearIsDateType=false&zeroDateTimeBehavior=convertToNull&rewriteBatchedStatements=true&tinyInt1isBit=false";
            }
            else {
                suffix = "yearIsDateType=false&zeroDateTimeBehavior=CONVERT_TO_NULL&rewriteBatchedStatements=true&tinyInt1isBit=false&useSSL=false";
            }
            if (jdbc.contains("?")) {
                return jdbc + "&" + suffix;
            }
            else {
                return jdbc + "?" + suffix;
            }
        }
        return jdbc;
    }

    /**
     * DuckDB materializes a result set in full unless streaming is requested, which does not
     * scale for large tables. Both ends of a job get the identical suffix on purpose:
     * connections to one database file share a cached instance, and a connection asking for a
     * configuration that differs from the one that created the instance is rejected outright.
     *
     * @param jdbc Original JDBC URL
     * @return JDBC URL with streaming enabled
     */
    private static String appendDuckDbStreaming(String jdbc)
    {
        if (jdbc.contains("jdbc_stream_results")) {
            return jdbc;
        }
        // DuckDB separates connection options with ';' rather than '?' / '&'
        return jdbc + ";jdbc_stream_results=true";
    }

    /**
     * Quotes a column name only when needed (reserved word, digit-only, etc.).
     *
     * @param columnName the column name to quote; null returns null
     * @return the quoted or original column name
     */
    public String quoteColumnName(String columnName) {
        return quoteColumnName(columnName, false);
    }

    /**
     * Quotes column names according to database-specific conventions.
     * When forceQuote is false, only reserved words, digit-only names and
     * already-quoted names are touched, so ordinary identifiers stay as-is.
     *
     * @param columnName the column name to quote; null returns null
     * @param forceQuote quote unconditionally
     * @return the properly quoted column name, or the original if no quoting is needed
     */
    public String quoteColumnName(String columnName, boolean forceQuote)
    {
        if (columnName == null || columnName.isEmpty() || "*".equals(columnName)) {
            return columnName;
        }
        if (forceQuote) {
            String quoted = quoteColumn(columnName);
            return quoted != null ? quoted : columnName;
        }
        if (columnName.length() < 2) {
            return columnName;
        }
        // If the column already has quote characters, return directly
        char firstChar = columnName.charAt(0);
        if (firstChar == '\'' || firstChar == '`' || firstChar == '"') {
            return columnName;
        }
        // If the column is null string, means use null as column value
        if ("null".equalsIgnoreCase(columnName)) {
            return columnName;
        }
        // If the column consists of only numbers, return directly
        if (DIGIT_ONLY.matcher(columnName).matches()) {
            return columnName;
        }
        // If the column is not a reserved word, no quoting is needed
        if (!SQL_RESERVED_WORDS.contains(columnName.toUpperCase())) {
            return columnName;
        }
        String quoted = quoteColumn(columnName);
        return quoted != null ? quoted : columnName;
    }

    private String quoteColumn(String columnName)
    {
        if (this == MySql || this == Doris || this == Hive) {
            if (columnName.length() >= 2 && columnName.startsWith("`") && columnName.endsWith("`")) {
                return columnName;
            }
            return "`" + columnName.replace("`", "``") + "`";
        }
        if (this == Presto || this == Trino || this == Oracle || this == PostgreSQL || this == DuckDB) {
            return columnName.startsWith("\"") ? columnName : "\"" + columnName + "\"";
        }
        if (this == SQLServer) {
            return columnName.startsWith("[") ? columnName : "[" + columnName + "]";
        }
        return null;
    }

    /**
     * Removes the surrounding quotes of a quoted identifier, if any.
     *
     * @param field the identifier to unquote
     * @return the identifier without its surrounding quote characters
     */
    public String unQuote(String field) {
        if (field == null || field.length() < 2) {
            return field;
        }
        char firstChar = field.charAt(0);
        char lastChar = field.charAt(field.length() - 1);
        if ((firstChar == '`' && lastChar == '`')
                || (firstChar == '"' && lastChar == '"')
                || (firstChar == '[' && lastChar == ']')) {
            return field.substring(1, field.length() - 1);
        }
        return field;
    }

    /**
     * Gets the type name identifier for this database type.
     *
     * @return The type name string
     */
    public String getTypeName()
    {
        return typeName;
    }

}
