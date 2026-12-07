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

package com.wgzhao.addax.plugin.reader.hbase20xsqlreader;

import com.wgzhao.addax.core.base.HBaseConstant;
import com.wgzhao.addax.core.base.HBaseKey;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.util.Configuration;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigInteger;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Collectors;

import static com.wgzhao.addax.core.spi.ErrorCode.CONNECT_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.EXECUTE_FAIL;
import static com.wgzhao.addax.core.spi.ErrorCode.ILLEGAL_VALUE;
import static com.wgzhao.addax.core.spi.ErrorCode.REQUIRED_VALUE;

/** HBase20 SQLReader Helper. */
public class HBase20SQLReaderHelper
{
    private static final Logger LOG = LoggerFactory.getLogger(HBase20SQLReaderHelper.class);

    private final Configuration configuration;

    private Connection connection;
    private List<String> columnNames;
    private String splitKey;
    private Integer splitKeySqlType;

    /** Hbase20sqlreaderhelper. */
    public HBase20SQLReaderHelper(Configuration configuration)
    {
        this.configuration = configuration;
    }

    /**
     * Validate configuration parameters.
     */
    public void validateParameter()
    {
        String queryServerAddress = configuration.getNecessaryValue(HBaseKey.QUERY_SERVER_ADDRESS,
                REQUIRED_VALUE);
        String serialization = configuration.getString(HBaseKey.SERIALIZATION_NAME, HBaseConstant.DEFAULT_SERIALIZATION);
        connection = getConnection(queryServerAddress, serialization);

        try {
            List<String> querySql = configuration.getList(HBaseKey.QUERY_SQL, String.class);
            if (querySql == null || querySql.isEmpty()) {
                LOG.info("Split according to splitKey or split points.");

                String schema = configuration.getString(HBaseKey.SCHEMA, null);
                String tableName = configuration.getNecessaryValue(HBaseKey.TABLE, REQUIRED_VALUE);
                String fullTableName;
                if (StringUtils.isNotEmpty(schema)) {
                    fullTableName = quoteIdentifier(schema) + "." + quoteIdentifier(tableName);
                }
                else {
                    fullTableName = quoteIdentifier(tableName);
                }
                configuration.set(HBaseKey.TABLE, fullTableName);
                columnNames = configuration.getList(HBaseKey.COLUMN, String.class);
                splitKey = configuration.getString(HBaseKey.SPLIT_KEY, null);
                checkTable(schema, tableName);
                dealWhere();
            }
            else {
                LOG.info("Split according to query sql.");
            }
        }
        catch (RuntimeException e) {
            close();
            throw e;
        }
    }

    /** Closes the helper's JDBC connection if open. */
    public void close()
    {
        closeJdbc(connection, null, null);
        connection = null;
    }

    /** Returns the connection. */
    public Connection getConnection(String queryServerAddress, String serialization)
    {
        String url = String.format(HBaseConstant.CONNECT_STRING_TEMPLATE, queryServerAddress, serialization);
        LOG.debug("Connecting to QueryServer [{}] ...", url);
        Connection conn;
        try {
            Class.forName(HBaseConstant.CONNECT_DRIVER_STRING);
            conn = DriverManager.getConnection(url);
            conn.setAutoCommit(false);
        }
        catch (Throwable e) {
            throw AddaxException.asAddaxException(CONNECT_ERROR,
                    "Failed to connect to Phoenix QueryServer at [" + url + "]", e);
        }
        LOG.debug("Connected to QueryServer successfully.");
        return conn;
    }

    /**
     * Check that the table, configured columns, and split key exist in Phoenix metadata.
     *
     * @param schema phoenix schema
     * @param tableName phoenix table name
     */
    public void checkTable(String schema, String tableName)
    {
        boolean hasSchema = StringUtils.isNotEmpty(schema);
        String selectSql = "SELECT COLUMN_NAME, COLUMN_FAMILY, DATA_TYPE FROM SYSTEM.CATALOG "
                + "WHERE TABLE_NAME = ? AND COLUMN_NAME IS NOT NULL AND "
                + (hasSchema ? "TABLE_SCHEM = ?" : "TABLE_SCHEM IS NULL");
        try (PreparedStatement statement = connection.prepareStatement(selectSql)) {
            statement.setString(1, tableName);
            if (hasSchema) {
                statement.setString(2, schema);
            }
            List<String> primaryColumnNames = new ArrayList<>();
            List<String> allColumnName = new ArrayList<>();
            try (ResultSet resultSet = statement.executeQuery()) {
                while (resultSet.next()) {
                    String columnName = resultSet.getString(1);
                    allColumnName.add(columnName);
                    // Null column family denotes a primary key column in Phoenix SYSTEM.CATALOG
                    if (resultSet.getString(2) == null) {
                        primaryColumnNames.add(columnName);
                    }
                    if (splitKey != null && splitKey.equals(columnName)) {
                        splitKeySqlType = resultSet.getInt(3);
                    }
                }
            }
            if (allColumnName.isEmpty()) {
                throw AddaxException.asAddaxException(ILLEGAL_VALUE,
                        "Table [" + tableName + "] does not exist or has no columns in Phoenix metadata.");
            }
            if (columnNames != null && !columnNames.isEmpty()) {
                for (String columnName : columnNames) {
                    if (!allColumnName.contains(columnName)) {
                        throw AddaxException.asAddaxException(ILLEGAL_VALUE,
                                "Configured column [" + columnName + "] does not exist in table [" + tableName + "].");
                    }
                }
            }
            else {
                columnNames = allColumnName;
                configuration.set(HBaseKey.COLUMN, allColumnName);
            }
            if (splitKey != null && !primaryColumnNames.contains(splitKey)) {
                throw AddaxException.asAddaxException(ILLEGAL_VALUE,
                        "Configured splitKey [" + splitKey + "] is not a primary key column of table [" + tableName + "].");
            }
        }
        catch (SQLException e) {
            throw AddaxException.asAddaxException(EXECUTE_FAIL,
                    "Failed to inspect metadata for table [" + tableName + "].", e);
        }
    }

    /** Close JDBC resources independently so an earlier failure cannot leak later resources. */
    public void closeJdbc(Connection connection, Statement statement, ResultSet resultSet)
    {
        if (resultSet != null) {
            try {
                resultSet.close();
            }
            catch (SQLException e) {
                LOG.warn("Failed to close ResultSet: {}", e.getMessage(), e);
            }
        }
        if (statement != null) {
            try {
                statement.close();
            }
            catch (SQLException e) {
                LOG.warn("Failed to close Statement: {}", e.getMessage(), e);
            }
        }
        if (connection != null) {
            try {
                connection.close();
            }
            catch (SQLException e) {
                LOG.warn("Failed to close Connection: {}", e.getMessage(), e);
            }
        }
    }

    /** Dealwhere. */
    public void dealWhere()
    {
        String where = configuration.getString(HBaseKey.WHERE, null);
        if (StringUtils.isNotBlank(where)) {
            String whereImprove = where.trim();
            if (whereImprove.endsWith(";") || whereImprove.endsWith("；")) {
                whereImprove = whereImprove.substring(0, whereImprove.length() - 1);
            }
            configuration.set(HBaseKey.WHERE, whereImprove);
        }
    }

    /**
     * Split table or querySql into per-task SQL queries.
     *
     * @param adviceNumber the advice number of split
     * @return list of configuration
     */
    public List<Configuration> doSplit(int adviceNumber)
    {
        List<Configuration> splitResultConfigs = new ArrayList<>();
        List<String> querySqls = configuration.getList(HBaseKey.QUERY_SQL, String.class);
        if (querySqls != null && !querySqls.isEmpty()) {
            for (String sql : querySqls) {
                Configuration splitConfig = configuration.clone();
                splitConfig.set(HBaseConstant.QUERY_SQL_PER_SPLIT, sql);
                splitResultConfigs.add(splitConfig);
            }
            return splitResultConfigs;
        }

        String tableName = configuration.getString(HBaseKey.TABLE);
        String columnsClause = columnNames.stream()
                .map(HBase20SQLReaderHelper::quoteIdentifier)
                .collect(Collectors.joining(", "));
        String baseSelect = "SELECT " + columnsClause + " FROM " + tableName;
        String where = configuration.getString(HBaseKey.WHERE, null);

        List<Object> splitPoints = configuration.getList(HBaseKey.SPLIT_POINT, Object.class);
        if (StringUtils.isNotBlank(splitKey) && splitPoints != null && !splitPoints.isEmpty()) {
            String quotedSplitKey = quoteIdentifier(splitKey);
            for (int i = 0; i <= splitPoints.size(); i++) {
                String rangePred;
                if (i == 0) {
                    rangePred = quotedSplitKey + " <= " + formatLiteral(splitPoints.get(0));
                }
                else if (i == splitPoints.size()) {
                    rangePred = quotedSplitKey + " > " + formatLiteral(splitPoints.get(i - 1));
                }
                else {
                    rangePred = quotedSplitKey + " > " + formatLiteral(splitPoints.get(i - 1))
                            + " AND " + quotedSplitKey + " <= " + formatLiteral(splitPoints.get(i));
                }
                splitResultConfigs.add(buildSplitConfig(baseSelect, combineWhere(where, rangePred)));
            }
            return splitResultConfigs;
        }

        if (StringUtils.isNotBlank(splitKey) && adviceNumber > 1 && isIntegerSqlType(splitKeySqlType)) {
            List<String> rangePredicates = buildMinMaxRangePredicates(tableName, where, adviceNumber);
            if (!rangePredicates.isEmpty()) {
                for (String rangePred : rangePredicates) {
                    splitResultConfigs.add(buildSplitConfig(baseSelect, combineWhere(where, rangePred)));
                }
                return splitResultConfigs;
            }
        }

        splitResultConfigs.add(buildSplitConfig(baseSelect, where));
        return splitResultConfigs;
    }

    private List<String> buildMinMaxRangePredicates(String tableName, String where, int adviceNumber)
    {
        String quotedSplitKey = quoteIdentifier(splitKey);
        String minMaxSql = "SELECT MIN(" + quotedSplitKey + "), MAX(" + quotedSplitKey + ") FROM " + tableName
                + (StringUtils.isNotBlank(where) ? " WHERE " + where : "");
        try (Statement stmt = connection.createStatement();
                ResultSet rs = stmt.executeQuery(minMaxSql)) {
            if (!rs.next()) {
                return List.of();
            }
            Object minObj = rs.getObject(1);
            Object maxObj = rs.getObject(2);
            if (minObj == null || maxObj == null) {
                return List.of();
            }
            BigInteger min = new BigInteger(minObj.toString());
            BigInteger max = new BigInteger(maxObj.toString());
            if (min.compareTo(max) >= 0) {
                return List.of();
            }
            BigInteger span = max.subtract(min).add(BigInteger.ONE);
            int slices = span.compareTo(BigInteger.valueOf(adviceNumber)) < 0
                    ? span.intValue()
                    : adviceNumber;
            BigInteger step = span.divide(BigInteger.valueOf(slices));
            BigInteger remainder = span.remainder(BigInteger.valueOf(slices));

            List<String> predicates = new ArrayList<>(slices);
            BigInteger current = min;
            for (int i = 0; i < slices; i++) {
                BigInteger size = step.add(i < remainder.intValue() ? BigInteger.ONE : BigInteger.ZERO);
                BigInteger upper = current.add(size).subtract(BigInteger.ONE);
                predicates.add(quotedSplitKey + " >= " + current + " AND " + quotedSplitKey + " <= " + upper);
                current = upper.add(BigInteger.ONE);
            }
            return predicates;
        }
        catch (SQLException | NumberFormatException e) {
            LOG.warn("Failed to compute MIN/MAX split bounds for [{}]; falling back to single split: {}",
                    splitKey, e.getMessage());
            return List.of();
        }
    }

    private Configuration buildSplitConfig(String baseSelect, String whereClause)
    {
        Configuration splitConfig = configuration.clone();
        String sql = StringUtils.isNotBlank(whereClause) ? baseSelect + " WHERE " + whereClause : baseSelect;
        splitConfig.set(HBaseConstant.QUERY_SQL_PER_SPLIT, sql);
        return splitConfig;
    }

    private static String combineWhere(String existingWhere, String rangePredicate)
    {
        if (StringUtils.isBlank(existingWhere)) {
            return rangePredicate;
        }
        return "(" + existingWhere + ") AND (" + rangePredicate + ")";
    }

    private String formatLiteral(Object value)
    {
        if (value instanceof Number || isNumericSqlType(splitKeySqlType)) {
            return value.toString();
        }
        return "'" + value.toString().replace("'", "''") + "'";
    }

    private static String quoteIdentifier(String identifier)
    {
        return "\"" + identifier.replace("\"", "\"\"") + "\"";
    }

    private static boolean isIntegerSqlType(Integer sqlType)
    {
        if (sqlType == null) {
            return false;
        }
        return switch (sqlType) {
            case Types.TINYINT, Types.SMALLINT, Types.INTEGER, Types.BIGINT,
                 HBaseConstant.TYPE_UNSIGNED_TINYINT, HBaseConstant.TYPE_UNSIGNED_SMALLINT,
                 HBaseConstant.TYPE_UNSIGNED_INTEGER, HBaseConstant.TYPE_UNSIGNED_LONG -> true;
            default -> false;
        };
    }

    private static boolean isNumericSqlType(Integer sqlType)
    {
        if (isIntegerSqlType(sqlType)) {
            return true;
        }
        if (sqlType == null) {
            return false;
        }
        return switch (sqlType) {
            case Types.FLOAT, Types.REAL, Types.DOUBLE, Types.NUMERIC, Types.DECIMAL -> true;
            default -> false;
        };
    }
}
