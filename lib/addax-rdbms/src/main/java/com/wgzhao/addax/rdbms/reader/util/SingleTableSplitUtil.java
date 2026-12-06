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

package com.wgzhao.addax.rdbms.reader.util;

import com.alibaba.fastjson2.JSON;
import com.wgzhao.addax.core.base.Constant;
import com.wgzhao.addax.core.base.Key;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.util.Configuration;
import com.wgzhao.addax.rdbms.util.DBUtil;
import com.wgzhao.addax.rdbms.util.DataBaseType;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.StringJoiner;

import static com.wgzhao.addax.core.spi.ErrorCode.CONFIG_ERROR;

/**
 * Utility class for splitting a single table configuration into multiple task configurations.
 */
public class SingleTableSplitUtil
{
    private static final Logger LOG = LoggerFactory.getLogger(SingleTableSplitUtil.class);

    // Sorted by ASCII code ('0'-'9', 'A'-'Z', '_', 'a'-'z') as required by Arrays.binarySearch
    private static final char[] ALLOWED_CHARS =
            "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ_abcdefghijklmnopqrstuvwxyz".toCharArray();

    private SingleTableSplitUtil()
    {
    }

    /**
     * Splits a single table configuration into multiple task configurations for parallel reading.
     * Uses primary key ranges to divide the table data across multiple reading tasks.
     *
     * @param dataBaseType The database type for generating appropriate SQL queries
     * @param configuration The configuration for the single table to split
     * @param adviceNum The number of parallel tasks to create
     * @return List of task configurations, each with specific query ranges
     */
    public static List<Configuration> splitSingleTable(DataBaseType dataBaseType, Configuration configuration, int adviceNum)
    {
        List<Configuration> pluginParams = new ArrayList<>();
        String splitPkName = configuration.getString(Key.SPLIT_PK);
        String column = configuration.getString(Key.COLUMN);
        String table = configuration.getString(Key.TABLE);
        String where = configuration.getString(Key.WHERE, null);
        boolean hasWhere = StringUtils.isNotBlank(where);

        if (adviceNum < 1) {
            throw new IllegalArgumentException("The number of split should be greater than or equal 1, but it got " + adviceNum);
        }
        if (adviceNum == 1) {
            LOG.warn("The adviceNumber is 1, so we only have one slice.");
            configuration.set(Key.QUERY_SQL, buildQuerySql(column, table, where));
            pluginParams.add(configuration);
            return pluginParams;
        }

        var rangeList = genPkRangeSQLForGeneric(dataBaseType, splitPkName, configuration, adviceNum);

        if (rangeList.isEmpty()) {
            //mean the split key only has null value
            LOG.warn("The min value is equal to the max value, or the split key has only null value to table {}. so we only have one slice.", table);
            configuration.set(Key.QUERY_SQL, buildQuerySql(column, table, where));
            pluginParams.add(configuration);
            return pluginParams;
        }

        StringJoiner allQuerySql = new StringJoiner("\n");
        // wrap the user where clause in parentheses so that a top-level OR inside it cannot
        // swallow the appended range predicates (AND binds tighter than OR in SQL)
        String queryPrefix = hasWhere
                ? String.format(Constant.QUERY_SQL_TEMPLATE, column, table, "(" + where + ")")
                : buildQuerySql(column, table, null);
        String rangeSeparator = hasWhere ? " AND " : " WHERE ";

        for (String range : rangeList) {
            var tempConfig = configuration.clone();
            var tempQuerySql = queryPrefix + rangeSeparator + range;

            allQuerySql.add(tempQuerySql);
            tempConfig.set(Key.QUERY_SQL, tempQuerySql);
            pluginParams.add(tempConfig);
        }

        if (configuration.getBool("pkExistsNull", false)) {
            var tempConfig = configuration.clone();
            var tempQuerySql = queryPrefix + rangeSeparator + splitPkName + " IS NULL";
            allQuerySql.add(tempQuerySql);
            tempConfig.set(Key.QUERY_SQL, tempQuerySql);
            pluginParams.add(tempConfig);
        }
        LOG.info("After splitting for table {}, all query sql = [\n{}\n].", table, allQuerySql);

        return pluginParams;
    }

    /**
     * Builds a complete SQL query string with optional WHERE clause.
     *
     * @param column The column specification (e.g., "*" or "col1,col2")
     * @param table The table name to query
     * @param where The WHERE clause condition (can be null or empty)
     * @return Complete SQL query string
     */
    public static String buildQuerySql(String column, String table, String where)
    {
        return StringUtils.isBlank(where)
                ? String.format(Constant.QUERY_SQL_TEMPLATE_WITHOUT_WHERE, column, table)
                : String.format(Constant.QUERY_SQL_TEMPLATE, column, table, where);
    }

    /**
     * get the min and max value of the split key
     *
     * @param dataBaseType {@link DataBaseType}
     * @param configuration {@link Configuration}
     * @return {@link MinMaxPackage}
     * e.g {"min": 1, "max": 100, "type": "long"} `type` is one of `long`, `float`, `string`
     */
    private static MinMaxPackage getPkMinAndMaxValue(DataBaseType dataBaseType, Configuration configuration)
    {
        String splitPK = dataBaseType.quoteColumnName(configuration.getString(Key.SPLIT_PK).trim());
        String table = configuration.getString(Key.TABLE).trim();
        String where = configuration.getString(Key.WHERE, null);
        String pkRangeSQL = genPKSql(splitPK, table, where);

        String jdbcURL = configuration.getString(Key.JDBC_URL);
        String username = configuration.getString(Key.USERNAME);
        String password = configuration.getString(Key.PASSWORD);
        String driverClass = configuration.getString(Key.DRIVER_CLASS);

        LOG.info("Get split pk min and max value sql [{}] is running...", pkRangeSQL);
        try (Connection conn = DBUtil.getConnection(dataBaseType, driverClass, jdbcURL, username, password)) {
            MinMaxPackage minMaxPackage = new MinMaxPackage();
            ResultSet rs = null;
            try {
                rs = DBUtil.query(conn, pkRangeSQL, 1);
                ResultSetMetaData rsMetaData = rs.getMetaData();
                int colType = rsMetaData.getColumnType(1);
                if (isLongType(colType)) {
                    minMaxPackage.setType(MinMaxPackage.PkType.LONG);
                }
                else if (isFloatType(colType)) {
                    minMaxPackage.setType(MinMaxPackage.PkType.FLOAT);
                }
                else {
                    minMaxPackage.setType(MinMaxPackage.PkType.STRING);
                }
                while (DBUtil.asyncResultSetNext(rs)) {
                    minMaxPackage.setMin(rs.getObject(1));
                    minMaxPackage.setMax(rs.getObject(2));
                }
            }
            finally {
                DBUtil.closeDBResources(rs, null, null);
            }

            // MIN/MAX alone is an O(log N) index lookup, but adding a NULL-count aggregate
            // degrades it into a full scan. Probe nullability first and only query NULLs
            // when the column can actually contain them. A NOT NULL split key (the usual
            // auto-increment primary key) never needs the extra query or an IS NULL slice.
            if (minMaxPackage.getMin() != null) {
                if (isSplitKeyNullable(conn, splitPK, table)) {
                    if (splitKeyHasNullValue(conn, splitPK, table, where)) {
                        LOG.info("The split key [{}] has null value.", splitPK);
                        configuration.set("pkExistsNull", true);
                    }
                }
                else {
                    LOG.info("The split key [{}] is NOT NULL, skip null value check.", splitPK);
                }
            }

            return minMaxPackage;
        }
        catch (AddaxException e) {
            throw e;
        }
        catch (Exception e) {
            throw AddaxException.asAddaxException(CONFIG_ERROR, "Failed to split the table.", e);
        }
    }

    /**
     * Column nullability comes from JDBC metadata, so reading it executes a zero-row
     * probe and never scans the table. Unknown nullability is treated as nullable to
     * keep the NULL rows from being silently dropped.
     */
    private static boolean isSplitKeyNullable(Connection conn, String splitPK, String table)
    {
        return DBUtil.getColumnNullable(conn, table, splitPK) != ResultSetMetaData.columnNoNulls;
    }

    /**
     * Checks whether the split key contains at least one NULL. The count query can use
     * an index on the split key; it is only reached for nullable columns.
     */
    private static boolean splitKeyHasNullValue(Connection conn, String splitPK, String table, String where)
            throws SQLException
    {
        String nullCheckSql = StringUtils.isBlank(where)
                ? String.format("SELECT count(*) FROM %s WHERE %s IS NULL", table, splitPK)
                : String.format("SELECT count(*) FROM %s WHERE (%s) AND %s IS NULL", table, where, splitPK);

        LOG.info("Check null split key sql [{}] is running...", nullCheckSql);
        ResultSet rs = null;
        try {
            rs = DBUtil.query(conn, nullCheckSql, 1);
            return DBUtil.asyncResultSetNext(rs) && rs.getLong(1) > 0;
        }
        finally {
            DBUtil.closeDBResources(rs, null, null);
        }
    }

    /**
     * Generates primary key range SQL queries for splitting table data across multiple tasks.
     * Supports numeric and string primary key types with appropriate splitting strategies.
     *
     * @param dataBaseType The database type for generating appropriate queries
     * @param splitPK The primary key column name to use for splitting
     * @param configuration Configuration containing connection details
     * @param adviceNum The number of splits to create
     * @return List of WHERE clause conditions for each split, or empty list if splitting not possible
     */
    public static List<String> genPkRangeSQLForGeneric(DataBaseType dataBaseType, String splitPK, Configuration configuration, int adviceNum)
    {
        if (adviceNum == 1) {
            return new ArrayList<>();
        }

        MinMaxPackage pkMinAndMaxValue = getPkMinAndMaxValue(dataBaseType, configuration);
        if (pkMinAndMaxValue.getMin() == null || pkMinAndMaxValue.getMax() == null || pkMinAndMaxValue.isSameValue()) {
            // mean the split key has only a null value, it cannot split
            return Collections.emptyList();
        }

        List<Object> rangeValue;
        if (pkMinAndMaxValue.isNumeric()) {
            LOG.info("The type of split key is numeric, so we use the math algorithm to split the table.");
            rangeValue = pkMinAndMaxValue.genSplitPoint(adviceNum);
            return genAllTypePkRangeWhereClause(splitPK, pkMinAndMaxValue, rangeValue);
        }

        // string split keys: equidistant midpoints keep the slices balanced without a
        // sampling query (the former ORDER BY RAND() path was unreachable for this type)
        List<Object> splitPoints = calculateStringSplitPoints(
                pkMinAndMaxValue.getMin().toString(),
                pkMinAndMaxValue.getMax().toString(),
                adviceNum - 1);
        if (splitPoints.isEmpty()) {
            return genAllTypePkRangeWhereClause(splitPK, pkMinAndMaxValue, Collections.emptyList());
        }
        String splitSql = buildStringSplitPointQuery(splitPK, dataBaseType, splitPoints);
        String jdbcURL = configuration.getString(Key.JDBC_URL);
        String username = configuration.getString(Key.USERNAME);
        String password = configuration.getString(Key.PASSWORD);
        String driverClass = configuration.getString(Key.DRIVER_CLASS);

        LOG.info("split pk [sql={}] is running... ", splitSql);

        rangeValue = new ArrayList<>(splitPoints.size());
        try (Connection conn = DBUtil.getConnection(dataBaseType, driverClass, jdbcURL, username, password)) {
            ResultSet rs = null;
            try {
                rs = DBUtil.query(conn, splitSql, adviceNum);
                while (DBUtil.asyncResultSetNext(rs)) {
                    rangeValue.add(rs.getObject(1));
                }
            }
            finally {
                DBUtil.closeDBResources(rs, null, null);
            }
        }
        catch (AddaxException e) {
            throw e;
        }
        catch (Exception e) {
            throw AddaxException.asAddaxException(CONFIG_ERROR, "Failed to split table by split key.", e);
        }

        LOG.debug(JSON.toJSONString(rangeValue));
        return genAllTypePkRangeWhereClause(splitPK, pkMinAndMaxValue, rangeValue);
    }

    /**
     * generate all split query where clause like the following:
     * <p>
     * pk &ge; min and pk &lt; splitPoint1
     * pk &ge; splitPoint1 and pk &lt; splitPoint2
     * ....
     * pk &ge; splitPointN and pk &le; max
     * </p>
     *
     * @param pkName the split key name
     * @param minMaxPackage {@link MinMaxPackage}
     * @param rangeValues the list of split points
     * @return the list of where clause
     */
    public static List<String> genAllTypePkRangeWhereClause(String pkName, MinMaxPackage minMaxPackage, List<Object> rangeValues)
    {
        List<String> rangeSql = new ArrayList<>();
        boolean isString = minMaxPackage.getType() == MinMaxPackage.PkType.STRING;

        String singleSqlTemplate = isString ? "%s >= '%s' AND %s <= '%s'" : "%s >= %s AND %s <= %s";
        String middleSqlTemplate = isString ? "%s >= '%s' AND %s < '%s'" : "%s >= %s AND %s < %s";
        String lastSqlTemplate = isString ? "%s >= '%s' AND %s <= '%s'" : "%s >= %s AND %s <= %s";

        Object min = isString ? escapeSqlLiteral(String.valueOf(minMaxPackage.getMin())) : minMaxPackage.getMin();
        Object max = isString ? escapeSqlLiteral(String.valueOf(minMaxPackage.getMax())) : minMaxPackage.getMax();
        if (rangeValues.isEmpty()) {
            rangeSql.add(String.format(singleSqlTemplate, pkName, min, pkName, max));
            return rangeSql;
        }

        var allPoints = new ArrayList<>(rangeValues.size() + 1);
        allPoints.add(min);
        // split points of string keys are already generated from a safe character set,
        // but escape them too in case a future generator emits raw key data
        rangeValues.forEach(v -> allPoints.add(isString ? escapeSqlLiteral(String.valueOf(v)) : v));

        for (int i = 0; i < allPoints.size() - 1; i++) {
            rangeSql.add(String.format(middleSqlTemplate, pkName, allPoints.get(i), pkName, allPoints.get(i + 1)));
        }

        rangeSql.add(String.format(lastSqlTemplate, pkName, allPoints.get(allPoints.size() - 1), pkName, max));

        return rangeSql;
    }

    /**
     * Doubles embedded single quotes so the value can be embedded in a SQL string literal.
     * min/max of a string split key come straight from table data and may contain quotes.
     */
    private static String escapeSqlLiteral(String value)
    {
        return value.replace("'", "''");
    }

    private static boolean isLongType(int type)
    {
        return switch (type) {
            case Types.BIGINT, Types.INTEGER, Types.SMALLINT, Types.TINYINT -> true;
            default -> false;
        };
    }

    private static boolean isFloatType(int type)
    {
        return switch (type) {
            case Types.DECIMAL, Types.NUMERIC, Types.DOUBLE, Types.FLOAT, Types.REAL -> true;
            default -> false;
        };
    }

    /**
     * Generates SQL query to get the minimum and maximum values of the primary key column.
     * Keeping it free of other aggregates lets the database answer it with an index
     * lookup (MIN/MAX optimization) instead of a full scan; NULL handling is done
     * separately and only when the column is nullable.
     * MIN/MAX ignore NULL values by themselves, so no IS NOT NULL predicate is needed.
     *
     * @param splitPK The primary key column name (should be properly quoted)
     * @param table The table name to query
     * @param where Optional WHERE clause to filter the range calculation
     * @return SQL query string to retrieve MIN and MAX values of the primary key
     */
    public static String genPKSql(String splitPK, String table, String where)
    {
        String pkRangeSQL = String.format("SELECT MIN(%s), MAX(%s) FROM %s", splitPK, splitPK, table);

        if (StringUtils.isNotBlank(where)) {
            return String.format("%s WHERE (%s)", pkRangeSQL, where);
        }

        return pkRangeSQL;
    }

    /**
     * Calculate split points for string type primary keys
     *
     * @param min Minimum value of the primary key
     * @param max Maximum value of the primary key
     * @param numSplits Number of split points to generate
     * @return List of split points
     */
    private static List<Object> calculateStringSplitPoints(String min, String max, int numSplits)
    {
        // Generate split points using Stream API
        if (numSplits <= 0 || min.compareTo(max) >= 0) {
            return new ArrayList<>();
        }

        return java.util.stream.IntStream.rangeClosed(1, numSplits)
                .mapToObj(i -> calculateStringBetween(min, max, (double) i / (numSplits + 1)))
                .collect(java.util.stream.Collectors.toList());
    }

    /**
     * Calculate a string that is approximately at the given fraction between min and max
     *
     * @param min Minimum string value
     * @param max Maximum string value
     * @param fraction Fraction between 0 and 1
     * @return A string value at the approximate position
     */
    private static String calculateStringBetween(String min, String max, double fraction)
    {
        // Convert to character arrays for easier manipulation
        char[] minChars = min.toCharArray();
        char[] maxChars = max.toCharArray();

        // Get common prefix length using Stream
        int minLength = Math.min(minChars.length, maxChars.length);
        int commonPrefixLength = 0;

        while (commonPrefixLength < minLength && minChars[commonPrefixLength] == maxChars[commonPrefixLength]) {
            commonPrefixLength++;
        }

        // If they share the entire prefix, return a value based on length
        if (commonPrefixLength == minLength) {
            if (minChars.length == maxChars.length) {
                return min; // They're equal, can't create a midpoint
            }

            // min is a prefix of max: pad min with a printable filler up to a length strictly
            // between the two, so the result stays inside (min, max). A filler below max's next
            // character keeps the value below max; any filler keeps it above min (longer).
            int targetLength = (int) (minChars.length + fraction * (maxChars.length - minChars.length));
            char padChar = maxChars[minChars.length] > '0' ? '0' : (char) Math.max(' ', maxChars[minChars.length] - 1);
            return min + String.valueOf(padChar).repeat(targetLength - minChars.length);
        }

        // Create a result array based on minChars
        char[] result = Arrays.copyOf(minChars, minChars.length);
        // Calculate a candidate character in the area where min and max differ
        char candidate = (char) (minChars[commonPrefixLength]
                + (int) ((maxChars[commonPrefixLength] - minChars[commonPrefixLength]) * fraction));

        // Clamp the candidate to the allowed range
        candidate = clampToAllowedChar(candidate);
        result[commonPrefixLength] = candidate;

        // Truncate the remaining part
        return new String(result, 0, commonPrefixLength + 1);
    }

    // Clamp the character to the nearest valid character from ALLOWED_CHARS
    private static char clampToAllowedChar(char c)
    {
        if (c <= ALLOWED_CHARS[0]) {
            return ALLOWED_CHARS[0];
        }
        if (c >= ALLOWED_CHARS[ALLOWED_CHARS.length - 1]) {
            return ALLOWED_CHARS[ALLOWED_CHARS.length - 1];
        }

        int idx = Arrays.binarySearch(ALLOWED_CHARS, c);
        if (idx >= 0) {
            return ALLOWED_CHARS[idx];
        }
        int insertionPoint = -idx - 1;
        char low = ALLOWED_CHARS[insertionPoint - 1];
        char high = ALLOWED_CHARS[insertionPoint];
        return (c - low) <= (high - c) ? low : high;
    }

    /**
     * Build a query that returns the pre-calculated split points
     */
    private static String buildStringSplitPointQuery(String splitPK, DataBaseType databaseType, List<Object> splitPoints)
    {
        if (splitPoints.isEmpty()) {
            return "";
        }

        StringJoiner unionQuery = new StringJoiner(" UNION ALL ");
        String template = databaseType == DataBaseType.Oracle
                ? "SELECT '%s' AS %s FROM DUAL"
                : "SELECT '%s' AS %s";
        for (Object point : splitPoints) {
            unionQuery.add(String.format(template, escapeSqlLiteral(String.valueOf(point)), splitPK));
        }
        return String.format("SELECT * FROM (%s) t ORDER BY %s", unionQuery, splitPK);
    }
}
