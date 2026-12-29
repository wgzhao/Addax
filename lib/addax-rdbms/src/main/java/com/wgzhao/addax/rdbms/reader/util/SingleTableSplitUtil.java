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

import java.math.BigInteger;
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

    // Sorted by ASCII code as required by Arrays.binarySearch
    private static final char[] HEX_LOWER_CHARS = "0123456789abcdef".toCharArray();
    private static final char[] HEX_UPPER_CHARS = "0123456789ABCDEF".toCharArray();
    private static final char[] ALLOWED_CHARS =
            "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ_abcdefghijklmnopqrstuvwxyz".toCharArray();
    private static final int MAX_STRING_SPLIT_WINDOW = 64;
    private static final int MAX_STRING_SPLIT_EXTENSION = 8;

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
     * Calculate strictly increasing split points in {@code (min, max)} for string type primary keys.
     * Equal-length numeric suffixes are split via {@link BigInteger} while preserving leading zeros;
     * general strings are split across multiple character positions in a base matching their alphabet.
     * Returns an empty list when no valid interior split point exists so the caller falls back to a single split.
     *
     * @param min Minimum value of the primary key
     * @param max Maximum value of the primary key
     * @param numSplits Maximum number of interior split points to generate
     * @return Strictly increasing list of split points within {@code (min, max)}
     */
    static List<Object> calculateStringSplitPoints(String min, String max, int numSplits)
    {
        if (numSplits <= 0 || min == null || max == null || min.compareTo(max) >= 0) {
            return Collections.emptyList();
        }

        int commonPrefixLength = commonPrefixLength(min, max);
        String prefix = min.substring(0, commonPrefixLength);
        String minSuffix = min.substring(commonPrefixLength);
        String maxSuffix = max.substring(commonPrefixLength);

        List<String> candidates;
        if (!minSuffix.isEmpty() && minSuffix.length() == maxSuffix.length()
                && isAsciiDigits(minSuffix) && isAsciiDigits(maxSuffix)) {
            candidates = splitEqualLengthNumericStrings(prefix, minSuffix, maxSuffix, numSplits);
        }
        else {
            candidates = splitGeneralStrings(prefix, minSuffix, maxSuffix, numSplits);
        }

        return sanitizeStringSplitPoints(min, max, candidates);
    }

    private static int commonPrefixLength(String a, String b)
    {
        int limit = Math.min(a.length(), b.length());
        int i = 0;
        while (i < limit && a.charAt(i) == b.charAt(i)) {
            i++;
        }
        return i;
    }

    private static boolean isAsciiDigits(String s)
    {
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c < '0' || c > '9') {
                return false;
            }
        }
        return true;
    }

    private static List<String> splitEqualLengthNumericStrings(String prefix, String minDigits, String maxDigits, int numSplits)
    {
        BigInteger minVal = new BigInteger(minDigits);
        BigInteger maxVal = new BigInteger(maxDigits);
        BigInteger range = maxVal.subtract(minVal);
        if (range.compareTo(BigInteger.ONE) <= 0) {
            return Collections.emptyList();
        }

        int actualSplits = range.subtract(BigInteger.ONE).min(BigInteger.valueOf(numSplits)).intValue();
        int width = minDigits.length();
        BigInteger divisor = BigInteger.valueOf(actualSplits + 1L);
        List<String> result = new ArrayList<>(actualSplits);
        for (int i = 1; i <= actualSplits; i++) {
            BigInteger point = minVal.add(range.multiply(BigInteger.valueOf(i)).divide(divisor));
            String digits = point.toString();
            if (digits.length() < width) {
                digits = "0".repeat(width - digits.length()) + digits;
            }
            result.add(prefix + digits);
        }
        return result;
    }

    private static List<String> splitGeneralStrings(String prefix, String minSuffix, String maxSuffix, int numSplits)
    {
        Alphabet alphabet = selectAlphabet(minSuffix, maxSuffix);
        int baseWindow = Math.min(Math.max(minSuffix.length(), maxSuffix.length()), MAX_STRING_SPLIT_WINDOW);
        baseWindow = Math.max(baseWindow, 1);
        int maxWindow = baseWindow + MAX_STRING_SPLIT_EXTENSION;

        BigInteger minNum = BigInteger.ZERO;
        BigInteger maxNum = BigInteger.ZERO;
        BigInteger range = BigInteger.ZERO;
        int window = baseWindow;

        for (int w = baseWindow; w <= maxWindow; w++) {
            minNum = encodeToBigInteger(minSuffix, w, alphabet);
            maxNum = encodeToBigInteger(maxSuffix, w, alphabet);
            range = maxNum.subtract(minNum);
            window = w;
            if (range.compareTo(BigInteger.valueOf(numSplits + 1L)) >= 0) {
                break;
            }
        }

        if (range.compareTo(BigInteger.ONE) <= 0) {
            if (minSuffix.isEmpty() && maxSuffix.length() > 1) {
                return splitStrictPrefix(prefix, maxSuffix, numSplits);
            }
            return Collections.emptyList();
        }

        int actualSplits = range.subtract(BigInteger.ONE).min(BigInteger.valueOf(numSplits)).intValue();
        BigInteger divisor = BigInteger.valueOf(actualSplits + 1L);
        List<String> result = new ArrayList<>(actualSplits);
        for (int i = 1; i <= actualSplits; i++) {
            BigInteger point = minNum.add(range.multiply(BigInteger.valueOf(i)).divide(divisor));
            result.add(prefix + decodeFromBigInteger(point, window, alphabet));
        }
        return result;
    }

    private static List<String> splitStrictPrefix(String prefix, String maxSuffix, int numSplits)
    {
        int maxIntermediate = maxSuffix.length() - 1;
        if (maxIntermediate <= 0) {
            return Collections.emptyList();
        }
        int actualSplits = Math.min(maxIntermediate, numSplits);
        List<String> result = new ArrayList<>(actualSplits);
        for (int i = 1; i <= actualSplits; i++) {
            int len = (int) ((long) i * maxSuffix.length() / (actualSplits + 1L));
            if (len > 0 && len < maxSuffix.length()) {
                result.add(prefix + maxSuffix.substring(0, len));
            }
        }
        return result;
    }

    private static List<Object> sanitizeStringSplitPoints(String min, String max, List<String> candidates)
    {
        if (candidates.isEmpty()) {
            return Collections.emptyList();
        }
        List<Object> valid = new ArrayList<>(candidates.size());
        String prev = null;
        for (String point : candidates) {
            if (point == null || hasUnsafeChar(point)) {
                continue;
            }
            if (point.compareTo(min) > 0 && point.compareTo(max) < 0
                    && (prev == null || point.compareTo(prev) > 0)) {
                valid.add(point);
                prev = point;
            }
        }
        return valid;
    }

    private static boolean hasUnsafeChar(String s)
    {
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c < 0x20 || c == 0x7F || Character.isSurrogate(c)) {
                return true;
            }
        }
        return false;
    }

    private static Alphabet selectAlphabet(String a, String b)
    {
        if (allInSortedArray(a, HEX_LOWER_CHARS) && allInSortedArray(b, HEX_LOWER_CHARS)) {
            return Alphabet.ofArray(HEX_LOWER_CHARS);
        }
        if (allInSortedArray(a, HEX_UPPER_CHARS) && allInSortedArray(b, HEX_UPPER_CHARS)) {
            return Alphabet.ofArray(HEX_UPPER_CHARS);
        }
        if (allInSortedArray(a, ALLOWED_CHARS) && allInSortedArray(b, ALLOWED_CHARS)) {
            return Alphabet.ofArray(ALLOWED_CHARS);
        }
        if (allPrintableAscii(a) && allPrintableAscii(b)) {
            return Alphabet.ofRange(' ', '~');
        }
        char low = Character.MAX_VALUE;
        char high = Character.MIN_VALUE;
        for (int i = 0; i < a.length(); i++) {
            char c = a.charAt(i);
            if (c < low) {
                low = c;
            }
            if (c > high) {
                high = c;
            }
        }
        for (int i = 0; i < b.length(); i++) {
            char c = b.charAt(i);
            if (c < low) {
                low = c;
            }
            if (c > high) {
                high = c;
            }
        }
        if (low > high) { // both empty (defensive)
            return Alphabet.ofArray(ALLOWED_CHARS);
        }
        if (low == high) {
            low = low > ' ' ? (char) (low - 1) : low;
            high = high < Character.MAX_VALUE ? (char) (high + 1) : high;
        }
        return Alphabet.ofRange(low, high);
    }

    private static boolean allInSortedArray(String s, char[] sortedChars)
    {
        for (int i = 0; i < s.length(); i++) {
            if (Arrays.binarySearch(sortedChars, s.charAt(i)) < 0) {
                return false;
            }
        }
        return true;
    }

    private static boolean allPrintableAscii(String s)
    {
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c < 0x20 || c > 0x7E) {
                return false;
            }
        }
        return true;
    }

    private static BigInteger encodeToBigInteger(String s, int width, Alphabet alphabet)
    {
        BigInteger base = BigInteger.valueOf(alphabet.size());
        BigInteger value = BigInteger.ZERO;
        for (int i = 0; i < width; i++) {
            int digit = i < s.length() ? alphabet.indexOf(s.charAt(i)) : 0;
            value = value.multiply(base).add(BigInteger.valueOf(digit));
        }
        return value;
    }

    private static String decodeFromBigInteger(BigInteger value, int width, Alphabet alphabet)
    {
        BigInteger base = BigInteger.valueOf(alphabet.size());
        char[] chars = new char[width];
        BigInteger current = value;
        for (int i = width - 1; i >= 0; i--) {
            BigInteger[] divRem = current.divideAndRemainder(base);
            chars[i] = alphabet.charAt(divRem[1].intValue());
            current = divRem[0];
        }
        return new String(chars);
    }

    private static final class Alphabet
    {
        private final char[] chars;
        private final char rangeStart;
        private final int size;

        private Alphabet(char[] chars, char rangeStart, int size)
        {
            this.chars = chars;
            this.rangeStart = rangeStart;
            this.size = size;
        }

        static Alphabet ofArray(char[] sortedChars)
        {
            return new Alphabet(sortedChars, (char) 0, sortedChars.length);
        }

        static Alphabet ofRange(char start, char end)
        {
            return new Alphabet(null, start, end - start + 1);
        }

        int size()
        {
            return size;
        }

        int indexOf(char c)
        {
            if (chars != null) {
                int idx = Arrays.binarySearch(chars, c);
                if (idx >= 0) {
                    return idx;
                }
                int insertionPoint = -idx - 1;
                return Math.min(insertionPoint, chars.length - 1);
            }
            int offset = c - rangeStart;
            if (offset < 0) {
                return 0;
            }
            return Math.min(offset, size - 1);
        }

        char charAt(int index)
        {
            return chars != null ? chars[index] : (char) (rangeStart + index);
        }
    }

    /**
     * Build a query that returns the pre-calculated split points
     */
    static String buildStringSplitPointQuery(String splitPK, DataBaseType databaseType, List<Object> splitPoints)
    {
        if (splitPoints.isEmpty()) {
            return "";
        }

        StringJoiner unionQuery = new StringJoiner(" UNION ");
        String template = databaseType == DataBaseType.Oracle
                ? "SELECT '%s' AS %s FROM DUAL"
                : "SELECT '%s' AS %s";
        for (Object point : splitPoints) {
            unionQuery.add(String.format(template, escapeSqlLiteral(String.valueOf(point)), splitPK));
        }
        return String.format("SELECT * FROM (%s) t ORDER BY %s", unionQuery, splitPK);
    }
}
