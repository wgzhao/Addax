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

package com.wgzhao.addax.plugin.reader.postgresqlreader;

import com.wgzhao.addax.core.element.BytesColumn;
import com.wgzhao.addax.core.element.Column;
import com.wgzhao.addax.core.element.DoubleColumn;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.plugin.RecordSender;
import com.wgzhao.addax.core.spi.Reader;
import com.wgzhao.addax.core.util.Configuration;
import com.wgzhao.addax.rdbms.reader.CommonRdbmsReader;
import com.wgzhao.addax.rdbms.util.BitUtil;
import com.wgzhao.addax.rdbms.util.DataBaseType;

import java.io.UnsupportedEncodingException;
import java.math.BigDecimal;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.util.List;

import static com.wgzhao.addax.core.base.Constant.DEFAULT_FETCH_SIZE;
import static com.wgzhao.addax.core.base.Key.FETCH_SIZE;
import static com.wgzhao.addax.core.spi.ErrorCode.ILLEGAL_VALUE;

/** Postgresql Reader. */
public class PostgresqlReader
        extends Reader
{

    private static final DataBaseType DATABASE_TYPE = DataBaseType.PostgreSQL;

    /** Job. */
    public static class Job
            extends Reader.Job
    {
        private Configuration originalConfig;
        private CommonRdbmsReader.Job commonRdbmsReaderMaster;

        @Override
        public void init()
        {
            this.originalConfig = super.getPluginJobConf();
            int fetchSize = this.originalConfig.getInt(FETCH_SIZE, DEFAULT_FETCH_SIZE);
            if (fetchSize < 1) {
                throw AddaxException.asAddaxException(ILLEGAL_VALUE, "the fetchSize can not be less than 1.");
            }
            this.originalConfig.set(FETCH_SIZE, fetchSize);

            this.commonRdbmsReaderMaster = new CommonRdbmsReader.Job(DATABASE_TYPE);
            this.originalConfig = this.commonRdbmsReaderMaster.init(this.originalConfig);
        }

        @Override
        public void preCheck()
        {
            this.commonRdbmsReaderMaster.preCheck(this.originalConfig, DATABASE_TYPE);
        }

        @Override
        public List<Configuration> split(int adviceNumber)
        {
            return this.commonRdbmsReaderMaster.split(this.originalConfig, adviceNumber);
        }

        @Override
        public void post()
        {
            this.commonRdbmsReaderMaster.post(this.originalConfig);
        }

        @Override
        public void destroy()
        {
            this.commonRdbmsReaderMaster.destroy(this.originalConfig);
        }
    }

    /** Task. */
    public static class Task
            extends Reader.Task
    {

        private Configuration readerSliceConfig;
        private CommonRdbmsReader.Task commonRdbmsReaderSlave;

        @Override
        public void init()
        {
            this.readerSliceConfig = super.getPluginJobConf();
            this.commonRdbmsReaderSlave = new CommonRdbmsReader.Task(DATABASE_TYPE, super.getTaskGroupId(), super.getTaskId())
            {
                private ResultSetMetaData cachedMetaData;
                private boolean[] cachedIsMoney;
                private boolean[] cachedIsMultiBit;
                private int[] cachedBitPrecision;

                @Override
                protected Column createColumn(ResultSet rs, ResultSetMetaData metaData, int i)
                        throws SQLException, UnsupportedEncodingException
                {
                    if (cachedMetaData != metaData) {
                        int columnCount = metaData.getColumnCount();
                        boolean[] isMoney = new boolean[columnCount + 1];
                        boolean[] isMultiBit = new boolean[columnCount + 1];
                        int[] bitPrecision = new int[columnCount + 1];
                        for (int k = 1; k <= columnCount; k++) {
                            int colType = columnType(metaData, k);
                            if (colType == Types.DOUBLE && metaData.isCurrency(k)) {
                                isMoney[k] = true;
                            }
                            else if (colType == Types.BIT) {
                                int precision = metaData.getPrecision(k);
                                if (precision != 1) {
                                    isMultiBit[k] = true;
                                    bitPrecision[k] = precision;
                                }
                            }
                        }
                        cachedIsMoney = isMoney;
                        cachedIsMultiBit = isMultiBit;
                        cachedBitPrecision = bitPrecision;
                        cachedMetaData = metaData;
                    }

                    if (cachedIsMoney[i]) {
                        String raw = rs.getString(i);
                        if (raw == null) {
                            return new DoubleColumn((BigDecimal) null);
                        }
                        // money type carries a locale-dependent currency symbol, sign, grouping, and decimal separator
                        return new DoubleColumn(parseMoney(raw));
                    }
                    if (cachedIsMultiBit[i]) {
                        // pgjdbc hands over the printable form of a bit(n) value while the other
                        // drivers return it packed, so normalize it here and let the writers see
                        // one convention; a value without a declared width (a function result,
                        // for instance) is packed by its own length
                        String bits = rs.getString(i);
                        int precision = cachedBitPrecision[i];
                        return new BytesColumn(bits == null ? null
                                : BitUtil.toPackedBytes(BitUtil.parseBitString(bits),
                                        precision > 1 ? precision : Math.max(1, bits.trim().length())));
                    }
                    return super.createColumn(rs, metaData, i);
                }
            };
            this.commonRdbmsReaderSlave.init(this.readerSliceConfig);
        }

        /**
         * Parses a PostgreSQL {@code money} string formatted under any {@code lc_monetary}
         * locale (US dot-decimal, European comma-decimal, space/NBSP/apostrophe grouping,
         * 0-decimal currencies like JPY, and prefix/suffix/parenthesized signs) into an exact
         * {@link BigDecimal} so full 64-bit money precision is preserved and malformed strings
         * fail closed as dirty records.
         */
        static BigDecimal parseMoney(String raw)
        {
            String trimmed = raw.trim();
            int len = trimmed.length();
            int firstDigit = -1;
            int lastDigit = -1;
            for (int i = 0; i < len; i++) {
                char c = trimmed.charAt(i);
                if (c >= '0' && c <= '9') {
                    if (firstDigit < 0) {
                        firstDigit = i;
                    }
                    lastDigit = i;
                }
            }
            if (firstDigit < 0) {
                throw new NumberFormatException("Invalid PostgreSQL money value: " + raw);
            }

            // Currency symbols live outside [firstDigit, lastDigit], so scanning only the
            // outer slices avoids confusing dots inside symbols like "Fr." or "kr." with
            // numeric separators while still catching every POSIX n_sign_posn layout.
            int openParens = 0;
            int closeParens = 0;
            int minusCount = 0;
            for (int i = 0; i < firstDigit; i++) {
                char c = trimmed.charAt(i);
                if (c == '(') {
                    openParens++;
                }
                else if (c == ')') {
                    throw new NumberFormatException("Invalid PostgreSQL money value: " + raw);
                }
                else if (c == '-' || c == '\u2212') {
                    minusCount++;
                }
            }
            for (int i = lastDigit + 1; i < len; i++) {
                char c = trimmed.charAt(i);
                if (c == ')') {
                    closeParens++;
                }
                else if (c == '(') {
                    throw new NumberFormatException("Invalid PostgreSQL money value: " + raw);
                }
                else if (c == '-' || c == '\u2212') {
                    minusCount++;
                }
            }
            if (openParens != closeParens || openParens > 1 || minusCount > 1 || (openParens > 0 && minusCount > 0)) {
                throw new NumberFormatException("Invalid PostgreSQL money value: " + raw);
            }
            boolean negative = openParens == 1 || minusCount == 1;

            int dotCount = 0;
            int lastDot = -1;
            int commaCount = 0;
            int lastComma = -1;
            boolean hasSpaceGrouping = false;
            boolean hasApostropheGrouping = false;
            int lastOtherGrouping = -1;
            boolean prevWasSep = false;

            for (int i = firstDigit; i <= lastDigit; i++) {
                char c = trimmed.charAt(i);
                if (c >= '0' && c <= '9') {
                    prevWasSep = false;
                    continue;
                }
                if (prevWasSep) {
                    throw new NumberFormatException("Invalid PostgreSQL money value: " + raw);
                }
                prevWasSep = true;
                if (c == '.') {
                    dotCount++;
                    lastDot = i;
                }
                else if (c == ',') {
                    commaCount++;
                    lastComma = i;
                }
                else if (Character.isWhitespace(c) || Character.isSpaceChar(c)) {
                    hasSpaceGrouping = true;
                    lastOtherGrouping = i;
                }
                else if (c == '\'' || c == '\u2019') {
                    hasApostropheGrouping = true;
                    lastOtherGrouping = i;
                }
                else {
                    throw new NumberFormatException("Invalid PostgreSQL money value: " + raw);
                }
            }

            if (hasSpaceGrouping && hasApostropheGrouping) {
                throw new NumberFormatException("Invalid PostgreSQL money value: " + raw);
            }
            boolean hasOtherGrouping = hasSpaceGrouping || hasApostropheGrouping;

            int decimalIdx;
            if (dotCount > 0 && commaCount > 0) {
                if (hasOtherGrouping) {
                    throw new NumberFormatException("Invalid PostgreSQL money value: " + raw);
                }
                if (lastDot > lastComma) {
                    if (dotCount != 1) {
                        throw new NumberFormatException("Invalid PostgreSQL money value: " + raw);
                    }
                    validateGrouping(trimmed, firstDigit, lastDot, raw);
                    decimalIdx = lastDot;
                }
                else {
                    if (commaCount != 1) {
                        throw new NumberFormatException("Invalid PostgreSQL money value: " + raw);
                    }
                    validateGrouping(trimmed, firstDigit, lastComma, raw);
                    decimalIdx = lastComma;
                }
            }
            else if (dotCount > 1 || commaCount > 1) {
                if (hasOtherGrouping) {
                    throw new NumberFormatException("Invalid PostgreSQL money value: " + raw);
                }
                validateGrouping(trimmed, firstDigit, lastDigit + 1, raw);
                decimalIdx = -1;
            }
            else if (dotCount == 1 || commaCount == 1) {
                int sepIdx = dotCount == 1 ? lastDot : lastComma;
                if (hasOtherGrouping) {
                    if (sepIdx < lastOtherGrouping) {
                        throw new NumberFormatException("Invalid PostgreSQL money value: " + raw);
                    }
                    validateGrouping(trimmed, firstDigit, sepIdx, raw);
                    decimalIdx = sepIdx;
                }
                else {
                    int intLen = sepIdx - firstDigit;
                    int fracLen = lastDigit - sepIdx;
                    // A single separator followed by 3 digits with a non-zero 1..3 digit prefix
                    // matches 0-decimal locales (e.g. JPY "￥1,234", CLP "$1.234"); all 2-decimal
                    // locales carry 2 fractional digits, and 3-decimal values < 1 start with "0".
                    if (fracLen == 3 && intLen <= 3 && !(intLen == 1 && trimmed.charAt(firstDigit) == '0')) {
                        decimalIdx = -1;
                    }
                    else {
                        decimalIdx = sepIdx;
                    }
                }
            }
            else {
                if (hasOtherGrouping) {
                    validateGrouping(trimmed, firstDigit, lastDigit + 1, raw);
                }
                decimalIdx = -1;
            }

            StringBuilder normalized = new StringBuilder(lastDigit - firstDigit + 2);
            if (negative) {
                normalized.append('-');
            }
            for (int i = firstDigit; i <= lastDigit; i++) {
                char c = trimmed.charAt(i);
                if (c >= '0' && c <= '9') {
                    normalized.append(c);
                }
                else if (i == decimalIdx) {
                    normalized.append('.');
                }
            }
            return new BigDecimal(normalized.toString());
        }

        /**
         * Validates that every thousands-grouped digit run inside {@code [start, end)} follows
         * standard monetary grouping (1..3 leading digits, 2 or 3 middle digits to support
         * Indian 2-2-3 grouping, and 3 trailing digits) so malformed values fail closed.
         */
        private static void validateGrouping(String text, int start, int end, String raw)
        {
            int groupLen = 0;
            boolean firstGroup = true;
            for (int i = start; i < end; i++) {
                char c = text.charAt(i);
                if (c >= '0' && c <= '9') {
                    groupLen++;
                }
                else {
                    if (firstGroup) {
                        if (groupLen < 1 || groupLen > 3) {
                            throw new NumberFormatException("Invalid PostgreSQL money value: " + raw);
                        }
                        firstGroup = false;
                    }
                    else if (groupLen != 2 && groupLen != 3) {
                        throw new NumberFormatException("Invalid PostgreSQL money value: " + raw);
                    }
                    groupLen = 0;
                }
            }
            if (groupLen != 3) {
                throw new NumberFormatException("Invalid PostgreSQL money value: " + raw);
            }
        }

        @Override
        public void startRead(RecordSender recordSender)
        {
            int fetchSize = this.readerSliceConfig.getInt(FETCH_SIZE);

            this.commonRdbmsReaderSlave.startRead(this.readerSliceConfig, recordSender,
                    super.getTaskPluginCollector(), fetchSize);
        }

        @Override
        public void post()
        {
            this.commonRdbmsReaderSlave.post(this.readerSliceConfig);
        }

        @Override
        public void destroy()
        {
            this.commonRdbmsReaderSlave.destroy(this.readerSliceConfig);
        }
    }
}
