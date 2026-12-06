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
                            return new DoubleColumn((Double) null);
                        }
                        // money type carries a currency symbol, optional negative sign/parens, and thousands separators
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

        private static double parseMoney(String raw)
        {
            String trimmed = raw.trim();
            boolean negative = (trimmed.startsWith("(") && trimmed.endsWith(")")) || trimmed.indexOf('-') >= 0;
            StringBuilder numeric = new StringBuilder(trimmed.length());
            if (negative) {
                numeric.append('-');
            }
            for (int idx = 0; idx < trimmed.length(); idx++) {
                char c = trimmed.charAt(idx);
                if ((c >= '0' && c <= '9') || c == '.') {
                    numeric.append(c);
                }
            }
            return Double.parseDouble(numeric.toString());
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
