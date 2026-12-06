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

package com.wgzhao.addax.plugin.reader.clickhousereader;

import com.wgzhao.addax.core.base.Key;
import com.wgzhao.addax.core.element.Column;
import com.wgzhao.addax.core.element.StringColumn;
import com.wgzhao.addax.core.element.TimestampColumn;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.plugin.RecordSender;
import com.wgzhao.addax.core.spi.ErrorCode;
import com.wgzhao.addax.core.spi.Reader;
import com.wgzhao.addax.core.util.Configuration;
import com.wgzhao.addax.rdbms.reader.CommonRdbmsReader;
import com.wgzhao.addax.rdbms.util.DataBaseType;

import java.io.UnsupportedEncodingException;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZonedDateTime;
import java.util.List;

import static com.wgzhao.addax.core.base.Constant.DEFAULT_FETCH_SIZE;

/** Click House Reader. */
public class ClickHouseReader
        extends Reader
{

    private static final DataBaseType DATABASE_TYPE = DataBaseType.ClickHouse;

    /** Job. */
    public static class Job
            extends Reader.Job
    {

        private Configuration originalConfig = null;
        private CommonRdbmsReader.Job commonRdbmsReaderJob;

        @Override
        public void init()
        {
            this.originalConfig = super.getPluginJobConf();
            int fetchSize = this.originalConfig.getInt(Key.FETCH_SIZE, DEFAULT_FETCH_SIZE);
            if (fetchSize < 1) {
                throw AddaxException.asAddaxException(ErrorCode.ILLEGAL_VALUE,
                        "The configured fetchSize [" + fetchSize + "] must be greater than or equal to 1");
            }
            this.originalConfig.set(Key.FETCH_SIZE, fetchSize);

            this.commonRdbmsReaderJob = new CommonRdbmsReader.Job(DATABASE_TYPE);
            this.originalConfig = this.commonRdbmsReaderJob.init(this.originalConfig);
        }

        @Override
        public void preCheck()
        {
            this.commonRdbmsReaderJob.preCheck(this.originalConfig, DATABASE_TYPE);
        }

        @Override
        public List<Configuration> split(int adviceNumber)
        {
            return this.commonRdbmsReaderJob.split(this.originalConfig, adviceNumber);
        }

        @Override
        public void post()
        {
            this.commonRdbmsReaderJob.post(this.originalConfig);
        }

        @Override
        public void destroy()
        {
            this.commonRdbmsReaderJob.destroy(this.originalConfig);
        }
    }

    /** Task. */
    public static class Task
            extends Reader.Task
    {

        private Configuration readerSliceConfig;
        private CommonRdbmsReader.Task commonRdbmsReaderTask;

        @Override
        public void init()
        {
            this.readerSliceConfig = super.getPluginJobConf();
            this.commonRdbmsReaderTask = new CommonRdbmsReader.Task(DATABASE_TYPE, super.getTaskGroupId(), super.getTaskId())
            {
                private ResultSetMetaData cachedMetaData;
                private boolean[] cachedIsDateTime;

                @Override
                protected Column createColumn(ResultSet rs, ResultSetMetaData metaData, int i)
                        throws SQLException, UnsupportedEncodingException
                {
                    int dataType = columnType(metaData, i);
                    // clickhouse-jdbc returns java.time types for DateTime/DateTime64 columns
                    if (dataType == Types.TIMESTAMP) {
                        return toTimestampColumn(rs, i);
                    }
                    else if (dataType == Types.OTHER) {
                        if (isDateTimeColumn(metaData, i)) {
                            return toTimestampColumn(rs, i);
                        }
                        Object value = rs.getObject(i);
                        return new StringColumn(value == null ? null : value.toString());
                    }
                    else {
                        return super.createColumn(rs, metaData, i);
                    }
                }

                private boolean isDateTimeColumn(ResultSetMetaData metaData, int i)
                        throws SQLException
                {
                    if (cachedMetaData != metaData) {
                        int columnCount = metaData.getColumnCount();
                        boolean[] dateTimeFlags = new boolean[columnCount + 1];
                        for (int k = 1; k <= columnCount; k++) {
                            String typeName = metaData.getColumnTypeName(k);
                            dateTimeFlags[k] = typeName != null
                                    && (typeName.startsWith("DateTime") || typeName.startsWith("Nullable(DateTime"));
                        }
                        cachedIsDateTime = dateTimeFlags;
                        cachedMetaData = metaData;
                    }
                    return cachedIsDateTime[i];
                }

                private TimestampColumn toTimestampColumn(ResultSet rs, int i)
                        throws SQLException
                {
                    Object value = rs.getObject(i);
                    if (value == null) {
                        return new TimestampColumn((Timestamp) null);
                    }
                    if (value instanceof LocalDateTime ldt) {
                        return new TimestampColumn(Timestamp.valueOf(ldt));
                    }
                    if (value instanceof OffsetDateTime odt) {
                        return new TimestampColumn(Timestamp.from(odt.toInstant()));
                    }
                    if (value instanceof ZonedDateTime zdt) {
                        return new TimestampColumn(Timestamp.from(zdt.toInstant()));
                    }
                    if (value instanceof Timestamp ts) {
                        return new TimestampColumn(ts);
                    }
                    return new TimestampColumn(rs.getTimestamp(i));
                }
            };
            this.commonRdbmsReaderTask.init(this.readerSliceConfig);
        }

        @Override
        public void startRead(RecordSender recordSender)
        {
            int fetchSize = this.readerSliceConfig.getInt(Key.FETCH_SIZE);

            this.commonRdbmsReaderTask.startRead(this.readerSliceConfig, recordSender,
                    super.getTaskPluginCollector(), fetchSize);
        }

        @Override
        public void post()
        {
            this.commonRdbmsReaderTask.post(this.readerSliceConfig);
        }

        @Override
        public void destroy()
        {
            this.commonRdbmsReaderTask.destroy(this.readerSliceConfig);
        }
    }
}
