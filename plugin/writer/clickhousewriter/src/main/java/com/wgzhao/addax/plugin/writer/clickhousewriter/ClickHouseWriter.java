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

package com.wgzhao.addax.plugin.writer.clickhousewriter;

import com.wgzhao.addax.core.element.Column;
import com.wgzhao.addax.core.element.DateColumn;
import com.wgzhao.addax.core.plugin.RecordReceiver;
import com.wgzhao.addax.core.spi.Writer;
import com.wgzhao.addax.core.util.Configuration;
import com.wgzhao.addax.rdbms.util.DataBaseType;
import com.wgzhao.addax.rdbms.writer.CommonRdbmsWriter;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.Types;
import java.text.SimpleDateFormat;
import java.time.format.DateTimeFormatter;
import java.util.List;

import static com.wgzhao.addax.core.base.Constant.DEFAULT_DATE_FORMAT;

/** Click House Writer. */
public class ClickHouseWriter
        extends Writer
{
    private static final DataBaseType DATABASE_TYPE = DataBaseType.ClickHouse;
    private static final DateTimeFormatter ISO_DATE_FORMATTER = DateTimeFormatter.ofPattern(DEFAULT_DATE_FORMAT);

    private static String unwrapTypeName(String typeName)
    {
        if (typeName == null) {
            return null;
        }
        String unwrapped = typeName.trim();
        while (true) {
            if (unwrapped.startsWith("Nullable(") && unwrapped.endsWith(")")) {
                unwrapped = unwrapped.substring("Nullable(".length(), unwrapped.length() - 1).trim();
            }
            else if (unwrapped.startsWith("LowCardinality(") && unwrapped.endsWith(")")) {
                unwrapped = unwrapped.substring("LowCardinality(".length(), unwrapped.length() - 1).trim();
            }
            else {
                return unwrapped;
            }
        }
    }

    /** Job. */
    public static class Job
            extends Writer.Job
    {
        private Configuration originalConfig = null;
        private CommonRdbmsWriter.Job commonRdbmsWriterMaster;

        @Override
        public void init()
        {
            this.originalConfig = super.getPluginJobConf();
            this.commonRdbmsWriterMaster = new CommonRdbmsWriter.Job(DATABASE_TYPE);
            this.commonRdbmsWriterMaster.init(this.originalConfig);
        }

        @Override
        public void prepare()
        {
            this.commonRdbmsWriterMaster.prepare(this.originalConfig);
        }

        @Override
        public List<Configuration> split(int mandatoryNumber)
        {
            return this.commonRdbmsWriterMaster.split(this.originalConfig, mandatoryNumber);
        }

        @Override
        public void post()
        {
            this.commonRdbmsWriterMaster.post(this.originalConfig);
        }

        @Override
        public void destroy()
        {
            this.commonRdbmsWriterMaster.destroy(this.originalConfig);
        }
    }

    /** Task. */
    public static class Task
            extends Writer.Task
    {
        private Configuration writerSliceConfig;

        private CommonRdbmsWriter.Task commonRdbmsWriterSlave;

        @Override
        public void init()
        {
            this.writerSliceConfig = super.getPluginJobConf();

            this.commonRdbmsWriterSlave = new CommonRdbmsWriter.Task(DATABASE_TYPE)
            {
                @Override
                protected PreparedStatement fillPreparedStatementColumnType(PreparedStatement preparedStatement, int columnIndex,
                        int columnSqlType, Column column)
                        throws SQLException
                {
                    if (column == null || column.getRawData() == null) {
                        preparedStatement.setObject(columnIndex, null);
                        return preparedStatement;
                    }

                    if (columnSqlType == Types.TIMESTAMP) {
                        String columnTypeName = unwrapTypeName((String) this.resultSetMetaData.get(columnIndex).get("typeName"));
                        if (columnTypeName != null
                                && (columnTypeName.startsWith("DateTime64(") || columnTypeName.startsWith("DateTime("))) {
                            if (column instanceof DateColumn dateCol) {
                                preparedStatement.setObject(columnIndex, dateCol.asLocalDateTime());
                            }
                            else {
                                preparedStatement.setObject(columnIndex, column.asTimestamp()); //setTimestamp is slow and not recommended
                            }
                        }
                        else if ("DateTime".equals(columnTypeName)) {
                            // bare DateTime has no timezone suffix; format in JVM timezone rather than ColumnCast's default GMT+8
                            if (column instanceof DateColumn dateCol) {
                                preparedStatement.setString(columnIndex, ISO_DATE_FORMATTER.format(dateCol.asLocalDateTime()));
                            }
                            else {
                                SimpleDateFormat sdf = new SimpleDateFormat(DEFAULT_DATE_FORMAT);
                                preparedStatement.setString(columnIndex, sdf.format(column.asDate()));
                            }
                        }
                        else {
                            preparedStatement.setString(columnIndex, column.asString());
                        }
                        return preparedStatement;
                    }
                    if (columnSqlType == Types.BIGINT) {
                        // the big int type in clickhouse is 64 bit, it can not be cast to java long directly
                        preparedStatement.setObject(columnIndex, column.asBigInteger());
                        return preparedStatement;
                    }
                    return super.fillPreparedStatementColumnType(preparedStatement, columnIndex, columnSqlType, column);
                }
            };

            this.commonRdbmsWriterSlave.init(this.writerSliceConfig);
        }

        @Override
        public void prepare()
        {
            this.commonRdbmsWriterSlave.prepare(this.writerSliceConfig);
        }

        @Override
        public void startWrite(RecordReceiver recordReceiver)
        {
            this.commonRdbmsWriterSlave.startWrite(recordReceiver, this.writerSliceConfig, super.getTaskPluginCollector(), false);
        }

        @Override
        public void post()
        {
            this.commonRdbmsWriterSlave.post(this.writerSliceConfig);
        }

        @Override
        public void destroy()
        {
            this.commonRdbmsWriterSlave.destroy(this.writerSliceConfig);
        }
    }
}