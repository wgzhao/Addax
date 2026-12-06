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
import com.wgzhao.addax.core.element.BoolColumn;
import com.wgzhao.addax.core.element.BytesColumn;
import com.wgzhao.addax.core.element.Column;
import com.wgzhao.addax.core.element.DateColumn;
import com.wgzhao.addax.core.element.DoubleColumn;
import com.wgzhao.addax.core.element.LongColumn;
import com.wgzhao.addax.core.element.StringColumn;
import com.wgzhao.addax.core.element.Record;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.plugin.RecordSender;
import com.wgzhao.addax.core.statistics.PerfRecord;
import com.wgzhao.addax.core.util.Configuration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.Date;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Time;
import java.sql.Timestamp;
import java.sql.Types;

import static com.wgzhao.addax.core.spi.ErrorCode.EXECUTE_FAIL;
import static com.wgzhao.addax.core.spi.ErrorCode.NOT_SUPPORT_TYPE;

/** HBase20x SQLReader Task. */
public class HBase20xSQLReaderTask
{
    private static final Logger LOG = LoggerFactory.getLogger(HBase20xSQLReaderTask.class);
    private static final int DEFAULT_FETCH_SIZE = 1000;

    private final Configuration readerConfig;
    private final int taskGroupId;
    private final int taskId;

    /** Hbase20xsqlreadertask. */
    public HBase20xSQLReaderTask(Configuration config, int taskGroupId, int taskId)
    {
        this.readerConfig = config;
        this.taskGroupId = taskGroupId;
        this.taskId = taskId;
    }

    /** Readrecord. */
    public void readRecord(RecordSender recordSender)
    {
        String querySql = readerConfig.getString(HBaseConstant.QUERY_SQL_PER_SPLIT);
        LOG.info("Begin to read record by Sql: [{}].", querySql);
        HBase20SQLReaderHelper helper = new HBase20SQLReaderHelper(readerConfig);
        Connection conn = helper.getConnection(readerConfig.getString(HBaseKey.QUERY_SERVER_ADDRESS),
                readerConfig.getString(HBaseKey.SERIALIZATION_NAME, HBaseConstant.DEFAULT_SERIALIZATION));
        Statement statement = null;
        ResultSet resultSet = null;
        PerfRecord queryPerfRecord = new PerfRecord(taskGroupId, taskId, PerfRecord.PHASE.SQL_QUERY);
        try {
            statement = conn.createStatement();
            statement.setFetchSize(DEFAULT_FETCH_SIZE);
            queryPerfRecord.start();
            resultSet = statement.executeQuery(querySql);
            queryPerfRecord.end();

            ResultSetMetaData meta = resultSet.getMetaData();
            int columnNum = meta.getColumnCount();
            int[] columnTypes = new int[columnNum + 1];
            for (int i = 1; i <= columnNum; i++) {
                columnTypes[i] = meta.getColumnType(i);
            }

            PerfRecord allResultPerfRecord = new PerfRecord(taskGroupId, taskId, PerfRecord.PHASE.RESULT_NEXT_ALL);
            allResultPerfRecord.start();
            long rsNextUsedTime = 0;
            long lastTime = System.nanoTime();

            while (resultSet.next()) {
                rsNextUsedTime += (System.nanoTime() - lastTime);
                Record record = recordSender.createRecord();
                for (int i = 1; i <= columnNum; i++) {
                    Column column = this.convertPhoenixValueToAddaxColumn(columnTypes[i], resultSet, i);
                    record.addColumn(column);
                }
                recordSender.sendToWriter(record);
                lastTime = System.nanoTime();
            }
            allResultPerfRecord.end(rsNextUsedTime);
            LOG.info("Finished read record by Sql: [{}].", querySql);
        }
        catch (SQLException e) {
            queryPerfRecord.end();
            throw AddaxException.asAddaxException(
                    EXECUTE_FAIL, "Failed to query Phoenix via QueryServer.", e);
        }
        finally {
            helper.closeJdbc(conn, statement, resultSet);
        }
    }

    private Column convertPhoenixValueToAddaxColumn(int sqlType, ResultSet rs, int index)
            throws SQLException
    {
        switch (sqlType) {
            case Types.CHAR:
            case Types.VARCHAR:
            case Types.NCHAR:
            case Types.NVARCHAR:
            case Types.LONGVARCHAR:
                return new StringColumn(rs.getString(index));
            case Types.BINARY:
            case Types.VARBINARY:
            case Types.LONGVARBINARY:
                return new BytesColumn(rs.getBytes(index));
            case Types.BOOLEAN: {
                boolean value = rs.getBoolean(index);
                return rs.wasNull() ? new BoolColumn((Boolean) null) : new BoolColumn(value);
            }
            case Types.TINYINT:
            case Types.SMALLINT:
            case Types.INTEGER:
            case Types.BIGINT:
            case HBaseConstant.TYPE_UNSIGNED_TINYINT:
            case HBaseConstant.TYPE_UNSIGNED_SMALLINT:
            case HBaseConstant.TYPE_UNSIGNED_INTEGER:
            case HBaseConstant.TYPE_UNSIGNED_LONG: {
                Object value = rs.getObject(index);
                if (value == null) {
                    return new LongColumn((Long) null);
                }
                return value instanceof Number n ? new LongColumn(n.longValue()) : new LongColumn(value.toString());
            }
            case Types.FLOAT:
            case Types.REAL:
            case Types.DOUBLE:
            case Types.NUMERIC:
            case Types.DECIMAL: {
                Object value = rs.getObject(index);
                if (value == null) {
                    return new DoubleColumn((Double) null);
                }
                if (value instanceof BigDecimal bd) {
                    return new DoubleColumn(bd);
                }
                return new DoubleColumn(value.toString());
            }
            case Types.DATE:
            case HBaseConstant.TYPE_UNSIGNED_DATE: {
                Date value = rs.getDate(index);
                return value == null ? new DateColumn() : new DateColumn(value);
            }
            case Types.TIME:
            case HBaseConstant.TYPE_UNSIGNED_TIME: {
                Time value = rs.getTime(index);
                return value == null ? new DateColumn() : new DateColumn(value);
            }
            case Types.TIMESTAMP:
            case HBaseConstant.TYPE_UNSIGNED_TIMESTAMP: {
                Timestamp value = rs.getTimestamp(index);
                return value == null ? new DateColumn() : new DateColumn(value);
            }
            default:
                throw AddaxException.asAddaxException(
                        NOT_SUPPORT_TYPE, "Unsupported Phoenix SQL type: " + sqlType);
        }
    }
}
