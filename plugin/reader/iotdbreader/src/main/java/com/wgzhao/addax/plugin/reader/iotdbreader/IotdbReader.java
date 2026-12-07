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

package com.wgzhao.addax.plugin.reader.iotdbreader;

import com.wgzhao.addax.core.base.Key;
import com.wgzhao.addax.core.element.Record;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.plugin.RecordSender;
import com.wgzhao.addax.core.spi.Reader;
import com.wgzhao.addax.core.util.Configuration;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Types;
import java.util.ArrayList;
import java.util.List;

import static com.wgzhao.addax.core.spi.ErrorCode.CONFIG_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.EXECUTE_FAIL;
import static com.wgzhao.addax.core.spi.ErrorCode.ILLEGAL_VALUE;
import static com.wgzhao.addax.core.spi.ErrorCode.REQUIRED_VALUE;

/** Apache IoTDB reader. */
public class IotdbReader
        extends Reader
{
    /** Job. */
    public static class Job
            extends Reader.Job
    {
        private static final Logger LOG = LoggerFactory.getLogger(Job.class);

        private Configuration originalConfig;
        private String jdbcUrl;
        private String username;
        private String password;
        private String dialect;
        private String where;
        private String device;
        private List<String> measurements;
        private String table;
        private List<String> columns;
        private List<String> querySqls;
        private List<long[]> ranges;
        private int timeColumnPosition;
        private int fetchSize;

        @Override
        public void init()
        {
            this.originalConfig = getPluginJobConf();
            this.username = StringUtils.trimToNull(this.originalConfig.getString(Key.USERNAME));
            if (this.username == null) {
                throw AddaxException.asAddaxException(REQUIRED_VALUE, "The parameter [username] is required.");
            }
            this.password = this.originalConfig.getString(Key.PASSWORD, "");

            Configuration connection = IotdbReaderUtil.connectionConfig(this.originalConfig);
            this.jdbcUrl = IotdbReaderUtil.jdbcUrl(connection);
            if (this.jdbcUrl == null) {
                throw AddaxException.asAddaxException(REQUIRED_VALUE, "The parameter [connection.jdbcUrl] is required.");
            }
            this.dialect = IotdbReaderUtil.resolveDialect(this.originalConfig, this.jdbcUrl);
            this.jdbcUrl = IotdbReaderUtil.appendDialect(this.jdbcUrl, this.dialect);

            this.fetchSize = this.originalConfig.getInt(Key.FETCH_SIZE, 10000);
            if (this.fetchSize <= 0) {
                throw AddaxException.asAddaxException(ILLEGAL_VALUE, "The parameter [fetchSize] must be greater than zero.");
            }
            this.timeColumnPosition = this.originalConfig.getInt(IotdbKey.TIME_COLUMN_POSITION, 0);
            if (this.timeColumnPosition < 0) {
                throw AddaxException.asAddaxException(ILLEGAL_VALUE,
                        "The parameter [" + IotdbKey.TIME_COLUMN_POSITION + "] must not be negative.");
            }
            this.where = IotdbReaderUtil.stripSemicolon(this.originalConfig.getString(Key.WHERE));

            this.querySqls = configuredQuerySqls(connection);
            this.ranges = IotdbReaderUtil.parseRanges(this.originalConfig);

            if (IotdbReaderUtil.isTable(this.dialect)) {
                IotdbReaderUtil.loadDriver();
                verifyTableDialect();
                if (this.querySqls.isEmpty()) {
                    this.table = singleTable(this.originalConfig, connection);
                    List<String> configuredColumns = IotdbReaderUtil.stringList(this.originalConfig, Key.COLUMN);
                    if (configuredColumns.isEmpty()) {
                        configuredColumns = IotdbReaderUtil.stringList(connection, Key.COLUMN);
                    }
                    this.columns = configuredColumns.isEmpty() ? List.of("*") : configuredColumns;
                    if (this.columns.size() > 1 && this.columns.contains("*")) {
                        throw AddaxException.asAddaxException(ILLEGAL_VALUE,
                                "The wildcard '*' cannot be combined with other columns.");
                    }
                }
            }
            else if (this.querySqls.isEmpty()) {
                this.device = StringUtils.trimToNull(this.originalConfig.getString(IotdbKey.DEVICE));
                if (this.device == null) {
                    throw AddaxException.asAddaxException(REQUIRED_VALUE,
                            "The parameter [" + IotdbKey.DEVICE + "] is required when querySql is not configured.");
                }
                this.measurements = IotdbReaderUtil.stringList(this.originalConfig, IotdbKey.MEASUREMENTS);
                if (this.measurements.isEmpty()) {
                    throw AddaxException.asAddaxException(REQUIRED_VALUE,
                            "The parameter [" + IotdbKey.MEASUREMENTS + "] is required when querySql is not configured.");
                }
                if (this.measurements.size() > 1 && this.measurements.contains("*")) {
                    throw AddaxException.asAddaxException(ILLEGAL_VALUE,
                            "The wildcard '*' cannot be combined with other measurements.");
                }
                if (!"*".equals(this.measurements.get(0))
                        && this.timeColumnPosition > this.measurements.size()) {
                    throw AddaxException.asAddaxException(ILLEGAL_VALUE,
                            "The parameter [" + IotdbKey.TIME_COLUMN_POSITION + "] is "
                                    + this.timeColumnPosition + " but only " + this.measurements.size()
                                    + " measurement column(s) are configured.");
                }
            }

            if (!this.querySqls.isEmpty() && !this.ranges.isEmpty()) {
                LOG.warn("querySql is configured, the time range split parameters are ignored.");
                this.ranges = new ArrayList<>();
            }
            LOG.info("IoTDB reader initialized, dialect={}, fetchSize={}, time ranges={}, querySql={}.",
                    this.dialect, this.fetchSize, this.ranges.size(), this.querySqls.size());
        }

        private static List<String> configuredQuerySqls(Configuration connection)
        {
            List<String> sqls = IotdbReaderUtil.stringList(connection, Key.QUERY_SQL);
            List<String> result = new ArrayList<>();
            for (String sql : sqls) {
                if (StringUtils.isNotBlank(sql)) {
                    result.add(sql.trim());
                }
            }
            return result;
        }

        private static String singleTable(Configuration conf, Configuration connection)
        {
            List<String> tables = IotdbReaderUtil.stringList(conf, Key.TABLE);
            if (tables.isEmpty()) {
                tables = IotdbReaderUtil.stringList(connection, Key.TABLE);
            }
            if (tables.isEmpty()) {
                throw AddaxException.asAddaxException(REQUIRED_VALUE, "The parameter [table] is required in table mode.");
            }
            if (tables.size() > 1) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        "The IoTDB reader supports one table per job, but " + tables.size() + " were configured.");
            }
            return tables.get(0);
        }

        private void verifyTableDialect()
        {
            // SELECT 1 is valid in the table dialect and fails to parse on the tree-only 1.x line
            try (Connection connection = DriverManager.getConnection(this.jdbcUrl, this.username, this.password);
                    Statement statement = connection.createStatement();
                    ResultSet ignored = statement.executeQuery("SELECT 1")) {
                LOG.debug("Verified that the target supports the IoTDB table model.");
            }
            catch (SQLException e) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        "The IoTDB table model requires a 2.x server (SELECT 1 failed: " + e.getMessage()
                                + "). Check the jdbcUrl, credentials and server version.", e);
            }
        }

        @Override
        public List<Configuration> split(int adviceNumber)
        {
            List<Configuration> slices = new ArrayList<>();
            if (!this.querySqls.isEmpty()) {
                for (String sql : this.querySqls) {
                    slices.add(newSlice(sql));
                }
                return slices;
            }

            if (this.ranges.isEmpty()) {
                slices.add(newSlice(buildQuery(null)));
                return slices;
            }

            for (long[] range : this.ranges) {
                slices.add(newSlice(buildQuery(range)));
            }
            return slices;
        }

        private Configuration newSlice(String querySql)
        {
            Configuration slice = this.originalConfig.clone();
            slice.set(Key.JDBC_URL, this.jdbcUrl);
            if (slice.get(Key.CONNECTION) != null) {
                slice.remove(Key.CONNECTION);
            }
            slice.set(Key.QUERY_SQL, querySql);
            slice.set(IotdbKey.SQL_DIALECT, this.dialect);
            slice.set(IotdbKey.TIME_COLUMN_POSITION, this.timeColumnPosition);
            slice.set(Key.FETCH_SIZE, this.fetchSize);
            slice.set(Key.USERNAME, this.username);
            slice.set(Key.PASSWORD, this.password);
            return slice;
        }

        private String buildQuery(long[] range)
        {
            if (IotdbReaderUtil.isTable(this.dialect)) {
                return IotdbReaderUtil.buildQuery(String.join(",", this.columns), this.table, this.where, range);
            }
            String select = this.measurements.size() == 1 && "*".equals(this.measurements.get(0))
                    ? "*" : String.join(",", this.measurements);
            return IotdbReaderUtil.buildQuery(select, this.device, this.where, range);
        }

        @Override
        public void post()
        {
            // no job-level resources
        }

        @Override
        public void destroy()
        {
            // no job-level resources
        }
    }

    /** Task. */
    public static class Task
            extends Reader.Task
    {
        private static final Logger LOG = LoggerFactory.getLogger(Task.class);

        private String jdbcUrl;
        private String username;
        private String password;
        private String querySql;
        private String dialect;
        private int timeColumnPosition;
        private int fetchSize;

        @Override
        public void init()
        {
            Configuration conf = getPluginJobConf();
            this.jdbcUrl = StringUtils.trimToNull(conf.getString(Key.JDBC_URL));
            if (this.jdbcUrl == null) {
                Configuration connection = IotdbReaderUtil.connectionConfig(conf);
                String configuredUrl = IotdbReaderUtil.jdbcUrl(connection);
                if (configuredUrl == null) {
                    throw AddaxException.asAddaxException(REQUIRED_VALUE, "The parameter [connection.jdbcUrl] is required.");
                }
                this.jdbcUrl = IotdbReaderUtil.appendDialect(configuredUrl,
                        IotdbReaderUtil.resolveDialect(conf, configuredUrl));
            }
            this.username = conf.getString(Key.USERNAME);
            this.password = conf.getString(Key.PASSWORD, "");
            this.querySql = StringUtils.trimToNull(conf.getString(Key.QUERY_SQL));
            if (this.querySql == null) {
                throw AddaxException.asAddaxException(REQUIRED_VALUE, "The SQL query for the reader task is empty.");
            }
            this.dialect = conf.getString(IotdbKey.SQL_DIALECT, IotdbReaderUtil.TREE);
            this.timeColumnPosition = conf.getInt(IotdbKey.TIME_COLUMN_POSITION, 0);
            this.fetchSize = conf.getInt(Key.FETCH_SIZE, 10000);
            IotdbReaderUtil.loadDriver();
        }

        @Override
        public void startRead(RecordSender recordSender)
        {
            LOG.info("Reading IoTDB with SQL: {}", this.querySql);
            long count = 0;
            try (Connection connection = DriverManager.getConnection(this.jdbcUrl, this.username, this.password);
                    Statement statement = connection.createStatement(ResultSet.TYPE_FORWARD_ONLY, ResultSet.CONCUR_READ_ONLY)) {
                statement.setFetchSize(this.fetchSize);
                try (ResultSet rs = statement.executeQuery(this.querySql)) {
                    ResultSetMetaData metaData = rs.getMetaData();
                    int columnCount = metaData.getColumnCount();
                    int[] columnTypes = new int[columnCount + 1];
                    for (int i = 1; i <= columnCount; i++) {
                        columnTypes[i] = metaData.getColumnType(i);
                    }
                    boolean tree = !IotdbReaderUtil.isTable(this.dialect);
                    // aggregate queries may not return the implicit Time column
                    boolean hasTime = tree && columnCount > 0
                            && columnTypes[1] == Types.TIMESTAMP
                            && "Time".equalsIgnoreCase(metaData.getColumnLabel(1));
                    if (hasTime && this.timeColumnPosition > columnCount - 1) {
                        throw AddaxException.asAddaxException(CONFIG_ERROR,
                                "The parameter [" + IotdbKey.TIME_COLUMN_POSITION + "] is " + this.timeColumnPosition
                                        + " but the result has only " + (columnCount - 1) + " measurement column(s).");
                    }
                    boolean reorderTime = hasTime && this.timeColumnPosition > 0;
                    while (rs.next()) {
                        Record record = recordSender.createRecord();
                        try {
                            if (reorderTime) {
                                fillTreeRecord(record, rs, metaData, columnTypes, columnCount);
                            }
                            else {
                                fillRecord(record, rs, metaData, columnTypes, columnCount);
                            }
                        }
                        catch (AddaxException e) {
                            throw e;
                        }
                        catch (Exception e) {
                            getTaskPluginCollector().collectDirtyRecord(record, e);
                            continue;
                        }
                        recordSender.sendToWriter(record);
                        count++;
                    }
                }
            }
            catch (SQLException e) {
                throw AddaxException.asAddaxException(EXECUTE_FAIL,
                        "Failed to read from IoTDB with SQL: " + this.querySql, e);
            }
            LOG.info("Finished reading {} record(s) from IoTDB.", count);
        }

        private void fillTreeRecord(Record record, ResultSet rs, ResultSetMetaData metaData,
                int[] columnTypes, int columnCount)
                throws SQLException
        {
            // Insert column 1 (Time) at timeColumnPosition without allocating an intermediate list
            int splitIndex = this.timeColumnPosition + 1;
            for (int i = 2; i <= splitIndex; i++) {
                record.addColumn(IotdbReaderUtil.convertColumn(rs, metaData, i, columnTypes[i]));
            }
            record.addColumn(IotdbReaderUtil.convertColumn(rs, metaData, 1, columnTypes[1]));
            for (int i = splitIndex + 1; i <= columnCount; i++) {
                record.addColumn(IotdbReaderUtil.convertColumn(rs, metaData, i, columnTypes[i]));
            }
        }

        private void fillRecord(Record record, ResultSet rs, ResultSetMetaData metaData,
                int[] columnTypes, int columnCount)
                throws SQLException
        {
            for (int i = 1; i <= columnCount; i++) {
                record.addColumn(IotdbReaderUtil.convertColumn(rs, metaData, i, columnTypes[i]));
            }
        }

        @Override
        public void post()
        {
            // no task-level resources
        }

        @Override
        public void destroy()
        {
            // no task-level resources
        }
    }
}
