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

package com.wgzhao.addax.rdbms.reader;

import com.wgzhao.addax.core.base.Key;
import com.wgzhao.addax.core.element.BoolColumn;
import com.wgzhao.addax.core.element.BytesColumn;
import com.wgzhao.addax.core.element.Column;
import com.wgzhao.addax.core.element.DateColumn;
import com.wgzhao.addax.core.element.DoubleColumn;
import com.wgzhao.addax.core.element.LongColumn;
import com.wgzhao.addax.core.element.Record;
import com.wgzhao.addax.core.element.StringColumn;
import com.wgzhao.addax.core.element.TimestampColumn;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.plugin.RecordSender;
import com.wgzhao.addax.core.plugin.TaskPluginCollector;
import com.wgzhao.addax.core.statistics.PerfRecord;
import com.wgzhao.addax.core.util.Configuration;
import com.wgzhao.addax.rdbms.reader.util.GetPrimaryKeyUtil;
import com.wgzhao.addax.rdbms.reader.util.OriginalConfPretreatmentUtil;
import com.wgzhao.addax.rdbms.reader.util.PreCheckTask;
import com.wgzhao.addax.rdbms.reader.util.ReaderSplitUtil;
import com.wgzhao.addax.rdbms.util.DBUtil;
import com.wgzhao.addax.rdbms.util.DataBaseType;
import com.wgzhao.addax.rdbms.util.RdbmsException;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.UnsupportedEncodingException;
import java.math.BigInteger;
import java.nio.charset.Charset;
import java.sql.Array;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.SQLXML;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.Arrays;
import java.util.Calendar;
import java.util.List;
import java.util.Objects;

/**
 * Common RDBMS Reader implementation providing database reading capabilities.
 * Supports both table mode and query SQL mode for flexible data extraction.
 */
public class CommonRdbmsReader
{
    /**
     * Job-level operations for RDBMS reader including initialization, validation, and task splitting.
     */
    public static class Job
    {
        private static final Logger LOG = LoggerFactory.getLogger(Job.class);

        private final DataBaseType dataBaseType;

        /**
         * Constructs a new Job instance for the specified database type.
         *
         * @param dataBaseType The database type this job will operate on
         */
        public Job(DataBaseType dataBaseType)
        {
            this.dataBaseType = dataBaseType;
        }

        /**
         * Initializes the job configuration and performs preprocessing.
         * Attempts to auto-detect primary key for splitting if configured.
         *
         * @param originalConfig The original job configuration
         * @return The processed configuration
         */
        public Configuration init(Configuration originalConfig)
        {
            DBUtil.resolveDriverClass(originalConfig);
            OriginalConfPretreatmentUtil.doPretreatment(dataBaseType, originalConfig);
            if (Objects.equals(originalConfig.getString(Key.SPLIT_PK, ""), "") && originalConfig.getBool(Key.AUTO_PK, false)) {
                LOG.info("The split key is not configured, try to guess the split key.");
                String splitPK = GetPrimaryKeyUtil.getPrimaryKey(dataBaseType, originalConfig);
                if (splitPK != null) {
                    LOG.info("Take the field {} as split key", splitPK);
                    originalConfig.set(Key.SPLIT_PK, splitPK);
                }
                else {
                    LOG.warn("There is no primary key or unique key in the table, and the split key cannot be guessed.");
                }
            }

            LOG.debug("After the job is initialized, the job configuration is now as follows::[\n{}\n]", originalConfig.toJSON());
            return originalConfig;
        }

        /**
         * Performs pre-checks on the configuration to validate table accessibility and split key validity.
         *
         * @param originalConfig The configuration to validate
         * @param dataBaseType The database type
         * @throws AddaxException if pre-check validation fails
         */
        public void preCheck(Configuration originalConfig, DataBaseType dataBaseType)
        {
            // Check each table can be read and split key is valid
            Configuration queryConf = ReaderSplitUtil.doPreCheckSplit(originalConfig);
            String splitPK = queryConf.getString(Key.SPLIT_PK);
            Configuration connConf = queryConf.getConfiguration(Key.CONNECTION);
            String username = queryConf.getString(Key.USERNAME);
            String password = queryConf.getString(Key.PASSWORD);
            String driverClass = queryConf.getString(Key.DRIVER_CLASS);
            new PreCheckTask(username, password, connConf, dataBaseType, driverClass, splitPK).call();
        }

        /**
         * Splits the job configuration into multiple task configurations.
         *
         * @param originalConfig The original job configuration
         * @param adviceNumber The suggested number of splits
         * @return List of task configurations
         */
        public List<Configuration> split(Configuration originalConfig, int adviceNumber)
        {
            return ReaderSplitUtil.doSplit(dataBaseType, originalConfig, adviceNumber);
        }

        /**
         * Performs post-processing operations after all tasks are completed.
         *
         * @param originalConfig The original job configuration
         */
        public void post(Configuration originalConfig)
        {
            // No post-processing required
        }

        /**
         * Cleans up resources after job completion.
         *
         * @param originalConfig The original job configuration
         */
        public void destroy(Configuration originalConfig)
        {
            // No cleanup required
        }
    }

    /**
     * Task-level operations for reading data from RDBMS sources.
     * Handles the actual data reading and record transformation.
     */
    public static class Task
    {
        private static final Logger LOG = LoggerFactory.getLogger(Task.class);
        private static final int SQL_LOG_MAX_LENGTH = 256;
        // Calendar is not thread-safe while reader tasks run in parallel, so each
        // thread converts timestamps with its own instance of the default timezone
        private static final ThreadLocal<Calendar> CALENDAR_INSTANCE = ThreadLocal.withInitial(Calendar::getInstance);
        // the longest decimal a signed long can need; anything shorter cannot overflow
        private static final int LONG_MAX_DIGITS = 19;

        private final DataBaseType dataBaseType;
        private final int taskGroupId;
        private final int taskId;
        private String driverClass;

        private String username;
        private String password;
        private String jdbcUrl;
        private String mandatoryEncoding;
        private boolean hasMandatoryEncoding;
        private Charset mandatoryCharset;

        private String basicMsg;

        private enum TemporalProbeState
        {
            UNKNOWN,
            SUPPORTED,
            UNSUPPORTED
        }

        // per-column metadata of the ResultSet currently being read; all values are
        // row-invariant and are materialized once per ResultSet instead of per row
        private ResultSetMetaData cachedMetaData;

        // per-column JDBC 4.2 LocalDate/LocalTime probe state: stays UNKNOWN until a non-null
        // read proves support (SUPPORTED) or legacy getDate/getTime succeeds after getObject
        // fails (UNSUPPORTED), so a single dirty cell never downgrades later valid rows
        private TemporalProbeState[] localDateProbes;
        private TemporalProbeState[] localTimeProbes;
        private int[] cachedColTypes;
        private int[] cachedScales;
        private int[] cachedPrecisions;
        private String[] cachedTypeNames;
        private String[] cachedColumnNames;

        /**
         * Creates a new Task instance for the specified database type.
         *
         * @param dataBaseType The database type this task will operate on
         */
        public Task(DataBaseType dataBaseType)
        {
            this(dataBaseType, -1, -1);
        }

        /**
         * Creates a new Task instance with group and task identifiers.
         *
         * @param dataBaseType The database type this task will operate on
         * @param taskGroupId The task group identifier
         * @param taskId The task identifier
         */
        public Task(DataBaseType dataBaseType, int taskGroupId, int taskId)
        {
            this.dataBaseType = dataBaseType;
            this.taskGroupId = taskGroupId;
            this.taskId = taskId;
        }

        /**
         * Initializes the task with configuration parameters.
         *
         * @param readerSliceConfig The slice configuration for this task
         */
        public void init(Configuration readerSliceConfig)
        {
            this.username = readerSliceConfig.getString(Key.USERNAME);
            this.password = readerSliceConfig.getString(Key.PASSWORD);
            this.jdbcUrl = readerSliceConfig.getString(Key.JDBC_URL);
            this.driverClass = readerSliceConfig.getString(Key.DRIVER_CLASS);

            this.mandatoryEncoding = readerSliceConfig.getString(Key.MANDATORY_ENCODING, "");
            this.hasMandatoryEncoding = StringUtils.isNotBlank(this.mandatoryEncoding);
            if (this.hasMandatoryEncoding) {
                try {
                    this.mandatoryCharset = Charset.forName(this.mandatoryEncoding);
                }
                catch (Exception ignore) {
                    // defer invalid charset reporting to String(byte[], String) for compatibility
                    this.mandatoryCharset = null;
                }
            }

            basicMsg = "jdbcUrl: " + this.jdbcUrl;
        }

        /**
         * read data
         *
         * @param readerSliceConfig The read configuration
         * @param recordSender The record sender
         * @param taskPluginCollector The task plugin collector
         * @param fetchSize The fetch size
         */
        public void startRead(Configuration readerSliceConfig, RecordSender recordSender,
                TaskPluginCollector taskPluginCollector, int fetchSize)
        {
            String querySql = readerSliceConfig.getString(Key.QUERY_SQL);
            String logSql = querySql.length() > SQL_LOG_MAX_LENGTH ?
                    StringUtils.abbreviate(querySql, SQL_LOG_MAX_LENGTH) : querySql;
            LOG.info("Begin reading records by executing SQL query: [{}].", logSql);
            PerfRecord queryPerfRecord = new PerfRecord(taskGroupId, taskId, PerfRecord.PHASE.SQL_QUERY);
            queryPerfRecord.start();
            Connection conn = DBUtil.getConnection(this.dataBaseType, this.driverClass, jdbcUrl, username, password);

            ResultSet rs = null;
            try {
                // session config related
                DBUtil.dealWithSessionConfig(conn, readerSliceConfig, this.dataBaseType, basicMsg);
                rs = DBUtil.query(conn, querySql, fetchSize);
                queryPerfRecord.end();
                ResultSetMetaData metaData = rs.getMetaData();
                int columnNumber = metaData.getColumnCount();
                cacheColumnMetaData(metaData);

                PerfRecord allResultPerfRecord = new PerfRecord(taskGroupId, taskId, PerfRecord.PHASE.RESULT_NEXT_ALL);
                allResultPerfRecord.start();
                long rsNextUsedTime = 0;
                long lastTime = System.nanoTime();

                while (rs.next()) {
                    rsNextUsedTime += (System.nanoTime() - lastTime);
                    transportOneRecord(recordSender, rs, metaData, columnNumber, taskPluginCollector);
                    lastTime = System.nanoTime();
                }

                allResultPerfRecord.end(rsNextUsedTime);
                LOG.info("Finished reading records by executing SQL query: [{}].", logSql);
            }
            catch (Exception e) {
                queryPerfRecord.end();
                throw RdbmsException.asQueryException(e, querySql);
            }
            finally {
                DBUtil.closeDBResources(rs, null, conn);
            }
        }

        /**
         * Performs task cleanup operations.
         * This method is called after data reading is complete.
         *
         * @param originalConfig The reader configuration
         */
        public void post(Configuration originalConfig)
        {
            // do nothing
        }

        /**
         * Performs task cleanup and resource deallocation.
         * This method is called when the task is being shut down.
         *
         * @param originalConfig The reader configuration
         */
        public void destroy(Configuration originalConfig)
        {
            // do nothing
        }

        /**
         * Transports one record from ResultSet to RecordSender.
         * This method builds a record from the current row in the ResultSet and sends it downstream.
         *
         * @param recordSender Interface to send records downstream
         * @param rs The ResultSet positioned at the current row
         * @param metaData Metadata about the ResultSet columns
         * @param columnNumber Number of columns in the ResultSet
         * @param taskPluginCollector Collector for handling dirty records
         */
        protected void transportOneRecord(RecordSender recordSender, ResultSet rs, ResultSetMetaData metaData,
                int columnNumber, TaskPluginCollector taskPluginCollector)
        {
            Record record = buildRecord(recordSender, rs, metaData, columnNumber, taskPluginCollector);
            if (record == null) {
                // the row already failed conversion and was reported via collectDirtyRecord,
                // so it must not be forwarded (sendToWriter rejects null records)
                return;
            }
            recordSender.sendToWriter(record);
        }

        /**
         * create column
         *
         * @param rs The result set
         * @param metaData The result set meta data
         * @param i The column index
         * @return The column
         * @throws SQLException If an SQL exception occurs
         * @throws UnsupportedEncodingException If the encoding is not supported
         */
        protected Column createColumn(ResultSet rs, ResultSetMetaData metaData, int i)
                throws SQLException, UnsupportedEncodingException
        {
            int colType = columnType(metaData, i);
            switch (colType) {
                case Types.CHAR:
                case Types.NCHAR:
                case Types.VARCHAR:
                case Types.LONGVARCHAR:
                case Types.NVARCHAR:
                case Types.LONGNVARCHAR:
                    if (!hasMandatoryEncoding) {
                        // read the string directly when no explicit encoding is required,
                        // avoiding a redundant getBytes round trip
                        return new StringColumn(rs.getString(i));
                    }
                    byte[] rawBytes = rs.getBytes(i);
                    if (rawBytes == null) {
                        // a SQL NULL stays NULL instead of being decoded into an empty string
                        return new StringColumn(null);
                    }
                    return new StringColumn(mandatoryCharset != null
                            ? new String(rawBytes, mandatoryCharset)
                            : new String(rawBytes, mandatoryEncoding));
                case Types.CLOB:
                case Types.NCLOB:
                    return new StringColumn(rs.getString(i));
                case Types.SMALLINT:
                case Types.TINYINT:
                case Types.INTEGER: {
                    long intVal = rs.getLong(i);
                    return rs.wasNull() ? new LongColumn((Long) null) : new LongColumn(intVal);
                }
                case Types.BIGINT: {
                    String raw = rs.getString(i);
                    if (raw == null) {
                        return new LongColumn((String) null);
                    }
                    if (raw.length() < LONG_MAX_DIGITS) {
                        return new LongColumn(raw);
                    }
                    // A BIGINT UNSIGNED cell may exceed Long.MAX_VALUE (9223372036854775807) and has to
                    // keep its full precision as a string. Decide that from the value itself: asking
                    // ResultSetMetaData#isSigned instead would make the reader depend on an optional
                    // driver call, and Hive answers it with "Method not supported" for every column.
                    BigInteger bi = new BigInteger(raw);
                    return bi.bitLength() < Long.SIZE ? new LongColumn(bi) : new StringColumn(raw);
                }
                case Types.NUMERIC:
                case Types.DECIMAL:
                case Types.FLOAT:
                case Types.REAL:
                case Types.DOUBLE:
                    return new DoubleColumn(rs.getString(i));
                case Types.TIME: {
                    // Read LocalTime directly when the driver supports JDBC 4.2 so TIME stays
                    // timezone-free and retains sub-second precision (some drivers like MySQL
                    // Connector/J report scale 0 for TIME(6), so metadata cannot decide this)
                    TemporalProbeState probe = localTimeProbes[i];
                    if (probe == TemporalProbeState.SUPPORTED) {
                        return new DateColumn(rs.getObject(i, LocalTime.class), cachedScales[i]);
                    }
                    if (probe == TemporalProbeState.UNKNOWN) {
                        try {
                            LocalTime lt = rs.getObject(i, LocalTime.class);
                            if (lt != null) {
                                // Only lock in SUPPORTED on a non-null value: some drivers
                                // short-circuit SQL NULL before checking target class support
                                localTimeProbes[i] = TemporalProbeState.SUPPORTED;
                            }
                            return new DateColumn(lt, cachedScales[i]);
                        }
                        catch (SQLException | AbstractMethodError | RuntimeException e) {
                            // Only treat this as missing LocalTime support if legacy rs.getTime(i)
                            // succeeds on the same cell; if both throw (e.g. MySQL TIME '25:00:00'),
                            // the cell is dirty and must not disable LocalTime for later rows
                            java.sql.Time fallbackTime = rs.getTime(i);
                            localTimeProbes[i] = TemporalProbeState.UNSUPPORTED;
                            String colLabel = cachedColumnNames[i] != null ? cachedColumnNames[i] : "#" + i;
                            String typeLabel = cachedTypeNames[i] != null ? cachedTypeNames[i] : "TIME";
                            LOG.warn("The JDBC driver cannot return java.time.LocalTime for column {} ({}); "
                                    + "falling back to java.sql.Time and sub-second digits will be lost: {}",
                                    colLabel, typeLabel, e.getMessage());
                            return new DateColumn(fallbackTime, 0, cachedScales[i]);
                        }
                    }
                    return new DateColumn(rs.getTime(i), 0, cachedScales[i]);
                }
                case Types.DATE: {
                    // Read LocalDate directly when supported so civil dates are never shifted by
                    // the JVM timezone or java.sql.Date's 1582 Julian/Gregorian cutover
                    TemporalProbeState probe = localDateProbes[i];
                    if (probe == TemporalProbeState.SUPPORTED) {
                        return new DateColumn(rs.getObject(i, LocalDate.class));
                    }
                    if (probe == TemporalProbeState.UNKNOWN) {
                        try {
                            LocalDate ld = rs.getObject(i, LocalDate.class);
                            if (ld != null) {
                                localDateProbes[i] = TemporalProbeState.SUPPORTED;
                            }
                            return new DateColumn(ld);
                        }
                        catch (SQLException | AbstractMethodError | RuntimeException e) {
                            // Only disable LocalDate if legacy rs.getDate(i) succeeds on the same
                            // cell; if both throw (e.g. MySQL DATE '0000-00-00'), keep UNKNOWN so
                            // later valid rows stay on the timezone-free LocalDate path
                            java.sql.Date fallbackDate = rs.getDate(i);
                            localDateProbes[i] = TemporalProbeState.UNSUPPORTED;
                            return new DateColumn(fallbackDate);
                        }
                    }
                    return new DateColumn(rs.getDate(i));
                }
                case Types.TIMESTAMP:
                    return new TimestampColumn(rs.getTimestamp(i, CALENDAR_INSTANCE.get()));
                case Types.BINARY:
                case Types.VARBINARY:
                case Types.BLOB:
                case Types.LONGVARBINARY:
                    return new BytesColumn(rs.getBytes(i));
                case Types.BOOLEAN:
                    return newBoolColumn(rs, i);
                case Types.BIT:
                    // bit(1) -> Types.BIT, use BooleanColumn
                    // bit(>1) -> Types.BIT, use BytesColumn holding the packed byte form
                    // (ceil(precision/8) bytes, most significant byte first), which is what the
                    // drivers return from getBytes; a driver that returns the printable 0/1 form
                    // instead (pgjdbc) must convert it in its own plugin, see BitUtil
                    if (cachedPrecisions[i] == 1) {
                        return newBoolColumn(rs, i);
                    }
                    return new BytesColumn(rs.getBytes(i));

                case Types.ARRAY: {
                    Array array = rs.getArray(i);
                    return new StringColumn(array == null ? null : array.toString());
                }
                case Types.SQLXML: {
                    SQLXML xml = rs.getSQLXML(i);
                    if (xml == null) {
                        return new StringColumn(null);
                    }
                    try {
                        return new StringColumn(xml.getString());
                    }
                    finally {
                        xml.free();
                    }
                }
                default: {
                    LOG.debug("Unknown data type: {} (typeName: {}) at field name: {}, using getObject().",
                            colType, cachedTypeNames[i], cachedColumnNames[i]);
                    Object obj = rs.getObject(i);
                    return new StringColumn(obj == null ? null : obj.toString());
                }
            }
        }

        /**
         * getBoolean cannot distinguish a SQL NULL from false, so the wasNull flag decides
         * between a null and a boolean column.
         */
        private Column newBoolColumn(ResultSet rs, int i)
                throws SQLException
        {
            boolean boolValue = rs.getBoolean(i);
            if (rs.wasNull()) {
                return new BoolColumn((Boolean) null);
            }
            return new BoolColumn(boolValue);
        }

        /**
         * Returns the SQL type of a column and fills the per-ResultSet metadata cache on first use.
         * Reader plugins that override createColumn should call this instead of
         * ResultSetMetaData#getColumnType, which some drivers resolve from the type name on every
         * call, so that the type is resolved once per ResultSet rather than once per cell.
         *
         * @param metaData The result set meta data
         * @param columnIndex The 1-based column index
         * @return The java.sql.Types constant of the column
         * @throws SQLException If the driver cannot report the column type
         */
        protected int columnType(ResultSetMetaData metaData, int columnIndex)
                throws SQLException
        {
            if (cachedMetaData != metaData) {
                cacheColumnMetaData(metaData);
            }
            return cachedColTypes[columnIndex];
        }

        /**
         * Materializes the row-invariant column metadata of a ResultSet once, so that the
         * per-row conversion loop never polls ResultSetMetaData for every cell.
         */
        private void cacheColumnMetaData(ResultSetMetaData metaData)
                throws SQLException
        {
            int columnCount = metaData.getColumnCount();
            int[] colTypes = new int[columnCount + 1];
            int[] scales = new int[columnCount + 1];
            int[] precisions = new int[columnCount + 1];
            String[] typeNames = new String[columnCount + 1];
            String[] columnNames = new String[columnCount + 1];
            TemporalProbeState[] dateProbes = new TemporalProbeState[columnCount + 1];
            TemporalProbeState[] timeProbes = new TemporalProbeState[columnCount + 1];
            Arrays.fill(dateProbes, TemporalProbeState.UNKNOWN);
            Arrays.fill(timeProbes, TemporalProbeState.UNKNOWN);
            for (int i = 1; i <= columnCount; i++) {
                colTypes[i] = metaData.getColumnType(i);
                // Everything past the column type is optional in JDBC: drivers may reject it
                // (Hive throws "Method not supported", and NPEs on a decimal without type
                // qualifiers) or report nonsense. A rejection must degrade one column, not turn
                // every row of the query into a dirty record.
                scales[i] = optionalInt(metaData, i, "scale", ResultSetMetaData::getScale, 0);
                precisions[i] = optionalInt(metaData, i, "precision", ResultSetMetaData::getPrecision, 0);
                typeNames[i] = optionalString(metaData, i, "type name", ResultSetMetaData::getColumnTypeName);
                columnNames[i] = optionalString(metaData, i, "column name", ResultSetMetaData::getColumnName);
            }
            this.cachedMetaData = metaData;
            this.localDateProbes = dateProbes;
            this.localTimeProbes = timeProbes;
            this.cachedColTypes = colTypes;
            this.cachedScales = scales;
            this.cachedPrecisions = precisions;
            this.cachedTypeNames = typeNames;
            this.cachedColumnNames = columnNames;
        }

        /** A ResultSetMetaData accessor that takes a column index. */
        @FunctionalInterface
        private interface MetadataInt
        {
            int get(ResultSetMetaData metaData, int columnIndex) throws SQLException;
        }

        /** A ResultSetMetaData accessor that takes a column index and returns a String. */
        @FunctionalInterface
        private interface MetadataString
        {
            String get(ResultSetMetaData metaData, int columnIndex) throws SQLException;
        }

        private int optionalInt(ResultSetMetaData metaData, int columnIndex, String what,
                MetadataInt accessor, int fallback)
        {
            try {
                return accessor.get(metaData, columnIndex);
            }
            catch (SQLException | RuntimeException e) {
                LOG.debug("The JDBC driver cannot report the {} of column {} ({}), using {}",
                        what, columnIndex, e.getMessage(), fallback);
                return fallback;
            }
        }

        private String optionalString(ResultSetMetaData metaData, int columnIndex, String what,
                MetadataString accessor)
        {
            try {
                return accessor.get(metaData, columnIndex);
            }
            catch (SQLException | RuntimeException e) {
                LOG.debug("The JDBC driver cannot report the {} of column {} ({})",
                        what, columnIndex, e.getMessage());
                return null;
            }
        }

        /**
         * build record
         *
         * @param recordSender The record sender
         * @param rs The result set
         * @param metaData The result set meta data
         * @param columnNumber The column number
         * @param taskPluginCollector The task plugin collector
         * @return The record
         */
        protected Record buildRecord(RecordSender recordSender, ResultSet rs, ResultSetMetaData metaData, int columnNumber,
                TaskPluginCollector taskPluginCollector)
        {
            Record record = recordSender.createRecord();
            try {
                for (int i = 1; i <= columnNumber; i++) {
                    record.addColumn(createColumn(rs, metaData, i));
                }
                return record;
            }
            catch (Exception e) {
                LOG.warn("Exception occurred while reading record: {} : {}", record, e.getMessage());
                taskPluginCollector.collectDirtyRecord(record, e);
                return null;
            }
        }
    }
}
