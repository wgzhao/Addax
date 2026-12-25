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

package com.wgzhao.addax.rdbms.writer;

import com.wgzhao.addax.core.base.Constant;
import com.wgzhao.addax.core.base.Key;
import com.wgzhao.addax.core.element.Column;
import com.wgzhao.addax.core.element.DateColumn;
import com.wgzhao.addax.core.element.Record;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.plugin.RecordReceiver;
import com.wgzhao.addax.core.plugin.TaskPluginCollector;
import com.wgzhao.addax.core.util.Configuration;
import com.wgzhao.addax.rdbms.util.DBUtil;
import com.wgzhao.addax.rdbms.util.DataBaseType;
import com.wgzhao.addax.rdbms.util.RdbmsException;
import com.wgzhao.addax.rdbms.writer.util.OriginalConfPretreatmentUtil;
import com.wgzhao.addax.rdbms.writer.util.WriterUtil;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.Types;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static com.wgzhao.addax.core.spi.ErrorCode.CONFIG_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.EXECUTE_FAIL;
import static com.wgzhao.addax.core.spi.ErrorCode.NOT_SUPPORT_TYPE;

/**
 * Common RDBMS Writer implementation providing database writing capabilities.
 * Supports various write modes including INSERT, REPLACE, and UPDATE operations.
 */
public class CommonRdbmsWriter
{
    /**
     * Job-level operations for RDBMS writer including configuration validation,
     * table preparation, and task coordination.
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
         * Initialize job level configuration. Will validate DDL if provided and
         * then perform pretreatment (column expansion, write mode template, etc.).
         *
         * @param originalConfig original job configuration (modified in‑place)
         */
        public void init(Configuration originalConfig)
        {
            // the ddl below may open a connection, so the configured driver has to be resolved first
            DBUtil.resolveDriverClass(originalConfig);
            ddlValid(originalConfig, dataBaseType);
            OriginalConfPretreatmentUtil.doPretreatment(originalConfig, this.dataBaseType);
            LOG.debug("After job init(), originalConfig now is:[\n{}\n]", originalConfig.toJSON());
        }

        /**
         * Pre-check writer configuration: validate pre- / post-SQL syntax and privileges.
         * Currently only MySQL / Oracle / etc. are supported for privilege check.
         *
         * @param originalConfig the original configuration to validate
         * @param dataBaseType the database type for privilege checking
         */
        public void writerPreCheck(Configuration originalConfig, DataBaseType dataBaseType)
        {
            // validate PreSQL & PostSQL syntax
            prePostSqlValid(originalConfig, dataBaseType);
            // validate insert & delete privilege if necessary
            privilegeValid(originalConfig, dataBaseType);
        }

        /**
         * Validate pre and post SQL syntax.
         *
         * @param originalConfig the configuration containing pre/post SQL statements
         * @param dataBaseType the database type for SQL validation
         */
        public void prePostSqlValid(Configuration originalConfig, DataBaseType dataBaseType)
        {
            WriterUtil.preCheckPrePareSQL(originalConfig, dataBaseType);
            WriterUtil.preCheckPostSQL(originalConfig, dataBaseType);
        }

        /**
         * Validate insert / delete privilege.
         *
         * @param originalConfig the configuration containing database connection info
         * @param dataBaseType the database type for privilege checking
         * @throws RdbmsException if user lacks required INSERT or DELETE privileges
         */
        public void privilegeValid(Configuration originalConfig, DataBaseType dataBaseType)
        {
            String username = originalConfig.getString(Key.USERNAME);
            String password = originalConfig.getString(Key.PASSWORD);
            Configuration connConf = originalConfig.getConfiguration(Key.CONNECTION);
            String jdbcUrl = connConf.getString(Key.JDBC_URL);
            String driverClass = originalConfig.getString(Key.DRIVER_CLASS);
            List<String> expandedTables = connConf.getList(Key.TABLE, String.class);
            boolean hasInsertPri = DBUtil.checkInsertPrivilege(dataBaseType, driverClass, jdbcUrl, username, password, expandedTables);

            if (!hasInsertPri) {
                throw RdbmsException.asInsertPriException(originalConfig.getString(Key.USERNAME), jdbcUrl);
            }

            if (DBUtil.needCheckDeletePrivilege(originalConfig)) {
                boolean hasDeletePri = DBUtil.checkDeletePrivilege(dataBaseType, driverClass, jdbcUrl, username, password, expandedTables);
                if (!hasDeletePri) {
                    throw RdbmsException.asDeletePriException(originalConfig.getString(Key.USERNAME), jdbcUrl);
                }
            }
        }

        /**
         * Execute user provided DDL before job splitting if configured.
         *
         * @param originalConfig the configuration that may contain DDL statements
         * @param dataBaseType the database type for DDL execution
         */
        public void ddlValid(Configuration originalConfig, DataBaseType dataBaseType)
        {
            if (originalConfig.getString("ddl", null) != null) {
                String username = originalConfig.getString(Key.USERNAME);
                String password = originalConfig.getString(Key.PASSWORD);
                Configuration connConf = originalConfig.getConfiguration(Key.CONNECTION);
                String jdbcUrl = connConf.getString(Key.JDBC_URL);
                String driverClass = originalConfig.getString(Key.DRIVER_CLASS);
                String ddl = originalConfig.getString("ddl");
                Connection connection = DBUtil.getConnection(dataBaseType, driverClass, jdbcUrl, username, password);
                try {
                    LOG.info("Executing DDL: {}. context info:{}.", ddl, jdbcUrl);
                    WriterUtil.executeSqls(connection, Collections.singletonList(ddl));
                }
                finally {
                    DBUtil.closeDBResources(null, connection);
                }
            }
        }

        /**
         * Prepare job level resources. Normally pre SQL should be delayed to task
         * phase unless there is only one table (single table case executes here).
         *
         * @param originalConfig the original job configuration to prepare
         */
        public void prepare(Configuration originalConfig)
        {
            int tableNumber = originalConfig.getInt(Key.TABLE_NUMBER);
            if (tableNumber == 1) {
                String username = originalConfig.getString(Key.USERNAME);
                String password = originalConfig.getString(Key.PASSWORD);
                String driverClass = originalConfig.getString(Key.DRIVER_CLASS);

                Configuration connConf = originalConfig.getConfiguration(Key.CONNECTION);

                // jdbcUrl here has already appended suitable suffix parameters
                String jdbcUrl = connConf.getString(Key.JDBC_URL);
                originalConfig.set(Key.JDBC_URL, jdbcUrl);

                String table = connConf.getList(Key.TABLE, String.class).get(0);
                originalConfig.set(Key.TABLE, table);

                List<String> preSqls = originalConfig.getList(Key.PRE_SQL, String.class);
                List<String> renderedPreSqls = WriterUtil.renderPreOrPostSqls(preSqls, table);

                originalConfig.remove(Key.CONNECTION);
                if (!renderedPreSqls.isEmpty()) {
                    originalConfig.remove(Key.PRE_SQL);
                    Connection conn = DBUtil.getConnection(dataBaseType, driverClass, jdbcUrl, username, password);
                    try {
                        LOG.info("Begin to execute preSqls:[{}]. context info:{}.", StringUtils.join(renderedPreSqls, ";"), jdbcUrl);
                        WriterUtil.executeSqls(conn, renderedPreSqls);
                    }
                    finally {
                        DBUtil.closeDBResources(null, null, conn);
                    }
                }
            }

            LOG.debug("After job prepare(), originalConfig now is:[\n{}\n]", originalConfig.toJSON());
        }

        /**
         * Split configuration into task slices.
         *
         * @param originalConfig original job configuration to split
         * @param mandatoryNumber the number of parallel channels/tasks to create
         * @return list of task configurations, one per channel
         */
        public List<Configuration> split(Configuration originalConfig, int mandatoryNumber)
        {
            return WriterUtil.doSplit(originalConfig, mandatoryNumber);
        }

        /**
         * Execute post SQL for single table scenario (multi-table handled in task post()).
         *
         * @param originalConfig the original job configuration containing post SQL statements
         */
        public void post(Configuration originalConfig)
        {
            int tableNumber = originalConfig.getInt(Key.TABLE_NUMBER);
            if (tableNumber == 1) {
                String username = originalConfig.getString(Key.USERNAME);
                String password = originalConfig.getString(Key.PASSWORD);
                String driverClass = originalConfig.getString(Key.DRIVER_CLASS);

                // jdbcUrl already has appendJDBCSuffix applied by prepare
                String jdbcUrl = originalConfig.getString(Key.JDBC_URL);

                String table = originalConfig.getString(Key.TABLE);

                List<String> postSqls = originalConfig.getList(Key.POST_SQL, String.class);
                List<String> renderedPostSqls = WriterUtil.renderPreOrPostSqls(postSqls, table);

                if (!renderedPostSqls.isEmpty()) {
                    originalConfig.remove(Key.POST_SQL);
                    Connection conn = DBUtil.getConnection(this.dataBaseType, driverClass, jdbcUrl, username, password);
                    try {
                        LOG.info("Begin to execute postSqls:[{}]. context info:{}.", StringUtils.join(renderedPostSqls, ";"), jdbcUrl);
                        WriterUtil.executeSqls(conn, renderedPostSqls);
                    }
                    finally {
                        DBUtil.closeDBResources(null, null, conn);
                    }
                }
            }
        }

        /**
         * Cleanup job level resources.
         *
         * @param originalConfig the original job configuration (unused in current implementation)
         */
        public void destroy(Configuration originalConfig)
        {
            // no-op
        }
    }

    /**
     * Task-level operations for writing data to RDBMS destinations.
     * Handles record buffering, batch insertion, and transaction management.
     */
    public static class Task
    {
        /** Logger instance for this task class */
        protected static final Logger LOG = LoggerFactory.getLogger(Task.class);

        /** Constant for SQL parameter placeholder */
        private static final String VALUE_HOLDER = "?";

        /** Bounds of the BIGINT column types used for the client-side range check */
        private static final BigDecimal BIGINT_SIGNED_MIN = BigDecimal.valueOf(Long.MIN_VALUE);
        private static final BigDecimal BIGINT_SIGNED_MAX = BigDecimal.valueOf(Long.MAX_VALUE);
        private static final BigDecimal BIGINT_UNSIGNED_MAX = new BigDecimal("18446744073709551615");

        /** Basic message template for logging context information */
        protected String basicMessage;

        /** Template for INSERT/REPLACE SQL statements */
        protected String insertOrReplaceTemplate;

        /** Database type for this task */
        protected DataBaseType dataBaseType;

        /** Configured driver class for this task, or null to use the built-in driver */
        protected String driverClass;

        /** Database username for authentication */
        protected String username;

        /** Database password for authentication */
        protected String password;

        /** JDBC URL for database connection */
        protected String jdbcUrl;

        /** Target table name for data insertion */
        protected String table;

        /** List of column names to insert data into */
        protected List<String> columns;

        /** Pre-SQL statements to execute before data insertion */
        protected List<String> preSqls;

        /** Post-SQL statements to execute after data insertion */
        protected List<String> postSqls;

        /** Number of records to batch before committing */
        protected int batchSize;

        /** Maximum bytes to buffer before committing batch */
        protected int batchByteSize;

        /** Number of columns in the target table */
        protected int columnNumber = 0;

        /** Collector for handling dirty records and statistics */
        protected TaskPluginCollector taskPluginCollector;

        /** Generated SQL statement for record insertion */
        protected String writeRecordSql;

        /** Write mode (INSERT, REPLACE, UPDATE, etc.) */
        protected String writeMode;

        /** per-column JDBC 4.2 LocalDate/LocalTime/LocalDateTime bind fallback state */
        private boolean[] localTemporalBindFailed;

        /** logs the sub-second truncation fallback at most once per column */
        private boolean[] subsecondFallbackWarned;

        /** Metadata information about target table columns */
        protected List<Map<String, Object>> resultSetMetaData;

        // per-column binding metadata extracted once from resultSetMetaData (one-based indexes)
        // so the per-record bind loop stops boxing and re-looking-up maps for every cell
        private int[] bindingSqlTypes;
        private int[] bindingScales;
        /** the declared width of a bit column, read by the plugins that bind bit values */
        protected int[] bindingPrecisions;
        private String[] bindingTypeNames;
        private String[] bindingColumnNames;
        private boolean[] bindingUnsigned;

        /** Prepared statement reused across batches; recreated only after a failed batch */
        private PreparedStatement batchStatement;

        /**
         * whether each configured column belongs to the merge key (Oracle/SQLServer update mode).
         * Computed once per task so batch inserts never re-parse the write mode or re-match keys.
         */
        private boolean[] mergeKeyPositions;

        /**
         * column indexes that reorder a record to the merge template parameter order:
         * key columns first, then non-key columns, then all columns again
         */
        private int[] mergeRecordOrder;

        /**
         * Constructs a new Task instance for the specified database type.
         *
         * @param dataBaseType The database type this task will operate on
         */
        public Task(DataBaseType dataBaseType)
        {
            this.dataBaseType = dataBaseType;
        }

        /**
         * Initialize task configuration from slice config.
         *
         * @param writerSliceConfig the writer slice configuration containing connection and table info
         */
        public void init(Configuration writerSliceConfig)
        {
            this.username = writerSliceConfig.getString(Key.USERNAME);
            this.password = writerSliceConfig.getString(Key.PASSWORD);
            this.jdbcUrl = writerSliceConfig.getString(Key.JDBC_URL);
            this.driverClass = writerSliceConfig.getString(Key.DRIVER_CLASS);

            this.table = writerSliceConfig.getString(Key.TABLE);

            this.columns = writerSliceConfig.getList(Key.COLUMN, String.class);
            this.columnNumber = this.columns.size();

            this.preSqls = writerSliceConfig.getList(Key.PRE_SQL, String.class);
            this.postSqls = writerSliceConfig.getList(Key.POST_SQL, String.class);
            this.batchSize = writerSliceConfig.getInt(Key.BATCH_SIZE, Constant.DEFAULT_BATCH_SIZE);
            this.batchByteSize = writerSliceConfig.getInt(Key.BATCH_BYTE_SIZE, Constant.DEFAULT_BATCH_BYTE_SIZE);

            writeMode = writerSliceConfig.getString(Key.WRITE_MODE, "INSERT");
            insertOrReplaceTemplate = writerSliceConfig.getString(Constant.INSERT_OR_REPLACE_TEMPLATE_MARK);
            this.writeRecordSql = String.format(insertOrReplaceTemplate, this.table);

            basicMessage = "jdbcUrl:" + jdbcUrl + ",table:" + table;
        }

        /**
         * Prepare task (execute pre SQL when multiple tables scenario).
         *
         * @param writerSliceConfig the writer slice configuration containing pre SQL statements
         */
        public void prepare(Configuration writerSliceConfig)
        {
            Connection connection = DBUtil.getConnection(this.dataBaseType, this.driverClass, this.jdbcUrl, username, password);
            try {
                DBUtil.dealWithSessionConfig(connection, writerSliceConfig, this.dataBaseType, basicMessage);

                int tableNumber = writerSliceConfig.getInt(Key.TABLE_NUMBER);
                if (tableNumber != 1) {
                    LOG.info("Begin to execute preSqls:[{}]. context info:{}.", StringUtils.join(this.preSqls, ";"), basicMessage);
                    WriterUtil.executeSqls(connection, preSqls);
                }
            }
            finally {
                DBUtil.closeDBResources(null, connection);
            }
        }

        /**
         * Start writing records with provided connection.
         * @param recordReceiver record data source
         * @param taskPluginCollector dirty record collector
         * @param connection JDBC connection
         * @param supportCommit whether commit/rollback is supported
         */
        public void startWriteWithConnection(RecordReceiver recordReceiver, TaskPluginCollector taskPluginCollector, Connection connection, boolean supportCommit)
        {
            this.taskPluginCollector = taskPluginCollector;
            List<Record> writeBuffer = new ArrayList<>(this.batchSize);
            try {
                List<String> mergeColumns = new ArrayList<>();
                if ((this.dataBaseType == DataBaseType.Oracle || this.dataBaseType == DataBaseType.SQLServer)
                        && !"insert".equalsIgnoreCase(this.writeMode)) {
                    LOG.info("write {} using {} mode", this.dataBaseType, this.writeMode);
                    String[] keyColumns = WriterUtil.getStrings(this.writeMode);
                    List<String> columnsOne = new ArrayList<>();
                    List<String> columnsTwo = new ArrayList<>();
                    this.mergeKeyPositions = new boolean[this.columns.size()];
                    for (int k = 0; k < this.columns.size(); k++) {
                        String column = this.columns.get(k);
                        if (WriterUtil.isKeyColumn(keyColumns, column)) {
                            columnsOne.add(column);
                            this.mergeKeyPositions[k] = true;
                        }
                        else {
                            columnsTwo.add(column);
                        }
                    }
                    if (columnsOne.isEmpty()) {
                        throw AddaxException.asAddaxException(CONFIG_ERROR,
                                "None of the configured columns matches the update key columns declared in writeMode ["
                                        + this.writeMode + "], configured columns: " + StringUtils.join(this.columns, ","));
                    }
                    mergeColumns.addAll(columnsOne);
                    mergeColumns.addAll(columnsTwo);
                    // the merge template binds key columns, then non-key columns, then all columns again
                    int colCount = this.columns.size();
                    int[] order = new int[colCount * 2];
                    int pos = 0;
                    for (int k = 0; k < colCount; k++) {
                        if (this.mergeKeyPositions[k]) {
                            order[pos++] = k;
                        }
                    }
                    for (int k = 0; k < colCount; k++) {
                        if (!this.mergeKeyPositions[k]) {
                            order[pos++] = k;
                        }
                    }
                    for (int k = 0; k < colCount; k++) {
                        order[pos++] = k;
                    }
                    this.mergeRecordOrder = order;
                }
                mergeColumns.addAll(this.columns);

                this.resultSetMetaData = DBUtil.getColumnMetaData(connection, this.table, StringUtils.join(mergeColumns, ","));
                ensureBindingArrays();

                // combine the insert statement
                calcWriteRecordSql();

                int bufferBytes = 0;
                Record record;
                while ((record = recordReceiver.getFromReader()) != null) {
                    if (record.getColumnNumber() != this.columnNumber) {
                        throw AddaxException.asAddaxException(
                                CONFIG_ERROR,
                                "The item column number " + record.getColumnNumber() + " in source file not equals the column number " + columnNumber + " in table."
                        );
                    }

                    writeBuffer.add(record);
                    bufferBytes += record.getMemorySize();

                    if (writeBuffer.size() >= batchSize || bufferBytes >= batchByteSize) {
                        doBatchInsert(connection, writeBuffer, supportCommit);
                        writeBuffer.clear();
                        bufferBytes = 0;
                    }
                }
                if (!writeBuffer.isEmpty()) {
                    doBatchInsert(connection, writeBuffer, supportCommit);
                    writeBuffer.clear();
                }
            }
            catch (AddaxException e) {
                throw e;
            }
            catch (Exception e) {
                throw AddaxException.asAddaxException(EXECUTE_FAIL, e);
            }
            finally {
                writeBuffer.clear();
                // release the reused statement before returning the connection to the pool
                DBUtil.closeDBResources(null, batchStatement, null);
                batchStatement = null;
                DBUtil.closeDBResources(null, null, connection);
            }
        }

        /**
         * Start writing (auto create and manage its own connection, auto commit on success).
         *
         * @param recordReceiver the record receiver to get data from
         * @param writerSliceConfig the writer configuration for this task
         * @param taskPluginCollector the collector for handling dirty records and statistics
         */
        public void startWrite(RecordReceiver recordReceiver, Configuration writerSliceConfig, TaskPluginCollector taskPluginCollector)
        {
            startWrite(recordReceiver, writerSliceConfig, taskPluginCollector, true);
        }

        /**
         * Start writing with manual commit control toggle.
         *
         * @param recordReceiver the record receiver to get data from
         * @param writerSliceConfig the writer configuration for this task
         * @param taskPluginCollector the collector for handling dirty records and statistics
         * @param supportCommit whether to support transaction commit/rollback operations
         */
        public void startWrite(RecordReceiver recordReceiver, Configuration writerSliceConfig, TaskPluginCollector taskPluginCollector, boolean supportCommit)
        {
            Connection connection = DBUtil.getConnection(dataBaseType, driverClass, jdbcUrl, username, password);
            try {
                DBUtil.dealWithSessionConfig(connection, writerSliceConfig, dataBaseType, basicMessage);
            }
            catch (Throwable t) {
                DBUtil.closeDBResources(null, null, connection);
                throw t;
            }
            startWriteWithConnection(recordReceiver, taskPluginCollector, connection, supportCommit);
        }

        /**
         * Execute post SQL (multi-table scenario only).
         *
         * @param writerSliceConfig the writer slice configuration containing post SQL statements
         */
        public void post(Configuration writerSliceConfig)
        {
            int tableNumber = writerSliceConfig.getInt(Key.TABLE_NUMBER);

            boolean hasPostSql = (postSqls != null && !postSqls.isEmpty());
            if (tableNumber == 1 || !hasPostSql) {
                return;
            }

            Connection connection = DBUtil.getConnection(dataBaseType, driverClass, jdbcUrl, username, password);
            try {
                LOG.info("Begin to execute postSqls:[{}]. context info:{}.", StringUtils.join(postSqls, ";"), basicMessage);
                WriterUtil.executeSqls(connection, postSqls);
            }
            finally {
                DBUtil.closeDBResources(null, null, connection);
            }
        }

        /**
         * Clean up task resources.
         *
         * @param writerSliceConfig the writer slice configuration (unused in current implementation)
         */
        public void destroy(Configuration writerSliceConfig)
        {
            // no-op
        }

        /**
         * Batch insert buffered records.
         *
         * @param connection the database connection to use for insertion
         * @param buffer the list of records to insert in batch
         * @param supportCommit whether to support transaction commit/rollback
         * @throws SQLException if database operation fails
         */
        protected void doBatchInsert(Connection connection, List<Record> buffer, boolean supportCommit)
                throws SQLException
        {
            PreparedStatement preparedStatement;
            try {
                if (supportCommit) {
                    connection.setAutoCommit(false);
                }
                // prepare the SQL once per task and reuse it across batches;
                // the statement is dropped again only after a failed batch
                if (batchStatement == null) {
                    batchStatement = connection.prepareStatement(writeRecordSql);
                }
                preparedStatement = batchStatement;
                for (Record record : buffer) {
                    preparedStatement = fillPreparedStatement(preparedStatement, record);
                    preparedStatement.addBatch();
                }
                preparedStatement.executeBatch();
                // free the batch buffer so the same statement serves the next batch
                preparedStatement.clearBatch();
                if (supportCommit) {
                    connection.commit();
                }
            }
            catch (SQLException e) {
                LOG.warn("Rolling back the write, try to write one line at a time. because: {}", e.getMessage());
                // the failed statement may hold a partial batch; close it so the next batch re-prepares
                DBUtil.closeDBResources(null, batchStatement, null);
                batchStatement = null;
                if (supportCommit) {
                    connection.rollback();
                }
                doOneInsert(connection, buffer);
            }
            catch (Exception e) {
                throw AddaxException.asAddaxException(
                        EXECUTE_FAIL, e);
            }
        }

        /**
         * Fallback strategy: insert one by one when batch fails.
         *
         * @param connection the database connection to use for insertion
         * @param buffer the list of records to insert individually
         */
        protected void doOneInsert(Connection connection, List<Record> buffer)
        {
            PreparedStatement preparedStatement = null;
            try {
                try {
                    connection.setAutoCommit(true);
                }
                catch (SQLFeatureNotSupportedException ignore) {
                    // database does not support autoCommit toggling
                }
                preparedStatement = connection.prepareStatement(writeRecordSql);

                for (Record record : buffer) {
                    try {
                        preparedStatement = fillPreparedStatement(preparedStatement, record);
                        preparedStatement.execute();
                    }
                    catch (SQLException e) {
                        LOG.debug(e.toString());
                        this.taskPluginCollector.collectDirtyRecord(record, e);
                    }
                    finally {
                        // clear parameters before reuse
                        preparedStatement.clearParameters();
                    }
                }
            }
            catch (Exception e) {
                throw AddaxException.asAddaxException(EXECUTE_FAIL, e);
            }
            finally {
                DBUtil.closeDBResources(preparedStatement, null);
            }
        }

        /**
         * Fill PreparedStatement with record values.
         *
         * @param preparedStatement the PreparedStatement to populate
         * @param record the record containing the data to insert
         * @return the populated PreparedStatement
         * @throws SQLException if setting parameter values fails
         */
        protected PreparedStatement fillPreparedStatement(PreparedStatement preparedStatement, Record record)
                throws SQLException
        {
            LOG.debug("Record info: {}", record);
            ensureBindingArrays();
            if (mergeRecordOrder != null) {
                // Oracle/SQLServer merge binds parameters in key, non-key, all-columns order
                // without mutating the record in place (keeps fallback doOneInsert and dirty records intact)
                for (int i = 0; i < mergeRecordOrder.length; i++) {
                    preparedStatement = fillPreparedStatementColumnType(
                            preparedStatement, i + 1, bindingSqlTypes[i + 1], record.getColumn(mergeRecordOrder[i]));
                }
            }
            else {
                for (int i = 1, len = record.getColumnNumber(); i <= len; i++) {
                    preparedStatement = fillPreparedStatementColumnType(
                            preparedStatement, i, bindingSqlTypes[i], record.getColumn(i - 1));
                }
            }
            return preparedStatement;
        }

        /**
         * Extracts the row-invariant binding metadata (sql type, scale, precision and names)
         * from resultSetMetaData once per task instead of per record per cell.
         */
        private void ensureBindingArrays()
        {
            if (bindingSqlTypes != null || resultSetMetaData == null) {
                return;
            }
            int size = resultSetMetaData.size();
            bindingSqlTypes = new int[size];
            bindingScales = new int[size];
            bindingPrecisions = new int[size];
            bindingTypeNames = new String[size];
            bindingColumnNames = new String[size];
            bindingUnsigned = new boolean[size];
            localTemporalBindFailed = new boolean[size];
            subsecondFallbackWarned = new boolean[size];
            for (int i = 1; i < size; i++) {
                Map<String, Object> map = resultSetMetaData.get(i);
                bindingSqlTypes[i] = (int) map.get("type");
                bindingScales[i] = (int) map.get("scale");
                bindingPrecisions[i] = (int) map.get("precision");
                bindingTypeNames[i] = String.valueOf(map.get("typeName"));
                bindingColumnNames[i] = String.valueOf(map.get("name"));
                bindingUnsigned[i] = bindingTypeNames[i].toUpperCase().contains("UNSIGNED");
            }
        }

        /**
         * populate the preparedStatement via the different column type
         * @param preparedStatement the PreparedStatement
         * @param columnIndex the index of the column
         * @param columnSqlType the sql type of the column
         * @param column the column data
         * @return the preparedStatement
         * @throws SQLException if the column type is not supported
         */
        protected PreparedStatement fillPreparedStatementColumnType(PreparedStatement preparedStatement, int columnIndex, int columnSqlType, Column column)
                throws SQLException
        {
            if (column == null || column.getRawData() == null) {
                preparedStatement.setObject(columnIndex, null);
                return preparedStatement;
            }
            java.util.Date utilDate;
            switch (columnSqlType) {
                case Types.CLOB:
                case Types.CHAR:
                case Types.NCHAR:
                case Types.NCLOB:
                case Types.VARCHAR:
                case Types.LONGVARCHAR:
                case Types.NVARCHAR:
                case Types.LONGNVARCHAR:
                case Types.SQLXML:
                case Types.ARRAY:
                    preparedStatement.setString(columnIndex, column.asString());
                    break;

                case Types.BOOLEAN:
                    preparedStatement.setBoolean(columnIndex, column.asBoolean());
                    break;

                case Types.TINYINT:
                case Types.SMALLINT:
                case Types.INTEGER:
                    preparedStatement.setLong(columnIndex, column.asLong());
                    break;

                case Types.BIGINT:
                    if (column.getType() == Column.Type.STRING) {
                        // string cells may carry UNSIGNED BIGINT values beyond Long.MAX_VALUE;
                        // validate client-side so an out-of-range value fails loudly as a dirty
                        // record instead of being clamped or rounded silently by the server
                        BigDecimal decimalValue = new BigDecimal(column.asString());
                        boolean unsigned = bindingUnsigned[columnIndex];
                        BigDecimal lower = unsigned ? BigDecimal.ZERO : BIGINT_SIGNED_MIN;
                        BigDecimal upper = unsigned ? BIGINT_UNSIGNED_MAX : BIGINT_SIGNED_MAX;
                        if (decimalValue.stripTrailingZeros().scale() > 0
                                || decimalValue.compareTo(lower) < 0
                                || decimalValue.compareTo(upper) > 0) {
                            throw new SQLException("Value [" + column.asString() + "] of column " + columnIndex
                                    + " is out of range for a " + bindingTypeNames[columnIndex] + " target column");
                        }
                        preparedStatement.setBigDecimal(columnIndex, decimalValue);
                    }
                    else {
                        preparedStatement.setLong(columnIndex, column.asLong());
                    }
                    break;

                case Types.NUMERIC:
                case Types.DECIMAL:
                    if (bindingScales[columnIndex] == 0 && column.getType() != Column.Type.STRING) {
                        preparedStatement.setLong(columnIndex, column.asLong());
                    }
                    else {
                        preparedStatement.setBigDecimal(columnIndex, column.asBigDecimal());
                    }
                    break;

                case Types.FLOAT:
                case Types.REAL:
                case Types.DOUBLE:
                    preparedStatement.setDouble(columnIndex, column.asDouble());
                    break;

                case Types.DATE: {
                    boolean attemptedLocalDate = false;
                    if (column instanceof DateColumn dateColumn && !localTemporalBindFailed[columnIndex]) {
                        LocalDate localDate = dateColumn.asLocalDate();
                        if (localDate != null) {
                            try {
                                // Bind LocalDate directly so pre-1582 dates (including Long-backed
                                // proleptic DateColumns) bypass java.sql.Date's hybrid calendar
                                preparedStatement.setObject(columnIndex, localDate);
                                break;
                            }
                            catch (SQLException | AbstractMethodError e) {
                                attemptedLocalDate = true;
                            }
                        }
                    }
                    try {
                        utilDate = column.asDate();
                        preparedStatement.setDate(columnIndex, new java.sql.Date(utilDate.getTime()));
                    }
                    catch (AddaxException e) {
                        throw new SQLException("Failed to convert the column " + column + "to Date type.");
                    }
                    if (attemptedLocalDate) {
                        // Disable LocalDate binding for this column only after legacy setDate
                        // succeeds on the same value, so a transient/value failure does not poison
                        // later rows or sibling columns
                        localTemporalBindFailed[columnIndex] = true;
                    }
                    break;
                }

                case Types.TIME:
                    if (column instanceof DateColumn dateColumn) {
                        LocalTime localTime = dateColumn.asLocalTime();
                        if (localTime != null) {
                            if (!localTemporalBindFailed[columnIndex]) {
                                try {
                                    preparedStatement.setObject(columnIndex, localTime);
                                    break;
                                }
                                catch (SQLException | AbstractMethodError e) {
                                    // Disable LocalTime binding for this column only after legacy
                                    // setTime succeeds on the same value
                                    preparedStatement.setTime(columnIndex, new java.sql.Time(dateColumn.asLong()));
                                    localTemporalBindFailed[columnIndex] = true;
                                    if (localTime.getNano() > 0 && !subsecondFallbackWarned[columnIndex]) {
                                        subsecondFallbackWarned[columnIndex] = true;
                                        LOG.warn("The JDBC driver cannot bind java.time.LocalTime for column {} ({}); "
                                                + "sub-second digits of TIME values will be truncated: {}",
                                                bindingColumnNames[columnIndex], bindingTypeNames[columnIndex], e.getMessage());
                                    }
                                    break;
                                }
                            }
                            if (localTime.getNano() > 0 && !subsecondFallbackWarned[columnIndex]) {
                                subsecondFallbackWarned[columnIndex] = true;
                                LOG.warn("The JDBC driver cannot bind java.time.LocalTime for column {} ({}); "
                                        + "sub-second digits of TIME values will be truncated.",
                                        bindingColumnNames[columnIndex], bindingTypeNames[columnIndex]);
                            }
                            preparedStatement.setTime(columnIndex, new java.sql.Time(dateColumn.asLong()));
                            break;
                        }
                    }
                    java.sql.Time sqlTime = null;
                    try {
                        utilDate = column.asDate();
                    }
                    catch (AddaxException e) {
                        throw new SQLException("Failed to convert the column " + column + " to time type.");
                    }

                    if (null != utilDate) {
                        sqlTime = new java.sql.Time(utilDate.getTime());
                    }
                    preparedStatement.setTime(columnIndex, sqlTime);
                    break;

                case Types.TIMESTAMP: {
                    boolean attemptedLocalDateTime = false;
                    if (column instanceof DateColumn dateColumn && !localTemporalBindFailed[columnIndex]) {
                        LocalDateTime localDateTime = dateColumn.asLocalDateTime();
                        if (localDateTime != null) {
                            try {
                                // Bind LocalDateTime directly via JDBC 4.2 so pre-1582 dates
                                // (including 1582-10-05..14 and Long-backed proleptic DateColumns)
                                // bypass java.sql.Timestamp's hybrid calendar
                                preparedStatement.setObject(columnIndex, localDateTime);
                                break;
                            }
                            catch (SQLException | AbstractMethodError e) {
                                attemptedLocalDateTime = true;
                            }
                        }
                    }
                    java.sql.Timestamp timestamp = column.asTimestamp();
                    if (timestamp != null && column instanceof DateColumn dateColumn
                            && !(dateColumn.getRawData() instanceof LocalTime)
                            && !(dateColumn.getRawData() instanceof LocalDateTime)
                            && dateColumn.getNanos() > 0) {
                        // a DateColumn carrying sub-second precision as epoch millis + nanos
                        // loses sub-millisecond digits in asTimestamp(); rebuild from whole seconds
                        long secondBoundary = timestamp.getTime() - Math.floorMod(timestamp.getTime(), 1000);
                        timestamp = new java.sql.Timestamp(secondBoundary);
                        timestamp.setNanos((int) dateColumn.getNanos());
                    }
                    preparedStatement.setTimestamp(columnIndex, timestamp);
                    if (attemptedLocalDateTime) {
                        localTemporalBindFailed[columnIndex] = true;
                    }
                    break;
                }

                case Types.BINARY:
                case Types.VARBINARY:
                case Types.BLOB:
                case Types.LONGVARBINARY:
                    preparedStatement.setBytes(columnIndex, column.asBytes());
                    break;

                // warn: bit(1) -> Types.BIT using setBoolean
                // warn: bit(>1) -> Types.BIT carrying the packed byte form, using setBytes
                case Types.BIT:
                    // the readers hand a bit(>1) value over packed (see BitUtil); the drivers of
                    // the databases that reach this branch accept those bytes as they are
                    if (bindingPrecisions[columnIndex] == 1) {
                        preparedStatement.setBoolean(columnIndex, column.asBoolean());
                    }
                    else {
                        preparedStatement.setBytes(columnIndex, column.asBytes());
                    }
                    break;

                case Types.OTHER:
                    preparedStatement.setObject(columnIndex, column.asString(), Types.OTHER);
                    break;

                default:
                    throw AddaxException.asAddaxException(
                            NOT_SUPPORT_TYPE,
                            "Not support the type: field name: " + bindingColumnNames[columnIndex]
                                    + ", The SQL type: " + bindingSqlTypes[columnIndex]
                                    + ", The Java type: " + bindingTypeNames[columnIndex]);
            }
            return preparedStatement;
        }

        /**
         * Calculate write record SQL template.
         */
        private void calcWriteRecordSql()
        {
            List<String> valueHolders = new ArrayList<>(columnNumber);
            for (int i = 1; i <= columnNumber; i++) {
                String type = resultSetMetaData.get(i).get("typeName").toString();
                valueHolders.add(calcValueHolder(type));
            }

            insertOrReplaceTemplate = WriterUtil.getWriteTemplate(columns, valueHolders, writeMode, dataBaseType, false);
            writeRecordSql = String.format(insertOrReplaceTemplate, table);
        }

        /**
         * Calculate value holder placeholder for a specific column type.
         *
         * @param columnType the column type name
         * @return the value holder placeholder (typically "?")
         */
        protected String calcValueHolder(String columnType)
        {
            return VALUE_HOLDER;
        }
    }
}
