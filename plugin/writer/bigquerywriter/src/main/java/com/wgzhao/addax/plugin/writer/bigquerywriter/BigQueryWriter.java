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

package com.wgzhao.addax.plugin.writer.bigquerywriter;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONWriter;
import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryError;
import com.google.cloud.bigquery.DatasetId;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FormatOptions;
import com.google.cloud.bigquery.JobId;
import com.google.cloud.bigquery.JobInfo;
import com.google.cloud.bigquery.JobStatus;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.Table;
import com.google.cloud.bigquery.TableDataWriteChannel;
import com.google.cloud.bigquery.TableDefinition;
import com.google.cloud.bigquery.TableId;
import com.google.cloud.bigquery.TableResult;
import com.google.cloud.bigquery.WriteChannelConfiguration;
import com.wgzhao.addax.core.element.Column;
import com.wgzhao.addax.core.element.ColumnCast;
import com.wgzhao.addax.core.element.DateColumn;
import com.wgzhao.addax.core.element.Record;
import com.wgzhao.addax.core.element.StringColumn;
import com.wgzhao.addax.core.element.TimestampColumn;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.plugin.RecordReceiver;
import com.wgzhao.addax.core.plugin.TaskPluginCollector;
import com.wgzhao.addax.core.spi.Writer;
import com.wgzhao.addax.core.transport.record.DefaultRecord;
import com.wgzhao.addax.core.util.Configuration;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TimeZone;

import static com.wgzhao.addax.core.spi.ErrorCode.CONFIG_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.EXECUTE_FAIL;
import static com.wgzhao.addax.core.spi.ErrorCode.ILLEGAL_VALUE;
import static com.wgzhao.addax.core.spi.ErrorCode.IO_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.REQUIRED_VALUE;

/**
 * Writes data into Google BigQuery via batched NDJSON Load Jobs.
 */
public class BigQueryWriter
        extends Writer
{
    private static final Logger LOG = LoggerFactory.getLogger(BigQueryWriter.class);

    private static final DateTimeFormatter DATE_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd");
    private static final DateTimeFormatter TIME_FMT = DateTimeFormatter.ofPattern("HH:mm:ss.SSSSSS");
    private static final DateTimeFormatter DATETIME_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS");

    /**
     * Job lifecycle implementation for BigQueryWriter.
     */
    public static class Job
            extends Writer.Job
    {
        private static final Logger LOG = LoggerFactory.getLogger(Job.class);

        private Configuration originalConfig;
        private BigQuery bigQuery;
        private String projectId;
        private String dataset;
        private String table;
        private String writeMode;

        @Override
        public void init()
        {
            this.originalConfig = super.getPluginJobConf();
            this.projectId = originalConfig.getNecessaryValue(BigQueryWriterKey.PROJECT_ID, REQUIRED_VALUE).trim();
            this.dataset = originalConfig.getNecessaryValue(BigQueryWriterKey.DATASET, REQUIRED_VALUE).trim();
            this.table = originalConfig.getNecessaryValue(BigQueryWriterKey.TABLE, REQUIRED_VALUE).trim();
            this.writeMode = normalizeWriteMode(originalConfig.getString(BigQueryWriterKey.WRITE_MODE, "append"));

            List<String> columns = originalConfig.getList(BigQueryWriterKey.COLUMN, String.class);
            if (columns == null || columns.isEmpty()) {
                throw AddaxException.asAddaxException(REQUIRED_VALUE,
                        "'column' is required for bigquerywriter.");
            }
            this.bigQuery = BigQueryClientFactory.createClient(originalConfig);
        }

        @Override
        public void prepare()
        {
            executeSqlList(bigQuery, originalConfig, projectId, dataset,
                    originalConfig.getList(BigQueryWriterKey.PRE_SQL, String.class), "preSql");

            if ("truncate".equals(writeMode)) {
                String truncateSql = String.format("TRUNCATE TABLE `%s.%s.%s`", projectId, dataset, table);
                LOG.info("writeMode=truncate: executing {}", truncateSql);
                executeSql(bigQuery, originalConfig, projectId, dataset, truncateSql);
            }
            else if ("empty".equals(writeMode)) {
                LOG.info("writeMode=empty: verifying target table `{}.{}.{}` is empty", projectId, dataset, table);
                assertTableEmpty(bigQuery, originalConfig, projectId, dataset, table);
            }
        }

        @Override
        public List<Configuration> split(int mandatoryNumber)
        {
            List<Configuration> taskConfigs = new ArrayList<>(mandatoryNumber);
            for (int i = 0; i < mandatoryNumber; i++) {
                taskConfigs.add(originalConfig.clone());
            }
            return taskConfigs;
        }

        @Override
        public void post()
        {
            executeSqlList(bigQuery, originalConfig, projectId, dataset,
                    originalConfig.getList(BigQueryWriterKey.POST_SQL, String.class), "postSql");
        }

        @Override
        public void destroy()
        {
            // nothing to clean up
        }
    }

    /**
     * Task lifecycle implementation for BigQueryWriter.
     */
    public static class Task
            extends Writer.Task
    {
        private static final Logger LOG = LoggerFactory.getLogger(Task.class);

        private Configuration taskConfig;
        private BigQuery bigQuery;
        private TableId tableId;
        private List<String> columns;
        private List<Field> targetFields;
        private ZoneId columnZoneId;
        private int batchSize;
        private long batchByteSize;
        private int maxBadRecords;
        private boolean ignoreUnknownValues;

        private ByteArrayOutputStream buffer;
        private int bufferedRows;
        private long totalRowsWritten;
        private int batchesFlushed;

        @Override
        public void init()
        {
            this.taskConfig = super.getPluginJobConf();
            String projectId = taskConfig.getNecessaryValue(BigQueryWriterKey.PROJECT_ID, REQUIRED_VALUE).trim();
            String dataset = taskConfig.getNecessaryValue(BigQueryWriterKey.DATASET, REQUIRED_VALUE).trim();
            String table = taskConfig.getNecessaryValue(BigQueryWriterKey.TABLE, REQUIRED_VALUE).trim();

            this.tableId = TableId.of(projectId, dataset, table);
            normalizeWriteMode(taskConfig.getString(BigQueryWriterKey.WRITE_MODE, "append"));
            this.columnZoneId = resolveColumnZoneId(taskConfig);
            this.batchSize = taskConfig.getInt(BigQueryWriterKey.BATCH_SIZE, BigQueryWriterKey.DEFAULT_BATCH_SIZE);
            this.batchByteSize = taskConfig.getLong(BigQueryWriterKey.BATCH_BYTE_SIZE,
                    BigQueryWriterKey.DEFAULT_BATCH_BYTE_SIZE);
            this.maxBadRecords = taskConfig.getInt(BigQueryWriterKey.MAX_BAD_RECORDS,
                    BigQueryWriterKey.DEFAULT_MAX_BAD_RECORDS);
            this.ignoreUnknownValues = taskConfig.getBool(BigQueryWriterKey.IGNORE_UNKNOWN_VALUES, false);

            if (this.batchSize <= 0) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        "'batchSize' must be positive, got: " + this.batchSize);
            }
            if (this.batchByteSize <= 0) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        "'batchByteSize' must be positive, got: " + this.batchByteSize);
            }

            this.bigQuery = BigQueryClientFactory.createClient(taskConfig);
            resolveTargetSchema();

            this.buffer = new ByteArrayOutputStream(64 * 1024);
            this.bufferedRows = 0;
            this.totalRowsWritten = 0;
            this.batchesFlushed = 0;
        }

        private void resolveTargetSchema()
        {
            Table tbl = bigQuery.getTable(tableId);
            if (tbl == null) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        "Target BigQuery table does not exist: " + tableId);
            }
            TableDefinition def = tbl.getDefinition();
            Schema schema = def != null ? def.getSchema() : null;
            FieldList tableFields = schema != null ? schema.getFields() : null;
            if (tableFields == null || tableFields.isEmpty()) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        "Target BigQuery table has no schema: " + tableId);
            }

            List<String> configured = taskConfig.getList(BigQueryWriterKey.COLUMN, String.class);
            if (configured.size() == 1 && "*".equals(configured.get(0).trim())) {
                this.columns = new ArrayList<>(tableFields.size());
                this.targetFields = new ArrayList<>(tableFields.size());
                for (Field f : tableFields) {
                    this.columns.add(f.getName());
                    this.targetFields.add(f);
                }
                return;
            }

            Map<String, Field> byName = new LinkedHashMap<>();
            Map<String, Field> byLowerName = new LinkedHashMap<>();
            for (Field f : tableFields) {
                byName.put(f.getName(), f);
                byLowerName.put(f.getName().toLowerCase(Locale.ROOT), f);
            }

            this.columns = new ArrayList<>(configured.size());
            this.targetFields = new ArrayList<>(configured.size());
            for (String rawCol : configured) {
                String colName = rawCol == null ? "" : rawCol.trim();
                Field matched = byName.get(colName);
                if (matched == null) {
                    matched = byLowerName.get(colName.toLowerCase(Locale.ROOT));
                }
                if (matched == null) {
                    throw AddaxException.asAddaxException(CONFIG_ERROR,
                            String.format("Configured column '%s' does not exist in BigQuery table %s",
                                    colName, tableId));
                }
                this.columns.add(matched.getName());
                this.targetFields.add(matched);
            }
        }

        @Override
        public void startWrite(RecordReceiver recordReceiver)
        {
            Record record;
            while ((record = recordReceiver.getFromReader()) != null) {
                if (record.getColumnNumber() != columns.size()) {
                    throw AddaxException.asAddaxException(CONFIG_ERROR,
                            String.format(
                                    "The number of columns(%d) in the record does not match the number of columns(%d) in the configuration",
                                    record.getColumnNumber(), columns.size()));
                }
                byte[] line;
                try {
                    line = encodeRecordToNdjson(record, columns, targetFields, columnZoneId);
                }
                catch (Exception e) {
                    getTaskPluginCollector().collectDirtyRecord(record, e);
                    continue;
                }
                buffer.writeBytes(line);
                buffer.write('\n');
                bufferedRows++;
                if (bufferedRows >= batchSize || buffer.size() >= batchByteSize) {
                    flushBatch();
                }
            }
        }

        @Override
        public void post()
        {
            if (bufferedRows > 0) {
                flushBatch();
            }
            LOG.info("BigQueryWriter task finished: {} row(s) loaded in {} batch(es) into {}.",
                    totalRowsWritten, batchesFlushed, tableId);
        }

        @Override
        public void destroy()
        {
            // Flush is performed in post() so that Load Jobs complete before the task succeeds.
        }

        private void flushBatch()
        {
            byte[] payload = buffer.toByteArray();
            int rowsInBatch = bufferedRows;

            // Preconditions for writeMode=truncate and writeMode=empty are enforced once in
            // Job.prepare() so concurrent task channels never race on WRITE_EMPTY.
            WriteChannelConfiguration writeConfig = WriteChannelConfiguration.newBuilder(tableId)
                    .setFormatOptions(FormatOptions.json())
                    .setWriteDisposition(JobInfo.WriteDisposition.WRITE_APPEND)
                    .setMaxBadRecords(maxBadRecords)
                    .setIgnoreUnknownValues(ignoreUnknownValues)
                    .build();

            JobId jobId = BigQueryClientFactory.buildJobId(taskConfig);
            TableDataWriteChannel channel = bigQuery.writer(jobId, writeConfig);
            try {
                ByteBuffer bb = ByteBuffer.wrap(payload);
                while (bb.hasRemaining()) {
                    channel.write(bb);
                }
                channel.close();
            }
            catch (IOException e) {
                throw AddaxException.asAddaxException(IO_ERROR,
                        "Failed to upload Load Job batch to BigQuery table " + tableId + ": " + e.getMessage(), e);
            }

            com.google.cloud.bigquery.Job loadJob = channel.getJob();
            if (loadJob == null) {
                throw AddaxException.asAddaxException(EXECUTE_FAIL,
                        "BigQuery Load Job handle was null after closing upload channel for " + tableId);
            }
            try {
                loadJob = loadJob.waitFor();
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw AddaxException.asAddaxException(EXECUTE_FAIL,
                        "Interrupted while waiting for BigQuery Load Job " + loadJob.getJobId().getJob(), e);
            }

            if (loadJob == null) {
                throw AddaxException.asAddaxException(EXECUTE_FAIL,
                        "BigQuery Load Job disappeared before completion for " + tableId);
            }
            handleLoadJobStatus(loadJob.getStatus(), getTaskPluginCollector(), tableId);

            totalRowsWritten += rowsInBatch;
            batchesFlushed++;
            buffer.reset();
            bufferedRows = 0;
            LOG.debug("Flushed batch #{} ({} rows, {} bytes) into {}.",
                    batchesFlushed, rowsInBatch, payload.length, tableId);
        }
    }

    static String normalizeWriteMode(String rawMode)
    {
        if (StringUtils.isBlank(rawMode)) {
            return "append";
        }
        String normalized = rawMode.trim().toLowerCase(Locale.ROOT);
        return switch (normalized) {
            case "append", "write_append" -> "append";
            case "truncate", "overwrite", "write_truncate" -> "truncate";
            case "empty", "write_empty" -> "empty";
            default -> throw AddaxException.asAddaxException(ILLEGAL_VALUE,
                    "Unsupported BigQuery writeMode '" + rawMode
                            + "'. Expected one of: append, truncate, empty.");
        };
    }

    static ZoneId resolveColumnZoneId(Configuration conf)
    {
        if (conf != null) {
            String tz = conf.getString("common.column.timeZone");
            if (StringUtils.isNotBlank(tz)) {
                return TimeZone.getTimeZone(tz.trim()).toZoneId();
            }
        }
        return ColumnCast.getTimeZone();
    }

    static void handleLoadJobStatus(JobStatus status, TaskPluginCollector collector, TableId tableId)
    {
        if (status == null) {
            return;
        }
        handleLoadJobErrors(status.getError(), status.getExecutionErrors(), collector, tableId);
    }

    static void handleLoadJobErrors(BigQueryError error, List<BigQueryError> rowErrors,
            TaskPluginCollector collector, TableId tableId)
    {
        if (error != null) {
            throw AddaxException.asAddaxException(EXECUTE_FAIL,
                    "BigQuery Load Job failed for " + tableId + ": " + formatBigQueryError(error));
        }
        // When maxBadRecords > 0, BigQuery may complete the Load Job while reporting skipped
        // bad rows in status.errors. Surface each error via TaskPluginCollector so Addax's
        // setting.errorLimit tracks server-side bad rows consistently with client-side ones.
        if (rowErrors != null && !rowErrors.isEmpty()) {
            for (BigQueryError rowError : rowErrors) {
                String message = formatBigQueryError(rowError);
                LOG.warn("BigQuery Load Job reported bad row for {}: {}", tableId, message);
                if (collector != null) {
                    Record dirty = new DefaultRecord();
                    dirty.addColumn(new StringColumn(message));
                    collector.collectDirtyRecord(dirty, message);
                }
            }
        }
    }

    private static String formatBigQueryError(BigQueryError error)
    {
        if (error == null) {
            return "unknown error";
        }
        StringBuilder sb = new StringBuilder();
        if (StringUtils.isNotBlank(error.getReason())) {
            sb.append('[').append(error.getReason()).append("] ");
        }
        if (StringUtils.isNotBlank(error.getLocation())) {
            sb.append('(').append(error.getLocation()).append(") ");
        }
        sb.append(StringUtils.defaultIfBlank(error.getMessage(), "unknown error"));
        return sb.toString();
    }

    static void assertTableEmpty(BigQuery bigQuery, Configuration conf,
            String projectId, String dataset, String table)
    {
        String checkSql = String.format("SELECT 1 FROM `%s.%s.%s` LIMIT 1", projectId, dataset, table);
        QueryJobConfiguration queryConfig = QueryJobConfiguration.newBuilder(checkSql)
                .setUseLegacySql(false)
                .setDefaultDataset(DatasetId.of(projectId, dataset))
                .build();
        JobId jobId = BigQueryClientFactory.buildJobId(conf);
        com.google.cloud.bigquery.Job job = bigQuery.create(JobInfo.of(jobId, queryConfig));
        try {
            job = job.waitFor();
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw AddaxException.asAddaxException(EXECUTE_FAIL,
                    "Interrupted while checking emptiness of BigQuery table: " + checkSql, e);
        }
        if (job == null) {
            throw AddaxException.asAddaxException(EXECUTE_FAIL,
                    "BigQuery emptiness check job disappeared: " + checkSql);
        }
        BigQueryError error = job.getStatus() != null ? job.getStatus().getError() : null;
        if (error != null) {
            throw AddaxException.asAddaxException(EXECUTE_FAIL,
                    "BigQuery emptiness check failed (" + checkSql + "): " + error.getMessage());
        }
        TableResult result;
        try {
            result = job.getQueryResults(BigQuery.QueryResultsOption.pageSize(1));
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw AddaxException.asAddaxException(EXECUTE_FAIL,
                    "Interrupted while reading emptiness check results for " + table, e);
        }
        if (result != null && result.iterateAll().iterator().hasNext()) {
            throw AddaxException.asAddaxException(EXECUTE_FAIL,
                    String.format("writeMode=empty requires target BigQuery table `%s.%s.%s` to be empty, "
                            + "but it already contains rows.", projectId, dataset, table));
        }
    }

    static byte[] encodeRecordToNdjson(Record record, List<String> columns, List<Field> targetFields)
    {
        return encodeRecordToNdjson(record, columns, targetFields, ColumnCast.getTimeZone());
    }

    static byte[] encodeRecordToNdjson(Record record, List<String> columns, List<Field> targetFields, ZoneId zoneId)
    {
        Map<String, Object> row = new LinkedHashMap<>(columns.size() * 2);
        for (int i = 0; i < columns.size(); i++) {
            Column col = record.getColumn(i);
            Field field = targetFields.get(i);
            row.put(columns.get(i), convertColumnValue(col, field, zoneId));
        }
        return JSON.toJSONString(row, JSONWriter.Feature.WriteMapNullValue).getBytes(StandardCharsets.UTF_8);
    }

    static StandardSQLTypeName resolveStandardType(Field field)
    {
        if (field == null || field.getType() == null) {
            return StandardSQLTypeName.STRING;
        }
        StandardSQLTypeName std = field.getType().getStandardType();
        if (std != null) {
            return std;
        }
        String raw = field.getType().name();
        if (raw == null) {
            return StandardSQLTypeName.STRING;
        }
        return switch (raw.trim().toUpperCase(Locale.ROOT)) {
            case "BOOL", "BOOLEAN" -> StandardSQLTypeName.BOOL;
            case "INT64", "INTEGER", "INT", "SMALLINT", "BIGINT", "TINYINT", "BYTEINT" -> StandardSQLTypeName.INT64;
            case "FLOAT64", "FLOAT" -> StandardSQLTypeName.FLOAT64;
            case "NUMERIC", "DECIMAL" -> StandardSQLTypeName.NUMERIC;
            case "BIGNUMERIC", "BIGDECIMAL" -> StandardSQLTypeName.BIGNUMERIC;
            case "BYTES" -> StandardSQLTypeName.BYTES;
            case "DATE" -> StandardSQLTypeName.DATE;
            case "TIME" -> StandardSQLTypeName.TIME;
            case "DATETIME" -> StandardSQLTypeName.DATETIME;
            case "TIMESTAMP" -> StandardSQLTypeName.TIMESTAMP;
            case "STRUCT", "RECORD" -> StandardSQLTypeName.STRUCT;
            case "ARRAY" -> StandardSQLTypeName.ARRAY;
            case "GEOGRAPHY" -> StandardSQLTypeName.GEOGRAPHY;
            case "JSON" -> StandardSQLTypeName.JSON;
            default -> StandardSQLTypeName.STRING;
        };
    }

    static Object convertColumnValue(Column col, Field field)
    {
        return convertColumnValue(col, field, ColumnCast.getTimeZone());
    }

    static Object convertColumnValue(Column col, Field field, ZoneId zoneId)
    {
        if (col == null || col.getRawData() == null) {
            return null;
        }
        ZoneId effectiveZone = zoneId != null ? zoneId : ColumnCast.getTimeZone();
        StandardSQLTypeName type = resolveStandardType(field);
        if (field.getMode() == Field.Mode.REPEATED || type == StandardSQLTypeName.STRUCT) {
            String raw = col.asString();
            if (StringUtils.isBlank(raw)) {
                return null;
            }
            return JSON.parse(raw);
        }

        return switch (type) {
            case BOOL -> col.asBoolean();
            case INT64 -> col.asLong();
            case FLOAT64 -> col.asDouble();
            case NUMERIC, BIGNUMERIC -> col.asBigDecimal().toPlainString();
            case BYTES -> Base64.getEncoder().encodeToString(col.asBytes());
            case DATE -> formatDateColumn(col, effectiveZone);
            case TIME -> formatTimeColumn(col, effectiveZone);
            case DATETIME -> formatDateTimeColumn(col, effectiveZone);
            case TIMESTAMP -> formatTimestampColumn(col);
            default -> col.asString();
        };
    }

    private static String formatDateColumn(Column col, ZoneId zoneId)
    {
        if (col instanceof TimestampColumn tsCol) {
            Timestamp ts = tsCol.asTimestamp();
            return ts == null ? null : DATE_FMT.format(ts.toInstant().atZone(zoneId).toLocalDate());
        }
        if (col instanceof DateColumn dateCol) {
            if (dateCol.getRawData() instanceof LocalDate ld) {
                return DATE_FMT.format(ld);
            }
            if (dateCol.getRawData() instanceof LocalDateTime ldt) {
                return DATE_FMT.format(ldt.toLocalDate());
            }
            Date date = col.asDate();
            return date == null ? null : DATE_FMT.format(date.toInstant().atZone(zoneId).toLocalDate());
        }
        return col.asString();
    }

    private static String formatTimeColumn(Column col, ZoneId zoneId)
    {
        if (col instanceof TimestampColumn tsCol) {
            Timestamp ts = tsCol.asTimestamp();
            return ts == null ? null : TIME_FMT.format(ts.toInstant().atZone(zoneId).toLocalTime());
        }
        if (col instanceof DateColumn dateCol) {
            if (dateCol.getRawData() instanceof LocalTime lt) {
                return TIME_FMT.format(lt);
            }
            if (dateCol.getRawData() instanceof LocalDateTime ldt) {
                return TIME_FMT.format(ldt.toLocalTime());
            }
            Long millis = dateCol.asLong();
            if (millis == null) {
                return null;
            }
            LocalTime lt = Instant.ofEpochMilli(millis).atZone(zoneId).toLocalTime();
            long nanos = dateCol.getNanos();
            if (nanos > 0) {
                lt = lt.withNano((int) nanos);
            }
            return TIME_FMT.format(lt);
        }
        return col.asString();
    }

    private static String formatDateTimeColumn(Column col, ZoneId zoneId)
    {
        if (col instanceof TimestampColumn tsCol) {
            Timestamp ts = tsCol.asTimestamp();
            return ts == null ? null : DATETIME_FMT.format(ts.toInstant().atZone(zoneId).toLocalDateTime());
        }
        if (col instanceof DateColumn dateCol) {
            if (dateCol.getRawData() instanceof LocalDateTime ldt) {
                return DATETIME_FMT.format(ldt);
            }
            if (dateCol.getRawData() instanceof LocalDate ld) {
                return DATETIME_FMT.format(ld.atStartOfDay());
            }
            if (dateCol.getRawData() instanceof LocalTime lt) {
                return DATETIME_FMT.format(LocalDate.ofEpochDay(0).atTime(lt));
            }
            Long millis = dateCol.asLong();
            if (millis == null) {
                return null;
            }
            LocalDateTime ldt = Instant.ofEpochMilli(millis).atZone(zoneId).toLocalDateTime();
            long nanos = dateCol.getNanos();
            if (nanos > 0) {
                ldt = ldt.withNano((int) nanos);
            }
            return DATETIME_FMT.format(ldt);
        }
        return col.asString();
    }

    private static String formatTimestampColumn(Column col)
    {
        if (col instanceof TimestampColumn tsCol) {
            Timestamp ts = tsCol.asTimestamp();
            return ts == null ? null : ts.toInstant().toString();
        }
        if (col instanceof DateColumn) {
            Date date = col.asDate();
            return date == null ? null : Instant.ofEpochMilli(date.getTime()).toString();
        }
        return col.asString();
    }

    private static void executeSqlList(BigQuery bigQuery, Configuration conf,
            String projectId, String dataset, List<String> sqlList, String label)
    {
        if (sqlList == null || sqlList.isEmpty()) {
            return;
        }
        for (String sql : sqlList) {
            if (StringUtils.isNotBlank(sql)) {
                executeSql(bigQuery, conf, projectId, dataset, sql.trim());
            }
        }
    }

    private static void executeSql(BigQuery bigQuery, Configuration conf,
            String projectId, String dataset, String sql)
    {
        QueryJobConfiguration queryConfig = QueryJobConfiguration.newBuilder(sql)
                .setUseLegacySql(false)
                .setDefaultDataset(DatasetId.of(projectId, dataset))
                .build();
        JobId jobId = BigQueryClientFactory.buildJobId(conf);
        com.google.cloud.bigquery.Job job = bigQuery.create(JobInfo.of(jobId, queryConfig));
        try {
            job = job.waitFor();
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw AddaxException.asAddaxException(EXECUTE_FAIL,
                    "Interrupted while executing BigQuery SQL: " + sql, e);
        }
        if (job == null) {
            throw AddaxException.asAddaxException(EXECUTE_FAIL,
                    "BigQuery SQL job disappeared: " + sql);
        }
        BigQueryError error = job.getStatus() != null ? job.getStatus().getError() : null;
        if (error != null) {
            throw AddaxException.asAddaxException(EXECUTE_FAIL,
                    "BigQuery SQL execution failed (" + sql + "): " + error.getMessage());
        }
    }
}
