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

package com.wgzhao.addax.plugin.reader.bigqueryreader;

import com.alibaba.fastjson2.JSON;
import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryError;
import com.google.cloud.bigquery.DatasetId;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldList;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.Job;
import com.google.cloud.bigquery.JobId;
import com.google.cloud.bigquery.JobInfo;
import com.google.cloud.bigquery.QueryJobConfiguration;
import com.google.cloud.bigquery.Schema;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.TableResult;
import com.wgzhao.addax.core.element.BoolColumn;
import com.wgzhao.addax.core.element.BytesColumn;
import com.wgzhao.addax.core.element.Column;
import com.wgzhao.addax.core.element.ColumnCast;
import com.wgzhao.addax.core.element.DateColumn;
import com.wgzhao.addax.core.element.DoubleColumn;
import com.wgzhao.addax.core.element.LongColumn;
import com.wgzhao.addax.core.element.Record;
import com.wgzhao.addax.core.element.StringColumn;
import com.wgzhao.addax.core.element.TimestampColumn;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.plugin.RecordSender;
import com.wgzhao.addax.core.spi.Reader;
import com.wgzhao.addax.core.util.Configuration;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Date;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TimeZone;

import static com.wgzhao.addax.core.spi.ErrorCode.CONFIG_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.EXECUTE_FAIL;
import static com.wgzhao.addax.core.spi.ErrorCode.REQUIRED_VALUE;

/**
 * Reads data from Google BigQuery via the REST Query API.
 */
public class BigQueryReader
        extends Reader
{
    /**
     * Job lifecycle implementation for BigQueryReader.
     */
    public static class Job
            extends Reader.Job
    {
        private static final Logger LOG = LoggerFactory.getLogger(Job.class);

        private Configuration originalConfig;
        private List<String> queries;

        @Override
        public void init()
        {
            this.originalConfig = super.getPluginJobConf();
            this.originalConfig.getNecessaryValue(BigQueryKey.PROJECT_ID, REQUIRED_VALUE);
            this.queries = resolveQueries(this.originalConfig);
            LOG.info("Initialized BigQueryReader with {} query task(s).", this.queries.size());
        }

        @Override
        public List<Configuration> split(int adviceNumber)
        {
            List<Configuration> taskConfigs = new ArrayList<>(this.queries.size());
            for (String sql : this.queries) {
                Configuration taskConf = this.originalConfig.clone();
                taskConf.set(BigQueryKey.TASK_QUERY_SQL, sql);
                taskConfigs.add(taskConf);
            }
            return taskConfigs;
        }

        @Override
        public void destroy()
        {
            // nothing to clean up
        }
    }

    /**
     * Task lifecycle implementation for BigQueryReader.
     */
    public static class Task
            extends Reader.Task
    {
        private static final Logger LOG = LoggerFactory.getLogger(Task.class);

        private Configuration taskConfig;
        private BigQuery bigQuery;
        private String querySql;
        private long pageSize;
        private boolean useLegacySql;
        private Long maximumBytesBilled;
        private String projectId;
        private String dataset;
        private ZoneId columnZoneId;

        @Override
        public void init()
        {
            this.taskConfig = super.getPluginJobConf();
            this.projectId = taskConfig.getNecessaryValue(BigQueryKey.PROJECT_ID, REQUIRED_VALUE);
            this.dataset = taskConfig.getString(BigQueryKey.DATASET);
            this.querySql = taskConfig.getNecessaryValue(BigQueryKey.TASK_QUERY_SQL, REQUIRED_VALUE);
            this.pageSize = taskConfig.getLong(BigQueryKey.PAGE_SIZE, BigQueryKey.DEFAULT_PAGE_SIZE);
            if (this.pageSize <= 0) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        "'pageSize' must be positive, got: " + this.pageSize);
            }
            this.useLegacySql = taskConfig.getBool(BigQueryKey.USE_LEGACY_SQL, false);
            this.maximumBytesBilled = taskConfig.getLong(BigQueryKey.MAXIMUM_BYTES_BILLED);
            this.columnZoneId = resolveColumnZoneId(taskConfig);
            this.bigQuery = BigQueryClientFactory.createClient(taskConfig);
        }

        @Override
        public void startRead(RecordSender recordSender)
        {
            LOG.info("Executing BigQuery query: {}", querySql);
            QueryJobConfiguration.Builder queryBuilder = QueryJobConfiguration.newBuilder(querySql)
                    .setUseLegacySql(useLegacySql);
            if (StringUtils.isNotBlank(dataset)) {
                queryBuilder.setDefaultDataset(DatasetId.of(projectId, dataset.trim()));
            }
            if (maximumBytesBilled != null && maximumBytesBilled > 0) {
                queryBuilder.setMaximumBytesBilled(maximumBytesBilled);
            }

            JobId jobId = BigQueryClientFactory.buildJobId(taskConfig);
            com.google.cloud.bigquery.Job queryJob = bigQuery.create(JobInfo.of(jobId, queryBuilder.build()));
            try {
                queryJob = queryJob.waitFor();
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw AddaxException.asAddaxException(EXECUTE_FAIL,
                        "Interrupted while waiting for BigQuery query job: " + jobId.getJob(), e);
            }

            if (queryJob == null) {
                throw AddaxException.asAddaxException(EXECUTE_FAIL,
                        "BigQuery query job no longer exists: " + jobId.getJob());
            }
            BigQueryError error = queryJob.getStatus() != null ? queryJob.getStatus().getError() : null;
            if (error != null) {
                throw AddaxException.asAddaxException(EXECUTE_FAIL,
                        "BigQuery query failed: " + error.getMessage());
            }

            TableResult result;
            try {
                result = queryJob.getQueryResults(BigQuery.QueryResultsOption.pageSize(pageSize));
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw AddaxException.asAddaxException(EXECUTE_FAIL,
                        "Interrupted while fetching BigQuery query results: " + jobId.getJob(), e);
            }

            Schema schema = result.getSchema();
            if (schema == null || schema.getFields() == null || schema.getFields().isEmpty()) {
                LOG.info("BigQuery query returned empty schema; 0 rows emitted.");
                return;
            }

            FieldList fields = schema.getFields();
            long rowCount = 0;
            for (FieldValueList row : result.iterateAll()) {
                Record record = recordSender.createRecord();
                for (int i = 0; i < fields.size(); i++) {
                    Field field = fields.get(i);
                    FieldValue value = row.get(i);
                    record.addColumn(convertFieldValue(field, value, columnZoneId));
                }
                recordSender.sendToWriter(record);
                rowCount++;
            }
            LOG.info("BigQueryReader finished reading {} row(s).", rowCount);
        }

        @Override
        public void destroy()
        {
            // BigQuery HTTP client does not hold persistent resources to close
        }
    }

    static List<String> resolveQueries(Configuration conf)
    {
        Object rawQuerySql = conf.get(BigQueryKey.QUERY_SQL);
        if (rawQuerySql != null) {
            List<String> sqlList = new ArrayList<>();
            if (rawQuerySql instanceof List) {
                for (String sql : conf.getList(BigQueryKey.QUERY_SQL, String.class)) {
                    if (StringUtils.isNotBlank(sql)) {
                        sqlList.add(sql.trim());
                    }
                }
            }
            else if (rawQuerySql instanceof String s && StringUtils.isNotBlank(s)) {
                sqlList.add(s.trim());
            }
            if (sqlList.isEmpty()) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        "'querySql' is configured but contains no non-empty SQL statements.");
            }
            return sqlList;
        }

        String projectId = conf.getNecessaryValue(BigQueryKey.PROJECT_ID, REQUIRED_VALUE).trim();
        String dataset = conf.getNecessaryValue(BigQueryKey.DATASET, REQUIRED_VALUE).trim();
        String table = conf.getNecessaryValue(BigQueryKey.TABLE, REQUIRED_VALUE).trim();
        List<String> columns = conf.getList(BigQueryKey.COLUMN, String.class);
        String where = conf.getString(BigQueryKey.WHERE);

        return Collections.singletonList(buildSelectSql(projectId, dataset, table, columns, where));
    }

    static String buildSelectSql(String projectId, String dataset, String table,
            List<String> columns, String where)
    {
        String projection;
        if (columns == null || columns.isEmpty()
                || (columns.size() == 1 && "*".equals(columns.get(0).trim()))) {
            projection = "*";
        }
        else {
            List<String> quoted = new ArrayList<>(columns.size());
            for (String col : columns) {
                String trimmed = col == null ? "" : col.trim();
                if (trimmed.isEmpty()) {
                    throw AddaxException.asAddaxException(CONFIG_ERROR,
                            "Column list must not contain empty column names.");
                }
                if ("*".equals(trimmed) || isSimpleIdentifier(trimmed)) {
                    quoted.add("*".equals(trimmed) ? "*" : "`" + trimmed + "`");
                }
                else {
                    quoted.add(trimmed);
                }
            }
            projection = String.join(", ", quoted);
        }

        StringBuilder sb = new StringBuilder();
        sb.append("SELECT ").append(projection)
                .append(" FROM `").append(projectId).append('.')
                .append(dataset).append('.').append(table).append('`');
        if (StringUtils.isNotBlank(where)) {
            sb.append(" WHERE ").append(where.trim());
        }
        return sb.toString();
    }

    private static boolean isSimpleIdentifier(String name)
    {
        for (int i = 0; i < name.length(); i++) {
            char c = name.charAt(i);
            boolean valid = (c >= 'a' && c <= 'z')
                    || (c >= 'A' && c <= 'Z')
                    || c == '_'
                    || (i > 0 && c >= '0' && c <= '9');
            if (!valid) {
                return false;
            }
        }
        return !name.isEmpty();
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

    static Column convertFieldValue(Field field, FieldValue value)
    {
        return convertFieldValue(field, value, ColumnCast.getTimeZone());
    }

    static Column convertFieldValue(Field field, FieldValue value, ZoneId zoneId)
    {
        StandardSQLTypeName type = resolveStandardType(field);
        if (value == null || value.isNull()) {
            return nullColumnFor(field.getMode(), type);
        }
        if (field.getMode() == Field.Mode.REPEATED || type == StandardSQLTypeName.STRUCT) {
            return new StringColumn(JSON.toJSONString(toPlainJavaObject(field, value)));
        }

        ZoneId effectiveZone = zoneId != null ? zoneId : ColumnCast.getTimeZone();
        return switch (type) {
            case BOOL -> new BoolColumn(value.getBooleanValue());
            case INT64 -> new LongColumn(value.getLongValue());
            case FLOAT64 -> new DoubleColumn(value.getDoubleValue());
            case NUMERIC, BIGNUMERIC -> new DoubleColumn(value.getNumericValue());
            case BYTES -> new BytesColumn(value.getBytesValue());
            case DATE -> {
                LocalDate ld = LocalDate.parse(value.getStringValue());
                long epochMilli = ld.atStartOfDay(effectiveZone).toInstant().toEpochMilli();
                yield new DateColumn(new Date(epochMilli));
            }
            case TIME -> {
                LocalTime lt = LocalTime.parse(value.getStringValue());
                long epochMilli = LocalDate.of(1970, 1, 1).atTime(lt).atZone(effectiveZone).toInstant().toEpochMilli();
                int nanos = lt.getNano();
                int jdbcPrecision = nanos > 0 ? 17 : 10;
                yield new DateColumn(new Time(epochMilli), nanos, jdbcPrecision);
            }
            case DATETIME -> {
                LocalDateTime ldt = LocalDateTime.parse(value.getStringValue().replace(' ', 'T'));
                Instant instant = ldt.atZone(effectiveZone).toInstant();
                DateColumn col = new DateColumn(new Timestamp(instant.toEpochMilli()));
                if (ldt.getNano() > 0) {
                    col.setNanos(ldt.getNano());
                    col.setPrecision(6);
                }
                yield col;
            }
            case TIMESTAMP -> new TimestampColumn(Timestamp.from(value.getTimestampInstant()));
            default -> new StringColumn(value.getStringValue());
        };
    }

    private static Column nullColumnFor(Field.Mode mode, StandardSQLTypeName type)
    {
        if (mode == Field.Mode.REPEATED || type == StandardSQLTypeName.STRUCT) {
            return new StringColumn(null);
        }
        return switch (type) {
            case BOOL -> new BoolColumn((Boolean) null);
            case INT64 -> new LongColumn((Long) null);
            case FLOAT64, NUMERIC, BIGNUMERIC -> new DoubleColumn((Double) null);
            case BYTES -> new BytesColumn(null);
            case DATE, TIME, DATETIME -> new DateColumn((Long) null);
            case TIMESTAMP -> new TimestampColumn((Timestamp) null);
            default -> new StringColumn(null);
        };
    }

    private static Object toPlainJavaObject(Field field, FieldValue value)
    {
        if (value == null || value.isNull()) {
            return null;
        }
        if (value.getAttribute() == FieldValue.Attribute.REPEATED) {
            List<FieldValue> repeated = value.getRepeatedValue();
            List<Object> list = new ArrayList<>(repeated.size());
            Field elementField = field.toBuilder().setMode(Field.Mode.NULLABLE).build();
            for (FieldValue elem : repeated) {
                list.add(toPlainJavaObject(elementField, elem));
            }
            return list;
        }
        if (value.getAttribute() == FieldValue.Attribute.RECORD) {
            FieldList subFields = field.getSubFields();
            FieldValueList recordValues = value.getRecordValue();
            Map<String, Object> map = new LinkedHashMap<>();
            if (subFields != null) {
                for (int i = 0; i < subFields.size(); i++) {
                    Field sub = subFields.get(i);
                    map.put(sub.getName(), toPlainJavaObject(sub, recordValues.get(i)));
                }
            }
            return map;
        }
        StandardSQLTypeName type = resolveStandardType(field);
        return switch (type) {
            case BOOL -> value.getBooleanValue();
            case INT64 -> value.getLongValue();
            case FLOAT64 -> value.getDoubleValue();
            case NUMERIC, BIGNUMERIC -> value.getNumericValue();
            case TIMESTAMP -> value.getTimestampInstant().toString();
            default -> value.getStringValue();
        };
    }
}
