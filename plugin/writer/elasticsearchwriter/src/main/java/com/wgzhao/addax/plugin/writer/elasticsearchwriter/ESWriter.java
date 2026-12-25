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

package com.wgzhao.addax.plugin.writer.elasticsearchwriter;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.alibaba.fastjson2.TypeReference;
import com.wgzhao.addax.core.element.Column;
import com.wgzhao.addax.core.element.DateColumn;
import com.wgzhao.addax.core.element.Record;
import com.wgzhao.addax.core.element.StringColumn;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.plugin.RecordReceiver;
import com.wgzhao.addax.core.spi.Writer;
import com.wgzhao.addax.core.util.Configuration;
import com.wgzhao.addax.core.util.RetryUtil;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoField;
import java.time.temporal.TemporalAccessor;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static com.wgzhao.addax.core.spi.ErrorCode.CONFIG_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.EXECUTE_FAIL;
import static com.wgzhao.addax.core.spi.ErrorCode.NOT_SUPPORT_TYPE;
import static com.wgzhao.addax.core.spi.ErrorCode.OVER_LIMIT_ERROR;

/** ESWriter. */
public class ESWriter
        extends Writer
{
    private static final String WRITE_COLUMNS = "write_columns";

    /** The shape joda-time used to render, and the one elasticsearch's default parser reads. */
    private static final DateTimeFormatter ISO_DATE_TIME = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSXXX");

    /** Marker exception for transient bulk failures (429/5xx) that should trigger RetryUtil backoff. */
    private static final class RetryableBulkException
            extends RuntimeException
    {
        RetryableBulkException(String message)
        {
            super(message);
        }
    }

    private record BulkEntry(Record record, String actionLine, String sourceLine)
    {
    }

    /** Job. */
    public static class Job
            extends Writer.Job
    {
        private static final Logger log = LoggerFactory.getLogger(Job.class);

        private Configuration conf = null;

        @Override
        public void init()
        {
            this.conf = super.getPluginJobConf();
        }

        @Override
        public void prepare()
        {
            if (StringUtils.isNotBlank(ESKey.getType(conf))) {
                log.warn("parameter [type] is ignored because mapping types were removed in Elasticsearch 7+/OpenSearch");
            }

            String indexName = ESKey.getIndexName(conf);
            boolean dynamic = ESKey.getDynamic(conf);
            String mappings = genMappings();
            String settings = JSON.toJSONString(ESKey.getSettings(conf));
            log.info("index:[{}], mappings:[{}]", indexName, mappings);

            try (ESClient esClient = ESClient.fromConfig(conf, false)) {
                boolean isIndicesExists = esClient.indicesExists(indexName);
                if (ESKey.isCleanup(this.conf) && isIndicesExists) {
                    esClient.deleteIndex(indexName);
                }
                if (!esClient.createIndex(indexName, mappings, settings, dynamic)) {
                    throw new IOException("create index or mapping failed");
                }
            }
            catch (AddaxException ex) {
                throw ex;
            }
            catch (Exception ex) {
                throw AddaxException.asAddaxException(EXECUTE_FAIL, ex.toString(), ex);
            }
        }

        /**
         * Builds the mappings of the index from the column configuration.
         *
         * <p>Elasticsearch 7.0+ and OpenSearch use typeless mappings, so this is a plain
         * {@code {"properties": {...}}} body for both index creation and {@code /_mapping} updates.
         */
        private String genMappings()
        {
            Map<String, Object> propMap = new HashMap<>();
            List<ESColumn> columnList = new ArrayList<>();

            List<?> column = conf.getList("column");
            if (column != null) {
                for (Object col : column) {
                    JSONObject jo = col instanceof JSONObject jsonObj
                            ? jsonObj
                            : (col instanceof Map<?, ?>
                                    ? JSON.parseObject(JSON.toJSONString(col))
                                    : JSON.parseObject(col.toString()));
                    String colName = jo.getString("name");
                    String colTypeStr = jo.getString("type");
                    if (colTypeStr == null) {
                        throw AddaxException.asAddaxException(CONFIG_ERROR, col + " column must have type");
                    }
                    ESFieldType colType = ESFieldType.getESFieldType(colTypeStr);
                    if (colType == null) {
                        throw AddaxException.asAddaxException(NOT_SUPPORT_TYPE, col + " unsupported type");
                    }

                    ESColumn columnItem = new ESColumn();

                    if (ESKey.PRIMARY_KEY_COLUMN_NAME.equals(colName)) {
                        // compatible with old addax version
                        colType = ESFieldType.ID;
                        colTypeStr = "id";
                    }

                    columnItem.setName(colName);
                    columnItem.setType(colTypeStr);

                    if (colType == ESFieldType.ID) {
                        columnList.add(columnItem);
                        continue;
                    }

                    Boolean array = jo.getBoolean("array");
                    if (array != null) {
                        columnItem.setArray(array);
                    }
                    Map<String, Object> field = new HashMap<>();
                    field.put("type", colTypeStr);
                    field.put("doc_values", jo.getBoolean("doc_values"));
                    field.put("ignore_above", jo.getInteger("ignore_above"));
                    field.put("index", jo.getBoolean("index"));

                    switch (colType) {
                        case STRING:
                            // compatible with es version 5 or before
                            break;
                        case KEYWORD:
                            field.put("eager_global_ordinals", jo.getBoolean("eager_global_ordinals"));
                            break;
                        case TEXT:
                            field.put("analyzer", jo.getString("analyzer"));
                            field.put("norms", jo.getBoolean("norms"));
                            field.put("index_options", jo.getString("index_options"));
                            break;
                        case DATE:
                            columnItem.setTimezone(jo.getString("timezone"));
                            columnItem.setFormat(jo.getString("format"));
                            break;
                        case GEO_SHAPE:
                            if (jo.containsKey("tree") || jo.containsKey("precision")) {
                                // both were part of the quadtree implementation that
                                // elasticsearch 6 replaced with a BKD tree, and the mapping is
                                // rejected when they are still configured
                                log.warn("column[{}]: tree and precision are not supported by elasticsearch 6 and later, ignoring them", colName);
                            }
                            break;
                        default:
                            break;
                    }
                    propMap.put(colName, field);
                    columnList.add(columnItem);
                }
            }

            conf.set(WRITE_COLUMNS, JSON.toJSONString(columnList));

            log.info(JSON.toJSONString(columnList));

            Map<String, Object> mappings = new HashMap<>();
            mappings.put("properties", propMap);

            return JSON.toJSONString(mappings);
        }

        @Override
        public List<Configuration> split(int mandatoryNumber)
        {
            List<Configuration> configurations = new ArrayList<>(mandatoryNumber);
            for (int i = 0; i < mandatoryNumber; i++) {
                configurations.add(conf);
            }
            return configurations;
        }

        @Override
        public void post()
        {
            String alias = ESKey.getAlias(conf);
            if (StringUtils.isEmpty(alias)) {
                return;
            }
            String indexName = ESKey.getIndexName(conf);
            log.info("alias [{}] to [{}]", alias, indexName);
            try (ESClient esClient = ESClient.fromConfig(conf, false)) {
                esClient.alias(indexName, alias, ESKey.isNeedCleanAlias(conf));
            }
            catch (IOException e) {
                throw AddaxException.asAddaxException(EXECUTE_FAIL, e);
            }
        }

        @Override
        public void destroy()
        {
            //
        }
    }

    /** Task. */
    public static class Task
            extends Writer.Task
    {
        private static final Logger log = LoggerFactory.getLogger(Task.class);
        ESClient esClient = null;
        private Configuration conf;
        private List<ESFieldType> typeList;
        private List<ESColumn> columnList;

        private int trySize;
        private long retryIntervalMs;
        private int batchSize;
        private int parallelBulk;
        private String index;
        private String splitter;
        private boolean recordShapeChecked;
        private boolean missingIdLogged;

        @Override
        public void init()
        {
            this.conf = super.getPluginJobConf();
            index = ESKey.getIndexName(conf);

            trySize = ESKey.getTrySize(conf);
            retryIntervalMs = ESKey.getRetryIntervalMs(conf);
            batchSize = ESKey.getBatchSize(conf);
            parallelBulk = ESKey.getParallelBulk(conf);
            if (parallelBulk < 1) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        String.format("parallelBulk must be at least 1, but is %d", parallelBulk));
            }
            if (parallelBulk > 1 && !ESKey.isMultiThread(conf)) {
                log.warn("the client is configured single threaded (multiThread=false), the bulk requests of "
                        + "parallelBulk={} are sent one after the other", parallelBulk);
            }
            if (parallelBulk > 32) {
                log.warn("parallelBulk={} keeps up to {} batches of {} records in memory",
                        parallelBulk, parallelBulk, batchSize);
            }
            splitter = ESKey.getSplitter(conf);
            columnList = JSON.parseObject(this.conf.getString(WRITE_COLUMNS), new TypeReference<List<ESColumn>>()
            {
            });

            typeList = new ArrayList<>();
            for (ESColumn col : columnList) {
                typeList.add(ESFieldType.getESFieldType(col.getType()));
            }
        }

        @Override
        public void prepare()
        {
            this.esClient = ESClient.fromConfig(conf);
        }

        @Override
        public void startWrite(RecordReceiver recordReceiver)
        {
            // A full batch is handed to a worker and its result is collected once parallelBulk
            // batches are in flight: the round trip of one bulk then overlaps with the records
            // of the next. With parallelBulk=1 this writes one batch and waits for it.
            //
            // The batches are applied in the order they are sent only while parallelBulk is 1:
            // two records carrying the same primary key in different batches may reach the
            // index in either order.
            int effectiveWorkers = ESKey.isMultiThread(conf) ? parallelBulk : 1;
            ExecutorService workers = Executors.newFixedThreadPool(effectiveWorkers, runnable -> {
                Thread thread = new Thread(runnable, "es-bulk-" + index);
                thread.setDaemon(true);
                return thread;
            });
            Deque<Future<Long>> inFlight = new ArrayDeque<>();
            List<Record> writerBuffer = new ArrayList<>(this.batchSize);
            long total = 0;
            try {
                Record record;
                while ((record = recordReceiver.getFromReader()) != null) {
                    checkRecordShape(record);
                    writerBuffer.add(record);
                    if (writerBuffer.size() >= this.batchSize) {
                        inFlight.add(submit(workers, writerBuffer));
                        writerBuffer = new ArrayList<>(this.batchSize);
                        if (inFlight.size() >= parallelBulk) {
                            total += await(inFlight.poll());
                        }
                    }
                }

                if (!writerBuffer.isEmpty()) {
                    inFlight.add(submit(workers, writerBuffer));
                }
                while (!inFlight.isEmpty()) {
                    total += await(inFlight.poll());
                }
            }
            finally {
                workers.shutdownNow();
            }

            String msg = String.format("task end, write size :%d", total);
            getTaskPluginCollector().collectMessage("writeSize", String.valueOf(total));
            log.info(msg);
            if (esClient != null) {
                esClient.close();
            }
        }

        /**
         * Hands one batch to a worker. The batch belongs to the worker from here on: the
         * caller starts a new list rather than clearing this one.
         */
        private Future<Long> submit(ExecutorService workers, List<Record> batch)
        {
            final List<Record> toWrite = batch;
            return workers.submit(() -> doBatchInsert(toWrite));
        }

        private static long await(Future<Long> pending)
        {
            try {
                return pending.get();
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw AddaxException.asAddaxException(EXECUTE_FAIL, "interrupted while writing a batch", e);
            }
            catch (ExecutionException e) {
                Throwable cause = e.getCause() == null ? e : e.getCause();
                if (cause instanceof AddaxException addaxException) {
                    throw addaxException;
                }
                throw AddaxException.asAddaxException(EXECUTE_FAIL, cause);
            }
        }

        /**
         * The columns of the writer are matched to the record by position, so a record of a
         * different width is a mistake in the job rather than something to write.
         */
        private void checkRecordShape(Record record)
        {
            if (recordShapeChecked) {
                return;
            }
            recordShapeChecked = true;
            if (record.getColumnNumber() != columnList.size()) {
                throw AddaxException.asAddaxException(CONFIG_ERROR, String.format(
                        "the writer is configured with %d columns but the record has %d: the column list of the writer must match the columns of the reader",
                        columnList.size(), record.getColumnNumber()));
            }
        }

        /**
         * Renders a date column as the ISO-8601 text elasticsearch/opensearch parses without
         * a format in the mapping (default is date_optional_time).
         */
        private String getDateStr(ESColumn esColumn, Column column)
        {
            ZoneId zone = esColumn.getTimezone() != null
                    ? ZoneId.of(esColumn.getTimezone())
                    : ZoneId.systemDefault();
            if (column.getType() != Column.Type.DATE && esColumn.getFormat() != null) {
                String raw = column.asString();
                if (raw == null) {
                    return null;
                }
                TemporalAccessor parsed = DateTimeFormatter.ofPattern(esColumn.getFormat()).parse(raw);
                ZonedDateTime date;
                if (parsed.isSupported(ChronoField.INSTANT_SECONDS)) {
                    // the format carried an offset or a zone of its own
                    date = ZonedDateTime.from(parsed);
                }
                else {
                    LocalDate day = parsed.isSupported(ChronoField.EPOCH_DAY)
                            ? LocalDate.from(parsed)
                            : LocalDate.ofEpochDay(0);
                    LocalTime time = parsed.isSupported(ChronoField.NANO_OF_DAY)
                            ? LocalTime.from(parsed)
                            : LocalTime.MIDNIGHT;
                    date = LocalDateTime.of(day, time).atZone(zone);
                }
                return date.format(ISO_DATE_TIME);
            }
            else if (column instanceof DateColumn dateCol) {
                Object raw = dateCol.getRawData();
                if (raw == null) {
                    return null;
                }
                if (raw instanceof LocalDate ld) {
                    return ld.atStartOfDay(zone).format(ISO_DATE_TIME);
                }
                if (raw instanceof LocalTime lt) {
                    return LocalDate.ofEpochDay(0).atTime(lt).atZone(zone).format(ISO_DATE_TIME);
                }
                if (raw instanceof LocalDateTime ldt) {
                    return ldt.atZone(zone).format(ISO_DATE_TIME);
                }
                Long epochMillis = dateCol.asLong();
                return epochMillis == null ? null : Instant.ofEpochMilli(epochMillis).atZone(zone).format(ISO_DATE_TIME);
            }
            else if (column.getType() == Column.Type.DATE) {
                Long epochMillis = column.asLong();
                return epochMillis == null ? null : Instant.ofEpochMilli(epochMillis).atZone(zone).format(ISO_DATE_TIME);
            }
            else {
                return column.asString();
            }
        }

        private long doBatchInsert(final List<Record> writerBuffer)
        {
            List<BulkEntry> entries = buildBulkEntries(writerBuffer);
            if (entries.isEmpty()) {
                return 0;
            }

            final boolean ignoreParseError = ESKey.isIgnoreParseError(conf);
            final AtomicReference<List<BulkEntry>> pendingRef = new AtomicReference<>(entries);
            final AtomicLong succeededCount = new AtomicLong(0L);

            try {
                return RetryUtil.executeWithRetry(() -> {
                    List<BulkEntry> pending = pendingRef.get();
                    String ndjson = buildNdjsonPayload(pending);
                    EsResponse resp = esClient.bulkInsert(this.index, ndjson);
                    if (resp.isBulkSucceeded()) {
                        return succeededCount.addAndGet(pending.size());
                    }

                    log.warn("response code: [{}] error :[{}]", resp.getStatusCode(), resp.getErrorMessage());
                    if (resp.isSucceeded() && resp.isBulkResult()) {
                        List<EsResponse.BulkItem> items = resp.getBulkItems();
                        if (items.size() != pending.size()) {
                            throw new RetryableBulkException(String.format(
                                    "bulk response items count [%d] does not match request batch size [%d]",
                                    items.size(), pending.size()));
                        }

                        List<BulkEntry> retryEntries = new ArrayList<>();
                        String firstRetryableError = null;
                        for (int idx = 0; idx < items.size(); idx++) {
                            EsResponse.BulkItem item = items.get(idx);
                            if (!item.isFailed()) {
                                succeededCount.incrementAndGet();
                                continue;
                            }
                            if (item.status() == 400) {
                                if (!ignoreParseError) {
                                    throw AddaxException.asAddaxException(EXECUTE_FAIL,
                                            String.format("status:[%d], error: %s, config not ignoreParseError so throw this error",
                                                    item.status(), item.error()));
                                }
                                getTaskPluginCollector().collectDirtyRecord(
                                        pending.get(idx).record(),
                                        String.format("status:[%d], error: %s", item.status(), item.error()));
                            }
                            else if (isRetryableStatus(item.status())) {
                                retryEntries.add(pending.get(idx));
                                if (firstRetryableError == null) {
                                    firstRetryableError = String.format("status:[%d], error: %s", item.status(), item.error());
                                }
                            }
                            else {
                                throw AddaxException.asAddaxException(EXECUTE_FAIL,
                                        String.format("status:[%d], error: %s", item.status(), item.error()));
                            }
                        }

                        if (retryEntries.isEmpty()) {
                            return succeededCount.get();
                        }
                        // Narrow the next retry to only the failed items to avoid re-indexing
                        // already-accepted documents (especially when IDs are auto-generated).
                        pendingRef.set(retryEntries);
                        throw new RetryableBulkException(firstRetryableError);
                    }

                    if (resp.isSucceeded()) {
                        // A 2xx response without a valid bulk JSON body (e.g. proxy HTML login or
                        // maintenance page) indicates misrouting/interception rather than a transient
                        // cluster overload, so fail fast instead of backing off across trySize retries.
                        throw AddaxException.asAddaxException(EXECUTE_FAIL,
                                String.format("status:[%d], error: %s", resp.getStatusCode(), resp.getErrorMessage()));
                    }

                    int status = resp.getStatus();
                    if (status == 429) {
                        log.warn("elasticsearch/opensearch is overloaded ({}), the batch is sent again", status);
                    }
                    if (isRetryableStatus(status)) {
                        throw new RetryableBulkException(String.format("status:[%d], error: %s", status, resp.getErrorMessage()));
                    }
                    throw AddaxException.asAddaxException(EXECUTE_FAIL,
                            String.format("status:[%d], error: %s", status, resp.getErrorMessage()));
                }, trySize, retryIntervalMs, true, List.of(RetryableBulkException.class, IOException.class));
            }
            catch (Exception e) {
                if (e instanceof AddaxException addaxException
                        && addaxException.getErrorCode() == OVER_LIMIT_ERROR) {
                    // dirty-record limit breaches are fatal even when batch write errors are ignored
                    throw addaxException;
                }
                if (ESKey.isIgnoreWriteError(this.conf)) {
                    log.warn("failed to write after {} attempts, ignoring batch error: {}", trySize, e.getMessage());
                    return succeededCount.get();
                }
                if (e instanceof AddaxException addaxException) {
                    throw addaxException;
                }
                throw AddaxException.asAddaxException(EXECUTE_FAIL, e);
            }
        }

        private List<BulkEntry> buildBulkEntries(List<Record> writerBuffer)
        {
            List<BulkEntry> entries = new ArrayList<>(writerBuffer.size());
            for (Record record : writerBuffer) {
                Map<String, Object> data = new HashMap<>();
                StringBuilder id = new StringBuilder();
                for (int i = 0; i < record.getColumnNumber(); i++) {
                    Column column = record.getColumn(i);
                    ESColumn esColumn = columnList.get(i);
                    String columnName = esColumn.getName();
                    ESFieldType columnType = typeList.get(i);
                    // for array type, it must be string type
                    if (Boolean.TRUE.equals(esColumn.isArray())) {
                        if (column.asString() == null) {
                            data.put(columnName, null);
                        }
                        else {
                            String[] dataList = column.asString().split(splitter);
                            if (!columnType.equals(ESFieldType.DATE)) {
                                data.put(columnName, dataList);
                            }
                            else {
                                for (int pos = 0; pos < dataList.length; pos++) {
                                    dataList[pos] = getDateStr(esColumn, new StringColumn(dataList[pos]));
                                }
                                data.put(columnName, dataList);
                            }
                        }
                    }
                    else {
                        switch (columnType) {
                            case ID:
                                String idValue = column.asString();
                                if (idValue == null) {
                                    if (!missingIdLogged) {
                                        missingIdLogged = true;
                                        log.warn("column[{}] is empty for a record, elasticsearch generates the id for it", columnName);
                                    }
                                }
                                else {
                                    id.append(idValue);
                                }
                                break;
                            case DATE:
                                try {
                                    String dateStr = getDateStr(esColumn, column);
                                    data.put(columnName, dateStr);
                                }
                                catch (Exception e) {
                                    getTaskPluginCollector().collectDirtyRecord(record, "failed to parse " + columnName + " : " + e);
                                }
                                break;
                            case KEYWORD:
                            case STRING:
                            case TEXT:
                            case IP:
                            case GEO_POINT:
                                data.put(columnName, column.asString());
                                break;
                            case BOOLEAN:
                                data.put(columnName, column.asBoolean());
                                break;
                            case BYTE:
                                // byte in ES/OpenSearch is an 8-bit signed integer; raw byte[] would be base64
                                data.put(columnName, column.asLong());
                                break;
                            case BINARY:
                                byte[] bytes = column.asBytes();
                                data.put(columnName, bytes == null ? null : Base64.getEncoder().encodeToString(bytes));
                                break;
                            case LONG:
                                data.put(columnName, column.asLong());
                                break;
                            case INTEGER:
                            case SHORT:
                                data.put(columnName, column.asBigInteger());
                                break;
                            case FLOAT:
                            case DOUBLE:
                                data.put(columnName, column.asDouble());
                                break;
                            case NESTED:
                            case OBJECT:
                            case FLATTENED:
                            case GEO_SHAPE:
                                data.put(columnName, JSON.parse(column.asString()));
                                break;
                            default:
                                getTaskPluginCollector().collectDirtyRecord(record, "The column type " + columnType + " is not supported ");
                        }
                    }
                }

                // Typeless bulk action header compatible with ES 7/8/9 and OpenSearch 1/2/3.
                String actionLine = id.isEmpty()
                        ? "{\"index\":{}}"
                        : "{\"index\":{\"_id\":" + JSON.toJSONString(id.toString()) + "}}";
                String sourceLine = JSON.toJSONString(data);
                entries.add(new BulkEntry(record, actionLine, sourceLine));
            }
            return entries;
        }

        private static String buildNdjsonPayload(List<BulkEntry> entries)
        {
            StringBuilder sb = new StringBuilder(entries.size() * 128);
            for (BulkEntry entry : entries) {
                sb.append(entry.actionLine()).append('\n');
                sb.append(entry.sourceLine()).append('\n');
            }
            return sb.toString();
        }

        private static boolean isRetryableStatus(int status)
        {
            return status == 429 || status == 500 || status == 502 || status == 503 || status == 504;
        }

        @Override
        public void post()
        {
            //
        }

        @Override
        public void destroy()
        {
            if (esClient != null) {
                esClient.close();
            }
        }
    }
}
