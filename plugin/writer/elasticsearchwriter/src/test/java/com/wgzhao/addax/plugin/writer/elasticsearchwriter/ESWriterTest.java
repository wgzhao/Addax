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
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.wgzhao.addax.core.element.BoolColumn;
import com.wgzhao.addax.core.element.BytesColumn;
import com.wgzhao.addax.core.element.DateColumn;
import com.wgzhao.addax.core.element.DoubleColumn;
import com.wgzhao.addax.core.element.LongColumn;
import com.wgzhao.addax.core.element.Record;
import com.wgzhao.addax.core.element.StringColumn;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.plugin.RecordReceiver;
import com.wgzhao.addax.core.plugin.TaskPluginCollector;
import com.wgzhao.addax.core.transport.record.DefaultRecord;
import com.wgzhao.addax.core.util.Configuration;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Date;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ESWriterTest
{
    @Test
    void testJobPrepareMappingsCleanupAndBulkWriteAllTypes()
            throws Exception
    {
        AtomicBoolean indexExists = new AtomicBoolean(true);
        AtomicInteger deleteCount = new AtomicInteger();
        AtomicReference<String> createPayload = new AtomicReference<>();
        List<String> bulkBodies = new CopyOnWriteArrayList<>();
        AtomicInteger aliasCalls = new AtomicInteger();

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/items", ex -> {
            String method = ex.getRequestMethod();
            String path = ex.getRequestURI().getRawPath();
            if ("HEAD".equals(method) && "/items".equals(path)) {
                ex.sendResponseHeaders(indexExists.get() ? 200 : 404, -1);
            }
            else if ("DELETE".equals(method) && "/items".equals(path)) {
                deleteCount.incrementAndGet();
                indexExists.set(false);
                sendJson(ex, 200, "{\"acknowledged\":true}");
            }
            else if ("PUT".equals(method) && "/items".equals(path)) {
                createPayload.set(readBody(ex));
                indexExists.set(true);
                sendJson(ex, 200, "{\"acknowledged\":true}");
            }
            else if ("POST".equals(method) && "/items/_bulk".equals(path)) {
                String body = readBody(ex);
                bulkBodies.add(body);
                int docCount = body.split("\n").length / 2;
                sendJson(ex, 200, successBulkResponse(docCount));
            }
            ex.close();
        });
        server.createContext("/_alias/items_live", ex -> {
            sendJson(ex, 404, "{}");
            ex.close();
        });
        server.createContext("/_aliases", ex -> {
            aliasCalls.incrementAndGet();
            sendJson(ex, 200, "{\"acknowledged\":true}");
            ex.close();
        });
        server.start();

        try {
            Map<String, Object> params = new HashMap<>();
            params.put("endpoint", "http://127.0.0.1:" + server.getAddress().getPort());
            params.put("index", "items");
            params.put("type", "legacy_type_ignored");
            params.put("cleanup", true);
            params.put("compression", false);
            params.put("batchSize", 10);
            params.put("splitter", ";");
            params.put("alias", "items_live");
            params.put("aliasMode", "exclusive");
            params.put("settings", Map.of("index", Map.of("number_of_shards", 1, "number_of_replicas", 0)));
            params.put("column", List.of(
                    Map.of("name", "pk", "type", "id"),
                    Map.of("name", "title", "type", "text", "analyzer", "standard"),
                    Map.of("name", "qty", "type", "integer"),
                    Map.of("name", "price", "type", "double"),
                    Map.of("name", "active", "type", "boolean"),
                    Map.of("name", "raw_bin", "type", "binary"),
                    Map.of("name", "tags", "type", "keyword", "array", true),
                    Map.of("name", "created_at", "type", "date", "format", "yyyy-MM-dd HH:mm:ss", "timezone", "UTC"),
                    Map.of("name", "dates", "type", "date", "array", true, "format", "yyyy-MM-dd", "timezone", "UTC"),
                    Map.of("name", "meta", "type", "object"),
                    Map.of("name", "shape", "type", "geo_shape", "tree", "quadtree", "precision", "10m")
            ));

            Configuration jobConf = Configuration.from(params);
            ESWriter.Job job = new ESWriter.Job();
            job.setPluginJobConf(jobConf);
            job.init();
            job.prepare();

            assertEquals(1, deleteCount.get());
            JSONObject created = JSON.parseObject(createPayload.get());
            JSONObject props = created.getJSONObject("mappings").getJSONObject("properties");
            // pk is doc id, not a mapping property; tree/precision ignored for geo_shape
            assertFalse(props.containsKey("pk"));
            assertEquals("standard", props.getJSONObject("title").getString("analyzer"));
            assertFalse(props.getJSONObject("shape").containsKey("tree"));

            List<Configuration> taskConfs = job.split(1);
            ESWriter.Task task = new ESWriter.Task();
            task.setPluginJobConf(taskConfs.get(0));
            RecordingCollector collector = new RecordingCollector();
            task.setTaskPluginCollector(collector);
            task.init();
            task.prepare();

            Record r1 = new DefaultRecord();
            r1.addColumn(new StringColumn("doc-1"));
            r1.addColumn(new StringColumn("hello \"world\"\n中文"));
            r1.addColumn(new LongColumn(42));
            r1.addColumn(new DoubleColumn(19.99));
            r1.addColumn(new BoolColumn(true));
            r1.addColumn(new BytesColumn("abc".getBytes(StandardCharsets.UTF_8)));
            r1.addColumn(new StringColumn("a;b"));
            r1.addColumn(new StringColumn("2026-01-02 03:04:05"));
            r1.addColumn(new StringColumn("2026-01-01;2026-01-02"));
            r1.addColumn(new StringColumn("{\"origin\":\"beijing\"}"));
            r1.addColumn(new StringColumn("{\"type\":\"point\",\"coordinates\":[1.0,2.0]}"));

            // Second record has null pk -> auto-generated id, and DateColumn
            Record r2 = new DefaultRecord();
            r2.addColumn(new StringColumn());
            r2.addColumn(new StringColumn("second"));
            r2.addColumn(new LongColumn(1));
            r2.addColumn(new DoubleColumn(0.5));
            r2.addColumn(new BoolColumn(false));
            r2.addColumn(new BytesColumn());
            r2.addColumn(new StringColumn());
            r2.addColumn(new DateColumn(new Date(0L)));
            r2.addColumn(new StringColumn());
            r2.addColumn(new StringColumn());
            r2.addColumn(new StringColumn());

            task.startWrite(new ListRecordReceiver(List.of(r1, r2)));
            task.destroy();
            job.post();

            assertEquals(1, aliasCalls.get());
            assertEquals("2", collector.messages.get("writeSize"));
            assertEquals(1, bulkBodies.size());

            String ndjson = bulkBodies.get(0);
            assertTrue(ndjson.endsWith("\n"));
            assertFalse(ndjson.contains("\"_type\""));
            String[] lines = ndjson.split("\n");
            assertEquals(4, lines.length);

            // Doc 1 action + body
            JSONObject act1 = JSON.parseObject(lines[0]).getJSONObject("index");
            assertEquals("doc-1", act1.getString("_id"));
            JSONObject doc1 = JSON.parseObject(lines[1]);
            assertEquals("hello \"world\"\n中文", doc1.getString("title"));
            assertEquals(42, doc1.getIntValue("qty"));
            assertEquals(Base64.getEncoder().encodeToString("abc".getBytes(StandardCharsets.UTF_8)), doc1.getString("raw_bin"));
            assertEquals(List.of("a", "b"), doc1.getJSONArray("tags").toJavaList(String.class));
            assertEquals("2026-01-02T03:04:05.000Z", doc1.getString("created_at"));
            assertEquals(List.of("2026-01-01T00:00:00.000Z", "2026-01-02T00:00:00.000Z"),
                    doc1.getJSONArray("dates").toJavaList(String.class));
            assertEquals("beijing", doc1.getJSONObject("meta").getString("origin"));

            // Doc 2 has no _id (auto-generated) and epoch DateColumn rendered in ISO-8601
            JSONObject act2 = JSON.parseObject(lines[2]).getJSONObject("index");
            assertNull(act2.getString("_id"));
            JSONObject doc2 = JSON.parseObject(lines[3]);
            assertEquals("1970-01-01T00:00:00.000Z", doc2.getString("created_at"));
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testPartialBulkFailureSmartRetryAndDirtyCollection()
            throws Exception
    {
        AtomicInteger bulkAttempts = new AtomicInteger();
        List<Integer> batchSizesPerAttempt = new CopyOnWriteArrayList<>();

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/logs", ex -> {
            String method = ex.getRequestMethod();
            String path = ex.getRequestURI().getRawPath();
            if ("HEAD".equals(method)) {
                ex.sendResponseHeaders(200, -1);
            }
            else if ("PUT".equals(method)) {
                sendJson(ex, 200, "{\"acknowledged\":true}");
            }
            else if ("POST".equals(method) && "/logs/_bulk".equals(path)) {
                String body = readBody(ex);
                int count = body.split("\n").length / 2;
                batchSizesPerAttempt.add(count);
                int attempt = bulkAttempts.incrementAndGet();
                if (attempt == 1) {
                    // Doc 0 succeeded (201), doc 1 failed parse (400), doc 2 rejected (429)
                    sendJson(ex, 200, "{"
                            + "\"errors\":true,"
                            + "\"items\":["
                            + "{\"index\":{\"_id\":\"1\",\"status\":201}},"
                            + "{\"index\":{\"_id\":\"2\",\"status\":400,\"error\":{\"type\":\"mapper_parsing_exception\",\"reason\":\"bad int\"}}},"
                            + "{\"index\":{\"_id\":\"3\",\"status\":429,\"error\":{\"type\":\"es_rejected_execution_exception\",\"reason\":\"queue full\"}}}"
                            + "]}");
                }
                else {
                    // Retry must receive ONLY the single failed 429 doc!
                    assertEquals(1, count);
                    assertTrue(body.contains("\"_id\":\"3\""));
                    sendJson(ex, 200, successBulkResponse(1));
                }
            }
            ex.close();
        });
        server.start();

        try {
            Configuration conf = buildSimpleWriterConf(server.getAddress().getPort(), "logs", Map.of(
                    "ignoreParseError", true,
                    "trySize", 3,
                    "retryIntervalMs", 10L
            ));
            RecordingCollector collector = new RecordingCollector();
            ESWriter.Task task = prepareWriterTask(conf, collector);

            task.startWrite(new ListRecordReceiver(List.of(
                    simpleRecord("1", "ok"),
                    simpleRecord("2", "bad"),
                    simpleRecord("3", "throttled")
            )));
            task.destroy();

            assertEquals(List.of(3, 1), batchSizesPerAttempt);
            // Doc 1 + Doc 3 succeeded = 2; Doc 2 collected as dirty exactly once
            assertEquals("2", collector.messages.get("writeSize"));
            assertEquals(1, collector.dirtyRecords.size());
            assertEquals("2", collector.dirtyRecords.get(0).getColumn(0).asString());
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testNonRetryableErrorsFailFastWithoutRetrying()
            throws Exception
    {
        AtomicInteger parse400Calls = new AtomicInteger();
        AtomicInteger auth401Calls = new AtomicInteger();

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/idx400", ex -> {
            if ("HEAD".equals(ex.getRequestMethod()) || "PUT".equals(ex.getRequestMethod())) {
                sendJson(ex, 200, "{\"acknowledged\":true}");
            }
            else {
                parse400Calls.incrementAndGet();
                sendJson(ex, 200, "{"
                        + "\"errors\":true,"
                        + "\"items\":[{\"index\":{\"_id\":\"1\",\"status\":400,\"error\":{\"type\":\"mapper_parsing_exception\",\"reason\":\"bad\"}}}]}");
            }
            ex.close();
        });
        server.createContext("/idx401", ex -> {
            if ("HEAD".equals(ex.getRequestMethod()) || "PUT".equals(ex.getRequestMethod())) {
                sendJson(ex, 200, "{\"acknowledged\":true}");
            }
            else {
                auth401Calls.incrementAndGet();
                sendJson(ex, 401, "{\"error\":{\"type\":\"security_exception\",\"reason\":\"unauthorized\"},\"status\":401}");
            }
            ex.close();
        });
        server.start();

        try {
            // ignoreParseError=false fails fast on 400 (1 call, NOT 5 retries)
            Configuration conf400 = buildSimpleWriterConf(server.getAddress().getPort(), "idx400", Map.of(
                    "ignoreParseError", false,
                    "trySize", 5,
                    "retryIntervalMs", 10L
            ));
            ESWriter.Task task400 = prepareWriterTask(conf400, new RecordingCollector());
            assertThrows(AddaxException.class, () -> task400.startWrite(new ListRecordReceiver(List.of(simpleRecord("1", "x")))));
            task400.destroy();
            assertEquals(1, parse400Calls.get());

            // HTTP 401 fails fast without retrying
            Configuration conf401 = buildSimpleWriterConf(server.getAddress().getPort(), "idx401", Map.of(
                    "trySize", 5,
                    "retryIntervalMs", 10L
            ));
            ESWriter.Task task401 = prepareWriterTask(conf401, new RecordingCollector());
            assertThrows(AddaxException.class, () -> task401.startWrite(new ListRecordReceiver(List.of(simpleRecord("1", "x")))));
            task401.destroy();
            assertEquals(1, auth401Calls.get());
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testHttp429WholeBatchRetryAndIgnoreWriteError()
            throws Exception
    {
        AtomicInteger attempts = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/busy", ex -> {
            if ("HEAD".equals(ex.getRequestMethod()) || "PUT".equals(ex.getRequestMethod())) {
                sendJson(ex, 200, "{\"acknowledged\":true}");
            }
            else {
                int n = attempts.incrementAndGet();
                if (n <= 2) {
                    sendJson(ex, 429, "{\"error\":{\"type\":\"es_rejected_execution_exception\",\"reason\":\"busy\"},\"status\":429}");
                }
                else {
                    sendJson(ex, 200, successBulkResponse(1));
                }
            }
            ex.close();
        });
        server.createContext("/always503", ex -> {
            if ("HEAD".equals(ex.getRequestMethod()) || "PUT".equals(ex.getRequestMethod())) {
                sendJson(ex, 200, "{\"acknowledged\":true}");
            }
            else {
                sendJson(ex, 503, "{\"error\":\"service unavailable\"}");
            }
            ex.close();
        });
        server.start();

        try {
            // Succeeds on 3rd attempt after two 429s
            Configuration busyConf = buildSimpleWriterConf(server.getAddress().getPort(), "busy", Map.of(
                    "trySize", 4,
                    "retryIntervalMs", 10L
            ));
            RecordingCollector collector = new RecordingCollector();
            ESWriter.Task busyTask = prepareWriterTask(busyConf, collector);
            busyTask.startWrite(new ListRecordReceiver(List.of(simpleRecord("1", "v"))));
            busyTask.destroy();
            assertEquals(3, attempts.get());
            assertEquals("1", collector.messages.get("writeSize"));

            // ignoreWriteError=true swallows exhausted retries
            Configuration ignoreConf = buildSimpleWriterConf(server.getAddress().getPort(), "always503", Map.of(
                    "trySize", 2,
                    "retryIntervalMs", 10L,
                    "ignoreWriteError", true
            ));
            RecordingCollector ignoreCollector = new RecordingCollector();
            ESWriter.Task ignoreTask = prepareWriterTask(ignoreConf, ignoreCollector);
            ignoreTask.startWrite(new ListRecordReceiver(List.of(simpleRecord("1", "v"))));
            ignoreTask.destroy();
            assertEquals("0", ignoreCollector.messages.get("writeSize"));
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testHttp200NonJsonProxyResponseRejectedAndRetried()
            throws Exception
    {
        AtomicInteger bulkAttempts = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/proxy_recover", ex -> {
            if ("HEAD".equals(ex.getRequestMethod()) || "PUT".equals(ex.getRequestMethod())) {
                sendJson(ex, 200, "{\"acknowledged\":true}");
            }
            else {
                int n = bulkAttempts.incrementAndGet();
                if (n == 1) {
                    byte[] html = "<html><body>Proxy Gateway Warmup</body></html>".getBytes(StandardCharsets.UTF_8);
                    ex.getResponseHeaders().set("Content-Type", "text/html");
                    ex.sendResponseHeaders(200, html.length);
                    try (OutputStream os = ex.getResponseBody()) {
                        os.write(html);
                    }
                }
                else {
                    sendJson(ex, 200, successBulkResponse(1));
                }
            }
            ex.close();
        });
        server.createContext("/proxy_always_html", ex -> {
            if ("HEAD".equals(ex.getRequestMethod()) || "PUT".equals(ex.getRequestMethod())) {
                sendJson(ex, 200, "{\"acknowledged\":true}");
            }
            else {
                byte[] html = "<html><body>Login Page</body></html>".getBytes(StandardCharsets.UTF_8);
                ex.getResponseHeaders().set("Content-Type", "text/html");
                ex.sendResponseHeaders(200, html.length);
                try (OutputStream os = ex.getResponseBody()) {
                    os.write(html);
                }
            }
            ex.close();
        });
        server.start();

        try {
            // Transient 200 HTML response must be retried and succeed on valid bulk JSON
            Configuration recoverConf = buildSimpleWriterConf(server.getAddress().getPort(), "proxy_recover", Map.of(
                    "trySize", 3,
                    "retryIntervalMs", 10L
            ));
            RecordingCollector collector = new RecordingCollector();
            ESWriter.Task recoverTask = prepareWriterTask(recoverConf, collector);
            recoverTask.startWrite(new ListRecordReceiver(List.of(simpleRecord("1", "v"))));
            recoverTask.destroy();
            assertEquals(2, bulkAttempts.get());
            assertEquals("1", collector.messages.get("writeSize"));

            // Persistent 200 HTML response must fail the task instead of silently reporting success
            Configuration failConf = buildSimpleWriterConf(server.getAddress().getPort(), "proxy_always_html", Map.of(
                    "trySize", 2,
                    "retryIntervalMs", 10L
            ));
            ESWriter.Task failTask = prepareWriterTask(failConf, new RecordingCollector());
            assertThrows(AddaxException.class,
                    () -> failTask.startWrite(new ListRecordReceiver(List.of(simpleRecord("1", "v")))));
            failTask.destroy();
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testParallelBulkAndRecordShapeMismatch()
            throws Exception
    {
        AtomicInteger totalDocsReceived = new AtomicInteger();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/par", ex -> {
            if ("HEAD".equals(ex.getRequestMethod()) || "PUT".equals(ex.getRequestMethod())) {
                sendJson(ex, 200, "{\"acknowledged\":true}");
            }
            else {
                int count = readBody(ex).split("\n").length / 2;
                totalDocsReceived.addAndGet(count);
                sendJson(ex, 200, successBulkResponse(count));
            }
            ex.close();
        });
        server.start();

        try {
            Configuration conf = buildSimpleWriterConf(server.getAddress().getPort(), "par", Map.of(
                    "batchSize", 2,
                    "parallelBulk", 3
            ));
            RecordingCollector collector = new RecordingCollector();
            ESWriter.Task task = prepareWriterTask(conf, collector);
            List<Record> batch = new ArrayList<>();
            for (int i = 0; i < 7; i++) {
                batch.add(simpleRecord(String.valueOf(i), "val-" + i));
            }
            task.startWrite(new ListRecordReceiver(batch));
            task.destroy();
            assertEquals(7, totalDocsReceived.get());
            assertEquals("7", collector.messages.get("writeSize"));

            // Record width mismatch fails fast with CONFIG_ERROR
            ESWriter.Task mismatchTask = prepareWriterTask(conf, new RecordingCollector());
            Record wrongWidth = new DefaultRecord();
            wrongWidth.addColumn(new StringColumn("only-one-col"));
            assertThrows(AddaxException.class, () -> mismatchTask.startWrite(new ListRecordReceiver(List.of(wrongWidth))));
            mismatchTask.destroy();
        }
        finally {
            server.stop(0);
        }
    }

    private static Configuration buildSimpleWriterConf(int port, String index, Map<String, Object> extra)
    {
        Map<String, Object> map = new HashMap<>();
        map.put("endpoint", "http://127.0.0.1:" + port);
        map.put("index", index);
        map.put("compression", false);
        map.put("batchSize", 10);
        map.put("column", List.of(
                Map.of("name", "pk", "type", "id"),
                Map.of("name", "name", "type", "keyword")
        ));
        map.putAll(extra);
        return Configuration.from(map);
    }

    private static ESWriter.Task prepareWriterTask(Configuration conf, TaskPluginCollector collector)
    {
        ESWriter.Job job = new ESWriter.Job();
        job.setPluginJobConf(conf);
        job.init();
        job.prepare();
        List<Configuration> splits = job.split(1);

        ESWriter.Task task = new ESWriter.Task();
        task.setPluginJobConf(splits.get(0));
        task.setTaskPluginCollector(collector);
        task.init();
        task.prepare();
        return task;
    }

    private static Record simpleRecord(String id, String name)
    {
        Record r = new DefaultRecord();
        r.addColumn(new StringColumn(id));
        r.addColumn(new StringColumn(name));
        return r;
    }

    private static String successBulkResponse(int count)
    {
        StringBuilder sb = new StringBuilder("{\"errors\":false,\"items\":[");
        for (int i = 0; i < count; i++) {
            if (i > 0) {
                sb.append(',');
            }
            sb.append("{\"index\":{\"status\":201}}");
        }
        sb.append("]}");
        return sb.toString();
    }

    private static String readBody(HttpExchange exchange)
            throws IOException
    {
        return new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
    }

    private static void sendJson(HttpExchange exchange, int code, String json)
            throws IOException
    {
        byte[] bytes = json.getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(code, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    private static final class ListRecordReceiver
            implements RecordReceiver
    {
        private final Deque<Record> queue;

        ListRecordReceiver(List<Record> records)
        {
            this.queue = new ArrayDeque<>(records);
        }

        @Override
        public Record getFromReader()
        {
            return queue.poll();
        }

        @Override
        public void shutdown()
        {
        }
    }

    private static final class RecordingCollector
            extends TaskPluginCollector
    {
        final List<Record> dirtyRecords = new CopyOnWriteArrayList<>();
        final Map<String, String> messages = new HashMap<>();

        @Override
        public void collectDirtyRecord(Record dirtyRecord, Throwable t, String errorMessage)
        {
            dirtyRecords.add(dirtyRecord);
        }

        @Override
        public void collectMessage(String key, String value)
        {
            messages.put(key, value);
        }
    }
}
