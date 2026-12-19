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

package com.wgzhao.addax.plugin.reader.elasticsearchreader;

import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.wgzhao.addax.core.element.Record;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.plugin.RecordSender;
import com.wgzhao.addax.core.plugin.TaskPluginCollector;
import com.wgzhao.addax.core.transport.record.DefaultRecord;
import com.wgzhao.addax.core.util.Configuration;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EsReaderTest
{
    @Test
    void testJobSplitAndPrepareValidation()
            throws Exception
    {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/idx_ok", ex -> {
            ex.sendResponseHeaders(200, -1);
            ex.close();
        });
        server.start();

        try {
            String baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();

            EsReader.Job job = new EsReader.Job();
            job.setPluginJobConf(Configuration.from(Map.of(
                    "endpoint", baseUrl,
                    "index", "idx_ok",
                    "type", "legacy_ignored",
                    "search", List.of(
                            Map.of("query", Map.of("match_all", Map.of())),
                            Map.of("query", Map.of("term", Map.of("active", true)))
                    ),
                    "column", List.of("id")
            )));
            job.init();
            job.prepare();
            List<Configuration> splits = job.split(4);
            assertEquals(2, splits.size());

            // Missing search
            EsReader.Job missingSearch = new EsReader.Job();
            missingSearch.setPluginJobConf(Configuration.from(Map.of("endpoint", baseUrl, "index", "idx_ok")));
            missingSearch.init();
            assertThrows(AddaxException.class, () -> missingSearch.split(1));

            // Non-list search
            EsReader.Job objectSearch = new EsReader.Job();
            objectSearch.setPluginJobConf(Configuration.from(Map.of(
                    "endpoint", baseUrl, "index", "idx_ok", "search", Map.of("query", Map.of()))));
            objectSearch.init();
            assertThrows(AddaxException.class, () -> objectSearch.split(1));

            // Empty search list
            EsReader.Job emptySearch = new EsReader.Job();
            emptySearch.setPluginJobConf(Configuration.from(Map.of(
                    "endpoint", baseUrl, "index", "idx_ok", "search", List.of())));
            emptySearch.init();
            assertThrows(AddaxException.class, () -> emptySearch.split(1));
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testScrollPaginationPrefetchAndClearScroll()
            throws Exception
    {
        AtomicReference<String> initialSearchBody = new AtomicReference<>();
        List<String> scrollIdsSent = new CopyOnWriteArrayList<>();
        List<String> clearedScrollIds = new CopyOnWriteArrayList<>();

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/test_idx/_search", ex -> {
            initialSearchBody.set(readBody(ex));
            sendJson(ex, 200, "{"
                    + "\"_scroll_id\":\"scroll-1\","
                    + "\"hits\":{\"hits\":["
                    + "{\"_source\":{\"id\":1,\"name\":\"a\",\"price\":1.5,\"active\":true,\"meta\":{\"k\":\"v\",\"n\":null}}},"
                    + "{\"_source\":{\"id\":2,\"name\":\"b\",\"price\":2.5,\"active\":false,\"meta\":null}}"
                    + "]}}");
            ex.close();
        });
        server.createContext("/_search/scroll", ex -> {
            String body = readBody(ex);
            JsonObject obj = JsonParser.parseString(body).getAsJsonObject();
            if ("POST".equals(ex.getRequestMethod())) {
                String sid = obj.get("scroll_id").getAsString();
                scrollIdsSent.add(sid);
                if ("scroll-1".equals(sid)) {
                    sendJson(ex, 200, "{"
                            + "\"_scroll_id\":\"scroll-2\","
                            + "\"hits\":{\"hits\":["
                            + "{\"_source\":{\"id\":3,\"name\":null,\"price\":null,\"active\":null,\"meta\":null}},"
                            + "{\"_source\":{\"id\":null,\"name\":null,\"price\":null,\"active\":null,\"meta\":null}}"
                            + "]}}");
                }
                else {
                    sendJson(ex, 200, "{\"_scroll_id\":\"scroll-2\",\"hits\":{\"hits\":[]}}");
                }
            }
            else if ("DELETE".equals(ex.getRequestMethod())) {
                clearedScrollIds.add(obj.getAsJsonArray("scroll_id").get(0).getAsString());
                sendJson(ex, 200, "{\"succeeded\":true}");
            }
            ex.close();
        });
        server.start();

        try {
            for (boolean multiThread : List.of(true, false)) {
                scrollIdsSent.clear();
                clearedScrollIds.clear();

                Configuration conf = Configuration.from(Map.of(
                        "endpoint", "http://127.0.0.1:" + server.getAddress().getPort(),
                        "index", "test_idx",
                        "scroll", "1m",
                        "batchSize", 2,
                        "multiThread", multiThread,
                        "compression", false,
                        "search", Map.of("query", Map.of("match_all", Map.of())),
                        "column", List.of("id", "name", "price", "active", "meta")
                ));

                CollectingRecordSender sender = new CollectingRecordSender();
                EsReader.Task task = createTask(conf);
                task.startRead(sender);
                task.destroy();

                // batchSize=2 was injected into search body
                JsonObject sent = JsonParser.parseString(initialSearchBody.get()).getAsJsonObject();
                assertEquals(2, sent.get("size").getAsInt());

                // 3 non-empty docs (the all-null doc is skipped)
                assertEquals(3, sender.records.size());
                assertEquals(1L, sender.records.get(0).getColumn(0).asLong());
                assertEquals("a", sender.records.get(0).getColumn(1).asString());
                assertEquals(1.5, sender.records.get(0).getColumn(2).asDouble());
                assertEquals(true, sender.records.get(0).getColumn(3).asBoolean());
                // Nested object omits null members
                assertEquals("{\"k\":\"v\"}", sender.records.get(0).getColumn(4).asString());
                assertNull(sender.records.get(2).getColumn(1).asString());

                assertEquals(List.of("scroll-1", "scroll-2"), scrollIdsSent);
                assertEquals(List.of("scroll-2"), clearedScrollIds);
            }
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testPitPaginationOnElasticsearchAndOpenSearch()
            throws Exception
    {
        List<String> capturedBodies = new CopyOnWriteArrayList<>();
        AtomicInteger closePitCalls = new AtomicInteger();

        // Emulate OpenSearch PIT endpoints (405 on /_pit, 200 on /_search/point_in_time)
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/pit_idx/_pit", ex -> {
            sendJson(ex, 405, "{\"error\":\"not supported\"}");
            ex.close();
        });
        server.createContext("/pit_idx/_search/point_in_time", ex -> {
            sendJson(ex, 200, "{\"pit_id\":\"pit-v1\"}");
            ex.close();
        });
        server.createContext("/_search/point_in_time", ex -> {
            if ("DELETE".equals(ex.getRequestMethod())) {
                closePitCalls.incrementAndGet();
                sendJson(ex, 200, "{\"pits\":[{\"successful\":true}]}");
            }
            ex.close();
        });
        server.createContext("/_search", ex -> {
            String body = readBody(ex);
            capturedBodies.add(body);
            JsonObject req = JsonParser.parseString(body).getAsJsonObject();
            if (!req.has("search_after")) {
                sendJson(ex, 200, "{"
                        + "\"pit_id\":\"pit-v2\","
                        + "\"hits\":{\"hits\":["
                        + "{\"_source\":{\"id\":10,\"name\":\"first\"},\"sort\":[0]},"
                        + "{\"_source\":{\"id\":20,\"name\":\"second\"},\"sort\":[1]}"
                        + "]}}");
            }
            else if (req.getAsJsonArray("search_after").get(0).getAsInt() == 1) {
                sendJson(ex, 200, "{"
                        + "\"pit_id\":\"pit-v2\","
                        + "\"hits\":{\"hits\":["
                        + "{\"_source\":{\"id\":30,\"name\":\"third\"},\"sort\":[2]}"
                        + "]}}");
            }
            else {
                sendJson(ex, 200, "{\"pit_id\":\"pit-v2\",\"hits\":{\"hits\":[]}}");
            }
            ex.close();
        });
        server.start();

        try {
            Configuration conf = Configuration.from(Map.of(
                    "endpoint", "http://127.0.0.1:" + server.getAddress().getPort(),
                    "index", "pit_idx",
                    "pit", "1m",
                    "batchSize", 2,
                    "compression", false,
                    "search", Map.of("query", Map.of("match_all", Map.of())),
                    "column", List.of("id", "name")
            ));
            CollectingRecordSender sender = new CollectingRecordSender();
            EsReader.Task task = createTask(conf);
            task.startRead(sender);
            task.destroy();

            assertEquals(3, sender.records.size());
            assertEquals(10L, sender.records.get(0).getColumn(0).asLong());
            assertEquals(20L, sender.records.get(1).getColumn(0).asLong());
            assertEquals(30L, sender.records.get(2).getColumn(0).asLong());
            assertEquals(1, closePitCalls.get());

            // Verify first request had default _shard_doc sort & size=2, second carried updated pit_id & search_after=[1]
            JsonObject firstReq = JsonParser.parseString(capturedBodies.get(0)).getAsJsonObject();
            assertEquals(2, firstReq.get("size").getAsInt());
            assertEquals("pit-v1", firstReq.getAsJsonObject("pit").get("id").getAsString());
            assertTrue(firstReq.has("sort"));

            JsonObject secondReq = JsonParser.parseString(capturedBodies.get(1)).getAsJsonObject();
            assertEquals("pit-v2", secondReq.getAsJsonObject("pit").get("id").getAsString());
            assertEquals(1, secondReq.getAsJsonArray("search_after").get(0).getAsInt());
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testOgnlFilterAndUnfilteredFastPathParity()
            throws Exception
    {
        String payload = "{\"hits\":{\"hits\":["
                + "{\"_source\":{\"id\":1,\"qty\":10,\"price\":1.5,\"huge\":999999999999999999999,\"meta\":{\"a\":\"x\",\"b\":null}}},"
                + "{\"_source\":{\"id\":2,\"qty\":0,\"price\":2.5,\"huge\":42,\"meta\":{\"a\":\"y\"}}}"
                + "]}}";

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", ex -> {
            sendJson(ex, 200, payload);
            ex.close();
        });
        server.start();

        try {
            String baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
            Configuration filteredConf = Configuration.from(Map.of(
                    "endpoint", baseUrl,
                    "index", "idx",
                    "compression", false,
                    "filter", "qty > 0",
                    "search", Map.of("query", Map.of("match_all", Map.of())),
                    "column", List.of("id", "qty", "price", "huge", "meta")
            ));
            CollectingRecordSender filtered = new CollectingRecordSender();
            EsReader.Task filteredTask = createTask(filteredConf);
            filteredTask.startRead(filtered);
            filteredTask.destroy();

            Configuration unfilteredConf = Configuration.from(Map.of(
                    "endpoint", baseUrl,
                    "index", "idx",
                    "compression", false,
                    "search", Map.of("query", Map.of("match_all", Map.of())),
                    "column", List.of("id", "qty", "price", "huge", "meta")
            ));
            CollectingRecordSender unfiltered = new CollectingRecordSender();
            EsReader.Task unfilteredTask = createTask(unfilteredConf);
            unfilteredTask.startRead(unfiltered);
            unfilteredTask.destroy();

            assertEquals(1, filtered.records.size());
            assertEquals(2, unfiltered.records.size());
            // Filtered and unfiltered paths must render identical column values for doc 1
            for (int c = 0; c < 5; c++) {
                assertEquals(
                        unfiltered.records.get(0).getColumn(c).asString(),
                        filtered.records.get(0).getColumn(c).asString(),
                        "column " + c + " mismatch");
            }
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testPitSortNormalizationAndTiebreakerHandling()
    {
        // 1. Omitted sort defaults to _shard_doc (ES) or _doc (OpenSearch < 3.3 fallback)
        JsonObject esDefault = EsReader.Task.preparePitQueryBody("{\"query\":{\"match_all\":{}}}", true);
        assertEquals("[{\"_shard_doc\":\"asc\"}]", esDefault.get("sort").toString());

        JsonObject osFallbackDefault = EsReader.Task.preparePitQueryBody("{\"query\":{\"match_all\":{}}}", false);
        assertEquals("[{\"_doc\":\"asc\"}]", osFallbackDefault.get("sort").toString());

        // 2. Custom sort as array without _shard_doc -> appends _shard_doc
        JsonObject arraySort = EsReader.Task.preparePitQueryBody(
                "{\"sort\":[{\"id\":\"asc\"}]}", true);
        assertEquals("[{\"id\":\"asc\"},{\"_shard_doc\":\"asc\"}]", arraySort.get("sort").toString());

        // 3. Custom sort as single object -> normalized to array + _shard_doc
        JsonObject objectSort = EsReader.Task.preparePitQueryBody(
                "{\"sort\":{\"ts\":\"desc\"}}", true);
        assertEquals("[{\"ts\":\"desc\"},{\"_shard_doc\":\"asc\"}]", objectSort.get("sort").toString());

        // 4. Custom sort as string (including _score) -> normalized to array + _shard_doc
        JsonObject stringSort = EsReader.Task.preparePitQueryBody(
                "{\"sort\":\"_score\"}", true);
        assertEquals("[\"_score\",{\"_shard_doc\":\"asc\"}]", stringSort.get("sort").toString());

        // 5. Already contains _shard_doc (object or string) -> never duplicated
        JsonObject alreadyObj = EsReader.Task.preparePitQueryBody(
                "{\"sort\":[{\"id\":\"asc\"},{\"_shard_doc\":\"desc\"}]}", true);
        assertEquals("[{\"id\":\"asc\"},{\"_shard_doc\":\"desc\"}]", alreadyObj.get("sort").toString());

        JsonObject alreadyStr = EsReader.Task.preparePitQueryBody(
                "{\"sort\":[\"_score\",\"_shard_doc\"]}", true);
        assertEquals("[\"_score\",\"_shard_doc\"]", alreadyStr.get("sort").toString());

        // 6. _doc sort upgraded to _shard_doc at the end (no conflict / redundancy, always last)
        JsonObject docStrSort = EsReader.Task.preparePitQueryBody(
                "{\"sort\":\"_doc\"}", true);
        assertEquals("[{\"_shard_doc\":\"asc\"}]", docStrSort.get("sort").toString());

        JsonObject docDescFirst = EsReader.Task.preparePitQueryBody(
                "{\"sort\":[{\"_doc\":\"desc\"},{\"id\":\"asc\"}]}", true);
        assertEquals("[{\"id\":\"asc\"},{\"_shard_doc\":\"desc\"}]", docDescFirst.get("sort").toString());

        // 7. OpenSearch < 3.3 fallback keeps user sort without injecting _shard_doc
        JsonObject osFallbackCustom = EsReader.Task.preparePitQueryBody(
                "{\"sort\":{\"id\":\"asc\"}}", false);
        assertEquals("[{\"id\":\"asc\"}]", osFallbackCustom.get("sort").toString());
    }

    @Test
    void testPitPaginationOpenSearchFallbackWhenShardDocUnsupported()
            throws Exception
    {
        List<String> capturedBodies = new CopyOnWriteArrayList<>();
        AtomicInteger closePitCalls = new AtomicInteger();

        // Emulate OpenSearch 2.x: PIT at /_search/point_in_time AND rejects _shard_doc with 400
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/os2_idx/_pit", ex -> {
            sendJson(ex, 405, "{\"error\":\"method not allowed\"}");
            ex.close();
        });
        server.createContext("/os2_idx/_search/point_in_time", ex -> {
            sendJson(ex, 200, "{\"pit_id\":\"os2-pit-1\"}");
            ex.close();
        });
        server.createContext("/_search/point_in_time", ex -> {
            if ("DELETE".equals(ex.getRequestMethod())) {
                closePitCalls.incrementAndGet();
                sendJson(ex, 200, "{\"pits\":[{\"successful\":true}]}");
            }
            ex.close();
        });
        server.createContext("/_search", ex -> {
            String body = readBody(ex);
            capturedBodies.add(body);
            if (body.contains("_shard_doc")) {
                // Match real OpenSearch 2.x response where _shard_doc appears in root_cause while
                // top-level reason is "all shards failed".
                sendJson(ex, 400, "{"
                        + "\"error\":{"
                        + "\"root_cause\":[{\"type\":\"query_shard_exception\",\"reason\":\"No mapping found for [_shard_doc] in order to sort on\"}],"
                        + "\"type\":\"search_phase_execution_exception\","
                        + "\"reason\":\"all shards failed\""
                        + "}}");
            }
            else {
                JsonObject req = JsonParser.parseString(body).getAsJsonObject();
                if (!req.has("search_after")) {
                    sendJson(ex, 200, "{\"pit_id\":\"os2-pit-1\",\"hits\":{\"hits\":["
                            + "{\"_source\":{\"id\":1,\"name\":\"a\"},\"sort\":[1,0]}"
                            + "]}}");
                }
                else {
                    sendJson(ex, 200, "{\"pit_id\":\"os2-pit-1\",\"hits\":{\"hits\":[]}}");
                }
            }
            ex.close();
        });
        server.start();

        try {
            Configuration conf = Configuration.from(Map.of(
                    "endpoint", "http://127.0.0.1:" + server.getAddress().getPort(),
                    "index", "os2_idx",
                    "pit", "1m",
                    "batchSize", 1,
                    "compression", false,
                    "search", Map.of("query", Map.of("match_all", Map.of()), "sort", List.of(Map.of("id", "asc"))),
                    "column", List.of("id", "name")
            ));
            CollectingRecordSender sender = new CollectingRecordSender();
            EsReader.Task task = createTask(conf);
            task.startRead(sender);
            task.destroy();

            assertEquals(1, sender.records.size());
            assertEquals(1L, sender.records.get(0).getColumn(0).asLong());
            assertEquals(1, closePitCalls.get());
            // Attempt 1 tried _shard_doc, attempt 2 retried without _shard_doc, attempt 3 fetched empty end page
            assertEquals(3, capturedBodies.size());
            assertTrue(capturedBodies.get(0).contains("_shard_doc"));
            assertTrue(!capturedBodies.get(1).contains("_shard_doc"));
            assertTrue(!capturedBodies.get(2).contains("_shard_doc"));
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testTaskConfigValidation()
    {
        // scroll and pit together
        assertThrows(AddaxException.class, () -> {
            EsReader.Task t = new EsReader.Task();
            t.setPluginJobConf(Configuration.from(Map.of(
                    "endpoint", "http://127.0.0.1:9200",
                    "index", "idx",
                    "scroll", "1m",
                    "pit", "1m",
                    "column", List.of("id")
            )));
            t.init();
        });

        // removed ES 5 searchType
        assertThrows(AddaxException.class, () -> {
            EsReader.Task t = new EsReader.Task();
            t.setPluginJobConf(Configuration.from(Map.of(
                    "endpoint", "http://127.0.0.1:9200",
                    "index", "idx",
                    "searchType", "scan",
                    "column", List.of("id")
            )));
            t.init();
        });

        // wildcard column rejected
        assertThrows(AddaxException.class, () -> {
            EsReader.Task t = new EsReader.Task();
            t.setPluginJobConf(Configuration.from(Map.of(
                    "endpoint", "http://127.0.0.1:9200",
                    "index", "idx",
                    "column", List.of("*")
            )));
            t.init();
        });

        // invalid OGNL filter rejected
        assertThrows(AddaxException.class, () -> {
            EsReader.Task t = new EsReader.Task();
            t.setPluginJobConf(Configuration.from(Map.of(
                    "endpoint", "http://127.0.0.1:9200",
                    "index", "idx",
                    "filter", "qty >>> ???",
                    "column", List.of("id")
            )));
            t.init();
        });
    }

    private static EsReader.Task createTask(Configuration conf)
    {
        EsReader.Task task = new EsReader.Task();
        task.setPluginJobConf(conf);
        task.setTaskGroupId(0);
        task.setTaskId(0);
        task.setTaskPluginCollector(new NoopCollector());
        task.init();
        task.prepare();
        return task;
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

    private static final class CollectingRecordSender
            implements RecordSender
    {
        final List<Record> records = new ArrayList<>();

        @Override
        public Record createRecord()
        {
            return new DefaultRecord();
        }

        @Override
        public void sendToWriter(Record record)
        {
            records.add(record);
        }

        @Override
        public void flush()
        {
        }

        @Override
        public void terminate()
        {
        }

        @Override
        public void shutdown()
        {
        }
    }

    private static final class NoopCollector
            extends TaskPluginCollector
    {
        @Override
        public void collectDirtyRecord(Record dirtyRecord, Throwable t, String errorMessage)
        {
        }

        @Override
        public void collectMessage(String key, String value)
        {
        }
    }
}
