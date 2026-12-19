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
import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONObject;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.util.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ESClientTest
{
    @Test
    void testEndpointParsingAndAuthHeaders()
    {
        List<URI> uris = ESClient.parseEndpoints("http://es1:9200/, https://proxy:9200/os/ , es2:9200");
        assertEquals(3, uris.size());
        assertEquals("http://es1:9200", uris.get(0).toString());
        assertEquals("https://proxy:9200/os", uris.get(1).toString());
        assertEquals("http://es2:9200", uris.get(2).toString());

        assertEquals(
                "Basic " + Base64.getEncoder().encodeToString("u:p".getBytes(StandardCharsets.UTF_8)),
                ESClient.resolveAuthHeader("u", "p", "", ""));
        assertEquals(
                "ApiKey " + Base64.getEncoder().encodeToString("id:secret".getBytes(StandardCharsets.UTF_8)),
                ESClient.resolveAuthHeader("", "", "id:secret", ""));
        assertEquals("ApiKey YWJj", ESClient.resolveAuthHeader("", "", "YWJj", ""));
        assertEquals("Bearer tok-123", ESClient.resolveAuthHeader("", "", "", "tok-123"));

        assertThrows(AddaxException.class, () -> ESClient.resolveAuthHeader("u", "", "", ""));
        assertThrows(AddaxException.class, () -> ESClient.resolveAuthHeader("u", "p", "id:k", ""));

        // Embedded userinfo must be rejected with credentials redacted from the error message.
        AddaxException userInfoErr = assertThrows(AddaxException.class,
                () -> ESClient.parseEndpoints("https://bob:top-secret@os.example.com:9200/os"));
        assertFalse(userInfoErr.getMessage().contains("top-secret"), userInfoErr.getMessage());
        assertFalse(userInfoErr.getMessage().contains("bob"), userInfoErr.getMessage());
        assertTrue(userInfoErr.getMessage().contains("username"), userInfoErr.getMessage());
    }

    @Test
    void testEsResponseBulkValidationAndConciseErrorSummary()
    {
        // 2xx non-JSON / HTML proxy page must NOT be treated as bulk success
        EsResponse htmlResp = new EsResponse(200, "<html><body>SSO Login Required</body></html>");
        assertFalse(htmlResp.isBulkSucceeded());
        assertFalse(htmlResp.isBulkResult());
        assertTrue(htmlResp.getErrorMessage().contains("unexpected non-bulk response"));

        EsResponse empty200 = new EsResponse(200, "");
        assertFalse(empty200.isBulkSucceeded());
        assertTrue(empty200.getErrorMessage().contains("unexpected empty non-bulk response"));

        // Partial bulk failure error message must be a concise summary, not the full raw payload
        StringBuilder hugeBulk = new StringBuilder("{\"took\":12,\"errors\":true,\"items\":[");
        for (int i = 0; i < 50; i++) {
            if (i > 0) {
                hugeBulk.append(',');
            }
            if (i == 5 || i == 25) {
                hugeBulk.append("{\"index\":{\"_index\":\"orders\",\"_id\":\"doc-").append(i)
                        .append("\",\"status\":400,\"error\":{\"type\":\"mapper_parsing_exception\",\"reason\":\"bad field\"}}}");
            }
            else {
                hugeBulk.append("{\"index\":{\"_index\":\"orders\",\"_id\":\"doc-").append(i)
                        .append("\",\"status\":201,\"result\":\"created\"}}");
            }
        }
        hugeBulk.append("]}");
        EsResponse partial = new EsResponse(200, hugeBulk.toString());
        assertFalse(partial.isBulkSucceeded());
        assertTrue(partial.isBulkResult());
        String summary = partial.getErrorMessage();
        assertTrue(summary.contains("2/50 item(s) failed"), summary);
        assertTrue(summary.contains("doc-5"), summary);
        assertTrue(summary.contains("mapper_parsing_exception"), summary);
        assertFalse(summary.contains("doc-49"), "summary must not dump the full bulk response body");
    }

    @Test
    void testIndexLifecycleCreateMappingDeleteAndRaceHandling()
            throws Exception
    {
        AtomicBoolean exists = new AtomicBoolean(false);
        AtomicReference<String> createBody = new AtomicReference<>();
        AtomicReference<String> mappingBody = new AtomicReference<>();
        List<String> calls = new CopyOnWriteArrayList<>();

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/orders", ex -> {
            String method = ex.getRequestMethod();
            String path = ex.getRequestURI().getRawPath();
            calls.add(method + " " + path);
            if ("HEAD".equals(method) && "/orders".equals(path)) {
                ex.sendResponseHeaders(exists.get() ? 200 : 404, -1);
            }
            else if ("PUT".equals(method) && "/orders".equals(path)) {
                createBody.set(readBody(ex));
                exists.set(true);
                // Omit X-Elastic-Product to verify OpenSearch compatibility.
                sendJson(ex, 200, "{\"acknowledged\":true}");
            }
            else if ("PUT".equals(method) && "/orders/_mapping".equals(path)) {
                mappingBody.set(readBody(ex));
                sendJson(ex, 200, "{\"acknowledged\":true}");
            }
            else if ("DELETE".equals(method) && "/orders".equals(path)) {
                exists.set(false);
                sendJson(ex, 200, "{\"acknowledged\":true}");
            }
            ex.close();
        });
        server.start();

        try {
            Configuration conf = Configuration.from(Map.of(
                    "endpoint", "http://127.0.0.1:" + server.getAddress().getPort(),
                    "index", "orders",
                    "compression", false
            ));
            try (ESClient client = ESClient.fromConfig(conf, false)) {
                assertFalse(client.indicesExists("orders"));

                String mappings = "{\"properties\":{\"id\":{\"type\":\"long\"}}}";
                String settings = "{\"index\":{\"number_of_shards\":1}}";
                assertTrue(client.createIndex("orders", mappings, settings, false));

                // Verify typeless creation body
                JSONObject created = JSON.parseObject(createBody.get());
                assertEquals(1, created.getJSONObject("settings").getJSONObject("index").getIntValue("number_of_shards"));
                assertEquals("long", created.getJSONObject("mappings").getJSONObject("properties")
                        .getJSONObject("id").getString("type"));

                // Second call puts typeless mappings at /{index}/_mapping
                assertTrue(client.createIndex("orders", mappings, settings, false));
                assertEquals(mappings, mappingBody.get());

                // Delete index
                assertTrue(client.deleteIndex("orders"));
                assertFalse(client.indicesExists("orders"));
            }
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testCreateIndexRaceAlreadyExistsAndExistingMappingConflict400()
            throws Exception
    {
        AtomicBoolean raceMode = new AtomicBoolean(true);
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/race_idx", ex -> {
            String method = ex.getRequestMethod();
            String path = ex.getRequestURI().getRawPath();
            if ("HEAD".equals(method)) {
                ex.sendResponseHeaders(raceMode.get() ? 404 : 200, -1);
            }
            else if ("PUT".equals(method) && "/race_idx".equals(path)) {
                sendJson(ex, 400, "{\"error\":{\"type\":\"resource_already_exists_exception\",\"reason\":\"exists\"},\"status\":400}");
            }
            else if ("PUT".equals(method) && "/race_idx/_mapping".equals(path)) {
                sendJson(ex, 400, "{\"error\":{\"type\":\"illegal_argument_exception\",\"reason\":\"cannot change type\"},\"status\":400}");
            }
            ex.close();
        });
        server.start();

        try {
            Configuration conf = Configuration.from(Map.of(
                    "endpoint", "http://127.0.0.1:" + server.getAddress().getPort(),
                    "index", "race_idx",
                    "compression", false
            ));
            try (ESClient client = ESClient.fromConfig(conf, false)) {
                // Concurrent creation race treated as success
                assertTrue(client.createIndex("race_idx", "{\"properties\":{}}", "{}", false));

                // Existing index mapping 400 warns and continues
                raceMode.set(false);
                assertTrue(client.createIndex("race_idx", "{\"properties\":{}}", "{}", false));
            }
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testAliasExclusiveAndAppendModes()
            throws Exception
    {
        AtomicReference<String> aliasesPayload = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/_alias/live_alias", ex -> {
            sendJson(ex, 200, "{\"old_idx\":{\"aliases\":{\"live_alias\":{}}},\"new_idx\":{\"aliases\":{\"live_alias\":{}}}}");
            ex.close();
        });
        server.createContext("/_alias/brand_new", ex -> {
            sendJson(ex, 404, "{\"error\":\"alias [brand_new] missing\"}");
            ex.close();
        });
        server.createContext("/_aliases", ex -> {
            aliasesPayload.set(readBody(ex));
            sendJson(ex, 200, "{\"acknowledged\":true}");
            ex.close();
        });
        server.start();

        try {
            Configuration conf = Configuration.from(Map.of(
                    "endpoint", "http://127.0.0.1:" + server.getAddress().getPort(),
                    "index", "new_idx",
                    "compression", false
            ));
            try (ESClient client = ESClient.fromConfig(conf, false)) {
                // Exclusive mode removes old_idx and adds new_idx atomically
                client.alias("new_idx", "live_alias", true);
                JSONArray actions = JSON.parseObject(aliasesPayload.get()).getJSONArray("actions");
                assertEquals(2, actions.size());
                assertEquals("old_idx", actions.getJSONObject(0).getJSONObject("remove").getString("index"));
                assertEquals("new_idx", actions.getJSONObject(1).getJSONObject("add").getString("index"));

                // Append mode only adds without removing old_idx
                client.alias("new_idx", "live_alias", false);
                JSONArray appendActions = JSON.parseObject(aliasesPayload.get()).getJSONArray("actions");
                assertEquals(1, appendActions.size());
                assertEquals("new_idx", appendActions.getJSONObject(0).getJSONObject("add").getString("index"));

                // Brand new alias (404 on GET /_alias) succeeds cleanly
                client.alias("new_idx", "brand_new", true);
                JSONArray newActions = JSON.parseObject(aliasesPayload.get()).getJSONArray("actions");
                assertEquals(1, newActions.size());
                assertEquals("brand_new", newActions.getJSONObject(0).getJSONObject("add").getString("alias"));
            }
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testGzipCompressionAuthCustomHeadersAndFailover()
            throws Exception
    {
        AtomicReference<String> authSeen = new AtomicReference<>();
        AtomicReference<String> customSeen = new AtomicReference<>();
        AtomicReference<String> contentEncodingSeen = new AtomicReference<>();
        AtomicReference<String> contentTypeSeen = new AtomicReference<>();
        AtomicReference<String> decodedBody = new AtomicReference<>();

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", ex -> {
            authSeen.set(ex.getRequestHeaders().getFirst("Authorization"));
            customSeen.set(ex.getRequestHeaders().getFirst("X-Opaque-Id"));
            contentEncodingSeen.set(ex.getRequestHeaders().getFirst("Content-Encoding"));
            contentTypeSeen.set(ex.getRequestHeaders().getFirst("Content-Type"));
            byte[] raw = ex.getRequestBody().readAllBytes();
            if ("gzip".equalsIgnoreCase(contentEncodingSeen.get())) {
                try (GZIPInputStream gzis = new GZIPInputStream(new ByteArrayInputStream(raw))) {
                    decodedBody.set(new String(gzis.readAllBytes(), StandardCharsets.UTF_8));
                }
            }
            else {
                decodedBody.set(new String(raw, StandardCharsets.UTF_8));
            }
            byte[] gz = gzip("{\"errors\":false,\"items\":[{\"index\":{\"status\":201}}]}");
            ex.getResponseHeaders().set("Content-Type", "application/json");
            ex.getResponseHeaders().set("Content-Encoding", "gzip");
            ex.sendResponseHeaders(200, gz.length);
            try (OutputStream os = ex.getResponseBody()) {
                os.write(gz);
            }
            ex.close();
        });
        server.start();

        int deadPort;
        try (ServerSocket ss = new ServerSocket(0)) {
            deadPort = ss.getLocalPort();
        }

        try {
            Configuration conf = Configuration.from(Map.of(
                    "endpoint", "http://127.0.0.1:" + deadPort + ",http://127.0.0.1:" + server.getAddress().getPort(),
                    "index", "docs",
                    "apiKey", "my-id:my-secret",
                    "compression", true,
                    "connectTimeout", 2000,
                    "timeout", 5000,
                    "headers", Map.of("X-Opaque-Id", "job-42")
            ));
            try (ESClient client = ESClient.fromConfig(conf, false)) {
                String ndjson = "{\"index\":{\"_id\":\"1\"}}\n{\"name\":\"alice\"}\n";
                EsResponse resp = client.bulkInsert("docs", ndjson);
                assertTrue(resp.isBulkSucceeded());
                assertEquals("gzip", contentEncodingSeen.get());
                assertTrue(contentTypeSeen.get().startsWith("application/x-ndjson"));
                assertEquals(ndjson, decodedBody.get());
                assertEquals(
                        "ApiKey " + Base64.getEncoder().encodeToString("my-id:my-secret".getBytes(StandardCharsets.UTF_8)),
                        authSeen.get());
                assertEquals("job-42", customSeen.get());
            }
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testNodeDiscoveryAndHttpsTlsModes(@TempDir Path tempDir)
            throws Exception
    {
        Path keystorePath = tempDir.resolve("writer-server.p12");
        Path pemCertPath = tempDir.resolve("writer-ca.pem");
        generateSelfSignedCert(keystorePath, pemCertPath, "changeit");

        SSLContext serverSsl = loadServerSslContext(keystorePath, "changeit");
        HttpsServer httpsServer = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        httpsServer.setHttpsConfigurator(new HttpsConfigurator(serverSsl));
        httpsServer.createContext("/_nodes/http", ex -> {
            sendJson(ex, 403, "{\"error\":\"forbidden\"}");
            ex.close();
        });
        httpsServer.createContext("/idx", ex -> {
            ex.sendResponseHeaders(200, -1);
            ex.close();
        });
        httpsServer.start();

        try {
            String httpsUrl = "https://127.0.0.1:" + httpsServer.getAddress().getPort();

            // Strict sslVerify=true fails on untrusted self-signed cert
            Configuration strictConf = Configuration.from(Map.of("endpoint", httpsUrl, "index", "idx"));
            try (ESClient client = ESClient.fromConfig(strictConf, false)) {
                assertThrows(IOException.class, () -> client.indicesExists("idx"));
            }

            // caCert PEM succeeds + discovery 403 keeps seed endpoint
            Configuration pemConf = Configuration.from(Map.of(
                    "endpoint", httpsUrl,
                    "index", "idx",
                    "caCert", pemCertPath.toString(),
                    "discovery", true));
            try (ESClient client = ESClient.fromConfig(pemConf, true)) {
                assertTrue(client.indicesExists("idx"));
                assertEquals(List.of(URI.create(httpsUrl)), client.getEndpoints());
            }

            // truststorePath succeeds
            Configuration tsConf = Configuration.from(Map.of(
                    "endpoint", httpsUrl,
                    "index", "idx",
                    "truststorePath", keystorePath.toString(),
                    "truststorePassword", "changeit"));
            try (ESClient client = ESClient.fromConfig(tsConf, false)) {
                assertTrue(client.indicesExists("idx"));
            }

            // sslVerify=false succeeds
            Configuration insecureConf = Configuration.from(Map.of(
                    "endpoint", httpsUrl,
                    "index", "idx",
                    "sslVerify", false));
            try (ESClient client = ESClient.fromConfig(insecureConf, false)) {
                assertTrue(client.indicesExists("idx"));
            }
        }
        finally {
            httpsServer.stop(0);
        }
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

    private static byte[] gzip(String text)
            throws IOException
    {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (GZIPOutputStream gzos = new GZIPOutputStream(baos)) {
            gzos.write(text.getBytes(StandardCharsets.UTF_8));
        }
        return baos.toByteArray();
    }

    private static void generateSelfSignedCert(Path keystorePath, Path pemPath, String password)
            throws Exception
    {
        String keytool = Path.of(System.getProperty("java.home"), "bin", "keytool").toString();
        Process gen = new ProcessBuilder(
                keytool, "-genkeypair",
                "-alias", "test",
                "-keyalg", "RSA",
                "-keysize", "2048",
                "-validity", "1",
                "-dname", "CN=localhost",
                "-ext", "SAN=IP:127.0.0.1,DNS:localhost",
                "-storetype", "PKCS12",
                "-keystore", keystorePath.toString(),
                "-storepass", password,
                "-keypass", password)
                .redirectErrorStream(true)
                .start();
        assertEquals(0, gen.waitFor(), new String(gen.getInputStream().readAllBytes(), StandardCharsets.UTF_8));

        Process export = new ProcessBuilder(
                keytool, "-exportcert",
                "-rfc",
                "-alias", "test",
                "-keystore", keystorePath.toString(),
                "-storepass", password,
                "-file", pemPath.toString())
                .redirectErrorStream(true)
                .start();
        assertEquals(0, export.waitFor(), new String(export.getInputStream().readAllBytes(), StandardCharsets.UTF_8));
    }

    private static SSLContext loadServerSslContext(Path keystorePath, String password)
            throws Exception
    {
        KeyStore ks = KeyStore.getInstance("PKCS12");
        try (InputStream is = Files.newInputStream(keystorePath)) {
            ks.load(is, password.toCharArray());
        }
        KeyManagerFactory kmf = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        kmf.init(ks, password.toCharArray());
        SSLContext sslContext = SSLContext.getInstance("TLS");
        sslContext.init(kmf.getKeyManagers(), null, null);
        return sslContext;
    }
}
