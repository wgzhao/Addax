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
import java.util.concurrent.atomic.AtomicInteger;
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
    void testEndpointParsingAndValidation()
    {
        List<URI> endpoints = ESClient.parseEndpoints(
                "http://host1:9200/, https://proxy.example.com:9200/es/ , 127.0.0.1:9201");
        assertEquals(3, endpoints.size());
        assertEquals("http://host1:9200", endpoints.get(0).toString());
        assertEquals("https://proxy.example.com:9200/es", endpoints.get(1).toString());
        assertEquals("http://127.0.0.1:9201", endpoints.get(2).toString());

        assertThrows(AddaxException.class, () -> ESClient.parseEndpoints(""));
        assertThrows(AddaxException.class, () -> ESClient.parseEndpoints("ftp://host:9200"));
        assertThrows(AddaxException.class, () -> ESClient.parseEndpoints("http://invalid host:9200"));

        // Embedded userinfo must be rejected with credentials redacted from the error message.
        AddaxException userInfoErr = assertThrows(AddaxException.class,
                () -> ESClient.parseEndpoints("https://alice:s3cr3t-pass@es.example.com:9200/prefix"));
        assertFalse(userInfoErr.getMessage().contains("s3cr3t-pass"), userInfoErr.getMessage());
        assertFalse(userInfoErr.getMessage().contains("alice"), userInfoErr.getMessage());
        assertTrue(userInfoErr.getMessage().contains("username"), userInfoErr.getMessage());
    }

    @Test
    void testAuthHeaderResolution()
    {
        assertEquals(
                "Basic " + Base64.getEncoder().encodeToString("alice:secret".getBytes(StandardCharsets.UTF_8)),
                ESClient.resolveAuthHeader("alice", "secret", "", ""));
        assertEquals(
                "ApiKey " + Base64.getEncoder().encodeToString("id123:key456".getBytes(StandardCharsets.UTF_8)),
                ESClient.resolveAuthHeader("", "", "id123:key456", ""));
        assertEquals(
                "ApiKey cHJlLWVuY29kZWQ=",
                ESClient.resolveAuthHeader("", "", "cHJlLWVuY29kZWQ=", ""));
        assertEquals(
                "Bearer my-jwt-token",
                ESClient.resolveAuthHeader("", "", "", "my-jwt-token"));

        // Partial basic credentials fail fast
        assertThrows(AddaxException.class, () -> ESClient.resolveAuthHeader("alice", "", "", ""));
        assertThrows(AddaxException.class, () -> ESClient.resolveAuthHeader("", "secret", "", ""));
        // Multiple auth methods fail fast
        assertThrows(AddaxException.class, () -> ESClient.resolveAuthHeader("alice", "secret", "id:key", ""));
        assertThrows(AddaxException.class, () -> ESClient.resolveAuthHeader("", "", "id:key", "jwt"));
    }

    @Test
    void testAuthHeadersCustomHeadersAndSearchProtocolOnOpenSearchAndEs8()
            throws Exception
    {
        List<String> capturedAuth = new CopyOnWriteArrayList<>();
        List<String> capturedCustom = new CopyOnWriteArrayList<>();
        AtomicReference<String> capturedQuery = new AtomicReference<>();
        AtomicReference<String> capturedPath = new AtomicReference<>();

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            capturedAuth.add(exchange.getRequestHeaders().getFirst("Authorization"));
            capturedCustom.add(exchange.getRequestHeaders().getFirst("X-Tenant-Id"));
            capturedPath.set(exchange.getRequestURI().getRawPath());
            capturedQuery.set(exchange.getRequestURI().getRawQuery());

            // Deliberately omit X-Elastic-Product header to emulate OpenSearch / AWS OpenSearch.
            if ("HEAD".equals(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(200, -1);
            }
            else {
                sendJson(exchange, 200, "{\"hits\":{\"hits\":[]}}");
            }
            exchange.close();
        });
        server.start();

        try {
            String baseUrl = "http://127.0.0.1:" + server.getAddress().getPort() + "/es/";
            Configuration conf = Configuration.from(Map.of(
                    "endpoint", baseUrl,
                    "index", "logs-2026-*",
                    "username", "os-user",
                    "password", "os-pass",
                    "compression", false,
                    "headers", Map.of("X-Tenant-Id", "tenant-a")
            ));

            try (ESClient client = ESClient.fromConfig(conf, false)) {
                client.checkIndexExists("logs-2026-*");
                EsResponse resp = client.search(
                        "{\"query\":{\"match_all\":{}}}",
                        SearchType.DFS_QUERY_THEN_FETCH,
                        "logs-2026-*",
                        "1m",
                        Map.of("X-Tenant-Id", "tenant-a"),
                        List.of("id", "name"));
                assertTrue(resp.isSucceeded());
            }

            String expectedBasic = "Basic " + Base64.getEncoder()
                    .encodeToString("os-user:os-pass".getBytes(StandardCharsets.UTF_8));
            assertEquals(List.of(expectedBasic, expectedBasic), capturedAuth);
            assertEquals(List.of("tenant-a", "tenant-a"), capturedCustom);
            assertEquals("/es/logs-2026-*/_search", capturedPath.get());
            // Must use _source_includes (plural) for ES 8/9 compatibility, never _source_include.
            assertTrue(capturedQuery.get().contains("_source_includes=id,name"), capturedQuery.get());
            assertFalse(capturedQuery.get().contains("_source_include="), capturedQuery.get());
            assertTrue(capturedQuery.get().contains("search_type=dfs_query_then_fetch"), capturedQuery.get());
            assertTrue(capturedQuery.get().contains("scroll=1m"), capturedQuery.get());
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testExplicitAuthorizationHeaderOverridesAuthConfigAndRestrictedHeadersRejected()
            throws Exception
    {
        AtomicReference<String> seenAuth = new AtomicReference<>();
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            seenAuth.set(exchange.getRequestHeaders().getFirst("Authorization"));
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        server.start();

        try {
            String baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
            Configuration conf = Configuration.from(Map.of(
                    "endpoint", baseUrl,
                    "index", "idx",
                    "headers", Map.of("Authorization", "Custom custom-token")
            ));
            try (ESClient client = ESClient.fromConfig(conf, false)) {
                client.checkIndexExists("idx");
            }
            assertEquals("Custom custom-token", seenAuth.get());

            Configuration restrictedConf = Configuration.from(Map.of(
                    "endpoint", baseUrl,
                    "index", "idx",
                    "headers", Map.of("Host", "spoofed")
            ));
            assertThrows(AddaxException.class, () -> ESClient.fromConfig(restrictedConf, false));
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testCheckIndexExistsStatusCodes()
            throws Exception
    {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/missing", exchange -> {
            exchange.sendResponseHeaders(404, -1);
            exchange.close();
        });
        server.createContext("/forbidden", exchange -> {
            sendJson(exchange, 401, "{\"error\":{\"type\":\"security_exception\",\"reason\":\"unauthorized\"}}");
            exchange.close();
        });
        server.start();

        try {
            String baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
            Configuration conf = Configuration.from(Map.of("endpoint", baseUrl, "index", "missing"));
            try (ESClient client = ESClient.fromConfig(conf, false)) {
                IOException notFound = assertThrows(IOException.class, () -> client.checkIndexExists("missing"));
                assertTrue(notFound.getMessage().contains("not exist"));

                IOException authErr = assertThrows(IOException.class, () -> client.checkIndexExists("forbidden"));
                assertTrue(authErr.getMessage().contains("401"));
                assertFalse(authErr.getMessage().contains("not exist"));
            }
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testGzipRequestCompressionAndGzipResponseDecompression()
            throws Exception
    {
        AtomicReference<String> reqEncoding = new AtomicReference<>();
        AtomicReference<String> decodedBody = new AtomicReference<>();

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            reqEncoding.set(exchange.getRequestHeaders().getFirst("Content-Encoding"));
            byte[] raw = exchange.getRequestBody().readAllBytes();
            if ("gzip".equalsIgnoreCase(reqEncoding.get())) {
                try (GZIPInputStream gzis = new GZIPInputStream(new ByteArrayInputStream(raw))) {
                    decodedBody.set(new String(gzis.readAllBytes(), StandardCharsets.UTF_8));
                }
            }
            else {
                decodedBody.set(new String(raw, StandardCharsets.UTF_8));
            }
            byte[] gzResp = gzip("{\"hits\":{\"hits\":[{\"_source\":{\"k\":\"v\"}}]}}");
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.getResponseHeaders().set("Content-Encoding", "gzip");
            exchange.sendResponseHeaders(200, gzResp.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(gzResp);
            }
            exchange.close();
        });
        server.start();

        try {
            String baseUrl = "http://127.0.0.1:" + server.getAddress().getPort();
            Configuration conf = Configuration.from(Map.of(
                    "endpoint", baseUrl,
                    "index", "idx",
                    "compression", true
            ));
            try (ESClient client = ESClient.fromConfig(conf, false)) {
                EsResponse resp = client.search("{\"query\":{\"match_all\":{}}}",
                        SearchType.QUERY_THEN_FETCH, "idx", null, Map.of(), List.of("k"));
                assertTrue(resp.isSucceeded());
                assertEquals("gzip", reqEncoding.get());
                assertEquals("{\"query\":{\"match_all\":{}}}", decodedBody.get());
                assertEquals("v", resp.getJsonObject()
                        .getAsJsonObject("hits")
                        .getAsJsonArray("hits")
                        .get(0).getAsJsonObject()
                        .getAsJsonObject("_source")
                        .get("k").getAsString());
            }
        }
        finally {
            server.stop(0);
        }
    }

    @Test
    void testMultiEndpointFailoverAndRoundRobin()
            throws Exception
    {
        AtomicInteger hits1 = new AtomicInteger();
        AtomicInteger hits2 = new AtomicInteger();
        HttpServer s1 = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        s1.createContext("/", ex -> {
            hits1.incrementAndGet();
            ex.sendResponseHeaders(200, -1);
            ex.close();
        });
        HttpServer s2 = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        s2.createContext("/", ex -> {
            hits2.incrementAndGet();
            ex.sendResponseHeaders(200, -1);
            ex.close();
        });
        s1.start();
        s2.start();

        int deadPort;
        try (ServerSocket ss = new ServerSocket(0)) {
            deadPort = ss.getLocalPort();
        }

        try {
            // Failover from dead port to live server s1
            Configuration failoverConf = Configuration.from(Map.of(
                    "endpoint", "http://127.0.0.1:" + deadPort + ",http://127.0.0.1:" + s1.getAddress().getPort(),
                    "index", "idx",
                    "connectTimeout", 2,
                    "timeout", 5
            ));
            try (ESClient client = ESClient.fromConfig(failoverConf, false)) {
                client.checkIndexExists("idx");
            }
            assertEquals(1, hits1.get());

            // Round-robin across two live servers
            hits1.set(0);
            Configuration rrConf = Configuration.from(Map.of(
                    "endpoint", "http://127.0.0.1:" + s1.getAddress().getPort() + ",http://127.0.0.1:" + s2.getAddress().getPort(),
                    "index", "idx"
            ));
            try (ESClient client = ESClient.fromConfig(rrConf, false)) {
                client.checkIndexExists("idx");
                client.checkIndexExists("idx");
            }
            assertEquals(1, hits1.get());
            assertEquals(1, hits2.get());
        }
        finally {
            s1.stop(0);
            s2.stop(0);
        }
    }

    @Test
    void testNodeDiscoveryUpdatesEndpointsAndTolerates403()
            throws Exception
    {
        HttpServer s1 = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        HttpServer s2 = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        s2.createContext("/", ex -> {
            ex.sendResponseHeaders(200, -1);
            ex.close();
        });
        s2.start();
        int port2 = s2.getAddress().getPort();

        s1.createContext("/_nodes/http", ex -> {
            sendJson(ex, 200, "{\"nodes\":{\"n2\":{\"http\":{\"publish_address\":\"127.0.0.1:" + port2 + "\"}}}}");
            ex.close();
        });
        s1.start();

        HttpServer forbiddenServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        forbiddenServer.createContext("/_nodes/http", ex -> {
            sendJson(ex, 403, "{\"error\":\"forbidden\"}");
            ex.close();
        });
        forbiddenServer.start();

        try {
            Configuration conf = Configuration.from(Map.of(
                    "endpoint", "http://127.0.0.1:" + s1.getAddress().getPort(),
                    "index", "idx",
                    "discovery", true
            ));
            try (ESClient client = ESClient.fromConfig(conf, true)) {
                assertEquals(List.of(URI.create("http://127.0.0.1:" + port2)), client.getEndpoints());
            }

            // AWS OpenSearch often restricts /_nodes/http -> should keep seed endpoint cleanly.
            String seedUrl = "http://127.0.0.1:" + forbiddenServer.getAddress().getPort();
            Configuration restrictedConf = Configuration.from(Map.of(
                    "endpoint", seedUrl,
                    "index", "idx",
                    "discovery", true
            ));
            try (ESClient client = ESClient.fromConfig(restrictedConf, true)) {
                assertEquals(List.of(URI.create(seedUrl)), client.getEndpoints());
            }

            // Empty nodes map should also keep the original seed endpoint.
            HttpServer emptyNodesServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            emptyNodesServer.createContext("/_nodes/http", ex -> {
                sendJson(ex, 200, "{\"nodes\":{}}");
                ex.close();
            });
            emptyNodesServer.start();
            try {
                String emptySeedUrl = "http://127.0.0.1:" + emptyNodesServer.getAddress().getPort();
                Configuration emptyConf = Configuration.from(Map.of(
                        "endpoint", emptySeedUrl,
                        "index", "idx",
                        "discovery", true
                ));
                try (ESClient client = ESClient.fromConfig(emptyConf, true)) {
                    assertEquals(List.of(URI.create(emptySeedUrl)), client.getEndpoints());
                }
            }
            finally {
                emptyNodesServer.stop(0);
            }
        }
        finally {
            s1.stop(0);
            s2.stop(0);
            forbiddenServer.stop(0);
        }
    }

    @Test
    void testPitOpenAndCloseForElasticsearchAndOpenSearch()
            throws Exception
    {
        List<String> esPaths = new CopyOnWriteArrayList<>();
        HttpServer esServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        esServer.createContext("/", ex -> {
            esPaths.add(ex.getRequestMethod() + " " + ex.getRequestURI().getRawPath());
            if ("POST".equals(ex.getRequestMethod()) && "/my_idx/_pit".equals(ex.getRequestURI().getRawPath())) {
                sendJson(ex, 200, "{\"id\":\"es-pit-id\"}");
            }
            else if ("DELETE".equals(ex.getRequestMethod()) && "/_pit".equals(ex.getRequestURI().getRawPath())) {
                sendJson(ex, 200, "{\"succeeded\":true}");
            }
            else {
                sendJson(ex, 404, "{}");
            }
            ex.close();
        });
        esServer.start();

        List<String> osPaths = new CopyOnWriteArrayList<>();
        HttpServer osServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        osServer.createContext("/", ex -> {
            osPaths.add(ex.getRequestMethod() + " " + ex.getRequestURI().getRawPath());
            if ("POST".equals(ex.getRequestMethod()) && "/my_idx/_pit".equals(ex.getRequestURI().getRawPath())) {
                sendJson(ex, 405, "{\"error\":\"method not allowed\"}");
            }
            else if ("POST".equals(ex.getRequestMethod()) && "/my_idx/_search/point_in_time".equals(ex.getRequestURI().getRawPath())) {
                sendJson(ex, 200, "{\"pit_id\":\"os-pit-id\"}");
            }
            else if ("DELETE".equals(ex.getRequestMethod()) && "/_search/point_in_time".equals(ex.getRequestURI().getRawPath())) {
                sendJson(ex, 200, "{\"pits\":[{\"pit_id\":\"os-pit-id\",\"successful\":true}]}");
            }
            else {
                sendJson(ex, 404, "{}");
            }
            ex.close();
        });
        osServer.start();

        try {
            Configuration esConf = Configuration.from(Map.of(
                    "endpoint", "http://127.0.0.1:" + esServer.getAddress().getPort(),
                    "index", "my_idx"));
            try (ESClient client = ESClient.fromConfig(esConf, false)) {
                ESClient.PitSession pit = client.openPit("my_idx", "1m");
                assertEquals("es-pit-id", pit.id());
                assertFalse(pit.openSearch());
                client.closePit(pit);
            }
            assertEquals(List.of("POST /my_idx/_pit", "DELETE /_pit"), esPaths);

            Configuration osConf = Configuration.from(Map.of(
                    "endpoint", "http://127.0.0.1:" + osServer.getAddress().getPort(),
                    "index", "my_idx"));
            try (ESClient client = ESClient.fromConfig(osConf, false)) {
                ESClient.PitSession pit = client.openPit("my_idx", "1m");
                assertEquals("os-pit-id", pit.id());
                assertTrue(pit.openSearch());
                client.closePit(pit);
            }
            assertEquals(List.of(
                    "POST /my_idx/_pit",
                    "POST /my_idx/_search/point_in_time",
                    "DELETE /_search/point_in_time"), osPaths);
        }
        finally {
            esServer.stop(0);
            osServer.stop(0);
        }
    }

    @Test
    void testHttpsTlsVerificationModes(@TempDir Path tempDir)
            throws Exception
    {
        Path keystorePath = tempDir.resolve("server.p12");
        Path pemCertPath = tempDir.resolve("ca.pem");
        generateSelfSignedCert(keystorePath, pemCertPath, "changeit");

        SSLContext serverSsl = loadServerSslContext(keystorePath, "changeit");
        HttpsServer httpsServer = HttpsServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        httpsServer.setHttpsConfigurator(new HttpsConfigurator(serverSsl));
        httpsServer.createContext("/", ex -> {
            ex.sendResponseHeaders(200, -1);
            ex.close();
        });
        httpsServer.start();

        try {
            String httpsUrl = "https://127.0.0.1:" + httpsServer.getAddress().getPort();

            // 1. Default sslVerify=true rejects untrusted self-signed certificate.
            Configuration strictConf = Configuration.from(Map.of("endpoint", httpsUrl, "index", "idx"));
            try (ESClient client = ESClient.fromConfig(strictConf, false)) {
                assertThrows(IOException.class, () -> client.checkIndexExists("idx"));
            }

            // 2. caCert PEM trusts the self-signed certificate with hostname verification enabled.
            Configuration pemConf = Configuration.from(Map.of(
                    "endpoint", httpsUrl,
                    "index", "idx",
                    "caCert", pemCertPath.toString()));
            try (ESClient client = ESClient.fromConfig(pemConf, false)) {
                client.checkIndexExists("idx");
            }

            // 3. truststorePath trusts the PKCS12 store.
            Configuration tsConf = Configuration.from(Map.of(
                    "endpoint", httpsUrl,
                    "index", "idx",
                    "truststorePath", keystorePath.toString(),
                    "truststorePassword", "changeit"));
            try (ESClient client = ESClient.fromConfig(tsConf, false)) {
                client.checkIndexExists("idx");
            }

            // 4. sslVerify=false disables verification.
            Configuration insecureConf = Configuration.from(Map.of(
                    "endpoint", httpsUrl,
                    "index", "idx",
                    "sslVerify", false));
            try (ESClient client = ESClient.fromConfig(insecureConf, false)) {
                client.checkIndexExists("idx");
            }

            // 5. Configuring both caCert and truststorePath fails fast.
            Configuration bothConf = Configuration.from(Map.of(
                    "endpoint", httpsUrl,
                    "index", "idx",
                    "caCert", pemCertPath.toString(),
                    "truststorePath", keystorePath.toString()));
            assertThrows(AddaxException.class, () -> ESClient.fromConfig(bothConf, false));
        }
        finally {
            httpsServer.stop(0);
        }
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
