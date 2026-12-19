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
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.util.Configuration;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509ExtendedTrustManager;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.Socket;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.SecureRandom;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

import static com.wgzhao.addax.core.spi.ErrorCode.CONFIG_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.ILLEGAL_VALUE;

/**
 * Lightweight, vendor-neutral HTTP REST client for writing to Elasticsearch (7.x/8.x/9.x)
 * and OpenSearch.
 *
 * <p>Uses JDK 17 {@link HttpClient} directly so the plugin works identically against both
 * Elasticsearch and OpenSearch without vendor-header locks or the unmaintained Jest client.
 */
public class ESClient
        implements AutoCloseable
{
    private static final Logger log = LoggerFactory.getLogger(ESClient.class);
    private static final String JSON_CONTENT_TYPE = "application/json; charset=UTF-8";
    private static final String NDJSON_CONTENT_TYPE = "application/x-ndjson; charset=UTF-8";
    private static final long DISCOVERY_INTERVAL_MINUTES = 5L;
    /** Headers refused by {@link HttpRequest.Builder#header(String, String)}. */
    private static final Set<String> RESTRICTED_HEADERS = Set.of(
            "connection", "content-length", "expect", "host", "upgrade");

    private final HttpClient httpClient;
    private final AtomicReference<List<URI>> endpoints;
    private final AtomicInteger nextEndpoint = new AtomicInteger(0);
    private final int readTimeoutMs;
    private final boolean compression;
    private final Map<String, String> defaultHeaders;
    private final String authHeaderValue;
    private final ScheduledExecutorService discoveryScheduler;

    private ESClient(
            List<URI> initialEndpoints,
            int connectTimeoutMs,
            int readTimeoutMs,
            boolean compression,
            boolean discovery,
            Map<String, String> defaultHeaders,
            String authHeaderValue,
            boolean sslVerify,
            String caCert,
            String truststorePath,
            String truststorePassword,
            String truststoreType)
    {
        this.endpoints = new AtomicReference<>(List.copyOf(initialEndpoints));
        this.readTimeoutMs = Math.max(readTimeoutMs, 1000);
        this.compression = compression;
        this.defaultHeaders = Map.copyOf(defaultHeaders);
        this.authHeaderValue = authHeaderValue;
        this.httpClient = buildHttpClient(
                initialEndpoints,
                Math.max(connectTimeoutMs, 1000),
                sslVerify,
                caCert,
                truststorePath,
                truststorePassword,
                truststoreType);

        if (discovery) {
            discoverNodes();
            this.discoveryScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "es-writer-node-discovery");
                t.setDaemon(true);
                return t;
            });
            this.discoveryScheduler.scheduleAtFixedRate(
                    this::discoverNodes,
                    DISCOVERY_INTERVAL_MINUTES,
                    DISCOVERY_INTERVAL_MINUTES,
                    TimeUnit.MINUTES);
        }
        else {
            this.discoveryScheduler = null;
        }
    }

    /** Creates an ESClient from plugin configuration, with node discovery controlled by config. */
    public static ESClient fromConfig(Configuration conf)
    {
        return fromConfig(conf, ESKey.isDiscovery(conf));
    }

    /** Creates an ESClient from plugin configuration, overriding whether background discovery runs. */
    public static ESClient fromConfig(Configuration conf, boolean enableDiscovery)
    {
        List<URI> parsedEndpoints = parseEndpoints(ESKey.getEndpoint(conf));
        Map<String, String> headers = normalizeHeaders(ESKey.getHeaders(conf));
        String authHeader = resolveAuthHeader(
                ESKey.getUsername(conf),
                ESKey.getPassword(conf),
                ESKey.getApiKey(conf),
                ESKey.getBearerToken(conf));

        log.info("creating elasticsearch/opensearch HTTP client for endpoint(s): {}", parsedEndpoints);
        return new ESClient(
                parsedEndpoints,
                ESKey.getConnectTimeout(conf),
                ESKey.getTimeout(conf),
                ESKey.isCompression(conf),
                enableDiscovery,
                headers,
                authHeader,
                ESKey.isSslVerify(conf),
                ESKey.getCaCert(conf),
                ESKey.getTruststorePath(conf),
                ESKey.getTruststorePassword(conf),
                ESKey.getTruststoreType(conf));
    }

    /**
     * Whether the index exists.
     *
     * <p>Only a 404 answers that question. Anything else (refused credentials, unreachable node,
     * proxy error) is raised so the caller does not try to create an unreachable index.
     */
    public boolean indicesExists(String indexName)
            throws IOException
    {
        EsResponse rst = send("HEAD", "/" + encodeIndexPath(indexName), null, null, null);
        if (rst.isSucceeded()) {
            return true;
        }
        if (rst.getStatusCode() == 404) {
            return false;
        }
        throw new IOException(String.format("cannot read index[%s]: code:%s, msg:%s",
                indexName, rst.getStatusCode(), rst.getErrorMessage()));
    }

    /** Deletes an existing index; skips cleanly when the index does not exist. */
    public boolean deleteIndex(String indexName)
            throws IOException
    {
        log.info("delete index {}", indexName);
        if (indicesExists(indexName)) {
            EsResponse rst = send("DELETE", "/" + encodeIndexPath(indexName), null, null, null);
            if (!rst.isSucceeded() && rst.getStatusCode() != 404) {
                log.warn("delete index [{}] failed: {}", indexName, rst.getErrorMessage());
                return false;
            }
            return true;
        }
        log.info("index cannot found, skip delete {}", indexName);
        return true;
    }

    /**
     * Creates the index with its settings and typeless mappings, or updates mappings on an
     * existing index via {@code PUT /{index}/_mapping}.
     */
    public boolean createIndex(String indexName, String mappings, String settings, boolean dynamic)
            throws IOException
    {
        String encodedIndex = encodeIndexPath(indexName);
        if (!indicesExists(indexName)) {
            log.info("create index {}", indexName);
            JSONObject body = new JSONObject();
            if (StringUtils.isNotBlank(settings)) {
                JSONObject settingsObj = JSON.parseObject(settings);
                if (settingsObj != null && !settingsObj.isEmpty()) {
                    body.put("settings", settingsObj);
                }
            }
            if (!dynamic && StringUtils.isNotBlank(mappings)) {
                JSONObject mappingsObj = JSON.parseObject(mappings);
                if (mappingsObj != null && !mappingsObj.isEmpty()) {
                    body.put("mappings", mappingsObj);
                }
            }
            EsResponse rst = send("PUT", "/" + encodedIndex, "master_timeout=5m", body.toJSONString(), JSON_CONTENT_TYPE);
            if (!rst.isSucceeded()) {
                if ("resource_already_exists_exception".equals(rst.getErrorType())) {
                    log.info("index [{}] already exists", indexName);
                    return true;
                }
                throw new IOException(String.format("cannot create index[%s]: %s", indexName, rst.getErrorMessage()));
            }
            log.info("create [{}] index success", indexName);
            return true;
        }

        if (dynamic) {
            log.info("index [{}] exists, the mappings of the job are ignored (dynamic)", indexName);
            return true;
        }

        log.info("put mappings for {} {}", indexName, mappings);
        EsResponse rst = send("PUT", "/" + encodedIndex + "/_mapping", "master_timeout=5m", mappings, JSON_CONTENT_TYPE);
        if (!rst.isSucceeded()) {
            if (rst.getStatus() == 400) {
                // Existing field mappings cannot be redefined; incompatible writes fail per document.
                log.warn("the mappings of index [{}] do not apply: {}", indexName, rst.getErrorMessage());
            }
            else {
                log.error("put mappings for index [{}] failed: {}", indexName, rst.getErrorMessage());
                return false;
            }
        }
        else {
            log.info("index [{}] put mappings success", indexName);
        }
        return true;
    }

    /**
     * Points {@code aliasName} at {@code indexName}. When {@code needClean} is true (exclusive mode),
     * removes the alias from all other indices in the same atomic {@code /_aliases} call.
     */
    public void alias(String indexName, String aliasName, boolean needClean)
            throws IOException
    {
        EsResponse getResp = send("GET", "/_alias/" + encodeIndexPath(aliasName), null, null, null);
        JSONArray actions = new JSONArray();
        if (getResp.isSucceeded()) {
            JSONObject existing = getResp.getJsonObject();
            if (existing != null) {
                for (String existingIndex : existing.keySet()) {
                    if (indexName.equals(existingIndex)) {
                        continue;
                    }
                    if (needClean) {
                        JSONObject removeDetail = new JSONObject();
                        removeDetail.put("index", existingIndex);
                        removeDetail.put("alias", aliasName);
                        JSONObject removeAction = new JSONObject();
                        removeAction.put("remove", removeDetail);
                        actions.add(removeAction);
                    }
                }
            }
        }
        else if (getResp.getStatusCode() != 404) {
            throw new IOException(String.format("cannot inspect alias[%s]: code:%d, msg:%s",
                    aliasName, getResp.getStatusCode(), getResp.getErrorMessage()));
        }

        JSONObject addDetail = new JSONObject();
        addDetail.put("index", indexName);
        addDetail.put("alias", aliasName);
        JSONObject addAction = new JSONObject();
        addAction.put("add", addDetail);
        actions.add(addAction);

        JSONObject payload = new JSONObject();
        payload.put("actions", actions);

        EsResponse rst = send("POST", "/_aliases", "master_timeout=5m", payload.toJSONString(), JSON_CONTENT_TYPE);
        if (!rst.isSucceeded()) {
            throw new IOException(String.format("cannot point alias[%s] at index[%s]: %s",
                    aliasName, indexName, rst.getErrorMessage()));
        }
    }

    /**
     * Sends one typeless NDJSON bulk request to {@code /{index}/_bulk}.
     *
     * <p>The caller handles partial-failure inspection and retry decisions.
     */
    public EsResponse bulkInsert(String indexName, String ndjsonBody)
            throws IOException
    {
        return send("POST", "/" + encodeIndexPath(indexName) + "/_bulk", null, ndjsonBody, NDJSON_CONTENT_TYPE);
    }

    /** Returns the currently active endpoint list (for diagnostics and testing). */
    List<URI> getEndpoints()
    {
        return endpoints.get();
    }

    @Override
    public void close()
    {
        if (discoveryScheduler != null) {
            discoveryScheduler.shutdownNow();
        }
    }

    // ------------------------------------------------------------------ HTTP transport

    private EsResponse send(String method, String path, String queryParams, String body, String contentType)
            throws IOException
    {
        List<URI> currentEndpoints = endpoints.get();
        int count = currentEndpoints.size();
        int startIdx = Math.floorMod(nextEndpoint.getAndIncrement(), count);

        byte[] bodyBytes = body == null || body.isEmpty() ? null : body.getBytes(StandardCharsets.UTF_8);
        boolean compressBody = compression && bodyBytes != null && bodyBytes.length > 0;
        byte[] wireBody = compressBody ? gzip(bodyBytes) : bodyBytes;

        IOException lastException = null;
        for (int attempt = 0; attempt < count; attempt++) {
            URI base = currentEndpoints.get((startIdx + attempt) % count);
            URI target = buildRequestUri(base, path, queryParams);

            HttpRequest.Builder reqBuilder = HttpRequest.newBuilder(target)
                    .timeout(Duration.ofMillis(readTimeoutMs))
                    .header("Accept", "application/json")
                    .header("Accept-Encoding", "gzip");

            if (contentType != null && wireBody != null) {
                reqBuilder.header("Content-Type", contentType);
            }
            if (compressBody) {
                reqBuilder.header("Content-Encoding", "gzip");
            }

            boolean hasAuthHeader = false;
            for (Map.Entry<String, String> entry : defaultHeaders.entrySet()) {
                if ("authorization".equalsIgnoreCase(entry.getKey())) {
                    hasAuthHeader = true;
                }
                reqBuilder.header(entry.getKey(), entry.getValue());
            }
            if (!hasAuthHeader && authHeaderValue != null) {
                reqBuilder.header("Authorization", authHeaderValue);
            }

            HttpRequest.BodyPublisher publisher = wireBody == null
                    ? HttpRequest.BodyPublishers.noBody()
                    : HttpRequest.BodyPublishers.ofByteArray(wireBody);
            reqBuilder.method(method, publisher);

            try {
                HttpResponse<InputStream> resp = httpClient.send(reqBuilder.build(), HttpResponse.BodyHandlers.ofInputStream());
                String responseBody = readResponseBody(resp);
                return new EsResponse(resp.statusCode(), responseBody);
            }
            catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException("interrupted during HTTP request to " + target, e);
            }
            catch (IOException e) {
                lastException = e;
                if (attempt + 1 < count) {
                    log.warn("request to {} failed ({}), failing over to next endpoint", target, e.toString());
                }
            }
        }
        throw lastException;
    }

    private void discoverNodes()
    {
        try {
            EsResponse resp = send("GET", "/_nodes/http", null, null, null);
            if (!resp.isSucceeded()) {
                log.warn("node discovery via /_nodes/http returned code={}, keeping current endpoints", resp.getStatusCode());
                return;
            }
            JSONObject root = resp.getJsonObject();
            if (root == null) {
                return;
            }
            JSONObject nodes = root.getJSONObject("nodes");
            if (nodes == null || nodes.isEmpty()) {
                return;
            }
            URI seed = endpoints.get().get(0);
            String scheme = seed.getScheme();
            String basePath = seed.getRawPath() == null ? "" : seed.getRawPath();
            List<URI> discovered = new ArrayList<>();
            for (String nodeId : nodes.keySet()) {
                JSONObject nodeObj = nodes.getJSONObject(nodeId);
                if (nodeObj == null) {
                    continue;
                }
                JSONObject httpObj = nodeObj.getJSONObject("http");
                if (httpObj == null) {
                    continue;
                }
                String publishAddr = httpObj.getString("publish_address");
                if (StringUtils.isBlank(publishAddr)) {
                    continue;
                }
                publishAddr = publishAddr.trim();
                int slashIdx = publishAddr.indexOf('/');
                if (slashIdx >= 0 && slashIdx + 1 < publishAddr.length()) {
                    publishAddr = publishAddr.substring(slashIdx + 1);
                }
                try {
                    URI nodeUri = normalizeEndpoint(scheme + "://" + publishAddr + basePath);
                    if (!discovered.contains(nodeUri)) {
                        discovered.add(nodeUri);
                    }
                }
                catch (Exception e) {
                    log.debug("skipping unparseable discovered address [{}]: {}", publishAddr, e.getMessage());
                }
            }
            if (!discovered.isEmpty()) {
                endpoints.set(List.copyOf(discovered));
                log.info("node discovery updated endpoints to {}", discovered);
            }
            else {
                log.warn("node discovery via /_nodes/http returned no usable addresses, keeping existing endpoints");
            }
        }
        catch (Exception e) {
            log.warn("node discovery failed, keeping existing endpoints: {}", e.getMessage());
        }
    }

    // ------------------------------------------------------------------ builders & helpers

    static List<URI> parseEndpoints(String rawEndpoints)
    {
        if (StringUtils.isBlank(rawEndpoints)) {
            throw AddaxException.asAddaxException(CONFIG_ERROR, "endpoint must not be empty");
        }
        List<URI> result = new ArrayList<>();
        for (String token : rawEndpoints.split(",")) {
            String trimmed = token.trim();
            if (!trimmed.isEmpty()) {
                result.add(normalizeEndpoint(trimmed));
            }
        }
        if (result.isEmpty()) {
            throw AddaxException.asAddaxException(CONFIG_ERROR, "endpoint must contain at least one valid URL");
        }
        return result;
    }

    private static URI normalizeEndpoint(String raw)
    {
        String withScheme = raw.contains("://") ? raw : "http://" + raw;
        URI uri;
        try {
            uri = new URI(withScheme);
        }
        catch (URISyntaxException e) {
            throw AddaxException.asAddaxException(ILLEGAL_VALUE,
                    String.format("Invalid endpoint URI [%s]: %s", raw, e.getMessage()));
        }
        if (uri.getRawUserInfo() != null) {
            throw AddaxException.asAddaxException(CONFIG_ERROR,
                    String.format("Endpoint [%s] must not contain embedded credentials (userinfo); configure [username]/[password] (or [accessId]/[accessKey]) instead",
                            redactUserInfo(uri)));
        }
        if (uri.getHost() == null || (!"http".equalsIgnoreCase(uri.getScheme()) && !"https".equalsIgnoreCase(uri.getScheme()))) {
            throw AddaxException.asAddaxException(ILLEGAL_VALUE,
                    String.format("Endpoint must be an absolute http(s) URL, but got [%s]", raw));
        }
        String path = uri.getRawPath();
        if (path != null && path.endsWith("/")) {
            while (path.endsWith("/")) {
                path = path.substring(0, path.length() - 1);
            }
            try {
                uri = new URI(uri.getScheme(), uri.getRawAuthority(), path, null, null);
            }
            catch (URISyntaxException e) {
                throw AddaxException.asAddaxException(ILLEGAL_VALUE,
                        String.format("Invalid endpoint URI [%s]: %s", raw, e.getMessage()));
            }
        }
        return uri;
    }

    private static String redactUserInfo(URI uri)
    {
        StringBuilder sb = new StringBuilder();
        if (uri.getScheme() != null) {
            sb.append(uri.getScheme()).append("://");
        }
        sb.append("***@");
        if (uri.getHost() != null) {
            sb.append(uri.getHost());
        }
        if (uri.getPort() >= 0) {
            sb.append(':').append(uri.getPort());
        }
        if (uri.getRawPath() != null) {
            sb.append(uri.getRawPath());
        }
        return sb.toString();
    }

    private static URI buildRequestUri(URI base, String path, String queryParams)
    {
        String basePath = base.getRawPath() == null ? "" : base.getRawPath();
        String normalizedPath = path.startsWith("/") ? path : "/" + path;
        String fullPath = basePath + normalizedPath;
        StringBuilder sb = new StringBuilder();
        sb.append(base.getScheme()).append("://").append(base.getRawAuthority()).append(fullPath);
        if (StringUtils.isNotEmpty(queryParams)) {
            sb.append('?').append(queryParams);
        }
        return URI.create(sb.toString());
    }

    static String encodeIndexPath(String indexName)
    {
        return URLEncoder.encode(indexName, StandardCharsets.UTF_8).replace("+", "%20");
    }

    private static Map<String, String> normalizeHeaders(Map<String, Object> rawHeaders)
    {
        Map<String, String> result = new LinkedHashMap<>();
        if (rawHeaders == null) {
            return result;
        }
        for (Map.Entry<String, Object> entry : rawHeaders.entrySet()) {
            String key = entry.getKey();
            if (StringUtils.isBlank(key)) {
                continue;
            }
            if (RESTRICTED_HEADERS.contains(key.toLowerCase(Locale.ROOT))) {
                throw AddaxException.asAddaxException(ILLEGAL_VALUE,
                        String.format("The header [%s] cannot be set by the HTTP client, remove it from [headers]", key));
            }
            result.put(key, entry.getValue() == null ? "" : String.valueOf(entry.getValue()));
        }
        return result;
    }

    static String resolveAuthHeader(String username, String password, String apiKey, String bearerToken)
    {
        boolean hasUser = StringUtils.isNotEmpty(username);
        boolean hasPass = StringUtils.isNotEmpty(password);
        if (hasUser != hasPass) {
            throw AddaxException.asAddaxException(CONFIG_ERROR,
                    "Both username/password (or accessId/accessKey) must be configured together");
        }
        boolean hasBasic = hasUser && hasPass;
        boolean hasApiKey = StringUtils.isNotBlank(apiKey);
        boolean hasBearer = StringUtils.isNotBlank(bearerToken);

        int configuredCount = (hasBasic ? 1 : 0) + (hasApiKey ? 1 : 0) + (hasBearer ? 1 : 0);
        if (configuredCount > 1) {
            throw AddaxException.asAddaxException(CONFIG_ERROR,
                    "Configure only one authentication method: username/password (or accessId/accessKey), apiKey, or bearerToken/token");
        }
        if (hasBasic) {
            String token = Base64.getEncoder()
                    .encodeToString((username + ":" + password).getBytes(StandardCharsets.UTF_8));
            return "Basic " + token;
        }
        if (hasApiKey) {
            String trimmed = apiKey.trim();
            // Raw "id:api_key" contains ':'; base64-encoded API keys never do.
            String encoded = trimmed.contains(":")
                    ? Base64.getEncoder().encodeToString(trimmed.getBytes(StandardCharsets.UTF_8))
                    : trimmed;
            return "ApiKey " + encoded;
        }
        if (hasBearer) {
            return "Bearer " + bearerToken.trim();
        }
        return null;
    }

    private static HttpClient buildHttpClient(
            List<URI> endpoints,
            int connectTimeoutMs,
            boolean sslVerify,
            String caCert,
            String truststorePath,
            String truststorePassword,
            String truststoreType)
    {
        // HTTP/1.1 avoids h2c upgrade headers that some ES/OpenSearch proxies reject.
        HttpClient.Builder builder = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofMillis(connectTimeoutMs));

        boolean hasCaCert = StringUtils.isNotBlank(caCert);
        boolean hasTruststore = StringUtils.isNotBlank(truststorePath);
        if (hasCaCert && hasTruststore) {
            throw AddaxException.asAddaxException(CONFIG_ERROR,
                    "Configure either caCert or truststorePath, not both");
        }

        boolean anyHttps = endpoints.stream().anyMatch(u -> "https".equalsIgnoreCase(u.getScheme()));
        if (!sslVerify) {
            if (anyHttps) {
                try {
                    SSLParameters sslParameters = new SSLParameters();
                    sslParameters.setEndpointIdentificationAlgorithm("");
                    builder.sslContext(createInsecureSslContext()).sslParameters(sslParameters);
                    log.warn("TLS certificate and hostname verification are disabled (sslVerify=false)");
                }
                catch (GeneralSecurityException e) {
                    throw AddaxException.asAddaxException(CONFIG_ERROR,
                            "Failed to initialize insecure SSL context: " + e.getMessage(), e);
                }
            }
        }
        else if (hasCaCert) {
            builder.sslContext(createSslContextFromPem(caCert));
        }
        else if (hasTruststore) {
            builder.sslContext(createSslContextFromTruststore(truststorePath, truststorePassword, truststoreType));
        }

        return builder.build();
    }

    private static SSLContext createSslContextFromPem(String caCertPath)
    {
        try (InputStream is = Files.newInputStream(Path.of(caCertPath))) {
            CertificateFactory cf = CertificateFactory.getInstance("X.509");
            Collection<? extends Certificate> certs = cf.generateCertificates(is);
            if (certs.isEmpty()) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        String.format("No X.509 certificates found in caCert [%s]", caCertPath));
            }
            KeyStore ks = KeyStore.getInstance(KeyStore.getDefaultType());
            ks.load(null, null);
            int idx = 0;
            for (Certificate cert : certs) {
                ks.setCertificateEntry("ca-" + (idx++), cert);
            }
            TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            tmf.init(ks);
            SSLContext sslContext = SSLContext.getInstance("TLS");
            sslContext.init(null, tmf.getTrustManagers(), new SecureRandom());
            return sslContext;
        }
        catch (AddaxException e) {
            throw e;
        }
        catch (IOException | GeneralSecurityException e) {
            throw AddaxException.asAddaxException(CONFIG_ERROR,
                    String.format("Failed to load caCert [%s]: %s", caCertPath, e.getMessage()), e);
        }
    }

    private static SSLContext createSslContextFromTruststore(String path, String password, String type)
    {
        String storeType = StringUtils.isNotBlank(type)
                ? type
                : (path.toLowerCase(Locale.ROOT).endsWith(".p12") || path.toLowerCase(Locale.ROOT).endsWith(".pfx")
                        ? "PKCS12"
                        : KeyStore.getDefaultType());
        try (InputStream is = Files.newInputStream(Path.of(path))) {
            KeyStore ks = KeyStore.getInstance(storeType);
            char[] pwd = StringUtils.isEmpty(password) ? null : password.toCharArray();
            ks.load(is, pwd);
            TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            tmf.init(ks);
            SSLContext sslContext = SSLContext.getInstance("TLS");
            sslContext.init(null, tmf.getTrustManagers(), new SecureRandom());
            return sslContext;
        }
        catch (IOException | GeneralSecurityException e) {
            throw AddaxException.asAddaxException(CONFIG_ERROR,
                    String.format("Failed to load truststore [%s]: %s", path, e.getMessage()), e);
        }
    }

    private static SSLContext createInsecureSslContext()
            throws GeneralSecurityException
    {
        SSLContext sslContext = SSLContext.getInstance("TLS");
        sslContext.init(null, new TrustManager[] {new InsecureTrustManager()}, new SecureRandom());
        return sslContext;
    }

    private static byte[] gzip(byte[] data)
            throws IOException
    {
        ByteArrayOutputStream baos = new ByteArrayOutputStream(data.length);
        try (GZIPOutputStream gzos = new GZIPOutputStream(baos)) {
            gzos.write(data);
        }
        return baos.toByteArray();
    }

    private static String readResponseBody(HttpResponse<InputStream> response)
            throws IOException
    {
        boolean isGzip = response.headers()
                .allValues("Content-Encoding")
                .stream()
                .anyMatch(v -> v.toLowerCase(Locale.ROOT).contains("gzip"));

        try (InputStream raw = response.body()) {
            if (raw == null) {
                return "";
            }
            if (!isGzip) {
                return new String(raw.readAllBytes(), StandardCharsets.UTF_8);
            }
            byte[] compressed = raw.readAllBytes();
            if (compressed.length == 0) {
                return "";
            }
            try (GZIPInputStream gzis = new GZIPInputStream(new ByteArrayInputStream(compressed))) {
                return new String(gzis.readAllBytes(), StandardCharsets.UTF_8);
            }
        }
    }

    /** TrustManager used only when the user explicitly opts out of TLS verification via {@code sslVerify=false}. */
    private static final class InsecureTrustManager
            extends X509ExtendedTrustManager
    {
        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType, Socket socket)
        {
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType, Socket socket)
        {
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType, SSLEngine engine)
        {
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType, SSLEngine engine)
        {
        }

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType)
        {
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType)
        {
        }

        @Override
        public X509Certificate[] getAcceptedIssuers()
        {
            return new X509Certificate[0];
        }
    }
}
