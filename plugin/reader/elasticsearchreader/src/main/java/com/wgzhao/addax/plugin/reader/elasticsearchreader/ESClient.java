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

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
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
 * Lightweight, vendor-neutral HTTP REST client for Elasticsearch (7.x/8.x/9.x) and OpenSearch.
 *
 * <p>Uses JDK 17 {@link HttpClient} directly so the plugin avoids vendor-locked clients that
 * reject OpenSearch (e.g. {@code X-Elastic-Product} checks) and drops the unmaintained Jest stack.
 */
public class ESClient
        implements AutoCloseable
{
    private static final Logger log = LoggerFactory.getLogger(ESClient.class);
    private static final String JSON_CONTENT_TYPE = "application/json; charset=UTF-8";
    private static final long DISCOVERY_INTERVAL_MINUTES = 5L;
    /** Headers refused by {@link HttpRequest.Builder#header(String, String)}. */
    private static final Set<String> RESTRICTED_HEADERS = Set.of(
            "connection", "content-length", "expect", "host", "upgrade");

    /** Active Point-in-Time handle; tracks whether the cluster uses OpenSearch's PIT endpoints. */
    public record PitSession(String id, boolean openSearch)
    {
    }

    private final HttpClient httpClient;
    private final AtomicReference<List<URI>> endpoints;
    private final AtomicInteger nextEndpoint = new AtomicInteger(0);
    private final int readTimeoutMs;
    private final boolean compression;
    private final Map<String, String> defaultHeaders;
    private final String authHeaderValue;
    private final ScheduledExecutorService discoveryScheduler;
    /** Cached after the first successful OpenSearch PIT probe to skip redundant /_pit calls. */
    private volatile boolean preferOpenSearchPit;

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
                Thread t = new Thread(r, "es-reader-node-discovery");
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
     * Fails unless the index can be read.
     *
     * <p>Only a 404 means the index is missing. Everything else (the cluster refuses the
     * credentials, a proxy answers instead of elasticsearch, the node is unreachable) is
     * reported as it came back.
     */
    public void checkIndexExists(String indexName)
            throws IOException
    {
        EsResponse rst = send("HEAD", "/" + encodeIndexPath(indexName), null, null, null, null);
        if (rst.isSucceeded()) {
            return;
        }
        if (rst.getStatusCode() == 404) {
            throw new IOException(String.format("index[%s] not exist", indexName));
        }
        throw new IOException(String.format("cannot read index[%s]: code:%s, msg:%s",
                indexName, rst.getStatusCode(), rst.getErrorMessage()));
    }

    /** Executes a search request against {@code /{index}/_search}. */
    public EsResponse search(String query,
            SearchType searchType,
            String index,
            String scroll,
            Map<String, Object> headers,
            List<String> columns)
            throws IOException
    {
        String body = StringUtils.isBlank(query) ? "{}" : query;
        log.debug("es search index={}, query={}", index, body);
        String queryParams = buildSearchQueryParams(searchType, scroll, columns);
        Map<String, String> extraHeaders = headers == null || headers.isEmpty() ? null : normalizeHeaders(headers);
        return send("POST", "/" + encodeIndexPath(index) + "/_search", queryParams, body, JSON_CONTENT_TYPE, extraHeaders);
    }

    /** Fetches the next page of an active scroll cursor. */
    public EsResponse scroll(String scrollId, String scroll)
            throws IOException
    {
        JsonObject payload = new JsonObject();
        payload.addProperty("scroll", scroll);
        payload.addProperty("scroll_id", scrollId);
        return send("POST", "/_search/scroll", null, payload.toString(), JSON_CONTENT_TYPE, null);
    }

    /** Releases a scroll cursor on the cluster; errors are logged and ignored. */
    public void clearScroll(String scrollId)
    {
        if (StringUtils.isBlank(scrollId)) {
            return;
        }
        JsonObject payload = new JsonObject();
        JsonArray ids = new JsonArray();
        ids.add(scrollId);
        payload.add("scroll_id", ids);
        try {
            EsResponse rst = send("DELETE", "/_search/scroll", null, payload.toString(), JSON_CONTENT_TYPE, null);
            if (!rst.isSucceeded() && rst.getStatusCode() != 404) {
                log.warn("clear scroll failed, code={}, error={}", rst.getStatusCode(), rst.getErrorMessage());
            }
        }
        catch (Exception e) {
            log.warn("failed to clear scroll[{}]: {}", scrollId, e.getMessage());
        }
    }

    /**
     * Opens a Point-in-Time (PIT) context, supporting both Elasticsearch ({@code /{index}/_pit})
     * and OpenSearch ({@code /{index}/_search/point_in_time}).
     */
    public PitSession openPit(String index, String keepAlive)
            throws IOException
    {
        String encodedIndex = encodeIndexPath(index);
        String queryParams = "keep_alive=" + encodeQueryValue(keepAlive);

        if (preferOpenSearchPit) {
            EsResponse osResp = send("POST", "/" + encodedIndex + "/_search/point_in_time", queryParams, "", JSON_CONTENT_TYPE, null, false);
            PitSession osPit = extractOpenSearchPit(osResp);
            if (osPit != null) {
                return osPit;
            }
            if (isPitEndpointUnsupported(osResp.getStatusCode())) {
                EsResponse esResp = send("POST", "/" + encodedIndex + "/_pit", queryParams, "", JSON_CONTENT_TYPE, null, false);
                PitSession esPit = extractElasticsearchPit(esResp);
                if (esPit != null) {
                    preferOpenSearchPit = false;
                    return esPit;
                }
                throw new IOException(String.format(
                        "failed to open PIT for index[%s]: opensearch /_search/point_in_time returned code=%d (%s); elasticsearch /_pit returned code=%d (%s)",
                        index, osResp.getStatusCode(), osResp.getErrorMessage(), esResp.getStatusCode(), esResp.getErrorMessage()));
            }
            throw new IOException(String.format("failed to open PIT for index[%s]: code=%d, msg=%s",
                    index, osResp.getStatusCode(), osResp.getErrorMessage()));
        }

        // Probe silently at DEBUG so OpenSearch clusters do not emit misleading WARN noise on /_pit.
        EsResponse esResp = send("POST", "/" + encodedIndex + "/_pit", queryParams, "", JSON_CONTENT_TYPE, null, false);
        PitSession esPit = extractElasticsearchPit(esResp);
        if (esPit != null) {
            return esPit;
        }

        if (isPitEndpointUnsupported(esResp.getStatusCode())) {
            EsResponse osResp = send("POST", "/" + encodedIndex + "/_search/point_in_time", queryParams, "", JSON_CONTENT_TYPE, null, false);
            PitSession osPit = extractOpenSearchPit(osResp);
            if (osPit != null) {
                preferOpenSearchPit = true;
                return osPit;
            }
            throw new IOException(String.format(
                    "failed to open PIT for index[%s]: elasticsearch /_pit returned code=%d (%s); opensearch /_search/point_in_time returned code=%d (%s)",
                    index, esResp.getStatusCode(), esResp.getErrorMessage(), osResp.getStatusCode(), osResp.getErrorMessage()));
        }

        throw new IOException(String.format("failed to open PIT for index[%s]: code=%d, msg=%s",
                index, esResp.getStatusCode(), esResp.getErrorMessage()));
    }

    private static PitSession extractElasticsearchPit(EsResponse resp)
    {
        if (!resp.isSucceeded()) {
            return null;
        }
        JsonObject obj = resp.getJsonObject();
        if (obj != null && obj.has("id") && !obj.get("id").isJsonNull()) {
            return new PitSession(obj.get("id").getAsString(), false);
        }
        return null;
    }

    private static PitSession extractOpenSearchPit(EsResponse resp)
    {
        if (!resp.isSucceeded()) {
            return null;
        }
        JsonObject obj = resp.getJsonObject();
        if (obj != null && obj.has("pit_id") && !obj.get("pit_id").isJsonNull()) {
            return new PitSession(obj.get("pit_id").getAsString(), true);
        }
        return null;
    }

    private static boolean isPitEndpointUnsupported(int statusCode)
    {
        return statusCode == 400 || statusCode == 404 || statusCode == 405;
    }

    /** Executes a PIT search against {@code /_search} (index is carried inside the PIT context). */
    public EsResponse searchWithPit(String query,
            SearchType searchType,
            Map<String, Object> headers,
            List<String> columns)
            throws IOException
    {
        String queryParams = buildSearchQueryParams(searchType, null, columns);
        Map<String, String> extraHeaders = headers == null || headers.isEmpty() ? null : normalizeHeaders(headers);
        return send("POST", "/_search", queryParams, query, JSON_CONTENT_TYPE, extraHeaders);
    }

    /** Closes an open PIT context on either Elasticsearch or OpenSearch. */
    public void closePit(PitSession pit)
    {
        if (pit == null || StringUtils.isBlank(pit.id())) {
            return;
        }
        try {
            EsResponse rst;
            if (pit.openSearch()) {
                JsonObject payload = new JsonObject();
                JsonArray ids = new JsonArray();
                ids.add(pit.id());
                payload.add("pit_id", ids);
                rst = send("DELETE", "/_search/point_in_time", null, payload.toString(), JSON_CONTENT_TYPE, null);
            }
            else {
                JsonObject payload = new JsonObject();
                payload.addProperty("id", pit.id());
                rst = send("DELETE", "/_pit", null, payload.toString(), JSON_CONTENT_TYPE, null);
            }
            if (!rst.isSucceeded() && rst.getStatusCode() != 404) {
                log.warn("close PIT failed, code={}, error={}", rst.getStatusCode(), rst.getErrorMessage());
            }
        }
        catch (Exception e) {
            log.warn("failed to close PIT[{}]: {}", pit.id(), e.getMessage());
        }
    }

    @Override
    public void close()
    {
        if (discoveryScheduler != null) {
            discoveryScheduler.shutdownNow();
        }
    }

    // ------------------------------------------------------------------ HTTP transport

    private EsResponse send(String method,
            String path,
            String queryParams,
            String body,
            String contentType,
            Map<String, String> extraHeaders)
            throws IOException
    {
        return send(method, path, queryParams, body, contentType, extraHeaders, true);
    }

    private EsResponse send(String method,
            String path,
            String queryParams,
            String body,
            String contentType,
            Map<String, String> extraHeaders,
            boolean logNon2xxAsWarn)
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

            // Apply configured headers; extraHeaders override defaultHeaders on key match.
            Map<String, String> mergedHeaders = new LinkedHashMap<>(defaultHeaders);
            if (extraHeaders != null) {
                mergedHeaders.putAll(extraHeaders);
            }
            boolean hasAuthHeader = false;
            for (Map.Entry<String, String> entry : mergedHeaders.entrySet()) {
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
                EsResponse result = new EsResponse(resp.statusCode(), responseBody);
                if (!result.isSucceeded()) {
                    if (logNon2xxAsWarn) {
                        log.warn("ES request {} {} failed, code={}, error={}", method, target, result.getStatusCode(), result.getErrorMessage());
                    }
                    else {
                        log.debug("ES probe {} {} returned code={}, error={}", method, target, result.getStatusCode(), result.getErrorMessage());
                    }
                }
                return result;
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
            EsResponse resp = send("GET", "/_nodes/http", null, null, null, null);
            if (!resp.isSucceeded()) {
                log.warn("node discovery via /_nodes/http returned code={}, keeping current endpoints", resp.getStatusCode());
                return;
            }
            JsonObject root = resp.getJsonObject();
            if (root == null || !root.has("nodes") || !root.get("nodes").isJsonObject()) {
                return;
            }
            URI seed = endpoints.get().get(0);
            String scheme = seed.getScheme();
            String basePath = seed.getRawPath() == null ? "" : seed.getRawPath();
            List<URI> discovered = new ArrayList<>();
            JsonObject nodes = root.getAsJsonObject("nodes");
            for (Map.Entry<String, JsonElement> entry : nodes.entrySet()) {
                if (!entry.getValue().isJsonObject()) {
                    continue;
                }
                JsonObject nodeObj = entry.getValue().getAsJsonObject();
                JsonElement httpEl = nodeObj.get("http");
                if (httpEl == null || !httpEl.isJsonObject()) {
                    continue;
                }
                JsonElement addrEl = httpEl.getAsJsonObject().get("publish_address");
                if (addrEl == null || addrEl.isJsonNull()) {
                    continue;
                }
                String publishAddr = addrEl.getAsString().trim();
                if (publishAddr.isEmpty()) {
                    continue;
                }
                // publish_address may be "host/ip:port" or "ip:port" or "[::1]:port"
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

    private static String buildSearchQueryParams(SearchType searchType, String scroll, List<String> columns)
    {
        List<String> params = new ArrayList<>();
        if (searchType != null) {
            params.add("search_type=" + encodeQueryValue(searchType.getValue()));
        }
        if (columns != null && !columns.isEmpty()) {
            // Use _source_includes (plural); Jest 6 sent _source_include which was removed in ES 8.0.
            StringBuilder includes = new StringBuilder();
            for (int i = 0; i < columns.size(); i++) {
                if (i > 0) {
                    includes.append(',');
                }
                includes.append(encodeQueryValue(columns.get(i)));
            }
            params.add("_source_includes=" + includes);
        }
        if (StringUtils.isNotBlank(scroll)) {
            params.add("scroll=" + encodeQueryValue(scroll));
        }
        return String.join("&", params);
    }

    private static List<URI> parseEndpoints(String rawEndpoints)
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

    /**
     * Encodes an index path segment while preserving characters meaningful to Elasticsearch and
     * OpenSearch index expressions ({@code ,} multi-index, {@code *} wildcards, {@code :} CCS).
     */
    private static String encodeIndexPath(String indexName)
    {
        String encoded = URLEncoder.encode(indexName, StandardCharsets.UTF_8);
        return encoded
                .replace("+", "%20")
                .replace("%2C", ",")
                .replace("%2A", "*")
                .replace("%3A", ":");
    }

    private static String encodeQueryValue(String value)
    {
        return URLEncoder.encode(value, StandardCharsets.UTF_8).replace("+", "%20");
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

    private static String resolveAuthHeader(String username,
            String password,
            String apiKey,
            String bearerToken)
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
            try (GZIPInputStream gzis = new GZIPInputStream(new java.io.ByteArrayInputStream(compressed))) {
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
