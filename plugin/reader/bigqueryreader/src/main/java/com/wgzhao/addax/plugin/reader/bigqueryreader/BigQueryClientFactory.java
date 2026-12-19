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

import com.google.api.client.http.GenericUrl;
import com.google.auth.Credentials;
import com.google.auth.oauth2.GoogleCredentials;
import com.google.auth.oauth2.ServiceAccountCredentials;
import com.google.cloud.NoCredentials;
import com.google.cloud.bigquery.BigQuery;
import com.google.cloud.bigquery.BigQueryOptions;
import com.google.cloud.bigquery.JobId;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.util.Configuration;
import org.apache.commons.lang3.StringUtils;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Locale;

import static com.wgzhao.addax.core.spi.ErrorCode.CONFIG_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.LOGIN_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.REQUIRED_VALUE;

/**
 * Builds {@link BigQuery} clients and {@link JobId} instances from plugin configuration.
 */
public final class BigQueryClientFactory
{
    private BigQueryClientFactory()
    {
    }

    /**
     * Create a configured {@link BigQuery} client.
     *
     * @param conf plugin configuration
     * @return initialized BigQuery service client
     */
    public static BigQuery createClient(Configuration conf)
    {
        String projectId = conf.getNecessaryValue(BigQueryKey.PROJECT_ID, REQUIRED_VALUE);
        String location = conf.getString(BigQueryKey.LOCATION);
        String endpoint = normalizeEndpoint(conf.getString(BigQueryKey.ENDPOINT));

        BigQueryOptions.Builder builder = BigQueryOptions.newBuilder()
                .setProjectId(projectId)
                .setCredentials(resolveCredentials(conf, endpoint));

        if (StringUtils.isNotBlank(location)) {
            builder.setLocation(location.trim());
        }
        if (endpoint != null) {
            builder.setHost(endpoint);
        }
        return builder.build().getService();
    }

    /**
     * Normalize and validate an optional BigQuery endpoint URL.
     * Prepends {@code http://} when no scheme is provided and verifies scheme, host, and port.
     *
     * @param rawEndpoint raw endpoint string from configuration
     * @return normalized endpoint URL, or {@code null} when blank
     */
    static String normalizeEndpoint(String rawEndpoint)
    {
        if (StringUtils.isBlank(rawEndpoint)) {
            return null;
        }
        String trimmed = rawEndpoint.trim();
        String candidate = trimmed.contains("://") ? trimmed : "http://" + trimmed;
        URI uri;
        try {
            uri = URI.create(candidate);
        }
        catch (IllegalArgumentException e) {
            throw AddaxException.asAddaxException(CONFIG_ERROR,
                    "Invalid BigQuery endpoint '" + rawEndpoint + "': " + e.getMessage(), e);
        }
        String scheme = uri.getScheme();
        if (scheme == null
                || (!"http".equals(scheme.toLowerCase(Locale.ROOT))
                && !"https".equals(scheme.toLowerCase(Locale.ROOT)))) {
            throw AddaxException.asAddaxException(CONFIG_ERROR,
                    "Invalid BigQuery endpoint '" + rawEndpoint + "': scheme must be http or https.");
        }
        if (StringUtils.isBlank(uri.getHost())) {
            throw AddaxException.asAddaxException(CONFIG_ERROR,
                    "Invalid BigQuery endpoint '" + rawEndpoint + "': host must not be empty.");
        }
        int port = uri.getPort();
        if (port != -1 && (port < 1 || port > 65535)) {
            throw AddaxException.asAddaxException(CONFIG_ERROR,
                    "Invalid BigQuery endpoint '" + rawEndpoint + "': port must be between 1 and 65535.");
        }
        try {
            new GenericUrl(candidate);
        }
        catch (IllegalArgumentException e) {
            throw AddaxException.asAddaxException(CONFIG_ERROR,
                    "Invalid BigQuery endpoint '" + rawEndpoint + "': " + e.getMessage(), e);
        }
        return candidate;
    }

    /**
     * Build a random {@link JobId} bound to the configured project and optional location.
     *
     * @param conf plugin configuration
     * @return job identifier
     */
    public static JobId buildJobId(Configuration conf)
    {
        String projectId = conf.getNecessaryValue(BigQueryKey.PROJECT_ID, REQUIRED_VALUE);
        String location = conf.getString(BigQueryKey.LOCATION);
        JobId.Builder builder = JobId.newBuilder()
                .setProject(projectId)
                .setRandomJob();
        if (StringUtils.isNotBlank(location)) {
            builder.setLocation(location.trim());
        }
        return builder.build();
    }

    static Credentials resolveCredentials(Configuration conf, String endpoint)
    {
        String credentialsFile = conf.getString(BigQueryKey.CREDENTIALS_FILE);
        String credentialsJson = conf.getString(BigQueryKey.CREDENTIALS_JSON);

        if (StringUtils.isNotBlank(credentialsFile) && StringUtils.isNotBlank(credentialsJson)) {
            throw AddaxException.asAddaxException(CONFIG_ERROR,
                    "Specify either 'credentialsFile' or 'credentialsJson', not both.");
        }

        try {
            if (StringUtils.isNotBlank(credentialsFile)) {
                try (InputStream in = Files.newInputStream(Path.of(credentialsFile.trim()))) {
                    return ServiceAccountCredentials.fromStream(in);
                }
            }
            if (StringUtils.isNotBlank(credentialsJson)) {
                try (InputStream in = new ByteArrayInputStream(
                        credentialsJson.trim().getBytes(StandardCharsets.UTF_8))) {
                    return ServiceAccountCredentials.fromStream(in);
                }
            }
            if (StringUtils.isNotBlank(endpoint)) {
                return NoCredentials.getInstance();
            }
            return GoogleCredentials.getApplicationDefault();
        }
        catch (IOException e) {
            throw AddaxException.asAddaxException(LOGIN_ERROR,
                    "Failed to load BigQuery credentials: " + e.getMessage(), e);
        }
    }
}
