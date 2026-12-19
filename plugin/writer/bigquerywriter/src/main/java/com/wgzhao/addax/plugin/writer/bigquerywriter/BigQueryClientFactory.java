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
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

import static com.wgzhao.addax.core.spi.ErrorCode.CONFIG_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.LOGIN_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.REQUIRED_VALUE;

/**
 * Builds {@link BigQuery} clients and {@link JobId} instances for BigQueryWriter.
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
        String projectId = conf.getNecessaryValue(BigQueryWriterKey.PROJECT_ID, REQUIRED_VALUE);
        String location = conf.getString(BigQueryWriterKey.LOCATION);
        String endpoint = conf.getString(BigQueryWriterKey.ENDPOINT);

        BigQueryOptions.Builder builder = BigQueryOptions.newBuilder()
                .setProjectId(projectId)
                .setCredentials(resolveCredentials(conf, endpoint));

        if (StringUtils.isNotBlank(location)) {
            builder.setLocation(location.trim());
        }
        if (StringUtils.isNotBlank(endpoint)) {
            builder.setHost(endpoint.trim());
        }
        return builder.build().getService();
    }

    /**
     * Build a random {@link JobId} bound to the configured project and optional location.
     *
     * @param conf plugin configuration
     * @return job identifier
     */
    public static JobId buildJobId(Configuration conf)
    {
        String projectId = conf.getNecessaryValue(BigQueryWriterKey.PROJECT_ID, REQUIRED_VALUE);
        String location = conf.getString(BigQueryWriterKey.LOCATION);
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
        String credentialsFile = conf.getString(BigQueryWriterKey.CREDENTIALS_FILE);
        String credentialsJson = conf.getString(BigQueryWriterKey.CREDENTIALS_JSON);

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
