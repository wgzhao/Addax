/*
 *  Licensed to the Apache Software Foundation (ASF) under one
 *  or more contributor license agreements.  See the NOTICE file
 *  distributed with this work for additional information
 *  regarding copyright ownership.  The ASF licenses this file
 *  to you under the Apache License, Version 2.0 (the
 *  "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied.  See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 */

package com.wgzhao.addax.plugin.reader.deltalakereader;

import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.util.Configuration;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.security.UserGroupInformation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoField;
import java.util.Map;

import static com.wgzhao.addax.core.base.Key.HDFS_SITE_PATH;
import static com.wgzhao.addax.core.base.Key.KERBEROS_KEYTAB_FILE_PATH;
import static com.wgzhao.addax.core.base.Key.KERBEROS_PRINCIPAL;
import static com.wgzhao.addax.core.spi.ErrorCode.CONFIG_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.LOGIN_ERROR;

/** Helper utilities for Delta Lake reader configuration and Engine creation. */
public final class DeltaLakeHelper
{
    private static final Logger LOG = LoggerFactory.getLogger(DeltaLakeHelper.class);
    private static final DateTimeFormatter SPACE_DATETIME_FORMATTER = new DateTimeFormatterBuilder()
            .appendPattern("yyyy-MM-dd HH:mm:ss")
            .optionalStart()
            .appendFraction(ChronoField.NANO_OF_SECOND, 1, 9, true)
            .optionalEnd()
            .toFormatter();

    private DeltaLakeHelper()
    {
    }

    /** Returns the trimmed Delta table path from plugin configuration. */
    public static String getTablePath(Configuration conf)
    {
        String path = StringUtils.trimToNull(conf.getString("path"));
        if (path == null) {
            throw AddaxException.asAddaxException(CONFIG_ERROR, "path is not set");
        }
        return path;
    }

    /** Builds a Hadoop Configuration and creates a Delta Kernel DefaultEngine. */
    public static Engine createEngine(Configuration conf)
    {
        org.apache.hadoop.conf.Configuration hadoopConf = new org.apache.hadoop.conf.Configuration();
        String hdfsSitePath = StringUtils.trimToNull(conf.getString(HDFS_SITE_PATH));
        if (hdfsSitePath != null) {
            hadoopConf.addResource(new Path(hdfsSitePath));
        }
        if (conf.getConfiguration("hadoopConfig") != null) {
            Map<String, Object> hadoopConfig = conf.getMap("hadoopConfig");
            for (Map.Entry<String, Object> entry : hadoopConfig.entrySet()) {
                if (entry.getValue() != null) {
                    hadoopConf.set(entry.getKey(), String.valueOf(entry.getValue()));
                }
            }
        }

        String auth = hadoopConf.get("hadoop.security.authentication");
        if ("kerberos".equalsIgnoreCase(auth)) {
            String keytab = StringUtils.trimToNull(conf.getString(KERBEROS_KEYTAB_FILE_PATH));
            if (keytab == null) {
                throw AddaxException.asAddaxException(CONFIG_ERROR, "kerberosKeytabFilePath is not set");
            }
            String principal = StringUtils.trimToNull(conf.getString(KERBEROS_PRINCIPAL));
            if (principal == null) {
                throw AddaxException.asAddaxException(CONFIG_ERROR, "kerberosPrincipal is not set");
            }
            kerberosAuthentication(hadoopConf, principal, keytab);
        }
        return DefaultEngine.create(hadoopConf);
    }

    private static void kerberosAuthentication(org.apache.hadoop.conf.Configuration hadoopConf,
            String principal, String keytabPath)
    {
        UserGroupInformation.setConfiguration(hadoopConf);
        try {
            UserGroupInformation.loginUserFromKeytab(principal, keytabPath);
        }
        catch (Exception e) {
            LOG.error("kerberos authentication failed, keytab file: [{}], principal: [{}]", keytabPath, principal);
            throw AddaxException.asAddaxException(LOGIN_ERROR, e);
        }
    }

    /**
     * Parses a time-travel timestamp parameter into epoch milliseconds.
     * Supports epoch milliseconds (numeric) or ISO-8601 / {@code yyyy-MM-dd HH:mm:ss[.fffffffff]}
     * strings. Zone-less timestamp strings are interpreted in UTC (matching {@code DeltaLakeWriter}).
     */
    public static long parseTimestampMillis(Object raw)
    {
        if (raw instanceof Number number) {
            return number.longValue();
        }
        String text = String.valueOf(raw).trim();
        if (text.isEmpty()) {
            throw AddaxException.asAddaxException(CONFIG_ERROR, "timestamp must not be blank");
        }
        if (text.matches("^-?\\d+$")) {
            return Long.parseLong(text);
        }
        try {
            return Instant.parse(text).toEpochMilli();
        }
        catch (DateTimeParseException ignored) {
            // Fall through to OffsetDateTime / LocalDateTime
        }
        try {
            return OffsetDateTime.parse(text).toInstant().toEpochMilli();
        }
        catch (DateTimeParseException ignored) {
            // Fall through to LocalDateTime
        }
        try {
            return LocalDateTime.parse(text).toInstant(ZoneOffset.UTC).toEpochMilli();
        }
        catch (DateTimeParseException ignored) {
            // Fall through to space-separated datetime
        }
        try {
            return LocalDateTime.parse(text, SPACE_DATETIME_FORMATTER).toInstant(ZoneOffset.UTC).toEpochMilli();
        }
        catch (DateTimeParseException e) {
            throw AddaxException.asAddaxException(CONFIG_ERROR,
                    "invalid timestamp format [" + text + "]; expected epoch millis or ISO-8601 timestamp", e);
        }
    }
}
