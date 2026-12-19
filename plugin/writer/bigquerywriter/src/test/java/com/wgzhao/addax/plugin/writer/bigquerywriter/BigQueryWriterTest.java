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

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONObject;
import com.google.cloud.NoCredentials;
import com.google.cloud.bigquery.BigQueryError;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.LegacySQLTypeName;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.google.cloud.bigquery.TableId;
import com.wgzhao.addax.core.element.BoolColumn;
import com.wgzhao.addax.core.element.DateColumn;
import com.wgzhao.addax.core.element.DoubleColumn;
import com.wgzhao.addax.core.element.LongColumn;
import com.wgzhao.addax.core.element.Record;
import com.wgzhao.addax.core.element.StringColumn;
import com.wgzhao.addax.core.element.TimestampColumn;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.plugin.TaskPluginCollector;
import com.wgzhao.addax.core.transport.record.DefaultRecord;
import com.wgzhao.addax.core.util.Configuration;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Date;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BigQueryWriterTest
{
    @Test
    void normalizeWriteModeAcceptsAliasesAndRejectsInvalid()
    {
        assertEquals("append", BigQueryWriter.normalizeWriteMode(null));
        assertEquals("append", BigQueryWriter.normalizeWriteMode("WRITE_APPEND"));
        assertEquals("truncate", BigQueryWriter.normalizeWriteMode("overwrite"));
        assertEquals("truncate", BigQueryWriter.normalizeWriteMode("WRITE_TRUNCATE"));
        assertEquals("empty", BigQueryWriter.normalizeWriteMode("WRITE_EMPTY"));
        assertThrows(AddaxException.class, () -> BigQueryWriter.normalizeWriteMode("upsert"));
    }

    @Test
    void resolveCredentialsUsesNoCredentialsWhenEndpointSet()
    {
        String localEndpoint = BigQueryClientFactory.normalizeEndpoint("localhost:9050");
        Configuration conf = Configuration.newDefault();
        conf.set(BigQueryWriterKey.PROJECT_ID, "p1");
        conf.set(BigQueryWriterKey.ENDPOINT, localEndpoint);
        assertInstanceOf(NoCredentials.class, BigQueryClientFactory.resolveCredentials(conf, localEndpoint));
    }

    @Test
    void normalizeEndpointAddsDefaultHttpSchemeAndRejectsInvalidValues()
    {
        assertNull(BigQueryClientFactory.normalizeEndpoint(null));
        assertNull(BigQueryClientFactory.normalizeEndpoint("  "));
        assertEquals("http://localhost:9050", BigQueryClientFactory.normalizeEndpoint("localhost:9050"));
        assertEquals("https://bigquery.googleapis.com",
                BigQueryClientFactory.normalizeEndpoint("https://bigquery.googleapis.com"));

        assertThrows(AddaxException.class, () -> BigQueryClientFactory.normalizeEndpoint("ftp://localhost:9050"));
        assertThrows(AddaxException.class, () -> BigQueryClientFactory.normalizeEndpoint("http://:9050"));
        assertThrows(AddaxException.class, () -> BigQueryClientFactory.normalizeEndpoint("http://localhost:99999"));
        assertThrows(AddaxException.class, () -> BigQueryClientFactory.normalizeEndpoint("://bad"));
    }

    @Test
    void encodeRecordToNdjsonFormatsTypesAndNulls()
    {
        List<String> cols = List.of("id", "name", "price", "flag", "ts", "note");
        List<Field> fields = List.of(
                Field.of("id", StandardSQLTypeName.INT64),
                Field.of("name", StandardSQLTypeName.STRING),
                Field.of("price", StandardSQLTypeName.NUMERIC),
                Field.of("flag", StandardSQLTypeName.BOOL),
                Field.of("ts", StandardSQLTypeName.TIMESTAMP),
                Field.of("note", StandardSQLTypeName.STRING)
        );

        Record record = new DefaultRecord();
        record.addColumn(new LongColumn(1L));
        record.addColumn(new StringColumn("a,\"b\"\\中文"));
        record.addColumn(new DoubleColumn(new BigDecimal("-12.50")));
        record.addColumn(new BoolColumn(true));
        record.addColumn(new TimestampColumn(Timestamp.from(Instant.parse("2024-02-29T12:34:56.123456Z"))));
        record.addColumn(new StringColumn(null));

        byte[] encoded = BigQueryWriter.encodeRecordToNdjson(record, cols, fields);
        JSONObject obj = JSON.parseObject(new String(encoded, StandardCharsets.UTF_8));
        assertEquals(1L, obj.getLongValue("id"));
        assertEquals("a,\"b\"\\中文", obj.getString("name"));
        assertEquals("-12.50", obj.getString("price"));
        assertEquals(true, obj.getBooleanValue("flag"));
        assertEquals("2024-02-29T12:34:56.123456Z", obj.getString("ts"));
        assertNull(obj.get("note"));
    }

    @Test
    void encodeRecordToNdjsonRespectsConfiguredTimeZoneAndMicrosecondNanos()
    {
        ZoneId shanghai = ZoneId.of("Asia/Shanghai");
        List<String> cols = List.of("dt", "tm", "tm_us", "dttm");
        List<Field> fields = List.of(
                Field.of("dt", StandardSQLTypeName.DATE),
                Field.of("tm", StandardSQLTypeName.TIME),
                Field.of("tm_us", StandardSQLTypeName.TIME),
                Field.of("dttm", StandardSQLTypeName.DATETIME)
        );

        long dateMillis = LocalDate.of(2024, 2, 29).atStartOfDay(shanghai).toInstant().toEpochMilli();
        long timeMillis = LocalDate.of(1970, 1, 1).atTime(LocalTime.of(12, 34, 56))
                .atZone(shanghai).toInstant().toEpochMilli();
        long dtMillis = LocalDateTime.of(2024, 2, 29, 12, 34, 56, 654_000_000)
                .atZone(shanghai).toInstant().toEpochMilli();

        DateColumn dtCol = new DateColumn(new Timestamp(dtMillis));
        dtCol.setNanos(654_321_000);
        dtCol.setPrecision(6);

        Record record = new DefaultRecord();
        record.addColumn(new DateColumn(new Date(dateMillis)));
        record.addColumn(new DateColumn(new Time(timeMillis)));
        record.addColumn(new DateColumn(new Time(timeMillis), 123_456_000, 17));
        record.addColumn(dtCol);

        byte[] encoded = BigQueryWriter.encodeRecordToNdjson(record, cols, fields, shanghai);
        JSONObject obj = JSON.parseObject(new String(encoded, StandardCharsets.UTF_8));
        assertEquals("2024-02-29", obj.getString("dt"));
        assertEquals("12:34:56.000000", obj.getString("tm"));
        assertEquals("12:34:56.123456", obj.getString("tm_us"));
        assertEquals("2024-02-29 12:34:56.654321", obj.getString("dttm"));
    }

    @Test
    void handleLoadJobStatusCollectsServerSideRowErrorsAndFailsOnJobError()
    {
        List<Record> collectedRecords = new ArrayList<>();
        List<String> collectedMessages = new ArrayList<>();
        TaskPluginCollector collector = new TaskPluginCollector()
        {
            @Override
            public void collectDirtyRecord(Record dirtyRecord, Throwable t, String errorMessage)
            {
                collectedRecords.add(dirtyRecord);
                collectedMessages.add(errorMessage);
            }

            @Override
            public void collectMessage(String key, String value)
            {
                // no-op
            }
        };

        TableId tableId = TableId.of("p1", "ds1", "tbl1");

        // Completed job with non-fatal bad rows reported in status.errors (maxBadRecords > 0)
        BigQueryError rowError = new BigQueryError("invalid", "line 2", "Could not parse 'abc' as INT64");
        BigQueryWriter.handleLoadJobErrors(null, List.of(rowError), collector, tableId);
        assertEquals(1, collectedRecords.size());
        assertNotNull(collectedRecords.get(0));
        assertTrue(collectedMessages.get(0).contains("Could not parse 'abc' as INT64"));

        // Fatal job error must throw AddaxException
        BigQueryError fatalError = new BigQueryError("invalid", null, "Too many errors encountered");
        assertThrows(AddaxException.class,
                () -> BigQueryWriter.handleLoadJobErrors(fatalError, List.of(fatalError), collector, tableId));
    }

    @Test
    void resolveStandardTypeHandlesCustomStandardSqlNames()
    {
        Field int64 = Field.of("id", LegacySQLTypeName.valueOf("INT64"));
        Field bool = Field.of("active", LegacySQLTypeName.valueOf("BOOL"));
        assertEquals(StandardSQLTypeName.INT64, BigQueryWriter.resolveStandardType(int64));
        assertEquals(StandardSQLTypeName.BOOL, BigQueryWriter.resolveStandardType(bool));
        assertEquals(42L, BigQueryWriter.convertColumnValue(new LongColumn(42L), int64));
        assertEquals(true, BigQueryWriter.convertColumnValue(new BoolColumn(true), bool));
    }
}
