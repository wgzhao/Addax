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

import com.google.cloud.NoCredentials;
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.FieldValue;
import com.google.cloud.bigquery.FieldValueList;
import com.google.cloud.bigquery.LegacySQLTypeName;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.wgzhao.addax.core.element.Column;
import com.wgzhao.addax.core.element.DateColumn;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.util.Configuration;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BigQueryReaderTest
{
    @Test
    void buildSelectSqlQuotesSimpleColumnsAndWhere()
    {
        String sql = BigQueryReader.buildSelectSql(
                "my-proj", "my_ds", "my_tbl",
                List.of("id", "name", "price"), "id > 0 ORDER BY id");
        assertEquals("SELECT `id`, `name`, `price` FROM `my-proj.my_ds.my_tbl` WHERE id > 0 ORDER BY id", sql);
    }

    @Test
    void buildSelectSqlSupportsWildcard()
    {
        String sql = BigQueryReader.buildSelectSql("my-proj", "my_ds", "my_tbl", List.of("*"), null);
        assertEquals("SELECT * FROM `my-proj.my_ds.my_tbl`", sql);
    }

    @Test
    void resolveQueriesPrefersQuerySqlList()
    {
        Configuration conf = Configuration.from("""
                {
                  "projectId": "p1",
                  "querySql": ["SELECT 1", "SELECT 2"]
                }
                """);
        List<String> queries = BigQueryReader.resolveQueries(conf);
        assertEquals(List.of("SELECT 1", "SELECT 2"), queries);
    }

    @Test
    void resolveCredentialsUsesNoCredentialsWhenEndpointConfigured()
    {
        String localEndpoint = BigQueryClientFactory.normalizeEndpoint("localhost:9050");
        Configuration conf = Configuration.newDefault();
        conf.set(BigQueryKey.PROJECT_ID, "p1");
        conf.set(BigQueryKey.ENDPOINT, localEndpoint);
        assertInstanceOf(NoCredentials.class, BigQueryClientFactory.resolveCredentials(conf, localEndpoint));
    }

    @Test
    void normalizeEndpointAddsDefaultHttpSchemeAndRejectsInvalidValues()
    {
        assertNull(BigQueryClientFactory.normalizeEndpoint(null));
        assertNull(BigQueryClientFactory.normalizeEndpoint("   "));
        assertEquals("http://localhost:9050", BigQueryClientFactory.normalizeEndpoint("localhost:9050"));
        assertEquals("https://bigquery.googleapis.com",
                BigQueryClientFactory.normalizeEndpoint("  https://bigquery.googleapis.com  "));

        assertThrows(AddaxException.class, () -> BigQueryClientFactory.normalizeEndpoint("ftp://localhost:9050"));
        assertThrows(AddaxException.class, () -> BigQueryClientFactory.normalizeEndpoint("http://:9050"));
        assertThrows(AddaxException.class, () -> BigQueryClientFactory.normalizeEndpoint("http://localhost:99999"));
        assertThrows(AddaxException.class, () -> BigQueryClientFactory.normalizeEndpoint("://bad"));
    }

    @Test
    void resolveCredentialsRejectsBothFileAndJson()
    {
        Configuration conf = Configuration.from("""
                {
                  "projectId": "p1",
                  "credentialsFile": "/tmp/a.json",
                  "credentialsJson": "{}"
                }
                """);
        assertThrows(AddaxException.class, () -> BigQueryClientFactory.resolveCredentials(conf, null));
    }

    @Test
    void convertFieldValueHandlesScalarsAndNulls()
    {
        Field intField = Field.of("id", StandardSQLTypeName.INT64);
        Column intCol = BigQueryReader.convertFieldValue(intField,
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, "42"));
        assertEquals(42L, intCol.asLong());

        Column nullIntCol = BigQueryReader.convertFieldValue(intField,
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, null));
        assertNull(nullIntCol.getRawData());

        Field numField = Field.of("amount", StandardSQLTypeName.NUMERIC);
        Column numCol = BigQueryReader.convertFieldValue(numField,
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, "12.34"));
        assertEquals(new BigDecimal("12.34"), numCol.asBigDecimal());

        Field boolField = Field.of("flag", StandardSQLTypeName.BOOL);
        Column boolCol = BigQueryReader.convertFieldValue(boolField,
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, "true"));
        assertTrue(boolCol.asBoolean());
    }

    @Test
    void convertFieldValueUsesConfiguredTimeZoneAndPreservesSubSecondNanos()
    {
        ZoneId shanghai = ZoneId.of("Asia/Shanghai");

        Field dateField = Field.of("dt", StandardSQLTypeName.DATE);
        DateColumn dateCol = assertInstanceOf(DateColumn.class, BigQueryReader.convertFieldValue(
                dateField, FieldValue.of(FieldValue.Attribute.PRIMITIVE, "2024-02-29"), shanghai));
        assertEquals(DateColumn.DateType.DATE, dateCol.getSubType());
        assertEquals(LocalDate.of(2024, 2, 29),
                Instant.ofEpochMilli(dateCol.asLong()).atZone(shanghai).toLocalDate());

        Field timeField = Field.of("tm", StandardSQLTypeName.TIME);
        DateColumn timeCol = assertInstanceOf(DateColumn.class, BigQueryReader.convertFieldValue(
                timeField, FieldValue.of(FieldValue.Attribute.PRIMITIVE, "12:34:56.123456"), shanghai));
        assertEquals(DateColumn.DateType.TIME, timeCol.getSubType());
        assertEquals(123_456_000L, timeCol.getNanos());
        assertEquals(6, timeCol.getPrecision());
        assertEquals(LocalTime.of(12, 34, 56, 123_000_000),
                Instant.ofEpochMilli(timeCol.asLong()).atZone(shanghai).toLocalTime());

        Field dtField = Field.of("dttm", StandardSQLTypeName.DATETIME);
        DateColumn dtCol = assertInstanceOf(DateColumn.class, BigQueryReader.convertFieldValue(
                dtField, FieldValue.of(FieldValue.Attribute.PRIMITIVE, "2024-02-29T12:34:56.654321"), shanghai));
        assertEquals(DateColumn.DateType.DATETIME, dtCol.getSubType());
        assertEquals(654_321_000L, dtCol.getNanos());
        assertEquals(6, dtCol.getPrecision());
        assertEquals(LocalDateTime.of(2024, 2, 29, 12, 34, 56, 654_000_000),
                Instant.ofEpochMilli(dtCol.asLong()).atZone(shanghai).toLocalDateTime());
    }

    @Test
    void convertFieldValueHandlesRepeatedFieldAsJson()
    {
        Field arrayField = Field.newBuilder("tags", StandardSQLTypeName.STRING)
                .setMode(Field.Mode.REPEATED)
                .build();
        FieldValue repeated = FieldValue.of(FieldValue.Attribute.REPEATED, FieldValueList.of(List.of(
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, "a"),
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, "b")
        )));
        Column col = BigQueryReader.convertFieldValue(arrayField, repeated);
        assertEquals("[\"a\",\"b\"]", col.asString());
    }

    @Test
    void resolveStandardTypeHandlesCustomStandardSqlNames()
    {
        Field int64 = Field.of("id", LegacySQLTypeName.valueOf("INT64"));
        Field bool = Field.of("active", LegacySQLTypeName.valueOf("BOOL"));
        assertEquals(StandardSQLTypeName.INT64, BigQueryReader.resolveStandardType(int64));
        assertEquals(StandardSQLTypeName.BOOL, BigQueryReader.resolveStandardType(bool));
        assertEquals(7L, BigQueryReader.convertFieldValue(int64,
                FieldValue.of(FieldValue.Attribute.PRIMITIVE, "7")).asLong());
    }
}
