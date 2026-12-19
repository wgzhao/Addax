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
import com.google.cloud.bigquery.Field;
import com.google.cloud.bigquery.LegacySQLTypeName;
import com.google.cloud.bigquery.StandardSQLTypeName;
import com.wgzhao.addax.core.element.BoolColumn;
import com.wgzhao.addax.core.element.DoubleColumn;
import com.wgzhao.addax.core.element.LongColumn;
import com.wgzhao.addax.core.element.Record;
import com.wgzhao.addax.core.element.StringColumn;
import com.wgzhao.addax.core.element.TimestampColumn;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.transport.record.DefaultRecord;
import com.wgzhao.addax.core.util.Configuration;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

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
        String localEndpoint = "localhost:9050";
        Configuration conf = Configuration.newDefault();
        conf.set(BigQueryWriterKey.PROJECT_ID, "p1");
        conf.set(BigQueryWriterKey.ENDPOINT, localEndpoint);
        assertInstanceOf(NoCredentials.class, BigQueryClientFactory.resolveCredentials(conf, localEndpoint));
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
