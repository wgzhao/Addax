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

package com.wgzhao.addax.plugin.writer.deltalakewriter;

import com.wgzhao.addax.core.element.Column;
import com.wgzhao.addax.core.element.DateColumn;
import com.wgzhao.addax.core.element.TimestampColumn;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.util.Configuration;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.expressions.Literal;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FloatType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.ShortType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.security.UserGroupInformation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.temporal.ChronoField;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.wgzhao.addax.core.base.Key.HDFS_SITE_PATH;
import static com.wgzhao.addax.core.base.Key.KERBEROS_KEYTAB_FILE_PATH;
import static com.wgzhao.addax.core.base.Key.KERBEROS_PRINCIPAL;
import static com.wgzhao.addax.core.spi.ErrorCode.CONFIG_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.LOGIN_ERROR;

/** Helper utilities for Delta Lake writer schema parsing, type conversion, and Engine creation. */
public final class DeltaLakeWriterHelper
{
    private static final Logger LOG = LoggerFactory.getLogger(DeltaLakeWriterHelper.class);
    private static final Pattern DECIMAL_PATTERN =
            Pattern.compile("^decimal\\s*\\(\\s*(\\d+)\\s*,\\s*(\\d+)\\s*\\)$", Pattern.CASE_INSENSITIVE);
    private static final DateTimeFormatter SPACE_DATETIME_FORMATTER = new DateTimeFormatterBuilder()
            .appendPattern("yyyy-MM-dd HH:mm:ss")
            .optionalStart()
            .appendFraction(ChronoField.NANO_OF_SECOND, 1, 9, true)
            .optionalEnd()
            .toFormatter();

    private DeltaLakeWriterHelper()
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

    /** Parses the optional {@code column} configuration list into a Delta Kernel StructType. */
    public static StructType parseConfiguredSchema(Configuration conf)
    {
        List<Configuration> columns = conf.getListConfiguration("column");
        if (columns == null || columns.isEmpty()) {
            return null;
        }
        List<StructField> fields = new ArrayList<>(columns.size());
        for (Configuration col : columns) {
            String name = StringUtils.trimToNull(col.getString("name"));
            String type = StringUtils.trimToNull(col.getString("type"));
            if (name == null || type == null) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        "each column entry must specify non-blank 'name' and 'type'");
            }
            boolean nullable = col.getBool("nullable", true);
            fields.add(new StructField(name, parseDataType(type), nullable));
        }
        return new StructType(fields);
    }

    /** Validates that every field in the target schema is a supported top-level scalar type. */
    public static void validateSupportedTypes(StructType schema)
    {
        for (StructField field : schema.fields()) {
            if (!isSupportedScalarType(field.getDataType())) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        "DeltaLakeWriter only supports top-level scalar columns; column ["
                                + field.getName() + "] has unsupported type [" + field.getDataType() + "]");
            }
        }
    }

    /** Returns {@code true} if {@code type} is a scalar type supported by {@code DeltaLakeWriter}. */
    public static boolean isSupportedScalarType(DataType type)
    {
        return type instanceof BooleanType
                || type instanceof ByteType
                || type instanceof ShortType
                || type instanceof IntegerType
                || type instanceof LongType
                || type instanceof FloatType
                || type instanceof DoubleType
                || type instanceof DecimalType
                || type instanceof DateType
                || type instanceof TimestampType
                || type instanceof TimestampNTZType
                || type instanceof BinaryType
                || type instanceof StringType;
    }

    /** Parses a type string into a Delta Kernel DataType. */
    public static DataType parseDataType(String rawType)
    {
        String trimmed = rawType.trim();
        Matcher decimalMatcher = DECIMAL_PATTERN.matcher(trimmed);
        if (decimalMatcher.matches()) {
            int precision = Integer.parseInt(decimalMatcher.group(1));
            int scale = Integer.parseInt(decimalMatcher.group(2));
            return new DecimalType(precision, scale);
        }
        return switch (trimmed.toLowerCase(Locale.ROOT)) {
            case "boolean", "bool" -> BooleanType.BOOLEAN;
            case "byte", "tinyint" -> ByteType.BYTE;
            case "short", "smallint" -> ShortType.SHORT;
            case "int", "integer" -> IntegerType.INTEGER;
            case "long", "bigint" -> LongType.LONG;
            case "float" -> FloatType.FLOAT;
            case "double" -> DoubleType.DOUBLE;
            case "decimal" -> DecimalType.USER_DEFAULT;
            case "date" -> DateType.DATE;
            case "timestamp" -> TimestampType.TIMESTAMP;
            case "timestamp_ntz", "timestampntz" -> TimestampNTZType.TIMESTAMP_NTZ;
            case "binary", "bytes" -> BinaryType.BINARY;
            case "string", "varchar", "char" -> StringType.STRING;
            default -> throw AddaxException.asAddaxException(CONFIG_ERROR,
                    "unsupported Delta Lake column type: [" + rawType + "]");
        };
    }

    /** Converts an Addax Column value to the Java value expected by DeltaLakeColumnVector. */
    public static Object convertColumnValue(Column col, DataType type)
    {
        if (col == null || col.getRawData() == null) {
            return null;
        }
        if (type instanceof BooleanType) {
            return col.asBoolean();
        }
        if (type instanceof ByteType) {
            return col.asLong().byteValue();
        }
        if (type instanceof ShortType) {
            return col.asLong().shortValue();
        }
        if (type instanceof IntegerType) {
            return col.asLong().intValue();
        }
        if (type instanceof LongType) {
            return col.asLong();
        }
        if (type instanceof FloatType) {
            return col.asDouble().floatValue();
        }
        if (type instanceof DoubleType) {
            return col.asDouble();
        }
        if (type instanceof DecimalType decimalType) {
            BigDecimal bd = col.asBigDecimal();
            return bd.setScale(decimalType.getScale(), RoundingMode.HALF_UP);
        }
        if (type instanceof DateType) {
            return toEpochDays(col);
        }
        if (type instanceof TimestampType) {
            return toEpochMicros(col, false);
        }
        if (type instanceof TimestampNTZType) {
            return toEpochMicros(col, true);
        }
        if (type instanceof BinaryType) {
            return col.asBytes();
        }
        if (type instanceof StringType) {
            return col.asString();
        }
        throw AddaxException.asAddaxException(CONFIG_ERROR,
                "DeltaLakeWriter only supports top-level scalar columns; unsupported type: [" + type + "]");
    }

    /** Converts a column value to a Delta Kernel Literal for partition metadata. */
    public static Literal toPartitionLiteral(DataType type, Object value)
    {
        if (value == null) {
            return Literal.ofNull(type);
        }
        if (type instanceof BooleanType) {
            return Literal.ofBoolean((Boolean) value);
        }
        if (type instanceof ByteType) {
            return Literal.ofByte(((Number) value).byteValue());
        }
        if (type instanceof ShortType) {
            return Literal.ofShort(((Number) value).shortValue());
        }
        if (type instanceof IntegerType) {
            return Literal.ofInt(((Number) value).intValue());
        }
        if (type instanceof LongType) {
            return Literal.ofLong(((Number) value).longValue());
        }
        if (type instanceof FloatType) {
            return Literal.ofFloat(((Number) value).floatValue());
        }
        if (type instanceof DoubleType) {
            return Literal.ofDouble(((Number) value).doubleValue());
        }
        if (type instanceof DecimalType decimalType) {
            return Literal.ofDecimal((BigDecimal) value, decimalType.getPrecision(), decimalType.getScale());
        }
        if (type instanceof DateType) {
            return Literal.ofDate(((Number) value).intValue());
        }
        if (type instanceof TimestampType) {
            return Literal.ofTimestamp(((Number) value).longValue());
        }
        if (type instanceof TimestampNTZType) {
            return Literal.ofTimestampNtz(((Number) value).longValue());
        }
        if (type instanceof BinaryType) {
            return Literal.ofBinary((byte[]) value);
        }
        return Literal.ofString(String.valueOf(value));
    }

    private static int toEpochDays(Column col)
    {
        if (col instanceof DateColumn dateCol) {
            return Math.toIntExact(dateCol.asLocalDate().toEpochDay());
        }
        Object raw = col.getRawData();
        if (raw instanceof String s) {
            String trimmed = s.trim();
            if (trimmed.length() >= 10) {
                try {
                    return Math.toIntExact(LocalDate.parse(trimmed.substring(0, 10)).toEpochDay());
                }
                catch (DateTimeParseException ignored) {
                    // Fall back to col.asDate()
                }
            }
        }
        Date date = col.asDate();
        LocalDate localDate = date.toInstant().atZone(ZoneId.systemDefault()).toLocalDate();
        return Math.toIntExact(localDate.toEpochDay());
    }

    /**
     * Converts a timestamp column to epoch microseconds.
     * Zone-less timestamp strings are interpreted in UTC to stay aligned with
     * {@code DeltaLakeHelper.parseTimestampMillis}.
     */
    private static long toEpochMicros(Column col, boolean ntz)
    {
        if (col instanceof DateColumn dateCol && !(dateCol.getRawData() instanceof Long)) {
            LocalDateTime ldt = dateCol.asLocalDateTime();
            if (ntz) {
                return instantToMicros(ldt.toInstant(ZoneOffset.UTC));
            }
            return instantToMicros(ldt.atZone(ZoneId.systemDefault()).toInstant());
        }
        if (col instanceof TimestampColumn tsCol) {
            Timestamp ts = tsCol.asTimestamp();
            return timestampToMicros(ts, ntz);
        }
        Object raw = col.getRawData();
        if (raw instanceof Timestamp ts) {
            return timestampToMicros(ts, ntz);
        }
        if (raw instanceof String s) {
            String trimmed = s.trim();
            try {
                Instant instant = Instant.parse(trimmed);
                return instantToMicros(instant);
            }
            catch (DateTimeParseException ignored) {
                // Try other formats
            }
            try {
                Instant instant = OffsetDateTime.parse(trimmed).toInstant();
                return instantToMicros(instant);
            }
            catch (DateTimeParseException ignored) {
                // Try local datetime
            }
            try {
                LocalDateTime ldt = LocalDateTime.parse(trimmed);
                return instantToMicros(ldt.toInstant(ZoneOffset.UTC));
            }
            catch (DateTimeParseException ignored) {
                // Try space-separated datetime
            }
            try {
                LocalDateTime ldt = LocalDateTime.parse(trimmed, SPACE_DATETIME_FORMATTER);
                return instantToMicros(ldt.toInstant(ZoneOffset.UTC));
            }
            catch (DateTimeParseException ignored) {
                // Fall back to col.asDate()
            }
        }
        Date date = col.asDate();
        if (ntz) {
            LocalDateTime ldt = LocalDateTime.ofInstant(date.toInstant(), ZoneId.systemDefault());
            return instantToMicros(ldt.toInstant(ZoneOffset.UTC));
        }
        return instantToMicros(date.toInstant());
    }

    private static long timestampToMicros(Timestamp ts, boolean ntz)
    {
        if (ntz) {
            LocalDateTime ldt = ts.toLocalDateTime();
            return instantToMicros(ldt.toInstant(ZoneOffset.UTC));
        }
        return instantToMicros(ts.toInstant());
    }

    private static long instantToMicros(Instant instant)
    {
        return Math.addExact(
                Math.multiplyExact(instant.getEpochSecond(), 1_000_000L),
                instant.getNano() / 1_000L);
    }
}
