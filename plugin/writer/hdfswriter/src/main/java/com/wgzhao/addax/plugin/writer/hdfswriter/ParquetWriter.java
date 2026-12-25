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

package com.wgzhao.addax.plugin.writer.hdfswriter;

import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONObject;
import com.wgzhao.addax.core.base.Constant;
import com.wgzhao.addax.core.base.Key;
import com.wgzhao.addax.core.element.Column;
import com.wgzhao.addax.core.element.DateColumn;
import com.wgzhao.addax.core.element.Record;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.plugin.RecordReceiver;
import com.wgzhao.addax.core.plugin.TaskPluginCollector;
import com.wgzhao.addax.core.util.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.hadoop.api.WriteSupport;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.util.HadoopOutputFile;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.io.api.RecordConsumer;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Types;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

import static com.wgzhao.addax.core.spi.ErrorCode.IO_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.NOT_SUPPORT_TYPE;
import static org.apache.parquet.schema.LogicalTypeAnnotation.decimalType;

/** Parquet Writer. */
public class ParquetWriter
        extends HdfsHelper
        implements IHDFSWriter
{
    private static final Logger logger = LoggerFactory.getLogger(ParquetWriter.class.getName());
    private static final int DECIMAL_BYTE_LENGTH = 16;
    private static final int PAGE_SIZE = 1024 * 1024;
    private static final int DICTIONARY_PAGE_SIZE = 512 * 1024;
    private static final String WRITER_TIME_ZONE = "writer.time.zone";
    private static final int JULIAN_EPOCH_OFFSET_DAYS = 2440588;

    /** Whether a configured column holds a single value, an array or a map. */
    private enum ColumnKind
    {
        SCALAR, ARRAY, MAP
    }

    /**
     * The resolved shape of one configured column.
     * <p>
     * Resolved once before the records are read so that the per-field path does not re-read and
     * re-parse the configuration for every field of every record: each lookup walks the
     * configuration path and allocates several short-lived objects on the way.
     *
     * @param name the field name
     * @param declaredType the type as configured, for diagnostics
     * @param kind whether the column holds a single value, an array or a map
     * @param type the resolved scalar type, or element/value type for ARRAY/MAP
     * @param scale the decimal scale
     */
    private record ColumnPlan(String name, String declaredType, ColumnKind kind,
            SupportHiveDataType type, int scale)
    {
    }

    /** Pre-converted map entries ready for direct RecordConsumer emission. */
    private record MapData(Binary[] keys, Object[] values)
    {
    }

    /**
     * Reusable per-task row buffer staged before emitting to Parquet's {@link RecordConsumer}.
     * <p>
     * Staging all fields first keeps dirty-record handling atomic (a mid-row conversion error
     * never leaves a half-written Parquet message) while avoiding {@code SimpleGroup}, per-column
     * {@code ArrayList}, and boxed {@code Primitive} wrapper allocations on every row.
     */
    private static final class RowBuffer
    {
        final boolean[] isNull;
        final long[] longValues;
        final double[] doubleValues;
        final Object[] objectValues;

        RowBuffer(int columnCount)
        {
            this.isNull = new boolean[columnCount];
            this.longValues = new long[columnCount];
            this.doubleValues = new double[columnCount];
            this.objectValues = new Object[columnCount];
        }
    }

    /** Direct WriteSupport emitting staged {@link RowBuffer} rows straight into {@link RecordConsumer}. */
    private static final class DirectWriteSupport
            extends WriteSupport<RowBuffer>
    {
        private final MessageType schema;
        private final ColumnPlan[] plans;
        private final Map<String, String> extraMetaData;
        private RecordConsumer recordConsumer;

        DirectWriteSupport(MessageType schema, ColumnPlan[] plans, Map<String, String> extraMetaData)
        {
            this.schema = schema;
            this.plans = plans;
            this.extraMetaData = extraMetaData;
        }

        @Override
        public WriteContext init(org.apache.hadoop.conf.Configuration configuration)
        {
            return new WriteContext(schema, extraMetaData);
        }

        @Override
        public void prepareForWrite(RecordConsumer recordConsumer)
        {
            this.recordConsumer = recordConsumer;
        }

        @Override
        public void write(RowBuffer row)
        {
            recordConsumer.startMessage();
            for (int i = 0; i < plans.length; i++) {
                if (row.isNull[i]) {
                    continue;
                }
                ColumnPlan plan = plans[i];
                recordConsumer.startField(plan.name(), i);
                switch (plan.kind()) {
                    case SCALAR -> writeScalar(plan.type(), row, i);
                    case ARRAY -> writeArray(plan.type(), (Object[]) row.objectValues[i]);
                    case MAP -> writeMap(plan.type(), (MapData) row.objectValues[i]);
                }
                recordConsumer.endField(plan.name(), i);
            }
            recordConsumer.endMessage();
        }

        private void writeScalar(SupportHiveDataType type, RowBuffer row, int index)
        {
            switch (type) {
                case TINYINT, SMALLINT, INT, DATE -> recordConsumer.addInteger((int) row.longValues[index]);
                case BIGINT -> recordConsumer.addLong(row.longValues[index]);
                case FLOAT -> recordConsumer.addFloat((float) row.doubleValues[index]);
                case DOUBLE -> recordConsumer.addDouble(row.doubleValues[index]);
                case BOOLEAN -> recordConsumer.addBoolean(row.longValues[index] != 0L);
                case DECIMAL, TIMESTAMP, BINARY, STRING, VARCHAR, CHAR ->
                        recordConsumer.addBinary((Binary) row.objectValues[index]);
                default -> throw AddaxException.asAddaxException(NOT_SUPPORT_TYPE,
                        String.format("Unsupported field type: [%s].", type));
            }
        }

        private void writeArray(SupportHiveDataType elementType, Object[] elements)
        {
            recordConsumer.startGroup();
            if (elements.length > 0) {
                recordConsumer.startField("list", 0);
                for (Object element : elements) {
                    recordConsumer.startGroup();
                    if (element != null) {
                        recordConsumer.startField("element", 0);
                        writeBoxedPrimitive(elementType, element);
                        recordConsumer.endField("element", 0);
                    }
                    recordConsumer.endGroup();
                }
                recordConsumer.endField("list", 0);
            }
            recordConsumer.endGroup();
        }

        private void writeMap(SupportHiveDataType valueType, MapData mapData)
        {
            recordConsumer.startGroup();
            Binary[] keys = mapData.keys();
            Object[] values = mapData.values();
            if (keys.length > 0) {
                recordConsumer.startField("key_value", 0);
                for (int i = 0; i < keys.length; i++) {
                    recordConsumer.startGroup();
                    recordConsumer.startField("key", 0);
                    recordConsumer.addBinary(keys[i]);
                    recordConsumer.endField("key", 0);
                    if (values[i] != null) {
                        recordConsumer.startField("value", 1);
                        writeBoxedPrimitive(valueType, values[i]);
                        recordConsumer.endField("value", 1);
                    }
                    recordConsumer.endGroup();
                }
                recordConsumer.endField("key_value", 0);
            }
            recordConsumer.endGroup();
        }

        private void writeBoxedPrimitive(SupportHiveDataType type, Object value)
        {
            switch (type) {
                case TINYINT, SMALLINT, INT, DATE -> recordConsumer.addInteger((Integer) value);
                case BIGINT -> recordConsumer.addLong((Long) value);
                case FLOAT -> recordConsumer.addFloat((Float) value);
                case DOUBLE -> recordConsumer.addDouble((Double) value);
                case BOOLEAN -> recordConsumer.addBoolean((Boolean) value);
                case DECIMAL, TIMESTAMP, BINARY, STRING, VARCHAR, CHAR -> recordConsumer.addBinary((Binary) value);
                default -> throw AddaxException.asAddaxException(NOT_SUPPORT_TYPE,
                        String.format("Unsupported field type: [%s].", type));
            }
        }
    }

    private static final class DirectParquetWriterBuilder
            extends org.apache.parquet.hadoop.ParquetWriter.Builder<RowBuffer, DirectParquetWriterBuilder>
    {
        private final DirectWriteSupport writeSupport;

        DirectParquetWriterBuilder(OutputFile outputFile, DirectWriteSupport writeSupport)
        {
            super(outputFile);
            this.writeSupport = writeSupport;
        }

        @Override
        protected DirectParquetWriterBuilder self()
        {
            return this;
        }

        @Override
        protected WriteSupport<RowBuffer> getWriteSupport(org.apache.hadoop.conf.Configuration conf)
        {
            return writeSupport;
        }
    }

    /** Parquetwriter. */
    public ParquetWriter(Configuration conf)
    {
        super();
        getFileSystem(conf);
    }

    @Override
    public void write(RecordReceiver lineReceiver, Configuration config, String fileName, TaskPluginCollector taskPluginCollector)
    {
        List<Configuration> columns = config.getListConfiguration(Key.COLUMN);
        String compress = config.getString(Key.COMPRESS, "UNCOMPRESSED").toUpperCase(Locale.ROOT).trim();
        CompressionCodecName codecName = resolveCodec(compress);

        // Construct parquet schema, which also validates the configured types
        MessageType schema = generateParquetSchema(columns);
        ColumnPlan[] plans = resolveColumns(columns);
        Path path = new Path(fileName);
        logger.info("Begin to write parquet file [{}]", fileName);

        try (org.apache.parquet.hadoop.ParquetWriter<RowBuffer> writer = createParquetWriter(path, codecName, schema, plans)) {
            writeRecords(lineReceiver, plans, taskPluginCollector, writer);
        }
        catch (IOException e) {
            logger.error("IO exception occurred while writing parquet file [{}]: {}", fileName, e.getMessage());
            throw AddaxException.asAddaxException(IO_ERROR, e);
        }
    }

    /**
     * Resolve the configured compression name to the codec the file is written with.
     * <p>
     * LZ4 is upgraded to LZ4_RAW on purpose: parquet's plain LZ4 codec writes the Hadoop framing
     * that parquet-format deprecated (codec 5), which only readers carrying lz4-java can decode.
     * LZ4_RAW (codec 7) is what every modern engine writes and reads.
     */
    private static CompressionCodecName resolveCodec(String compress)
    {
        CompressionCodecName codecName = CompressionCodecName.fromConf("NONE".equals(compress) ? "UNCOMPRESSED" : compress);
        return codecName == CompressionCodecName.LZ4 ? CompressionCodecName.LZ4_RAW : codecName;
    }

    private org.apache.parquet.hadoop.ParquetWriter<RowBuffer> createParquetWriter(
            Path path, CompressionCodecName codecName, MessageType schema, ColumnPlan[] plans)
            throws IOException
    {
        Map<String, String> extraMeta = new HashMap<>();
        // Hive needs timezone info to handle timestamp
        extraMeta.put(WRITER_TIME_ZONE, ZoneId.systemDefault().toString());

        DirectWriteSupport writeSupport = new DirectWriteSupport(schema, plans, extraMeta);
        return new DirectParquetWriterBuilder(HadoopOutputFile.fromPath(path, hadoopConf), writeSupport)
                .withCompressionCodec(codecName)
                .withConf(hadoopConf)
                .enableDictionaryEncoding()
                .withPageSize(PAGE_SIZE)
                .withDictionaryPageSize(DICTIONARY_PAGE_SIZE)
                .withValidation(false)
                .withWriterVersion(ParquetProperties.WriterVersion.PARQUET_1_0)
                .build();
    }

    private void writeRecords(RecordReceiver lineReceiver, ColumnPlan[] plans,
            TaskPluginCollector taskPluginCollector, org.apache.parquet.hadoop.ParquetWriter<RowBuffer> writer)
            throws IOException
    {
        RowBuffer rowBuffer = new RowBuffer(plans.length);
        Record record;
        while ((record = lineReceiver.getFromReader()) != null) {
            if (populateRowBuffer(record, plans, rowBuffer, taskPluginCollector)) {
                writer.write(rowBuffer);
            }
        }
    }

    /**
     * Populate the reusable {@link RowBuffer} from {@code record}.
     *
     * @return {@code true} if every field converted cleanly, {@code false} if the record was collected as dirty
     */
    private boolean populateRowBuffer(
            Record record, ColumnPlan[] plans, RowBuffer row, TaskPluginCollector taskPluginCollector)
    {
        int recordColCount = record.getColumnNumber();
        for (int i = 0; i < plans.length; i++) {
            Column column = i < recordColCount ? record.getColumn(i) : null;
            if (null == column || column.getRawData() == null) {
                row.isNull[i] = true;
                continue;
            }

            row.isNull[i] = false;
            ColumnPlan plan = plans[i];
            try {
                switch (plan.kind()) {
                    case SCALAR -> populateScalar(row, i, column, plan);
                    case ARRAY -> {
                        Object[] elements = convertArrayElements(column, plan);
                        if (elements == null) {
                            row.isNull[i] = true;
                        }
                        else {
                            row.objectValues[i] = elements;
                        }
                    }
                    case MAP -> {
                        MapData mapData = convertMapEntries(column, plan);
                        if (mapData == null) {
                            row.isNull[i] = true;
                        }
                        else {
                            row.objectValues[i] = mapData;
                        }
                    }
                }
            }
            catch (Exception e) {
                taskPluginCollector.collectDirtyRecord(record, String.format(
                        "Type conversion error: target field type: [%s], field value: [%s], error: %s",
                        plan.declaredType(), column.getRawData(), e.getMessage()));
                return false;
            }
        }
        return true;
    }

    private void populateScalar(RowBuffer row, int index, Column column, ColumnPlan plan)
    {
        switch (plan.type()) {
            case TINYINT, SMALLINT, INT -> row.longValues[index] = column.asLong().intValue();
            case BIGINT -> row.longValues[index] = column.asLong();
            case FLOAT -> row.doubleValues[index] = column.asDouble().floatValue();
            case DOUBLE -> row.doubleValues[index] = column.asDouble();
            case BOOLEAN -> row.longValues[index] = column.asBoolean() ? 1L : 0L;
            case DECIMAL -> row.objectValues[index] = decimalToBinary(column.asBigDecimal(), plan.scale());
            case TIMESTAMP -> row.objectValues[index] = columnToInt96(column);
            case DATE -> row.longValues[index] = dateToEpochDay(column);
            case BINARY -> row.objectValues[index] = Binary.fromConstantByteArray(column.asBytes());
            default -> {
                String value = column.getType() == Column.Type.STRING
                        ? (String) column.getRawData()
                        : formatTimeWithNanos(column, columnTimeZone);
                row.objectValues[index] = Binary.fromString(value);
            }
        }
    }

    private Object[] convertArrayElements(Column column, ColumnPlan plan)
    {
        JSONArray jsonArray = JSONArray.parseArray(column.asString());
        if (jsonArray == null) {
            return null;
        }
        int size = jsonArray.size();
        Object[] converted = new Object[size];
        for (int i = 0; i < size; i++) {
            Object raw = jsonArray.get(i);
            if (raw != null) {
                converted[i] = convertCollectionElement(raw, plan.type(), plan.scale());
            }
        }
        return converted;
    }

    private MapData convertMapEntries(Column column, ColumnPlan plan)
    {
        JSONObject jsonObject = JSONObject.parseObject(column.asString());
        if (jsonObject == null) {
            return null;
        }
        int size = jsonObject.size();
        Binary[] keys = new Binary[size];
        Object[] values = new Object[size];
        int idx = 0;
        for (Map.Entry<String, Object> entry : jsonObject.entrySet()) {
            keys[idx] = Binary.fromString(entry.getKey());
            Object raw = entry.getValue();
            if (raw != null) {
                values[idx] = convertCollectionElement(raw, plan.type(), plan.scale());
            }
            idx++;
        }
        return new MapData(keys, values);
    }

    private Object convertCollectionElement(Object raw, SupportHiveDataType targetType, int scale)
    {
        return switch (targetType) {
            case TINYINT, SMALLINT, INT -> raw instanceof Number n ? n.intValue() : Integer.parseInt(raw.toString());
            case BIGINT -> raw instanceof Number n ? n.longValue() : Long.parseLong(raw.toString());
            case FLOAT -> raw instanceof Number n ? n.floatValue() : Float.parseFloat(raw.toString());
            case DOUBLE -> raw instanceof Number n ? n.doubleValue() : Double.parseDouble(raw.toString());
            case BOOLEAN -> raw instanceof Boolean b ? b : Boolean.parseBoolean(raw.toString());
            case DECIMAL -> decimalToBinary(
                    raw instanceof BigDecimal bd ? bd : new BigDecimal(raw.toString()), scale);
            case DATE -> (int) LocalDate.parse(raw.toString()).toEpochDay();
            case TIMESTAMP -> tsToBinary(Timestamp.valueOf(raw.toString()));
            case BINARY -> Binary.fromConstantByteArray(
                    raw instanceof byte[] b ? b : raw.toString().getBytes(StandardCharsets.UTF_8));
            default -> Binary.fromString(raw.toString());
        };
    }

    /**
     * Resolve every configured column before a single record is read.
     * <p>
     * A column type the writer cannot convert fails here rather than on every record, which would
     * collect a dirty record for each row and leave an empty file behind a job that reported
     * success.
     *
     * @param columns the configured columns
     * @return the resolved plans, in column order
     */
    private static ColumnPlan[] resolveColumns(List<Configuration> columns)
    {
        ColumnPlan[] plans = new ColumnPlan[columns.size()];
        for (int i = 0; i < columns.size(); i++) {
            Configuration column = columns.get(i);
            String declaredType = column.getString(Key.TYPE);
            String name = column.getString(Key.NAME);
            String upper = declaredType.trim().toUpperCase(Locale.ROOT);
            int scale = column.getInt(Key.SCALE, Constant.DEFAULT_DECIMAL_MAX_SCALE);

            ColumnKind kind;
            SupportHiveDataType type;
            if (upper.startsWith("ARRAY<")) {
                kind = ColumnKind.ARRAY;
                String elementType = upper.substring(6, upper.length() - 1).trim();
                type = resolveScalarType(name, elementType, declaredType);
                if (type == SupportHiveDataType.DECIMAL) {
                    scale = extractDecimalScale(elementType, scale);
                }
            }
            else if (upper.startsWith("MAP<")) {
                kind = ColumnKind.MAP;
                String mapTypes = upper.substring(4, upper.length() - 1);
                String[] keyValueTypes = mapTypes.split(",", 2);
                String valueType = keyValueTypes[1].trim();
                type = resolveScalarType(name, valueType, declaredType);
                if (type == SupportHiveDataType.DECIMAL) {
                    scale = extractDecimalScale(valueType, scale);
                }
            }
            else {
                kind = ColumnKind.SCALAR;
                type = resolveScalarType(name, upper, declaredType);
            }
            plans[i] = new ColumnPlan(name, declaredType, kind, type, scale);
        }
        return plans;
    }

    private static SupportHiveDataType resolveScalarType(String fieldName, String upperType, String declaredType)
    {
        if ("BYTES".equals(upperType)) {
            return SupportHiveDataType.BINARY;
        }
        try {
            return SupportHiveDataType.of(upperType);
        }
        catch (IllegalArgumentException e) {
            throw AddaxException.asAddaxException(NOT_SUPPORT_TYPE,
                    String.format("Unsupported field type. Field name: [%s], Field type: [%s].",
                            fieldName, declaredType));
        }
    }

    private static int extractDecimalScale(String typeSpec, int defaultScale)
    {
        int open = typeSpec.indexOf('(');
        int close = typeSpec.lastIndexOf(')');
        if (open < 0 || close <= open) {
            return defaultScale;
        }
        String[] parts = typeSpec.substring(open + 1, close).split(",");
        if (parts.length == 2) {
            return Integer.parseInt(parts[1].trim());
        }
        if (parts.length == 1) {
            return 0;
        }
        return defaultScale;
    }

    /**
     * Converts a DATE column to the number of days since the unix epoch.
     * <p>
     * A DATE arrives as an instant at local midnight, so it has to be read as a calendar date.
     * Dividing the raw millis by {@code MILLIS_PER_DAY} instead counts elapsed days since the
     * epoch and lands a day early in any zone east of UTC, which also disagreed with
     * {@link OrcWriter} for the very same job configuration.
     *
     * @param column the column holding the date value
     * @return the epoch day of the date
     */
    private int dateToEpochDay(Column column)
    {
        if (column instanceof DateColumn dateCol && dateCol.getRawData() instanceof LocalDate ld) {
            return (int) ld.toEpochDay();
        }
        if (column instanceof DateColumn dateCol && dateCol.getRawData() instanceof LocalDateTime ldt) {
            return (int) ldt.toLocalDate().toEpochDay();
        }
        return (int) millisToEpochDay(column.asLong(), defaultTimeZone);
    }

    /**
     * Convert timestamp to parquet INT96.
     * <p>
     * INT96 holds a UTC instant, so the day and the time of day are both taken from the epoch
     * milliseconds directly. This deliberately differs from {@link #formatTimeWithNanos}, which
     * renders a TIME column as a wall clock in the configured zone: the two look alike but are
     * not interchangeable, and unifying them would shift every INT96 timestamp by an offset.
     *
     * @param ts the {@link Timestamp} to convert
     * @return {@link Binary}
     */
    private Binary columnToInt96(Column column)
    {
        if (column instanceof DateColumn dateCol && !(dateCol.getRawData() instanceof Long)) {
            Instant instant = dateCol.asLocalDateTime().atZone(defaultTimeZone.toZoneId()).toInstant();
            return tsToBinary(instant.toEpochMilli(), instant.getNano());
        }
        return tsToBinary(column.asTimestamp());
    }

    private Binary tsToBinary(Timestamp ts)
    {
        return tsToBinary(ts.getTime(), ts.getNanos());
    }

    private Binary tsToBinary(long millis, int nanos)
    {
        // floorDiv/floorMod rather than plain division: truncation rounds towards zero, so any
        // pre-1970 value would leave a negative time-of-day inside the 12-byte INT96 buffer
        int julianDays = (int) Math.floorDiv(millis, MILLIS_PER_DAY) + JULIAN_EPOCH_OFFSET_DAYS;
        long nanosOfDay = Math.floorMod(millis, MILLIS_PER_DAY) * NANOS_PER_MILLISECOND
                + nanos % NANOS_PER_MILLISECOND;

        // Write INT96 timestamp directly in little-endian without allocating a ByteBuffer
        byte[] buf = new byte[12];
        buf[0] = (byte) nanosOfDay;
        buf[1] = (byte) (nanosOfDay >>> 8);
        buf[2] = (byte) (nanosOfDay >>> 16);
        buf[3] = (byte) (nanosOfDay >>> 24);
        buf[4] = (byte) (nanosOfDay >>> 32);
        buf[5] = (byte) (nanosOfDay >>> 40);
        buf[6] = (byte) (nanosOfDay >>> 48);
        buf[7] = (byte) (nanosOfDay >>> 56);
        buf[8] = (byte) julianDays;
        buf[9] = (byte) (julianDays >>> 8);
        buf[10] = (byte) (julianDays >>> 16);
        buf[11] = (byte) (julianDays >>> 24);

        return Binary.fromConstantByteArray(buf);
    }

    /**
     * Convert Decimal to {@link Binary} using fixed 16 bytes array in big-endian two's complement.
     *
     * @param bigDecimal the decimal value to convert
     * @param scale the desired scale
     * @return {@link Binary}
     */
    private Binary decimalToBinary(BigDecimal bigDecimal, int scale)
    {
        int realScale = bigDecimal.scale();
        RoundingMode mode = scale >= realScale ? RoundingMode.UNNECESSARY : RoundingMode.HALF_UP;

        byte[] decimalBytes = bigDecimal.setScale(scale, mode)
                .unscaledValue()
                .toByteArray();

        if (decimalBytes.length <= DECIMAL_BYTE_LENGTH) {
            byte[] fixedSizeBytes = new byte[DECIMAL_BYTE_LENGTH];
            int destPos = DECIMAL_BYTE_LENGTH - decimalBytes.length;
            // Sign-extend negative two's-complement values with 0xFF instead of 0x00
            if (decimalBytes[0] < 0) {
                Arrays.fill(fixedSizeBytes, 0, destPos, (byte) 0xFF);
            }
            System.arraycopy(decimalBytes, 0, fixedSizeBytes, destPos, decimalBytes.length);
            return Binary.fromConstantByteArray(fixedSizeBytes);
        }
        else {
            throw new IllegalArgumentException(String.format(
                    "Decimal size: %d exceeds maximum allowed: %d",
                    decimalBytes.length, DECIMAL_BYTE_LENGTH));
        }
    }

    private MessageType generateParquetSchema(List<Configuration> columns)
    {
        Types.MessageTypeBuilder builder = Types.buildMessage();
        Type.Repetition repetition = Type.Repetition.OPTIONAL;

        for (Configuration column : columns) {
            String type = column.getString(Key.TYPE).trim().toUpperCase(Locale.ROOT);
            String fieldName = column.getString(Key.NAME);
            Type field = createFieldByType(type, fieldName, repetition, column);
            builder.addField(field);
        }

        return builder.named("addax");
    }

    private Type createFieldByType(String type, String fieldName, Type.Repetition repetition, Configuration column)
    {
        if (type.startsWith("ARRAY<")) {
            // extract element type, e.g. STRING from ARRAY<STRING>; OPTIONAL allows null array elements
            String elementType = type.substring(6, type.length() - 1).trim().toUpperCase(Locale.ROOT);
            PrimitiveType element = getPrimitiveType(elementType, "element", Type.Repetition.OPTIONAL, column);
            return Types.optionalList()
                    .element(element)
                    .named(fieldName);
        }
        else if (type.startsWith("MAP<")) {
            // MAP<STRING,STRING>
            String mapTypes = type.substring(4, type.length() - 1);
            String[] keyValueTypes = mapTypes.split(",", 2);
            String valueType = keyValueTypes[1].trim().toUpperCase(Locale.ROOT);

            Type keyField = Types.required(PrimitiveType.PrimitiveTypeName.BINARY)
                    .as(LogicalTypeAnnotation.stringType())
                    .named("key");
            Type valueField = getPrimitiveType(valueType, "value", repetition, column);

            return Types.map(repetition)
                    .key(keyField)
                    .value(valueField)
                    .named(fieldName);
        }

        return getPrimitiveType(type, fieldName, repetition, column);
    }

    /**
     * Reduce a configured type name to the token the schema switch below is written in.
     * <p>
     * The configuration carries the SQL/Hive spellings: aliases ({@code integer}, {@code long})
     * and parameters ({@code varchar(10)}, {@code char(3)}). None of them matched a case here, so
     * such a column fell through to the parquet primitive lookup, threw, and was silently
     * declared as a STRING - a different logical type from the one ORC wrote for the same config.
     *
     * @param type the configured type
     * @return the canonical token, or the upper-cased input when it is not a Hive type at all
     */
    private static String canonicalTypeName(String type)
    {
        try {
            return SupportHiveDataType.of(type).name();
        }
        catch (IllegalArgumentException e) {
            // not part of the Hive vocabulary: BYTES and the parquet primitive type names
            return type.trim().toUpperCase(Locale.ROOT);
        }
    }

    private static PrimitiveType getPrimitiveType(String type, String fieldName, Type.Repetition repetition, Configuration column)
    {
        switch (canonicalTypeName(type)) {
            case "TINYINT", "SMALLINT", "INT" -> {
                return Types.primitive(PrimitiveType.PrimitiveTypeName.INT32, repetition).named(fieldName);
            }
            case "BIGINT" -> {
                return Types.primitive(PrimitiveType.PrimitiveTypeName.INT64, repetition).named(fieldName);
            }
            case "FLOAT" -> {
                return Types.primitive(PrimitiveType.PrimitiveTypeName.FLOAT, repetition).named(fieldName);
            }
            case "DOUBLE" -> {
                return Types.primitive(PrimitiveType.PrimitiveTypeName.DOUBLE, repetition).named(fieldName);
            }
            case "BOOLEAN" -> {
                return Types.primitive(PrimitiveType.PrimitiveTypeName.BOOLEAN, repetition).named(fieldName);
            }
            case "DECIMAL" -> {
                int precision = column.getInt(Key.PRECISION, Constant.DEFAULT_DECIMAL_MAX_PRECISION);
                int scale = column.getInt(Key.SCALE, Constant.DEFAULT_DECIMAL_MAX_SCALE);
                int open = type.indexOf('(');
                int close = type.lastIndexOf(')');
                if (open >= 0 && close > open) {
                    String[] parts = type.substring(open + 1, close).split(",");
                    if (parts.length >= 1) {
                        precision = Integer.parseInt(parts[0].trim());
                    }
                    scale = parts.length >= 2 ? Integer.parseInt(parts[1].trim()) : 0;
                }
                return Types.primitive(PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY, repetition)
                        .length(DECIMAL_BYTE_LENGTH)
                        .as(decimalType(scale, precision))
                        .named(fieldName);
            }
            case "STRING", "VARCHAR", "CHAR" -> {
                return Types.primitive(PrimitiveType.PrimitiveTypeName.BINARY, repetition)
                        .as(LogicalTypeAnnotation.stringType())
                        .named(fieldName);
            }
            case "BINARY", "BYTES" -> {
                return Types.primitive(PrimitiveType.PrimitiveTypeName.BINARY, repetition)
                        .named(fieldName);
            }
            case "DATE" -> {
                return Types.primitive(PrimitiveType.PrimitiveTypeName.INT32, repetition)
                        .as(LogicalTypeAnnotation.dateType())
                        .named(fieldName);
            }
            case "TIMESTAMP" -> {
                return Types.primitive(PrimitiveType.PrimitiveTypeName.INT96, repetition)
                        .named(fieldName);
            }
            default -> throw AddaxException.asAddaxException(NOT_SUPPORT_TYPE,
                    String.format("Unsupported field type. Field name: [%s], Field type: [%s].", fieldName, type));
        }
    }
}
