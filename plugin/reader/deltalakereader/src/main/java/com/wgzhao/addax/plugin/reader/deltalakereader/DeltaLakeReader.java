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

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONWriter;
import com.wgzhao.addax.core.element.BoolColumn;
import com.wgzhao.addax.core.element.BytesColumn;
import com.wgzhao.addax.core.element.Column;
import com.wgzhao.addax.core.element.DateColumn;
import com.wgzhao.addax.core.element.DoubleColumn;
import com.wgzhao.addax.core.element.LongColumn;
import com.wgzhao.addax.core.element.Record;
import com.wgzhao.addax.core.element.StringColumn;
import com.wgzhao.addax.core.element.TimestampColumn;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.plugin.RecordSender;
import com.wgzhao.addax.core.spi.Reader;
import com.wgzhao.addax.core.util.Configuration;
import io.delta.kernel.Scan;
import io.delta.kernel.Snapshot;
import io.delta.kernel.Table;
import io.delta.kernel.data.ArrayValue;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.MapValue;
import io.delta.kernel.data.Row;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.engine.FileReadResult;
import io.delta.kernel.exceptions.TableNotFoundException;
import io.delta.kernel.internal.InternalScanFileUtils;
import io.delta.kernel.internal.data.ScanStateRow;
import io.delta.kernel.internal.util.Utils;
import io.delta.kernel.types.ArrayType;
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
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.ShortType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.FileStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.sql.Date;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static com.wgzhao.addax.core.spi.ErrorCode.CONFIG_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.IO_ERROR;

/**
 * Delta Lake reader plugin powered by Delta Kernel Java.
 * <p>
 * Supports direct table path reads ({@code file://}, {@code hdfs://}, {@code s3a://}),
 * Time Travel by {@code version} or {@code timestamp}, schema evolution, column projection in
 * configured order, multi-channel parallel file splits, and Deletion Vectors.
 */
public class DeltaLakeReader
        extends Reader
{
    private static final String KEY_COLUMN = "column";
    private static final String KEY_VERSION = "version";
    private static final String KEY_TIMESTAMP = "timestamp";
    private static final String KEY_PINNED_VERSION = "pinnedVersion";
    private static final String KEY_ASSIGNED_FILES = "assignedFiles";
    private static final String KEY_EMPTY_SPLIT = "emptySplit";

    /** Job. */
    public static class Job
            extends Reader.Job
    {
        private static final Logger LOG = LoggerFactory.getLogger(Job.class);
        private Configuration conf;
        private Engine engine;
        private String tablePath;
        private Snapshot snapshot;

        @Override
        public void init()
        {
            this.conf = this.getPluginJobConf();
            this.tablePath = DeltaLakeHelper.getTablePath(conf);
            this.engine = DeltaLakeHelper.createEngine(conf);

            Long version = conf.getLong(KEY_VERSION);
            Object rawTimestamp = conf.get(KEY_TIMESTAMP);
            if (version != null && rawTimestamp != null) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        "version and timestamp cannot both be specified");
            }

            Table table = Table.forPath(engine, tablePath);
            try {
                if (version != null) {
                    this.snapshot = table.getSnapshotAsOfVersion(engine, version);
                }
                else if (rawTimestamp != null) {
                    long tsMillis = DeltaLakeHelper.parseTimestampMillis(rawTimestamp);
                    this.snapshot = table.getSnapshotAsOfTimestamp(engine, tsMillis);
                }
                else {
                    this.snapshot = table.getLatestSnapshot(engine);
                }
            }
            catch (TableNotFoundException e) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        "Delta table not found at path [" + tablePath + "]", e);
            }

            // Pin the resolved version so all tasks read the exact same consistent snapshot.
            conf.set(KEY_PINNED_VERSION, snapshot.getVersion());

            List<String> columns = resolveColumns(conf, snapshot.getSchema());
            if (columns != null) {
                conf.set(KEY_COLUMN, columns);
            }
            LOG.info("resolved Delta table [{}] at version {}", tablePath, snapshot.getVersion());
        }

        @Override
        public List<Configuration> split(int adviceNumber)
        {
            List<String> allFilePaths = new ArrayList<>();
            Scan scan = snapshot.getScanBuilder().build();
            try (CloseableIterator<FilteredColumnarBatch> fileBatches = scan.getScanFiles(engine)) {
                while (fileBatches.hasNext()) {
                    FilteredColumnarBatch batch = fileBatches.next();
                    try (CloseableIterator<Row> rows = batch.getRows()) {
                        while (rows.hasNext()) {
                            FileStatus fileStatus = InternalScanFileUtils.getAddFileStatus(rows.next());
                            allFilePaths.add(fileStatus.getPath());
                        }
                    }
                }
            }
            catch (IOException e) {
                throw AddaxException.asAddaxException(IO_ERROR,
                        "failed to plan Delta scan files for [" + tablePath + "]", e);
            }

            if (allFilePaths.isEmpty()) {
                LOG.info("Delta table [{}] at version {} has 0 data files, emitting a single empty task",
                        tablePath, snapshot.getVersion());
                Configuration slice = conf.clone();
                slice.set(KEY_EMPTY_SPLIT, true);
                return List.of(slice);
            }

            int taskCount = Math.min(Math.max(1, adviceNumber), allFilePaths.size());
            List<List<String>> buckets = new ArrayList<>(taskCount);
            for (int i = 0; i < taskCount; i++) {
                buckets.add(new ArrayList<>());
            }
            for (int i = 0; i < allFilePaths.size(); i++) {
                buckets.get(i % taskCount).add(allFilePaths.get(i));
            }

            List<Configuration> slices = new ArrayList<>(taskCount);
            for (List<String> bucket : buckets) {
                Configuration slice = conf.clone();
                slice.set(KEY_ASSIGNED_FILES, bucket);
                slices.add(slice);
            }
            LOG.info("split {} Delta data file(s) across {} task(s) for [{}]",
                    allFilePaths.size(), taskCount, tablePath);
            return slices;
        }

        @Override
        public void destroy()
        {
            // DefaultEngine holds no explicit closeable resources.
        }
    }

    /** Task. */
    public static class Task
            extends Reader.Task
    {
        private static final Logger LOG = LoggerFactory.getLogger(Task.class);

        private Configuration conf;
        private Engine engine;
        private String tablePath;
        private long pinnedVersion;
        private Set<String> assignedFiles;
        private StructType readSchema;

        @Override
        public void init()
        {
            this.conf = this.getPluginJobConf();
            this.tablePath = DeltaLakeHelper.getTablePath(conf);
            this.engine = DeltaLakeHelper.createEngine(conf);
            this.pinnedVersion = conf.getLong(KEY_PINNED_VERSION);

            List<String> files = conf.getList(KEY_ASSIGNED_FILES, String.class);
            this.assignedFiles = files == null ? Set.of() : new HashSet<>(files);

            if (!Boolean.TRUE.equals(conf.getBool(KEY_EMPTY_SPLIT, false))) {
                Snapshot snapshot = Table.forPath(engine, tablePath)
                        .getSnapshotAsOfVersion(engine, pinnedVersion);
                List<String> columns = resolveColumns(conf, snapshot.getSchema());
                this.readSchema = buildReadSchema(snapshot.getSchema(), columns);
            }
        }

        @Override
        public void startRead(RecordSender recordSender)
        {
            if (Boolean.TRUE.equals(conf.getBool(KEY_EMPTY_SPLIT, false))) {
                LOG.info("empty split for Delta table [{}], nothing to read", tablePath);
                return;
            }

            Snapshot snapshot = Table.forPath(engine, tablePath)
                    .getSnapshotAsOfVersion(engine, pinnedVersion);
            Scan scan = snapshot.getScanBuilder()
                    .withReadSchema(readSchema)
                    .build();
            Row scanState = scan.getScanState(engine);
            StructType physicalReadSchema = ScanStateRow.getPhysicalDataReadSchema(scanState);

            long rowCount = 0;
            try (CloseableIterator<FilteredColumnarBatch> scanFileBatches = scan.getScanFiles(engine)) {
                while (scanFileBatches.hasNext()) {
                    FilteredColumnarBatch scanFileBatch = scanFileBatches.next();
                    try (CloseableIterator<Row> scanFileRows = scanFileBatch.getRows()) {
                        while (scanFileRows.hasNext()) {
                            Row scanFileRow = scanFileRows.next();
                            FileStatus fileStatus = InternalScanFileUtils.getAddFileStatus(scanFileRow);
                            if (!assignedFiles.contains(fileStatus.getPath())) {
                                continue;
                            }

                            try (CloseableIterator<FileReadResult> rawResults = engine.getParquetHandler()
                                    .readParquetFiles(
                                            Utils.singletonCloseableIterator(fileStatus),
                                            physicalReadSchema,
                                            Optional.empty());
                                 CloseableIterator<ColumnarBatch> physicalData = rawResults.map(FileReadResult::getData);
                                 CloseableIterator<FilteredColumnarBatch> transformed = Scan.transformPhysicalData(
                                         engine, scanState, scanFileRow, physicalData)) {
                                while (transformed.hasNext()) {
                                    FilteredColumnarBatch logicalBatch = transformed.next();
                                    rowCount += emitBatch(logicalBatch, recordSender);
                                }
                            }
                        }
                    }
                }
            }
            catch (IOException e) {
                throw AddaxException.asAddaxException(IO_ERROR,
                        "failed to read Delta table [" + tablePath + "]", e);
            }

            LOG.info("task end, read {} row(s) from [{}]", rowCount, tablePath);
        }

        private long emitBatch(FilteredColumnarBatch logicalBatch, RecordSender recordSender)
        {
            ColumnarBatch data = logicalBatch.getData();
            int size = data.getSize();
            if (size == 0) {
                return 0;
            }
            Optional<ColumnVector> selectionVector = logicalBatch.getSelectionVector();
            int numCols = readSchema.length();
            ColumnVector[] vectors = new ColumnVector[numCols];
            DataType[] types = new DataType[numCols];
            for (int c = 0; c < numCols; c++) {
                vectors[c] = data.getColumnVector(c);
                types[c] = readSchema.at(c).getDataType();
            }

            long emitted = 0;
            for (int rowIdx = 0; rowIdx < size; rowIdx++) {
                if (selectionVector.isPresent()) {
                    ColumnVector sv = selectionVector.get();
                    if (sv.isNullAt(rowIdx) || !sv.getBoolean(rowIdx)) {
                        continue;
                    }
                }
                Record record = recordSender.createRecord();
                for (int c = 0; c < numCols; c++) {
                    record.addColumn(toAddaxColumn(vectors[c], types[c], rowIdx));
                }
                recordSender.sendToWriter(record);
                emitted++;
            }
            return emitted;
        }

        @Override
        public void destroy()
        {
            // DefaultEngine holds no explicit closeable resources.
        }
    }

    private static List<String> resolveColumns(Configuration conf, StructType tableSchema)
    {
        List<String> configured = conf.getList(KEY_COLUMN, String.class);
        if (configured == null || configured.isEmpty()) {
            return null;
        }
        if (configured.size() == 1 && "*".equals(configured.get(0).trim())) {
            return null;
        }
        List<String> trimmed = new ArrayList<>(configured.size());
        for (String name : configured) {
            if (name == null || name.isBlank()) {
                throw AddaxException.asAddaxException(CONFIG_ERROR, "column name must not be blank");
            }
            String col = name.trim();
            if (tableSchema.indexOf(col) < 0) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        String.format("column [%s] does not exist in Delta table schema", col));
            }
            trimmed.add(col);
        }
        return trimmed;
    }

    private static StructType buildReadSchema(StructType tableSchema, List<String> columns)
    {
        if (columns == null) {
            return tableSchema;
        }
        List<StructField> fields = new ArrayList<>(columns.size());
        for (String col : columns) {
            int idx = tableSchema.indexOf(col);
            if (idx < 0) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        String.format("column [%s] does not exist in Delta table schema", col));
            }
            fields.add(tableSchema.at(idx));
        }
        return new StructType(fields);
    }

    private static Column toAddaxColumn(ColumnVector vector, DataType type, int rowIdx)
    {
        if (vector.isNullAt(rowIdx)) {
            return nullColumn(type);
        }
        if (type instanceof BooleanType) {
            return new BoolColumn(vector.getBoolean(rowIdx));
        }
        if (type instanceof ByteType) {
            return new LongColumn((long) vector.getByte(rowIdx));
        }
        if (type instanceof ShortType) {
            return new LongColumn((long) vector.getShort(rowIdx));
        }
        if (type instanceof IntegerType) {
            return new LongColumn(vector.getInt(rowIdx));
        }
        if (type instanceof LongType) {
            return new LongColumn(vector.getLong(rowIdx));
        }
        if (type instanceof FloatType) {
            return new DoubleColumn((double) vector.getFloat(rowIdx));
        }
        if (type instanceof DoubleType) {
            return new DoubleColumn(vector.getDouble(rowIdx));
        }
        if (type instanceof DecimalType) {
            return new DoubleColumn(vector.getDecimal(rowIdx));
        }
        if (type instanceof DateType) {
            LocalDate localDate = LocalDate.ofEpochDay(vector.getInt(rowIdx));
            return new DateColumn(Date.valueOf(localDate));
        }
        if (type instanceof TimestampType) {
            long micros = vector.getLong(rowIdx);
            long seconds = Math.floorDiv(micros, 1_000_000L);
            int nanos = (int) (Math.floorMod(micros, 1_000_000L) * 1_000L);
            return new TimestampColumn(Timestamp.from(Instant.ofEpochSecond(seconds, nanos)));
        }
        if (type instanceof TimestampNTZType) {
            long micros = vector.getLong(rowIdx);
            long seconds = Math.floorDiv(micros, 1_000_000L);
            int nanos = (int) (Math.floorMod(micros, 1_000_000L) * 1_000L);
            LocalDateTime ldt = LocalDateTime.ofEpochSecond(seconds, nanos, ZoneOffset.UTC);
            return new TimestampColumn(Timestamp.valueOf(ldt));
        }
        if (type instanceof StringType) {
            return new StringColumn(vector.getString(rowIdx));
        }
        if (type instanceof BinaryType) {
            return new BytesColumn(vector.getBinary(rowIdx));
        }
        if (type instanceof ArrayType || type instanceof MapType || type instanceof StructType) {
            Object javaValue = extractJavaValue(vector, type, rowIdx);
            return new StringColumn(JSON.toJSONString(javaValue, JSONWriter.Feature.WriteMapNullValue));
        }
        return new StringColumn(String.valueOf(vector.getString(rowIdx)));
    }

    private static Column nullColumn(DataType type)
    {
        if (type instanceof BooleanType) {
            return new BoolColumn();
        }
        if (type instanceof ByteType || type instanceof ShortType
                || type instanceof IntegerType || type instanceof LongType) {
            return new LongColumn();
        }
        if (type instanceof FloatType || type instanceof DoubleType || type instanceof DecimalType) {
            return new DoubleColumn();
        }
        if (type instanceof DateType) {
            return new DateColumn();
        }
        if (type instanceof TimestampType || type instanceof TimestampNTZType) {
            return new TimestampColumn();
        }
        if (type instanceof BinaryType) {
            return new BytesColumn();
        }
        return new StringColumn();
    }

    private static Object extractJavaValue(ColumnVector vector, DataType type, int rowIdx)
    {
        if (vector.isNullAt(rowIdx)) {
            return null;
        }
        if (type instanceof BooleanType) {
            return vector.getBoolean(rowIdx);
        }
        if (type instanceof ByteType) {
            return vector.getByte(rowIdx);
        }
        if (type instanceof ShortType) {
            return vector.getShort(rowIdx);
        }
        if (type instanceof IntegerType) {
            return vector.getInt(rowIdx);
        }
        if (type instanceof LongType) {
            return vector.getLong(rowIdx);
        }
        if (type instanceof FloatType) {
            return vector.getFloat(rowIdx);
        }
        if (type instanceof DoubleType) {
            return vector.getDouble(rowIdx);
        }
        if (type instanceof DecimalType) {
            return vector.getDecimal(rowIdx);
        }
        if (type instanceof DateType) {
            return LocalDate.ofEpochDay(vector.getInt(rowIdx)).toString();
        }
        if (type instanceof TimestampType) {
            long micros = vector.getLong(rowIdx);
            long seconds = Math.floorDiv(micros, 1_000_000L);
            int nanos = (int) (Math.floorMod(micros, 1_000_000L) * 1_000L);
            return Instant.ofEpochSecond(seconds, nanos).toString();
        }
        if (type instanceof TimestampNTZType) {
            long micros = vector.getLong(rowIdx);
            long seconds = Math.floorDiv(micros, 1_000_000L);
            int nanos = (int) (Math.floorMod(micros, 1_000_000L) * 1_000L);
            return LocalDateTime.ofEpochSecond(seconds, nanos, ZoneOffset.UTC).toString();
        }
        if (type instanceof StringType) {
            return vector.getString(rowIdx);
        }
        if (type instanceof BinaryType) {
            return vector.getBinary(rowIdx);
        }
        if (type instanceof ArrayType arrayType) {
            ArrayValue array = vector.getArray(rowIdx);
            int len = array.getSize();
            ColumnVector elements = array.getElements();
            List<Object> list = new ArrayList<>(len);
            for (int i = 0; i < len; i++) {
                list.add(extractJavaValue(elements, arrayType.getElementType(), i));
            }
            return list;
        }
        if (type instanceof MapType mapType) {
            MapValue mapValue = vector.getMap(rowIdx);
            int len = mapValue.getSize();
            ColumnVector keys = mapValue.getKeys();
            ColumnVector values = mapValue.getValues();
            Map<Object, Object> map = new LinkedHashMap<>(len);
            for (int i = 0; i < len; i++) {
                Object k = extractJavaValue(keys, mapType.getKeyType(), i);
                Object v = extractJavaValue(values, mapType.getValueType(), i);
                map.put(k, v);
            }
            return map;
        }
        if (type instanceof StructType structType) {
            Map<String, Object> structMap = new LinkedHashMap<>(structType.length());
            for (int i = 0; i < structType.length(); i++) {
                StructField field = structType.at(i);
                structMap.put(field.getName(), extractJavaValue(vector.getChild(i), field.getDataType(), rowIdx));
            }
            return structMap;
        }
        return vector.getString(rowIdx);
    }
}
