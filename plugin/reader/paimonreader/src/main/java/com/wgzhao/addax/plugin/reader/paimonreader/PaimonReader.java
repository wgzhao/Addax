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

package com.wgzhao.addax.plugin.reader.paimonreader;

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
import org.apache.commons.lang3.StringUtils;
import org.apache.paimon.Snapshot;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.DataGetters;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalMap;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.table.source.TableRead;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.DecimalType;
import org.apache.paimon.types.LocalZonedTimestampType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.MultisetType;
import org.apache.paimon.types.RowKind;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.TimestampType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.sql.Date;
import java.sql.Time;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import static com.wgzhao.addax.core.spi.ErrorCode.CONFIG_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.IO_ERROR;

/**
 * Apache Paimon reader plugin.
 * <p>
 * Plans {@link Split}s once in {@link Job#split(int)} against a consistent snapshot and distributes
 * them across reader tasks for parallel execution. Supports full table reads, configured-order
 * column projection, snapshot time-travel ({@code snapshotId}), tag reads ({@code tagName}),
 * delta-only incremental batch reads ({@code startSnapshotId} exclusive to {@code endSnapshotId}
 * inclusive), and arbitrary dynamic Paimon read options via {@code scanOptions}.
 * <p>
 * Note: Addax batch records do not carry retraction semantics. Incremental reads therefore use
 * Paimon's {@code delta} scan mode (which reads newly added data files in the range without
 * merging multiple updates of the same key or reflecting deletes), and any retraction rows
 * ({@code UPDATE_BEFORE}/{@code DELETE}) emitted by custom {@code scanOptions} are skipped.
 */
public class PaimonReader
        extends Reader
{
    private static final String KEY_COLUMN = "column";
    private static final String KEY_SNAPSHOT_ID = "snapshotId";
    private static final String KEY_TAG_NAME = "tagName";
    private static final String KEY_START_SNAPSHOT_ID = "startSnapshotId";
    private static final String KEY_END_SNAPSHOT_ID = "endSnapshotId";
    private static final String KEY_INCREMENTAL_SCAN_MODE = "incrementalScanMode";
    private static final String KEY_SCAN_OPTIONS = "scanOptions";
    private static final String KEY_EMPTY_SPLIT = "__emptySplit";
    private static final String KEY_SPLIT_TOKEN = "__splitToken";
    private static final Set<String> INCREMENTAL_SCAN_MODES = Set.of("delta");

    /**
     * Holds planned splits in-JVM between {@link Job#split(int)} and {@link Task#startRead(RecordSender)}
     * so tasks never deserialize untrusted Java objects from job JSON or incur Base64 bloat.
     * <p>
     * Single-JVM contract: assumes {@link Job} and every {@link Task} run in the same JVM and share
     * the same plugin classloader (which holds today because {@code LoadUtil} caches one {@code JarLoader}
     * per plugin and the server spawns one Engine JVM per job). On fail-fast {@code shutdownNow()},
     * {@link Job#destroy()} may clear tokens while a straggler task is still starting, which can surface
     * a secondary "missing planned paimon splits" error behind the root failure.
     */
    private static final ConcurrentHashMap<String, List<Split>> SPLIT_REGISTRY = new ConcurrentHashMap<>();

    /** Job. */
    public static class Job
            extends Reader.Job
    {
        private static final Logger LOG = LoggerFactory.getLogger(Job.class);

        private Configuration conf;
        private Identifier identifier;
        private Table table;
        private int[] projection;
        private boolean emptyScan;
        private final List<String> registeredTokens = new ArrayList<>();

        @Override
        public void init()
        {
            this.conf = this.getPluginJobConf();
            // Clear internal keys so user-supplied JSON cannot spoof split state.
            // Configuration.remove() throws if the key is absent, so guard with get().
            if (this.conf.get(KEY_EMPTY_SPLIT) != null) {
                this.conf.remove(KEY_EMPTY_SPLIT);
            }
            if (this.conf.get(KEY_SPLIT_TOKEN) != null) {
                this.conf.remove(KEY_SPLIT_TOKEN);
            }

            this.identifier = PaimonHelper.getIdentifier(conf);
            validateScanConfig(conf);

            try (Catalog catalog = PaimonHelper.openCatalog(conf)) {
                Table baseTable = catalog.getTable(identifier);
                ScanTarget target = applyScanOptions(baseTable, conf, identifier.getFullName());
                this.emptyScan = target.empty();
                this.table = target.table();
                this.projection = resolveProjection(conf, this.table.rowType(), identifier.getFullName());
            }
            catch (AddaxException e) {
                throw e;
            }
            catch (Exception e) {
                throw AddaxException.asAddaxException(IO_ERROR,
                        "failed to initialize paimon table [" + identifier.getFullName() + "]", e);
            }
        }

        @Override
        public List<Configuration> split(int adviceNumber)
        {
            if (emptyScan) {
                LOG.info("table [{}] scan range is empty, emitting a single empty task", identifier.getFullName());
                return emptySlice();
            }

            ReadBuilder readBuilder = buildReadBuilder(table, projection);
            List<Split> splits;
            try {
                splits = readBuilder.newScan().plan().splits();
            }
            catch (IllegalArgumentException e) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        "invalid paimon scan configuration for table [" + identifier.getFullName() + "]: " + e.getMessage(), e);
            }
            catch (Exception e) {
                throw AddaxException.asAddaxException(IO_ERROR,
                        "failed to plan paimon splits for table [" + identifier.getFullName() + "]", e);
            }

            if (splits == null || splits.isEmpty()) {
                LOG.info("table [{}] produced 0 splits, emitting a single empty task", identifier.getFullName());
                return emptySlice();
            }

            // Plan splits once in Job and partition them round-robin across channels so every task
            // reads a disjoint subset of splits from the same planned snapshot.
            int taskCount = Math.min(Math.max(1, adviceNumber), splits.size());
            List<List<Split>> buckets = new ArrayList<>(taskCount);
            for (int i = 0; i < taskCount; i++) {
                buckets.add(new ArrayList<>());
            }
            for (int i = 0; i < splits.size(); i++) {
                buckets.get(i % taskCount).add(splits.get(i));
            }

            LOG.info("planned {} paimon split(s) for table [{}] across {} task(s)",
                    splits.size(), identifier.getFullName(), taskCount);

            List<Configuration> slices = new ArrayList<>(taskCount);
            for (List<Split> bucket : buckets) {
                String token = UUID.randomUUID().toString();
                SPLIT_REGISTRY.put(token, bucket);
                registeredTokens.add(token);

                Configuration slice = conf.clone();
                slice.set(KEY_SPLIT_TOKEN, token);
                slices.add(slice);
            }
            return slices;
        }

        private List<Configuration> emptySlice()
        {
            Configuration slice = conf.clone();
            slice.set(KEY_EMPTY_SPLIT, true);
            return List.of(slice);
        }

        @Override
        public void destroy()
        {
            for (String token : registeredTokens) {
                SPLIT_REGISTRY.remove(token);
            }
            registeredTokens.clear();
        }
    }

    /** Task. */
    public static class Task
            extends Reader.Task
    {
        private static final Logger LOG = LoggerFactory.getLogger(Task.class);

        private Configuration conf;
        private Identifier identifier;
        private TableRead tableRead;
        private DataType[] readTypes;

        @Override
        public void init()
        {
            this.conf = this.getPluginJobConf();
            this.identifier = PaimonHelper.getIdentifier(conf);

            if (Boolean.TRUE.equals(conf.getBool(KEY_EMPTY_SPLIT, false))) {
                return;
            }

            try (Catalog catalog = PaimonHelper.openCatalog(conf)) {
                Table baseTable = catalog.getTable(identifier);
                // Splits were already planned against a fixed snapshot in Job.split(); Task only
                // applies user scanOptions for TableRead behavior without re-querying latestSnapshot().
                Table table = applyReadOptions(baseTable, conf);
                int[] projection = resolveProjection(conf, table.rowType(), identifier.getFullName());
                ReadBuilder readBuilder = buildReadBuilder(table, projection);
                this.readTypes = readBuilder.readType().getFieldTypes().toArray(new DataType[0]);
                this.tableRead = readBuilder.newRead();
            }
            catch (AddaxException e) {
                throw e;
            }
            catch (Exception e) {
                throw AddaxException.asAddaxException(IO_ERROR,
                        "failed to initialize paimon reader task for table [" + identifier.getFullName() + "]", e);
            }
        }

        @Override
        public void startRead(RecordSender recordSender)
        {
            if (Boolean.TRUE.equals(conf.getBool(KEY_EMPTY_SPLIT, false))) {
                LOG.info("empty split for table [{}], nothing to read", identifier.getFullName());
                return;
            }

            String token = conf.getString(KEY_SPLIT_TOKEN);
            List<Split> splits = StringUtils.isBlank(token) ? null : SPLIT_REGISTRY.get(token);
            if (splits == null) {
                throw AddaxException.asAddaxException(IO_ERROR,
                        "missing planned paimon splits for table [" + identifier.getFullName() + "]");
            }

            long count = 0;
            long skippedRetractions = 0;
            try (RecordReader<InternalRow> reader = tableRead.createReader(splits)) {
                RecordReader.RecordIterator<InternalRow> batch;
                while ((batch = reader.readBatch()) != null) {
                    try {
                        InternalRow row;
                        while ((row = batch.next()) != null) {
                            RowKind kind = row.getRowKind();
                            if (kind == RowKind.UPDATE_BEFORE || kind == RowKind.DELETE) {
                                skippedRetractions++;
                                continue;
                            }
                            Record record = recordSender.createRecord();
                            for (int i = 0; i < readTypes.length; i++) {
                                record.addColumn(toColumn(row, i, readTypes[i]));
                            }
                            recordSender.sendToWriter(record);
                            count++;
                        }
                    }
                    finally {
                        batch.releaseBatch();
                    }
                }
            }
            catch (AddaxException e) {
                throw e;
            }
            catch (Exception e) {
                throw AddaxException.asAddaxException(IO_ERROR,
                        "failed to read paimon table [" + identifier.getFullName() + "]", e);
            }

            if (skippedRetractions > 0) {
                LOG.warn("skipped {} retraction row(s) (UPDATE_BEFORE/DELETE) from [{}]",
                        skippedRetractions, identifier.getFullName());
            }
            LOG.info("task end, read {} row(s) from [{}]", count, identifier.getFullName());
        }

        @Override
        public void destroy()
        {
        }
    }

    private static void validateScanConfig(Configuration conf)
    {
        Long snapshotId = conf.getLong(KEY_SNAPSHOT_ID);
        String tagName = conf.getString(KEY_TAG_NAME);
        Long startSnapshotId = conf.getLong(KEY_START_SNAPSHOT_ID);
        Long endSnapshotId = conf.getLong(KEY_END_SNAPSHOT_ID);
        String incrementalScanMode = conf.getString(KEY_INCREMENTAL_SCAN_MODE);

        int modeCount = 0;
        if (snapshotId != null) {
            modeCount++;
        }
        if (StringUtils.isNotBlank(tagName)) {
            modeCount++;
        }
        if (startSnapshotId != null || endSnapshotId != null) {
            modeCount++;
        }
        if (modeCount > 1) {
            throw AddaxException.asAddaxException(CONFIG_ERROR,
                    "snapshotId, tagName, and startSnapshotId/endSnapshotId are mutually exclusive");
        }
        if (endSnapshotId != null && startSnapshotId == null) {
            throw AddaxException.asAddaxException(CONFIG_ERROR, "endSnapshotId requires startSnapshotId");
        }
        if (startSnapshotId != null && endSnapshotId != null && endSnapshotId < startSnapshotId) {
            throw AddaxException.asAddaxException(CONFIG_ERROR,
                    String.format("endSnapshotId [%d] must be greater than or equal to startSnapshotId [%d]",
                            endSnapshotId, startSnapshotId));
        }
        if (StringUtils.isNotBlank(incrementalScanMode)) {
            if (startSnapshotId == null) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        "incrementalScanMode requires startSnapshotId");
            }
            String normalized = incrementalScanMode.trim().toLowerCase(Locale.ROOT);
            if (!INCREMENTAL_SCAN_MODES.contains(normalized)) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        String.format("incrementalScanMode [%s] is not supported; batch incremental reads only support %s",
                                incrementalScanMode, INCREMENTAL_SCAN_MODES));
            }
        }
    }

    private static ScanTarget applyScanOptions(Table table, Configuration conf, String tableName)
    {
        Map<String, String> dynamicOptions = extractScanOptions(conf);

        Long snapshotId = conf.getLong(KEY_SNAPSHOT_ID);
        String tagName = conf.getString(KEY_TAG_NAME);
        Long startSnapshotId = conf.getLong(KEY_START_SNAPSHOT_ID);
        Long endSnapshotId = conf.getLong(KEY_END_SNAPSHOT_ID);

        if (snapshotId != null) {
            dynamicOptions.put("scan.snapshot-id", String.valueOf(snapshotId));
        }
        else if (StringUtils.isNotBlank(tagName)) {
            dynamicOptions.put("scan.tag-name", tagName.trim());
        }
        else if (startSnapshotId != null) {
            Optional<Snapshot> latest = table.latestSnapshot();
            if (latest.isEmpty()) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        String.format("startSnapshotId [%d] is invalid because table [%s] has no snapshots",
                                startSnapshotId, tableName));
            }
            long latestId = latest.get().id();
            if (startSnapshotId > latestId) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        String.format("startSnapshotId [%d] exceeds latest snapshot [%d] in table [%s]",
                                startSnapshotId, latestId, tableName));
            }
            long effectiveEnd;
            if (endSnapshotId != null) {
                if (endSnapshotId > latestId) {
                    throw AddaxException.asAddaxException(CONFIG_ERROR,
                            String.format("endSnapshotId [%d] exceeds latest snapshot [%d] in table [%s]",
                                    endSnapshotId, latestId, tableName));
                }
                effectiveEnd = endSnapshotId;
            }
            else {
                effectiveEnd = latestId;
            }
            if (effectiveEnd == startSnapshotId) {
                return new ScanTarget(table, true);
            }
            dynamicOptions.put("incremental-between", startSnapshotId + "," + effectiveEnd);
            // Force delta mode so tables with changelog-producer do not silently turn retractions into inserts.
            dynamicOptions.put("incremental-between-scan-mode", "delta");
        }

        Table effectiveTable = dynamicOptions.isEmpty() ? table : table.copy(dynamicOptions);
        return new ScanTarget(effectiveTable, false);
    }

    private static Table applyReadOptions(Table table, Configuration conf)
    {
        Map<String, String> dynamicOptions = extractScanOptions(conf);
        return dynamicOptions.isEmpty() ? table : table.copy(dynamicOptions);
    }

    private static Map<String, String> extractScanOptions(Configuration conf)
    {
        Map<String, String> dynamicOptions = new LinkedHashMap<>();
        Map<String, Object> rawScanOptions = conf.getMap(KEY_SCAN_OPTIONS);
        if (rawScanOptions != null) {
            rawScanOptions.forEach((k, v) -> {
                if (v != null) {
                    dynamicOptions.put(k, String.valueOf(v));
                }
            });
        }
        return dynamicOptions;
    }

    private static ReadBuilder buildReadBuilder(Table table, int[] projection)
    {
        ReadBuilder readBuilder = table.newReadBuilder();
        if (projection != null) {
            readBuilder.withProjection(projection);
        }
        return readBuilder;
    }

    private static int[] resolveProjection(Configuration conf, RowType rowType, String tableName)
    {
        List<String> configured = conf.getList(KEY_COLUMN, String.class);
        if (configured == null || configured.isEmpty()) {
            return null;
        }
        if (configured.size() == 1 && "*".equals(configured.get(0).trim())) {
            return null;
        }

        List<DataField> fields = rowType.getFields();
        Map<String, Integer> exact = new HashMap<>(fields.size());
        Map<String, Integer> lower = new HashMap<>(fields.size());
        for (int i = 0; i < fields.size(); i++) {
            String fieldName = fields.get(i).name();
            exact.put(fieldName, i);
            lower.putIfAbsent(fieldName.toLowerCase(Locale.ROOT), i);
        }

        int[] projection = new int[configured.size()];
        for (int i = 0; i < configured.size(); i++) {
            String raw = configured.get(i);
            if (raw == null || raw.isBlank()) {
                throw AddaxException.asAddaxException(CONFIG_ERROR, "column name must not be blank");
            }
            String col = raw.trim();
            Integer index = exact.get(col);
            if (index == null) {
                index = lower.get(col.toLowerCase(Locale.ROOT));
            }
            if (index == null) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        String.format("column [%s] does not exist in paimon table [%s]", col, tableName));
            }
            projection[i] = index;
        }
        return projection;
    }

    private static Column toColumn(InternalRow row, int pos, DataType type)
    {
        if (row.isNullAt(pos)) {
            return nullColumn(type);
        }
        return switch (type.getTypeRoot()) {
            case BOOLEAN -> new BoolColumn(row.getBoolean(pos));
            case TINYINT -> new LongColumn((long) row.getByte(pos));
            case SMALLINT -> new LongColumn((long) row.getShort(pos));
            case INTEGER -> new LongColumn(row.getInt(pos));
            case BIGINT -> new LongColumn(row.getLong(pos));
            case FLOAT -> new DoubleColumn(row.getFloat(pos));
            case DOUBLE -> new DoubleColumn(row.getDouble(pos));
            case DECIMAL -> {
                DecimalType decimalType = (DecimalType) type;
                yield new DoubleColumn(row.getDecimal(pos, decimalType.getPrecision(), decimalType.getScale()).toBigDecimal());
            }
            case CHAR, VARCHAR -> new StringColumn(row.getString(pos).toString());
            case BINARY, VARBINARY -> new BytesColumn(row.getBinary(pos));
            case DATE -> new DateColumn(Date.valueOf(LocalDate.ofEpochDay(row.getInt(pos))));
            case TIME_WITHOUT_TIME_ZONE -> toTimeColumn(row.getInt(pos));
            case TIMESTAMP_WITHOUT_TIME_ZONE -> {
                int precision = ((TimestampType) type).getPrecision();
                yield new TimestampColumn(row.getTimestamp(pos, precision).toSQLTimestamp());
            }
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE -> {
                int precision = ((LocalZonedTimestampType) type).getPrecision();
                yield new TimestampColumn(row.getTimestamp(pos, precision).toSQLTimestamp());
            }
            case ARRAY -> new StringColumn(JSON.toJSONString(
                    toJavaArray(row.getArray(pos), ((ArrayType) type).getElementType()),
                    JSONWriter.Feature.WriteMapNullValue));
            case MAP -> {
                MapType mapType = (MapType) type;
                yield new StringColumn(JSON.toJSONString(
                        toJavaMap(row.getMap(pos), mapType.getKeyType(), mapType.getValueType()),
                        JSONWriter.Feature.WriteMapNullValue));
            }
            case MULTISET -> {
                MultisetType multisetType = (MultisetType) type;
                yield new StringColumn(JSON.toJSONString(
                        toJavaMap(row.getMap(pos), multisetType.getElementType(), DataTypes.INT()),
                        JSONWriter.Feature.WriteMapNullValue));
            }
            case ROW -> {
                RowType rowType = (RowType) type;
                yield new StringColumn(JSON.toJSONString(
                        toJavaRow(row.getRow(pos, rowType.getFieldCount()), rowType),
                        JSONWriter.Feature.WriteMapNullValue));
            }
            default -> throw AddaxException.asAddaxException(CONFIG_ERROR,
                    String.format("unsupported paimon data type [%s] (%s)", type, type.getTypeRoot()));
        };
    }

    private static Column nullColumn(DataType type)
    {
        return switch (type.getTypeRoot()) {
            case BOOLEAN -> new BoolColumn();
            case TINYINT, SMALLINT, INTEGER, BIGINT -> new LongColumn();
            case FLOAT, DOUBLE, DECIMAL -> new DoubleColumn();
            case DATE, TIME_WITHOUT_TIME_ZONE -> new DateColumn();
            case TIMESTAMP_WITHOUT_TIME_ZONE, TIMESTAMP_WITH_LOCAL_TIME_ZONE -> new TimestampColumn();
            case BINARY, VARBINARY -> new BytesColumn();
            default -> new StringColumn();
        };
    }

    private static Column toTimeColumn(int millisOfDay)
    {
        LocalTime lt = LocalTime.ofNanoOfDay(millisOfDay * 1_000_000L);
        DateColumn column = new DateColumn(Time.valueOf(lt));
        column.setNanos(lt.getNano());
        return column;
    }

    private static List<Object> toJavaArray(InternalArray array, DataType elementType)
    {
        List<Object> result = new ArrayList<>(array.size());
        for (int i = 0; i < array.size(); i++) {
            result.add(readJavaValue(array, i, elementType));
        }
        return result;
    }

    private static Map<Object, Object> toJavaMap(InternalMap map, DataType keyType, DataType valueType)
    {
        Map<Object, Object> result = new LinkedHashMap<>(map.size());
        InternalArray keys = map.keyArray();
        InternalArray values = map.valueArray();
        for (int i = 0; i < map.size(); i++) {
            result.put(readJavaValue(keys, i, keyType), readJavaValue(values, i, valueType));
        }
        return result;
    }

    private static Map<String, Object> toJavaRow(InternalRow row, RowType rowType)
    {
        List<DataField> fields = rowType.getFields();
        Map<String, Object> result = new LinkedHashMap<>(fields.size());
        for (int i = 0; i < fields.size(); i++) {
            DataField field = fields.get(i);
            result.put(field.name(), readJavaValue(row, i, field.type()));
        }
        return result;
    }

    private static Object readJavaValue(DataGetters getters, int pos, DataType type)
    {
        if (getters.isNullAt(pos)) {
            return null;
        }
        return switch (type.getTypeRoot()) {
            case BOOLEAN -> getters.getBoolean(pos);
            case TINYINT -> getters.getByte(pos);
            case SMALLINT -> getters.getShort(pos);
            case INTEGER -> getters.getInt(pos);
            case BIGINT -> getters.getLong(pos);
            case FLOAT -> getters.getFloat(pos);
            case DOUBLE -> getters.getDouble(pos);
            case DECIMAL -> {
                DecimalType decimalType = (DecimalType) type;
                yield getters.getDecimal(pos, decimalType.getPrecision(), decimalType.getScale()).toBigDecimal();
            }
            case CHAR, VARCHAR -> getters.getString(pos).toString();
            case BINARY, VARBINARY -> getters.getBinary(pos);
            case DATE -> LocalDate.ofEpochDay(getters.getInt(pos)).toString();
            case TIME_WITHOUT_TIME_ZONE -> LocalTime.ofNanoOfDay(getters.getInt(pos) * 1_000_000L).toString();
            case TIMESTAMP_WITHOUT_TIME_ZONE -> {
                int precision = ((TimestampType) type).getPrecision();
                yield getters.getTimestamp(pos, precision).toSQLTimestamp().toString();
            }
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE -> {
                int precision = ((LocalZonedTimestampType) type).getPrecision();
                yield getters.getTimestamp(pos, precision).toSQLTimestamp().toString();
            }
            case ARRAY -> toJavaArray(getters.getArray(pos), ((ArrayType) type).getElementType());
            case MAP -> {
                MapType mapType = (MapType) type;
                yield toJavaMap(getters.getMap(pos), mapType.getKeyType(), mapType.getValueType());
            }
            case MULTISET -> {
                MultisetType multisetType = (MultisetType) type;
                yield toJavaMap(getters.getMap(pos), multisetType.getElementType(), DataTypes.INT());
            }
            case ROW -> {
                RowType rowType = (RowType) type;
                yield toJavaRow(getters.getRow(pos, rowType.getFieldCount()), rowType);
            }
            default -> throw AddaxException.asAddaxException(CONFIG_ERROR,
                    String.format("unsupported paimon data type [%s] (%s)", type, type.getTypeRoot()));
        };
    }

    private record ScanTarget(Table table, boolean empty) {}
}
