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

package com.wgzhao.addax.plugin.reader.icebergreader;

import com.alibaba.fastjson2.JSON;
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
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.types.Type;
import org.apache.iceberg.types.Types;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.sql.Date;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.wgzhao.addax.core.spi.ErrorCode.CONFIG_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.IO_ERROR;

/**
 * Apache Iceberg reader plugin.
 * <p>
 * Supports full/snapshot reads via {@code snapshotId} (respecting V2 delete files and historical
 * schemas) and append-only incremental reads via {@code startSnapshotId} (exclusive) and optional
 * {@code endSnapshotId} (inclusive). Incremental reads use Iceberg's {@code appendsBetween}/
 * {@code appendsAfter} scan, which collects appended data files only and does not apply V2 delete
 * files.
 */
public class IcebergReader
        extends Reader
{
    private static final String KEY_COLUMN = "column";
    private static final String KEY_SNAPSHOT_ID = "snapshotId";
    private static final String KEY_PINNED_SNAPSHOT_ID = "pinnedSnapshotId";
    private static final String KEY_START_SNAPSHOT_ID = "startSnapshotId";
    private static final String KEY_END_SNAPSHOT_ID = "endSnapshotId";
    private static final String KEY_EMPTY_SPLIT = "emptySplit";

    /** Job. */
    public static class Job
            extends Reader.Job
    {
        private static final Logger LOG = LoggerFactory.getLogger(Job.class);
        private Configuration conf;
        private Catalog catalog;
        private Table table;
        private String tableName;

        @Override
        public void init()
        {
            this.conf = this.getPluginJobConf();
            this.catalog = IcebergHelper.getCatalog(conf);
            this.tableName = IcebergHelper.getTableName(conf);
            this.table = catalog.loadTable(TableIdentifier.of(tableName.split("\\.")));

            Long snapshotId = conf.getLong(KEY_SNAPSHOT_ID);
            Long startSnapshotId = conf.getLong(KEY_START_SNAPSHOT_ID);
            Long endSnapshotId = conf.getLong(KEY_END_SNAPSHOT_ID);

            if (snapshotId != null && (startSnapshotId != null || endSnapshotId != null)) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        "snapshotId cannot be combined with startSnapshotId or endSnapshotId");
            }
            if (endSnapshotId != null && startSnapshotId == null) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        "endSnapshotId requires startSnapshotId");
            }

            // Pin the current snapshot once in Job so all tasks observe a consistent snapshot,
            // while keeping KEY_SNAPSHOT_ID reserved for explicit time-travel reads so default
            // reads still project against the table's current evolved schema.
            if (snapshotId == null && startSnapshotId == null) {
                Snapshot current = table.currentSnapshot();
                if (current != null) {
                    conf.set(KEY_PINNED_SNAPSHOT_ID, current.snapshotId());
                }
            }
            else if (startSnapshotId != null && endSnapshotId == null) {
                Snapshot current = table.currentSnapshot();
                if (current != null) {
                    conf.set(KEY_END_SNAPSHOT_ID, current.snapshotId());
                }
            }

            TargetSchema targetSchema = resolveTargetSchema(table, conf, tableName);
            List<String> columns = resolveColumns(conf, targetSchema);
            if (columns != null) {
                conf.set(KEY_COLUMN, columns);
            }
        }

        @Override
        public List<Configuration> split(int adviceNumber)
        {
            if (table.currentSnapshot() == null && conf.getLong(KEY_SNAPSHOT_ID) == null
                    && conf.getLong(KEY_PINNED_SNAPSHOT_ID) == null
                    && conf.getLong(KEY_START_SNAPSHOT_ID) == null) {
                LOG.info("table [{}] has no snapshots, emitting a single empty task", tableName);
                Configuration slice = conf.clone();
                slice.set(KEY_EMPTY_SPLIT, true);
                return List.of(slice);
            }

            // IcebergGenerics.read() scans the whole configured table scan rather than an arbitrary
            // FileScanTask subset, so emitting one task avoids duplicating rows across channels.
            if (adviceNumber > 1) {
                LOG.info("icebergreader currently runs with a single scan task for table [{}] (requested adviceNumber={})",
                        tableName, adviceNumber);
            }

            int taskCount = countPlanTasks();
            Configuration slice = conf.clone();
            if (taskCount == 0) {
                slice.set(KEY_EMPTY_SPLIT, true);
            }
            return List.of(slice);
        }

        private int countPlanTasks()
        {
            TargetSchema targetSchema = resolveTargetSchema(table, conf, tableName);
            List<String> columns = resolveColumns(conf, targetSchema);
            Schema projectedSchema = columns == null ? targetSchema.schema() : targetSchema.schema().select(columns);
            TableScan scan = buildTableScan(table, conf, projectedSchema);
            int count = 0;
            try (CloseableIterable<FileScanTask> tasks = scan.planFiles()) {
                for (FileScanTask ignored : tasks) {
                    count++;
                }
            }
            catch (IOException e) {
                throw AddaxException.asAddaxException(IO_ERROR, "failed to plan iceberg files for " + tableName, e);
            }
            return count;
        }

        @Override
        public void destroy()
        {
            IcebergHelper.closeCatalog(catalog);
        }
    }

    /** Task. */
    public static class Task
            extends Reader.Task
    {
        private static final Logger LOG = LoggerFactory.getLogger(Task.class);

        private Configuration conf;
        private Catalog catalog;
        private Table table;
        private String tableName;
        private Schema projectedSchema;
        private List<OutputField> outputFields;

        @Override
        public void init()
        {
            this.conf = this.getPluginJobConf();
            this.catalog = IcebergHelper.getCatalog(conf);
            this.tableName = IcebergHelper.getTableName(conf);
            this.table = catalog.loadTable(TableIdentifier.of(tableName.split("\\.")));

            // Derive projection from the target schema (snapshot schema for historical reads,
            // current table schema for default reads) so column indices always stay aligned.
            TargetSchema targetSchema = resolveTargetSchema(table, conf, tableName);
            List<String> columns = resolveColumns(conf, targetSchema);
            this.projectedSchema = columns == null ? targetSchema.schema() : targetSchema.schema().select(columns);
            this.outputFields = buildOutputFields(this.projectedSchema, columns);
        }

        @Override
        public void startRead(RecordSender recordSender)
        {
            if (Boolean.TRUE.equals(conf.getBool(KEY_EMPTY_SPLIT, false))) {
                LOG.info("empty split for table [{}], nothing to read", tableName);
                return;
            }

            // Pass the exact projectedSchema via project() rather than select() so the scan and
            // outputFields always share the same column layout.
            IcebergGenerics.ScanBuilder builder = IcebergGenerics.read(table)
                    .project(projectedSchema);

            Long snapshotId = conf.getLong(KEY_SNAPSHOT_ID);
            Long pinnedSnapshotId = conf.getLong(KEY_PINNED_SNAPSHOT_ID);
            Long startSnapshotId = conf.getLong(KEY_START_SNAPSHOT_ID);
            Long endSnapshotId = conf.getLong(KEY_END_SNAPSHOT_ID);

            if (snapshotId != null) {
                builder.useSnapshot(snapshotId);
            }
            else if (pinnedSnapshotId != null) {
                builder.useSnapshot(pinnedSnapshotId);
            }
            else if (startSnapshotId != null && endSnapshotId != null) {
                // Append-only incremental scan: startSnapshotId is exclusive, endSnapshotId is
                // inclusive, and V2 delete files are not applied by Iceberg's IncrementalDataTableScan.
                builder.appendsBetween(startSnapshotId, endSnapshotId);
            }
            else if (startSnapshotId != null) {
                builder.appendsAfter(startSnapshotId);
            }

            long count = 0;
            try (CloseableIterable<org.apache.iceberg.data.Record> records = builder.build()) {
                for (org.apache.iceberg.data.Record row : records) {
                    Record record = recordSender.createRecord();
                    for (OutputField field : outputFields) {
                        record.addColumn(toColumn(row.get(field.index()), field.type()));
                    }
                    recordSender.sendToWriter(record);
                    count++;
                }
            }
            catch (IOException e) {
                throw AddaxException.asAddaxException(IO_ERROR, "failed to read iceberg table " + tableName, e);
            }

            LOG.info("task end, read {} row(s) from [{}]", count, tableName);
        }

        @Override
        public void destroy()
        {
            IcebergHelper.closeCatalog(catalog);
        }
    }

    private static TargetSchema resolveTargetSchema(Table table, Configuration conf, String tableName)
    {
        Long snapshotId = conf.getLong(KEY_SNAPSHOT_ID);
        Long startSnapshotId = conf.getLong(KEY_START_SNAPSHOT_ID);
        Long endSnapshotId = conf.getLong(KEY_END_SNAPSHOT_ID);

        if (snapshotId != null) {
            Snapshot snapshot = table.snapshot(snapshotId);
            if (snapshot == null) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        String.format("snapshotId [%d] does not exist in table [%s]", snapshotId, tableName));
            }
            return new TargetSchema(schemaForSnapshot(table, snapshot), "target snapshot schema");
        }
        if (startSnapshotId != null) {
            if (table.snapshot(startSnapshotId) == null) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        String.format("startSnapshotId [%d] does not exist in table [%s]", startSnapshotId, tableName));
            }
            if (endSnapshotId != null) {
                Snapshot endSnapshot = table.snapshot(endSnapshotId);
                if (endSnapshot == null) {
                    throw AddaxException.asAddaxException(CONFIG_ERROR,
                            String.format("endSnapshotId [%d] does not exist in table [%s]", endSnapshotId, tableName));
                }
                return new TargetSchema(schemaForSnapshot(table, endSnapshot), "target snapshot schema");
            }
        }
        return new TargetSchema(table.schema(), "iceberg table schema");
    }

    private static Schema schemaForSnapshot(Table table, Snapshot snapshot)
    {
        Integer schemaId = snapshot.schemaId();
        if (schemaId != null) {
            Schema schema = table.schemas().get(schemaId);
            if (schema != null) {
                return schema;
            }
        }
        return table.schema();
    }

    private static TableScan buildTableScan(Table table, Configuration conf, Schema projectedSchema)
    {
        TableScan scan = table.newScan().project(projectedSchema);

        Long snapshotId = conf.getLong(KEY_SNAPSHOT_ID);
        Long pinnedSnapshotId = conf.getLong(KEY_PINNED_SNAPSHOT_ID);
        Long startSnapshotId = conf.getLong(KEY_START_SNAPSHOT_ID);
        Long endSnapshotId = conf.getLong(KEY_END_SNAPSHOT_ID);

        if (snapshotId != null) {
            scan = scan.useSnapshot(snapshotId);
        }
        else if (pinnedSnapshotId != null) {
            scan = scan.useSnapshot(pinnedSnapshotId);
        }
        else if (startSnapshotId != null && endSnapshotId != null) {
            scan = scan.appendsBetween(startSnapshotId, endSnapshotId);
        }
        else if (startSnapshotId != null) {
            scan = scan.appendsAfter(startSnapshotId);
        }
        return scan;
    }

    private static List<String> resolveColumns(Configuration conf, TargetSchema targetSchema)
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
            if (targetSchema.schema().asStruct().field(col) == null) {
                if (targetSchema.schema().findField(col) != null) {
                    throw AddaxException.asAddaxException(CONFIG_ERROR,
                            String.format("nested column [%s] is not supported; specify top-level column names only", col));
                }
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        String.format("column [%s] does not exist in %s", col, targetSchema.description()));
            }
            trimmed.add(col);
        }
        return trimmed;
    }

    private static List<OutputField> buildOutputFields(Schema projectedSchema, List<String> configuredColumns)
    {
        List<Types.NestedField> fields = projectedSchema.columns();
        if (configuredColumns == null) {
            List<OutputField> result = new ArrayList<>(fields.size());
            for (int i = 0; i < fields.size(); i++) {
                result.add(new OutputField(i, fields.get(i).type()));
            }
            return result;
        }

        // Schema.select() returns fields in table schema order; map back to the user's configured
        // column order so output columns match the job configuration.
        Map<String, OutputField> byName = new HashMap<>(fields.size());
        for (int i = 0; i < fields.size(); i++) {
            Types.NestedField field = fields.get(i);
            byName.put(field.name(), new OutputField(i, field.type()));
        }
        List<OutputField> result = new ArrayList<>(configuredColumns.size());
        for (String col : configuredColumns) {
            OutputField mapped = byName.get(col);
            if (mapped == null) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        String.format("column [%s] is missing from projected iceberg schema", col));
            }
            result.add(mapped);
        }
        return result;
    }

    private static Column toColumn(Object value, Type type)
    {
        if (value == null) {
            return nullColumn(type);
        }
        if (type.isPrimitiveType()) {
            return switch (type.typeId()) {
                case BOOLEAN -> new BoolColumn((Boolean) value);
                case INTEGER -> new LongColumn(((Number) value).longValue());
                case LONG -> new LongColumn((Long) value);
                case FLOAT -> new DoubleColumn(((Number) value).doubleValue());
                case DOUBLE -> new DoubleColumn((Double) value);
                case DECIMAL -> new DoubleColumn((BigDecimal) value);
                case DATE -> new DateColumn(Date.valueOf((LocalDate) value));
                case TIME -> toTimeColumn((LocalTime) value);
                case TIMESTAMP, TIMESTAMP_NANO -> toTimestampColumn(value);
                case STRING, UUID -> new StringColumn(String.valueOf(value));
                case FIXED -> new BytesColumn((byte[]) value);
                case BINARY -> toBytesColumn(value);
                default -> new StringColumn(String.valueOf(value));
            };
        }
        if (value instanceof Map<?, ?> || value instanceof List<?>) {
            return new StringColumn(JSON.toJSONString(value));
        }
        return new StringColumn(String.valueOf(value));
    }

    private static Column nullColumn(Type type)
    {
        if (!type.isPrimitiveType()) {
            return new StringColumn();
        }
        return switch (type.typeId()) {
            case BOOLEAN -> new BoolColumn();
            case INTEGER, LONG -> new LongColumn();
            case FLOAT, DOUBLE, DECIMAL -> new DoubleColumn();
            case DATE, TIME -> new DateColumn();
            case TIMESTAMP, TIMESTAMP_NANO -> new TimestampColumn();
            case FIXED, BINARY -> new BytesColumn();
            default -> new StringColumn();
        };
    }

    private static Column toTimeColumn(LocalTime lt)
    {
        DateColumn column = new DateColumn(Time.valueOf(lt));
        column.setNanos(lt.getNano());
        return column;
    }

    private static Column toTimestampColumn(Object value)
    {
        // Use TimestampColumn instead of DateColumn so microsecond/nanosecond precision is preserved.
        if (value instanceof OffsetDateTime odt) {
            return new TimestampColumn(Timestamp.from(odt.toInstant()));
        }
        if (value instanceof LocalDateTime ldt) {
            return new TimestampColumn(Timestamp.valueOf(ldt));
        }
        if (value instanceof Instant instant) {
            return new TimestampColumn(Timestamp.from(instant));
        }
        return new StringColumn(String.valueOf(value));
    }

    private static Column toBytesColumn(Object value)
    {
        if (value instanceof ByteBuffer buffer) {
            ByteBuffer copy = buffer.slice();
            byte[] bytes = new byte[copy.remaining()];
            copy.get(bytes);
            return new BytesColumn(bytes);
        }
        if (value instanceof byte[] bytes) {
            return new BytesColumn(bytes);
        }
        return new StringColumn(String.valueOf(value));
    }

    private record TargetSchema(Schema schema, String description) {}

    private record OutputField(int index, Type type) {}
}
