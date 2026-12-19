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

import com.wgzhao.addax.core.element.Record;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.plugin.RecordReceiver;
import com.wgzhao.addax.core.spi.Writer;
import com.wgzhao.addax.core.util.Configuration;
import io.delta.kernel.DataWriteContext;
import io.delta.kernel.Operation;
import io.delta.kernel.Scan;
import io.delta.kernel.Snapshot;
import io.delta.kernel.Table;
import io.delta.kernel.TableManager;
import io.delta.kernel.Transaction;
import io.delta.kernel.TransactionCommitResult;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.internal.data.DefaultColumnarBatch;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.TableNotFoundException;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.expressions.Literal;
import io.delta.kernel.internal.InternalScanFileUtils;
import io.delta.kernel.internal.actions.AddFile;
import io.delta.kernel.internal.actions.SingleAction;
import io.delta.kernel.internal.data.TransactionStateRow;
import io.delta.kernel.internal.util.ColumnMapping;
import io.delta.kernel.internal.util.Utils;
import io.delta.kernel.transaction.CreateTableTransactionBuilder;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.transaction.UpdateTableTransactionBuilder;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterable;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.DataFileStatus;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Queue;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicLong;

import static com.wgzhao.addax.core.spi.ErrorCode.CONFIG_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.IO_ERROR;

/**
 * Delta Lake writer plugin powered by Delta Kernel Java.
 * <p>
 * Supports table creation, {@code append} and {@code overwrite}/{@code truncate} write modes,
 * partitioned tables, optional top-level schema evolution ({@code mergeSchema: true}), and
 * multi-channel parallel Parquet writing with a single atomic commit in {@link Job#post()}.
 * <p>
 * Note: when {@code mergeSchema} adds new columns to a table that does not yet have column mapping
 * enabled, {@link Job#prepare()} commits {@code delta.columnMapping.mode=name} as a separate
 * metadata-only transaction before the data transaction (required by Delta Kernel). If the job
 * subsequently fails or writes zero rows, the column-mapping property remains enabled on the table;
 * avoid running concurrent writers during this one-time metadata upgrade.
 */
public class DeltaLakeWriter
        extends Writer
{
    private static final String ENGINE_INFO = "Addax-DeltaLakeWriter";
    private static final String KEY_WRITE_MODE = "writeMode";
    private static final String KEY_MERGE_SCHEMA = "mergeSchema";
    private static final String KEY_PARTITION_COLUMN = "partitionColumn";
    private static final String KEY_BATCH_SIZE = "batchSize";
    private static final String KEY_JOB_ID = "deltaJobId";
    private static final int DEFAULT_BATCH_SIZE = 4096;

    private static final Map<String, CommitCoordinator> COORDINATORS = new ConcurrentHashMap<>();

    /** Shared per-job coordinator so multiple writer tasks commit atomically in Job.post(). */
    static final class CommitCoordinator
    {
        final String tablePath;
        final Engine engine;
        final Transaction transaction;
        final Row txnState;
        final StructType tableSchema;
        final List<String> partitionColumns;
        final int[] inputToTableIndex;
        final Queue<Row> actions = new ConcurrentLinkedQueue<>();
        final AtomicLong writtenRows = new AtomicLong(0);

        CommitCoordinator(String tablePath, Engine engine, Transaction transaction, Row txnState,
                StructType tableSchema, List<String> partitionColumns, int[] inputToTableIndex)
        {
            this.tablePath = tablePath;
            this.engine = engine;
            this.transaction = transaction;
            this.txnState = txnState;
            this.tableSchema = tableSchema;
            this.partitionColumns = partitionColumns;
            this.inputToTableIndex = inputToTableIndex;
        }
    }

    /** Job. */
    public static class Job
            extends Writer.Job
    {
        private static final Logger LOG = LoggerFactory.getLogger(Job.class);
        private Configuration conf;
        private String jobId;

        @Override
        public void init()
        {
            this.conf = this.getPluginJobConf();
            DeltaLakeWriterHelper.getTablePath(conf);
            String writeMode = normalizeWriteMode(conf.getString(KEY_WRITE_MODE, "append"));
            conf.set(KEY_WRITE_MODE, writeMode);

            int batchSize = conf.getInt(KEY_BATCH_SIZE, DEFAULT_BATCH_SIZE);
            if (batchSize <= 0) {
                throw AddaxException.asAddaxException(CONFIG_ERROR, "batchSize must be positive");
            }
            this.jobId = UUID.randomUUID().toString();
            conf.set(KEY_JOB_ID, this.jobId);
        }

        @Override
        public void prepare()
        {
            String tablePath = DeltaLakeWriterHelper.getTablePath(conf);
            Engine engine = DeltaLakeWriterHelper.createEngine(conf);
            String writeMode = conf.getString(KEY_WRITE_MODE, "append");
            boolean overwrite = "overwrite".equals(writeMode);
            boolean mergeSchema = conf.getBool(KEY_MERGE_SCHEMA, false);
            StructType configuredSchema = DeltaLakeWriterHelper.parseConfiguredSchema(conf);
            List<String> configuredPartitions = conf.getList(KEY_PARTITION_COLUMN, String.class);
            if (configuredPartitions == null) {
                configuredPartitions = List.of();
            }

            Table table = Table.forPath(engine, tablePath);
            Snapshot existingSnapshot = null;
            try {
                existingSnapshot = table.getLatestSnapshot(engine);
            }
            catch (TableNotFoundException ignored) {
                // Table will be created by this job.
            }

            Transaction transaction;
            StructType tableSchema;
            List<String> partitionColumns;
            List<Row> initialRemoveActions = new ArrayList<>();

            if (existingSnapshot == null) {
                if (configuredSchema == null) {
                    throw AddaxException.asAddaxException(CONFIG_ERROR,
                            "column configuration is required when creating a new Delta table at [" + tablePath + "]");
                }
                for (String pCol : configuredPartitions) {
                    if (configuredSchema.indexOf(pCol) < 0) {
                        throw AddaxException.asAddaxException(CONFIG_ERROR,
                                "partitionColumn [" + pCol + "] is not present in column configuration");
                    }
                }
                CreateTableTransactionBuilder builder =
                        TableManager.buildCreateTableTransaction(tablePath, configuredSchema, ENGINE_INFO);
                if (!configuredPartitions.isEmpty()) {
                    List<Column> partCols = configuredPartitions.stream().map(Column::new).toList();
                    builder.withDataLayoutSpec(DataLayoutSpec.partitioned(partCols));
                }
                transaction = builder.build(engine);
                tableSchema = transaction.getSchema(engine);
                partitionColumns = transaction.getPartitionColumns(engine);
                LOG.info("prepared CREATE TABLE transaction for Delta table [{}]", tablePath);
            }
            else {
                StructType existingSchema = existingSnapshot.getSchema();
                partitionColumns = existingSnapshot.getPartitionColumnNames();
                if (!configuredPartitions.isEmpty() && !configuredPartitions.equals(partitionColumns)) {
                    throw AddaxException.asAddaxException(CONFIG_ERROR,
                            "configured partitionColumn " + configuredPartitions
                                    + " does not match existing Delta table partition columns " + partitionColumns);
                }
                StructType evolvedSchema = null;

                if (configuredSchema != null) {
                    for (String pCol : partitionColumns) {
                        if (configuredSchema.indexOf(pCol) < 0) {
                            throw AddaxException.asAddaxException(CONFIG_ERROR,
                                    "existing Delta table partition column [" + pCol
                                            + "] must be present in column configuration");
                        }
                    }
                    evolvedSchema = resolveSchemaUpdate(existingSchema, configuredSchema, mergeSchema);
                }

                if (evolvedSchema != null) {
                    String cmMode = existingSnapshot.getTableProperties().get("delta.columnMapping.mode");
                    if (cmMode == null || "none".equalsIgnoreCase(cmMode)) {
                        // Delta Kernel requires column mapping to be enabled in a prior commit
                        // before evolving the schema in a subsequent transaction.
                        Transaction upgradeTxn = existingSnapshot
                                .buildUpdateTableTransaction(ENGINE_INFO, Operation.WRITE)
                                .withTablePropertiesAdded(Map.of("delta.columnMapping.mode", "name"))
                                .build(engine);
                        upgradeTxn.commit(engine, CloseableIterable.emptyIterable());
                        existingSnapshot = table.getLatestSnapshot(engine);
                        LOG.info("enabled delta.columnMapping.mode=name on [{}] (now version {}) before schema evolution",
                                tablePath, existingSnapshot.getVersion());
                    }
                }

                if (overwrite) {
                    initialRemoveActions = collectRemoveActions(engine, existingSnapshot, tablePath);
                }

                UpdateTableTransactionBuilder builder =
                        existingSnapshot.buildUpdateTableTransaction(ENGINE_INFO, Operation.WRITE);
                if (evolvedSchema != null) {
                    builder.withUpdatedSchema(evolvedSchema);
                }
                transaction = builder.build(engine);
                tableSchema = transaction.getSchema(engine);
                LOG.info("prepared {} transaction on Delta table [{}] (base version {}, schemaEvolved={})",
                        writeMode, tablePath, existingSnapshot.getVersion(), evolvedSchema != null);
            }

            DeltaLakeWriterHelper.validateSupportedTypes(tableSchema);
            int[] inputToTableIndex = buildInputMapping(configuredSchema, tableSchema);
            Row txnState = transaction.getTransactionState(engine);
            CommitCoordinator coordinator = new CommitCoordinator(
                    tablePath, engine, transaction, txnState, tableSchema, partitionColumns, inputToTableIndex);
            coordinator.actions.addAll(initialRemoveActions);
            COORDINATORS.put(jobId, coordinator);
        }

        @Override
        public List<Configuration> split(int mandatoryNumber)
        {
            List<Configuration> slices = new ArrayList<>(mandatoryNumber);
            for (int i = 0; i < mandatoryNumber; i++) {
                slices.add(conf.clone());
            }
            return slices;
        }

        @Override
        public void post()
        {
            CommitCoordinator coordinator = COORDINATORS.get(jobId);
            if (coordinator == null) {
                return;
            }
            List<Row> allActions = new ArrayList<>(coordinator.actions);
            try (CloseableIterable<Row> iterable = CloseableIterable.inMemoryIterable(
                    Utils.toCloseableIterator(allActions.iterator()))) {
                TransactionCommitResult result = coordinator.transaction.commit(coordinator.engine, iterable);
                LOG.info("committed Delta Lake version {} ({} row(s), {} action(s)) to [{}]",
                        result.getVersion(), coordinator.writtenRows.get(), allActions.size(), coordinator.tablePath);
            }
            catch (IOException e) {
                throw AddaxException.asAddaxException(IO_ERROR,
                        "failed to commit Delta transaction to [" + coordinator.tablePath + "]", e);
            }
        }

        @Override
        public void destroy()
        {
            if (jobId != null) {
                COORDINATORS.remove(jobId);
            }
        }
    }

    /** Task. */
    public static class Task
            extends Writer.Task
    {
        private static final Logger LOG = LoggerFactory.getLogger(Task.class);
        private CommitCoordinator coordinator;
        private int batchSize;
        private int[] partitionFieldIndices;

        @Override
        public void init()
        {
            Configuration conf = this.getPluginJobConf();
            String jobId = conf.getString(KEY_JOB_ID);
            this.coordinator = COORDINATORS.get(jobId);
            if (this.coordinator == null) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        "Delta Lake commit coordinator not initialized for jobId [" + jobId + "]");
            }
            this.batchSize = conf.getInt(KEY_BATCH_SIZE, DEFAULT_BATCH_SIZE);

            List<String> partCols = coordinator.partitionColumns;
            this.partitionFieldIndices = new int[partCols.size()];
            for (int i = 0; i < partCols.size(); i++) {
                partitionFieldIndices[i] = coordinator.tableSchema.indexOf(partCols.get(i));
            }
        }

        @Override
        public void startWrite(RecordReceiver lineReceiver)
        {
            StructType tableSchema = coordinator.tableSchema;
            int tableColCount = tableSchema.length();
            int[] inputToTable = coordinator.inputToTableIndex;
            DataType[] tableTypes = new DataType[tableColCount];
            for (int i = 0; i < tableColCount; i++) {
                tableTypes[i] = tableSchema.at(i).getDataType();
            }

            Map<List<Object>, List<Object[]>> buffers = new LinkedHashMap<>();
            long taskRows = 0;

            Record record;
            while ((record = lineReceiver.getFromReader()) != null) {
                Object[] rowValues = new Object[tableColCount];
                try {
                    if (record.getColumnNumber() != inputToTable.length) {
                        throw new IllegalArgumentException(
                                "column count mismatch: record has " + record.getColumnNumber()
                                        + " column(s) but DeltaLakeWriter expects " + inputToTable.length);
                    }
                    for (int i = 0; i < inputToTable.length; i++) {
                        int targetIdx = inputToTable[i];
                        rowValues[targetIdx] = DeltaLakeWriterHelper.convertColumnValue(
                                record.getColumn(i), tableTypes[targetIdx]);
                    }
                }
                catch (Exception e) {
                    this.getTaskPluginCollector().collectDirtyRecord(record, e,
                            "failed to convert record for Delta Lake: " + e.getMessage());
                    continue;
                }

                List<Object> partKey = extractPartitionKey(rowValues);
                List<Object[]> partBuf = buffers.computeIfAbsent(partKey, k -> new ArrayList<>(Math.min(batchSize, 1024)));
                partBuf.add(rowValues);
                taskRows++;

                if (partBuf.size() >= batchSize) {
                    flushPartition(partKey, partBuf);
                    buffers.remove(partKey);
                }
            }

            for (Map.Entry<List<Object>, List<Object[]>> entry : buffers.entrySet()) {
                if (!entry.getValue().isEmpty()) {
                    flushPartition(entry.getKey(), entry.getValue());
                    entry.getValue().clear();
                }
            }

            coordinator.writtenRows.addAndGet(taskRows);
            LOG.info("write size :{}", taskRows);
        }

        private List<Object> extractPartitionKey(Object[] rowValues)
        {
            if (partitionFieldIndices.length == 0) {
                return Collections.emptyList();
            }
            List<Object> key = new ArrayList<>(partitionFieldIndices.length);
            for (int idx : partitionFieldIndices) {
                key.add(rowValues[idx]);
            }
            return key;
        }

        private void flushPartition(List<Object> partKey, List<Object[]> rows)
        {
            StructType tableSchema = coordinator.tableSchema;
            int rowCount = rows.size();
            int colCount = tableSchema.length();

            ColumnVector[] vectors = new ColumnVector[colCount];
            for (int c = 0; c < colCount; c++) {
                Object[] colValues = new Object[rowCount];
                for (int r = 0; r < rowCount; r++) {
                    colValues[r] = rows.get(r)[c];
                }
                vectors[c] = new DeltaLakeColumnVector(tableSchema.at(c).getDataType(), colValues, rowCount);
            }

            ColumnarBatch batch = new DefaultColumnarBatch(rowCount, tableSchema, vectors);
            FilteredColumnarBatch filtered = new FilteredColumnarBatch(batch, Optional.empty());

            Map<String, Literal> partitionValues = new HashMap<>();
            for (int i = 0; i < partitionFieldIndices.length; i++) {
                String colName = coordinator.partitionColumns.get(i);
                DataType colType = tableSchema.at(partitionFieldIndices[i]).getDataType();
                partitionValues.put(colName, DeltaLakeWriterHelper.toPartitionLiteral(colType, partKey.get(i)));
            }

            Engine engine = coordinator.engine;
            Row txnState = coordinator.txnState;
            DataWriteContext writeContext = Transaction.getWriteContext(engine, txnState, partitionValues);

            CloseableIterator<FilteredColumnarBatch> physicalData;
            if (ColumnMapping.isColumnMappingModeEnabled(TransactionStateRow.getColumnMappingMode(txnState))) {
                physicalData = buildPhysicalDataForColumnMapping(txnState, vectors, rowCount);
            }
            else {
                physicalData = Transaction.transformLogicalData(
                        engine, txnState, Utils.singletonCloseableIterator(filtered), partitionValues);
            }

            try (CloseableIterator<FilteredColumnarBatch> phys = physicalData;
                 CloseableIterator<DataFileStatus> dataFiles = engine.getParquetHandler().writeParquetFiles(
                         writeContext.getTargetDirectory(),
                         phys,
                         writeContext.getStatisticsColumns());
                 CloseableIterator<Row> appendActions = Transaction.generateAppendActions(
                         engine, txnState, dataFiles, writeContext)) {
                while (appendActions.hasNext()) {
                    coordinator.actions.add(appendActions.next());
                }
            }
            catch (IOException e) {
                throw AddaxException.asAddaxException(IO_ERROR,
                        "failed to write Parquet data files for Delta table [" + coordinator.tablePath + "]", e);
            }
        }

        private CloseableIterator<FilteredColumnarBatch> buildPhysicalDataForColumnMapping(
                Row txnState, ColumnVector[] logicalVectors, int rowCount)
        {
            StructType fullPhysicalSchema = TransactionStateRow.getPhysicalSchema(txnState);
            boolean[] isPartition = new boolean[fullPhysicalSchema.length()];
            for (int idx : partitionFieldIndices) {
                isPartition[idx] = true;
            }
            List<StructField> dataFields = new ArrayList<>();
            List<ColumnVector> dataVectors = new ArrayList<>();
            for (int i = 0; i < fullPhysicalSchema.length(); i++) {
                if (!isPartition[i]) {
                    dataFields.add(fullPhysicalSchema.at(i));
                    dataVectors.add(logicalVectors[i]);
                }
            }
            ColumnarBatch physicalBatch = new DefaultColumnarBatch(
                    rowCount,
                    new StructType(dataFields),
                    dataVectors.toArray(new ColumnVector[0]));
            return Utils.singletonCloseableIterator(new FilteredColumnarBatch(physicalBatch, Optional.empty()));
        }

        @Override
        public void destroy()
        {
            // Coordinator lifecycle is managed by Job.
        }
    }

    private static String normalizeWriteMode(String raw)
    {
        String mode = raw == null ? "append" : raw.trim().toLowerCase(Locale.ROOT);
        return switch (mode) {
            case "append" -> "append";
            case "overwrite", "truncate" -> "overwrite";
            default -> throw AddaxException.asAddaxException(CONFIG_ERROR,
                    "unsupported writeMode [" + raw + "]; expected append, overwrite, or truncate");
        };
    }

    private static StructType resolveSchemaUpdate(StructType existingSchema, StructType configuredSchema,
            boolean mergeSchema)
    {
        List<StructField> newFields = new ArrayList<>();
        for (StructField field : configuredSchema.fields()) {
            int existingIdx = existingSchema.indexOf(field.getName());
            if (existingIdx < 0) {
                if (!mergeSchema) {
                    throw AddaxException.asAddaxException(CONFIG_ERROR,
                            String.format("column [%s] does not exist in Delta table schema (set mergeSchema=true to evolve schema)",
                                    field.getName()));
                }
                newFields.add(new StructField(field.getName(), field.getDataType(), true));
            }
            else {
                StructField existing = existingSchema.at(existingIdx);
                if (!existing.getDataType().equals(field.getDataType())) {
                    throw AddaxException.asAddaxException(CONFIG_ERROR,
                            String.format("column [%s] type mismatch: table has %s but config has %s",
                                    field.getName(), existing.getDataType(), field.getDataType()));
                }
            }
        }

        if (newFields.isEmpty()) {
            return null;
        }

        List<StructField> merged = new ArrayList<>(existingSchema.fields());
        merged.addAll(newFields);
        return new StructType(merged);
    }

    private static int[] buildInputMapping(StructType configuredSchema, StructType tableSchema)
    {
        if (configuredSchema == null) {
            int[] identity = new int[tableSchema.length()];
            for (int i = 0; i < identity.length; i++) {
                identity[i] = i;
            }
            return identity;
        }
        int[] mapping = new int[configuredSchema.length()];
        for (int i = 0; i < configuredSchema.length(); i++) {
            String name = configuredSchema.at(i).getName();
            int idx = tableSchema.indexOf(name);
            if (idx < 0) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        "configured column [" + name + "] not found in target Delta table schema");
            }
            mapping[i] = idx;
        }
        return mapping;
    }

    private static List<Row> collectRemoveActions(Engine engine, Snapshot snapshot, String tablePath)
    {
        List<Row> removeActions = new ArrayList<>();
        long deletionTs = System.currentTimeMillis();
        Scan scan = snapshot.getScanBuilder().build();
        try (CloseableIterator<FilteredColumnarBatch> batches = scan.getScanFiles(engine)) {
            while (batches.hasNext()) {
                FilteredColumnarBatch batch = batches.next();
                try (CloseableIterator<Row> rows = batch.getRows()) {
                    while (rows.hasNext()) {
                        Row scanFileRow = rows.next();
                        Row addRow = scanFileRow.getStruct(InternalScanFileUtils.ADD_FILE_ORDINAL);
                        if (addRow != null) {
                            AddFile addFile = new AddFile(addRow);
                            Row removeRow = addFile.toRemoveFileRow(true, Optional.of(deletionTs));
                            removeActions.add(SingleAction.createRemoveFileSingleAction(removeRow));
                        }
                    }
                }
            }
        }
        catch (IOException e) {
            throw AddaxException.asAddaxException(IO_ERROR,
                    "failed to enumerate existing Delta files for overwrite on [" + tablePath + "]", e);
        }
        return removeActions;
    }
}
