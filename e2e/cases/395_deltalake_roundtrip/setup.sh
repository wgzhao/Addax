# shellcheck shell=bash

rm -rf "$E2E_CASE_OUT"
mkdir -p "$E2E_CASE_OUT/tables"

cat >"$E2E_CASE_OUT/in.csv" <<'CSV'
1,"alpha-中文",10,1.25,true,1970-01-01,1970-01-01 00:00:01
2,"a,b",20,-0.05,false,2024-02-29,2024-02-29 12:30:45
3,"quote""here",-5,0.00,true,2026-06-15,2026-06-15 23:59:59
4,"",0,123.45,false,1969-12-31,1969-12-31 23:59:59
5,<null>,<null>,<null>,<null>,<null>,<null>
6,"  padded  ",100,99.99,true,2038-01-19,2038-01-19 03:14:07
CSV

# Split into two input files so job.12 genuinely runs 2 reader/writer tasks in parallel.
head -n 3 "$E2E_CASE_OUT/in.csv" >"$E2E_CASE_OUT/part_in_1.csv"
tail -n +4 "$E2E_CASE_OUT/in.csv" >"$E2E_CASE_OUT/part_in_2.csv"

cat >"$E2E_CASE_OUT/ntz_in.csv" <<'CSV'
1,1970-01-01 00:00:01,1970-01-01 00:00:01
2,2024-02-29 12:30:45,2024-02-29 12:30:45
3,<null>,<null>
CSV

cat >"$E2E_CASE_OUT/evolve_in.csv" <<'CSV'
7,"evolved-row7",70,7.77,true,2025-05-01,2025-05-01 08:00:00,"added-in-v1"
8,"evolved-row8",80,8.88,false,2025-05-02,2025-05-02 09:30:00,<null>
CSV

cat >"$E2E_CASE_OUT/overwrite_in.csv" <<'CSV'
101,"ow-row1",1,10.00,true,2026-01-01,2026-01-01 00:00:00,"replaced-1"
102,"ow-row2",2,20.00,false,2026-01-02,2026-01-02 01:02:03,<null>
CSV

src="${E2E_CASE_WORK}/PrepareDeltaTables.java"
cat >"$src" <<'JAVA'
import io.delta.kernel.DataWriteContext;
import io.delta.kernel.Operation;
import io.delta.kernel.Scan;
import io.delta.kernel.Snapshot;
import io.delta.kernel.Table;
import io.delta.kernel.TableManager;
import io.delta.kernel.Transaction;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.defaults.internal.data.DefaultColumnarBatch;
import io.delta.kernel.defaults.internal.data.vector.DefaultGenericVector;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.InternalScanFileUtils;
import io.delta.kernel.internal.actions.AddFile;
import io.delta.kernel.internal.actions.DeletionVectorDescriptor;
import io.delta.kernel.internal.actions.SingleAction;
import io.delta.kernel.internal.deletionvectors.Base85Codec;
import io.delta.kernel.internal.util.Utils;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterable;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.DataFileStatus;
import org.apache.hadoop.conf.Configuration;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public class PrepareDeltaTables
{
    private static final StructType SIMPLE_SCHEMA = new StructType(List.of(
            new StructField("id", LongType.LONG, true),
            new StructField("name", StringType.STRING, true)
    ));

    public static void main(String[] args)
            throws Exception
    {
        Path tablesDir = Path.of(args[0]);
        Engine engine = DefaultEngine.create(new Configuration());

        // 1. Empty Delta table (v0 schema only, 0 data files)
        String emptyPath = tablesDir.resolve("empty_tbl").toUri().toString();
        Transaction emptyTxn = TableManager.buildCreateTableTransaction(emptyPath, SIMPLE_SCHEMA, "e2e-setup")
                .build(engine);
        emptyTxn.commit(engine, CloseableIterable.emptyIterable());

        // 2. Deterministic Time Travel by timestamp table (v0 at 2025-01-01T00:00:00Z, v1 at 2025-01-02T00:00:00Z)
        Path tsDir = tablesDir.resolve("ts_tbl");
        String tsPath = tsDir.toUri().toString();
        Transaction tsV0 = TableManager.buildCreateTableTransaction(tsPath, SIMPLE_SCHEMA, "e2e-setup")
                .build(engine);
        commitRows(engine, tsV0, new Object[] {1L, 2L}, new Object[] {"ts-v0-row1", "ts-v0-row2"});

        Snapshot tsSnap0 = Table.forPath(engine, tsPath).getLatestSnapshot(engine);
        Transaction tsV1 = tsSnap0.buildUpdateTableTransaction("e2e-setup", Operation.WRITE).build(engine);
        commitRows(engine, tsV1, new Object[] {3L, 4L}, new Object[] {"ts-v1-row3", "ts-v1-row4"});

        Files.setLastModifiedTime(
                tsDir.resolve("_delta_log/00000000000000000000.json"),
                FileTime.from(Instant.parse("2025-01-01T00:00:00Z")));
        Files.setLastModifiedTime(
                tsDir.resolve("_delta_log/00000000000000000001.json"),
                FileTime.from(Instant.parse("2025-01-02T00:00:00Z")));

        // 3. Deletion Vector table (4 rows written in v0, rows 0 and 2 deleted via inline DV in v1)
        Path dvDir = tablesDir.resolve("dv_tbl");
        String dvPath = dvDir.toUri().toString();
        Transaction dvV0 = TableManager.buildCreateTableTransaction(dvPath, SIMPLE_SCHEMA, "e2e-setup")
                .withTableProperties(Map.of("delta.enableDeletionVectors", "true"))
                .build(engine);
        commitRows(engine, dvV0,
                new Object[] {1L, 2L, 3L, 4L},
                new Object[] {"dv-del-1", "dv-keep-2", "dv-del-3", "dv-keep-4"});

        Snapshot dvSnap0 = Table.forPath(engine, dvPath).getLatestSnapshot(engine);
        AddFile existingAdd = findSingleAddFile(engine, dvSnap0);
        if (existingAdd == null) {
            throw new IllegalStateException("expected 1 AddFile in dv_tbl v0");
        }

        byte[] dvBytes = buildPortableRoaringBitmapArray(0, 2);
        String encodedDv = Base85Codec.encodeBytes(dvBytes);
        DeletionVectorDescriptor dv = new DeletionVectorDescriptor(
                DeletionVectorDescriptor.INLINE_DV_MARKER,
                encodedDv,
                Optional.empty(),
                dvBytes.length,
                2L);

        Row removeAction = SingleAction.createRemoveFileSingleAction(
                existingAdd.toRemoveFileRow(true, Optional.of(System.currentTimeMillis())));
        Row addWithDvRow = AddFile.createAddFileRow(
                SIMPLE_SCHEMA,
                existingAdd.getPath(),
                existingAdd.getPartitionValues(),
                existingAdd.getSize(),
                existingAdd.getModificationTime(),
                true,
                Optional.of(dv),
                existingAdd.getTags(),
                existingAdd.getBaseRowId(),
                existingAdd.getDefaultRowCommitVersion(),
                Optional.empty());
        Row addWithDvAction = SingleAction.createAddFileSingleAction(addWithDvRow);

        Transaction dvV1 = dvSnap0.buildUpdateTableTransaction("e2e-setup", Operation.WRITE).build(engine);
        List<Row> dvActions = List.of(removeAction, addWithDvAction);
        try (CloseableIterable<Row> it = CloseableIterable.inMemoryIterable(
                Utils.toCloseableIterator(dvActions.iterator()))) {
            dvV1.commit(engine, it);
        }
    }

    private static void commitRows(Engine engine, Transaction txn, Object[] ids, Object[] names)
            throws Exception
    {
        Row txnState = txn.getTransactionState(engine);
        ColumnVector[] vectors = new ColumnVector[] {
                DefaultGenericVector.fromArray(LongType.LONG, ids),
                DefaultGenericVector.fromArray(StringType.STRING, names)
        };
        ColumnarBatch batch = new DefaultColumnarBatch(ids.length, SIMPLE_SCHEMA, vectors);
        FilteredColumnarBatch filtered = new FilteredColumnarBatch(batch, Optional.empty());
        DataWriteContext writeContext = Transaction.getWriteContext(engine, txnState, Collections.emptyMap());

        List<Row> actions = new ArrayList<>();
        try (CloseableIterator<FilteredColumnarBatch> physical = Transaction.transformLogicalData(
                engine, txnState, Utils.singletonCloseableIterator(filtered), Collections.emptyMap());
             CloseableIterator<DataFileStatus> files = engine.getParquetHandler().writeParquetFiles(
                     writeContext.getTargetDirectory(), physical, writeContext.getStatisticsColumns());
             CloseableIterator<Row> appendActions = Transaction.generateAppendActions(
                     engine, txnState, files, writeContext)) {
            while (appendActions.hasNext()) {
                actions.add(appendActions.next());
            }
        }
        try (CloseableIterable<Row> it = CloseableIterable.inMemoryIterable(
                Utils.toCloseableIterator(actions.iterator()))) {
            txn.commit(engine, it);
        }
    }

    private static AddFile findSingleAddFile(Engine engine, Snapshot snapshot)
            throws Exception
    {
        Scan scan = snapshot.getScanBuilder().build();
        try (CloseableIterator<FilteredColumnarBatch> batches = scan.getScanFiles(engine)) {
            while (batches.hasNext()) {
                try (CloseableIterator<Row> rows = batches.next().getRows()) {
                    if (rows.hasNext()) {
                        Row addRow = rows.next().getStruct(InternalScanFileUtils.ADD_FILE_ORDINAL);
                        if (addRow != null) {
                            return new AddFile(addRow);
                        }
                    }
                }
            }
        }
        return null;
    }

    /**
     * Builds a portable 64-bit RoaringBitmapArray (Delta Lake Deletion Vector binary format)
     * containing a small sorted set of 16-bit row indices.
     */
    private static byte[] buildPortableRoaringBitmapArray(int... sortedRowIndices)
    {
        int n = sortedRowIndices.length;
        int totalBytes = 4 + 8 + 4 + (4 + 4 + 4 + 4 + 2 * n);
        ByteBuffer buf = ByteBuffer.allocate(totalBytes).order(ByteOrder.LITTLE_ENDIAN);
        // Delta Lake RoaringBitmapArray magic number
        buf.putInt(1681511377);
        // Number of 32-bit RoaringBitmap buckets
        buf.putLong(1L);
        // High 32-bit key = 0
        buf.putInt(0);
        // Portable 32-bit RoaringBitmap (SERIAL_COOKIE_NO_RUNCONTAINER = 12346)
        buf.putInt(12346);
        // Container count = 1
        buf.putInt(1);
        // Descriptive header: high 16-bit key = 0, cardinality - 1 = n - 1
        buf.putShort((short) 0);
        buf.putShort((short) (n - 1));
        // Offset header: data starts at byte 16 within the 32-bit bitmap
        buf.putInt(16);
        // Array container entries
        for (int idx : sortedRowIndices) {
            buf.putShort((short) idx);
        }
        return buf.array();
    }
}
JAVA

java -Dlogback.configurationFile="${ADDAX_HOME}/conf/logback.xml" \
    --class-path "${ADDAX_HOME}/plugin/writer/deltalakewriter/*:${ADDAX_HOME}/plugin/writer/deltalakewriter/libs/*:${ADDAX_HOME}/lib/*" \
    "$src" "${E2E_CASE_OUT}/tables" \
    || die "failed to prepare Delta Lake E2E tables"
