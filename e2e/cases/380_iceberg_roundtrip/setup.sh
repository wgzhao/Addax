rm -rf "$E2E_CASE_OUT"
mkdir -p "$E2E_CASE_OUT/warehouse"

cat >"$E2E_CASE_OUT/in.csv" <<'CSV'
1,"alpha-中文",10,1.25,true,1970-01-01,1970-01-01 00:00:01
2,"a,b",20,-0.05,false,2024-02-29,2024-02-29 12:30:45
3,"quote""here",-5,0.00,true,2026-06-15,2026-06-15 23:59:59
4,"",0,123.45,false,1969-12-31,1969-12-31 23:59:59
5,<null>,<null>,<null>,<null>,<null>,<null>
6,"  padded  ",100,99.99,true,2038-01-19,2038-01-19 03:14:07
CSV

src="${E2E_CASE_WORK}/PrepareIcebergTables.java"
cat >"$src" <<'JAVA'
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericFileWriterFactory;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.deletes.PositionDelete;
import org.apache.iceberg.deletes.PositionDeleteWriter;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.io.DataWriter;
import org.apache.iceberg.io.FileWriterFactory;
import org.apache.iceberg.io.OutputFileFactory;
import org.apache.iceberg.types.Types;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.util.Map;

public class PrepareIcebergTables
{
    public static void main(String[] args)
            throws Exception
    {
        String warehouse = args[0];
        Path paramsFile = Path.of(args[1]);

        Schema srcSchema = new Schema(
                Types.NestedField.optional(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "name", Types.StringType.get()),
                Types.NestedField.optional(3, "qty", Types.IntegerType.get()),
                Types.NestedField.optional(4, "price", Types.DecimalType.of(10, 2)),
                Types.NestedField.optional(5, "active", Types.BooleanType.get()),
                Types.NestedField.optional(6, "d", Types.DateType.get()),
                Types.NestedField.optional(7, "ts", Types.TimestampType.withoutZone())
        );

        Schema v1Schema = new Schema(
                Types.NestedField.optional(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "name", Types.StringType.get()),
                Types.NestedField.optional(3, "ts", Types.TimestampType.withoutZone())
        );

        try (HadoopCatalog catalog = new HadoopCatalog(new Configuration(), warehouse)) {
            catalog.createTable(
                    TableIdentifier.of("e2e", "src"),
                    srcSchema,
                    PartitionSpec.unpartitioned());

            Table evolved = catalog.createTable(
                    TableIdentifier.of("e2e", "evolved"),
                    v1Schema,
                    PartitionSpec.unpartitioned(),
                    Map.of(TableProperties.FORMAT_VERSION, "2"));

            // Snapshot 1: two rows with microsecond timestamps under v1Schema.
            OutputFileFactory files1 = OutputFileFactory.builderFor(evolved, 1, 1)
                    .format(FileFormat.PARQUET)
                    .build();
            FileWriterFactory<Record> writerFactory1 = new GenericFileWriterFactory.Builder(evolved)
                    .dataFileFormat(FileFormat.PARQUET)
                    .dataSchema(evolved.schema())
                    .build();
            DataFile s1File;
            try (DataWriter<Record> dw = writerFactory1.newDataWriter(
                    files1.newOutputFile(), evolved.spec(), null)) {
                GenericRecord r1 = GenericRecord.create(evolved.schema());
                r1.setField("id", 1L);
                r1.setField("name", "s1-row1");
                r1.setField("ts", LocalDateTime.of(2024, 2, 29, 12, 30, 45, 123_456_000));
                dw.write(r1);

                GenericRecord r2 = GenericRecord.create(evolved.schema());
                r2.setField("id", 2L);
                r2.setField("name", "s1-row2");
                r2.setField("ts", LocalDateTime.of(2026, 6, 15, 23, 59, 59, 987_654_000));
                dw.write(r2);
                dw.close();
                s1File = dw.toDataFile();
            }
            evolved.newAppend().appendFile(s1File).commit();
            long s1 = evolved.currentSnapshot().snapshotId();

            // Schema evolution: add a new column after Snapshot 1.
            evolved.updateSchema().addColumn("note", Types.StringType.get()).commit();

            // Snapshot 2: append two rows under the evolved 4-column schema.
            OutputFileFactory files2 = OutputFileFactory.builderFor(evolved, 2, 1)
                    .format(FileFormat.PARQUET)
                    .build();
            FileWriterFactory<Record> writerFactory2 = new GenericFileWriterFactory.Builder(evolved)
                    .dataFileFormat(FileFormat.PARQUET)
                    .dataSchema(evolved.schema())
                    .build();
            DataFile s2File;
            try (DataWriter<Record> dw = writerFactory2.newDataWriter(
                    files2.newOutputFile(), evolved.spec(), null)) {
                GenericRecord r3 = GenericRecord.create(evolved.schema());
                r3.setField("id", 3L);
                r3.setField("name", "s2-row3");
                r3.setField("ts", LocalDateTime.of(2025, 1, 2, 3, 4, 5, 789_000));
                r3.setField("note", "added-in-s2");
                dw.write(r3);

                GenericRecord r4 = GenericRecord.create(evolved.schema());
                r4.setField("id", 4L);
                r4.setField("name", "s2-row4");
                r4.setField("ts", LocalDateTime.of(2025, 6, 7, 8, 9, 10, 500_000_000));
                r4.setField("note", null);
                dw.write(r4);
                dw.close();
                s2File = dw.toDataFile();
            }
            evolved.newAppend().appendFile(s2File).commit();
            long s2 = evolved.currentSnapshot().snapshotId();

            // Snapshot 3: V2 position delete removing row 0 (id=1) from s1File.
            OutputFileFactory delFiles = OutputFileFactory.builderFor(evolved, 3, 1)
                    .format(FileFormat.PARQUET)
                    .build();
            FileWriterFactory<Record> delFactory = new GenericFileWriterFactory.Builder(evolved)
                    .deleteFileFormat(FileFormat.PARQUET)
                    .build();
            try (PositionDeleteWriter<Record> pdw = delFactory.newPositionDeleteWriter(
                    delFiles.newOutputFile(), evolved.spec(), null)) {
                PositionDelete<Record> posDelete = PositionDelete.create();
                posDelete.set(s1File.location(), 0L);
                pdw.write(posDelete);
                pdw.close();
                evolved.newRowDelta().addDeletes(pdw.toDeleteFile()).commit();
            }
            long s3 = evolved.currentSnapshot().snapshotId();

            // Schema-only evolution after Snapshot 3: add a column without writing new data.
            evolved.updateSchema().addColumn("extra_col", Types.StringType.get()).commit();

            String params = "iceberg_s1=" + s1 + "\n"
                    + "iceberg_s2=" + s2 + "\n"
                    + "iceberg_s3=" + s3 + "\n";
            Files.writeString(paramsFile, params);
        }
    }
}
JAVA

java -Dlogback.configurationFile="${ADDAX_HOME}/conf/logback.xml" \
    --class-path "${ADDAX_HOME}/plugin/writer/icebergwriter/libs/*:${ADDAX_HOME}/lib/*" \
    "$src" "file://${E2E_CASE_OUT}/warehouse" "${E2E_CASE_WORK}/extra.params" \
    || die "failed to prepare Iceberg E2E tables"
