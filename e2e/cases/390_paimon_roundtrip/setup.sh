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

src="${E2E_CASE_WORK}/PreparePaimonTables.java"
cat >"$src" <<'JAVA'
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.options.Options;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.table.Table;
import org.apache.paimon.table.sink.BatchTableCommit;
import org.apache.paimon.table.sink.BatchTableWrite;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.types.DataTypes;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;

public class PreparePaimonTables
{
    public static void main(String[] args)
            throws Exception
    {
        String warehouse = args[0];
        Path paramsFile = Path.of(args[1]);

        Options options = new Options();
        options.set("warehouse", warehouse);
        options.set("metastore", "filesystem");

        Schema srcSchema = Schema.newBuilder()
                .column("id", DataTypes.BIGINT())
                .column("name", DataTypes.STRING())
                .column("qty", DataTypes.INT())
                .column("price", DataTypes.DECIMAL(10, 2))
                .column("active", DataTypes.BOOLEAN())
                .column("d", DataTypes.DATE())
                .column("ts", DataTypes.TIMESTAMP(6))
                .build();

        Schema pkSchema = Schema.newBuilder()
                .column("id", DataTypes.BIGINT())
                .column("name", DataTypes.STRING())
                .column("ts", DataTypes.TIMESTAMP(6))
                .column("note", DataTypes.STRING())
                .primaryKey("id")
                .option("bucket", "2")
                .build();

        try (Catalog catalog = CatalogFactory.createCatalog(CatalogContext.create(options))) {
            catalog.createDatabase("e2e", true);
            catalog.createTable(Identifier.create("e2e", "src"), srcSchema, false);
            catalog.createTable(Identifier.create("e2e", "pk_tbl"), pkSchema, false);

            Table pkTable = catalog.getTable(Identifier.create("e2e", "pk_tbl"));

            // Snapshot 1: two rows with microsecond timestamps across 2 buckets.
            BatchWriteBuilder wb1 = pkTable.newBatchWriteBuilder();
            try (BatchTableWrite write = wb1.newWrite();
                    BatchTableCommit commit = wb1.newCommit()) {
                write.write(GenericRow.of(
                        1L,
                        BinaryString.fromString("s1-row1"),
                        Timestamp.fromLocalDateTime(LocalDateTime.of(2024, 2, 29, 12, 30, 45, 123_456_000)),
                        BinaryString.fromString("init")));
                write.write(GenericRow.of(
                        2L,
                        BinaryString.fromString("s1-row2"),
                        Timestamp.fromLocalDateTime(LocalDateTime.of(2026, 6, 15, 23, 59, 59, 987_654_000)),
                        null));
                commit.commit(write.prepareCommit());
            }
            long s1 = pkTable.latestSnapshot().orElseThrow().id();
            pkTable.createTag("tag-s1", s1);

            // Snapshot 2: upsert id=1 and insert id=3, id=4.
            BatchWriteBuilder wb2 = pkTable.newBatchWriteBuilder();
            try (BatchTableWrite write = wb2.newWrite();
                    BatchTableCommit commit = wb2.newCommit()) {
                write.write(GenericRow.of(
                        1L,
                        BinaryString.fromString("s2-row1-updated"),
                        Timestamp.fromLocalDateTime(LocalDateTime.of(2024, 2, 29, 12, 30, 45, 123_456_000)),
                        BinaryString.fromString("updated-in-s2")));
                write.write(GenericRow.of(
                        3L,
                        BinaryString.fromString("s2-row3"),
                        Timestamp.fromLocalDateTime(LocalDateTime.of(2025, 1, 2, 3, 4, 5, 789_000)),
                        BinaryString.fromString("added-in-s2")));
                write.write(GenericRow.of(
                        4L,
                        BinaryString.fromString("s2-row4"),
                        Timestamp.fromLocalDateTime(LocalDateTime.of(2025, 6, 7, 8, 9, 10, 500_000_000)),
                        null));
                commit.commit(write.prepareCommit());
            }
            long s2 = pkTable.latestSnapshot().orElseThrow().id();

            String params = "paimon_s1=" + s1 + "\n"
                    + "paimon_s2=" + s2 + "\n";
            Files.writeString(paramsFile, params);
        }
    }
}
JAVA

java -Dlogback.configurationFile="${ADDAX_HOME}/conf/logback.xml" \
    --class-path "${ADDAX_HOME}/plugin/writer/paimonwriter/libs/*:${ADDAX_HOME}/lib/*" \
    "$src" "file://${E2E_CASE_OUT}/warehouse" "${E2E_CASE_WORK}/extra.params" \
    || die "failed to prepare Paimon E2E tables"
