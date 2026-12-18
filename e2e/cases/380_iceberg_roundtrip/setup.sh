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

src="${E2E_CASE_WORK}/CreateIcebergTable.java"
cat >"$src" <<'JAVA'
import org.apache.hadoop.conf.Configuration;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.hadoop.HadoopCatalog;
import org.apache.iceberg.types.Types;

public class CreateIcebergTable
{
    public static void main(String[] args)
            throws Exception
    {
        String warehouse = args[0];
        String tableName = args[1];
        Schema schema = new Schema(
                Types.NestedField.optional(1, "id", Types.LongType.get()),
                Types.NestedField.optional(2, "name", Types.StringType.get()),
                Types.NestedField.optional(3, "qty", Types.IntegerType.get()),
                Types.NestedField.optional(4, "price", Types.DecimalType.of(10, 2)),
                Types.NestedField.optional(5, "active", Types.BooleanType.get()),
                Types.NestedField.optional(6, "d", Types.DateType.get()),
                Types.NestedField.optional(7, "ts", Types.TimestampType.withoutZone())
        );
        try (HadoopCatalog catalog = new HadoopCatalog(new Configuration(), warehouse)) {
            catalog.createTable(TableIdentifier.of(tableName.split("\\.")), schema, PartitionSpec.unpartitioned());
        }
    }
}
JAVA

java --class-path "${ADDAX_HOME}/plugin/writer/icebergwriter/libs/*:${ADDAX_HOME}/lib/*" \
    "$src" "file://${E2E_CASE_OUT}/warehouse" "e2e.src" \
    || die "failed to create Iceberg table e2e.src"
