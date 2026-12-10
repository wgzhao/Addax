rm -rf "$E2E_CASE_OUT"
mkdir -p "$E2E_CASE_OUT"

sqlite_jar=""
for f in "${ADDAX_HOME}/plugin/reader/sqlitereader/libs"/sqlite-jdbc-*.jar; do
    [ -f "$f" ] || continue
    sqlite_jar="$f"
    break
done
[ -n "$sqlite_jar" ] || die "sqlite-jdbc jar not found under ${ADDAX_HOME}/plugin/reader/sqlitereader/libs/"

staged="${E2E_CASE_WORK}/addax-home"
rm -rf "$staged"
mkdir -p "$staged/plugin/reader" "$staged/plugin/writer"
cp -R "${ADDAX_HOME}/bin" "$staged/bin"
ln -s "${ADDAX_HOME}/conf" "$staged/conf"
ln -s "${ADDAX_HOME}/lib" "$staged/lib"
cp -R "${ADDAX_HOME}/plugin/reader/rdbmsreader" "$staged/plugin/reader/"
cp -R "${ADDAX_HOME}/plugin/writer/rdbmswriter" "$staged/plugin/writer/"
cp -R "${ADDAX_HOME}/plugin/writer/txtfilewriter" "$staged/plugin/writer/"
mkdir -p "$staged/plugin/reader/rdbmsreader/libs" "$staged/plugin/writer/rdbmswriter/libs"
cp "$sqlite_jar" "$staged/plugin/reader/rdbmsreader/libs/"
cp "$sqlite_jar" "$staged/plugin/writer/rdbmswriter/libs/"

printf 'export ADDAX_HOME="%s"\n' "$staged" >"$E2E_CASE_WORK/setup.env"

src_db="${E2E_CASE_WORK}/src.db"
dst_db="${E2E_CASE_WORK}/dst.db"
rm -f "$src_db" "$dst_db"

addax_jdbc_sql "$sqlite_jar" "jdbc:sqlite:${src_db}" \
    "CREATE TABLE src (id INTEGER PRIMARY KEY, name TEXT, amount REAL, active INTEGER)"
addax_jdbc_sql "$sqlite_jar" "jdbc:sqlite:${src_db}" \
    "INSERT INTO src VALUES (1, 'alpha-中文', 1.25, 1), (2, 'a,b', -3.5, 0), (3, 'quote''here', 0.0, 1), (4, '', 42.75, 0), (5, NULL, NULL, NULL), (6, '  padded  ', 99.5, 1)"
addax_jdbc_sql "$sqlite_jar" "jdbc:sqlite:${dst_db}" \
    "CREATE TABLE dst (id INTEGER PRIMARY KEY, name TEXT, amount REAL, active INTEGER)"
