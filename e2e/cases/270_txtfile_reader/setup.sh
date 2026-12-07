# The reader's source is the local filesystem, so this case needs neither a database nor
# a container runtime. Four input files share one header so the reader can resolve
# column.name from the first file and read all of them with the same column mapping.
IN="$E2E_CASE_WORK/in"
rm -rf "$IN"
mkdir -p "$IN"

# The header's second field is quoted and contains the delimiter, so resolving column.name
# has to go through a CSV parser. Splitting the raw line on ',' would yield '"full name"'
# instead of 'full name'.
printf '"id","full name",amount\n1,"Smith, John",10\n2,"Doe, Jane",20\n' >"$IN/part1.csv"
# A doubled quote inside a quoted field decodes to one quote.
printf '"id","full name",amount\n3,"O""Brien, Pat",30\n4,plain,40\n' >"$IN/part2.csv"
printf '"id","full name",amount\n5,"Vega, Ada",50\n' >"$IN/part3.csv"
printf '"id","full name",amount\n6,plain two,60\n' >"$IN/part4.csv"

# A single-string path whose last character is ']'. The reader must treat it as one file
# instead of mistaking it for a JSON list of paths.
printf 'id,name,amount\n5,bracket,50\n' >"$IN/ends_with_]"

# The header is resolved through the same decompressing reader the data goes through.
gzip -c "$IN/part1.csv" >"$IN/part1.csv.gz"

# A dot-delimited file: the delimiter is a regex metacharacter, so a regex split of the
# header would produce no fields at all.
printf 'id.name.amount\n7.dotname.70\n' >"$IN/dot.txt"
