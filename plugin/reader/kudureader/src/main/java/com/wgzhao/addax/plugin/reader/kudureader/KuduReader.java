/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package com.wgzhao.addax.plugin.reader.kudureader;

import com.wgzhao.addax.core.element.BoolColumn;
import com.wgzhao.addax.core.element.BytesColumn;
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
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.kudu.ColumnSchema;
import org.apache.kudu.Schema;
import org.apache.kudu.Type;
import org.apache.kudu.client.KuduClient;
import org.apache.kudu.client.KuduException;
import org.apache.kudu.client.KuduPredicate;
import org.apache.kudu.client.KuduScanner;
import org.apache.kudu.client.KuduTable;
import org.apache.kudu.client.RowResult;
import org.apache.kudu.client.RowResultIterator;

import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.PrivilegedExceptionAction;
import java.sql.Date;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.wgzhao.addax.core.base.Constant.DEFAULT_DATE_FORMAT;
import static com.wgzhao.addax.core.base.Key.COLUMN;
import static com.wgzhao.addax.core.base.Key.HAVE_KERBEROS;
import static com.wgzhao.addax.core.base.Key.KERBEROS_KEYTAB_FILE_PATH;
import static com.wgzhao.addax.core.base.Key.KERBEROS_PRINCIPAL;
import static com.wgzhao.addax.core.base.Key.WHERE;
import static com.wgzhao.addax.core.spi.ErrorCode.CONFIG_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.ILLEGAL_VALUE;
import static com.wgzhao.addax.core.spi.ErrorCode.LOGIN_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.NOT_SUPPORT_TYPE;
import static com.wgzhao.addax.core.spi.ErrorCode.REQUIRED_VALUE;
import static com.wgzhao.addax.core.spi.ErrorCode.RUNTIME_ERROR;
import static com.wgzhao.addax.plugin.reader.kudureader.KuduKey.KUDU_OPERATORS;

/**
 * Kudu reader plugin
 */
public class KuduReader
        extends Reader
{
    private static final DateTimeFormatter DATE_FORMATTER = DateTimeFormatter.ofPattern(DEFAULT_DATE_FORMAT);

    /** Job. */
    public static class Job
            extends Reader.Job
    {
        private record WhereClause(String field, String operator, String value) {}

        private Configuration originalConfig = null;
        private String splitKey;
        private String lowerBound;
        private String upperBound;
        // Multi-character operators must precede single-character ones so "<=" is not matched as "<"
        private static final String PATTERN_FOR_WHERE = "^\\s*(\\w+)\\s*(>=|<=|!=|=|>|<)\\s*(.*)$";
        private static final Pattern pattern = Pattern.compile(PATTERN_FOR_WHERE);

        @Override
        public void init()
        {
            originalConfig = super.getPluginJobConf();
            originalConfig.getNecessaryValue(KuduKey.KUDU_MASTER_ADDRESSES, REQUIRED_VALUE);
            originalConfig.getNecessaryValue(KuduKey.TABLE, REQUIRED_VALUE);
            splitKey = originalConfig.getString(KuduKey.SPLIT_PK);
            lowerBound = originalConfig.getString(KuduKey.LOWER_BOUND, "min");
            upperBound = originalConfig.getString(KuduKey.UPPER_BOUND, "max");
        }

        @Override
        public List<Configuration> split(int adviceNumber)
        {
            List<Configuration> confList = new ArrayList<>();

            if (shouldSplit()) {
                BigInteger lower;
                BigInteger upper;
                try {
                    lower = new BigInteger(this.lowerBound.trim());
                    upper = new BigInteger(this.upperBound.trim());
                }
                catch (NumberFormatException e) {
                    throw AddaxException.asAddaxException(ILLEGAL_VALUE,
                            "Split bounds must be integers, got lowerBound=" + this.lowerBound
                                    + ", upperBound=" + this.upperBound, e);
                }
                if (lower.compareTo(upper) > 0) {
                    throw AddaxException.asAddaxException(ILLEGAL_VALUE,
                            "lowerBound (" + lower + ") must be less than or equal to upperBound (" + upper + ")");
                }

                BigInteger range = upper.subtract(lower).add(BigInteger.ONE);
                int requested = Math.max(adviceNumber, 1);
                int slices = range.compareTo(BigInteger.valueOf(requested)) < 0
                        ? range.intValue()
                        : requested;
                BigInteger step = range.divide(BigInteger.valueOf(slices));
                BigInteger remainder = range.remainder(BigInteger.valueOf(slices));

                BigInteger current = lower;
                for (int page = 0; page < slices; ++page) {
                    BigInteger size = step.add(page < remainder.intValue() ? BigInteger.ONE : BigInteger.ZERO);
                    BigInteger sliceUpper = current.add(size).subtract(BigInteger.ONE);
                    Configuration conf = this.originalConfig.clone();
                    conf.set(KuduKey.SPLIT_LOWER_BOUND, current.toString());
                    conf.set(KuduKey.SPLIT_UPPER_BOUND, sliceUpper.toString());
                    confList.add(conf);
                    current = sliceUpper.add(BigInteger.ONE);
                }
            }
            else {
                Configuration conf = this.originalConfig.clone();
                conf.set(KuduKey.SPLIT_LOWER_BOUND, "min");
                conf.set(KuduKey.SPLIT_UPPER_BOUND, "max");
                confList.add(conf);
            }

            return confList;
        }

        private boolean shouldSplit()
        {
            return StringUtils.isNotBlank(this.splitKey) && !"min".equals(this.lowerBound) && !"max".equals(this.upperBound);
        }

        @Override
        public void prepare()
        {
            List<String> where = this.originalConfig.getList(WHERE, String.class);
            if (where != null && !where.isEmpty()) {
                List<Configuration> result = new ArrayList<>();

                for (String w : where) {
                    WhereClause whereClause = parseWhereClause(w);
                    if (KUDU_OPERATORS.containsKey(whereClause.operator())) {
                        Configuration conf = Configuration.from(Map.of(
                                "field", whereClause.field(),
                                "op", whereClause.operator(),
                                "value", whereClause.value()));
                        result.add(conf);
                    }
                    else {
                        throw AddaxException.asAddaxException(NOT_SUPPORT_TYPE,
                                "Operator '%s' is unsupported".formatted(whereClause.operator()));
                    }
                }

                if (!result.isEmpty()) {
                    this.originalConfig.set(WHERE, result);
                }
            }
        }

        private WhereClause parseWhereClause(String whereClause)
        {
            Matcher matcher = pattern.matcher(whereClause);
            if (matcher.matches()) {
                return new WhereClause(
                        matcher.group(1).trim(),
                        matcher.group(2).trim(),
                        matcher.group(3).trim()
                );
            }
            throw AddaxException.asAddaxException(ILLEGAL_VALUE,
                    "Illegal where clause: " + whereClause);
        }

        @Override
        public void destroy()
        {
            //
        }
    }

    /** Task. */
    public static class Task
            extends Reader.Task
    {

        private KuduClient kuduClient;
        private String tableName;
        private String splitKey;
        private String lowerBound;
        private String upperBound;
        private Long scanRequestTimeout;
        private List<String> columns;
        private boolean specifyColumn = false;
        private List<Configuration> where;

        @Override
        public void init()
        {
            Configuration readerSliceConfig = super.getPluginJobConf();
            String masterAddresses = readerSliceConfig.getString(KuduKey.KUDU_MASTER_ADDRESSES);
            this.tableName = readerSliceConfig.getString(KuduKey.TABLE);
            long socketReadTimeoutMs = readerSliceConfig.getLong(KuduKey.SOCKET_READ_TIMEOUT, 10) * 1000L;
            this.scanRequestTimeout = readerSliceConfig.getLong(KuduKey.SCAN_REQUEST_TIMEOUT, 20L) * 1000L;

            boolean haveKerberos = readerSliceConfig.getBool(HAVE_KERBEROS, false);

            if (!haveKerberos) {
                this.kuduClient = new KuduClient.KuduClientBuilder(masterAddresses)
                        .defaultOperationTimeoutMs(socketReadTimeoutMs)
                        .build();
            }
            else {
                String kerberosKeytabFilePath = readerSliceConfig.getNecessaryValue(KERBEROS_KEYTAB_FILE_PATH, REQUIRED_VALUE);
                String kerberosPrincipal = readerSliceConfig.getNecessaryValue(KERBEROS_PRINCIPAL, REQUIRED_VALUE);
                org.apache.hadoop.conf.Configuration configuration = new org.apache.hadoop.conf.Configuration();
                configuration.set("hadoop.security.authentication", "kerberos");
                // UGI holds global static state; serialize login across concurrent reader tasks
                synchronized (KuduReader.class) {
                    UserGroupInformation.setConfiguration(configuration);
                    try {
                        UserGroupInformation.loginUserFromKeytab(kerberosPrincipal, kerberosKeytabFilePath);
                        this.kuduClient = UserGroupInformation.getLoginUser().doAs(
                                (PrivilegedExceptionAction<KuduClient>) () ->
                                        new KuduClient.KuduClientBuilder(masterAddresses)
                                                .defaultOperationTimeoutMs(socketReadTimeoutMs)
                                                .build());
                    }
                    catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw AddaxException.asAddaxException(LOGIN_ERROR,
                                "Interrupted during Kerberos authentication for Kudu", e);
                    }
                    catch (IOException e) {
                        throw AddaxException.asAddaxException(LOGIN_ERROR,
                                "Kerberos authentication failed for principal [" + kerberosPrincipal + "]", e);
                    }
                }
            }

            this.lowerBound = readerSliceConfig.getString(KuduKey.SPLIT_LOWER_BOUND);
            this.upperBound = readerSliceConfig.getString(KuduKey.SPLIT_UPPER_BOUND);
            this.splitKey = readerSliceConfig.getString(KuduKey.SPLIT_PK);
            this.columns = readerSliceConfig.getList(COLUMN, String.class);

            if (this.columns != null && !this.columns.isEmpty()) {
                this.specifyColumn = !(this.columns.size() == 1 && isWildcardColumn(this.columns.get(0)));
            }

            this.where = readerSliceConfig.getListConfiguration(WHERE);
        }

        private boolean isWildcardColumn(String column)
        {
            return "*".equals(column) || "\"*\"".equals(column);
        }

        @Override
        public void startRead(RecordSender recordSender)
        {
            KuduScanner scanner = null;
            try {
                KuduTable kuduTable = this.kuduClient.openTable(this.tableName);
                Schema schema = kuduTable.getSchema();
                scanner = buildScanner(kuduTable, schema);
                processRows(scanner, recordSender);
            }
            catch (KuduException ex) {
                throw AddaxException.asAddaxException(RUNTIME_ERROR, ex.getMessage(), ex);
            }
            finally {
                if (scanner != null) {
                    try {
                        scanner.close();
                    }
                    catch (KuduException ignored) {
                        // best-effort scanner cleanup on exit
                    }
                }
            }
        }

        private KuduScanner buildScanner(KuduTable kuduTable, Schema schema)
        {
            KuduScanner.KuduScannerBuilder builder = this.kuduClient.newScannerBuilder(kuduTable);

            if (this.scanRequestTimeout != null) {
                builder.scanRequestTimeout(this.scanRequestTimeout);
            }

            if (this.specifyColumn) {
                validateAndSetProjectedColumns(builder, schema);
            }

            if (shouldApplySplitPredicates()) {
                applySplitPredicates(builder, schema);
            }

            if (this.where != null && !this.where.isEmpty()) {
                List<KuduPredicate> predicates = processWhere(this.where, schema);
                predicates.forEach(builder::addPredicate);
            }

            return builder.build();
        }

        private boolean shouldApplySplitPredicates()
        {
            return StringUtils.isNotBlank(this.splitKey) && !"min".equals(this.lowerBound) && !"max".equals(this.upperBound);
        }

        private void applySplitPredicates(KuduScanner.KuduScannerBuilder builder, Schema schema)
        {
            if (!schema.hasColumn(this.splitKey)) {
                throw AddaxException.asAddaxException(ILLEGAL_VALUE,
                        "Split key column '%s' does not exist in table '%s'".formatted(this.splitKey, this.tableName));
            }
            long lower;
            long upper;
            try {
                lower = Long.parseLong(this.lowerBound.trim());
                upper = Long.parseLong(this.upperBound.trim());
            }
            catch (NumberFormatException e) {
                throw AddaxException.asAddaxException(ILLEGAL_VALUE,
                        "Invalid numeric split bounds: [" + this.lowerBound + ", " + this.upperBound + "]", e);
            }
            ColumnSchema splitCol = schema.getColumn(this.splitKey);
            builder.addPredicate(KuduPredicate.newComparisonPredicate(
                            splitCol, KuduPredicate.ComparisonOp.GREATER_EQUAL, lower))
                    .addPredicate(KuduPredicate.newComparisonPredicate(
                            splitCol, KuduPredicate.ComparisonOp.LESS_EQUAL, upper));
        }

        private void validateAndSetProjectedColumns(KuduScanner.KuduScannerBuilder builder, Schema schema)
        {
            for (String column : this.columns) {
                if (!schema.hasColumn(column)) {
                    throw AddaxException.asAddaxException(
                            ILLEGAL_VALUE,
                            "Column '%s' does not exist in table '%s'".formatted(column, this.tableName)
                    );
                }
            }
            builder.setProjectedColumnNames(this.columns);
        }

        private void processRows(KuduScanner scanner, RecordSender recordSender)
                throws KuduException
        {
            List<ColumnSchema> columnSchemas = scanner.getProjectionSchema().getColumns();
            int columnCount = columnSchemas.size();
            Type[] columnTypes = new Type[columnCount];
            for (int i = 0; i < columnCount; i++) {
                columnTypes[i] = columnSchemas.get(i).getType();
            }
            // Match KuduWriterTask's local-offset convention without polling the clock per row
            long offsetMillis = ZoneId.systemDefault().getRules().getOffset(Instant.now()).getTotalSeconds() * 1_000L;

            while (scanner.hasMoreRows()) {
                RowResultIterator rows = scanner.nextRows();
                while (rows.hasNext()) {
                    processRow(rows.next(), columnTypes, offsetMillis, recordSender);
                }
            }
        }

        private void processRow(RowResult result, Type[] columnTypes, long offsetMillis, RecordSender recordSender)
        {
            Record record = recordSender.createRecord();
            boolean isDirtyRecord = false;

            for (int i = 0; i < columnTypes.length; i++) {
                if (result.isNull(i)) {
                    record.addColumn(new StringColumn());
                    continue;
                }

                try {
                    addColumnToRecord(record, result, i, columnTypes[i], offsetMillis);
                }
                catch (Exception e) {
                    isDirtyRecord = true;
                    getTaskPluginCollector().collectDirtyRecord(record, e,
                            "Invalid kudu data type: " + columnTypes[i].getName());
                    break;
                }
            }

            if (!isDirtyRecord) {
                recordSender.sendToWriter(record);
            }
        }

        private void addColumnToRecord(Record record, RowResult result, int index, Type columnType, long offsetMillis)
        {
            switch (columnType) {
                case INT8 -> record.addColumn(new LongColumn((long) result.getByte(index)));
                case INT16 -> record.addColumn(new LongColumn((long) result.getShort(index)));
                case INT32 -> record.addColumn(new LongColumn(result.getInt(index)));
                case INT64 -> record.addColumn(new LongColumn(result.getLong(index)));
                case BINARY -> record.addColumn(new BytesColumn(result.getBinaryCopy(index)));
                case STRING -> record.addColumn(new StringColumn(result.getString(index)));
                case VARCHAR -> record.addColumn(new StringColumn(result.getVarchar(index)));
                case BOOL -> record.addColumn(new BoolColumn(result.getBoolean(index)));
                case FLOAT -> record.addColumn(new DoubleColumn(result.getFloat(index)));
                case DOUBLE -> record.addColumn(new DoubleColumn(result.getDouble(index)));
                case DATE -> record.addColumn(new DateColumn(result.getDate(index)));
                case UNIXTIME_MICROS -> {
                    long ts = Math.floorDiv(result.getLong(index), 1_000L) - offsetMillis;
                    record.addColumn(new TimestampColumn(ts));
                }
                case DECIMAL -> record.addColumn(new DoubleColumn(result.getDecimal(index)));
                default -> throw new IllegalStateException("Unexpected column type: " + columnType);
            }
        }

        private List<KuduPredicate> processWhere(List<Configuration> where, Schema schema)
        {
            List<KuduPredicate> predicates = new ArrayList<>();

            for (Configuration conf : where) {
                String field = conf.getString("field");
                if (!schema.hasColumn(field)) {
                    throw AddaxException.asAddaxException(
                            ILLEGAL_VALUE,
                            "Column '%s' in where clause does not exist in table '%s'".formatted(field, this.tableName)
                    );
                }

                KuduPredicate.ComparisonOp op = KUDU_OPERATORS.get(conf.getString("op"));
                ColumnSchema column = schema.getColumn(field);
                String value = conf.getString("value");

                predicates.add(createPredicate(column, op, value));
            }

            return predicates;
        }

        private KuduPredicate createPredicate(ColumnSchema column, KuduPredicate.ComparisonOp op, String value)
        {
            try {
                return switch (column.getType()) {
                    case INT8, INT16, INT32, INT64 -> KuduPredicate.newComparisonPredicate(column, op, Long.parseLong(value));
                    case BOOL -> KuduPredicate.newComparisonPredicate(column, op, Boolean.parseBoolean(value));
                    case STRING, VARCHAR -> KuduPredicate.newComparisonPredicate(column, op, value);
                    case DATE -> KuduPredicate.newComparisonPredicate(column, op, Date.valueOf(value));
                    case FLOAT -> KuduPredicate.newComparisonPredicate(column, op, Float.parseFloat(value));
                    case DOUBLE -> KuduPredicate.newComparisonPredicate(column, op, Double.parseDouble(value));
                    case DECIMAL -> KuduPredicate.newComparisonPredicate(column, op, new BigDecimal(value));
                    case BINARY -> KuduPredicate.newComparisonPredicate(column, op, value.getBytes(StandardCharsets.UTF_8));
                    case UNIXTIME_MICROS -> {
                        LocalDateTime ldt = LocalDateTime.parse(value, DATE_FORMATTER);
                        ZoneId zone = ZoneId.systemDefault();
                        Instant instant = ldt.atZone(zone).toInstant();
                        long offsetSecs = zone.getRules().getOffset(instant).getTotalSeconds();
                        long ts = instant.toEpochMilli() * 1_000L + offsetSecs * 1_000_000L;
                        yield KuduPredicate.newComparisonPredicate(column, op, ts);
                    }
                    default -> throw new IllegalStateException("Unexpected type: " + column.getType());
                };
            }
            catch (DateTimeParseException | IllegalArgumentException e) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        "Cannot parse value '%s' for column '%s' (%s)".formatted(value, column.getName(), column.getType()), e);
            }
        }

        @Override
        public void destroy()
        {
            try {
                if (this.kuduClient != null) {
                    this.kuduClient.close();
                }
            }
            catch (KuduException ex) {
                throw AddaxException.asAddaxException(RUNTIME_ERROR, ex.getMessage(), ex);
            }
        }
    }
}
