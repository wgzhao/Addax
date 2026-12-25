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

package com.wgzhao.addax.plugin.reader.dbfreader;

import com.linuxense.javadbf.DBFDataType;
import com.linuxense.javadbf.DBFReader;
import com.linuxense.javadbf.DBFRow;
import com.wgzhao.addax.core.base.Constant;
import com.wgzhao.addax.core.base.Key;
import com.wgzhao.addax.core.element.BoolColumn;
import com.wgzhao.addax.core.element.BytesColumn;
import com.wgzhao.addax.core.element.Column;
import com.wgzhao.addax.core.element.ColumnCast;
import com.wgzhao.addax.core.element.ColumnEntry;
import com.wgzhao.addax.core.element.DateColumn;
import com.wgzhao.addax.core.element.DoubleColumn;
import com.wgzhao.addax.core.element.LongColumn;
import com.wgzhao.addax.core.element.Record;
import com.wgzhao.addax.core.element.StringColumn;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.plugin.RecordSender;
import com.wgzhao.addax.core.spi.Reader;
import com.wgzhao.addax.core.util.Configuration;
import com.wgzhao.addax.storage.reader.StorageReaderUtil;
import com.wgzhao.addax.storage.util.FileHelper;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedInputStream;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.nio.charset.Charset;
import java.text.DateFormat;
import java.text.ParseException;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Locale;

import static com.wgzhao.addax.core.spi.ErrorCode.ILLEGAL_VALUE;
import static com.wgzhao.addax.core.spi.ErrorCode.IO_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.NOT_SUPPORT_TYPE;
import static com.wgzhao.addax.core.spi.ErrorCode.REQUIRED_VALUE;
import static com.wgzhao.addax.core.spi.ErrorCode.RUNTIME_ERROR;

/**
 * Created by zhongtian.hu on 19-8-8.
 */
public class DbfReader
        extends Reader
{
    private enum ColumnType
    {
        STRING, LONG, DOUBLE, DECIMAL, BOOLEAN, DATE, TIMESTAMP, BYTES;

        static ColumnType parse(String type)
        {
            if (StringUtils.isBlank(type)) {
                throw AddaxException.asAddaxException(NOT_SUPPORT_TYPE, "Column type must not be blank");
            }
            try {
                return ColumnType.valueOf(type.trim().toUpperCase(Locale.ROOT));
            }
            catch (IllegalArgumentException e) {
                throw AddaxException.asAddaxException(
                        NOT_SUPPORT_TYPE, "Unsupported column type: '" + type + "'", e);
            }
        }
    }

    /** Job. */
    public static class Job
            extends Reader.Job
    {
        private static final Logger LOG = LoggerFactory.getLogger(Job.class);

        private Configuration originConfig = null;
        private List<String> path = null;
        private List<String> sourceFiles;

        @Override
        public void init()
        {
            this.originConfig = this.getPluginJobConf();
            StorageReaderUtil.validateParameter(this.originConfig);
            this.validateParameter();
        }

        private void validateParameter()
        {
            // Compatible with older configs where path could be a single string
            Object rawPath = this.originConfig.get(Key.PATH);
            if (rawPath == null) {
                throw AddaxException.asAddaxException(REQUIRED_VALUE, "The parameter 'path' is required.");
            }
            if (rawPath instanceof List<?>) {
                path = this.originConfig.getList(Key.PATH, String.class);
                if (path == null || path.isEmpty()) {
                    throw AddaxException.asAddaxException(
                            REQUIRED_VALUE,
                            "Nothing to read due to no file path specified.");
                }
            }
            else {
                String pathInString = this.originConfig.getString(Key.PATH);
                if (StringUtils.isBlank(pathInString)) {
                    throw AddaxException.asAddaxException(REQUIRED_VALUE, "The parameter 'path' is required.");
                }
                path = List.of(pathInString);
            }

            List<Configuration> columns = this.originConfig.getListConfiguration(Key.COLUMN);
            if (columns != null) {
                for (Configuration eachColumnConf : columns) {
                    ColumnType.parse(eachColumnConf.getString(Key.TYPE));
                }
            }
        }

        @Override
        public void prepare()
        {
            LOG.debug("prepare() begin...");

            this.sourceFiles = FileHelper.buildSourceTargets(this.path);
            if (this.sourceFiles.isEmpty()) {
                throw AddaxException.asAddaxException(
                        RUNTIME_ERROR, "can not find any files to read in " + this.originConfig.getString(Key.PATH));
            }

            LOG.info("{} file(s) to be read", this.sourceFiles.size());
        }

        @Override
        public void destroy()
        {
            //
        }

        @Override
        public List<Configuration> split(int adviceNumber)
        {
            LOG.debug("split() begin...");
            List<Configuration> readerSplitConfigs = new ArrayList<>();

            int splitNumber = Math.min(this.sourceFiles.size(), Math.max(adviceNumber, 1));
            List<List<String>> splitSourceFiles = FileHelper.splitSourceFiles(this.sourceFiles, splitNumber);
            for (List<String> files : splitSourceFiles) {
                Configuration splitConfig = this.originConfig.clone();
                splitConfig.set(Key.SOURCE_FILES, files);
                readerSplitConfigs.add(splitConfig);
            }
            LOG.debug("split() ok and end...");
            return readerSplitConfigs;
        }
    }

    /** Task. */
    public static class Task
            extends Reader.Task
    {
        private static final Logger LOG = LoggerFactory.getLogger(Task.class);

        private Configuration readerSliceConfig;
        private List<String> sourceFiles;

        @Override
        public void init()
        {
            this.readerSliceConfig = this.getPluginJobConf();
            this.sourceFiles = this.readerSliceConfig.getList(Key.SOURCE_FILES, String.class);
        }

        @Override
        public void destroy()
        {
            //
        }

        @Override
        public void startRead(RecordSender recordSender)
        {
            LOG.debug("begin reading dbf files...");
            String encode = readerSliceConfig.getString(Key.ENCODING, Constant.DEFAULT_ENCODING);
            Charset charset = Charset.forName(encode);
            String nullFormat = readerSliceConfig.getString(Key.NULL_FORMAT);
            List<ColumnEntry> columns = StorageReaderUtil.getListColumnEntry(readerSliceConfig, Key.COLUMN);
            if (columns == null || columns.isEmpty()) {
                columns = getColumnInfo(this.sourceFiles.get(0), charset);
            }
            if (columns == null || columns.isEmpty()) {
                throw AddaxException.asAddaxException(
                        RUNTIME_ERROR, "can not retrieve the field information from " + this.sourceFiles.get(0));
            }

            int colNum = columns.size();
            ColumnType[] colTypes = new ColumnType[colNum];
            for (int i = 0; i < colNum; i++) {
                colTypes[i] = ColumnType.parse(columns.get(i).getType());
            }

            for (String fileName : this.sourceFiles) {
                if (StringUtils.isBlank(fileName)) {
                    LOG.warn("source file name is blank, continue...");
                    continue;
                }
                LOG.info("begin reading file : [{}]", fileName);
                try (InputStream in = new BufferedInputStream(new FileInputStream(fileName));
                        DBFReader reader = new DBFReader(in, charset)) {
                    int fieldCount = reader.getFieldCount();
                    validateColumnIndices(columns, fieldCount, fileName);
                    DBFRow row;
                    while ((row = reader.nextRow()) != null) {
                        Record record = recordSender.createRecord();
                        try {
                            for (int i = 0; i < colNum; i++) {
                                ColumnEntry entry = columns.get(i);
                                Object raw = entry.getValue() != null
                                        ? entry.getValue()
                                        : row.getObject(entry.getIndex());
                                record.addColumn(convertValue(raw, colTypes[i],
                                        entry.getIsoDateFormatter(), entry.getDateFormat(), nullFormat, charset));
                            }
                        }
                        catch (Exception e) {
                            getTaskPluginCollector().collectDirtyRecord(record, e);
                            continue;
                        }
                        // Keep transport outside the conversion catch so fatal exchanger errors
                        // (e.g. SHUT_DOWN_TASK, OVER_LIMIT_ERROR) abort the task instead of being
                        // recorded as dirty rows.
                        recordSender.sendToWriter(record);
                    }
                }
                catch (IOException e) {
                    throw AddaxException.asAddaxException(IO_ERROR, "Failed to read file '" + fileName + "'", e);
                }
            }
            LOG.debug("end reading dbf files...");
        }

        private void validateColumnIndices(List<ColumnEntry> columns, int fieldCount, String fileName)
        {
            for (ColumnEntry entry : columns) {
                if (entry.getValue() != null) {
                    continue;
                }
                Integer idx = entry.getIndex();
                if (idx == null || idx < 0 || idx >= fieldCount) {
                    throw AddaxException.asAddaxException(ILLEGAL_VALUE,
                            "Column index " + idx + " is out of bounds for DBF file '" + fileName
                                    + "' with " + fieldCount + " field(s)");
                }
            }
        }

        private Column convertValue(Object raw, ColumnType type, DateTimeFormatter isoDateFormatter,
                DateFormat dateFormat, String nullFormat, Charset charset)
                throws ParseException
        {
            if (raw == null) {
                return nullColumn(type);
            }
            if (type != ColumnType.BYTES && raw instanceof byte[] bytes) {
                // javadbf returns byte[] for VARCHAR when the table has no _NullFlags field;
                // decode with the configured charset so text fields do not render as "[B@...".
                raw = new String(bytes, charset);
            }
            if (raw instanceof String str && str.equals(nullFormat)) {
                return nullColumn(type);
            }
            return switch (type) {
                case LONG -> {
                    if (raw instanceof BigDecimal bd) {
                        yield new LongColumn(bd.toBigInteger());
                    }
                    if (raw instanceof Number n) {
                        yield new LongColumn(n.longValue());
                    }
                    yield new LongColumn(raw.toString());
                }
                case DOUBLE, DECIMAL -> {
                    if (raw instanceof BigDecimal bd) {
                        yield new DoubleColumn(bd);
                    }
                    if (raw instanceof Number n) {
                        yield new DoubleColumn(n.doubleValue());
                    }
                    yield new DoubleColumn(raw.toString());
                }
                case BOOLEAN -> {
                    if (raw instanceof Boolean b) {
                        yield new BoolColumn(b);
                    }
                    yield new BoolColumn(raw.toString());
                }
                case DATE, TIMESTAMP -> {
                    if (raw instanceof Date d) {
                        // javadbf constructs java.util.Date via hybrid GregorianCalendar; extract
                        // civil fields through java.sql.Date/Timestamp so pre-1582 dates stay exact
                        yield type == ColumnType.DATE
                                ? new DateColumn(new java.sql.Date(d.getTime()).toLocalDate())
                                : new DateColumn(new java.sql.Timestamp(d.getTime()).toLocalDateTime());
                    }
                    String s = raw.toString();
                    yield ColumnCast.parseDateColumn(s, isoDateFormatter, dateFormat);
                }
                case BYTES -> {
                    if (raw instanceof byte[] bytes) {
                        yield new BytesColumn(bytes);
                    }
                    yield new BytesColumn(raw.toString().getBytes(charset));
                }
                case STRING -> {
                    String s = raw.toString();
                    yield s.equals(nullFormat) ? new StringColumn() : new StringColumn(s);
                }
            };
        }

        private static Column nullColumn(ColumnType type)
        {
            return switch (type) {
                case LONG -> new LongColumn((Long) null);
                case DOUBLE, DECIMAL -> new DoubleColumn((Double) null);
                case BOOLEAN -> new BoolColumn((Boolean) null);
                case DATE, TIMESTAMP -> new DateColumn();
                case BYTES -> new BytesColumn();
                case STRING -> new StringColumn();
            };
        }

        /**
         * get column description from dbf file
         *
         * @param fPath dbf file path
         * @param charset the dbf file charset
         * @return list of column entry
         */
        private List<ColumnEntry> getColumnInfo(String fPath, Charset charset)
        {
            List<ColumnEntry> column = new ArrayList<>();
            try (InputStream in = new BufferedInputStream(new FileInputStream(fPath));
                    DBFReader reader = new DBFReader(in, charset)) {
                for (int i = 0; i < reader.getFieldCount(); i++) {
                    ColumnEntry columnEntry = new ColumnEntry();
                    columnEntry.setIndex(i);
                    DBFDataType type = reader.getField(i).getType();
                    switch (type) {
                        case DATE:
                            columnEntry.setType("date");
                            break;
                        case NUMERIC:
                            if (reader.getField(i).getDecimalCount() > 0) {
                                columnEntry.setType("double");
                            }
                            else {
                                columnEntry.setType("long");
                            }
                            break;
                        case FLOATING_POINT:
                        case DOUBLE:
                            columnEntry.setType("double");
                            break;
                        case LOGICAL:
                            columnEntry.setType("boolean");
                            break;
                        case MEMO:
                        case BINARY:
                        case BLOB:
                        case GENERAL_OLE:
                        case PICTURE:
                        case VARBINARY:
                            columnEntry.setType("bytes");
                            break;
                        case CURRENCY:
                            columnEntry.setType("decimal");
                            break;
                        case LONG:
                        case AUTOINCREMENT:
                            columnEntry.setType("long");
                            break;
                        case TIMESTAMP:
                        case TIMESTAMP_DBASE7:
                            columnEntry.setType("timestamp");
                            break;
                        default:
                            columnEntry.setType("string");
                            break;
                    }
                    column.add(columnEntry);
                }
                return column;
            }
            catch (IOException e) {
                throw AddaxException.asAddaxException(
                        IO_ERROR, "can not retrieve the field information from " + fPath, e);
            }
        }
    }
}
