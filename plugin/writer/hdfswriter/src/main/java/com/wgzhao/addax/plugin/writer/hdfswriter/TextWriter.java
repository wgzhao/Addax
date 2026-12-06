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

package com.wgzhao.addax.plugin.writer.hdfswriter;

import com.wgzhao.addax.core.base.Constant;
import com.wgzhao.addax.core.base.Key;
import com.wgzhao.addax.core.element.Column;
import com.wgzhao.addax.core.element.Record;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.plugin.RecordReceiver;
import com.wgzhao.addax.core.plugin.TaskPluginCollector;
import com.wgzhao.addax.core.util.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.common.type.HiveDecimal;
import org.apache.hadoop.io.compress.CompressionCodec;
import org.apache.hadoop.util.ReflectionUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedOutputStream;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.nio.charset.Charset;
import java.sql.Timestamp;
import java.util.Base64;
import java.util.List;
import java.util.Locale;

import static com.wgzhao.addax.core.spi.ErrorCode.IO_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.NOT_SUPPORT_TYPE;

/** Text Writer. */
public class TextWriter
        extends HdfsHelper
        implements IHDFSWriter
{
    private static final Logger logger = LoggerFactory.getLogger(TextWriter.class.getName());
    private static final int IO_BUFFER_SIZE = 64 * 1024;
    private static final int INITIAL_CHAR_BUF_SIZE = 1024;

    /**
     * The resolved shape of one configured column.
     *
     * @param name the field name, for diagnostics
     * @param declaredType the type as configured, for diagnostics
     * @param type the resolved destination type
     */
    private record ColumnPlan(String name, String declaredType, SupportHiveDataType type)
    {
    }

    /**
     * Everything a task needs to render a record, resolved once instead of for every field of
     * every record.
     *
     * @param fieldDelimiter the delimiter placed between two fields
     * @param encoding the charset the line is written in
     * @param nullFormat the text written for a null field, or null to keep it empty
     * @param columns the resolved columns, in the configured order
     */
    private record TextPlan(char fieldDelimiter, Charset encoding, String nullFormat,
            ColumnPlan[] columns)
    {
    }

    /**
     * Resolve the task options and every column type up front.
     * <p>
     * A column type that cannot be resolved fails for every record, so it belongs here rather than
     * in the per-record dirty collection, where it would leave an empty file and a job that still
     * reported success.
     *
     * @param config the task configuration
     * @return the resolved plan
     */
    private static TextPlan buildPlan(Configuration config)
    {
        List<Configuration> columns = config.getListConfiguration(Key.COLUMN);
        ColumnPlan[] resolved = new ColumnPlan[columns.size()];
        for (int i = 0; i < columns.size(); i++) {
            Configuration column = columns.get(i);
            String declaredType = column.getString(Key.TYPE);
            SupportHiveDataType type;
            try {
                type = SupportHiveDataType.of(declaredType);
            }
            catch (IllegalArgumentException e) {
                type = null;
            }

            // the text writer has no representation for a collection column either
            if (type == null || type == SupportHiveDataType.ARRAY || type == SupportHiveDataType.MAP) {
                throw AddaxException.asAddaxException(NOT_SUPPORT_TYPE,
                        String.format("Unsupported field type. Field name: [%s], Field type: [%s].",
                                column.getString(Key.NAME), declaredType));
            }
            resolved[i] = new ColumnPlan(column.getString(Key.NAME), declaredType, type);
        }

        return new TextPlan(
                config.getChar(Key.FIELD_DELIMITER),
                Charset.forName(config.getString(Key.ENCODING, Constant.DEFAULT_ENCODING)),
                config.getString(Key.NULL_FORMAT, null),
                resolved);
    }

    /** Textwriter. */
    public TextWriter(Configuration conf)
    {
        super();
        getFileSystem(conf);
    }

    @Override
    public void write(RecordReceiver lineReceiver, Configuration config, String fileName, TaskPluginCollector taskPluginCollector)
    {
        String compress = config.getString(Key.COMPRESS, "NONE").toUpperCase(Locale.ROOT).trim();
        TextPlan plan = buildPlan(config);

        CompressionCodec codec = null;
        String targetFileName = fileName;
        if (!"NONE".equals(compress)) {
            Class<? extends CompressionCodec> codecClass = getCompressCodec(compress);
            codec = ReflectionUtils.newInstance(codecClass, conf);
            // Strip only the file extension (after the last path separator), never a dot in a hidden directory
            int lastDot = fileName.lastIndexOf('.');
            int lastSlash = fileName.lastIndexOf('/');
            String baseName = (lastDot > lastSlash) ? fileName.substring(0, lastDot) : fileName;
            targetFileName = baseName + codec.getDefaultExtension();
        }

        Path outputPath = new Path(targetFileName);
        StringBuilder line = new StringBuilder(Math.max(256, plan.columns().length * 16));
        char[] copyBuf = new char[INITIAL_CHAR_BUF_SIZE];

        try (OutputStream out = openOutputStream(outputPath, codec);
                BufferedWriter writer = new BufferedWriter(
                        new OutputStreamWriter(out, plan.encoding()), IO_BUFFER_SIZE)) {
            Record record;
            while ((record = lineReceiver.getFromReader()) != null) {
                line.setLength(0);
                if (formatRecord(record, plan, line, taskPluginCollector)) {
                    line.append('\n');
                    int len = line.length();
                    if (len > copyBuf.length) {
                        copyBuf = new char[Math.max(len, copyBuf.length * 2)];
                    }
                    line.getChars(0, len, copyBuf, 0);
                    writer.write(copyBuf, 0, len);
                }
            }
        }
        catch (IOException e) {
            logger.error("IO exception occurred while writing text file [{}]", targetFileName);
            // no per-task cleanup here: the parent is the staging directory shared by every split
            // task, and Job.destroy() removes the whole staging directory on failure anyway
            throw AddaxException.asAddaxException(IO_ERROR, e);
        }
    }

    private OutputStream openOutputStream(Path outputPath, CompressionCodec codec)
            throws IOException
    {
        FSDataOutputStream fsOut = fileSystem.create(outputPath, true);
        try {
            if (codec != null) {
                OutputStream bufferedFsOut = new BufferedOutputStream(fsOut, IO_BUFFER_SIZE);
                return new BufferedOutputStream(codec.createOutputStream(bufferedFsOut), IO_BUFFER_SIZE);
            }
            return new BufferedOutputStream(fsOut, IO_BUFFER_SIZE);
        }
        catch (Throwable t) {
            try {
                fsOut.close();
            }
            catch (IOException suppressed) {
                t.addSuppressed(suppressed);
            }
            throw t;
        }
    }

    /**
     * Render one record into the reusable {@code line} buffer.
     *
     * @param record the record to render
     * @param plan the resolved task options
     * @param line the reusable output buffer
     * @param taskPluginCollector collects the record when a field cannot be converted
     * @return {@code true} if the record was formatted cleanly, {@code false} if rejected as dirty
     */
    private boolean formatRecord(
            Record record, TextPlan plan, StringBuilder line, TaskPluginCollector taskPluginCollector)
    {
        ColumnPlan[] columns = plan.columns();
        int recordLength = Math.min(record.getColumnNumber(), columns.length);
        char delimiter = plan.fieldDelimiter();
        String nullFormat = plan.nullFormat();

        for (int i = 0; i < recordLength; i++) {
            if (i > 0) {
                line.append(delimiter);
            }

            Column column = record.getColumn(i);
            if (null == column || null == column.getRawData()) {
                // nullFormat stays null when it is not configured, which renders as an empty
                // field exactly as an unset field always has
                if (null != nullFormat) {
                    line.append(nullFormat);
                }
                continue;
            }

            ColumnPlan columnPlan = columns[i];
            try {
                appendValue(line, column, columnPlan.type());
            }
            catch (Exception e) {
                logger.warn("Warn: convert field[{}] from [{}] to [{}] error.",
                        columnPlan.name(), column.getRawData(), columnPlan.declaredType());
                taskPluginCollector.collectDirtyRecord(record, String.format(
                        "Type conversion error: target field type: [%s], field value: [%s].",
                        columnPlan.declaredType(), column.getRawData()));
                return false;
            }
        }
        return true;
    }

    /**
     * Convert and append one field directly into {@code line}, avoiding unnecessary intermediate
     * String/boxed-number round trips.
     *
     * @param line the destination line buffer
     * @param column the column holding the value
     * @param columnType the resolved destination type
     */
    private void appendValue(StringBuilder line, Column column, SupportHiveDataType columnType)
    {
        Column.Type sourceType = column.getType();
        switch (columnType) {
            case TINYINT -> {
                if (sourceType == Column.Type.LONG) {
                    long v = column.asLong();
                    if (v < Byte.MIN_VALUE || v > Byte.MAX_VALUE) {
                        throw new NumberFormatException("Value out of TINYINT range: " + v);
                    }
                    line.append((byte) v);
                }
                else {
                    line.append(Byte.parseByte(column.getRawData().toString()));
                }
            }
            case SMALLINT -> {
                if (sourceType == Column.Type.LONG) {
                    long v = column.asLong();
                    if (v < Short.MIN_VALUE || v > Short.MAX_VALUE) {
                        throw new NumberFormatException("Value out of SMALLINT range: " + v);
                    }
                    line.append((short) v);
                }
                else {
                    line.append(Short.parseShort(column.getRawData().toString()));
                }
            }
            case INT -> {
                if (sourceType == Column.Type.LONG) {
                    long v = column.asLong();
                    if (v < Integer.MIN_VALUE || v > Integer.MAX_VALUE) {
                        throw new NumberFormatException("Value out of INT range: " + v);
                    }
                    line.append((int) v);
                }
                else {
                    line.append(Integer.parseInt(column.getRawData().toString()));
                }
            }
            case BIGINT -> line.append(column.asLong().longValue());
            case FLOAT -> {
                if (sourceType == Column.Type.DOUBLE || sourceType == Column.Type.LONG) {
                    line.append(column.asDouble().floatValue());
                }
                else {
                    line.append(Float.parseFloat(column.getRawData().toString()));
                }
            }
            case DOUBLE -> line.append(column.asDouble().doubleValue());
            case STRING, VARCHAR, CHAR -> {
                if (sourceType == Column.Type.STRING) {
                    line.append((String) column.getRawData());
                }
                else {
                    line.append(formatTimeWithNanos(column, columnTimeZone));
                }
            }
            case DECIMAL -> {
                HiveDecimal hd = HiveDecimal.create(column.asBigDecimal());
                if (hd == null) {
                    throw new IllegalArgumentException(
                            "Decimal value out of HiveDecimal range: " + column.getRawData());
                }
                line.append(hd);
            }
            case BOOLEAN -> line.append(column.asBoolean().booleanValue());
            case DATE -> line.append(org.apache.hadoop.hive.common.type.Date.valueOf(column.asString()));
            case TIMESTAMP -> {
                if (sourceType == Column.Type.TIMESTAMP) {
                    line.append(column.asTimestamp());
                }
                else {
                    line.append(Timestamp.valueOf(column.asString()));
                }
            }
            // base64 rather than the raw array: appending a byte[] would render its identity hash
            // and lose the content entirely
            case BINARY -> line.append(Base64.getEncoder().encodeToString(column.asBytes()));
            default -> throw AddaxException.asAddaxException(NOT_SUPPORT_TYPE,
                    String.format("Unsupported field type: [%s].", columnType));
        }
    }
}
