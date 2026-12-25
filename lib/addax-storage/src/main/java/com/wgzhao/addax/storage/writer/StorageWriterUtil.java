/*
 *
 *  * Licensed to the Apache Software Foundation (ASF) under one
 *  * or more contributor license agreements.  See the NOTICE file
 *  * distributed with this work for additional information
 *  * regarding copyright ownership.  The ASF licenses this file
 *  * to you under the Apache License, Version 2.0 (the
 *  * "License"); you may not use this file except in compliance
 *  * with the License.  You may obtain a copy of the License at
 *  *
 *  *   http://www.apache.org/licenses/LICENSE-2.0
 *  *
 *  * Unless required by applicable law or agreed to in writing,
 *  * software distributed under the License is distributed on an
 *  * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  * KIND, either express or implied.  See the License for the
 *  * specific language governing permissions and limitations
 *  * under the License.
 *
 */

package com.wgzhao.addax.storage.writer;

import com.wgzhao.addax.core.base.Constant;
import com.wgzhao.addax.core.base.Key;
import com.wgzhao.addax.core.compress.ZipCycleOutputStream;
import com.wgzhao.addax.core.element.BoolColumn;
import com.wgzhao.addax.core.element.Column;
import com.wgzhao.addax.core.element.DateColumn;
import com.wgzhao.addax.core.element.LongColumn;
import com.wgzhao.addax.core.element.Record;
import com.wgzhao.addax.core.element.TimestampColumn;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.plugin.RecordReceiver;
import com.wgzhao.addax.core.plugin.TaskPluginCollector;
import com.wgzhao.addax.core.util.Configuration;
import com.wgzhao.addax.storage.util.FileHelper;
import org.apache.commons.compress.compressors.CompressorException;
import org.apache.commons.compress.compressors.CompressorStreamFactory;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVPrinter;
import org.apache.commons.io.Charsets;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStream;
import java.io.OutputStreamWriter;
import java.io.UnsupportedEncodingException;
import java.text.DateFormat;
import java.text.SimpleDateFormat;
import java.time.DateTimeException;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;

import static com.wgzhao.addax.core.spi.ErrorCode.CONFIG_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.ENCODING_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.IO_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.NOT_SUPPORT_TYPE;
import static com.wgzhao.addax.core.spi.ErrorCode.REQUIRED_VALUE;

/**
 * Utility class for writing storage files with various compression formats.
 * Provides methods for writing compressed streams, validating configurations,
 * and converting data records to different output formats.
 *
 * @author wgzhao
 * @since 1.0.0
 */
public final class StorageWriterUtil
{
    private static final Logger LOG = LoggerFactory.getLogger(StorageWriterUtil.class);

    /**
     * Supported write modes for file output
     */
    private static final Set<String> SUPPORTED_WRITE_MODES = Set.of("truncate", "append", "nonConflict", "overwrite");

    /**
     * Private constructor to prevent instantiation
     */
    private StorageWriterUtil()
    {
        // Utility class
    }

    /**
     * Validate writer configuration parameters including write mode, encoding,
     * and field delimiter.
     *
     * <p>Compression is deliberately not checked here: it is only meaningful for
     * writers that emit through {@link #writeToStream}, while format-native writers
     * (ORC/PARQUET/TEXT on hdfs/s3) accept their own codec sets. Those writers must
     * invoke {@link #validateCompression} explicitly, or validate codecs themselves.
     *
     * @param writerConfiguration the configuration to validate
     * @throws AddaxException if validation fails
     */
    public static void validateParameter(Configuration writerConfiguration)
    {
        validateWriteMode(writerConfiguration);
        validateEncoding(writerConfiguration);
        validateFieldDelimiter(writerConfiguration);
        validateFileFormat(writerConfiguration);
    }

    /**
     * Validate the write mode parameter.
     *
     * @param writerConfiguration configuration to validate
     * @throws AddaxException if write mode is invalid
     */
    private static void validateWriteMode(Configuration writerConfiguration)
    {
        String writeMode = writerConfiguration.getNecessaryValue(Key.WRITE_MODE, REQUIRED_VALUE).trim();
        // match case-insensitively but store the canonical spelling: the writers compare the
        // value literally, so a job that spelled it "NONCONFLICT" used to run and now aborts
        String canonicalMode = SUPPORTED_WRITE_MODES.stream()
                .filter(mode -> mode.equalsIgnoreCase(writeMode))
                .findFirst()
                .orElseThrow(() -> AddaxException.illegalConfigValue(Key.WRITE_MODE, writeMode,
                        "valid write modes " + String.join(",", SUPPORTED_WRITE_MODES)));
        writerConfiguration.set(Key.WRITE_MODE, canonicalMode);
        LOG.debug("Validated write mode: {}", canonicalMode);
    }

    /**
     * Validate the encoding parameter.
     *
     * @param writerConfiguration configuration to validate
     * @throws AddaxException if encoding is not supported
     */
    private static void validateEncoding(Configuration writerConfiguration)
    {
        String encoding = writerConfiguration.getString(Key.ENCODING);
        if (StringUtils.isBlank(encoding)) {
            LOG.warn("The item encoding is empty, uses [{}] as default.", Constant.DEFAULT_ENCODING);
            writerConfiguration.set(Key.ENCODING, Constant.DEFAULT_ENCODING);
        }
        else {
            try {
                encoding = encoding.trim();
                writerConfiguration.set(Key.ENCODING, encoding);
                Charsets.toCharset(encoding);
                LOG.debug("Validated encoding: {}", encoding);
            }
            catch (Exception e) {
                throw AddaxException.asAddaxException(
                        NOT_SUPPORT_TYPE,
                        String.format("The encoding [%s] is unsupported.", encoding), e);
            }
        }
    }

    /**
     * Validate the compression parameter against the codecs commons-compress can emit.
     *
     * <p>Only writers that write through {@link #writeToStream} (whose {@code createWriter}
     * maps the mode via commons-compress) should call this; format-native writers such as
     * the hdfs/s3 writer have their own per-format codec vocabularies.
     *
     * @param writerConfiguration configuration to validate
     */
    public static void validateCompression(Configuration writerConfiguration)
    {
        String compress = writerConfiguration.getString(Key.COMPRESS);
        if (StringUtils.isBlank(compress)) {
            writerConfiguration.set(Key.COMPRESS, null);
            LOG.debug("No compression specified");
            return;
        }

        // Accept exactly what createWriter can actually produce, so an unsupported mode
        // fails during job validation instead of midway through writing files.
        String normalized = normalizeCompressName(compress);
        Set<String> outputCompressorNames = new CompressorStreamFactory().getOutputStreamCompressorNames();
        if ("none".equals(normalized) || "zip".equals(normalized) || outputCompressorNames.contains(normalized)) {
            LOG.debug("Compression specified: {}", compress);
            return;
        }
        throw AddaxException.asAddaxException(NOT_SUPPORT_TYPE, String.format(
                "The compress mode [%s] is unsupported; supported modes: none, zip, %s",
                compress, String.join(", ", outputCompressorNames)));
    }

    /**
     * Canonicalize a user-supplied compress name to the spelling commons-compress
     * understands. Locale.ROOT keeps locale-sensitive JVMs (e.g. tr_TR) from mangling
     * ASCII names such as "ZIP" into "zıp".
     */
    private static String normalizeCompressName(String compress)
    {
        return switch (compress.toLowerCase(Locale.ROOT)) {
            case "gzip" -> "gz";
            case "bz2" -> "bzip2";
            default -> compress.toLowerCase(Locale.ROOT);
        };
    }

    /**
     * Validate the field delimiter parameter.
     *
     * @param writerConfiguration configuration to validate
     * @throws AddaxException if delimiter is invalid
     */
    private static void validateFieldDelimiter(Configuration writerConfiguration)
    {
        String delimiterInStr = writerConfiguration.getString(Key.FIELD_DELIMITER);
        if (delimiterInStr != null && delimiterInStr.length() != 1) {
            throw AddaxException.illegalConfigValue(Key.FIELD_DELIMITER, delimiterInStr);
        }
        if (delimiterInStr == null) {
            LOG.warn("The item delimiter is empty, uses {} as default.", Constant.DEFAULT_FIELD_DELIMITER);
            writerConfiguration.set(Key.FIELD_DELIMITER, Constant.DEFAULT_FIELD_DELIMITER);
        }
        else {
            LOG.debug("Validated field delimiter: {}", delimiterInStr);
        }
    }

    /**
     * Validate the file format parameter.
     *
     * @param writerConfiguration configuration to validate
     * @throws AddaxException if file format is invalid
     */
    private static void validateFileFormat(Configuration writerConfiguration)
    {
        String fileFormat = writerConfiguration.getString(Key.FILE_FORMAT, Constant.DEFAULT_FILE_FORMAT);
        if (!Constant.SUPPORTED_FILE_FORMAT.contains(fileFormat)) {
            throw AddaxException.illegalConfigValue(Key.FILE_FORMAT, fileFormat,
                    "valid file formats are " + Constant.SUPPORTED_FILE_FORMAT);
        }
        LOG.debug("Validated file format: {}", fileFormat);
    }

    /**
     * Split writer configuration into multiple configurations for parallel processing.
     *
     * @param writerSliceConfig the base configuration to split
     * @param originAllFileExists set of existing file names to avoid conflicts
     * @param mandatoryNumber number of configurations to create
     * @return list of split configurations
     */
    public static List<Configuration> split(Configuration writerSliceConfig, Set<String> originAllFileExists, int mandatoryNumber)
    {
        List<Configuration> writerSplitConfigs = new ArrayList<>();
        LOG.info("Begin to split writer configuration for {} instances", mandatoryNumber);

        if (mandatoryNumber == 1) {
            writerSplitConfigs.add(writerSliceConfig);
            return writerSplitConfigs;
        }

        Set<String> allFileExists = new HashSet<>(originAllFileExists);
        String filePrefix = writerSliceConfig.getString(Key.FILE_NAME);
        String suffix = extractFileSuffix(filePrefix);

        if (filePrefix.contains(".")) {
            filePrefix = filePrefix.substring(0, filePrefix.lastIndexOf('.'));
        }

        for (int i = 0; i < mandatoryNumber; i++) {
            Configuration splitTaskConfig = writerSliceConfig.clone();
            String fullFileName = generateUniqueFileName(filePrefix, suffix, allFileExists);
            allFileExists.add(fullFileName);
            splitTaskConfig.set(Key.FILE_NAME, fullFileName);
            LOG.info("split write file name:[{}]", fullFileName);
            writerSplitConfigs.add(splitTaskConfig);
        }

        LOG.info("Finished split into {} configurations", writerSplitConfigs.size());
        return writerSplitConfigs;
    }

    /**
     * Extract file suffix from a filename.
     *
     * @param fileName the filename to extract suffix from
     * @return the file suffix including the dot, or empty string if no suffix
     */
    private static String extractFileSuffix(String fileName)
    {
        if (fileName == null || !fileName.contains(".")) {
            return "";
        }
        return fileName.substring(fileName.lastIndexOf('.'));
    }

    /**
     * Generate a unique filename by appending a unique identifier.
     *
     * @param filePrefix the base filename without extension
     * @param suffix the file extension
     * @param existingFiles set of existing filenames to avoid conflicts
     * @return a unique filename
     */
    private static String generateUniqueFileName(String filePrefix, String suffix, Set<String> existingFiles)
    {
        String fullFileName;
        do {
            fullFileName = String.format("%s_%s%s", filePrefix, FileHelper.generateFileMiddleName(), suffix);
        } while (existingFiles.contains(fullFileName));
        return fullFileName;
    }

    /**
     * Build a complete file path from components.
     *
     * @param path the directory path
     * @param fileName the file name
     * @param suffix the file suffix (can be null)
     * @return the complete file path
     */
    public static String buildFilePath(String path, String fileName, String suffix)
    {
        if (StringUtils.isBlank(path) || StringUtils.isBlank(fileName)) {
            throw new IllegalArgumentException("Path and fileName cannot be blank");
        }

        boolean isEndWithSeparator = switch (IOUtils.DIR_SEPARATOR) {
            case IOUtils.DIR_SEPARATOR_UNIX -> path.endsWith(String.valueOf(IOUtils.DIR_SEPARATOR));
            case IOUtils.DIR_SEPARATOR_WINDOWS -> path.endsWith(String.valueOf(IOUtils.DIR_SEPARATOR_WINDOWS));
            default -> false;
        };

        if (!isEndWithSeparator) {
            path = path + IOUtils.DIR_SEPARATOR;
        }

        suffix = (suffix == null) ? "" : suffix.trim();
        return path + fileName + suffix;
    }

    /**
     * Write records to an output stream with optional compression.
     *
     * @param lineReceiver receiver for reading records
     * @param outputStream the output stream to write to
     * @param config configuration for writing
     * @param fileName file name for logging and compression
     * @param taskPluginCollector collector for error handling
     * @throws AddaxException if writing fails
     */
    public static void writeToStream(RecordReceiver lineReceiver,
            OutputStream outputStream, Configuration config, String fileName,
            TaskPluginCollector taskPluginCollector)
    {
        String encoding = config.getString(Key.ENCODING, Constant.DEFAULT_ENCODING);
        String compress = config.getString(Key.COMPRESS);

        LOG.debug("Writing to stream with encoding: {}, compression: {}", encoding, compress);

        try (BufferedWriter writer = createWriter(outputStream, encoding, compress, fileName)) {
            doWriteToStream(lineReceiver, writer, config, taskPluginCollector);
        }
        catch (UnsupportedEncodingException uee) {
            throw AddaxException.asAddaxException(ENCODING_ERROR,
                    "Unsupported encoding: " + encoding, uee);
        }
        catch (CompressorException e) {
            throw AddaxException.asAddaxException(
                    NOT_SUPPORT_TYPE,
                    "Unsupported compression algorithm: " + compress, e
            );
        }
        catch (IOException e) {
            throw AddaxException.asAddaxException(
                    IO_ERROR,
                    "IO exception occurred when writing: " + fileName, e);
        }
    }

    /**
     * Create a BufferedWriter with optional compression.
     *
     * @param outputStream the output stream
     * @param encoding character encoding
     * @param compress compression type (can be null)
     * @param fileName file name for ZIP compression
     * @return BufferedWriter with compression if specified
     * @throws IOException if writer creation fails
     * @throws CompressorException if compression is not supported
     */
    private static BufferedWriter createWriter(OutputStream outputStream, String encoding,
            String compress, String fileName)
            throws IOException, CompressorException
    {
        if (compress == null || "none".equalsIgnoreCase(compress)) {
            return new BufferedWriter(new OutputStreamWriter(outputStream, encoding));
        }

        String normalizedCompress = normalizeCompressName(compress);

        if ("zip".equals(normalizedCompress)) {
            ZipCycleOutputStream zos = new ZipCycleOutputStream(outputStream, fileName);
            return new BufferedWriter(new OutputStreamWriter(zos, encoding));
        }

        var compressorOutputStream = new CompressorStreamFactory()
                .createCompressorOutputStream(normalizedCompress, outputStream);
        return new BufferedWriter(new OutputStreamWriter(compressorOutputStream, encoding));
    }

    /**
     * Write records to a BufferedWriter using the specified format.
     *
     * @param lineReceiver receiver for reading records
     * @param writer the writer to write to
     * @param config configuration for writing
     * @param taskPluginCollector collector for error handling
     * @throws IOException if writing fails
     */
    private static void doWriteToStream(RecordReceiver lineReceiver,
            BufferedWriter writer, Configuration config,
            TaskPluginCollector taskPluginCollector)
            throws IOException
    {
        String fileFormat = config.getString(Key.FILE_FORMAT, Constant.DEFAULT_FILE_FORMAT);

        if (Constant.SQL_FORMAT.equals(fileFormat)) {
            writeToSql(lineReceiver, writer, config);
            return;
        }

        writeToCSV(lineReceiver, writer, config, taskPluginCollector);
    }

    /**
     * Write records in CSV format.
     *
     * @param lineReceiver receiver for reading records
     * @param writer the writer to write to
     * @param config configuration for writing
     * @param taskPluginCollector collector for error handling
     * @throws IOException if writing fails
     */
    private static void writeToCSV(RecordReceiver lineReceiver, BufferedWriter writer,
            Configuration config, TaskPluginCollector taskPluginCollector)
            throws IOException
    {
        String nullFormat = config.getString(Key.NULL_FORMAT);
        String dateFormat = config.getString(Key.DATE_FORMAT);
        DateFormat dateParse = StringUtils.isNotBlank(dateFormat) ? new SimpleDateFormat(dateFormat) : null;
        DateTimeFormatter isoDateFormatter = null;
        if (StringUtils.isNotBlank(dateFormat)) {
            try {
                isoDateFormatter = DateTimeFormatter.ofPattern(dateFormat);
            }
            catch (IllegalArgumentException ignored) {
                // Fall back to SimpleDateFormat for legacy patterns not accepted by DateTimeFormatter
            }
        }

        // Validate and set field delimiter
        String delimiterInStr = config.getString(Key.FIELD_DELIMITER);
        if (delimiterInStr != null && delimiterInStr.length() != 1) {
            throw AddaxException.illegalConfigValue(Key.FIELD_DELIMITER, delimiterInStr);
        }
        char fieldDelimiter = config.getChar(Key.FIELD_DELIMITER, Constant.DEFAULT_FIELD_DELIMITER);

        // '\n' (or '\r') as fieldDelimiter is the historical "no field separator" marker (one
        // field per physical line). commons-csv rejects line-break delimiters, so those records
        // are emitted manually instead of going through CSVPrinter.
        if (fieldDelimiter == '\n' || fieldDelimiter == '\r') {
            writePlainRecords(lineReceiver, writer, nullFormat, dateParse, isoDateFormatter, fieldDelimiter, taskPluginCollector);
            return;
        }

        CSVFormat.Builder csvBuilder = CSVFormat.DEFAULT.builder();
        csvBuilder.setRecordSeparator(IOUtils.LINE_SEPARATOR_UNIX);
        csvBuilder.setNullString(nullFormat);
        csvBuilder.setDelimiter(fieldDelimiter);

        // Handle headers
        List<String> headers = config.getList(Key.HEADER, String.class);
        if (headers != null && !headers.isEmpty()) {
            csvBuilder.setHeader(headers.toArray(new String[0]));
        }

        Record record;
        try (CSVPrinter csvPrinter = new CSVPrinter(writer, csvBuilder.get())) {
            while ((record = lineReceiver.getFromReader()) != null) {
                List<String> result = recordToList(record, nullFormat, dateParse, isoDateFormatter, taskPluginCollector);
                if (result != null) {
                    csvPrinter.printRecord(result);
                }
            }
        }
    }

    /**
     * Write records whose fields are separated by a line break (fieldDelimiter "\n"/"\r").
     *
     * <p>Fields are joined with the delimiter and the record is terminated by '\n', which
     * puts every field of one record on its own physical line.
     */
    private static void writePlainRecords(RecordReceiver lineReceiver, BufferedWriter writer, String nullFormat,
            DateFormat dateParse, DateTimeFormatter isoDateFormatter, char fieldDelimiter,
            TaskPluginCollector taskPluginCollector)
            throws IOException
    {
        String separator = String.valueOf(fieldDelimiter);
        Record record;
        while ((record = lineReceiver.getFromReader()) != null) {
            List<String> result = recordToList(record, nullFormat, dateParse, isoDateFormatter, taskPluginCollector);
            if (result != null) {
                writer.write(String.join(separator, result));
                writer.write('\n');
            }
        }
    }

    /**
     * Convert a record to a list of string values.
     *
     * @param record the record to convert
     * @param nullFormat format for null values
     * @param dateParse date formatter (can be null)
     * @param isoDateFormatter ISO proleptic formatter matching dateFormat (can be null)
     * @param taskPluginCollector collector for error handling
     * @return list of string values, or null if conversion fails
     */
    private static List<String> recordToList(Record record, String nullFormat, DateFormat dateParse,
            DateTimeFormatter isoDateFormatter, TaskPluginCollector taskPluginCollector)
    {
        try {
            List<String> splitRows = new ArrayList<>();
            int recordLength = record.getColumnNumber();

            for (int i = 0; i < recordLength; i++) {
                Column column = record.getColumn(i);
                String value = convertColumnToString(column, nullFormat, dateParse, isoDateFormatter);
                splitRows.add(value);
            }

            return splitRows;
        }
        catch (Exception e) {
            LOG.warn("Failed to convert record to list", e);
            taskPluginCollector.collectDirtyRecord(record, e.getMessage());
            return null;
        }
    }

    /**
     * Convert a column to its string representation.
     *
     * @param column the column to convert
     * @param nullFormat format for null values
     * @param dateParse date formatter (can be null)
     * @param isoDateFormatter ISO proleptic formatter matching dateFormat (can be null)
     * @return string representation of the column
     */
    private static String convertColumnToString(Column column, String nullFormat, DateFormat dateParse,
            DateTimeFormatter isoDateFormatter)
    {
        if (column == null || column.getRawData() == null) {
            return nullFormat;
        }

        // A binary value decoded as text loses every byte above 0x7F to U+FFFD and lets 0x0A
        // through unescaped; base64 keeps it intact and matches what the hdfs writers emit
        // for their BINARY columns.
        if (column.getType() == Column.Type.BYTES) {
            return Base64.getEncoder().encodeToString(column.asBytes());
        }

        if (column.asString().equals(nullFormat)) {
            return nullFormat;
        }

        boolean isDateColumn = column instanceof DateColumn || column instanceof TimestampColumn;
        if (!isDateColumn) {
            return column.asString();
        }

        if (dateParse != null) {
            if (isoDateFormatter != null && column instanceof DateColumn dateCol) {
                Object raw = dateCol.getRawData();
                LocalDateTime ldt = null;
                if (raw instanceof LocalDate ld) {
                    ldt = ld.atStartOfDay();
                }
                else if (raw instanceof LocalTime lt) {
                    ldt = LocalDate.ofEpochDay(0).atTime(lt);
                }
                else if (raw instanceof LocalDateTime dt) {
                    ldt = dt;
                }
                if (ldt != null) {
                    try {
                        // Format civil values directly on the ISO proleptic calendar so pre-1582
                        // dates (such as 1582-10-10) do not shift through SimpleDateFormat's hybrid calendar
                        return isoDateFormatter.format(ldt);
                    }
                    catch (DateTimeException e) {
                        return isoDateFormatter.withZone(ZoneId.systemDefault())
                                .format(ldt.atZone(ZoneId.systemDefault()));
                    }
                }
            }
            return dateParse.format(column.asDate());
        }

        return column.asString();
    }

    /**
     * Write records in SQL INSERT format.
     *
     * @param lineReceiver receiver for reading records
     * @param writer the writer to write to
     * @param config configuration for writing
     * @throws IOException if writing fails
     * @throws AddaxException if configuration is invalid
     */
    private static void writeToSql(RecordReceiver lineReceiver, BufferedWriter writer, Configuration config)
            throws IOException
    {
        String tableName = config.getNecessaryValue(Key.TABLE, REQUIRED_VALUE);
        List<String> columns = config.getList(Key.COLUMN, String.class);
        boolean extendedInsert = config.getBool(Key.EXTENDED_INSERT, true);
        int batchSize = config.getInt(Key.BATCH_SIZE, Constant.DEFAULT_BATCH_SIZE);

        String sqlHeader = buildSqlHeader(tableName, columns);
        StringBuilder sb = new StringBuilder(sqlHeader).append(" VALUES (");
        int currentBatchSize = 0;

        Record record;
        while ((record = lineReceiver.getFromReader()) != null) {
            validateRecordColumns(record, columns);

            appendRecordValues(record, sb);

            if (!extendedInsert) {
                // one INSERT statement per record
                sb.append(");\n");
                writer.write(sb.toString());
                sb.setLength(0);
                sb.append(sqlHeader).append(" VALUES (");
                continue;
            }

            currentBatchSize++;
            if (currentBatchSize < batchSize) {
                // join the next record to the current statement
                sb.append("), (");
            }
            else {
                // batch is full: the buffer ends with the bare row values (no separator yet),
                // so close the statement explicitly instead of stripping a trailing separator
                sb.append(");\n");
                writer.write(sb.toString());
                sb.setLength(0);
                sb.append(sqlHeader).append(" VALUES (");
                currentBatchSize = 0;
            }
        }

        // A partial trailing batch ends with the "), (" separator appended above: strip it and close
        if (currentBatchSize > 0) {
            sb.delete(sb.length() - 4, sb.length()).append(");\n");
            writer.write(sb.toString());
        }
    }

    /**
     * Build the SQL header for INSERT statements.
     *
     * @param tableName the table name
     * @param columns list of column names (can be null)
     * @return SQL header string
     */
    private static String buildSqlHeader(String tableName, List<String> columns)
    {
        if (columns != null && !columns.isEmpty()) {
            return String.format("INSERT INTO %s(%s)", tableName, String.join(",", columns));
        }
        return String.format("INSERT INTO %s", tableName);
    }

    /**
     * Validate that record column count matches expected columns.
     *
     * @param record the record to validate
     * @param columns expected columns (can be null)
     * @throws AddaxException if column count mismatch
     */
    private static void validateRecordColumns(Record record, List<String> columns)
    {
        if (columns != null && record.getColumnNumber() != columns.size()) {
            throw AddaxException.asAddaxException(
                    CONFIG_ERROR,
                    String.format("Column count mismatch: record has %d columns but table has %d columns",
                            record.getColumnNumber(), columns.size())
            );
        }
    }

    /**
     * Append record values to SQL statement.
     *
     * @param record the record to append
     * @param sb the StringBuilder to append to
     */
    private static void appendRecordValues(Record record, StringBuilder sb)
    {
        for (int i = 0; i < record.getColumnNumber(); i++) {
            Column column = record.getColumn(i);

            // A null column (or null raw data) must become SQL NULL, never the quoted literal 'null'
            if (column == null || column.getRawData() == null) {
                sb.append("NULL");
            }
            // Numeric and boolean columns don't need quotes
            else if (column instanceof LongColumn || column instanceof BoolColumn) {
                sb.append(column.asString());
            }
            // a binary value rendered as text would be mangled; base64 stays a valid literal
            else if (column.getType() == Column.Type.BYTES) {
                sb.append("'").append(Base64.getEncoder().encodeToString(column.asBytes())).append("'");
            }
            else {
                // Escape single quotes in string values
                sb.append("'").append(column.asString().replace("'", "''")).append("'");
            }

            if (i < record.getColumnNumber() - 1) {
                sb.append(",");
            }
        }
    }

}
