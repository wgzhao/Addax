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

package com.wgzhao.addax.plugin.reader.txtfilereader;

import com.wgzhao.addax.core.base.Constant;
import com.wgzhao.addax.core.base.Key;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.plugin.RecordSender;
import com.wgzhao.addax.core.spi.Reader;
import com.wgzhao.addax.core.util.Configuration;
import com.wgzhao.addax.storage.reader.StorageReaderUtil;
import com.wgzhao.addax.storage.util.FileHelper;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedReader;
import java.io.FileInputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static com.wgzhao.addax.core.spi.ErrorCode.CONFIG_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.ILLEGAL_VALUE;
import static com.wgzhao.addax.core.spi.ErrorCode.IO_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.REQUIRED_VALUE;

/**
 * Created by haiwei.luo on 14-9-20.
 */
public class TxtFileReader
        extends Reader
{
    /** Job. */
    public static class Job
            extends Reader.Job
    {
        private static final Logger LOG = LoggerFactory.getLogger(Job.class);

        private Configuration originConfig = null;
        private List<String> path;
        private List<String> sourceFiles;
        private boolean hasColumnName = false;

        @Override
        public void init()
        {
            this.originConfig = this.getPluginJobConf();
            this.path = parsePaths();
            this.hasColumnName = hasNamedColumns();
            // When columns are specified by header name, their indices are resolved in prepare()
            // before StorageReaderUtil.validateParameter() requires index or value.
            if (!this.hasColumnName) {
                StorageReaderUtil.validateParameter(this.originConfig);
            }
        }

        private List<String> parsePaths()
        {
            Object rawPath = this.originConfig.get(Key.PATH);
            if (rawPath == null) {
                throw AddaxException.asAddaxException(REQUIRED_VALUE, "the path is required");
            }
            if (rawPath instanceof List<?>) {
                List<String> paths = this.originConfig.getList(Key.PATH, String.class);
                if (paths == null || paths.isEmpty()) {
                    throw AddaxException.asAddaxException(REQUIRED_VALUE, "the path is required");
                }
                return paths;
            }
            String pathInString = this.originConfig.getString(Key.PATH);
            if (StringUtils.isBlank(pathInString)) {
                throw AddaxException.asAddaxException(REQUIRED_VALUE, "the path is required");
            }
            return List.of(pathInString);
        }

        private boolean hasNamedColumns()
        {
            List<Configuration> columns = this.originConfig.getListConfiguration(Key.COLUMN);
            if (columns == null || columns.isEmpty()) {
                return false;
            }
            // Wildcard ["*"] is a list of strings, not column objects. Use the untyped getList():
            // getList(..., String.class) casts each element and throws on column objects.
            List<Object> rawColumns = this.originConfig.getList(Key.COLUMN);
            if (rawColumns != null && rawColumns.size() == 1 && "*".equals(String.valueOf(rawColumns.get(0)))) {
                return false;
            }
            boolean foundName = false;
            for (Configuration eachColumnConf : columns) {
                if (eachColumnConf != null && eachColumnConf.getString(Key.NAME) != null) {
                    if (eachColumnConf.getInt(Key.INDEX) != null || eachColumnConf.getString(Key.VALUE) != null) {
                        throw AddaxException.asAddaxException(CONFIG_ERROR,
                                "You can ONLY specify one of index, name, or value for each column");
                    }
                    foundName = true;
                }
            }
            return foundName;
        }

        @Override
        public void prepare()
        {
            LOG.debug("prepare() begin...");
            this.sourceFiles = FileHelper.buildSourceTargets(this.path);
            if (this.sourceFiles.isEmpty()) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        "Cannot find any file in path: " + this.path + ", assuring the path(s) exists and has right permission");
            }
            if (this.hasColumnName) {
                convertColumnNameToIndex(this.sourceFiles.get(0));
                StorageReaderUtil.validateParameter(this.originConfig);
            }
            LOG.info("The number of files to read is: [{}]", this.sourceFiles.size());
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

        private int getIndexByName(String name, String[] allNames)
        {
            for (int i = 0; i < allNames.length; i++) {
                if (allNames[i].equalsIgnoreCase(name)) {
                    return i;
                }
            }
            throw AddaxException.asAddaxException(
                    ILLEGAL_VALUE,
                    "The name '" + name + "' DOES NOT exists in file header: " + Arrays.toString(allNames)
            );
        }

        private void convertColumnNameToIndex(String fileName)
        {
            String encoding = this.originConfig.getString(Key.ENCODING, Constant.DEFAULT_ENCODING);
            int bufferSize = this.originConfig.getInt(Key.BUFFER_SIZE, Constant.DEFAULT_BUFFER_SIZE);
            String delimiter = this.originConfig.getString(Key.FIELD_DELIMITER, String.valueOf(Constant.DEFAULT_FIELD_DELIMITER));
            if (delimiter == null || delimiter.length() != 1) {
                throw AddaxException.illegalConfigValue(Key.FIELD_DELIMITER, delimiter);
            }
            List<Configuration> columns = this.originConfig.getListConfiguration(Key.COLUMN);
            try (BufferedReader reader = FileHelper.readCompressFile(fileName, encoding, bufferSize)) {
                String fetchLine = reader.readLine();
                if (fetchLine == null) {
                    throw AddaxException.asAddaxException(CONFIG_ERROR,
                            "The file '" + fileName + "' is empty; cannot resolve column names from header");
                }
                char delimiterChar = delimiter.charAt(0);
                // A line-break delimiter means "one field per line" (see doReadFromStream);
                // commons-csv refuses line-break delimiters, so the header is the whole line.
                String[] columnNames = (delimiterChar == '\n' || delimiterChar == '\r')
                        ? new String[]{fetchLine}
                        : parseHeaderLine(fetchLine, delimiterChar);
                for (Configuration column : columns) {
                    String name = column.getString(Key.NAME);
                    if (name != null) {
                        column.set(Key.INDEX, getIndexByName(name, columnNames));
                    }
                }
                this.originConfig.set(Key.COLUMN, columns);
            }
            catch (IOException e) {
                throw AddaxException.asAddaxException(IO_ERROR,
                        "Failed to read header line from file '" + fileName + "'", e);
            }
        }

        private String[] parseHeaderLine(String headerLine, char delimiter)
                throws IOException
        {
            CSVFormat format = CSVFormat.DEFAULT.builder().setDelimiter(delimiter).get();
            try (CSVParser parser = CSVParser.parse(headerLine, format)) {
                List<CSVRecord> records = parser.getRecords();
                if (records.isEmpty()) {
                    return new String[0];
                }
                CSVRecord header = records.get(0);
                String[] names = new String[header.size()];
                for (int i = 0; i < header.size(); i++) {
                    names[i] = header.get(i);
                }
                return names;
            }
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
            LOG.debug("Begin to read source files...");
            for (String fileName : this.sourceFiles) {
                LOG.info("Reading file {}", fileName);
                try (FileInputStream inputStream = new FileInputStream(fileName)) {
                    StorageReaderUtil.readFromStream(inputStream, fileName, readerSliceConfig, recordSender, getTaskPluginCollector());
                }
                catch (FileNotFoundException e) {
                    throw AddaxException.asAddaxException(CONFIG_ERROR, "The file '" + fileName + "' does not exist", e);
                }
                catch (IOException e) {
                    throw AddaxException.asAddaxException(IO_ERROR, "Failed to read file '" + fileName + "'", e);
                }
            }
            LOG.debug("end read source files...");
        }
    }
}
