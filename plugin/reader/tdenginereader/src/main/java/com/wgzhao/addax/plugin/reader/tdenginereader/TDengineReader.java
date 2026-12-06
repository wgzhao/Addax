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

package com.wgzhao.addax.plugin.reader.tdenginereader;

import com.wgzhao.addax.core.base.Key;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.plugin.RecordSender;
import com.wgzhao.addax.core.spi.Reader;
import com.wgzhao.addax.core.util.Configuration;
import com.wgzhao.addax.rdbms.reader.CommonRdbmsReader;
import com.wgzhao.addax.rdbms.util.DataBaseType;
import org.apache.commons.lang3.StringUtils;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static com.wgzhao.addax.core.base.Constant.DEFAULT_DATE_FORMAT;
import static com.wgzhao.addax.core.base.Constant.DEFAULT_FETCH_SIZE;
import static com.wgzhao.addax.core.base.Key.FETCH_SIZE;
import static com.wgzhao.addax.core.spi.ErrorCode.CONFIG_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.ILLEGAL_VALUE;
import static com.wgzhao.addax.core.spi.ErrorCode.REQUIRED_VALUE;

/** TDengine Reader. */
public class TDengineReader
        extends Reader
{

    private static final DataBaseType DATABASE_TYPE = DataBaseType.TDengine;
    private static final DateTimeFormatter DATE_FORMATTER = DateTimeFormatter.ofPattern(DEFAULT_DATE_FORMAT);
    private static final Pattern SPLIT_INTERVAL_PATTERN = Pattern.compile("^(\\d+)([dhms])$");
    private static final long SECOND_MS = 1000L;
    private static final long MINUTE_MS = 60L * SECOND_MS;
    private static final long HOUR_MS = 60L * MINUTE_MS;
    private static final long DAY_MS = 24L * HOUR_MS;

    /** Job. */
    public static class Job
            extends Reader.Job
    {

        private Configuration originalConfig = null;
        private CommonRdbmsReader.Job commonRdbmsReaderJob;
        private boolean timeRangeSplit;
        private long startTimeMs;
        private long endTimeMs;
        private long splitIntervalMs;

        @Override
        public void init()
        {
            this.originalConfig = getPluginJobConf();
            int fetchSize = this.originalConfig.getInt(FETCH_SIZE, DEFAULT_FETCH_SIZE);
            if (fetchSize < 1) {
                throw AddaxException.asAddaxException(ILLEGAL_VALUE,
                        "The value of fetchSize [" + fetchSize + "] can not be less than 1.");
            }
            this.originalConfig.set(FETCH_SIZE, fetchSize);

            this.commonRdbmsReaderJob = new CommonRdbmsReader.Job(DATABASE_TYPE);
            this.originalConfig = this.commonRdbmsReaderJob.init(this.originalConfig);
            initTimeRangeSplit();
        }

        private void initTimeRangeSplit()
        {
            String beginDatetime = this.originalConfig.getString(TDKey.BEGIN_DATETIME);
            String endDatetime = this.originalConfig.getString(TDKey.END_DATETIME);
            String splitInterval = this.originalConfig.getString(TDKey.SPLIT_INTERVAL);
            if (StringUtils.isBlank(beginDatetime)
                    && StringUtils.isBlank(endDatetime)
                    && StringUtils.isBlank(splitInterval)) {
                this.timeRangeSplit = false;
                return;
            }

            if (!this.originalConfig.getBool(Key.IS_TABLE_MODE, true)) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        "Time-range splitting (beginDateTime/endDateTime/splitInterval) is only supported in table mode.");
            }
            if (StringUtils.isBlank(beginDatetime)) {
                throw AddaxException.asAddaxException(REQUIRED_VALUE,
                        "The parameter [" + TDKey.BEGIN_DATETIME + "] is not set.");
            }
            if (StringUtils.isBlank(endDatetime)) {
                throw AddaxException.asAddaxException(REQUIRED_VALUE,
                        "The parameter [" + TDKey.END_DATETIME + "] is not set.");
            }
            if (StringUtils.isBlank(splitInterval)) {
                throw AddaxException.asAddaxException(REQUIRED_VALUE,
                        "The parameter [" + TDKey.SPLIT_INTERVAL + "] is not set.");
            }

            this.startTimeMs = parseDateTime(beginDatetime, TDKey.BEGIN_DATETIME);
            this.endTimeMs = parseDateTime(endDatetime, TDKey.END_DATETIME);
            if (this.startTimeMs >= this.endTimeMs) {
                throw AddaxException.asAddaxException(ILLEGAL_VALUE, "The parameter [" + TDKey.BEGIN_DATETIME +
                        "] should be less than the parameter [" + TDKey.END_DATETIME + "].");
            }
            this.splitIntervalMs = parseSplitInterval(splitInterval);
            this.timeRangeSplit = true;
        }

        @Override
        public void preCheck()
        {
            this.commonRdbmsReaderJob.preCheck(this.originalConfig, DATABASE_TYPE);
        }

        @Override
        public List<Configuration> split(int adviceNumber)
        {
            if (!this.timeRangeSplit) {
                return this.commonRdbmsReaderJob.split(this.originalConfig, adviceNumber);
            }

            // Build each time slice through CommonRdbmsReader so jdbcUrl and querySql are populated
            List<Configuration> configurations = new ArrayList<>();
            String tsColumn = StringUtils.defaultIfBlank(this.originalConfig.getString(Key.SPLIT_PK), "ts");
            String existingWhere = this.originalConfig.getString(Key.WHERE);
            ZoneId zone = ZoneId.systemDefault();

            for (long ts = this.startTimeMs; ts < this.endTimeMs; ) {
                long nextTs = (this.endTimeMs - ts <= this.splitIntervalMs) ? this.endTimeMs : ts + this.splitIntervalMs;
                String startLiteral = DATE_FORMATTER.format(LocalDateTime.ofInstant(Instant.ofEpochMilli(ts), zone));
                String endLiteral = DATE_FORMATTER.format(LocalDateTime.ofInstant(Instant.ofEpochMilli(nextTs), zone));
                String rangeWhere = tsColumn + " >= '" + startLiteral + "' AND " + tsColumn + " < '" + endLiteral + "'";
                String combinedWhere = StringUtils.isBlank(existingWhere)
                        ? rangeWhere
                        : "(" + existingWhere + ") AND (" + rangeWhere + ")";

                Configuration sliceTemplate = this.originalConfig.clone();
                sliceTemplate.remove(TDKey.SPLIT_INTERVAL);
                sliceTemplate.remove(Key.SPLIT_PK);
                sliceTemplate.set(Key.WHERE, combinedWhere);
                sliceTemplate.set(TDKey.BEGIN_DATETIME, ts);
                sliceTemplate.set(TDKey.END_DATETIME, nextTs);
                configurations.addAll(this.commonRdbmsReaderJob.split(sliceTemplate, 1));
                ts = nextTs;
            }
            return configurations;
        }

        @Override
        public void post()
        {
            this.commonRdbmsReaderJob.post(this.originalConfig);
        }

        @Override
        public void destroy()
        {
            this.commonRdbmsReaderJob.destroy(this.originalConfig);
        }
    }

    /** Task. */
    public static class Task
            extends Reader.Task
    {

        private Configuration readerSliceConfig;
        private CommonRdbmsReader.Task commonRdbmsReaderTask;

        @Override
        public void init()
        {
            this.readerSliceConfig = getPluginJobConf();
            this.commonRdbmsReaderTask = new CommonRdbmsReader.Task(DATABASE_TYPE, getTaskGroupId(), getTaskId());
            this.commonRdbmsReaderTask.init(this.readerSliceConfig);
        }

        @Override
        public void startRead(RecordSender recordSender)
        {
            int fetchSize = this.readerSliceConfig.getInt(FETCH_SIZE, DEFAULT_FETCH_SIZE);
            this.commonRdbmsReaderTask.startRead(this.readerSliceConfig, recordSender, getTaskPluginCollector(), fetchSize);
        }

        @Override
        public void post()
        {
            this.commonRdbmsReaderTask.post(this.readerSliceConfig);
        }

        @Override
        public void destroy()
        {
            this.commonRdbmsReaderTask.destroy(this.readerSliceConfig);
        }
    }

    private static long parseDateTime(String value, String keyName)
    {
        try {
            return LocalDateTime.parse(value.trim(), DATE_FORMATTER)
                    .atZone(ZoneId.systemDefault())
                    .toInstant()
                    .toEpochMilli();
        }
        catch (DateTimeParseException e) {
            throw AddaxException.asAddaxException(ILLEGAL_VALUE, "The parameter [" + keyName +
                    "] needs to conform to the [" + DEFAULT_DATE_FORMAT + "] format.", e);
        }
    }

    private static long parseSplitInterval(String splitInterval)
    {
        Matcher matcher = SPLIT_INTERVAL_PATTERN.matcher(splitInterval.trim());
        if (!matcher.matches()) {
            throw AddaxException.asAddaxException(ILLEGAL_VALUE, "The parameter [" + TDKey.SPLIT_INTERVAL +
                    "] should be like: \"123d|h|m|s\", got: " + splitInterval);
        }
        try {
            long value = Long.parseLong(matcher.group(1));
            if (value <= 0) {
                throw AddaxException.asAddaxException(ILLEGAL_VALUE, "The parameter [" + TDKey.SPLIT_INTERVAL +
                        "] must be greater than 0, got: " + splitInterval);
            }
            char unit = matcher.group(2).charAt(0);
            long unitMs = switch (unit) {
                case 'd' -> DAY_MS;
                case 'h' -> HOUR_MS;
                case 'm' -> MINUTE_MS;
                case 's' -> SECOND_MS;
                default -> throw new IllegalStateException("Unexpected unit: " + unit);
            };
            return Math.multiplyExact(value, unitMs);
        }
        catch (NumberFormatException | ArithmeticException e) {
            throw AddaxException.asAddaxException(ILLEGAL_VALUE, "The parameter [" + TDKey.SPLIT_INTERVAL +
                    "] overflows long milliseconds: " + splitInterval, e);
        }
    }
}
