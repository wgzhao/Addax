/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *   http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package com.wgzhao.addax.core.element;

import com.wgzhao.addax.core.spi.ErrorCode;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.util.Configuration;
import org.apache.commons.lang3.time.FastDateFormat;

import java.io.UnsupportedEncodingException;
import java.text.ParseException;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Date;
import java.util.List;
import java.util.TimeZone;

public final class ColumnCast
{

    private ColumnCast() {}

    public static void bind(final Configuration configuration)
    {
        StringCast.init(configuration);
        DateCast.init(configuration);
        BytesCast.init(configuration);
    }

    public static Date string2Date(final StringColumn column)
            throws ParseException
    {
        return StringCast.asDate(column);
    }

    public static byte[] string2Bytes(final StringColumn column)
            throws UnsupportedEncodingException
    {
        return StringCast.asBytes(column);
    }

    public static String date2String(final DateColumn column)
    {
        return DateCast.asString(column);
    }

    public static String bytes2String(final BytesColumn column)
            throws UnsupportedEncodingException
    {
        return BytesCast.asString(column);
    }

    /**
     * Returns the configured Addax column timezone (from {@code common.column.timeZone}),
     * defaulting to {@code GMT+8} when {@link #bind(Configuration)} has not been invoked.
     *
     * @return the active column {@link ZoneId}
     */
    public static ZoneId getTimeZone()
    {
        return DateCast.timeZoner != null
                ? DateCast.timeZoner
                : TimeZone.getTimeZone("GMT+8").toZoneId();
    }
}

class StringCast
{

    static String datetimeFormat;
    static String dateFormat;
    static String timeFormat;
    static List<String> extraFormats;
    static String timeZone;
    static FastDateFormat dateFormatter;
    static FastDateFormat timeFormatter;
    static FastDateFormat datetimeFormatter;
    static TimeZone timeZoner;
    static String encoding ;

    private StringCast() {}

    static void init(final Configuration configuration)
    {
        StringCast.datetimeFormat = configuration.getString("common.column.datetimeFormat",  "yyyy-MM-dd HH:mm:ss");
        StringCast.dateFormat = configuration.getString("common.column.dateFormat", "yyyy-MM-dd");
        StringCast.timeFormat = configuration.getString("common.column.timeFormat", "HH:mm:ss");
        StringCast.extraFormats = configuration.getList("common.column.extraFormats", List.of(), String.class);
        StringCast.timeZone = configuration.getString("common.column.timeZone", "GMT+8");
        StringCast.encoding = configuration.getString("common.column.encoding", "UTF-8");

        StringCast.timeZoner = TimeZone.getTimeZone(StringCast.timeZone);
        StringCast.datetimeFormatter = FastDateFormat.getInstance(StringCast.datetimeFormat, StringCast.timeZoner);
        StringCast.dateFormatter = FastDateFormat.getInstance(StringCast.dateFormat, StringCast.timeZoner);
        StringCast.timeFormatter = FastDateFormat.getInstance(StringCast.timeFormat, StringCast.timeZoner);
    }

    static Date asDate(final StringColumn column)
            throws ParseException
    {
        if (null == column.asString()) {
            return null;
        }

        try {
            return StringCast.datetimeFormatter.parse(column.asString());
        }
        catch (ParseException ignored) {
            //
        }

        try {
            return StringCast.dateFormatter.parse(column.asString());
        }
        catch (ParseException ignored) {
            //
        }

        ParseException e;
        try {
            return StringCast.timeFormatter.parse(column.asString());
        }
        catch (ParseException pe) {
            e = pe;
        }

        for (String format : StringCast.extraFormats) {
            try {
                return FastDateFormat.getInstance(format, StringCast.timeZoner).parse(column.asString());
            }
            catch (ParseException pe) {
                e = pe;
            }
        }
        throw e;
    }

    static byte[] asBytes(final StringColumn column)
            throws UnsupportedEncodingException
    {
        if (null == column.asString()) {
            return new byte[0];
        }

        return column.asString().getBytes(StringCast.encoding);
    }
}

class DateCast
{
    // Epoch millis of 1582-10-16T00:00:00Z (one day after the Gregorian cutover so any timezone
    // offset stays on the Gregorian side). Legacy Date/Timestamp/FastDateFormat millis before this
    // boundary use the hybrid Julian/Gregorian calendar instead of java.time's proleptic Gregorian.
    private static final long GREGORIAN_CUTOVER_SAFE_MILLIS = -12_219_206_400_000L;

    static String datetimeFormat;
    static String dateFormat;
    static String timeFormat;
    static String timeZone;
    static ZoneId timeZoner;
    static TimeZone legacyTimeZoner;
    static DateTimeFormatter datetimeFormatter;
    static DateTimeFormatter dateFormatter;
    static DateTimeFormatter timeFormatter;
    static DateTimeFormatter localDateFormatter;
    static DateTimeFormatter localTimeFormatter;
    static FastDateFormat legacyDatetimeFormatter;
    static FastDateFormat legacyDateFormatter;

    private DateCast() {}

    static void init(final Configuration configuration)
    {
        DateCast.datetimeFormat = configuration.getString("common.column.datetimeFormat", "yyyy-MM-dd HH:mm:ss");
        DateCast.timeFormat = configuration.getString("common.column.timeFormat", "HH:mm:ss");
        DateCast.dateFormat = configuration.getString("common.column.dateFormat", "yyyy-MM-dd");
        DateCast.timeZone = configuration.getString("common.column.timeZone", "GMT+8");
        DateCast.legacyTimeZoner = TimeZone.getTimeZone(DateCast.timeZone);
        // java.time formats an Instant directly from the epoch millis, without the
        // GregorianCalendar/ZoneInfo objects that DateFormatUtils allocates per call
        DateCast.timeZoner = DateCast.legacyTimeZoner.toZoneId();
        DateCast.datetimeFormatter = DateTimeFormatter.ofPattern(DateCast.datetimeFormat).withZone(DateCast.timeZoner);
        DateCast.localDateFormatter = DateTimeFormatter.ofPattern(DateCast.dateFormat);
        DateCast.localTimeFormatter = DateTimeFormatter.ofPattern(DateCast.timeFormat);
        DateCast.dateFormatter = DateCast.localDateFormatter.withZone(DateCast.timeZoner);
        DateCast.timeFormatter = DateCast.localTimeFormatter.withZone(DateCast.timeZoner);
        DateCast.legacyDatetimeFormatter = FastDateFormat.getInstance(DateCast.datetimeFormat, DateCast.legacyTimeZoner);
        DateCast.legacyDateFormatter = FastDateFormat.getInstance(DateCast.dateFormat, DateCast.legacyTimeZoner);
    }

    static String asString(final DateColumn column)
    {
        Object raw = column.getRawData();
        if (null == raw) {
            return null;
        }

        return switch (column.getSubType()) {
            case DATE -> formatDate(raw);
            case TIME -> formatTime(raw);
            case DATETIME -> formatDateTime(column);
            default -> throw AddaxException
                    .asAddaxException(ErrorCode.CONVERT_NOT_SUPPORT,
                            "An unsupported type occurred for the date type. Currently, only DATE/TIME/DATETIME are supported.");
        };
    }

    private static String formatDate(Object raw)
    {
        if (raw instanceof LocalDate ld) {
            try {
                // DATE has no timezone; format the civil calendar date directly so neither
                // JVM/column timezone differences nor the 1582 Julian cutover can shift it
                return DateCast.localDateFormatter.format(ld);
            }
            catch (DateTimeException e) {
                // Fallback for custom dateFormat patterns that include time or zone fields
                return DateCast.dateFormatter.format(ld.atStartOfDay(DateCast.timeZoner));
            }
        }
        long millis = (Long) raw;
        if (millis < GREGORIAN_CUTOVER_SAFE_MILLIS) {
            return DateCast.legacyDateFormatter.format(millis);
        }
        return DateCast.dateFormatter.format(Instant.ofEpochMilli(millis));
    }

    private static String formatTime(Object raw)
    {
        if (raw instanceof LocalTime lt) {
            try {
                // TIME is a wall-clock time of day without a timezone
                return DateCast.localTimeFormatter.format(lt);
            }
            catch (DateTimeException e) {
                // Fallback for custom timeFormat patterns that include date or zone fields
                return DateCast.timeFormatter.format(LocalDate.ofEpochDay(0).atTime(lt).atZone(DateCast.timeZoner));
            }
        }
        return DateCast.timeFormatter.format(Instant.ofEpochMilli((Long) raw));
    }

    private static String formatDateTime(DateColumn column)
    {
        Long millis = column.asLong();
        if (null == millis) {
            return null;
        }
        if (millis < GREGORIAN_CUTOVER_SAFE_MILLIS) {
            // Legacy Date/Timestamp/FastDateFormat millis before 1582-10-15 follow the hybrid
            // Julian/Gregorian calendar; format them with the same calendar to avoid day drift
            return DateCast.legacyDatetimeFormatter.format(millis);
        }
        return DateCast.datetimeFormatter.format(Instant.ofEpochMilli(millis));
    }
}

class BytesCast
{
    static String encoding;

    private BytesCast() {}

    static void init(final Configuration configuration)
    {
        BytesCast.encoding = configuration.getString("common.column.encoding", "utf-8");
    }

    static String asString(final BytesColumn column)
            throws UnsupportedEncodingException
    {
        if (null == column.asBytes()) {
            return null;
        }

        return new String(column.asBytes(), encoding);
    }
}
