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
import java.text.DateFormat;
import java.text.ParseException;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoField;
import java.time.temporal.TemporalAccessor;
import java.time.temporal.TemporalQueries;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.Date;
import java.util.GregorianCalendar;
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

    /**
     * Compiles a {@link DateTimeFormatter} for {@code pattern}, or returns {@code null} when
     * the pattern is blank or uses legacy {@code SimpleDateFormat}-only syntax.
     *
     * @param pattern date/time format pattern
     * @return compiled formatter, or {@code null}
     */
    public static DateTimeFormatter tryDateTimeFormatter(final String pattern)
    {
        if (pattern == null || pattern.isBlank()) {
            return null;
        }
        try {
            return DateTimeFormatter.ofPattern(pattern);
        }
        catch (IllegalArgumentException ignored) {
            return null;
        }
    }

    /**
     * Parses a date/time string with an explicit format on the ISO proleptic Gregorian calendar,
     * preserving civil values as {@link LocalDateTime} (or UTC instant when the pattern carries an
     * offset/zone). Falls back to {@code fallbackFormat} only for legacy lenient inputs or
     * patterns that {@link DateTimeFormatter} does not accept.
     *
     * @param value text value to parse
     * @param isoFormatter precompiled ISO formatter (may be {@code null})
     * @param fallbackFormat legacy {@link DateFormat} fallback (may be {@code null})
     * @return parsed {@link DateColumn}
     * @throws ParseException if neither formatter can parse the value
     */
    public static DateColumn parseDateColumn(final String value, final DateTimeFormatter isoFormatter,
            final DateFormat fallbackFormat)
            throws ParseException
    {
        if (null == value) {
            return new DateColumn();
        }
        if (isoFormatter != null) {
            DateColumn parsed = tryParseIsoDateColumn(isoFormatter, value);
            if (parsed != null) {
                return parsed;
            }
        }
        if (fallbackFormat != null) {
            // Legacy SimpleDateFormat uses hybrid GregorianCalendar; extract its civil fields so
            // pre-1582 lenient inputs (e.g. single-digit month/day) do not drift on proleptic output
            Date legacyDate = fallbackFormat.parse(value);
            return legacyDate == null
                    ? new DateColumn()
                    : new DateColumn(hybridDateToLocalDateTime(legacyDate, fallbackFormat.getTimeZone()));
        }
        return parseDateColumn(value);
    }

    /**
     * Parses a date/time string using the configured {@code common.column.*} formats on the ISO
     * proleptic Gregorian calendar, returning a civil {@link LocalDateTime}-backed {@link DateColumn}
     * when no timezone/offset is present in the pattern, and falling back to {@code StringCast}
     * for legacy lenient inputs.
     *
     * @param value text value to parse
     * @return parsed {@link DateColumn}
     * @throws ParseException if none of the configured formats match
     */
    public static DateColumn parseDateColumn(final String value)
            throws ParseException
    {
        if (null == value) {
            return new DateColumn();
        }
        DateColumn parsed = tryParseIsoDateColumn(StringCast.isoDatetimeFormatter, value);
        if (parsed != null) {
            return parsed;
        }
        parsed = tryParseIsoDateColumn(StringCast.isoDateFormatter, value);
        if (parsed != null) {
            return parsed;
        }
        parsed = tryParseIsoDateColumn(StringCast.isoTimeFormatter, value);
        if (parsed != null) {
            return parsed;
        }
        if (StringCast.isoExtraFormatters != null) {
            for (DateTimeFormatter extra : StringCast.isoExtraFormatters) {
                parsed = tryParseIsoDateColumn(extra, value);
                if (parsed != null) {
                    return parsed;
                }
            }
        }
        Date legacyDate = StringCast.asDate(new StringColumn(value));
        return legacyDate == null
                ? new DateColumn()
                : new DateColumn(hybridDateToLocalDateTime(legacyDate, StringCast.timeZoner));
    }

    private static LocalDateTime hybridDateToLocalDateTime(Date date, TimeZone timeZone)
    {
        GregorianCalendar cal = new GregorianCalendar(timeZone != null ? timeZone : TimeZone.getDefault());
        cal.setTime(date);
        int year = cal.get(Calendar.ERA) == GregorianCalendar.BC
                ? 1 - cal.get(Calendar.YEAR)
                : cal.get(Calendar.YEAR);
        return LocalDateTime.of(
                year,
                cal.get(Calendar.MONTH) + 1,
                cal.get(Calendar.DAY_OF_MONTH),
                cal.get(Calendar.HOUR_OF_DAY),
                cal.get(Calendar.MINUTE),
                cal.get(Calendar.SECOND),
                cal.get(Calendar.MILLISECOND) * 1_000_000);
    }

    private static DateColumn tryParseIsoDateColumn(final DateTimeFormatter formatter, final String value)
    {
        if (formatter == null) {
            return null;
        }
        try {
            TemporalAccessor parsed = formatter.parse(value);
            if (parsed.isSupported(ChronoField.INSTANT_SECONDS)) {
                return new DateColumn(Date.from(ZonedDateTime.from(parsed).toInstant()));
            }
            LocalDate date = parsed.query(TemporalQueries.localDate());
            LocalTime time = parsed.query(TemporalQueries.localTime());
            if (date != null || time != null) {
                LocalDateTime ldt = LocalDateTime.of(
                        date != null ? date : LocalDate.ofEpochDay(0),
                        time != null ? time : LocalTime.MIDNIGHT);
                return new DateColumn(ldt);
            }
        }
        catch (DateTimeException ignored) {
            // Fall through to next formatter or legacy SimpleDateFormat fallback
        }
        return null;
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
    static DateTimeFormatter isoDatetimeFormatter;
    static DateTimeFormatter isoDateFormatter;
    static DateTimeFormatter isoTimeFormatter;
    static List<DateTimeFormatter> isoExtraFormatters;
    static TimeZone timeZoner;
    static ZoneId zoneId;
    static String encoding;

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
        StringCast.zoneId = StringCast.timeZoner.toZoneId();
        StringCast.datetimeFormatter = FastDateFormat.getInstance(StringCast.datetimeFormat, StringCast.timeZoner);
        StringCast.dateFormatter = FastDateFormat.getInstance(StringCast.dateFormat, StringCast.timeZoner);
        StringCast.timeFormatter = FastDateFormat.getInstance(StringCast.timeFormat, StringCast.timeZoner);

        // Parse with java.time first so pre-1582 strings stay on the ISO proleptic Gregorian
        // calendar and ZoneId rules that DateCast uses when formatting instants
        StringCast.isoDatetimeFormatter = tryBuildFormatter(StringCast.datetimeFormat);
        StringCast.isoDateFormatter = tryBuildFormatter(StringCast.dateFormat);
        StringCast.isoTimeFormatter = tryBuildFormatter(StringCast.timeFormat);
        List<DateTimeFormatter> extras = new ArrayList<>(StringCast.extraFormats.size());
        for (String format : StringCast.extraFormats) {
            extras.add(tryBuildFormatter(format));
        }
        StringCast.isoExtraFormatters = extras;
    }

    private static DateTimeFormatter tryBuildFormatter(String pattern)
    {
        try {
            return DateTimeFormatter.ofPattern(pattern);
        }
        catch (IllegalArgumentException ignored) {
            return null;
        }
    }

    private static Date tryParseIso(DateTimeFormatter formatter, String text)
    {
        if (formatter == null) {
            return null;
        }
        try {
            TemporalAccessor parsed = formatter.parse(text);
            if (parsed.isSupported(ChronoField.INSTANT_SECONDS)) {
                return Date.from(ZonedDateTime.from(parsed).toInstant());
            }
            LocalDate date = parsed.query(TemporalQueries.localDate());
            LocalTime time = parsed.query(TemporalQueries.localTime());
            if (date == null && time == null) {
                return null;
            }
            LocalDateTime ldt = LocalDateTime.of(
                    date != null ? date : LocalDate.ofEpochDay(0),
                    time != null ? time : LocalTime.MIDNIGHT);
            return Date.from(ldt.atZone(StringCast.zoneId).toInstant());
        }
        catch (DateTimeException ignored) {
            return null;
        }
    }

    static Date asDate(final StringColumn column)
            throws ParseException
    {
        String text = column.asString();
        if (null == text) {
            return null;
        }

        Date parsed = tryParseIso(StringCast.isoDatetimeFormatter, text);
        if (parsed != null) {
            return parsed;
        }
        parsed = tryParseIso(StringCast.isoDateFormatter, text);
        if (parsed != null) {
            return parsed;
        }
        parsed = tryParseIso(StringCast.isoTimeFormatter, text);
        if (parsed != null) {
            return parsed;
        }
        for (DateTimeFormatter extra : StringCast.isoExtraFormatters) {
            parsed = tryParseIso(extra, text);
            if (parsed != null) {
                return parsed;
            }
        }

        // Fall back to FastDateFormat for legacy lenient inputs (e.g. single-digit month/day)
        try {
            return StringCast.datetimeFormatter.parse(text);
        }
        catch (ParseException ignored) {
            //
        }

        try {
            return StringCast.dateFormatter.parse(text);
        }
        catch (ParseException ignored) {
            //
        }

        ParseException e;
        try {
            return StringCast.timeFormatter.parse(text);
        }
        catch (ParseException pe) {
            e = pe;
        }

        for (String format : StringCast.extraFormats) {
            try {
                return FastDateFormat.getInstance(format, StringCast.timeZoner).parse(text);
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
    static String datetimeFormat;
    static String dateFormat;
    static String timeFormat;
    static String timeZone;
    static ZoneId timeZoner;
    static DateTimeFormatter datetimeFormatter;
    static DateTimeFormatter dateFormatter;
    static DateTimeFormatter timeFormatter;
    static DateTimeFormatter localDatetimeFormatter;
    static DateTimeFormatter localDateFormatter;
    static DateTimeFormatter localTimeFormatter;

    private DateCast() {}

    static void init(final Configuration configuration)
    {
        DateCast.datetimeFormat = configuration.getString("common.column.datetimeFormat", "yyyy-MM-dd HH:mm:ss");
        DateCast.timeFormat = configuration.getString("common.column.timeFormat", "HH:mm:ss");
        DateCast.dateFormat = configuration.getString("common.column.dateFormat", "yyyy-MM-dd");
        DateCast.timeZone = configuration.getString("common.column.timeZone", "GMT+8");
        // java.time formats an Instant directly from the epoch millis, without the
        // GregorianCalendar/ZoneInfo objects that DateFormatUtils allocates per call
        DateCast.timeZoner = TimeZone.getTimeZone(DateCast.timeZone).toZoneId();
        DateCast.localDatetimeFormatter = DateTimeFormatter.ofPattern(DateCast.datetimeFormat);
        DateCast.localDateFormatter = DateTimeFormatter.ofPattern(DateCast.dateFormat);
        DateCast.localTimeFormatter = DateTimeFormatter.ofPattern(DateCast.timeFormat);
        DateCast.datetimeFormatter = DateCast.localDatetimeFormatter.withZone(DateCast.timeZoner);
        DateCast.dateFormatter = DateCast.localDateFormatter.withZone(DateCast.timeZoner);
        DateCast.timeFormatter = DateCast.localTimeFormatter.withZone(DateCast.timeZoner);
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
            case DATETIME -> formatDateTime(raw, column);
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
        return DateCast.dateFormatter.format(Instant.ofEpochMilli((Long) raw));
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

    private static String formatDateTime(Object raw, DateColumn column)
    {
        if (raw instanceof LocalDateTime ldt) {
            try {
                // Civil LocalDateTime has no timezone; format directly without zone/LMT shifts
                return DateCast.localDatetimeFormatter.format(ldt);
            }
            catch (DateTimeException e) {
                // Fallback for custom datetimeFormat patterns that include zone or offset fields
                return DateCast.datetimeFormatter.format(ldt.atZone(DateCast.timeZoner));
            }
        }
        Long millis = column.asLong();
        if (null == millis) {
            return null;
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
