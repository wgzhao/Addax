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

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Time;
import java.sql.Timestamp;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.Date;

/**
 * A Column implementation for handling date and time values in various formats.
 * This class supports DATE, TIME, and DATETIME types with optional precision and nanoseconds.
 */
public class DateColumn
        extends Column
{

    /**
     * The specific type of date value (DATE, TIME, or DATETIME)
     */
    private DateType subType = DateType.DATETIME;

    /**
     * Nanoseconds component of the time value
     */
    private int nanos = 0;

    /**
     * Precision for the time value, -1 if not specified
     */
    private int precision = -1;

    /**
     * Template for error messages when type conversion is not supported
     */
    private final String errorTemplate = "Date type cannot be converted to %s.";

    /**
     * Creates an empty DateColumn with null value.
     */
    public DateColumn()
    {
        this((Long) null);
    }

    /**
     * Creates a DateColumn with a timestamp value.
     *
     * @param stamp Unix timestamp in milliseconds
     */
    public DateColumn(Long stamp)
    {
        super(stamp, Column.Type.DATE, (null == stamp ? 0 : 8));
    }

    /**
     * Creates a DateColumn from a java.util.Date object.
     *
     * @param date The Date object to convert
     */
    public DateColumn(Date date)
    {
        this(date == null ? null : date.getTime());
    }

    /**
     * Creates a DateColumn from a civil {@link LocalDate} (no timezone, proleptic Gregorian).
     * Sets the subtype to DATE.
     *
     * @param date The LocalDate object to store
     */
    public DateColumn(LocalDate date)
    {
        super(date, Column.Type.DATE, (null == date ? 0 : 8));
        this.setSubType(DateType.DATE);
    }

    /**
     * Creates a DateColumn from a wall-clock {@link LocalTime} (no timezone).
     * Sets the subtype to TIME and records its nanoseconds component.
     *
     * @param time The LocalTime object to store
     */
    public DateColumn(LocalTime time)
    {
        super(time, Column.Type.DATE, (null == time ? 0 : 8));
        this.setSubType(DateType.TIME);
        if (time != null) {
            this.nanos = time.getNano();
        }
    }

    /**
     * Creates a DateColumn from a wall-clock {@link LocalTime} with JDBC precision metadata.
     *
     * @param time The LocalTime object to store
     * @param jdbcPrecision JDBC precision used to derive fractional-second precision
     */
    public DateColumn(LocalTime time, int jdbcPrecision)
    {
        this(time);
        applyJdbcPrecision(jdbcPrecision);
    }

    /**
     * Creates a DateColumn from a civil {@link LocalDateTime} (no timezone, proleptic Gregorian).
     * Sets the subtype to DATETIME and records its nanoseconds component.
     *
     * @param dateTime The LocalDateTime object to store
     */
    public DateColumn(LocalDateTime dateTime)
    {
        super(dateTime, Column.Type.DATE, (null == dateTime ? 0 : 8));
        this.setSubType(DateType.DATETIME);
        if (dateTime != null) {
            this.nanos = dateTime.getNano();
        }
    }

    /**
     * Creates a DateColumn from a java.sql.Date object.
     * Extracts the civil calendar date so JVM timezone and the 1582 Julian cutover do not leak.
     * Sets the subtype to DATE.
     *
     * @param date The SQL Date object to convert
     */
    public DateColumn(java.sql.Date date)
    {
        this(date == null ? null : date.toLocalDate());
    }

    /**
     * Creates a DateColumn from a java.sql.Time object.
     * Extracts the wall-clock time-of-day (preserving sub-second milliseconds) so JVM timezone
     * does not shift the value when formatted. Sets the subtype to TIME.
     *
     * @param time The SQL Time object to convert
     */
    public DateColumn(java.sql.Time time)
    {
        this(toLocalTime(time, 0));
    }

    /**
     * Creates a DateColumn from a java.sql.Timestamp object.
     * Sets the subtype to DATETIME.
     *
     * @param ts The SQL Timestamp object to convert
     */
    public DateColumn(java.sql.Timestamp ts)
    {
        this(ts == null ? null : ts.getTime());
        this.setSubType(DateType.DATETIME);
    }

    /**
     * Creates a DateColumn from a Time object with specified precision and nanoseconds.
     *
     * @param time The SQL Time object
     * @param nanos Nanoseconds component
     * @param jdbcPrecision JDBC precision used to derive fractional-second precision
     */
    public DateColumn(Time time, int nanos, int jdbcPrecision)
    {
        this(toLocalTime(time, nanos), jdbcPrecision);
    }

    private static LocalTime toLocalTime(Time time, int nanos)
    {
        if (time == null) {
            return null;
        }
        // java.sql.Time#toLocalTime drops sub-second digits; preserve either the explicit
        // nanos or any millisecond fraction carried by the Time instance
        int effectiveNanos = nanos > 0
                ? nanos
                : (int) (Math.floorMod(time.getTime(), 1000L) * 1_000_000L);
        return time.toLocalTime().withNano(effectiveNanos);
    }

    private void applyJdbcPrecision(int jdbcPrecision)
    {
        if (jdbcPrecision == 10) {
            setPrecision(0);
        }
        if (jdbcPrecision >= 12 && jdbcPrecision <= 17) {
            setPrecision(jdbcPrecision - 11);
        }
    }

    public long getNanos()
    {
        return nanos;
    }

    /**
     * Sets the nanoseconds component.
     *
     * @param nanos nanoseconds value to set
     */
    public void setNanos(int nanos)
    {
        this.nanos = nanos;
        if (nanos >= 0 && nanos < 1_000_000_000) {
            Object raw = this.getRawData();
            if (raw instanceof LocalTime lt) {
                this.setRawData(lt.withNano(nanos));
            }
            else if (raw instanceof LocalDateTime ldt) {
                this.setRawData(ldt.withNano(nanos));
            }
        }
    }

    /**
     * Gets the precision value.
     *
     * @return precision value (-1 if not set)
     */
    public int getPrecision()
    {
        return precision;
    }

    /**
     * Sets the precision value.
     *
     * @param precision precision value to set
     */
    public void setPrecision(int precision)
    {
        this.precision = precision;
    }

    /**
     * Returns this column as a civil {@link LocalDate}, or {@code null} when the value is null.
     *
     * @return civil LocalDate representation
     */
    public LocalDate asLocalDate()
    {
        Object raw = this.getRawData();
        if (null == raw) {
            return null;
        }
        if (raw instanceof LocalDate ld) {
            return ld;
        }
        if (raw instanceof LocalDateTime ldt) {
            return ldt.toLocalDate();
        }
        if (raw instanceof LocalTime) {
            return LocalDate.ofEpochDay(0);
        }
        return Instant.ofEpochMilli((Long) raw).atZone(ZoneId.systemDefault()).toLocalDate();
    }

    /**
     * Returns this column as a wall-clock {@link LocalTime}, or {@code null} when the value is null.
     *
     * @return wall-clock LocalTime representation
     */
    public LocalTime asLocalTime()
    {
        Object raw = this.getRawData();
        if (null == raw) {
            return null;
        }
        if (raw instanceof LocalTime lt) {
            return lt;
        }
        if (raw instanceof LocalDateTime ldt) {
            return ldt.toLocalTime();
        }
        if (raw instanceof LocalDate) {
            return LocalTime.MIDNIGHT;
        }
        long millis = (Long) raw;
        LocalTime lt = Instant.ofEpochMilli(millis).atZone(ZoneId.systemDefault()).toLocalTime();
        return this.nanos > 0 ? lt.withNano(this.nanos) : lt;
    }

    /**
     * Returns this column as a civil {@link LocalDateTime}, or {@code null} when the value is null.
     *
     * @return civil LocalDateTime representation
     */
    public LocalDateTime asLocalDateTime()
    {
        Object raw = this.getRawData();
        if (null == raw) {
            return null;
        }
        if (raw instanceof LocalDateTime ldt) {
            return ldt;
        }
        if (raw instanceof LocalDate ld) {
            return ld.atStartOfDay();
        }
        if (raw instanceof LocalTime lt) {
            return LocalDate.ofEpochDay(0).atTime(lt);
        }
        long millis = (Long) raw;
        LocalDateTime ldt = Instant.ofEpochMilli(millis).atZone(ZoneId.systemDefault()).toLocalDateTime();
        return this.nanos > 0 ? ldt.withNano(this.nanos) : ldt;
    }

    /**
     * Converts the date value to a Long timestamp.
     *
     * @return timestamp in milliseconds since epoch
     */
    @Override
    public Long asLong()
    {
        Object raw = this.getRawData();
        if (null == raw) {
            return null;
        }
        if (raw instanceof Long stamp) {
            return stamp;
        }
        if (raw instanceof LocalDate ld) {
            return ld.atStartOfDay(ZoneId.systemDefault()).toInstant().toEpochMilli();
        }
        if (raw instanceof LocalTime lt) {
            return LocalDate.ofEpochDay(0).atTime(lt).atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
        }
        if (raw instanceof LocalDateTime ldt) {
            return ldt.atZone(ZoneId.systemDefault()).toInstant().toEpochMilli();
        }
        return (Long) raw;
    }

    /**
     * Converts the date value to a String representation.
     *
     * @return string representation of the date
     * @throws AddaxException if conversion fails
     */
    @Override
    public String asString()
    {
        try {
            return ColumnCast.date2String(this);
        }
        catch (Exception e) {
            throw AddaxException.asAddaxException(
                    ErrorCode.CONVERT_NOT_SUPPORT,
                    String.format("Date[%s] type cannot be converted to String .", this));
        }
    }

    /**
     * Converts the date value to a Date object.
     *
     * @return Date object, null if raw data is null
     */
    @Override
    public Date asDate()
    {
        Object raw = this.getRawData();
        if (null == raw) {
            return null;
        }
        if (raw instanceof LocalDate ld) {
            return Date.from(ld.atStartOfDay(ZoneId.systemDefault()).toInstant());
        }
        if (raw instanceof LocalTime lt) {
            return Date.from(LocalDate.ofEpochDay(0).atTime(lt).atZone(ZoneId.systemDefault()).toInstant());
        }
        if (raw instanceof LocalDateTime ldt) {
            return Date.from(ldt.atZone(ZoneId.systemDefault()).toInstant());
        }
        return new Date((Long) raw);
    }

    /**
     * Not supported conversion to bytes.
     *
     * @throws AddaxException always
     */
    @Override
    public byte[] asBytes()
    {
        throw AddaxException.asAddaxException(
                ErrorCode.CONVERT_NOT_SUPPORT, String.format(errorTemplate, "Bytes"));
    }

    /**
     * Not supported conversion to Boolean.
     *
     * @throws AddaxException always
     */
    @Override
    public Boolean asBoolean()
    {
        throw AddaxException.asAddaxException(
                ErrorCode.CONVERT_NOT_SUPPORT, String.format(errorTemplate, "Boolean"));
    }

    /**
     * Not supported conversion to Double.
     *
     * @throws AddaxException always
     */
    @Override
    public Double asDouble()
    {
        throw AddaxException.asAddaxException(
                ErrorCode.CONVERT_NOT_SUPPORT, String.format(errorTemplate, "Double"));
    }

    /**
     * Not supported conversion to BigInteger.
     *
     * @throws AddaxException always
     */
    @Override
    public BigInteger asBigInteger()
    {
        throw AddaxException.asAddaxException(
                ErrorCode.CONVERT_NOT_SUPPORT, String.format(errorTemplate, "BigInteger"));
    }

    /**
     * Converts the date value to a Timestamp object.
     *
     * @return Timestamp object, null if raw data is null
     */
    @Override
    public Timestamp asTimestamp()
    {
        Object raw = this.getRawData();
        if (null == raw) {
            return null;
        }
        if (raw instanceof LocalDate ld) {
            return Timestamp.from(ld.atStartOfDay(ZoneId.systemDefault()).toInstant());
        }
        if (raw instanceof LocalTime lt) {
            return Timestamp.from(LocalDate.ofEpochDay(0).atTime(lt).atZone(ZoneId.systemDefault()).toInstant());
        }
        if (raw instanceof LocalDateTime ldt) {
            // Build from Instant rather than Timestamp.valueOf(ldt) so epoch millis stay aligned
            // with asLong() and asDate() on the proleptic calendar (including 1582-10-05..14)
            return Timestamp.from(ldt.atZone(ZoneId.systemDefault()).toInstant());
        }
        return new Timestamp((Long) raw);
    }

    /**
     * Not supported conversion to BigDecimal.
     *
     * @throws AddaxException always
     */
    @Override
    public BigDecimal asBigDecimal()
    {
        throw AddaxException.asAddaxException(
                ErrorCode.CONVERT_NOT_SUPPORT, String.format(errorTemplate, "BigDecimal"));
    }

    /**
     * Gets the date subtype (DATE, TIME, or DATETIME).
     *
     * @return current DateType
     */
    public DateType getSubType()
    {
        return subType;
    }

    /**
     * Sets the date subtype.
     *
     * @param subType DateType to set
     */
    public void setSubType(DateType subType)
    {
        this.subType = subType;
    }

    /**
     * Enumeration of supported date types.
     */
    public enum DateType
    {
        DATE, TIME, DATETIME
    }
}