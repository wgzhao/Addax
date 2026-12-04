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

package com.wgzhao.addax.core.element;

import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.spi.ErrorCode;
import com.wgzhao.addax.core.util.OverFlowUtil;
import org.apache.commons.lang3.math.NumberUtils;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.sql.Timestamp;
import java.util.Date;

/**
 * A Column implementation for handling long values.
 * This class supports various constructors to initialize the column with different data types.
 *
 * <p>The raw value is stored as a boxed {@link Long} whenever it fits in a {@code long},
 * and as a {@link BigInteger} only when it genuinely overflows the long range. This keeps the
 * overwhelmingly common path allocation-free (no {@code BigInteger}/{@code int[]} magnitude)
 * and lets {@link #asLong()} avoid the two {@code BigInteger.compareTo} calls that the overflow
 * check used to pay on every read.
 */
public class LongColumn
        extends Column
{

    /**
     * Creates a LongColumn with a string representation of the data.
     *
     * @param data The string data to initialize the column
     */
    public LongColumn(String data)
    {
        super(null, Column.Type.LONG, 0);
        if (null == data) {
            return;
        }

        try {
            // Fast path: a plain integer string within the long range parses directly,
            // avoiding the BigDecimal/BigInteger round trip the legacy parse paid.
            super.setRawData(Long.parseLong(data));
            super.setByteSize(data.length());
        }
        catch (NumberFormatException e) {
            // Fall back to the exact legacy parse for fractions, exponents and out-of-range values.
            try {
                BigInteger rawData = NumberUtils.createBigDecimal(data).toBigInteger();
                if (rawData.bitLength() < Long.SIZE) {
                    super.setRawData(rawData.longValue());
                }
                else {
                    super.setRawData(rawData);
                }
                /*
                 * When rawData is in the range [0-127], rawData.bitLength() < 8,
                 * causing its byteSize to be 0. For simplicity, we assume its length is data.length().
                 * super.setByteSize(rawData.bitLength() / 8)
                 */
                super.setByteSize(data.length());
            }
            catch (Exception ex) {
                throw AddaxException.asAddaxException(
                        ErrorCode.CONVERT_NOT_SUPPORT, "Cannot convert the string '" + data + "' to Long.");
            }
        }
    }

    /**
     * Creates a LongColumn with a Long value.
     *
     * @param data The Long data to initialize the column
     */
    public LongColumn(Long data)
    {
        super(data, Column.Type.LONG, null == data ? 0 : 8);
    }

    /**
     * Creates a LongColumn with an Integer value.
     *
     * @param data The Integer data to initialize the column
     */
    public LongColumn(Integer data)
    {
        this(null == data ? null : data.longValue());
    }

    /**
     * Creates a LongColumn with a BigInteger value.
     *
     * @param data The BigInteger data to initialize the column
     */
    public LongColumn(BigInteger data)
    {
        super(null, Column.Type.LONG, null == data ? 0 : 8);
        if (data != null) {
            // Keep the primitive form when the value fits, so asLong()/asBigDecimal() stay cheap.
            if (data.bitLength() < Long.SIZE) {
                super.setRawData(data.longValue());
            }
            else {
                super.setRawData(data);
            }
        }
    }

    /**
     * Creates an empty LongColumn with null value.
     */
    public LongColumn()
    {
        this((BigInteger) null);
    }

    /**
     * Converts the column data to BigInteger.
     *
     * @return The BigInteger representation of the data
     */
    @Override
    public BigInteger asBigInteger()
    {
        Object rawData = this.getRawData();
        if (null == rawData) {
            return null;
        }

        if (rawData instanceof Long l) {
            return BigInteger.valueOf(l);
        }
        return (BigInteger) rawData;
    }

    /**
     * Converts the column data to Timestamp.
     *
     * @return The Timestamp representation of the data
     */
    @Override
    public Timestamp asTimestamp()
    {
        if (this.getRawData() instanceof BigInteger b) {
            return new Timestamp(b.longValue());
        }
        else {
            return new Timestamp((Long) this.getRawData());
        }
    }

    /**
     * Converts the column data to Long.
     *
     * @return The Long representation of the data
     */
    @Override
    public Long asLong()
    {
        Object rawData = this.getRawData();
        if (null == rawData) {
            return null;
        }

        if (rawData instanceof Long l) {
            return l;
        }

        BigInteger integer = (BigInteger) rawData;
        OverFlowUtil.validateLongNotOverFlow(integer);

        return integer.longValue();
    }

    /**
     * Converts the column data to Double.
     *
     * @return The Double representation of the data
     */
    @Override
    public Double asDouble()
    {
        Object rawData = this.getRawData();
        if (null == rawData) {
            return null;
        }

        // A long always fits in a double (range-wise), so no overflow check is needed.
        if (rawData instanceof Long l) {
            return (double) l;
        }

        BigDecimal decimal = new BigDecimal((BigInteger) rawData);
        OverFlowUtil.validateDoubleNotOverFlow(decimal);

        return decimal.doubleValue();
    }

    /**
     * Converts the column data to Boolean.
     *
     * @return The Boolean representation of the data
     */
    @Override
    public Boolean asBoolean()
    {
        Object rawData = this.getRawData();
        if (null == rawData) {
            return null;
        }

        if (rawData instanceof Long l) {
            return l != 0;
        }
        return ((BigInteger) rawData).compareTo(BigInteger.ZERO) != 0;
    }

    /**
     * Converts the column data to BigDecimal.
     *
     * @return The BigDecimal representation of the data
     */
    @Override
    public BigDecimal asBigDecimal()
    {
        Object rawData = this.getRawData();
        if (null == rawData) {
            return null;
        }

        if (rawData instanceof Long l) {
            return BigDecimal.valueOf(l);
        }
        return new BigDecimal((BigInteger) rawData);
    }

    /**
     * Converts the column data to String.
     *
     * @return The String representation of the data
     */
    @Override
    public String asString()
    {
        if (null == this.getRawData()) {
            return null;
        }
        return this.getRawData().toString();
    }

    /**
     * Converts the column data to Date.
     *
     * @return The Date representation of the data
     */
    @Override
    public Date asDate()
    {
        if (null == this.getRawData()) {
            return null;
        }
        return new Date(this.asLong());
    }

    /**
     * Conversion to byte array is not supported.
     *
     * @throws AddaxException always
     */
    @Override
    public byte[] asBytes()
    {
        throw AddaxException.asAddaxException(
                ErrorCode.CONVERT_NOT_SUPPORT, "Long type cannot be converted to Bytes.");
    }
}
