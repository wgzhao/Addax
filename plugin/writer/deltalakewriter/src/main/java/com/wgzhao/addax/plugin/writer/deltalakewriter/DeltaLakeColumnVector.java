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

package com.wgzhao.addax.plugin.writer.deltalakewriter;

import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.types.DataType;

import java.math.BigDecimal;

/** Lightweight in-memory ColumnVector backed by an Object array for batch Parquet writes. */
final class DeltaLakeColumnVector
        implements ColumnVector
{
    private final DataType dataType;
    private final Object[] values;
    private final int size;

    DeltaLakeColumnVector(DataType dataType, Object[] values, int size)
    {
        this.dataType = dataType;
        this.values = values;
        this.size = size;
    }

    @Override
    public DataType getDataType()
    {
        return dataType;
    }

    @Override
    public int getSize()
    {
        return size;
    }

    @Override
    public void close()
    {
        // In-memory array; nothing to release.
    }

    @Override
    public boolean isNullAt(int rowId)
    {
        return values[rowId] == null;
    }

    @Override
    public boolean getBoolean(int rowId)
    {
        return (Boolean) values[rowId];
    }

    @Override
    public byte getByte(int rowId)
    {
        return ((Number) values[rowId]).byteValue();
    }

    @Override
    public short getShort(int rowId)
    {
        return ((Number) values[rowId]).shortValue();
    }

    @Override
    public int getInt(int rowId)
    {
        return ((Number) values[rowId]).intValue();
    }

    @Override
    public long getLong(int rowId)
    {
        return ((Number) values[rowId]).longValue();
    }

    @Override
    public float getFloat(int rowId)
    {
        return ((Number) values[rowId]).floatValue();
    }

    @Override
    public double getDouble(int rowId)
    {
        return ((Number) values[rowId]).doubleValue();
    }

    @Override
    public byte[] getBinary(int rowId)
    {
        return (byte[]) values[rowId];
    }

    @Override
    public String getString(int rowId)
    {
        return (String) values[rowId];
    }

    @Override
    public BigDecimal getDecimal(int rowId)
    {
        return (BigDecimal) values[rowId];
    }
}
