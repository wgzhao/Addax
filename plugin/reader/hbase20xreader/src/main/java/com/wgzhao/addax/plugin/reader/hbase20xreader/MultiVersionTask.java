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

package com.wgzhao.addax.plugin.reader.hbase20xreader;

import com.wgzhao.addax.core.base.HBaseConstant;
import com.wgzhao.addax.core.base.HBaseKey;
import com.wgzhao.addax.core.element.LongColumn;
import com.wgzhao.addax.core.element.Record;
import com.wgzhao.addax.core.element.StringColumn;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.util.Configuration;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.hbase.Cell;
import org.apache.hadoop.hbase.CellUtil;
import org.apache.hadoop.hbase.client.Result;
import org.apache.hadoop.hbase.client.Scan;

import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.wgzhao.addax.core.spi.ErrorCode.ILLEGAL_VALUE;

/** Multi Version Task. */
public abstract class MultiVersionTask
        extends HbaseAbstractTask
{
    private record ColumnMeta(ColumnType type, String dateFormat) {}

    /** Configured columns for this task instance. */
    protected final List<Map> column;
    private final int maxVersion;
    private final ColumnMeta rowkeyMeta;
    private final Map<String, ColumnMeta> columnMetaMap;
    private Cell[] cellArr = null;
    private int currentReadPosition = 0;

    protected MultiVersionTask(Configuration configuration)
    {
        super(configuration);

        this.maxVersion = configuration.getInt(HBaseKey.MAX_VERSION);
        this.column = configuration.getList(HBaseKey.COLUMN, Map.class);
        Map<String, HashMap<String, String>> rawMap = Hbase20xHelper.parseColumnOfMultiversionMode(this.column);
        this.columnMetaMap = new HashMap<>(rawMap.size());
        for (Map.Entry<String, HashMap<String, String>> entry : rawMap.entrySet()) {
            ColumnType colType = ColumnType.getByTypeName(entry.getValue().get(HBaseKey.TYPE));
            String fmt = entry.getValue().get(HBaseKey.FORMAT);
            if (StringUtils.isBlank(fmt)) {
                fmt = HBaseConstant.DEFAULT_DATE_FORMAT;
            }
            this.columnMetaMap.put(entry.getKey(), new ColumnMeta(colType, fmt));
        }
        this.rowkeyMeta = this.columnMetaMap.get(HBaseConstant.ROWKEY_FLAG);
        if (this.rowkeyMeta == null) {
            throw AddaxException.asAddaxException(ILLEGAL_VALUE,
                    "Missing '" + HBaseConstant.ROWKEY_FLAG + "' column definition in multi-version mode");
        }
    }

    @Override
    public boolean fetchLine(Record record)
            throws Exception
    {
        while (this.cellArr == null || this.currentReadPosition >= this.cellArr.length) {
            Result result = super.getNextHbaseRow();
            if (result == null) {
                return false;
            }
            super.lastResult = result;
            this.cellArr = result.rawCells();
            this.currentReadPosition = 0;
        }
        try {
            Cell cell = this.cellArr[this.currentReadPosition];
            convertCellToLine(cell, record);
        }
        finally {
            this.currentReadPosition++;
        }
        return true;
    }

    private void convertCellToLine(Cell cell, Record record)
            throws Exception
    {
        byte[] rawRowkey = CellUtil.cloneRow(cell);
        long timestamp = cell.getTimestamp();
        String family = new String(cell.getFamilyArray(), cell.getFamilyOffset(), cell.getFamilyLength(), StandardCharsets.UTF_8);
        String qualifier = new String(cell.getQualifierArray(), cell.getQualifierOffset(), cell.getQualifierLength(), StandardCharsets.UTF_8);
        String familyQualifier = family + ":" + qualifier;
        ColumnMeta valueMeta = columnMetaMap.get(familyQualifier);
        if (valueMeta == null) {
            throw AddaxException.asAddaxException(ILLEGAL_VALUE,
                    "Unconfigured column [" + familyQualifier + "] returned by HBase scan");
        }
        byte[] columnValue = CellUtil.cloneValue(cell);

        record.addColumn(convertBytesToAssignType(rowkeyMeta.type(), rawRowkey, rowkeyMeta.dateFormat()));
        record.addColumn(new StringColumn(familyQualifier));
        record.addColumn(new LongColumn(timestamp));
        record.addColumn(convertBytesToAssignType(valueMeta.type(), columnValue, valueMeta.dateFormat()));
    }

    /** Sets the maxversions. */
    public void setMaxVersions(Scan scan)
    {
        if (this.maxVersion == -1 || this.maxVersion == Integer.MAX_VALUE) {
            scan.readAllVersions();
        }
        else {
            scan.readVersions(this.maxVersion);
        }
    }
}
