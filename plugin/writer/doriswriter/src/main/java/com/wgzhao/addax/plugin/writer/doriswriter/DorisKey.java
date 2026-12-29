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


package com.wgzhao.addax.plugin.writer.doriswriter;

import com.wgzhao.addax.core.base.Key;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.util.Configuration;
import com.wgzhao.addax.rdbms.util.DBUtil;
import com.wgzhao.addax.rdbms.util.DataBaseType;
import com.wgzhao.addax.rdbms.util.RdbmsException;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import static com.wgzhao.addax.core.base.Constant.DEFAULT_BATCH_BYTE_SIZE;
import static com.wgzhao.addax.core.base.Constant.DEFAULT_BATCH_SIZE;
import static com.wgzhao.addax.core.spi.ErrorCode.CONFIG_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.REQUIRED_VALUE;

/** Doris Key configuration keys. */
public class DorisKey
        extends Key
{

    private static final int DEFAULT_MAX_RETRIES = 3;
    private static final long DEFAULT_FLUSH_INTERVAL = 3_000;
    private static final int DEFAULT_CONNECT_TIMEOUT = 5_000;
    private static final int DEFAULT_SOCKET_TIMEOUT = 600_000;
    private static final int DEFAULT_CONNECTION_REQUEST_TIMEOUT = 5_000;
    private static final long DEFAULT_HOST_COOLDOWN_MS = 30_000;

    private static final String LOAD_PROPS_FORMAT = "format";

    /** Stream Load Format configuration keys. */
    public enum StreamLoadFormat
    {
        CSV, JSON
    }

    private static final String FLUSH_INTERVAL = "flushInterval";
    private static final String MAX_RETRIES = "maxRetries";
    private static final String LOAD_URL = "loadUrl";
    private static final String FLUSH_QUEUE_LENGTH = "flushQueueLength";
    private static final String LOAD_PROPS = "loadProps";
    private static final String COLUMN_SEPARATOR = "column_separator";
    private static final String LINE_SEPARATOR = "line_delimiter";
    private static final String CONNECT_TIMEOUT = "connectTimeout";
    private static final String SOCKET_TIMEOUT = "socketTimeout";
    private static final String CONNECTION_REQUEST_TIMEOUT = "connectionRequestTimeout";
    private static final String HOST_COOLDOWN_MS = "hostCooldownMs";
    private static final String DEFAULT_LABEL_PREFIX = "addax_doris_writer_";
    private static final String LABEL_PREFIX = "labelPrefix";
    private static final String SEQUENTIAL_LABELS = "sequentialLabels";
    private static final String STRICT_LOAD_RESULT = "strictLoadResult";
    // Doris allows these characters and 128 of them in a label; a random UUID takes 36
    private static final Pattern LABEL_PREFIX_PATTERN = Pattern.compile("[-_A-Za-z0-9:]{1,90}");

    private final Configuration loadProps;
    private final Configuration options;
    private final StreamLoadFormat streamLoadFormat;

    private List<String> infoSchemaColumns;

    private final String database;
    private final String jdbcUrl;
    private final String table;

    /** Doriskey. */
    public DorisKey(Configuration options)
    {
        this.options = options;
        Configuration conn = options.getConfiguration(CONNECTION);
        this.database = conn.getNecessaryValue(DATABASE, REQUIRED_VALUE);
        this.jdbcUrl = conn.getNecessaryValue(JDBC_URL, REQUIRED_VALUE);
        this.table = conn.getList(TABLE, String.class).get(0);
        if (options.getString(LOAD_PROPS, null) == null) {
            this.loadProps = Configuration.newDefault();
        }
        else if (options.getString(LOAD_PROPS).startsWith("{")) {
            this.loadProps = options.getConfiguration(LOAD_PROPS);
        } else {
            throw AddaxException.asAddaxException(CONFIG_ERROR, "The format of loadProps should be a map");
        }
        this.streamLoadFormat = StreamLoadFormat.valueOf(loadProps.getString(LOAD_PROPS_FORMAT, "csv").toUpperCase());
        infoSchemaColumns = options.getList(COLUMN, String.class);

        if (1 == infoSchemaColumns.size() && "*".trim().equals(infoSchemaColumns.get(0))) {
            // get columns from database
            this.infoSchemaColumns = getDorisTableColumns();
        }
    }

    /** Returns the doristablecolumns. */
    public List<String> getDorisTableColumns()
    {
        String currentSql = "SELECT COLUMN_NAME FROM `information_schema`.`COLUMNS` WHERE `TABLE_SCHEMA` = '" +
                database + "' AND `TABLE_NAME` = '" + table + "' ORDER BY `ORDINAL_POSITION` ASC;";
        List<String> columns = new ArrayList<>();
        ResultSet rs = null;
        try (Connection conn = DBUtil.getConnection(DataBaseType.MySql, DataBaseType.MySql.getDriverClassName(), jdbcUrl, options.getString(USERNAME), options.getString(PASSWORD))) {
            Statement stmt = conn.createStatement();
            rs = stmt.executeQuery(currentSql);
            while (rs.next()) {
                String colName = rs.getString("COLUMN_NAME");
                columns.add(colName);
            }
            return columns;
        }
        catch (Exception e) {
            throw RdbmsException.asQueryException(e, currentSql);
        }
        finally {
            DBUtil.closeDBResources(rs, null, null);
        }
    }

    /** Dopretreatment. */
    public void doPretreatment()
    {
        validateStreamLoadUrl();
        getMaxRetries();
        validateLabels();
    }

    private void validateLabels()
    {
        if (!LABEL_PREFIX_PATTERN.matcher(getLabelPrefix()).matches()) {
            throw AddaxException.asAddaxException(CONFIG_ERROR,
                    "labelPrefix may only contain letters, digits, '-', '_' and ':' and be at most 90 characters long");
        }
        if (isSequentialLabels() && !isStrictLoadResult()) {
            // the lenient check takes a label that is already visible for success, so a second run
            // under the same prefix would report success without having written a single row
            throw AddaxException.asAddaxException(CONFIG_ERROR, "sequentialLabels requires strictLoadResult");
        }
        if (isSequentialLabels() && options.getString(LABEL_PREFIX) == null) {
            // labels are unique per database: under the shared default prefix, the first batch of
            // any other job, or of the next run, would collide with addax_doris_writer_0_1
            throw AddaxException.asAddaxException(CONFIG_ERROR,
                    "sequentialLabels requires a labelPrefix that is different for every run");
        }
    }

    /** Returns the jdbcurl. */
    public String getJdbcUrl()
    {
        return this.jdbcUrl;
    }

    /** Returns the database. */
    public String getDatabase()
    {
        return this.database;
    }

    /** Returns the table. */
    public String getTable()
    {
        return this.table;
    }

    /** Returns the username. */
    public String getUsername()
    {
        return options.getString(USERNAME);
    }

    /** Returns the password. */
    public String getPassword()
    {
        return options.getString(PASSWORD);
    }

    /** Returns the prefix of every batch label. */
    public String getLabelPrefix()
    {
        return options.getString(LABEL_PREFIX, DEFAULT_LABEL_PREFIX);
    }

    /**
     * Whether batches are labelled {@code <labelPrefix><taskId>_<n>}, with n counting the batches
     * of the task from 1, instead of the prefix plus a random UUID.  Requires an explicit
     * labelPrefix.  With a prefix per run the caller knows every label of the run, and Doris
     * rejects the batches of a run that is started twice instead of loading the rows again.
     */
    public boolean isSequentialLabels()
    {
        return options.getBool(SEQUENTIAL_LABELS, false);
    }

    /**
     * Whether a batch counts as written only when Doris reports all of its rows as loaded and
     * visible.  Off by default because it rejects results the writer has always accepted.
     */
    public boolean isStrictLoadResult()
    {
        return options.getBool(STRICT_LOAD_RESULT, false);
    }

    /** Returns the loadurllist. */
    public List<String> getLoadUrlList()
    {
        return options.getList(LOAD_URL, String.class);
    }

    /** Returns the columns. */
    public List<String> getColumns()
    {
        return this.infoSchemaColumns;
    }

    /** Returns the presqllist. */
    public List<String> getPreSqlList()
    {
        return options.getList(PRE_SQL, String.class);
    }

    /** Returns the postsqllist. */
    public List<String> getPostSqlList()
    {
        return options.getList(POST_SQL, String.class);
    }

    /** Returns how many times a failed batch is stream-loaded again; 0 sends every batch exactly once. */
    public int getMaxRetries()
    {
        int retries = options.getInt(MAX_RETRIES, DEFAULT_MAX_RETRIES);
        if (retries < 0) {
            throw AddaxException.asAddaxException(CONFIG_ERROR, "maxRetries must not be negative, got " + retries);
        }
        return retries;
    }

    /**
     * Returns the max rows of a single stream load batch.
     *
     * <p>This plugin, like every other writer in the project, reads `batchSize` as a row
     * count.  It is *not* a byte limit here, unlike the DataX doriswriter.</p>
     */
    public long getBatchSize()
    {
        return options.getLong(BATCH_SIZE, DEFAULT_BATCH_SIZE);
    }

    /**
     * Returns the max encoded bytes buffered before a stream load batch is triggered.
     *
     * <p>The row-count limit alone cannot bound memory because a single row may be
     * arbitrarily large, so a batch is also flushed once this byte threshold is
     * reached.</p>
     */
    public long getBatchByteSize()
    {
        return options.getLong(BATCH_BYTE_SIZE, DEFAULT_BATCH_BYTE_SIZE);
    }

    /** Returns the connecttimeout. */
    public int getConnectTimeout()
    {
        return options.getInt(CONNECT_TIMEOUT, DEFAULT_CONNECT_TIMEOUT);
    }

    /** Returns the sockettimeout. */
    public int getSocketTimeout()
    {
        return options.getInt(SOCKET_TIMEOUT, DEFAULT_SOCKET_TIMEOUT);
    }

    /** Returns the connectionrequesttimeout. */
    public int getConnectionRequestTimeout()
    {
        return options.getInt(CONNECTION_REQUEST_TIMEOUT, DEFAULT_CONNECTION_REQUEST_TIMEOUT);
    }

    /** Returns how long a failed load host is skipped, in milliseconds. */
    public long getHostCooldownMs()
    {
        return options.getLong(HOST_COOLDOWN_MS, DEFAULT_HOST_COOLDOWN_MS);
    }

    /** Returns the flushinterval. */
    public long getFlushInterval()
    {
        return options.getLong(FLUSH_INTERVAL, DEFAULT_FLUSH_INTERVAL);
    }

    /** Returns the flushqueuelength. */
    public int getFlushQueueLength()
    {
        return options.getInt(FLUSH_QUEUE_LENGTH, 1);
    }

    /** Returns the streamloadformat. */
    public StreamLoadFormat getStreamLoadFormat()
    {
        return streamLoadFormat;
    }

    /** Checks whether the jsonformat condition holds. */
    public boolean isJsonFormat()
    {
        return StreamLoadFormat.JSON.equals(streamLoadFormat);
    }

    /** Checks whether the csvformat condition holds. */
    public boolean isCsvFormat()
    {
        return StreamLoadFormat.CSV.equals(streamLoadFormat);
    }

    private void validateStreamLoadUrl()
    {
        List<String> urlList = getLoadUrlList();
        for (String host : urlList) {
            if (host.split(":").length < 2) {
                throw AddaxException.asAddaxException(CONFIG_ERROR,
                        "The format of loadUrl is not correct, please enter:[`fe_ip:fe_http_ip;fe_ip:fe_http_ip`].");
            }
        }
    }

    /** Returns the linedelimiter. */
    public String getLineDelimiter()
    {
        return loadProps.getString(LINE_SEPARATOR, "\n");
    }

    /** Returns the columnseparator. */
    public String getColumnSeparator()
    {
        return loadProps.getString(COLUMN_SEPARATOR, "\t");
    }

    /** Loadprops2map. */
    public Map<String, String> loadProps2Map()
    {
        Map<String, String> result = new HashMap<>();
        loadProps.getKeys().forEach(key -> {
            result.put(key, loadProps.getString(key));
        });
        return result;
    }
}
