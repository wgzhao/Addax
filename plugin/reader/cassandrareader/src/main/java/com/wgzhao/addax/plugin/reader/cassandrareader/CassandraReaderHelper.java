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

package com.wgzhao.addax.plugin.reader.cassandrareader;

import com.alibaba.fastjson2.JSON;
import com.datastax.driver.core.Cluster;
import com.datastax.driver.core.CodecRegistry;
import com.datastax.driver.core.ColumnDefinitions;
import com.datastax.driver.core.ColumnMetadata;
import com.datastax.driver.core.DataType;
import com.datastax.driver.core.Duration;
import com.datastax.driver.core.LocalDate;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.TableMetadata;
import com.datastax.driver.core.TupleType;
import com.datastax.driver.core.TupleValue;
import com.datastax.driver.core.UDTValue;
import com.datastax.driver.core.UserType;
import com.datastax.driver.core.utils.Bytes;
import com.google.common.reflect.TypeToken;
import com.wgzhao.addax.core.element.BoolColumn;
import com.wgzhao.addax.core.element.BytesColumn;
import com.wgzhao.addax.core.element.DateColumn;
import com.wgzhao.addax.core.element.DoubleColumn;
import com.wgzhao.addax.core.element.LongColumn;
import com.wgzhao.addax.core.element.Record;
import com.wgzhao.addax.core.element.StringColumn;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.plugin.TaskPluginCollector;
import com.wgzhao.addax.core.util.Configuration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.math.RoundingMode;
import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Date;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import static com.wgzhao.addax.core.spi.ErrorCode.CONFIG_ERROR;

/** Cassandra Reader Helper. */
public class CassandraReaderHelper
{
    private static final Logger LOG = LoggerFactory.getLogger(CassandraReaderHelper.class);

    record ColumnPlan(String name, DataType dataType, DataType.Name typeName,
            TypeToken<?> firstElementType, TypeToken<?> secondElementType) {}

    static ColumnPlan[] buildColumnPlans(ColumnDefinitions metaData, CodecRegistry registry)
    {
        int count = metaData.size();
        ColumnPlan[] plans = new ColumnPlan[count];
        for (int i = 0; i < count; i++) {
            DataType dataType = metaData.getType(i);
            DataType.Name typeName = dataType.getName();
            TypeToken<?> first = null;
            TypeToken<?> second = null;
            if (typeName == DataType.Name.LIST || typeName == DataType.Name.SET) {
                first = registry.codecFor(dataType.getTypeArguments().get(0)).getJavaType();
            }
            else if (typeName == DataType.Name.MAP) {
                first = registry.codecFor(dataType.getTypeArguments().get(0)).getJavaType();
                second = registry.codecFor(dataType.getTypeArguments().get(1)).getJavaType();
            }
            plans[i] = new ColumnPlan(metaData.getName(i), dataType, typeName, first, second);
        }
        return plans;
    }

    static String toJSonString(Object o, DataType type, CodecRegistry registry)
            throws TypeNotSupported
    {
        if (o == null) {
            return JSON.toJSONString(null);
        }
        return switch (type.getName()) {
            case LIST, MAP, SET, TUPLE, UDT -> JSON.toJSONString(transferObjectForJson(o, type, registry));
            default -> JSON.toJSONString(o);
        };
    }

    @SuppressWarnings("unchecked")
    static Object transferObjectForJson(Object o, DataType type, CodecRegistry registry)
            throws TypeNotSupported
    {
        if (o == null) {
            return null;
        }
        return switch (type.getName()) {
            case ASCII, TEXT, VARCHAR, BOOLEAN, SMALLINT, TINYINT, INT, BIGINT, VARINT,
                 FLOAT, DOUBLE, DECIMAL, UUID, TIMEUUID, TIME -> o;
            case BLOB -> Base64.getEncoder().encodeToString(Bytes.getArray((ByteBuffer) o));
            case DATE -> ((LocalDate) o).getMillisSinceEpoch();
            case TIMESTAMP -> ((Date) o).getTime();
            case DURATION -> o.toString();
            case INET -> ((InetAddress) o).getHostAddress();
            case LIST -> transferListForJson((List<?>) o, type.getTypeArguments().get(0), registry);
            case MAP -> {
                DataType keyType = type.getTypeArguments().get(0);
                DataType valType = type.getTypeArguments().get(1);
                yield transferMapForJson((Map<Object, Object>) o, keyType, valType, registry);
            }
            case SET -> transferSetForJson((Set<?>) o, type.getTypeArguments().get(0), registry);
            case TUPLE -> transferTupleForJson((TupleValue) o, ((TupleType) type).getComponentTypes(), registry);
            case UDT -> transferUDTForJson((UDTValue) o, registry);
            default -> throw new TypeNotSupported();
        };
    }

    static List<?> transferListForJson(List<?> clist, DataType eleType, CodecRegistry registry)
            throws TypeNotSupported
    {
        return switch (eleType.getName()) {
            case ASCII, TEXT, VARCHAR, BOOLEAN, SMALLINT, TINYINT, INT, BIGINT, VARINT,
                 FLOAT, DOUBLE, DECIMAL, TIME, UUID, TIMEUUID -> clist;
            case BLOB, DATE, TIMESTAMP, DURATION, INET, LIST, MAP, SET, TUPLE, UDT -> {
                List<Object> result = new ArrayList<>(clist.size());
                for (Object item : clist) {
                    result.add(transferObjectForJson(item, eleType, registry));
                }
                yield result;
            }
            default -> throw new TypeNotSupported();
        };
    }

    static Set<?> transferSetForJson(Set<?> cset, DataType eleType, CodecRegistry registry)
            throws TypeNotSupported
    {
        return switch (eleType.getName()) {
            case ASCII, TEXT, VARCHAR, BOOLEAN, SMALLINT, TINYINT, INT, BIGINT, VARINT,
                 FLOAT, DOUBLE, DECIMAL, TIME, UUID, TIMEUUID -> cset;
            case BLOB, DATE, TIMESTAMP, DURATION, INET, LIST, MAP, SET, TUPLE, UDT -> {
                Set<Object> result = new HashSet<>(cset.size());
                for (Object item : cset) {
                    result.add(transferObjectForJson(item, eleType, registry));
                }
                yield result;
            }
            default -> throw new TypeNotSupported();
        };
    }

    static Map<Object, Object> transferMapForJson(Map<Object, Object> cmap, DataType keyType,
            DataType valueType, CodecRegistry registry)
            throws TypeNotSupported
    {
        Map<Object, Object> newMap = new HashMap<>(cmap.size());
        for (Map.Entry<Object, Object> entry : cmap.entrySet()) {
            Object newKey = transferObjectForJson(entry.getKey(), keyType, registry);
            Object newValue = transferObjectForJson(entry.getValue(), valueType, registry);
            if (!(newKey instanceof String)) {
                if (newKey instanceof UUID) {
                    newKey = newKey.toString();
                }
                else {
                    newKey = JSON.toJSONString(newKey);
                }
            }
            newMap.put(newKey, newValue);
        }
        return newMap;
    }

    static List<Object> transferTupleForJson(TupleValue tupleValue, List<DataType> componentTypes,
            CodecRegistry registry)
            throws TypeNotSupported
    {
        List<Object> list = new ArrayList<>(componentTypes.size());
        for (int j = 0; j < componentTypes.size(); j++) {
            DataType dataType = componentTypes.get(j);
            TypeToken<?> eltClass = registry.codecFor(dataType).getJavaType();
            Object ele = tupleValue.get(j, eltClass);
            list.add(transferObjectForJson(ele, dataType, registry));
        }
        return list;
    }

    static Map<String, Object> transferUDTForJson(UDTValue udtValue, CodecRegistry registry)
            throws TypeNotSupported
    {
        Map<String, Object> newMap = new HashMap<>();
        int j = 0;
        for (UserType.Field f : udtValue.getType()) {
            DataType dataType = f.getType();
            TypeToken<?> eltClass = registry.codecFor(dataType).getJavaType();
            Object ele = udtValue.get(j, eltClass);
            newMap.put(f.getName(), transferObjectForJson(ele, dataType, registry));
            j++;
        }
        return newMap;
    }

    static Record buildRecord(Record record, Row rs, ColumnPlan[] plans, CodecRegistry registry,
            TaskPluginCollector taskPluginCollector)
    {
        try {
            for (int i = 0; i < plans.length; i++) {
                ColumnPlan plan = plans[i];
                try {
                    if (rs.isNull(i)) {
                        record.addColumn(new StringColumn());
                        continue;
                    }
                    switch (plan.typeName()) {
                        case ASCII, TEXT, VARCHAR -> record.addColumn(new StringColumn(rs.getString(i)));
                        case BLOB -> record.addColumn(new BytesColumn(Bytes.getArray(rs.getBytes(i))));
                        case BOOLEAN -> record.addColumn(new BoolColumn(rs.getBool(i)));
                        case SMALLINT -> record.addColumn(new LongColumn((int) rs.getShort(i)));
                        case TINYINT -> record.addColumn(new LongColumn((int) rs.getByte(i)));
                        case INT -> record.addColumn(new LongColumn(rs.getInt(i)));
                        case COUNTER, BIGINT -> record.addColumn(new LongColumn(rs.getLong(i)));
                        case VARINT -> record.addColumn(new LongColumn(rs.getVarint(i)));
                        case FLOAT -> record.addColumn(new DoubleColumn(rs.getFloat(i)));
                        case DOUBLE -> record.addColumn(new DoubleColumn(rs.getDouble(i)));
                        case DECIMAL -> record.addColumn(new DoubleColumn(rs.getDecimal(i)));
                        case DATE -> {
                            LocalDate d = rs.getDate(i);
                            record.addColumn(new DateColumn(
                                    java.sql.Date.valueOf(java.time.LocalDate.of(d.getYear(), d.getMonth(), d.getDay()))));
                        }
                        case TIME -> record.addColumn(new LongColumn(rs.getTime(i)));
                        case TIMESTAMP -> record.addColumn(new DateColumn(rs.getTimestamp(i)));
                        case UUID, TIMEUUID -> record.addColumn(new StringColumn(rs.getUUID(i).toString()));
                        case INET -> record.addColumn(new StringColumn(rs.getInet(i).getHostAddress()));
                        case DURATION -> record.addColumn(new StringColumn(rs.get(i, Duration.class).toString()));
                        case LIST -> {
                            List<?> l = rs.getList(i, plan.firstElementType());
                            record.addColumn(new StringColumn(toJSonString(l, plan.dataType(), registry)));
                        }
                        case MAP -> {
                            Map<?, ?> m = rs.getMap(i, plan.firstElementType(), plan.secondElementType());
                            record.addColumn(new StringColumn(toJSonString(m, plan.dataType(), registry)));
                        }
                        case SET -> {
                            Set<?> set = rs.getSet(i, plan.firstElementType());
                            record.addColumn(new StringColumn(toJSonString(set, plan.dataType(), registry)));
                        }
                        case TUPLE -> {
                            TupleValue t = rs.getTupleValue(i);
                            record.addColumn(new StringColumn(toJSonString(t, plan.dataType(), registry)));
                        }
                        case UDT -> {
                            UDTValue t = rs.getUDTValue(i);
                            record.addColumn(new StringColumn(toJSonString(t, plan.dataType(), registry)));
                        }
                        default -> throw AddaxException.asAddaxException(
                                CONFIG_ERROR,
                                "The column type is not supported. column name: " + plan.name()
                                        + ", column type: " + plan.dataType());
                    }
                }
                catch (TypeNotSupported t) {
                    throw AddaxException.asAddaxException(
                            CONFIG_ERROR,
                            "The column type is not supported. column name: " + plan.name()
                                    + ", column type: " + plan.dataType());
                }
            }
        }
        catch (AddaxException e) {
            throw e;
        }
        catch (Exception e) {
            taskPluginCollector.collectDirtyRecord(record, e);
            return null;
        }
        return record;
    }

    /** Splitjob. */
    public static List<Configuration> splitJob(int adviceNumber, Configuration jobConfig, Cluster cluster)
    {
        List<Configuration> splitConfigs = new ArrayList<>();
        if (adviceNumber <= 1) {
            splitConfigs.add(jobConfig.clone());
            return splitConfigs;
        }
        String where = jobConfig.getString(MyKey.WHERE);
        if (where != null && where.toLowerCase(Locale.ROOT).contains("token(")) {
            splitConfigs.add(jobConfig.clone());
            return splitConfigs;
        }
        String partitioner = cluster.getMetadata().getPartitioner();
        if (partitioner.endsWith("RandomPartitioner")) {
            BigDecimal minToken = BigDecimal.valueOf(-1);
            BigDecimal maxToken = new BigDecimal(new BigInteger("2").pow(127));
            BigDecimal step = maxToken.subtract(minToken)
                    .divide(BigDecimal.valueOf(adviceNumber), 2, RoundingMode.HALF_EVEN);
            for (int i = 0; i < adviceNumber; i++) {
                BigInteger l = minToken.add(step.multiply(BigDecimal.valueOf(i))).toBigInteger();
                BigInteger r = minToken.add(step.multiply(BigDecimal.valueOf(i + 1))).toBigInteger();
                if (i == adviceNumber - 1) {
                    r = maxToken.toBigInteger();
                }
                Configuration taskConfig = jobConfig.clone();
                taskConfig.set(MyKey.MIN_TOKEN, l.toString());
                taskConfig.set(MyKey.MAX_TOKEN, r.toString());
                splitConfigs.add(taskConfig);
            }
        }
        else if (partitioner.endsWith("Murmur3Partitioner")) {
            BigDecimal minToken = BigDecimal.valueOf(Long.MIN_VALUE);
            BigDecimal maxToken = BigDecimal.valueOf(Long.MAX_VALUE);
            BigDecimal step = maxToken.subtract(minToken)
                    .divide(BigDecimal.valueOf(adviceNumber), 2, RoundingMode.HALF_EVEN);
            for (int i = 0; i < adviceNumber; i++) {
                long l = minToken.add(step.multiply(BigDecimal.valueOf(i))).longValue();
                long r = minToken.add(step.multiply(BigDecimal.valueOf(i + 1))).longValue();
                if (i == adviceNumber - 1) {
                    r = maxToken.longValue();
                }
                Configuration taskConfig = jobConfig.clone();
                taskConfig.set(MyKey.MIN_TOKEN, String.valueOf(l));
                taskConfig.set(MyKey.MAX_TOKEN, String.valueOf(r));
                splitConfigs.add(taskConfig);
            }
        }
        else {
            splitConfigs.add(jobConfig.clone());
        }
        return splitConfigs;
    }

    /** Returns the querystring. */
    public static String getQueryString(Configuration taskConfig, Cluster cluster)
    {
        List<String> columnMeta = taskConfig.getList(MyKey.COLUMN, String.class);
        String keyspace = taskConfig.getString(MyKey.KEYSPACE);
        String table = taskConfig.getString(MyKey.TABLE);

        StringBuilder columns = new StringBuilder();
        for (String column : columnMeta) {
            if (columns.length() > 0) {
                columns.append(",");
            }
            columns.append(column);
        }

        StringBuilder where = new StringBuilder();
        String whereString = taskConfig.getString(MyKey.WHERE);
        if (whereString != null && !whereString.isEmpty()) {
            where.append(whereString);
        }
        String minToken = taskConfig.getString(MyKey.MIN_TOKEN);
        String maxToken = taskConfig.getString(MyKey.MAX_TOKEN);
        if (minToken != null || maxToken != null) {
            LOG.info("range: {}~{}", minToken, maxToken);
            List<ColumnMetadata> pks = cluster.getMetadata().getKeyspace(keyspace).getTable(table).getPartitionKey();
            StringBuilder sb = new StringBuilder();
            for (ColumnMetadata pk : pks) {
                if (sb.length() > 0) {
                    sb.append(",");
                }
                sb.append(pk.getName());
            }
            String s = sb.toString();
            if (minToken != null && !minToken.isEmpty()) {
                if (where.length() > 0) {
                    where.append(" AND ");
                }
                where.append("token(").append(s).append(")").append(" > ").append(minToken);
            }
            if (maxToken != null && !maxToken.isEmpty()) {
                if (where.length() > 0) {
                    where.append(" AND ");
                }
                where.append("token(").append(s).append(")").append(" <= ").append(maxToken);
            }
        }

        boolean allowFiltering = taskConfig.getBool(MyKey.ALLOW_FILTERING, false);

        StringBuilder select = new StringBuilder();
        select.append("SELECT ").append(columns).append(" FROM ").append(table);
        if (where.length() > 0) {
            select.append(" where ").append(where);
        }
        if (allowFiltering) {
            select.append(" ALLOW FILTERING");
        }
        select.append(";");
        return select.toString();
    }

    /** Checkconfig. */
    public static void checkConfig(Configuration jobConfig, Cluster cluster)
    {
        ensureStringExists(jobConfig, MyKey.HOST);
        ensureStringExists(jobConfig, MyKey.KEYSPACE);
        ensureStringExists(jobConfig, MyKey.TABLE);
        ensureExists(jobConfig, MyKey.COLUMN);

        String keyspace = jobConfig.getString(MyKey.KEYSPACE);
        if (cluster.getMetadata().getKeyspace(keyspace) == null) {
            throw AddaxException
                    .asAddaxException(
                            CONFIG_ERROR,
                            "The keyspace '" + keyspace + "' does not exist.");
        }
        String table = jobConfig.getString(MyKey.TABLE);
        TableMetadata tableMetadata = cluster.getMetadata().getKeyspace(keyspace).getTable(table);
        if (tableMetadata == null) {
            throw AddaxException
                    .asAddaxException(
                            CONFIG_ERROR,
                            "The table '" + table + "' does not exist.");
        }
        List<String> columns = jobConfig.getList(MyKey.COLUMN, String.class);
        if (columns == null || columns.isEmpty()) {
            throw AddaxException
                    .asAddaxException(
                            CONFIG_ERROR,
                            "The configuration item '" + MyKey.COLUMN + "' must not be empty.");
        }
        for (String name : columns) {
            if (name == null || name.isBlank()) {
                throw AddaxException
                        .asAddaxException(
                                CONFIG_ERROR,
                                "Each entry in '" + MyKey.COLUMN + "' must be a non-empty column name.");
            }
        }
    }

    static void ensureExists(Configuration jobConfig, String keyword)
    {
        if (jobConfig.get(keyword) == null) {
            throw AddaxException
                    .asAddaxException(
                            CONFIG_ERROR,
                            "The configuration item '" + keyword + "' is required.");
        }
    }

    static void ensureStringExists(Configuration jobConfig, String keyword)
    {
        ensureExists(jobConfig, keyword);
        if (jobConfig.getString(keyword).isBlank()) {
            throw AddaxException
                    .asAddaxException(
                            CONFIG_ERROR,
                            "The configuration item '" + keyword + "' must not be empty.");
        }
    }

    static class TypeNotSupported
            extends Exception {}
}
