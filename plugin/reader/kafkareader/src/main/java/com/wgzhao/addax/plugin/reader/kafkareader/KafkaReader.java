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

package com.wgzhao.addax.plugin.reader.kafkareader;

import com.alibaba.fastjson2.JSONException;
import com.alibaba.fastjson2.JSONObject;
import com.wgzhao.addax.core.element.BoolColumn;
import com.wgzhao.addax.core.element.Column;
import com.wgzhao.addax.core.element.DateColumn;
import com.wgzhao.addax.core.element.DoubleColumn;
import com.wgzhao.addax.core.element.LongColumn;
import com.wgzhao.addax.core.element.Record;
import com.wgzhao.addax.core.element.StringColumn;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.plugin.RecordSender;
import com.wgzhao.addax.core.spi.Reader;
import com.wgzhao.addax.core.util.Configuration;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.time.Duration;
import java.util.Collections;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.Properties;

import static com.wgzhao.addax.core.spi.ErrorCode.CONFIG_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.ILLEGAL_VALUE;
import static com.wgzhao.addax.core.spi.ErrorCode.REQUIRED_VALUE;

/** Kafka Reader. */
public class KafkaReader
        extends Reader
{
    /** Job. */
    public static class Job
            extends Reader.Job
    {
        private Configuration conf = null;

        @Override
        public void init()
        {
            this.conf = getPluginJobConf();
            conf.getNecessaryValue(KafkaKey.BROKER_LIST, REQUIRED_VALUE);
            conf.getNecessaryValue(KafkaKey.TOPIC, REQUIRED_VALUE);
            List<String> columns = conf.getList(KafkaKey.COLUMN, String.class);
            if (columns == null || columns.isEmpty()) {
                throw AddaxException.asAddaxException(REQUIRED_VALUE,
                        "The parameter [" + KafkaKey.COLUMN + "] is required and must not be empty");
            }
            Long maxMessages = conf.getLong(KafkaKey.MAX_MESSAGE_NUMBER);
            if (maxMessages != null && maxMessages <= 0) {
                throw AddaxException.asAddaxException(ILLEGAL_VALUE,
                        "The parameter [" + KafkaKey.MAX_MESSAGE_NUMBER + "] must be greater than 0, got: " + maxMessages);
            }
        }

        @Override
        public void destroy()
        {

        }

        @Override
        public List<Configuration> split(int adviceNumber)
        {
            // only one split
            return Collections.singletonList(conf.clone());
        }
    }

    /** Task. */
    public static class Task
            extends Reader.Task
    {
        private static final Logger logger = LoggerFactory.getLogger(Task.class);
        private static final String GROUP_ID = "addax-kafka-grp";
        private static final String CLIENT_ID = "addax-kafka-reader";

        private KafkaConsumer<String, Object> kafkaConsumer;
        private List<String> columns;
        private boolean readAllColumns;
        private String missKeyValue;
        private long maxMessageNumber;

        @Override
        public void init()
        {
            Configuration configuration = getPluginJobConf();
            Properties properties = new Properties();
            String brokerList = configuration.getString(KafkaKey.BROKER_LIST);
            String topic = configuration.getString(KafkaKey.TOPIC);
            this.columns = configuration.getList(KafkaKey.COLUMN, String.class);
            this.readAllColumns = this.columns.size() == 1 && "*".equals(this.columns.get(0));
            this.missKeyValue = configuration.getString(KafkaKey.MISSING_KEY_VALUE, null);
            this.maxMessageNumber = configuration.getLong(KafkaKey.MAX_MESSAGE_NUMBER, Long.MAX_VALUE);
            properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokerList);
            properties.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID + "-" + RandomStringUtils.insecure().nextAlphanumeric(5));
            properties.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
            properties.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
            properties.put(ConsumerConfig.CLIENT_ID_CONFIG, CLIENT_ID);
            Map<String, Object> custConf = configuration.getMap(KafkaKey.PROPERTIES);
            if (custConf != null && !custConf.isEmpty()) {
                properties.putAll(custConf);
            }
            this.kafkaConsumer = new KafkaConsumer<>(properties);
            this.kafkaConsumer.subscribe(Collections.singletonList(topic));
        }

        @Override
        public void destroy()
        {
            if (this.kafkaConsumer != null) {
                this.kafkaConsumer.close();
            }
        }

        @Override
        public void startRead(RecordSender recordSender)
        {
            while (maxMessageNumber > 0) {
                ConsumerRecords<String, Object> items = kafkaConsumer.poll(Duration.ofSeconds(2));
                if (items.isEmpty()) {
                    continue;
                }
                sendData(items, recordSender);
                recordSender.flush();
            }
        }

        private Column guessColumnType(Object obj)
        {
            if (obj == null) {
                return new StringColumn();
            }
            if (obj instanceof Boolean b) {
                return new BoolColumn(b);
            }
            if (obj instanceof Byte || obj instanceof Short || obj instanceof Integer || obj instanceof Long) {
                return new LongColumn(((Number) obj).longValue());
            }
            if (obj instanceof BigInteger bi) {
                return new LongColumn(bi);
            }
            if (obj instanceof BigDecimal bd) {
                return new DoubleColumn(bd);
            }
            if (obj instanceof Double || obj instanceof Float) {
                return new DoubleColumn(((Number) obj).doubleValue());
            }
            if (obj instanceof Date d) {
                return new DateColumn(d);
            }
            return new StringColumn(obj.toString());
        }

        private void sendData(ConsumerRecords<String, Object> items, RecordSender recordSender)
        {
            for (ConsumerRecord<String, Object> item : items) {
                if (maxMessageNumber <= 0) {
                    break;
                }
                maxMessageNumber--;
                Record record = recordSender.createRecord();
                logger.debug("topic = {}, partition = {}, offset = {}, key = {}, value = {}",
                        item.topic(), item.partition(), item.offset(),
                        item.key(), item.value());
                Object rawValue = item.value();
                if (rawValue == null) {
                    getTaskPluginCollector().collectDirtyRecord(record,
                            "Kafka record value is null at partition " + item.partition() + ", offset " + item.offset());
                    continue;
                }
                final JSONObject jsonObject;
                try {
                    jsonObject = JSONObject.parseObject(rawValue.toString());
                }
                catch (JSONException e) {
                    getTaskPluginCollector().collectDirtyRecord(record, e,
                            "Failed to parse Kafka record as JSON at partition " + item.partition() + ", offset " + item.offset());
                    continue;
                }
                if (jsonObject == null) {
                    getTaskPluginCollector().collectDirtyRecord(record,
                            "Kafka record parsed to null JSON object at partition " + item.partition() + ", offset " + item.offset());
                    continue;
                }
                if (this.readAllColumns) {
                    // assume all json value types are strings when reading wildcard columns
                    for (String key : jsonObject.keySet()) {
                        record.addColumn(new StringColumn(jsonObject.getString(key)));
                    }
                }
                else {
                    for (String col : columns) {
                        if (!jsonObject.containsKey(col)) {
                            if (this.missKeyValue == null) {
                                throw AddaxException.asAddaxException(CONFIG_ERROR,
                                        "The column " + col + " not exists");
                            }
                            record.addColumn(new StringColumn(this.missKeyValue));
                        }
                        else {
                            record.addColumn(guessColumnType(jsonObject.get(col)));
                        }
                    }
                }
                recordSender.sendToWriter(record);
            }
        }
    }
}
