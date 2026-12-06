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

import com.datastax.driver.core.Cluster;
import com.datastax.driver.core.CodecRegistry;
import com.datastax.driver.core.ColumnDefinitions;
import com.datastax.driver.core.ConsistencyLevel;
import com.datastax.driver.core.ResultSet;
import com.datastax.driver.core.Row;
import com.datastax.driver.core.Session;
import com.datastax.driver.core.SimpleStatement;
import com.wgzhao.addax.core.element.Record;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.plugin.RecordSender;
import com.wgzhao.addax.core.spi.Reader;
import com.wgzhao.addax.core.util.Configuration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.List;
import java.util.Locale;

import static com.wgzhao.addax.core.spi.ErrorCode.CONFIG_ERROR;

/** Cassandra Reader. */
public class CassandraReader
        extends Reader
{
    private static final Logger LOG = LoggerFactory.getLogger(CassandraReader.class);
    private static final int DEFAULT_PORT = 9042;

    static Cluster buildCluster(Configuration config)
    {
        CassandraReaderHelper.ensureStringExists(config, MyKey.HOST);
        String username = config.getString(MyKey.USERNAME);
        String password = config.getString(MyKey.PASSWORD);
        String hosts = config.getString(MyKey.HOST);
        int port = config.getInt(MyKey.PORT, DEFAULT_PORT);
        boolean useSSL = config.getBool(MyKey.USE_SSL, false);

        String[] contactPoints = Arrays.stream(hosts.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toArray(String[]::new);
        if (contactPoints.length == 0) {
            throw AddaxException.asAddaxException(CONFIG_ERROR,
                    "The configuration item '" + MyKey.HOST + "' must contain at least one host.");
        }

        Cluster.Builder clusterBuilder = Cluster.builder()
                .withPort(port)
                .addContactPoints(contactPoints);
        if (username != null && !username.isEmpty()) {
            clusterBuilder.withCredentials(username, password);
        }
        if (useSSL) {
            clusterBuilder.withSSL();
        }
        return clusterBuilder.build();
    }

    /** Job. */
    public static class Job
            extends Reader.Job
    {

        private Configuration jobConfig = null;
        private Cluster cluster = null;

        @Override
        public void init()
        {
            this.jobConfig = super.getPluginJobConf();
            this.cluster = buildCluster(this.jobConfig);
            try {
                CassandraReaderHelper.checkConfig(jobConfig, cluster);
            }
            catch (RuntimeException e) {
                destroy();
                throw e;
            }
        }

        @Override
        public void destroy()
        {
            if (this.cluster != null) {
                this.cluster.close();
                this.cluster = null;
            }
        }

        @Override
        public List<Configuration> split(int adviceNumber)
        {
            return CassandraReaderHelper.splitJob(adviceNumber, jobConfig, cluster);
        }
    }

    /** Task. */
    public static class Task
            extends Reader.Task
    {
        private Cluster cluster = null;
        private Session session = null;
        private String queryString = null;
        private ConsistencyLevel consistencyLevel;

        @Override
        public void init()
        {
            Configuration taskConfig = super.getPluginJobConf();
            String keyspace = taskConfig.getString(MyKey.KEYSPACE);

            this.cluster = buildCluster(taskConfig);
            try {
                this.session = this.cluster.connect(keyspace);
                String cl = taskConfig.getString(MyKey.CONSISTENCY_LEVEL);
                if (cl != null && !cl.isEmpty()) {
                    try {
                        this.consistencyLevel = ConsistencyLevel.valueOf(cl.trim().toUpperCase(Locale.ROOT));
                    }
                    catch (IllegalArgumentException e) {
                        throw AddaxException.asAddaxException(CONFIG_ERROR,
                                "Invalid consistencyLevel '" + cl + "'", e);
                    }
                }
                else {
                    this.consistencyLevel = ConsistencyLevel.LOCAL_QUORUM;
                }

                this.queryString = CassandraReaderHelper.getQueryString(taskConfig, this.cluster);
                LOG.info("query = {}", this.queryString);
            }
            catch (RuntimeException e) {
                destroy();
                throw e;
            }
        }

        @Override
        public void startRead(RecordSender recordSender)
        {
            ResultSet r = session.execute(new SimpleStatement(queryString).setConsistencyLevel(consistencyLevel));
            ColumnDefinitions metaData = r.getColumnDefinitions();
            CodecRegistry codecRegistry = this.cluster.getConfiguration().getCodecRegistry();
            CassandraReaderHelper.ColumnPlan[] plans = CassandraReaderHelper.buildColumnPlans(metaData, codecRegistry);
            for (Row row : r) {
                Record record = recordSender.createRecord();
                record = CassandraReaderHelper.buildRecord(record, row, plans, codecRegistry,
                        super.getTaskPluginCollector());
                if (record != null) {
                    recordSender.sendToWriter(record);
                }
            }
        }

        @Override
        public void destroy()
        {
            if (this.session != null) {
                this.session.close();
                this.session = null;
            }
            if (this.cluster != null) {
                this.cluster.close();
                this.cluster = null;
            }
        }
    }
}
