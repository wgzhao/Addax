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

package com.wgzhao.addax.plugin.reader.redisreader;

import com.moilioncircle.redis.replicator.FileType;
import com.moilioncircle.redis.replicator.RedisReplicator;
import com.moilioncircle.redis.replicator.Replicator;
import com.moilioncircle.redis.replicator.event.PostRdbSyncEvent;
import com.moilioncircle.redis.replicator.event.PreRdbSyncEvent;
import com.moilioncircle.redis.replicator.io.RawByteListener;
import com.moilioncircle.redis.replicator.rdb.datatype.KeyStringValueString;
import com.moilioncircle.redis.replicator.rdb.skip.SkipRdbVisitor;
import com.wgzhao.addax.core.element.BytesColumn;
import com.wgzhao.addax.core.element.LongColumn;
import com.wgzhao.addax.core.element.Record;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.plugin.RecordSender;
import com.wgzhao.addax.core.spi.Reader;
import com.wgzhao.addax.core.util.Configuration;
import com.wgzhao.addax.plugin.reader.redisreader.impl.SentinelReplicator;
import org.apache.hc.client5.http.fluent.Request;
import org.apache.hc.core5.util.Timeout;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.HostAndPort;

import java.io.BufferedOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;

import static com.wgzhao.addax.core.spi.ErrorCode.ILLEGAL_VALUE;
import static com.wgzhao.addax.core.spi.ErrorCode.REQUIRED_VALUE;
import static com.wgzhao.addax.core.spi.ErrorCode.RUNTIME_ERROR;

/** Redis Reader. */
public class RedisReader
        extends Reader
{
    private static final int DEFAULT_REDIS_PORT = 6379;

    /** Job. */
    public static class Job
            extends Reader.Job
    {
        private Configuration conf;
        private List<String> uris;

        @Override
        public void init()
        {
            this.conf = getPluginJobConf();
            validateParam();
        }

        private void validateParam()
        {
            Configuration conConf = conf.getConfiguration(RedisKey.CONNECTION);
            if (conConf == null) {
                throw AddaxException.asAddaxException(REQUIRED_VALUE, "connection is required");
            }
            uris = conConf.getList(RedisKey.URI, String.class);
            if (uris == null || uris.isEmpty()) {
                throw AddaxException.asAddaxException(REQUIRED_VALUE, "connection.uri is required and must not be empty");
            }
            String mode = conConf.getString(RedisKey.MODE, "standalone");
            for (String uri : uris) {
                if (uri == null || uri.isBlank()) {
                    throw AddaxException.asAddaxException(REQUIRED_VALUE, "uri is null or empty");
                }
                if (!(uri.startsWith("tcp") || uri.startsWith("file") || uri.startsWith("http") || uri.startsWith("https"))) {
                    throw AddaxException.asAddaxException(ILLEGAL_VALUE, "uri must start with tcp, file, http or https");
                }
                if ("sentinel".equalsIgnoreCase(mode) && uri.startsWith("tcp")) {
                    conConf.getNecessaryValue(RedisKey.MASTER_NAME, REQUIRED_VALUE);
                }
            }
        }

        @Override
        public void destroy()
        {

        }

        @Override
        public List<Configuration> split(int adviceNumber)
        {
            List<Configuration> configurations = new ArrayList<>(uris.size());
            for (String uri : uris) {
                Configuration clone = conf.clone();
                Configuration conConf = clone.getConfiguration(RedisKey.CONNECTION);
                conConf.set(RedisKey.URI, uri);
                clone.set(RedisKey.CONNECTION, conConf);
                configurations.add(clone);
            }
            return configurations;
        }
    }

    /** Task. */
    public static class Task
            extends Reader.Task
    {

        private static final Logger LOG = LoggerFactory.getLogger(Task.class);

        private final List<Pattern> includePatterns = new ArrayList<>();

        private final List<Pattern> excludePatterns = new ArrayList<>();

        private final Set<Integer> includeDB = new HashSet<>();

        @Override
        public void startRead(RecordSender recordSender)
        {
            Configuration pluginJobConf = getPluginJobConf();
            Configuration connection = pluginJobConf.getConfiguration(RedisKey.CONNECTION);
            File file = null;
            boolean deleteTempFile = false;
            try {
                String uri = connection.getString(RedisKey.URI);
                String mode = connection.getString(RedisKey.MODE, "standalone");
                String masterName = connection.getString(RedisKey.MASTER_NAME, null);
                if (uri.startsWith("http") || uri.startsWith("https")) {
                    file = Files.createTempFile("addax-redis-", ".rdb").toFile();
                    deleteTempFile = true;
                    Request.get(uri)
                            .connectTimeout(Timeout.ofSeconds(30))
                            .responseTimeout(Timeout.ofMinutes(5))
                            .execute()
                            .saveContent(file);
                }
                else if (uri.startsWith("tcp")) {
                    file = Files.createTempFile("addax-redis-", ".rdb").toFile();
                    deleteTempFile = true;
                    this.dump(uriToHosts(uri), mode, connection.getString(RedisKey.AUTH), masterName, file);
                }
                else {
                    // Read local RDB files directly instead of copying potentially multi-GB files
                    file = Paths.get(new URI(uri)).toFile();
                }

                LOG.info("loading {}", file.getAbsolutePath());
                RedisReplicator r = new RedisReplicator(file, FileType.RDB,
                        com.moilioncircle.redis.replicator.Configuration.defaultSetting());
                try {
                    r.addEventListener((replicator, event) -> {
                        if (event instanceof KeyStringValueString dkv) {
                            long dbNumber = dkv.getDb().getDbNumber();
                            int rdbType = dkv.getValueRdbType();
                            byte[] key = dkv.getKey();
                            byte[] value = dkv.getValue();
                            long expire = dkv.getExpiredMs() == null ? 0 : dkv.getExpiredMs();

                            if (Task.this.matchDB((int) dbNumber) && Task.this.matchKey(key)) {
                                Record record = recordSender.createRecord();
                                record.addColumn(new LongColumn(dbNumber));
                                record.addColumn(new LongColumn(rdbType));
                                record.addColumn(new LongColumn(expire));
                                record.addColumn(new BytesColumn(key));
                                record.addColumn(new BytesColumn(value));
                                recordSender.sendToWriter(record);
                            }
                        }
                        else {
                            LOG.debug("Skipping unsupported RDB event type: {}", event.getClass().getSimpleName());
                        }
                    });
                    r.open();
                }
                finally {
                    try {
                        r.close();
                    }
                    catch (IOException e) {
                        LOG.warn("Failed to close RedisReplicator: {}", e.getMessage(), e);
                    }
                }
            }
            catch (AddaxException e) {
                throw e;
            }
            catch (Exception e) {
                throw AddaxException.asAddaxException(RUNTIME_ERROR, e.getMessage(), e);
            }
            finally {
                if (deleteTempFile && file != null) {
                    try {
                        Files.deleteIfExists(file.toPath());
                    }
                    catch (IOException e) {
                        LOG.warn("Failed to delete temporary RDB file {}: {}", file.getAbsolutePath(), e.getMessage());
                    }
                }
            }
        }

        @Override
        public void init()
        {
            Configuration pluginJobConf = this.getPluginJobConf();
            List<Object> include = pluginJobConf.getList(RedisKey.INCLUDE);
            List<Object> exclude = pluginJobConf.getList(RedisKey.EXCLUDE);
            List<Object> db = pluginJobConf.getList(RedisKey.DB);
            if (include != null) {
                for (Object reg : include) {
                    includePatterns.add(Pattern.compile(reg.toString()));
                }
            }

            if (exclude != null) {
                for (Object reg : exclude) {
                    excludePatterns.add(Pattern.compile(reg.toString()));
                }
            }

            if (db != null) {
                for (Object num : db) {
                    includeDB.add(Integer.parseInt(String.valueOf(num)));
                }
            }
        }

        @Override
        public void destroy()
        {
        }

        private boolean matchKey(byte[] bytes)
        {
            if (includePatterns.isEmpty() && excludePatterns.isEmpty()) {
                return true;
            }

            String key = new String(bytes, StandardCharsets.UTF_8);

            // Exclude takes precedence over include, and exclude-only keeps non-excluded keys
            for (Pattern pattern : excludePatterns) {
                if (pattern.matcher(key).find()) {
                    return false;
                }
            }

            if (includePatterns.isEmpty()) {
                return true;
            }

            for (Pattern pattern : includePatterns) {
                if (pattern.matcher(key).find()) {
                    return true;
                }
            }

            return false;
        }

        private boolean matchDB(int db)
        {
            return this.includeDB.isEmpty() || this.includeDB.contains(db);
        }

        /**
         * Download remote RDB snapshot from Redis.
         *
         * @param hosts list of {@link HostAndPort}
         * @param mode redis running mode (standalone or sentinel)
         * @param auth auth password or user:password
         * @param masterName master name for sentinel mode
         * @param outFile file which dump writes to
         * @throws IOException if dump fails
         */
        private void dump(List<HostAndPort> hosts, String mode, String auth, String masterName, File outFile)
                throws IOException
        {
            LOG.info("mode = {}", mode);
            com.moilioncircle.redis.replicator.Configuration conf =
                    com.moilioncircle.redis.replicator.Configuration.defaultSetting();
            if (auth != null && !auth.isEmpty()) {
                if (auth.contains(":")) {
                    String[] auths = auth.split(":", 2);
                    if (!auths[0].isEmpty()) {
                        conf.setAuthUser(auths[0]);
                    }
                    if (auths.length > 1 && !auths[1].isEmpty()) {
                        conf.setAuthPassword(auths[1]);
                    }
                }
                else {
                    conf.setAuthPassword(auth);
                }
            }

            Replicator replicator;
            if ("sentinel".equalsIgnoreCase(mode)) {
                replicator = new SentinelReplicator(hosts, masterName, conf);
            }
            else {
                replicator = new RedisReplicator(hosts.get(0).getHost(), hosts.get(0).getPort(), conf);
            }

            try (OutputStream out = new BufferedOutputStream(Files.newOutputStream(outFile.toPath()))) {
                RawByteListener rawByteListener = rawBytes -> {
                    try {
                        out.write(rawBytes);
                    }
                    catch (IOException e) {
                        throw new RuntimeException(e.getMessage(), e);
                    }
                };
                replicator.setRdbVisitor(new SkipRdbVisitor(replicator));
                replicator.addEventListener((innerReplicator, event) -> {
                    if (event instanceof PreRdbSyncEvent) {
                        innerReplicator.addRawByteListener(rawByteListener);
                    }

                    if (event instanceof PostRdbSyncEvent) {
                        innerReplicator.removeRawByteListener(rawByteListener);
                        try {
                            out.flush();
                            // Close outer replicator so SentinelReplicator shuts down instead of hanging
                            replicator.close();
                        }
                        catch (IOException e) {
                            LOG.warn(e.getMessage(), e);
                        }
                    }
                });
                replicator.open();
            }
            finally {
                try {
                    replicator.close();
                }
                catch (IOException e) {
                    LOG.warn("Failed to close replicator: {}", e.getMessage(), e);
                }
            }
        }

        private List<HostAndPort> uriToHosts(String uris)
        {
            List<HostAndPort> result = new ArrayList<>();
            try {
                for (String rawUri : uris.split(",")) {
                    String trimmed = rawUri.trim();
                    if (trimmed.isEmpty()) {
                        continue;
                    }
                    URI u = new URI(trimmed);
                    if (u.getHost() == null) {
                        throw AddaxException.asAddaxException(ILLEGAL_VALUE, "Invalid Redis URI (missing host): " + trimmed);
                    }
                    int port = u.getPort() > 0 ? u.getPort() : DEFAULT_REDIS_PORT;
                    result.add(new HostAndPort(u.getHost(), port));
                }
            }
            catch (URISyntaxException e) {
                throw AddaxException.asAddaxException(ILLEGAL_VALUE, "Invalid Redis URI: " + uris, e);
            }
            if (result.isEmpty()) {
                throw AddaxException.asAddaxException(ILLEGAL_VALUE, "No valid Redis hosts in URI: " + uris);
            }
            return result;
        }
    }
}
