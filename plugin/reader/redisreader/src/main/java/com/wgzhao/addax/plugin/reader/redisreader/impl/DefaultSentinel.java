/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.wgzhao.addax.plugin.reader.redisreader.impl;

import com.moilioncircle.redis.replicator.Configuration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPubSub;
import redis.clients.jedis.exceptions.JedisException;

import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.moilioncircle.redis.replicator.util.Concurrents.terminateQuietly;
import static com.moilioncircle.redis.replicator.util.Strings.isEquals;
import static java.lang.Integer.parseInt;
import static java.util.concurrent.Executors.newSingleThreadScheduledExecutor;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;

/** Default Sentinel. */
public class DefaultSentinel
        implements Sentinel
{

    protected static final Logger logger = LoggerFactory.getLogger(DefaultSentinel.class);

    protected volatile Jedis jedis;
    private volatile PubSub pubSub;
    protected final String masterName;
    protected final List<HostAndPort> hosts;
    protected final Configuration configuration;
    protected final String channel = "+switch-master";
    protected final AtomicBoolean running = new AtomicBoolean(true);
    private final AtomicBoolean closed = new AtomicBoolean(false);
    protected final List<SentinelListener> listeners = new CopyOnWriteArrayList<>();
    protected final ScheduledExecutorService schedule = newSingleThreadScheduledExecutor();

    /** Defaultsentinel. */
    public DefaultSentinel(List<HostAndPort> hosts, String masterName, Configuration configuration)
    {
        this.hosts = hosts;
        this.masterName = masterName;
        this.configuration = configuration;
    }

    @Override
    public void open()
    {
        await(schedule.scheduleWithFixedDelay(this::pulse, 0, 10, SECONDS));
    }

    @Override
    public void close()
    {
        running.set(false);
        PubSub currentPubSub = this.pubSub;
        if (currentPubSub != null && currentPubSub.isSubscribed()) {
            try {
                currentPubSub.unsubscribe(channel);
            }
            catch (Exception e) {
                logger.debug("Error while unsubscribing sentinel channel: {}", e.getMessage());
            }
        }
        Jedis currentJedis = this.jedis;
        if (currentJedis != null) {
            try {
                currentJedis.close();
            }
            catch (Exception e) {
                logger.debug("Error while closing sentinel Jedis connection: {}", e.getMessage());
            }
        }
        terminateQuietly(schedule, 0, MILLISECONDS);
        doCloseListener();
    }

    @Override
    public boolean addSentinelListener(SentinelListener listener)
    {
        return this.listeners.add(listener);
    }

    @Override
    public boolean removeSentinelListener(SentinelListener listener)
    {
        return this.listeners.remove(listener);
    }

    protected void doCloseListener()
    {
        if (!closed.compareAndSet(false, true) || listeners.isEmpty()) {
            return;
        }
        for (SentinelListener listener : listeners) {
            listener.onClose(this);
        }
    }

    protected void doSwitchListener(HostAndPort host)
    {
        if (listeners.isEmpty()) {
            return;
        }
        for (SentinelListener listener : listeners) {
            listener.onSwitch(this, host);
        }
    }

    protected void pulse()
    {
        int connTimeout = configuration.getConnectionTimeout();
        int readTimeout = configuration.getReadTimeout();
        for (HostAndPort sentinel : hosts) {
            if (!this.running.get()) {
                return;
            }
            try (final Jedis currentJedis = new Jedis(sentinel.getHost(), sentinel.getPort(), connTimeout, readTimeout)) {
                List<String> list = currentJedis.sentinelGetMasterAddrByName(masterName);
                if (list == null || list.size() != 2) {
                    throw new JedisException("host: " + list);
                }
                String host = list.get(0);
                int port = Integer.parseInt(list.get(1));
                doSwitchListener(new HostAndPort(host, port));
                this.jedis = currentJedis;
                PubSub subscriber = new PubSub();
                this.pubSub = subscriber;
                logger.info("subscribe sentinel {}", sentinel);
                currentJedis.subscribe(subscriber, this.channel);
            }
            catch (Throwable cause) {
                if (this.running.get()) {
                    logger.warn("suspend sentinel {}, cause: {}", sentinel, cause.getMessage());
                }
            }
            finally {
                this.jedis = null;
                this.pubSub = null;
            }
        }
    }

    protected class PubSub
            extends JedisPubSub
    {

        @Override
        public void onUnsubscribe(String channel, int channels)
        {
            running.set(false);
            doCloseListener();
        }

        @Override
        public void onMessage(String channel, String response)
        {
            try {
                final String[] messages = response.split(" ");
                if (messages.length < 5) {
                    logger.error("failed to handle, response: {}", response);
                    return;
                }
                String prev = masterName;
                String next = messages[0];
                if (!isEquals(prev, next)) {
                    logger.error("failed to match master, prev: {}, next: {}", prev, next);
                    return;
                }

                final String host = messages[3];
                final int port = parseInt(messages[4]);
                doSwitchListener(new HostAndPort(host, port));
            }
            catch (Throwable cause) {
                logger.error("failed to subscribe: {}, cause: {}", response, cause);
            }
        }
    }

    protected void await(Future<?> future)
    {
        try {
            future.get();
        }
        catch (ExecutionException e) {
            throw new RuntimeException(e);
        }
        catch (CancellationException ignored) {
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}