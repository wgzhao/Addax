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

package com.wgzhao.addax.plugin.writer.starrockswriter.manager;

import com.google.common.base.Strings;
import com.wgzhao.addax.plugin.writer.starrockswriter.StarRocksWriterOptions;
import org.apache.commons.lang3.concurrent.BasicThreadFactory;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;

/** Star Rocks Writer Manager. */
public class StarRocksWriterManager
{

    private static final Logger LOG = LoggerFactory.getLogger(StarRocksWriterManager.class);

    private final StarRocksStreamLoadVisitor starrocksStreamLoadVisitor;
    private final StarRocksWriterOptions writerOptions;

    private final List<byte[]> buffer = new ArrayList<>();
    private final LinkedBlockingDeque<StarRocksFlushTuple> flushQueue;
    private int batchCount = 0;
    private long batchSize = 0;
    private volatile boolean closed = false;
    private volatile Throwable flushException;
    private volatile ScheduledExecutorService scheduler;
    private volatile ScheduledFuture<?> scheduledFuture;
    private Thread flushThread;

    /** Starrockswritermanager. */
    public StarRocksWriterManager(StarRocksWriterOptions writerOptions)
    {
        this.writerOptions = writerOptions;
        this.starrocksStreamLoadVisitor = new StarRocksStreamLoadVisitor(writerOptions);
        flushQueue = new LinkedBlockingDeque<>(writerOptions.getFlushQueueLength());
        this.startScheduler();
        this.startAsyncFlushing();
    }

    /** Startscheduler. */
    public void startScheduler()
    {
        if (closed || flushException != null) {
            return;
        }
        stopScheduler();
        BasicThreadFactory basicThreadFactory = BasicThreadFactory.builder().namingPattern("starrocks-interval-flush").daemon(true).build();
        this.scheduler = Executors.newScheduledThreadPool(1, basicThreadFactory);
        this.scheduledFuture = this.scheduler.schedule(() -> {
            synchronized (StarRocksWriterManager.this) {
                if (!closed && flushException == null) {
                    try {
                        String label = createBatchLabel();
                        LOG.info("StarRocks interval Sinking triggered: label[{}].", label);
                        if (batchCount == 0) {
                            startScheduler();
                        }
                        flush(label, false);
                    }
                    catch (Throwable e) {
                        flushException = e;
                    }
                }
            }
        }, writerOptions.getFlushInterval(), TimeUnit.MILLISECONDS);
    }

    /** Stopscheduler. */
    public void stopScheduler()
    {
        ScheduledFuture<?> future = this.scheduledFuture;
        if (future != null) {
            future.cancel(false);
        }
        ScheduledExecutorService executor = this.scheduler;
        if (executor != null) {
            executor.shutdown();
        }
    }

    /** Writerecord. */
    public final synchronized void writeRecord(String record)
            throws IOException
    {
        checkFlushException();
        try {
            byte[] bts = record.getBytes(StandardCharsets.UTF_8);
            buffer.add(bts);
            batchCount++;
            batchSize += bts.length;
            if (batchCount >= writerOptions.getBatchRows() || batchSize >= writerOptions.getBatchSize()) {
                String label = createBatchLabel();
                LOG.debug("StarRocks buffer Sinking triggered: rows[{}] label[{}].", batchCount, label);
                flush(label, false);
            }
        }
        catch (Exception e) {
            throw new IOException("Writing records to StarRocks failed.", e);
        }
    }

    /** Flush. */
    public synchronized void flush(String label, boolean waitUtilDone)
            throws Exception
    {
        checkFlushException();
        if (batchCount == 0) {
            if (waitUtilDone) {
                waitAsyncFlushingDone();
            }
            return;
        }
        StarRocksFlushTuple tuple = new StarRocksFlushTuple(label, batchSize, new ArrayList<>(buffer));
        // Poll with timeout so a dead flush worker cannot block callers holding this monitor.
        while (!flushQueue.offer(tuple, 100, TimeUnit.MILLISECONDS)) {
            checkFlushException();
            if (flushThread != null && !flushThread.isAlive()) {
                failIfFlushThreadDead();
                checkFlushException();
                return;
            }
        }
        if (waitUtilDone) {
            // wait the last flush
            waitAsyncFlushingDone();
        }
        buffer.clear();
        batchCount = 0;
        batchSize = 0;
    }

    /** Close. */
    public synchronized void close()
    {
        if (!closed) {
            closed = true;
            stopScheduler();
            try {
                if (flushException == null) {
                    String label = createBatchLabel();
                    if (batchCount > 0) {
                        LOG.debug("StarRocks Sink is about to close: label[{}].", label);
                    }
                    flush(label, true);
                }
            }
            catch (Exception e) {
                if (flushException == null) {
                    flushException = e;
                }
                throw new RuntimeException("Writing records to StarRocks failed.", flushException);
            }
            finally {
                drainQueue();
                if (flushThread != null) {
                    flushThread.interrupt();
                }
            }
        }
        checkFlushException();
    }

    /**
     * Stops background workers without flushing remaining buffered records.
     * Intentionally unsynchronized so task destruction can interrupt a blocked caller.
     */
    public void abort()
    {
        closed = true;
        stopScheduler();
        drainQueue();
        if (flushThread != null) {
            flushThread.interrupt();
        }
    }

    private void drainQueue()
    {
        StarRocksFlushTuple item;
        while ((item = flushQueue.poll()) != null) {
            if (item.getLatch() != null) {
                item.getLatch().countDown();
            }
        }
    }

    /** Createbatchlabel. */
    public String createBatchLabel()
    {
        return UUID.randomUUID().toString();
    }

    private void startAsyncFlushing()
    {
        // start flush thread
        flushThread = new Thread(() -> {
            try {
                while (!Thread.currentThread().isInterrupted()) {
                    try {
                        if (!asyncFlush()) {
                            return;
                        }
                    }
                    catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        if (!closed && flushException == null) {
                            flushException = e;
                        }
                        return;
                    }
                    catch (Throwable e) {
                        flushException = e;
                        // Stop immediately so queued batches after a failed batch are not loaded.
                        return;
                    }
                }
            }
            finally {
                drainQueue();
            }
        });
        flushThread.setDaemon(true);
        flushThread.start();
    }

    private void waitAsyncFlushingDone()
            throws InterruptedException
    {
        // enqueue a barrier and block until it is consumed: due to FIFO ordering,
        // all real batches enqueued before the barrier have been stream-loaded
        CountDownLatch latch = new CountDownLatch(1);
        StarRocksFlushTuple barrier = new StarRocksFlushTuple("", 0L, null, latch);
        while (!flushQueue.offer(barrier, 100, TimeUnit.MILLISECONDS)) {
            checkFlushException();
            if (flushThread != null && !flushThread.isAlive()) {
                failIfFlushThreadDead();
                checkFlushException();
                return;
            }
        }
        while (!latch.await(100, TimeUnit.MILLISECONDS)) {
            checkFlushException();
            if (flushThread != null && !flushThread.isAlive()) {
                failIfFlushThreadDead();
                break;
            }
        }
        checkFlushException();
    }

    private boolean asyncFlush()
            throws Exception
    {
        StarRocksFlushTuple flushData = flushQueue.take();
        if (Strings.isNullOrEmpty(flushData.getLabel())) {
            // barrier reached, signal the waiting thread that all prior batches are done
            if (flushData.getLatch() != null) {
                flushData.getLatch().countDown();
            }
            return !closed;
        }
        if (flushException != null) {
            return false;
        }
        stopScheduler();
        for (int i = 0; i <= writerOptions.getMaxRetries(); i++) {
            if (Thread.currentThread().isInterrupted()) {
                throw new InterruptedException("StarRocks flush thread interrupted before stream load.");
            }
            try {
                // flush to StarRocks with a stream load
                starrocksStreamLoadVisitor.doStreamLoad(flushData);
                LOG.info("Async stream load finished: label[{}].", flushData.getLabel());
                startScheduler();
                break;
            }
            catch (Exception e) {
                if (Thread.currentThread().isInterrupted()) {
                    throw new InterruptedException("StarRocks flush thread interrupted during stream load.");
                }
                LOG.warn("Failed to flush batch data to StarRocks, retry times = {}", i, e);
                if (i >= writerOptions.getMaxRetries()) {
                    throw new IOException(e);
                }
                if (e instanceof StarRocksStreamLoadFailedException && ((StarRocksStreamLoadFailedException) e).needReCreateLabel()) {
                    String newLabel = createBatchLabel();
                    LOG.warn("Batch label changed from [{}] to [{}]", flushData.getLabel(), newLabel);
                    flushData.setLabel(newLabel);
                }
                try {
                    TimeUnit.SECONDS.sleep(Math.min(i + 1, 10));
                }
                catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    throw new IOException("Unable to flush, interrupted while doing another attempt", e);
                }
            }
        }
        return true;
    }

    private void failIfFlushThreadDead()
    {
        if (flushThread != null && !flushThread.isAlive() && flushException == null) {
            flushException = new IOException("StarRocks flush thread terminated unexpectedly.");
        }
    }

    private void checkFlushException()
    {
        if (flushException != null) {
            throw new RuntimeException("Writing records to StarRocks failed.", flushException);
        }
    }
}
