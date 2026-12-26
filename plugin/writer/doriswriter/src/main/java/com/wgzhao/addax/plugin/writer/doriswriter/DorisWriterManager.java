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

import com.google.common.base.Strings;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.spi.ErrorCode;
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
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/** Doris Writer Manager. */
public class DorisWriterManager {

    private static final Logger LOG = LoggerFactory.getLogger(DorisWriterManager.class);

    private final DorisStreamLoadObserver visitor;
    private final DorisKey options;
    private final int taskId;
    private final AtomicLong labelSequence = new AtomicLong();
    private final List<byte[]> buffer = new ArrayList<> ();
    private final LinkedBlockingDeque< WriterTuple > flushQueue;
    private final ScheduledExecutorService scheduler;
    private int batchCount = 0;
    private long batchBytes = 0;
    private volatile boolean closed = false;
    private volatile boolean aborted = false;
    private volatile Throwable flushException;
    private final AtomicBoolean visitorClosed = new AtomicBoolean(false);
    private Thread flushThread;

    /** Doriswritermanager. */
    public DorisWriterManager(DorisKey options, int taskId) {
        this.options = options;
        this.taskId = taskId;
        this.visitor = new DorisStreamLoadObserver (options);
        flushQueue = new LinkedBlockingDeque<>(options.getFlushQueueLength());
        BasicThreadFactory basicThreadFactory = BasicThreadFactory.builder().namingPattern("Doris-interval-flush").daemon(true).build();
        this.scheduler = Executors.newSingleThreadScheduledExecutor(basicThreadFactory);
        this.startAsyncFlushing();
        this.startScheduler();
    }

    /**
     * Starts the interval flush, which is a single fixed-delay task for the whole life of
     * the manager.  The previous implementation cancelled and rebuilt the scheduler around
     * every stream load, which both spawned a thread pool per batch and could shut down the
     * pool an interval task was being submitted to.
     */
    private void startScheduler() {
        this.scheduler.scheduleWithFixedDelay(() -> {
            synchronized (DorisWriterManager.this) {
                if (closed || flushException != null || batchCount == 0) {
                    return;
                }
                try {
                    String label = createBatchLabel();
                    LOG.debug("Doris interval Sinking triggered: rows[{}] bytes[{}] label[{}].", batchCount, batchBytes, label);
                    flush(label);
                } catch (Throwable e) {
                    flushException = e;
                }
            }
        }, options.getFlushInterval(), options.getFlushInterval(), TimeUnit.MILLISECONDS);
    }

    /** Writerecord. */
    public final synchronized void writeRecord(String record) {
        checkFlushException();
        if (closed) {
            // the flush worker has already stopped, buffering now would silently drop data
            throw AddaxException.asAddaxException(ErrorCode.EXECUTE_FAIL,
                    new IOException("DorisWriterManager is already closed."));
        }
        try {
            byte[] bts = record.getBytes(StandardCharsets.UTF_8);
            buffer.add(bts);
            batchCount++;
            batchBytes += bts.length;
            if (batchCount >= options.getBatchSize() || batchBytes >= options.getBatchByteSize()) {
                String label = createBatchLabel();
                LOG.debug("Doris buffer Sinking triggered: rows[{}] bytes[{}] label[{}].", batchCount, batchBytes, label);
                flush(label);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw AddaxException.asAddaxException(ErrorCode.EXECUTE_FAIL,
                    new IOException("Interrupted while writing records to Doris.", e));
        } catch (Exception e) {
            throw AddaxException.asAddaxException(ErrorCode.EXECUTE_FAIL, e);
        }
    }

    /**
     * Enqueues the buffered records as one batch and starts a fresh one.  Blocks while the
     * flush queue is full, which is what keeps the reader from outrunning the stream loads.
     */
    private synchronized void flush(String label) throws InterruptedException {
        if (batchCount == 0 || flushException != null) {
            return;
        }
        WriterTuple tuple = new WriterTuple(label, batchBytes, new ArrayList<>(buffer));
        // Poll with timeout so a dead flush worker cannot block callers holding this monitor.
        // Only abort() may drop a batch; close() also flushes after setting closed=true.
        while (!flushQueue.offer(tuple, 100, TimeUnit.MILLISECONDS)) {
            if (flushException != null || aborted) {
                return;
            }
            if (flushThread != null && !flushThread.isAlive()) {
                failIfFlushThreadDead();
                checkFlushException();
                return;
            }
        }
        buffer.clear();
        batchCount = 0;
        batchBytes = 0;
    }

    /** Close. */
    public synchronized void close() {
        if (closed) {
            checkFlushException();
            return;
        }
        closed = true;
        scheduler.shutdown();
        try {
            if (flushException == null && batchCount > 0) {
                String label = createBatchLabel();
                LOG.debug("Doris Sink is about to close: rows[{}] label[{}].", batchCount, label);
                flush(label);
            }
            if (flushException == null) {
                waitAsyncFlushingDone();
            }
        } catch (Exception e) {
            if (flushException == null) {
                flushException = e;
            }
            throw new RuntimeException("Writing records to Doris failed.", flushException);
        } finally {
            drainQueue();
            if (flushThread != null) {
                flushThread.interrupt();
            }
            closeVisitor();
        }
        checkFlushException();
    }

    /**
     * Stops background workers without flushing remaining buffered records.
     * Intentionally unsynchronized so task destruction can interrupt a blocked caller.
     */
    public void abort() {
        closed = true;
        aborted = true;
        scheduler.shutdownNow();
        drainQueue();
        if (flushThread != null) {
            flushThread.interrupt();
        }
        closeVisitor();
    }

    private void closeVisitor() {
        if (visitorClosed.compareAndSet(false, true)) {
            try {
                visitor.close();
            } catch (IOException e) {
                LOG.warn("Failed to close the Doris stream load http client.", e);
            }
        }
    }

    private void drainQueue() {
        WriterTuple item;
        while ((item = flushQueue.poll()) != null) {
            if (item.getLatch() != null) {
                item.getLatch().countDown();
            }
        }
    }

    /** Createbatchlabel. */
    public String createBatchLabel() {
        if (options.isSequentialLabels()) {
            return options.getLabelPrefix() + taskId + "_" + labelSequence.incrementAndGet();
        }
        return options.getLabelPrefix() + UUID.randomUUID();
    }

    private void startAsyncFlushing() {
        // start flush thread
        flushThread = new Thread(() -> {
            try {
                while (!Thread.currentThread().isInterrupted()) {
                    WriterTuple flushData;
                    try {
                        flushData = flushQueue.take();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        return;
                    }
                    if (Strings.isNullOrEmpty(flushData.getLabel())) {
                        // barrier enqueued by waitAsyncFlushingDone(): due to FIFO ordering,
                        // all real batches enqueued before it have been stream-loaded
                        if (flushData.getLatch() != null) {
                            flushData.getLatch().countDown();
                        }
                        if (closed) {
                            return;
                        }
                        continue;
                    }
                    if (flushException != null) {
                        return;
                    }
                    try {
                        asyncFlush(flushData);
                    } catch (Throwable e) {
                        flushException = e;
                        // Stop immediately so queued batches after a failed batch are not loaded.
                        return;
                    }
                }
            } finally {
                drainQueue();
            }
        });
        flushThread.setDaemon(true);
        flushThread.start();
    }

    private void waitAsyncFlushingDone() throws InterruptedException {
        // enqueue a barrier and block until it is consumed: due to FIFO ordering,
        // all real batches enqueued before the barrier have been stream-loaded
        CountDownLatch latch = new CountDownLatch(1);
        WriterTuple barrier = new WriterTuple("", 0L, null, latch);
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

    private void asyncFlush(WriterTuple flushData) throws Exception {
        LOG.debug("Async stream load: rows[{}] bytes[{}] label[{}].", flushData.getRows().size(), flushData.getBytes(), flushData.getLabel());
        for (int i = 0; i <= options.getMaxRetries(); i++) {
            if (Thread.currentThread().isInterrupted()) {
                throw new InterruptedException("Doris flush thread interrupted before stream load.");
            }
            try {
                // flush to Doris with stream load
                visitor.streamLoad(flushData);
                LOG.debug("Async stream load finished: label[{}].", flushData.getLabel());
                return;
            } catch (Exception e) {
                if (Thread.currentThread().isInterrupted()) {
                    throw new InterruptedException("Doris flush thread interrupted during stream load.");
                }
                LOG.warn("Failed to flush batch data to Doris, retry times = {}", i, e);
                boolean retryable = !(e instanceof DorisWriterException) || ((DorisWriterException) e).isRetryable();
                if (i >= options.getMaxRetries() || !retryable) {
                    throw new IOException(e);
                }
                if (e instanceof DorisWriterException && ((DorisWriterException)e).needReCreateLabel()) {
                    String newLabel = createBatchLabel();
                    LOG.warn("Batch label changed from [{}] to [{}]", flushData.getLabel(), newLabel);
                    flushData.setLabel(newLabel);
                }
                TimeUnit.SECONDS.sleep(Math.min(i + 1, 10));
            }
        }
    }

    private void failIfFlushThreadDead() {
        if (flushThread != null && !flushThread.isAlive() && flushException == null) {
            flushException = new IOException("Doris flush thread terminated unexpectedly.");
        }
    }

    private void checkFlushException() {
        if (flushException != null) {
            throw new RuntimeException("Writing records to Doris failed.", flushException);
        }
    }
}
