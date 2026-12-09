/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *   http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package com.wgzhao.addax.server.manager;

import com.wgzhao.addax.server.model.TaskInfo;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Semaphore;

/**
 * Manages task snapshots, concurrency slots, and O(1) bounded retention of finished tasks.
 */
public class TaskManager
{
    private static final ConcurrentHashMap<String, TaskInfo> tasks = new ConcurrentHashMap<>();
    // Finished tasks arrive in completion order so eviction is O(1) without scanning the map.
    private static final ConcurrentLinkedQueue<String> finishedOrder = new ConcurrentLinkedQueue<>();
    private static volatile Semaphore semaphore = new Semaphore(30);
    private static volatile int maxRetainedTasks = 10000;

    public static void setMaxConcurrentTasks(int maxTasks) { semaphore = new Semaphore(maxTasks); }

    public static void setMaxRetainedTasks(int maxTasks) { maxRetainedTasks = maxTasks; }

    public static boolean tryAcquireSlot() { return semaphore.tryAcquire(); }

    public static void releaseSlot() { semaphore.release(); }

    public static TaskInfo getTask(String taskId) { return tasks.get(taskId); }

    public static void addTask(TaskInfo taskInfo)
    {
        TaskInfo previous = tasks.put(taskInfo.taskId(), taskInfo);
        if (taskInfo.status() != TaskInfo.Status.RUNNING
                && (previous == null || previous.status() == TaskInfo.Status.RUNNING)) {
            finishedOrder.offer(taskInfo.taskId());
        }
        int limit = maxRetainedTasks;
        while (tasks.size() > limit) {
            String oldestId = finishedOrder.poll();
            if (oldestId == null) {
                return;
            }
            // Never drop a still-running task.
            tasks.computeIfPresent(oldestId, (id, info) -> info.status() == TaskInfo.Status.RUNNING ? info : null);
        }
    }

    public static void updateTask(String taskId, TaskInfo.Status status, String result, String error)
    {
        boolean[] newlyFinished = new boolean[1];
        tasks.computeIfPresent(taskId, (id, prev) -> {
            newlyFinished[0] = prev.status() == TaskInfo.Status.RUNNING && status != TaskInfo.Status.RUNNING;
            return new TaskInfo(id, status, result, error, System.currentTimeMillis());
        });
        if (newlyFinished[0]) {
            finishedOrder.offer(taskId);
        }
    }
}
