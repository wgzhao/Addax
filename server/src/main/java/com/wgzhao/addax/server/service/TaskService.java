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

package com.wgzhao.addax.server.service;

import com.wgzhao.addax.server.manager.TaskManager;
import com.wgzhao.addax.server.model.SubmitResult;
import com.wgzhao.addax.server.model.TaskInfo;

import java.io.File;
import java.io.IOException;
import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.management.ManagementFactory;
import java.nio.ByteBuffer;
import java.nio.channels.SeekableByteChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Service for submitting, watching and cancelling isolated per-process Addax jobs.
 */
public class TaskService
{
    private static final Logger LOG = Logger.getLogger(TaskService.class.getName());
    private static final String ENGINE_CLASS = "com.wgzhao.addax.core.Engine";
    private static final String TOO_MANY_TASKS_MESSAGE = "ERROR: Maximum number of concurrent tasks reached.";
    private static final String CANCELLED_ON_REQUEST = "cancelled on request";

    // Appended last on child JVM command line so request params cannot override server paths.
    private static final List<String> INHERITED_PROPERTIES = List.of(
            "addax.home", "addax.log", "logback.configurationFile", "console.enabled", "file.encoding");
    private static final Set<String> INHERITED_PROPERTY_SET = Set.copyOf(INHERITED_PROPERTIES);

    private static final int ERROR_SCAN_BYTES = 64 * 1024;
    private static final int CANCEL_GRACE_SECONDS = 10;
    private static final int MAX_ERROR_LENGTH = 500;

    private static final ProcessBuilder.Redirect NULL_REDIRECT = ProcessBuilder.Redirect.from(
            new File(File.separatorChar == '\\' ? "NUL" : "/dev/null"));
    private static final List<String> BASE_COMMAND = buildBaseCommand();

    private final int taskTimeoutSeconds;
    private final Map<String, RunningTask> running = new ConcurrentHashMap<>();
    private final ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "addax-task-timer");
        t.setDaemon(true);
        return t;
    });

    public TaskService(int taskTimeoutSeconds)
    {
        this.taskTimeoutSeconds = taskTimeoutSeconds;
    }

    /** Kept for compatibility; exits are observed via {@link Process#onExit()} without dedicated wait threads. */
    public TaskService(ExecutorService executor, int taskTimeoutSeconds)
    {
        this(taskTimeoutSeconds);
    }

    public SubmitResult submitTask(String jobJson, String suffix, Map<String, String> params)
    {
        String content = jobJson == null ? "" : jobJson;
        return submitTask(content.getBytes(StandardCharsets.UTF_8), content, suffix, params);
    }

    public SubmitResult submitTask(byte[] jobBytes, String suffix, Map<String, String> params)
    {
        return submitTask(jobBytes == null ? new byte[0] : jobBytes, null, suffix, params);
    }

    private SubmitResult submitTask(byte[] jobBytes, String jobText, String suffix, Map<String, String> params)
    {
        // Reject saturated submissions before parsing or staging files.
        if (!TaskManager.tryAcquireSlot()) {
            return new SubmitResult.Rejected(SubmitResult.Rejected.Reason.TOO_MANY_TASKS, TOO_MANY_TASKS_MESSAGE);
        }

        Map<String, String> safeParams = params == null ? Map.of() : params;
        if (JobValidator.isAvailable()) {
            String problem = JobValidator.validate(
                    jobText != null ? jobText : new String(jobBytes, StandardCharsets.UTF_8), suffix, safeParams);
            if (problem != null) {
                TaskManager.releaseSlot();
                return new SubmitResult.Rejected(SubmitResult.Rejected.Reason.INVALID_JOB, problem);
            }
        }

        Path jobFile = null;
        try {
            jobFile = Files.createTempFile("addax-job-", suffix);
            Files.write(jobFile, jobBytes);
        }
        catch (IOException e) {
            TaskManager.releaseSlot();
            deleteQuietly(jobFile);
            LOG.log(Level.SEVERE, "Cannot stage the submitted job", e);
            return new SubmitResult.Rejected(SubmitResult.Rejected.Reason.INVALID_JOB, describeFailure(e));
        }

        String taskId = UUID.randomUUID().toString();
        Process process;
        try {
            process = launch(jobFile, taskId, safeParams);
        }
        catch (IOException e) {
            TaskManager.releaseSlot();
            deleteQuietly(jobFile);
            LOG.log(Level.SEVERE, "Cannot start the job process", e);
            throw new IllegalStateException("cannot start the job process: " + describeFailure(e), e);
        }

        RunningTask task = new RunningTask(taskId, process, jobFile);
        running.put(taskId, task);
        TaskManager.addTask(TaskInfo.running(taskId));
        if (taskTimeoutSeconds > 0) {
            task.timeoutFuture = scheduler.schedule(() -> onTimeout(task), taskTimeoutSeconds, TimeUnit.SECONDS);
        }
        process.onExit().whenComplete((exited, ignored) -> onProcessExit(task, exited));
        return new SubmitResult.Accepted(taskId);
    }

    public TaskInfo getTaskInfo(String taskId) { return TaskManager.getTask(taskId); }

    public CancelOutcome cancel(String taskId)
    {
        RunningTask task = running.get(taskId);
        if (task == null) {
            return TaskManager.getTask(taskId) == null ? CancelOutcome.NOT_FOUND : CancelOutcome.NOT_RUNNING;
        }
        if (task.finalized.get() || !task.process.isAlive()
                || !task.cancelReason.compareAndSet(null, CANCELLED_ON_REQUEST)) {
            return CancelOutcome.NOT_RUNNING;
        }
        try {
            task.process.destroy();
            if (!task.process.waitFor(CANCEL_GRACE_SECONDS, TimeUnit.SECONDS)) {
                task.process.destroyForcibly();
                task.process.waitFor();
            }
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            task.process.destroyForcibly();
        }
        finalizeTask(task, TaskInfo.Status.CANCELLED, null, CANCELLED_ON_REQUEST);
        task.awaitDone();
        return task.finalStatus == TaskInfo.Status.CANCELLED ? CancelOutcome.CANCELLED : CancelOutcome.NOT_RUNNING;
    }

    public void destroyRunningTasks()
    {
        scheduler.shutdownNow();
        running.values().forEach(task -> {
            task.process.destroyForcibly();
            deleteQuietly(task.jobFile);
        });
    }

    public enum CancelOutcome { NOT_FOUND, NOT_RUNNING, CANCELLED }

    private void onTimeout(RunningTask task)
    {
        String reason = "cancelled after the task timeout of " + taskTimeoutSeconds + "s";
        if (task.finalized.get() || !task.cancelReason.compareAndSet(null, reason)) {
            return;
        }
        // Escalate asynchronously so the single timer thread never blocks waiting on SIGTERM.
        task.process.destroy();
        task.forceKillFuture = scheduler.schedule(() -> {
            if (task.process.isAlive()) {
                task.process.destroyForcibly();
            }
        }, CANCEL_GRACE_SECONDS, TimeUnit.SECONDS);
    }

    private void onProcessExit(RunningTask task, Process exited)
    {
        String reason = task.cancelReason.get();
        if (reason != null) {
            finalizeTask(task, TaskInfo.Status.CANCELLED, null, reason);
            return;
        }
        int exitCode = exited.exitValue();
        if (exitCode == 0) {
            finalizeTask(task, TaskInfo.Status.SUCCESS, "Job executed.", null);
        }
        else {
            finalizeTask(task, TaskInfo.Status.FAILED, null, describeExit(task.taskId, exitCode));
        }
    }

    private void finalizeTask(RunningTask task, TaskInfo.Status status, String result, String error)
    {
        if (!task.finalized.compareAndSet(false, true)) {
            return;
        }
        try {
            if (task.timeoutFuture != null) {
                task.timeoutFuture.cancel(false);
            }
            if (task.forceKillFuture != null) {
                task.forceKillFuture.cancel(false);
            }
            task.finalStatus = status;
            running.remove(task.taskId, task);
            TaskManager.updateTask(task.taskId, status, result, error);
            deleteQuietly(task.jobFile);
            TaskManager.releaseSlot();
            if (status == TaskInfo.Status.FAILED) {
                LOG.log(Level.WARNING, "Task {0} failed: {1}", new Object[] {task.taskId, error});
            }
            else if (status == TaskInfo.Status.CANCELLED) {
                LOG.log(CANCELLED_ON_REQUEST.equals(error) ? Level.INFO : Level.WARNING,
                        "Task {0} cancelled: {1}", new Object[] {task.taskId, error});
            }
        }
        finally {
            task.done.countDown();
        }
    }

    private static List<String> buildBaseCommand()
    {
        List<String> base = new ArrayList<>();
        base.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        for (String arg : ManagementFactory.getRuntimeMXBean().getInputArguments()) {
            if (arg.startsWith("-agentlib:jdwp") || arg.startsWith("-Xrunjdwp") || arg.startsWith("-Dlog.file.name=")) {
                continue;
            }
            if (arg.startsWith("-D")) {
                int eq = arg.indexOf('=');
                if (INHERITED_PROPERTY_SET.contains(eq > 2 ? arg.substring(2, eq) : arg.substring(2))) {
                    continue;
                }
            }
            base.add(arg);
        }
        return List.copyOf(base);
    }

    private static Process launch(Path jobFile, String taskId, Map<String, String> params)
            throws IOException
    {
        List<String> cmd = new ArrayList<>(BASE_COMMAND.size() + params.size() + INHERITED_PROPERTIES.size() + 6);
        cmd.addAll(BASE_COMMAND);
        params.forEach((k, v) -> cmd.add("-D" + k + "=" + v));
        for (String name : INHERITED_PROPERTIES) {
            String value = System.getProperty(name);
            if (value != null) {
                cmd.add("-D" + name + "=" + value);
            }
        }
        cmd.add("-Dlog.file.name=addax-" + taskId + ".log");
        cmd.add("-cp");
        cmd.add(System.getProperty("java.class.path"));
        cmd.add(ENGINE_CLASS);
        cmd.add("-job");
        cmd.add(jobFile.toString());

        return new ProcessBuilder(cmd)
                .redirectInput(NULL_REDIRECT)
                .redirectOutput(ProcessBuilder.Redirect.INHERIT)
                .redirectError(ProcessBuilder.Redirect.INHERIT)
                .start();
    }

    private static String describeExit(String taskId, int exitCode)
    {
        String logged = lastErrorLine(taskId);
        return logged == null
                ? "the job process exited with code " + exitCode
                : logged + " (exit code " + exitCode + ", see addax-" + taskId + ".log)";
    }

    private static String lastErrorLine(String taskId)
    {
        String logDir = System.getProperty("addax.log");
        if (logDir == null || logDir.isBlank()) {
            return null;
        }
        String tail;
        try (SeekableByteChannel ch = Files.newByteChannel(Path.of(logDir, "addax-" + taskId + ".log"))) {
            long size = ch.size();
            if (size <= 0) {
                return null;
            }
            long from = Math.max(0, size - ERROR_SCAN_BYTES);
            ByteBuffer buf = ByteBuffer.allocate((int) (size - from));
            ch.position(from);
            while (buf.hasRemaining() && ch.read(buf) >= 0) {
                // read tail
            }
            tail = new String(buf.array(), 0, buf.position(), StandardCharsets.UTF_8);
        }
        catch (IOException e) {
            return null;
        }

        // Scan backwards without allocating a split array.
        String fallback = null;
        String matched = null;
        for (int end = tail.length(); end > 0; ) {
            int nl = tail.lastIndexOf('\n', end - 1);
            int s = nl + 1, e = end;
            while (s < e && tail.charAt(s) <= ' ') s++;
            while (e > s && tail.charAt(e - 1) <= ' ') e--;
            if (s < e) {
                String line = tail.substring(s, e);
                if (line.contains(" ERROR ") || line.startsWith("ERROR ")) {
                    matched = line;
                    break;
                }
                if (fallback == null) {
                    fallback = line;
                }
            }
            end = nl;
        }
        String result = matched != null ? matched : fallback;
        return result == null ? null
                : (result.length() <= MAX_ERROR_LENGTH ? result : result.substring(0, MAX_ERROR_LENGTH) + "...");
    }

    static String describeFailure(Throwable e)
    {
        String description = e.toString();
        Throwable root = e;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        return (root != e && !Objects.equals(root.toString(), description))
                ? description + " (caused by: " + root + ")" : description;
    }

    private static void deleteQuietly(Path file)
    {
        if (file != null) {
            try { Files.deleteIfExists(file); } catch (IOException ignored) { }
        }
    }

    private static final class RunningTask
    {
        final String taskId;
        final Process process;
        final Path jobFile;
        final AtomicReference<String> cancelReason = new AtomicReference<>();
        final AtomicBoolean finalized = new AtomicBoolean();
        final CountDownLatch done = new CountDownLatch(1);
        volatile TaskInfo.Status finalStatus;
        volatile ScheduledFuture<?> timeoutFuture;
        volatile ScheduledFuture<?> forceKillFuture;

        RunningTask(String taskId, Process process, Path jobFile)
        {
            this.taskId = taskId;
            this.process = process;
            this.jobFile = jobFile;
        }

        void awaitDone()
        {
            try { done.await(); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }
    }

    /**
     * In-memory validator using cached MethodHandles to fastjson2 / SnakeYAML (runtime deps from addax-core).
     * Resolves per-request {@code ${param}} placeholders and caches verified plugin paths without disk staging
     * or {@code ConfigParser}'s {@code System.setProperty} side effect.
     */
    static final class JobValidator
    {
        private static final MethodHandle JSON_PARSE;
        private static final MethodHandle YAML_LOAD;
        private static final ThreadLocal<Object> YAML_INSTANCE;
        private static final Set<String> KNOWN_PLUGINS = ConcurrentHashMap.newKeySet();

        static {
            MethodHandles.Lookup lookup = MethodHandles.publicLookup();
            MethodHandle jsonParse = null;
            try {
                jsonParse = lookup.findStatic(Class.forName("com.alibaba.fastjson2.JSON"),
                        "parse", MethodType.methodType(Object.class, String.class));
            }
            catch (Throwable ignored) { }
            JSON_PARSE = jsonParse;

            MethodHandle yamlLoad = null;
            ThreadLocal<Object> yamlLocal = null;
            try {
                Class<?> yamlCls = Class.forName("org.yaml.snakeyaml.Yaml");
                Class<?> baseCtor = Class.forName("org.yaml.snakeyaml.constructor.BaseConstructor");
                Class<?> safeCtor = Class.forName("org.yaml.snakeyaml.constructor.SafeConstructor");
                Class<?> optsCls = Class.forName("org.yaml.snakeyaml.LoaderOptions");
                MethodHandle newOpts = lookup.findConstructor(optsCls, MethodType.methodType(void.class));
                MethodHandle newSafe = lookup.findConstructor(safeCtor, MethodType.methodType(void.class, optsCls));
                MethodHandle newYaml = lookup.findConstructor(yamlCls, MethodType.methodType(void.class, baseCtor));
                yamlLoad = lookup.findVirtual(yamlCls, "load", MethodType.methodType(Object.class, String.class));
                yamlLocal = ThreadLocal.withInitial(() -> {
                    try { return newYaml.invoke(newSafe.invoke(newOpts.invoke())); }
                    catch (Throwable e) { throw new IllegalStateException(e); }
                });
            }
            catch (Throwable ignored) { }
            YAML_LOAD = yamlLoad;
            YAML_INSTANCE = yamlLocal;
        }

        static boolean isAvailable() { return JSON_PARSE != null || YAML_LOAD != null; }

        static String validate(String content, String suffix, Map<String, String> params)
        {
            if (content == null || content.isBlank()) {
                return "The configure file is empty.";
            }
            String resolved = resolveVariables(content, params);
            String lower = suffix == null ? "" : suffix.toLowerCase(Locale.ROOT);
            boolean isYaml = lower.endsWith(".yaml") || lower.endsWith(".yml");
            Object parsed;
            try {
                if (isYaml) {
                    if (YAML_LOAD == null) {
                        return null;
                    }
                    parsed = YAML_LOAD.invoke(YAML_INSTANCE.get(), resolved);
                    if (parsed == null) {
                        return "The configure file is empty.";
                    }
                    if (!(parsed instanceof Map<?, ?>) && !(parsed instanceof List<?>)) {
                        return "The configuration is incorrect. The configuration you provided is not in valid YAML format: top-level node must be a map or list.";
                    }
                }
                else {
                    if (JSON_PARSE == null) {
                        return null;
                    }
                    parsed = JSON_PARSE.invoke(resolved);
                }
            }
            catch (Throwable e) {
                return describeFailure(e);
            }
            return validateStructureAndPlugins(parsed);
        }

        private static String validateStructureAndPlugins(Object root)
        {
            if (!(root instanceof Map<?, ?> rootMap) || !(rootMap.get("job") instanceof Map<?, ?> job)) {
                return "The configuration item 'job.content' is required";
            }
            Object rawContent = job.get("content");
            if (rawContent instanceof List<?> list) {
                if (list.isEmpty()) {
                    return "The configuration item 'job.content' cannot be an empty list.";
                }
                rawContent = list.get(0);
            }
            if (!(rawContent instanceof Map<?, ?> content) || content.isEmpty()) {
                return "The configuration item 'job.content' is required";
            }

            String err = checkEndpoint(content, "reader");
            if (err != null) {
                return err;
            }
            err = checkEndpoint(content, "writer");
            if (err != null) {
                return err;
            }

            String addaxHome = System.getProperty("addax.home");
            if (addaxHome == null || addaxHome.isBlank()) {
                return null;
            }
            String readerName = (String) ((Map<?, ?>) content.get("reader")).get("name");
            String writerName = (String) ((Map<?, ?>) content.get("writer")).get("name");
            if ((err = checkPlugin(addaxHome, readerName)) != null) return err;
            if ((err = checkPlugin(addaxHome, writerName)) != null) return err;
            if ((err = checkHandlerPlugin(addaxHome, job.get("preHandler"))) != null) return err;
            return checkHandlerPlugin(addaxHome, job.get("postHandler"));
        }

        private static String checkEndpoint(Map<?, ?> content, String role)
        {
            if (!(content.get(role) instanceof Map<?, ?> ep)) {
                return "The configuration item 'job.content." + role + "' is required";
            }
            if (!(ep.get("name") instanceof String name) || name.isBlank()) {
                return "The configuration item 'job.content." + role + ".name' is required";
            }
            Object param = ep.get("parameter");
            if (param == null) {
                return "The configuration item 'job.content." + role + ".parameter' is required";
            }
            if (param instanceof Map<?, ?> p && p.get("connection") instanceof List<?> cl && cl.isEmpty()) {
                return "The configuration item 'job.content." + role + ".parameter.connection' cannot be an empty list.";
            }
            return null;
        }

        private static String checkHandlerPlugin(String addaxHome, Object handler)
        {
            return (handler instanceof Map<?, ?> m && m.get("pluginName") instanceof String n && !n.isEmpty())
                    ? checkPlugin(addaxHome, n) : null;
        }

        private static String checkPlugin(String addaxHome, String plugin)
        {
            if (plugin.indexOf('/') >= 0 || plugin.indexOf('\\') >= 0 || plugin.contains("..")) {
                return "The plugin '" + plugin + "' has not installed yet";
            }
            String key = addaxHome + '\0' + plugin;
            if (KNOWN_PLUGINS.contains(key)) {
                return null;
            }
            Path pluginJson = Path.of(addaxHome, "plugin", plugin.endsWith("reader") ? "reader" : "writer", plugin, "plugin.json");
            if (!Files.isRegularFile(pluginJson)) {
                return "The plugin '" + plugin + "' has not installed yet";
            }
            KNOWN_PLUGINS.add(key);
            return null;
        }

        static String resolveVariables(String text, Map<String, String> params)
        {
            int pos = text.indexOf('$');
            if (pos < 0) {
                return text;
            }
            int len = text.length(), copied = 0;
            StringBuilder out = null;
            while (pos >= 0 && pos + 1 < len) {
                int start = pos + 1;
                boolean braced = text.charAt(start) == '{';
                if (braced) start++;
                int end = start;
                while (end < len && isWordChar(text.charAt(end))) end++;
                int tokenEnd = (braced && end < len && text.charAt(end) == '}') ? end + 1 : end;
                if (end > start) {
                    String name = text.substring(start, end);
                    String val = INHERITED_PROPERTY_SET.contains(name)
                            ? System.getProperty(name) : params.getOrDefault(name, System.getProperty(name));
                    if (val != null && !val.isBlank()) {
                        if (out == null) out = new StringBuilder(len + 32);
                        out.append(text, copied, pos).append(val);
                        copied = tokenEnd;
                    }
                    pos = text.indexOf('$', tokenEnd);
                }
                else {
                    pos = text.indexOf('$', pos + 1);
                }
            }
            return out == null ? text : out.append(text, copied, len).toString();
        }

        private static boolean isWordChar(char c)
        {
            return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_';
        }
    }
}
