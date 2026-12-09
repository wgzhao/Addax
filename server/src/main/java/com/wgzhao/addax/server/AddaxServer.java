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

package com.wgzhao.addax.server;

import com.wgzhao.addax.server.manager.TaskManager;
import com.wgzhao.addax.server.model.SubmitResult;
import com.wgzhao.addax.server.model.TaskInfo;
import com.wgzhao.addax.server.service.TaskService;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;

import java.io.IOException;
import java.io.OutputStream;
import java.io.PrintStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URLDecoder;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Minimal HTTP server using JDK HttpServer. Provides /api/submit, /api/status and /api/cancel endpoints.
 */
public class AddaxServer
{
    private static final int DEFAULT_PORT = 10601;
    private static final int DEFAULT_PARALLEL = 30;
    private static final int DEFAULT_MAX_TASKS = 10000;
    private static final int MAX_BODY_BYTES = 8 * 1024 * 1024;

    private static final String JSON_CONTENT_TYPE = "application/json; charset=utf-8";
    private static final char[] HEX = "0123456789abcdef".toCharArray();

    // Pre-encoded fixed error responses avoid per-request String building and UTF-8 encoding.
    private static final byte[] ERR_MISSING_BODY = utf8("{\"error\":\"missing job JSON in request body\"}");
    private static final byte[] ERR_BODY_TOO_LARGE = utf8("{\"error\":\"request body is larger than " + MAX_BODY_BYTES + " bytes\"}");
    private static final byte[] ERR_MISSING_TASK_ID = utf8("{\"error\":\"missing taskId\"}");
    private static final byte[] ERR_TASK_NOT_FOUND = utf8("{\"error\":\"task not found\"}");
    private static final byte[] ERR_TASK_NOT_RUNNING = utf8("{\"error\":\"task is not running\"}");
    private static final byte[] ERR_TOO_MANY_TASKS = utf8("{\"error\":\"ERROR: Maximum number of concurrent tasks reached.\"}");

    public static void main(String[] args)
            throws Exception
    {
        Settings settings;
        try {
            settings = Settings.parse(args);
        }
        catch (IllegalArgumentException e) {
            System.err.println(e.getMessage());
            usage(System.err);
            System.exit(2);
            return;
        }
        if (settings == null) {
            usage(System.out);
            return;
        }

        TaskManager.setMaxConcurrentTasks(settings.parallel());
        TaskManager.setMaxRetainedTasks(settings.maxTasks());
        TaskService taskService = new TaskService(settings.taskTimeout());

        InetSocketAddress address = settings.bind() == null
                ? new InetSocketAddress(settings.port())
                : new InetSocketAddress(settings.bind(), settings.port());
        HttpServer server = HttpServer.create(address, Math.max(128, settings.parallel() * 4));

        int httpThreads = Math.max(16, Math.min(settings.parallel() * 2, 256));
        AtomicInteger seq = new AtomicInteger();
        // Set core == max with core timeout so concurrency scales immediately to httpThreads without risking
        // RejectedExecutionException from a bounded queue, while idle threads are reclaimed after 60s.
        ThreadPoolExecutor httpExecutor = new ThreadPoolExecutor(httpThreads, httpThreads, 60L, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(), r -> new Thread(r, "addax-http-" + seq.incrementAndGet()));
        httpExecutor.allowCoreThreadTimeOut(true);

        server.setExecutor(httpExecutor);
        server.createContext("/api/submit", endpoint("POST", ex -> handleSubmit(ex, taskService)));
        server.createContext("/api/status", endpoint("GET", ex -> handleStatus(ex, taskService)));
        server.createContext("/api/cancel", endpoint("POST", ex -> handleCancel(ex, taskService)));

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            server.stop(0);
            taskService.destroyRunningTasks();
            httpExecutor.shutdownNow();
        }, "addax-shutdown"));

        System.out.println("Starting Addax minimal HTTP server on " + address + " with maxParallel=" + settings.parallel());
        server.start();
    }

    private static HttpHandler endpoint(String allowedMethod, ExchangeHandler handler)
    {
        return exchange -> {
            try {
                if (!allowedMethod.equalsIgnoreCase(exchange.getRequestMethod())) {
                    exchange.getResponseHeaders().set("Allow", allowedMethod);
                    exchange.sendResponseHeaders(405, -1);
                    return;
                }
                handler.handle(exchange);
            }
            catch (IllegalArgumentException e) {
                if (exchange.getResponseCode() < 0) {
                    writeError(exchange, 400, e.getMessage());
                }
            }
            catch (Exception e) {
                if (exchange.getResponseCode() < 0) {
                    writeError(exchange, 500, e.getMessage());
                }
            }
            finally {
                exchange.close();
            }
        };
    }

    private static void handleSubmit(HttpExchange exchange, TaskService taskService)
            throws IOException
    {
        byte[] body = readRequestBodyBytes(exchange);
        if (body == null) {
            writeJsonBytes(exchange, 413, ERR_BODY_TOO_LARGE);
            return;
        }
        if (body.length == 0) {
            writeJsonBytes(exchange, 400, ERR_MISSING_BODY);
            return;
        }

        String suffix = jobSuffix(exchange.getRequestHeaders().getFirst("Content-Type"), body);
        Map<String, String> params = parseQueryParams(exchange.getRequestURI().getRawQuery());

        SubmitResult result = taskService.submitTask(body, suffix, params);
        if (result instanceof SubmitResult.Accepted accepted) {
            writeJsonFields(exchange, 200, "taskId", accepted.taskId());
        }
        else if (result instanceof SubmitResult.Rejected rejected) {
            if (rejected.reason() == SubmitResult.Rejected.Reason.TOO_MANY_TASKS) {
                writeJsonBytes(exchange, 429, ERR_TOO_MANY_TASKS);
            }
            else {
                writeError(exchange, 400, rejected.message());
            }
        }
    }

    private static void handleStatus(HttpExchange exchange, TaskService taskService)
            throws IOException
    {
        String taskId = queryParam(exchange.getRequestURI().getRawQuery(), "taskId");
        if (taskId == null || taskId.isEmpty()) {
            writeJsonBytes(exchange, 400, ERR_MISSING_TASK_ID);
            return;
        }
        TaskInfo info = taskService.getTaskInfo(taskId);
        if (info == null) {
            writeJsonBytes(exchange, 404, ERR_TASK_NOT_FOUND);
            return;
        }
        writeJsonFields(exchange, 200,
                "taskId", info.taskId(),
                "status", info.status().name(),
                "result", info.result(),
                "error", info.error());
    }

    private static void handleCancel(HttpExchange exchange, TaskService taskService)
            throws IOException
    {
        String taskId = queryParam(exchange.getRequestURI().getRawQuery(), "taskId");
        if (taskId == null || taskId.isEmpty()) {
            writeJsonBytes(exchange, 400, ERR_MISSING_TASK_ID);
            return;
        }
        switch (taskService.cancel(taskId)) {
            case NOT_FOUND -> writeJsonBytes(exchange, 404, ERR_TASK_NOT_FOUND);
            case NOT_RUNNING -> writeJsonBytes(exchange, 409, ERR_TASK_NOT_RUNNING);
            case CANCELLED -> writeJsonFields(exchange, 200, "taskId", taskId, "status", "CANCELLED");
        }
    }

    /** Returns null when request body exceeds {@link #MAX_BODY_BYTES}. */
    static byte[] readRequestBodyBytes(HttpExchange exchange)
            throws IOException
    {
        String cl = exchange.getRequestHeaders().getFirst("Content-Length");
        if (cl != null) {
            try {
                if (Long.parseLong(cl.trim()) > MAX_BODY_BYTES) {
                    return null;
                }
            }
            catch (NumberFormatException ignored) { }
        }
        byte[] data = exchange.getRequestBody().readNBytes(MAX_BODY_BYTES + 1);
        return data.length > MAX_BODY_BYTES ? null : data;
    }

    private static void writeError(HttpExchange exchange, int statusCode, String message)
            throws IOException
    {
        writeJsonFields(exchange, statusCode, "error", message);
    }

    private static void writeJsonFields(HttpExchange exchange, int statusCode, String... kv)
            throws IOException
    {
        StringBuilder sb = new StringBuilder(128).append('{');
        for (int i = 0; i < kv.length; i += 2) {
            if (i > 0) sb.append(',');
            sb.append('"').append(kv[i]).append("\":\"");
            appendEscapedJson(sb, kv[i + 1]);
            sb.append('"');
        }
        sb.append('}');
        writeJsonBytes(exchange, statusCode, utf8(sb.toString()));
    }

    private static void writeJsonBytes(HttpExchange exchange, int statusCode, byte[] bytes)
            throws IOException
    {
        exchange.getResponseHeaders().set("Content-Type", JSON_CONTENT_TYPE);
        exchange.sendResponseHeaders(statusCode, bytes.length);
        try (OutputStream os = exchange.getResponseBody()) {
            os.write(bytes);
        }
    }

    /** Parse raw (percent-encoded) query string so encoded delimiters (%26, %3D, %2B) stay intact. */
    static Map<String, String> parseQueryParams(String rawQuery)
    {
        if (rawQuery == null || rawQuery.isEmpty()) {
            return Map.of();
        }
        Map<String, String> params = new HashMap<>(4);
        int len = rawQuery.length();
        for (int start = 0; start <= len; ) {
            int amp = rawQuery.indexOf('&', start);
            int end = amp < 0 ? len : amp;
            if (end > start) {
                int eq = rawQuery.indexOf('=', start);
                if (eq > start && eq < end) {
                    params.put(decodeComponent(rawQuery.substring(start, eq)),
                            decodeComponent(rawQuery.substring(eq + 1, end)));
                }
                else if (eq != start) {
                    params.put(decodeComponent(rawQuery.substring(start, end)), "");
                }
            }
            if (amp < 0) break;
            start = amp + 1;
        }
        return params;
    }

    /** Extract a single parameter value from a raw query string without allocating a Map. */
    static String queryParam(String rawQuery, String key)
    {
        if (rawQuery == null || rawQuery.isEmpty()) {
            return null;
        }
        int len = rawQuery.length(), keyLen = key.length();
        String found = null;
        for (int start = 0; start <= len; ) {
            int amp = rawQuery.indexOf('&', start);
            int end = amp < 0 ? len : amp;
            if (end > start) {
                int eq = rawQuery.indexOf('=', start);
                int nameEnd = (eq >= start && eq < end) ? eq : end;
                if (nameEnd > start) {
                    boolean match = (nameEnd - start == keyLen && rawQuery.regionMatches(start, key, 0, keyLen))
                            || (hasEncoding(rawQuery, start, nameEnd)
                            && key.equals(decodeComponent(rawQuery.substring(start, nameEnd))));
                    if (match) {
                        found = (eq > start && eq < end) ? decodeComponent(rawQuery.substring(eq + 1, end)) : "";
                    }
                }
            }
            if (amp < 0) break;
            start = amp + 1;
        }
        return found;
    }

    private static boolean hasEncoding(String s, int start, int end)
    {
        for (int i = start; i < end; i++) {
            char c = s.charAt(i);
            if (c == '%' || c == '+') return true;
        }
        return false;
    }

    private static String decodeComponent(String s)
    {
        return (s.indexOf('%') < 0 && s.indexOf('+') < 0) ? s : URLDecoder.decode(s, StandardCharsets.UTF_8);
    }

    static String jobSuffix(String contentType, byte[] body)
    {
        if (contentType != null) {
            String type = contentType.toLowerCase(Locale.ROOT);
            if (type.contains("yaml") || type.contains("yml")) return ".yaml";
            if (type.contains("json")) return ".json";
        }
        int i = (body.length >= 3 && (body[0] & 0xFF) == 0xEF && (body[1] & 0xFF) == 0xBB && (body[2] & 0xFF) == 0xBF) ? 3 : 0;
        while (i < body.length && (body[i] == ' ' || body[i] == '\t' || body[i] == '\r' || body[i] == '\n')) i++;
        return i < body.length && (body[i] == '{' || body[i] == '[') ? ".json" : ".yaml";
    }

    static void appendEscapedJson(StringBuilder out, String s)
    {
        if (s == null || s.isEmpty()) return;
        int len = s.length(), start = 0;
        for (int i = 0; i < len; i++) {
            char c = s.charAt(i);
            if (c >= 0x20 && c != '"' && c != '\\') continue;
            if (i > start) out.append(s, start, i);
            switch (c) {
                case '"' -> out.append("\\\"");
                case '\\' -> out.append("\\\\");
                case '\b' -> out.append("\\b");
                case '\f' -> out.append("\\f");
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                default -> out.append("\\u00").append(HEX[(c >> 4) & 0xF]).append(HEX[c & 0xF]);
            }
            start = i + 1;
        }
        if (start < len) out.append(s, start, len);
    }

    private static byte[] utf8(String s) { return s.getBytes(StandardCharsets.UTF_8); }

    private static void usage(PrintStream out)
    {
        out.println("""
                Usage: AddaxServer [options]

                  -p, --parallel <n>   maximum number of concurrently running tasks,
                                       default 30 or $ADDAX_SERVER_PARALLEL
                  --port <port>        port to listen on, default 10601
                  --bind <address>     address to bind to, default all interfaces
                  --max-tasks <n>      finished tasks kept for status queries, default 10000
                  --task-timeout <n>   seconds a job may run before it is cancelled, default no limit
                  -h, --help           show this help""");
    }

    @FunctionalInterface
    private interface ExchangeHandler { void handle(HttpExchange exchange) throws IOException; }

    record Settings(int port, int parallel, int maxTasks, int taskTimeout, InetAddress bind)
    {
        /** Returns null when {@code -h} or {@code --help} is requested. */
        static Settings parse(String[] args)
        {
            String envParallel = System.getenv("ADDAX_SERVER_PARALLEL");
            int parallel = (envParallel == null || envParallel.isBlank())
                    ? DEFAULT_PARALLEL : parseInt(envParallel.trim(), "ADDAX_SERVER_PARALLEL", 1, Integer.MAX_VALUE);
            int port = DEFAULT_PORT, maxTasks = DEFAULT_MAX_TASKS, taskTimeout = 0;
            InetAddress bind = null;

            for (int i = 0; i < args.length; i++) {
                String opt = args[i];
                switch (opt) {
                    case "-h", "--help" -> { return null; }
                    case "-p", "--parallel" -> parallel = parseInt(arg(args, ++i, opt), opt, 1, Integer.MAX_VALUE);
                    case "--port" -> port = parseInt(arg(args, ++i, opt), opt, 1, 65535);
                    case "--max-tasks" -> maxTasks = parseInt(arg(args, ++i, opt), opt, 1, Integer.MAX_VALUE);
                    case "--task-timeout" -> taskTimeout = parseInt(arg(args, ++i, opt), opt, 0, Integer.MAX_VALUE);
                    case "--bind" -> {
                        String val = arg(args, ++i, opt);
                        try { bind = InetAddress.getByName(val); }
                        catch (UnknownHostException e) { throw new IllegalArgumentException(opt + " cannot be resolved: " + val); }
                    }
                    default -> throw new IllegalArgumentException("unknown option: " + opt);
                }
            }
            return new Settings(port, parallel, maxTasks, taskTimeout, bind);
        }

        private static String arg(String[] args, int i, String opt)
        {
            if (i >= args.length) throw new IllegalArgumentException("missing value for " + opt);
            return args[i];
        }

        private static int parseInt(String value, String name, int min, int max)
        {
            int n;
            try { n = Integer.parseInt(value); }
            catch (NumberFormatException e) { throw new IllegalArgumentException(name + " expects a number, got '" + value + "'"); }
            if (n < min || n > max) {
                throw new IllegalArgumentException(max == Integer.MAX_VALUE
                        ? name + (min == 0 ? " must not be negative" : " must be at least " + min) + ", got " + n
                        : name + " must be between " + min + " and " + max + ", got " + n);
            }
            return n;
        }
    }
}
