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

package com.wgzhao.addax.plugin.writer.elasticsearchwriter;

import com.alibaba.fastjson2.JSON;
import com.alibaba.fastjson2.JSONArray;
import com.alibaba.fastjson2.JSONException;
import com.alibaba.fastjson2.JSONObject;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

/** Lightweight REST response wrapper for Elasticsearch and OpenSearch bulk/index operations. */
public class EsResponse
{
    /** Parsed per-document result from a {@code /_bulk} response {@code items} entry. */
    public record BulkItem(String operation, String index, String id, int status, String error)
    {
        public boolean isFailed()
        {
            return (error != null && !error.isEmpty()) || status >= 300;
        }
    }

    private final int statusCode;
    private final String body;
    private boolean jsonParsed;
    private JSONObject jsonObject;

    public EsResponse(int statusCode, String body)
    {
        this.statusCode = statusCode;
        this.body = body == null ? "" : body;
    }

    public int getStatusCode()
    {
        return statusCode;
    }

    public String getBody()
    {
        return body;
    }

    public boolean isSucceeded()
    {
        return statusCode >= 200 && statusCode < 300;
    }

    /** Returns true when a {@code /_bulk} HTTP response is 2xx and reports {@code errors: false}. */
    public boolean isBulkSucceeded()
    {
        if (!isSucceeded()) {
            return false;
        }
        JSONObject obj = getJsonObject();
        return obj == null || !Boolean.TRUE.equals(obj.getBoolean("errors"));
    }

    public boolean isBulkResult()
    {
        JSONObject obj = getJsonObject();
        return obj != null && obj.containsKey("items");
    }

    public JSONObject getJsonObject()
    {
        if (!jsonParsed) {
            jsonParsed = true;
            if (!body.isBlank()) {
                try {
                    Object parsed = JSON.parse(body);
                    if (parsed instanceof JSONObject obj) {
                        jsonObject = obj;
                    }
                }
                catch (JSONException ignored) {
                    // Non-JSON responses (e.g. reverse proxy error HTML) leave jsonObject null.
                }
            }
        }
        return jsonObject;
    }

    public List<BulkItem> getBulkItems()
    {
        JSONObject obj = getJsonObject();
        if (obj == null) {
            return Collections.emptyList();
        }
        JSONArray items = obj.getJSONArray("items");
        if (items == null || items.isEmpty()) {
            return Collections.emptyList();
        }
        List<BulkItem> result = new ArrayList<>(items.size());
        for (int i = 0; i < items.size(); i++) {
            JSONObject wrapper = items.getJSONObject(i);
            if (wrapper == null || wrapper.isEmpty()) {
                result.add(new BulkItem("", "", "", statusCode, "empty bulk item"));
                continue;
            }
            Map.Entry<String, Object> entry = wrapper.entrySet().iterator().next();
            String op = entry.getKey();
            JSONObject detail = wrapper.getJSONObject(op);
            if (detail == null) {
                result.add(new BulkItem(op, "", "", statusCode, "malformed bulk item"));
                continue;
            }
            int itemStatus = detail.getIntValue("status", statusCode);
            String itemIndex = detail.getString("_index");
            String itemId = detail.getString("_id");
            String error = formatError(detail.get("error"));
            result.add(new BulkItem(op, itemIndex, itemId, itemStatus, error));
        }
        return result;
    }

    public String getErrorType()
    {
        JSONObject obj = getJsonObject();
        if (obj == null) {
            return null;
        }
        Object err = obj.get("error");
        if (err instanceof JSONObject errObj) {
            return errObj.getString("type");
        }
        return null;
    }

    public String getErrorMessage()
    {
        if (isSucceeded() && !isBulkResult()) {
            return null;
        }
        JSONObject obj = getJsonObject();
        if (obj != null && obj.containsKey("error")) {
            return formatError(obj.get("error"));
        }
        return body.isBlank() ? "HTTP " + statusCode : body;
    }

    public int getStatus()
    {
        JSONObject obj = getJsonObject();
        if (obj != null && obj.containsKey("status")) {
            return obj.getIntValue("status", statusCode);
        }
        return statusCode;
    }

    private static String formatError(Object err)
    {
        if (err == null) {
            return null;
        }
        if (err instanceof JSONObject errObj) {
            String type = errObj.getString("type");
            String reason = errObj.getString("reason");
            if (reason != null && !reason.isEmpty()) {
                return type != null && !type.isEmpty() ? type + ": " + reason : reason;
            }
            return errObj.toJSONString();
        }
        return String.valueOf(err);
    }
}
