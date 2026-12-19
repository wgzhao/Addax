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

package com.wgzhao.addax.plugin.reader.elasticsearchreader;

import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import com.google.gson.JsonParser;

/** Lightweight REST response wrapper for Elasticsearch and OpenSearch. */
public class EsResponse
{
    private final int statusCode;
    private final String body;
    private boolean jsonParsed;
    private JsonObject jsonObject;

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

    public JsonObject getJsonObject()
    {
        if (!jsonParsed) {
            jsonParsed = true;
            if (!body.isBlank()) {
                try {
                    JsonElement parsed = JsonParser.parseString(body);
                    if (parsed.isJsonObject()) {
                        jsonObject = parsed.getAsJsonObject();
                    }
                }
                catch (JsonParseException ignored) {
                    // Non-JSON responses (e.g. proxy HTML error pages) leave jsonObject null.
                }
            }
        }
        return jsonObject;
    }

    public String getErrorMessage()
    {
        if (isSucceeded()) {
            return null;
        }
        JsonObject obj = getJsonObject();
        if (obj != null && obj.has("error")) {
            JsonElement err = obj.get("error");
            if (err.isJsonObject()) {
                JsonObject errObj = err.getAsJsonObject();
                JsonElement reason = errObj.get("reason");
                JsonElement type = errObj.get("type");
                if (reason != null && !reason.isJsonNull()) {
                    return type != null && !type.isJsonNull()
                            ? type.getAsString() + ": " + reason.getAsString()
                            : reason.getAsString();
                }
            }
            return err.toString();
        }
        return body.isBlank() ? "HTTP " + statusCode : body;
    }
}
