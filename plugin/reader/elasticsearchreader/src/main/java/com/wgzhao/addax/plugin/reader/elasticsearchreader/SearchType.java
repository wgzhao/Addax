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

import com.wgzhao.addax.core.exception.AddaxException;

import java.util.Locale;

import static com.wgzhao.addax.core.spi.ErrorCode.ILLEGAL_VALUE;

/** Supported Elasticsearch / OpenSearch {@code search_type} values. */
public enum SearchType
{
    DFS_QUERY_THEN_FETCH("dfs_query_then_fetch"),
    QUERY_THEN_FETCH("query_then_fetch");

    private final String value;

    SearchType(String value)
    {
        this.value = value;
    }

    public String getValue()
    {
        return value;
    }

    public static SearchType fromString(String raw)
    {
        if (raw == null || raw.isBlank()) {
            return DFS_QUERY_THEN_FETCH;
        }
        String normalized = raw.trim().toLowerCase(Locale.ROOT);
        for (SearchType type : values()) {
            if (type.value.equals(normalized)) {
                return type;
            }
        }
        throw AddaxException.asAddaxException(ILLEGAL_VALUE,
                String.format("Unsupported searchType [%s]: Elasticsearch 7+/OpenSearch only supports dfs_query_then_fetch and query_then_fetch", raw));
    }
}
