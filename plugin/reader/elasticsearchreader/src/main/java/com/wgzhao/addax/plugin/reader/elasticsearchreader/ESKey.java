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

import com.google.gson.Gson;
import com.wgzhao.addax.core.util.Configuration;
import org.apache.commons.lang3.StringUtils;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.wgzhao.addax.core.spi.ErrorCode.CONFIG_ERROR;

/** ESKey configuration keys. */
public final class ESKey
{
    /** Search key. */
    public static final String SEARCH_KEY = "search";

    private ESKey() {}

    /** Returns the searchtype. */
    public static SearchType getSearchType(Configuration conf)
    {
        String searchType = conf.getString("searchType", SearchType.DFS_QUERY_THEN_FETCH.getValue());
        return SearchType.fromString(searchType);
    }

    /** Returns the endpoint. */
    public static String getEndpoint(Configuration conf)
    {
        return conf.getNecessaryValue("endpoint", CONFIG_ERROR);
    }

    /** Returns the accessid. */
    public static String getAccessID(Configuration conf)
    {
        return conf.getString("accessId", "");
    }

    /** Returns the accesskey. */
    public static String getAccessKey(Configuration conf)
    {
        return conf.getString("accessKey", "");
    }

    /** Returns username, falling back to legacy accessId for backward compatibility. */
    public static String getUsername(Configuration conf)
    {
        String username = conf.getString("username", "");
        return StringUtils.isNotEmpty(username) ? username : getAccessID(conf);
    }

    /** Returns password, falling back to legacy accessKey for backward compatibility. */
    public static String getPassword(Configuration conf)
    {
        String password = conf.getString("password", "");
        return StringUtils.isNotEmpty(password) ? password : getAccessKey(conf);
    }

    /** Returns the Elasticsearch API key (either base64-encoded or {@code id:api_key}). */
    public static String getApiKey(Configuration conf)
    {
        return conf.getString("apiKey", "");
    }

    /** Returns the Bearer token (reads {@code bearerToken} with {@code token} as alias). */
    public static String getBearerToken(Configuration conf)
    {
        String bearer = conf.getString("bearerToken", "");
        return StringUtils.isNotEmpty(bearer) ? bearer : conf.getString("token", "");
    }

    /** Returns the batchsize. */
    public static int getBatchSize(Configuration conf)
    {
        return conf.getInt("batchSize", 1000);
    }

    /** Returns the read timeout in milliseconds (configured in seconds). */
    public static int getTimeout(Configuration conf)
    {
        return conf.getInt("timeout", 60) * 1000;
    }

    /** Returns the connect timeout in milliseconds (configured in seconds). */
    public static int getConnectTimeout(Configuration conf)
    {
        return conf.getInt("connectTimeout", 30) * 1000;
    }

    /** Checks whether the discovery condition holds. */
    public static boolean isDiscovery(Configuration conf)
    {
        return conf.getBool("discovery", false);
    }

    /** Checks whether the compression condition holds. */
    public static boolean isCompression(Configuration conf)
    {
        return conf.getBool("compression", true);
    }

    /** Checks whether the multithread condition holds. */
    public static boolean isMultiThread(Configuration conf)
    {
        return conf.getBool("multiThread", true);
    }

    /** Checks whether TLS certificate and hostname verification is enabled. */
    public static boolean isSslVerify(Configuration conf)
    {
        return conf.getBool("sslVerify", true);
    }

    /** Returns the PEM CA certificate file path for TLS verification. */
    public static String getCaCert(Configuration conf)
    {
        return conf.getString("caCert", "");
    }

    /** Returns the Java truststore file path for TLS verification. */
    public static String getTruststorePath(Configuration conf)
    {
        return conf.getString("truststorePath", "");
    }

    /** Returns the Java truststore password. */
    public static String getTruststorePassword(Configuration conf)
    {
        return conf.getString("truststorePassword", "");
    }

    /** Returns the Java truststore type (e.g. PKCS12, JKS). */
    public static String getTruststoreType(Configuration conf)
    {
        return conf.getString("truststoreType", "");
    }

    /** Returns the indexname. */
    public static String getIndexName(Configuration conf)
    {
        return conf.getNecessaryValue("index", CONFIG_ERROR);
    }

    /** Returns the legacy mapping type (ignored in ES 7+/OpenSearch). */
    public static String getType(Configuration conf)
    {
        return conf.getString("type", "");
    }

    /** Returns the headers. */
    public static Map<String, Object> getHeaders(Configuration conf)
    {
        return conf.getMap("headers", new HashMap<>());
    }

    /** Returns the query. */
    public static String getQuery(Configuration conf)
    {
        if (conf == null) {
            return null;
        }
        // The search configuration may be provided as a raw JSON string or as a nested configuration/map.
        Object searchObj = conf.get(SEARCH_KEY);
        if (searchObj == null) {
            return null;
        }
        if (searchObj instanceof String) {
            return (String) searchObj;
        }
        return new Gson().toJson(searchObj);
    }

    /** Returns the scroll keep-alive duration. */
    public static String getScroll(Configuration conf)
    {
        return conf.getString("scroll");
    }

    /** Returns the Point-in-Time (PIT) keep-alive duration. */
    public static String getPit(Configuration conf)
    {
        return conf.getString("pit");
    }

    /** Returns the column. */
    public static List<String> getColumn(Configuration conf)
    {
        return conf.getList("column", String.class);
    }

    /** Returns the filter. */
    public static String getFilter(Configuration conf)
    {
        return conf.getString("filter", null);
    }
}
