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

package com.wgzhao.addax.plugin.reader.cassandrareader;

import com.wgzhao.addax.core.base.Key;

/** My Key configuration keys. */
public final class MyKey
        extends Key
{
    private MyKey()
    {
    }

    /** Host. */
    public static final String HOST = "host";
    /** Port. */
    public static final String PORT = "port";
    /** Use SSL. */
    public static final String USE_SSL = "useSSL";
    /** Keyspace. */
    public static final String KEYSPACE = "keyspace";
    /** Allow filtering. */
    public static final String ALLOW_FILTERING = "allowFiltering";
    /** Consistency level. */
    public static final String CONSISTENCY_LEVEL = "consistencyLevel";
    /** Min token. */
    public static final String MIN_TOKEN = "minToken";
    /** Max token. */
    public static final String MAX_TOKEN = "maxToken";
}
