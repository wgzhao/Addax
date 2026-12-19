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

package com.wgzhao.addax.plugin.writer.bigquerywriter;

import com.wgzhao.addax.core.base.Key;

/**
 * Configuration keys for BigQueryWriter.
 */
public final class BigQueryWriterKey
        extends Key
{
    public static final String PROJECT_ID = "projectId";
    public static final String DATASET = "dataset";
    public static final String LOCATION = "location";
    public static final String ENDPOINT = "endpoint";
    public static final String CREDENTIALS_FILE = "credentialsFile";
    public static final String CREDENTIALS_JSON = "credentialsJson";
    public static final String MAX_BAD_RECORDS = "maxBadRecords";
    public static final String IGNORE_UNKNOWN_VALUES = "ignoreUnknownValues";

    public static final int DEFAULT_BATCH_SIZE = 10_000;
    public static final long DEFAULT_BATCH_BYTE_SIZE = 32L * 1024L * 1024L;
    public static final int DEFAULT_MAX_BAD_RECORDS = 0;

    private BigQueryWriterKey()
    {
    }
}
