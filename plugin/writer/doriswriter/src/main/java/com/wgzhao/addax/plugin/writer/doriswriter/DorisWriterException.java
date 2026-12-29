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

import java.io.IOException;
import java.util.Map;

/** Doris Writer Exception. */
public class DorisWriterException
        extends IOException
{

    private final Map<String, Object> response;
    private final boolean reCreateLabel;
    private final boolean retryable;

    /** Doriswriterexception. */
    public DorisWriterException(String message, Map<String, Object> response, boolean reCreateLabel)
    {
        this(message, response, reCreateLabel, true);
    }

    private DorisWriterException(String message, Map<String, Object> response, boolean reCreateLabel, boolean retryable)
    {
        super(message);
        this.response = response;
        this.reCreateLabel = reCreateLabel;
        this.retryable = retryable;
    }

    /** Creates the exception for a load whose outcome would not change by sending the batch again. */
    public static DorisWriterException notRetryable(String message, Map<String, Object> response)
    {
        return new DorisWriterException(message, response, false, false);
    }

    /** Needrecreatelabel. */
    public boolean needReCreateLabel()
    {
        return reCreateLabel;
    }

    /** Whether sending the batch again may succeed. */
    public boolean isRetryable()
    {
        return retryable;
    }
}
