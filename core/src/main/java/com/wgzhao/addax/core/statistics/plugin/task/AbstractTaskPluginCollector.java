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

package com.wgzhao.addax.core.statistics.plugin.task;

import com.wgzhao.addax.core.constant.PluginType;
import com.wgzhao.addax.core.element.Record;
import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.plugin.TaskPluginCollector;
import com.wgzhao.addax.core.util.Configuration;
import com.wgzhao.addax.core.util.ErrorRecordChecker;
import com.wgzhao.addax.core.util.container.CoreConstant;
import com.wgzhao.addax.core.statistics.communication.Communication;
import com.wgzhao.addax.core.statistics.communication.CommunicationTool;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.function.LongSupplier;

import static com.wgzhao.addax.core.spi.ErrorCode.RUNTIME_ERROR;

/**
 * Created by jingxing on 14-9-11.
 */
public abstract class AbstractTaskPluginCollector
        extends TaskPluginCollector
{
    private static final Logger LOG = LoggerFactory.getLogger(AbstractTaskPluginCollector.class);

    private final Communication communication;

    private final Configuration configuration;

    private final PluginType pluginType;

    private ErrorRecordChecker errorRecordChecker;

    private LongSupplier errorRecordCountSupplier;

    /** Abstracttaskplugincollector. */
    public AbstractTaskPluginCollector(Configuration conf, Communication communication, PluginType type)
    {
        this.configuration = conf;
        this.communication = communication;
        this.pluginType = type;

        Long recordLimit = conf == null ? null : conf.getLong(CoreConstant.JOB_SETTING_ERROR_LIMIT_RECORD);
        this.errorRecordChecker = recordLimit == null ? null : new ErrorRecordChecker(recordLimit, null);
        this.errorRecordCountSupplier = () -> CommunicationTool.getTotalErrorRecords(this.communication);
    }

    /**
     * Attach a job-wide error-record checker and live counter so a dirty record exceeding
     * {@code job.setting.errorLimit.record} aborts synchronously rather than waiting for
     * asynchronous container reporting and scheduler polling.
     */
    public void setErrorRecordLimitCheck(ErrorRecordChecker errorRecordChecker, LongSupplier errorRecordCountSupplier)
    {
        this.errorRecordChecker = errorRecordChecker;
        this.errorRecordCountSupplier = errorRecordCountSupplier != null
                ? errorRecordCountSupplier
                : () -> CommunicationTool.getTotalErrorRecords(this.communication);
    }

    /** Returns the communication. */
    public Communication getCommunication()
    {
        return communication;
    }

    /** Returns the configuration. */
    public Configuration getConfiguration()
    {
        return configuration;
    }

    /** Returns the plugintype. */
    public PluginType getPluginType()
    {
        return pluginType;
    }

    @Override
    public final void collectMessage(String key, String value)
    {
        this.communication.addMessage(key, value);
    }

    @Override
    public void collectDirtyRecord(Record dirtyRecord, Throwable t, String errorMessage)
    {

        if (null == dirtyRecord) {
            LOG.warn("The dirty record is null.");
            return;
        }

        if (this.pluginType == PluginType.READER) {
            this.communication.increaseCounter(CommunicationTool.READ_FAILED_RECORDS, 1);
            this.communication.increaseCounter(CommunicationTool.READ_FAILED_BYTES, dirtyRecord.getByteSize());
        }
        else if (this.pluginType.equals(PluginType.WRITER)) {
            this.communication.increaseCounter(CommunicationTool.WRITE_FAILED_RECORDS, 1);
            this.communication.increaseCounter(CommunicationTool.WRITE_FAILED_BYTES, dirtyRecord.getByteSize());
        }
        else {
            throw AddaxException.asAddaxException(RUNTIME_ERROR, "Unknown plugin type " + this.pluginType);
        }

        if (this.errorRecordChecker != null && this.errorRecordChecker.hasRecordLimit()) {
            this.errorRecordChecker.checkRecordLimit(this.errorRecordCountSupplier.getAsLong());
        }
    }
}
