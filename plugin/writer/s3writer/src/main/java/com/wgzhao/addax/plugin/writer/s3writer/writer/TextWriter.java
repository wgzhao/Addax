/*
 *  Licensed to the Apache Software Foundation (ASF) under one
 *  or more contributor license agreements.  See the NOTICE file
 *  distributed with this work for additional information
 *  regarding copyright ownership.  The ASF licenses this file
 *  to you under the Apache License, Version 2.0 (the
 *  "License"); you may not use this file except in compliance
 *  with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing,
 *  software distributed under the License is distributed on an
 *  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  KIND, either express or implied.  See the License for the
 *  specific language governing permissions and limitations
 *  under the License.
 */

package com.wgzhao.addax.plugin.writer.s3writer.writer;

import com.wgzhao.addax.core.base.Key;
import com.wgzhao.addax.core.plugin.RecordReceiver;
import com.wgzhao.addax.core.plugin.TaskPluginCollector;
import com.wgzhao.addax.core.util.Configuration;
import com.wgzhao.addax.storage.writer.StorageWriterUtil;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompletedMultipartUpload;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;

import java.io.ByteArrayOutputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/** Text Writer. */
public class TextWriter
        implements IFormatWriter
{
    private static final Logger LOG = LoggerFactory.getLogger(TextWriter.class);
    private char fieldDelimiter;
    private String nullFormat;
    private String dateFormat;
    private String encoding;
    private String bucket;
    private String object;
    private int maxFileSize;
    private List<String> header;
    private S3Client s3Client;

    /** Textwriter. */
    public TextWriter()
    {
    }

    /** Returns the fielddelimiter. */
    public char getFieldDelimiter()
    {
        return fieldDelimiter;
    }

    /** Sets the fielddelimiter. */
    public TextWriter setFieldDelimiter(char fieldDelimiter)
    {
        this.fieldDelimiter = fieldDelimiter;
        return this;
    }

    /** Returns the nullformat. */
    public String getNullFormat()
    {
        return nullFormat;
    }

    /** Sets the nullformat. */
    public TextWriter setNullFormat(String nullFormat)
    {
        this.nullFormat = nullFormat;
        return this;
    }

    /** Returns the dateformat. */
    public String getDateFormat()
    {
        return dateFormat;
    }

    /** Sets the dateformat. */
    public TextWriter setDateFormat(String dateFormat)
    {
        this.dateFormat = dateFormat;
        return this;
    }

    /** Returns the encoding. */
    public String getEncoding()
    {
        return encoding;
    }

    /** Sets the encoding. */
    public TextWriter setEncoding(String encoding)
    {
        this.encoding = encoding;
        return this;
    }

    /** Returns the bucket. */
    public String getBucket()
    {
        return bucket;
    }

    /** Sets the bucket. */
    public TextWriter setBucket(String bucket)
    {
        this.bucket = bucket;
        return this;
    }

    /** Returns the object. */
    public String getObject()
    {
        return object;
    }

    /** Sets the object. */
    public TextWriter setObject(String object)
    {
        this.object = object;
        return this;
    }

    /** Returns the maxfilesize. */
    public int getMaxFileSize()
    {
        return maxFileSize;
    }

    /** Sets the maxfilesize. */
    public TextWriter setMaxFileSize(int maxFileSize)
    {
        this.maxFileSize = maxFileSize;
        return this;
    }

    /** Returns the header. */
    public List<String> getHeader()
    {
        return header;
    }

    /** Sets the header. */
    public TextWriter setHeader(List<String> header)
    {
        this.header = header;
        return this;
    }

    /** Returns the s3client. */
    public S3Client getS3Client()
    {
        return s3Client;
    }

    /** Sets the s3client. */
    public TextWriter setS3Client(S3Client s3Client)
    {
        this.s3Client = s3Client;
        return this;
    }

    @Override
    public void init(Configuration config)
    {

    }

    @Override
    public void write(RecordReceiver lineReceiver, Configuration config, TaskPluginCollector taskPluginCollector)
    {
        Configuration streamConfig = config == null ? Configuration.newDefault() : config.clone();
        if (StringUtils.isBlank(streamConfig.getString(Key.ENCODING)) && StringUtils.isNotBlank(this.encoding)) {
            streamConfig.set(Key.ENCODING, this.encoding);
        }
        if (streamConfig.getString(Key.NULL_FORMAT) == null && this.nullFormat != null) {
            streamConfig.set(Key.NULL_FORMAT, this.nullFormat);
        }
        if (StringUtils.isBlank(streamConfig.getString(Key.DATE_FORMAT)) && StringUtils.isNotBlank(this.dateFormat)) {
            streamConfig.set(Key.DATE_FORMAT, this.dateFormat);
        }
        if (streamConfig.getString(Key.FIELD_DELIMITER) == null && this.fieldDelimiter != 0) {
            streamConfig.set(Key.FIELD_DELIMITER, String.valueOf(this.fieldDelimiter));
        }
        if (streamConfig.get(Key.HEADER) == null && this.header != null) {
            streamConfig.set(Key.HEADER, this.header);
        }

        // Delegate formatting to StorageWriterUtil so CSV quoting and date/null handling match S3Reader
        S3MultipartOutputStream s3Output = new S3MultipartOutputStream();
        try {
            StorageWriterUtil.writeToStream(lineReceiver, s3Output, streamConfig, object, taskPluginCollector);
            s3Output.complete();
        }
        catch (RuntimeException e) {
            s3Output.abort();
            throw e;
        }
    }

    /**
     * Streams encoded bytes to S3 using multipart upload without publishing partial objects on failure.
     */
    private final class S3MultipartOutputStream
            extends OutputStream
    {
        private static final int PART_SIZE = 10 * 1024 * 1024;
        private final ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        private final List<CompletedPart> completedParts = new ArrayList<>();
        private String uploadId;
        private int nextPartNumber = 1;
        private boolean failed;

        @Override
        public void write(int b)
        {
            if (failed) {
                return;
            }
            buffer.write(b);
            if (buffer.size() >= PART_SIZE) {
                uploadBuffer();
            }
        }

        @Override
        public void write(byte[] b, int off, int len)
        {
            Objects.checkFromIndexSize(off, len, b.length);
            if (failed || len == 0) {
                return;
            }
            int remaining = len;
            int offset = off;
            while (remaining > 0) {
                int space = PART_SIZE - buffer.size();
                int chunk = Math.min(remaining, space);
                buffer.write(b, offset, chunk);
                offset += chunk;
                remaining -= chunk;
                if (buffer.size() >= PART_SIZE) {
                    uploadBuffer();
                }
            }
        }

        @Override
        public void close()
        {
            // Keep completion explicit outside close() so an exception during writeToStream
            // never publishes an incomplete object when try-with-resources closes the writer.
        }

        private void uploadBuffer()
        {
            if (buffer.size() == 0) {
                return;
            }
            try {
                if (uploadId == null) {
                    CreateMultipartUploadResponse response = s3Client.createMultipartUpload(
                            CreateMultipartUploadRequest.builder()
                                    .bucket(bucket)
                                    .key(object)
                                    .build());
                    uploadId = response.uploadId();
                }
                int partNumber = nextPartNumber++;
                String etag = s3Client.uploadPart(
                        UploadPartRequest.builder()
                                .bucket(bucket)
                                .key(object)
                                .uploadId(uploadId)
                                .partNumber(partNumber)
                                .build(),
                        RequestBody.fromBytes(buffer.toByteArray())).eTag();
                completedParts.add(CompletedPart.builder().partNumber(partNumber).eTag(etag).build());
                buffer.reset();
            }
            catch (RuntimeException e) {
                failed = true;
                throw e;
            }
        }

        void complete()
        {
            uploadBuffer();
            if (completedParts.isEmpty()) {
                LOG.info("no content do write");
                return;
            }
            s3Client.completeMultipartUpload(
                    CompleteMultipartUploadRequest.builder()
                            .bucket(bucket)
                            .key(object)
                            .uploadId(uploadId)
                            .multipartUpload(CompletedMultipartUpload.builder().parts(completedParts).build())
                            .build());
            LOG.info("end do write");
        }

        void abort()
        {
            if (uploadId == null) {
                return;
            }
            try {
                s3Client.abortMultipartUpload(
                        AbortMultipartUploadRequest.builder()
                                .bucket(bucket)
                                .key(object)
                                .uploadId(uploadId)
                                .build());
            }
            catch (RuntimeException e) {
                LOG.warn("Failed to abort multipart upload [{}] for s3://{}/{}", uploadId, bucket, object, e);
            }
        }
    }
}
