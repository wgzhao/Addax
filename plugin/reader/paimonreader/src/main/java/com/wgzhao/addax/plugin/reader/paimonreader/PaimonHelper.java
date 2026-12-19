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

package com.wgzhao.addax.plugin.reader.paimonreader;

import com.wgzhao.addax.core.exception.AddaxException;
import com.wgzhao.addax.core.util.Configuration;
import org.apache.commons.lang3.StringUtils;
import org.apache.hadoop.security.UserGroupInformation;
import org.apache.paimon.catalog.Catalog;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.CatalogFactory;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.options.Options;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;

import static com.wgzhao.addax.core.base.Key.KERBEROS_KEYTAB_FILE_PATH;
import static com.wgzhao.addax.core.base.Key.KERBEROS_PRINCIPAL;
import static com.wgzhao.addax.core.spi.ErrorCode.CONFIG_ERROR;
import static com.wgzhao.addax.core.spi.ErrorCode.LOGIN_ERROR;

/** Helper for opening Apache Paimon catalogs and authenticating with Kerberos. */
public final class PaimonHelper
{
    private static final Logger LOG = LoggerFactory.getLogger(PaimonHelper.class);

    private PaimonHelper()
    {
    }

    /** Extracts and validates {@code paimonConfig} as Paimon {@link Options}. */
    public static Options getOptions(Configuration conf)
    {
        Map<String, Object> paimonConfig = conf.getMap("paimonConfig");
        if (paimonConfig == null || paimonConfig.isEmpty()) {
            throw AddaxException.asAddaxException(CONFIG_ERROR, "paimonConfig is required");
        }
        Options options = new Options();
        paimonConfig.forEach((k, v) -> {
            if (v != null) {
                options.set(k, String.valueOf(v));
            }
        });
        String warehouse = options.get("warehouse");
        if (StringUtils.isBlank(warehouse)) {
            throw AddaxException.asAddaxException(CONFIG_ERROR, "warehouse in paimonConfig is required");
        }
        return options;
    }

    /** Resolves and validates the target Paimon {@link Identifier} from {@code dbName} and {@code tableName}. */
    public static Identifier getIdentifier(Configuration conf)
    {
        String dbName = conf.getString("dbName");
        String tableName = conf.getString("tableName");
        if (StringUtils.isBlank(dbName)) {
            throw AddaxException.asAddaxException(CONFIG_ERROR, "dbName is required");
        }
        if (StringUtils.isBlank(tableName)) {
            throw AddaxException.asAddaxException(CONFIG_ERROR, "tableName is required");
        }
        return Identifier.create(dbName.trim(), tableName.trim());
    }

    /** Creates a Paimon {@link Catalog} and performs Kerberos login when configured. */
    public static Catalog openCatalog(Configuration conf)
    {
        Options options = getOptions(conf);
        CatalogContext context = getCatalogContext(options);
        if (isKerberos(options)) {
            String keytab = options.get(KERBEROS_KEYTAB_FILE_PATH);
            String principal = options.get(KERBEROS_PRINCIPAL);
            kerberosAuthentication(context.hadoopConf(), principal, keytab);
            LOG.info("kerberos authentication succeeded for principal [{}]", principal);
        }
        return CatalogFactory.createCatalog(context);
    }

    /** Builds a {@link CatalogContext}, attaching Hadoop configuration when needed. */
    public static CatalogContext getCatalogContext(Options options)
    {
        String warehouse = options.get("warehouse");
        if (needsHadoopConf(warehouse) || "hive".equalsIgnoreCase(options.get("metastore")) || isKerberos(options)) {
            org.apache.hadoop.conf.Configuration hadoopConf = new org.apache.hadoop.conf.Configuration();
            options.toMap().forEach(hadoopConf::set);
            UserGroupInformation.setConfiguration(hadoopConf);
            return CatalogContext.create(options, hadoopConf);
        }
        return CatalogContext.create(options);
    }

    public static boolean isKerberos(Options options)
    {
        return "kerberos".equalsIgnoreCase(options.get("hadoop.security.authentication"));
    }

    private static void kerberosAuthentication(
            org.apache.hadoop.conf.Configuration hadoopConf,
            String kerberosPrincipal,
            String kerberosKeytabFilePath)
    {
        if (StringUtils.isBlank(kerberosPrincipal) || StringUtils.isBlank(kerberosKeytabFilePath)) {
            throw AddaxException.asAddaxException(CONFIG_ERROR, String.format(
                    "kerberos authentication is configured but %s is missing",
                    StringUtils.isBlank(kerberosPrincipal) ? "hadoop.kerberos.principal" : "hadoop.kerberos.keytab"));
        }
        UserGroupInformation.setConfiguration(hadoopConf);
        try {
            UserGroupInformation.loginUserFromKeytab(kerberosPrincipal, kerberosKeytabFilePath);
        }
        catch (Exception e) {
            LOG.error("kerberos authentication failed, keytab file: [{}], principal: [{}]",
                    kerberosKeytabFilePath, kerberosPrincipal);
            throw AddaxException.asAddaxException(LOGIN_ERROR, e);
        }
    }

    /**
     * A warehouse with any scheme other than {@code file:} is reached through Hadoop, so it needs
     * a Hadoop configuration built from {@code paimonConfig}.
     */
    private static boolean needsHadoopConf(String warehouse)
    {
        int colon = warehouse.indexOf(':');
        if (colon <= 0) {
            return false;
        }
        return !"file".equalsIgnoreCase(warehouse.substring(0, colon));
    }
}
