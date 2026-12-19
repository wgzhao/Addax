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

package org.apache.hadoop.shaded.com.google.common.collect;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Minimal shim for {@code delta-kernel-defaults}'s {@code ParquetStatsReader}.
 */
public final class ImmutableMultimap<K, V>
        implements Multimap<K, V>
{
    private final Map<K, List<V>> entries;

    private ImmutableMultimap(Map<K, List<V>> entries)
    {
        this.entries = entries;
    }

    public static <K, V> Builder<K, V> builder()
    {
        return new Builder<>();
    }

    @Override
    public Set<K> keySet()
    {
        return entries.keySet();
    }

    @Override
    public Collection<V> get(K key)
    {
        return entries.getOrDefault(key, Collections.emptyList());
    }

    public static final class Builder<K, V>
    {
        private final Map<K, List<V>> map = new LinkedHashMap<>();

        public Builder<K, V> put(K key, V value)
        {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(value, "value");
            map.computeIfAbsent(key, k -> new ArrayList<>()).add(value);
            return this;
        }

        public ImmutableMultimap<K, V> build()
        {
            Map<K, List<V>> frozen = new LinkedHashMap<>(map.size());
            for (Map.Entry<K, List<V>> entry : map.entrySet()) {
                frozen.put(entry.getKey(), Collections.unmodifiableList(new ArrayList<>(entry.getValue())));
            }
            return new ImmutableMultimap<>(Collections.unmodifiableMap(frozen));
        }
    }
}
