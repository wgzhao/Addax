/*
 *
 *  * Licensed to the Apache Software Foundation (ASF) under one
 *  * or more contributor license agreements.  See the NOTICE file
 *  * distributed with this work for additional information
 *  * regarding copyright ownership.  The ASF licenses this file
 *  * to you under the Apache License, Version 2.0 (the
 *  * "License"); you may not use this file except in compliance
 *  * with the License.  You may obtain a copy of the License at
 *  *
 *  *   http://www.apache.org/licenses/LICENSE-2.0
 *  *
 *  * Unless required by applicable law or agreed to in writing,
 *  * software distributed under the License is distributed on an
 *  * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 *  * KIND, either express or implied.  See the License for the
 *  * specific language governing permissions and limitations
 *  * under the License.
 *
 */

package com.wgzhao.addax.plugin.reader.streamreader.util;

import java.math.BigDecimal;
import java.util.random.RandomGenerator;

/** Geo Util. */
public final class GeoUtil
{
    private static final int COORD_SCALE = 7;
    private static final long LAT_MIN_SCALED = -900_000_000L;
    private static final long LAT_MAX_SCALED = 900_000_000L;
    private static final long LNG_MIN_SCALED = -1_800_000_000L;
    private static final long LNG_MAX_SCALED = 1_800_000_000L;

    private GeoUtil() {}

    /** Latitude in [-90, 90) with 7 decimal places. */
    public static BigDecimal latitude(RandomGenerator rng)
    {
        // Sample directly in fixed-point units to avoid floating-point rounding bias and upper-bound overflow.
        return BigDecimal.valueOf(rng.nextLong(LAT_MIN_SCALED, LAT_MAX_SCALED), COORD_SCALE);
    }

    /** Longitude in [-180, 180) with 7 decimal places. */
    public static BigDecimal longitude(RandomGenerator rng)
    {
        return BigDecimal.valueOf(rng.nextLong(LNG_MIN_SCALED, LNG_MAX_SCALED), COORD_SCALE);
    }
}
