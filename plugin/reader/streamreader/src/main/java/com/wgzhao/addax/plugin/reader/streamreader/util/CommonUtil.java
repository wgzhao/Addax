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

import java.util.random.RandomGenerator;

/**
 * Common Util.
 * <p>
 * Every method takes the generator of its caller instead of keeping one of its own: the plugin
 * builds each record inside one of the concurrently running task threads, so a shared generator
 * would be both a thread safety problem and a source of correlated values.
 */
public final class CommonUtil
{
    private static final char[] ALPHANUMERIC =
            "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz".toCharArray();

    private CommonUtil() {}

    /**
     * generate a random digital string with specified length
     * <pre>
     * randomDigitalString(10): 1928128281
     * </pre>
     *
     * @param rng the random generator of the caller
     * @param length the number of digital
     * @return digital string with length, null will be returned if length less than 1
     */
    public static String randomDigitalString(RandomGenerator rng, int length)
    {
        if (length < 1) {
            return null;
        }
        return randomNumeric(rng, length);
    }

    /** Randomdigitalstring. */
    public static String randomDigitalString(RandomGenerator rng, int length, int origin, int bound)
    {
        if (length < 1 || bound <= origin) {
            return null;
        }
        StringBuilder sb = new StringBuilder(length);
        for (int i = 0; i < length; i++) {
            sb.append(rng.nextInt(origin, bound));
        }
        return sb.toString();
    }

    /** Generate a random ASCII decimal digit string using the caller's generator. */
    public static String randomNumeric(RandomGenerator rng, int length)
    {
        if (length <= 0) {
            return "";
        }
        char[] buf = new char[length];
        for (int i = 0; i < length; i++) {
            buf[i] = (char) ('0' + rng.nextInt(10));
        }
        return new String(buf);
    }

    /** Generate a random ASCII alphanumeric string using the caller's generator. */
    public static String randomAlphanumeric(RandomGenerator rng, int length)
    {
        if (length <= 0) {
            return "";
        }
        char[] buf = new char[length];
        for (int i = 0; i < length; i++) {
            buf[i] = ALPHANUMERIC[rng.nextInt(ALPHANUMERIC.length)];
        }
        return new String(buf);
    }

    /** Generate random ASCII alphanumeric bytes directly without intermediate String encoding. */
    public static byte[] randomAlphanumericBytes(RandomGenerator rng, int length)
    {
        if (length <= 0) {
            return new byte[0];
        }
        byte[] buf = new byte[length];
        for (int i = 0; i < length; i++) {
            buf[i] = (byte) ALPHANUMERIC[rng.nextInt(ALPHANUMERIC.length)];
        }
        return buf;
    }

    /** Randchoose. */
    public static String randChoose(RandomGenerator rng, String[] container)
    {
        return container[rng.nextInt(container.length)];
    }
}
