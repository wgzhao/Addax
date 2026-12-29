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

package com.wgzhao.addax.rdbms.reader.util;

import com.wgzhao.addax.rdbms.util.DataBaseType;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class SingleTableSplitUtilTest
{
    @Test
    void testFirstCharDiffByOneProducesStrictlyIncreasingPoints()
    {
        String min = "00000001";
        String max = "19999999";
        List<Object> points = SingleTableSplitUtil.calculateStringSplitPoints(min, max, 39);

        assertEquals(39, points.size());
        assertStrictlyIncreasingInRange(min, max, points);
        for (Object point : points) {
            assertEquals(8, point.toString().length());
        }
    }

    @Test
    void testFirstCharDiffByOneGeneralStrings()
    {
        String min = "0abc123";
        String max = "1xyz789";
        List<Object> points = SingleTableSplitUtil.calculateStringSplitPoints(min, max, 39);

        assertEquals(39, points.size());
        assertStrictlyIncreasingInRange(min, max, points);
    }

    @Test
    void testFirstCharDiffSmallerThanSplitCount()
    {
        String min = "0a";
        String max = "9z";
        List<Object> points = SingleTableSplitUtil.calculateStringSplitPoints(min, max, 39);

        assertEquals(39, points.size());
        assertStrictlyIncreasingInRange(min, max, points);
    }

    @Test
    void testEqualLengthNumericStringsWithPrefixPreserveLeadingZeros()
    {
        String min = "ORD_0001";
        String max = "ORD_1000";
        List<Object> points = SingleTableSplitUtil.calculateStringSplitPoints(min, max, 9);

        assertEquals(9, points.size());
        assertStrictlyIncreasingInRange(min, max, points);
        assertEquals("ORD_0100", points.get(0));
        assertEquals("ORD_0900", points.get(8));
    }

    @Test
    void testSmallNumericRangeCapsAtAvailableInteriorValues()
    {
        String min = "000";
        String max = "005";
        List<Object> points = SingleTableSplitUtil.calculateStringSplitPoints(min, max, 39);

        assertEquals(List.of("001", "002", "003", "004"), points);
        assertStrictlyIncreasingInRange(min, max, points);
    }

    @Test
    void testAdjacentNumericStringsFallbackToSingleSplit()
    {
        List<Object> points = SingleTableSplitUtil.calculateStringSplitPoints("000", "001", 39);
        assertTrue(points.isEmpty());

        MinMaxPackage pkg = new MinMaxPackage();
        pkg.setType(MinMaxPackage.PkType.STRING);
        pkg.setMin("000");
        pkg.setMax("001");
        List<String> ranges = SingleTableSplitUtil.genAllTypePkRangeWhereClause("id", pkg, points);
        assertEquals(List.of("id >= '000' AND id <= '001'"), ranges);
    }

    @Test
    void testPrefixStrings()
    {
        String min = "abc";
        String max = "abc0000";
        List<Object> points = SingleTableSplitUtil.calculateStringSplitPoints(min, max, 5);

        assertEquals(List.of("abc0", "abc00", "abc000"), points);
        assertStrictlyIncreasingInRange(min, max, points);
    }

    @Test
    void testUuidStringsWithHyphens()
    {
        String min = "00000000-0000-0000-0000-000000000000";
        String max = "1fffffff-ffff-ffff-ffff-ffffffffffff";
        List<Object> points = SingleTableSplitUtil.calculateStringSplitPoints(min, max, 39);

        assertEquals(39, points.size());
        assertStrictlyIncreasingInRange(min, max, points);
    }

    @Test
    void testShortStringsExtendWindowInsteadOfDuplicating()
    {
        String min = "a";
        String max = "c";
        List<Object> points = SingleTableSplitUtil.calculateStringSplitPoints(min, max, 39);

        assertEquals(39, points.size());
        assertStrictlyIncreasingInRange(min, max, points);
    }

    @Test
    void testDegenerateInputsReturnEmpty()
    {
        assertTrue(SingleTableSplitUtil.calculateStringSplitPoints("abc", "abc", 10).isEmpty());
        assertTrue(SingleTableSplitUtil.calculateStringSplitPoints("xyz", "abc", 10).isEmpty());
        assertTrue(SingleTableSplitUtil.calculateStringSplitPoints("abc", "xyz", 0).isEmpty());
        assertTrue(SingleTableSplitUtil.calculateStringSplitPoints(null, "xyz", 10).isEmpty());
    }

    @Test
    void testBuildStringSplitPointQueryUsesUnion()
    {
        String sql = SingleTableSplitUtil.buildStringSplitPointQuery("id", DataBaseType.MySql, List.of("001", "002"));
        assertTrue(sql.contains(" UNION "));
        assertFalse(sql.contains("UNION ALL"));
    }

    private static void assertStrictlyIncreasingInRange(String min, String max, List<Object> points)
    {
        String prev = min;
        for (Object obj : points) {
            String current = obj.toString();
            assertTrue(current.compareTo(prev) > 0,
                    "Expected split point '" + current + "' to be strictly greater than '" + prev + "'");
            assertTrue(current.compareTo(max) < 0,
                    "Expected split point '" + current + "' to be strictly less than '" + max + "'");
            prev = current;
        }
    }
}
