/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.carbondata.core.scan.filter.executer;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.util.BitSet;

import org.apache.carbondata.core.constants.CarbonCommonConstants;
import org.apache.carbondata.core.datastore.chunk.DimensionColumnPage;
import org.apache.carbondata.core.datastore.chunk.impl.VariableLengthDimensionColumnPage;
import org.apache.carbondata.core.datastore.chunk.store.DimensionChunkStoreFactory.DimensionStoreType;

import org.junit.Assert;
import org.junit.Test;

public class RangeValueFilterExecutorImplTest {

  private static void setField(RangeValueFilterExecutorImpl executor, String name, Object value)
      throws Exception {
    Field field = RangeValueFilterExecutorImpl.class.getDeclaredField(name);
    field.setAccessible(true);
    field.set(executor, value);
  }

  @Test
  public void testFilteredIndexesForNoDictionaryExplicitSortedColumn() throws Exception {
    // original row order: "b", null, "d", "a", "c"
    // explicitly sorted row order: null, "a", "b", "c", "d"
    byte[][] sortedValues = new byte[][] {
        CarbonCommonConstants.MEMBER_DEFAULT_VAL_ARRAY,
        "a".getBytes(StandardCharsets.UTF_8),
        "b".getBytes(StandardCharsets.UTF_8),
        "c".getBytes(StandardCharsets.UTF_8),
        "d".getBytes(StandardCharsets.UTF_8)
    };
    // sorted position -> original row id
    int[] invertedIndex = new int[] { 1, 3, 0, 4, 2 };
    // original row id -> sorted position
    int[] invertedIndexReverse = new int[] { 2, 0, 4, 1, 3 };
    int numberOfRows = sortedValues.length;
    // variable length data is stored as <short length><data> for each row
    int dataLength = 0;
    for (byte[] value : sortedValues) {
      dataLength += CarbonCommonConstants.SHORT_SIZE_IN_BYTE + value.length;
    }
    byte[] data = new byte[dataLength];
    int offset = 0;
    for (byte[] value : sortedValues) {
      data[offset] = (byte) (value.length >>> 8);
      data[offset + 1] = (byte) value.length;
      System.arraycopy(value, 0, data, offset + CarbonCommonConstants.SHORT_SIZE_IN_BYTE,
          value.length);
      offset += CarbonCommonConstants.SHORT_SIZE_IN_BYTE + value.length;
    }
    DimensionColumnPage page = new VariableLengthDimensionColumnPage(data, invertedIndex,
        invertedIndexReverse, numberOfRows, DimensionStoreType.VARIABLE_SHORT_LENGTH, null, null,
        dataLength);

    RangeValueFilterExecutorImpl executor = new RangeValueFilterExecutorImpl();
    setField(executor, "filterRangesValues", new byte[][] {
        "a".getBytes(StandardCharsets.UTF_8),
        "c".getBytes(StandardCharsets.UTF_8)
    });
    // block min ("a") is >= filter min, so the scan starts from the first sorted row
    setField(executor, "startBlockMinIsDefaultStart", true);
    Method getFilteredIndexes = RangeValueFilterExecutorImpl.class
        .getDeclaredMethod("getFilteredIndexes", DimensionColumnPage.class, int.class);
    getFilteredIndexes.setAccessible(true);
    BitSet result = (BitSet) getFilteredIndexes.invoke(executor, page, numberOfRows);

    // rows with values in ["a", "c"] are original rows 0 ("b"), 3 ("a") and 4 ("c");
    // the null row (original row 1) must be excluded
    BitSet expected = new BitSet(numberOfRows);
    expected.set(0);
    expected.set(3);
    expected.set(4);
    Assert.assertEquals(expected, result);
  }
}
