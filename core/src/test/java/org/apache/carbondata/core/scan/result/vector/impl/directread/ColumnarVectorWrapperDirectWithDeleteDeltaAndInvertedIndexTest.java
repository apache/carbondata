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

package org.apache.carbondata.core.scan.result.vector.impl.directread;

import java.util.BitSet;

import org.apache.carbondata.core.metadata.datatype.DataTypes;
import org.apache.carbondata.core.scan.result.vector.impl.CarbonColumnVectorImpl;

import org.junit.Assert;
import org.junit.Test;

public class ColumnarVectorWrapperDirectWithDeleteDeltaAndInvertedIndexTest {

  @Test
  public void testConvertDateVectorWithDeleteDeltaAndInvertedIndex() {
    int batchSize = 4;
    // sorted position -> original row id
    int[] invertedIndex = new int[] { 2, 0, 3, 1 };
    BitSet deletedRows = new BitSet(batchSize);
    // original row 1 is deleted
    deletedRows.set(1);
    BitSet nullBits = new BitSet(batchSize);
    CarbonColumnVectorImpl actualVector = new CarbonColumnVectorImpl(batchSize, DataTypes.DATE);
    ColumnarVectorWrapperDirectWithDeleteDeltaAndInvertedIndex wrapper =
        new ColumnarVectorWrapperDirectWithDeleteDeltaAndInvertedIndex(actualVector, deletedRows,
            invertedIndex, nullBits, false, false);
    // values in sorted order correspond to original rows 2 -> 10, 0 -> 20, 3 -> 30
    wrapper.putInt(0, 10);
    wrapper.putInt(1, 20);
    wrapper.putInt(2, 30);
    wrapper.convert();

    // remaining original rows in order are row 0 -> 20, row 2 -> 10, row 3 -> 30
    Assert.assertEquals(20, actualVector.getData(0));
    Assert.assertEquals(10, actualVector.getData(1));
    Assert.assertEquals(30, actualVector.getData(2));
  }

  @Test
  public void testGetDataArrayForDateVector() {
    CarbonColumnVectorImpl vector = new CarbonColumnVectorImpl(2, DataTypes.DATE);
    vector.putInt(0, 5);
    vector.putInt(1, 7);
    Object dataArray = vector.getDataArray();
    Assert.assertTrue(dataArray instanceof int[]);
    Assert.assertArrayEquals(new int[] { 5, 7 }, (int[]) dataArray);
  }
}
