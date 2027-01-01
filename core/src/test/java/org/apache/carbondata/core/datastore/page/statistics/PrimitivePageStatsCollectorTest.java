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

package org.apache.carbondata.core.datastore.page.statistics;

import org.apache.carbondata.core.metadata.datatype.DataTypes;

import org.junit.Assert;
import org.junit.Test;

public class PrimitivePageStatsCollectorTest {

  @Test
  public void testFloatMinMaxWithNegativeValues() {
    PrimitivePageStatsCollector collector =
        PrimitivePageStatsCollector.newInstance(DataTypes.FLOAT);
    collector.update(-5.0f);
    collector.update(-3.0f);
    collector.update(-1.0f);
    Assert.assertEquals(-5.0f, ((Float) collector.getMin()).floatValue(), 0.0f);
    Assert.assertEquals(-1.0f, ((Float) collector.getMax()).floatValue(), 0.0f);
  }

  @Test
  public void testFloatMinMaxWithPositiveValues() {
    PrimitivePageStatsCollector collector =
        PrimitivePageStatsCollector.newInstance(DataTypes.FLOAT);
    collector.update(1.0f);
    collector.update(3.0f);
    collector.update(2.0f);
    Assert.assertEquals(1.0f, ((Float) collector.getMin()).floatValue(), 0.0f);
    Assert.assertEquals(3.0f, ((Float) collector.getMax()).floatValue(), 0.0f);
  }

  @Test
  public void testDoubleMinMaxWithNegativeValues() {
    PrimitivePageStatsCollector collector =
        PrimitivePageStatsCollector.newInstance(DataTypes.DOUBLE);
    collector.update(-5.0d);
    collector.update(-1.0d);
    Assert.assertEquals(-5.0d, ((Double) collector.getMin()).doubleValue(), 0.0d);
    Assert.assertEquals(-1.0d, ((Double) collector.getMax()).doubleValue(), 0.0d);
  }
}
