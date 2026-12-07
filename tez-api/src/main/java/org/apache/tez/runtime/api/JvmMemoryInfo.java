/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.
 * See the NOTICE file distributed with this work for additional information
 * regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.tez.runtime.api;

import java.lang.management.ManagementFactory;

import com.sun.management.HotSpotDiagnosticMXBean;
import sun.misc.Unsafe;

public final class JvmMemoryInfo {

  private static final int G1_HEAP_REGION_SIZE;

  static {
    HotSpotDiagnosticMXBean vm = ManagementFactory.getPlatformMXBean(HotSpotDiagnosticMXBean.class);
    G1_HEAP_REGION_SIZE = Boolean.parseBoolean(vm.getVMOption("UseG1GC").getValue())
        ? Integer.parseInt(vm.getVMOption("G1HeapRegionSize").getValue()) : 0;
    System.out.println("G1_HEAP_REGION_SIZE=" + G1_HEAP_REGION_SIZE);
  }

  private JvmMemoryInfo() {
  }

  /** Returns the G1 heap region size in bytes, or zero for another collector. */
  public static int getG1HeapRegionSize() {
    return G1_HEAP_REGION_SIZE;
  }

  /** Fits a target byte-array capacity to the G1 heap layout. */
  public static int fitByteArrayToG1Regions(int size) {
    int regionSize = getG1HeapRegionSize();
    if (regionSize == 0) {
      return size;
    }

    int humongousThreshold = regionSize / 2;
    int arrayOverhead = Unsafe.ARRAY_BYTE_BASE_OFFSET;
    if (size <= humongousThreshold) {
      return Math.min(size, humongousThreshold - arrayOverhead);
    }

    // Fit the array and its header into the regions covered by the size target.
    long regionSpan = (long) Math.ceilDiv(size, regionSize) * regionSize;
    long capacity = regionSpan - arrayOverhead;
    assert capacity <= Integer.MAX_VALUE;
    return (int) capacity;
  }
}
