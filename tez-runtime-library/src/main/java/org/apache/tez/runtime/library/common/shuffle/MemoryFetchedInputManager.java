/**
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.tez.runtime.library.common.shuffle;

import java.util.concurrent.atomic.AtomicInteger;

import org.apache.tez.runtime.library.api.KeyValueReaderEdge.BufferLease;

public final class MemoryFetchedInputManager {

  public byte[] requestBytes(long actualSize) {
    assert actualSize <= Integer.MAX_VALUE;
    return new byte[(int) actualSize];
  }

  public void returnBytes(byte[] bytes) {
    // This phase allocates exact-size arrays and lets GC reclaim them.
  }

  static final class Lease implements BufferLease {
    private final MemoryFetchedInputManager manager;
    private final byte[] bytes;
    private final AtomicInteger holders = new AtomicInteger(1);
    // The final release observes discard writes through the atomic decrements of holders.
    private boolean discarded;

    Lease(MemoryFetchedInputManager manager, byte[] bytes) {
      this.manager = manager;
      this.bytes = bytes;
    }

    @Override
    public void retain() {
      int previous = holders.getAndIncrement();
      assert previous > 0;
    }

    @Override
    public void release() {
      int remaining = holders.decrementAndGet();
      assert remaining >= 0;
      if (remaining == 0 && !discarded) {
        manager.returnBytes(bytes);
      }
    }

    @Override
    public void discard() {
      discarded = true;
      release();
    }
  }
}
