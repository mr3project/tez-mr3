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

import java.util.ArrayDeque;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.tez.runtime.library.api.KeyValueReaderEdge.BufferLease;

public final class MemoryFetchedInputManager {

  private static final int BUFFER_ALIGNMENT = 4 * 1024;
  public static final int MAX_INPUT_SIZE = Integer.MAX_VALUE & -BUFFER_ALIGNMENT;

  private final Map<Integer, ArrayDeque<byte[]>> idleBuffers = new HashMap<>();
  private final Map<Long, Long> activeInputThresholds = new HashMap<>();
  private long freeMemoryThreshold;
  private boolean closed;

  public byte[] requestBytes(long actualSize) {
    assert actualSize <= MAX_INPUT_SIZE;
    int capacity = (int) ((actualSize + BUFFER_ALIGNMENT - 1) & -BUFFER_ALIGNMENT);
    synchronized (this) {
      ArrayDeque<byte[]> buffers = idleBuffers.get(capacity / BUFFER_ALIGNMENT);
      if (buffers != null && !buffers.isEmpty()) {
        return buffers.removeLast();
      }
    }
    return new byte[capacity];
  }

  public synchronized void returnBytes(byte[] bytes) {
    assert bytes.length % BUFFER_ALIGNMENT == 0;
    if (!closed && Runtime.getRuntime().freeMemory() >= freeMemoryThreshold) {
      idleBuffers.computeIfAbsent(bytes.length / BUFFER_ALIGNMENT, sizeClass -> new ArrayDeque<>())
          .addLast(bytes);
    }
  }

  synchronized void registerInput(Long shuffleClientId, long threshold) {
    Long previous = activeInputThresholds.put(shuffleClientId, threshold);
    assert previous == null;
    freeMemoryThreshold = activeInputThresholds.size() == 1
        ? threshold : Math.max(freeMemoryThreshold, threshold);
  }

  synchronized void unregisterInput(Long shuffleClientId) {
    Long threshold = activeInputThresholds.remove(shuffleClientId);
    assert threshold != null;
    // Keep the last threshold when the worker has no active unordered inputs.
    if (threshold == freeMemoryThreshold && !activeInputThresholds.isEmpty()) {
      freeMemoryThreshold = Collections.max(activeInputThresholds.values());
    }
  }

  synchronized void trim() {
    if (Runtime.getRuntime().freeMemory() < freeMemoryThreshold) {
      idleBuffers.clear();
    }
    // TODO: Expire idle buffers after a period without reuse.
  }

  synchronized void close() {
    closed = true;
    idleBuffers.clear();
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
