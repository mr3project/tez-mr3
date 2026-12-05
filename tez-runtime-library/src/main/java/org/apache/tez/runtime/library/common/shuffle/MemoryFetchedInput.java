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

import java.io.InputStream;
import java.io.OutputStream;

import org.apache.hadoop.io.BoundedByteArrayOutputStream;
import org.apache.tez.common.io.NonSyncByteArrayInputStream;
import org.apache.tez.runtime.library.common.InputAttemptIdentifier;
import org.apache.tez.util.FastByteComparisons;

import org.apache.tez.common.Preconditions;

public class MemoryFetchedInput extends FetchedInput {

  private static final int MIN_CAPACITY = 1 << 10;
  private static final int MAX_POWER_OF_TWO_CAPACITY = 16 << 20;
  private static final int CAPACITY_INCREMENT = 4 << 20;

  private final int actualSize;
  private byte[] byteArray;

  // may throw OutOfMemoryError
  public MemoryFetchedInput(long actualSize,
      InputAttemptIdentifier inputAttemptIdentifier,
      FetchedInputCallback callbackHandler) {
    super(inputAttemptIdentifier, callbackHandler);
    int capacity = getRoundedCapacity(actualSize);
    this.actualSize = (int) actualSize;
    // Fetchers fill the payload before publishing the input. The padding stays unread.
    this.byteArray = (byte[]) FastByteComparisons.JDK_UNSAFE
        .allocateUninitializedArray(byte.class, capacity);
  }

  public static int getRoundedCapacity(long actualSize) {
    Preconditions.checkArgument(actualSize >= 0 && actualSize <= Integer.MAX_VALUE,
        "In-memory shuffle input length must fit in a byte array");
    if (actualSize <= MIN_CAPACITY) {
      return MIN_CAPACITY;
    }
    if (actualSize <= MAX_POWER_OF_TWO_CAPACITY) {
      return Integer.highestOneBit((int) actualSize - 1) << 1;
    }
    long capacity = ((actualSize + CAPACITY_INCREMENT - 1) / CAPACITY_INCREMENT) * CAPACITY_INCREMENT;
    // Use the exact length when the next size class exceeds the array length limit.
    return capacity <= Integer.MAX_VALUE ? (int) capacity : (int) actualSize;
  }

  @Override
  public ShuffleClient.Type getType() {
    return ShuffleClient.Type.MEMORY;
  }

  @Override
  public long getSize() {
    if (this.byteArray == null) {
      return 0;
    }
    return actualSize;
  }

  public int getCapacity() {
    byte[] buffer = byteArray;
    return buffer == null ? 0 : buffer.length;
  }

  @Override
  public OutputStream getOutputStream() {
    return new InMemoryBoundedByteArrayOutputStream(byteArray, actualSize);
  }

  @Override
  public InputStream getInputStream() {
    return new NonSyncByteArrayInputStream(byteArray, 0, actualSize);
  }

  /** Returns the backing array. Use {@link #getSize()} for the payload length. */
  public byte[] getBytes() {
    return byteArray;
  }
  
  @Override
  public void commit() {
    if (isState(State.PENDING)) {
      setState(State.COMMITTED);
      notifyFetchComplete();
    }
  }

  @Override
  public void abort() {
    if (isState(State.PENDING)) {
      setState(State.ABORTED);
      notifyFetchFailure();   // eventually calls allocator.cleanup()
      this.byteArray = null;  // because this FetchedInput is never used again
    }
  }
  
  @Override
  public void free() {
    Preconditions.checkState(isState(State.COMMITTED),
        "FetchedInput can only be freed after it is committed. If aborted, it is never added to completedInputs[].");
    setState(State.FREED);
    notifyFreedResource();   // eventually calls allocator.cleanup()
    // Set this to null AFTER notifyFreedResource() so the allocator can release the capacity.
    this.byteArray = null;
  }

  @Override
  public String toString() {
    return "MemoryFetchedInput [inputAttemptIdentifier="
        + getInputAttemptIdentifier() + ", size=" + getSize()
        + ", type=" + getType() + ", id="
        + getId() + ", state=" + getState() + "]";
  }

  private static class InMemoryBoundedByteArrayOutputStream extends BoundedByteArrayOutputStream {
    InMemoryBoundedByteArrayOutputStream(byte[] array, int actualSize) {
      super(array, 0, actualSize);
    }
  }
}
