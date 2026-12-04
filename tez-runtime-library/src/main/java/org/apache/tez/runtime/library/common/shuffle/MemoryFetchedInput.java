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
import org.apache.tez.runtime.library.api.KeyValueReaderEdge.BufferLease;
import org.apache.tez.runtime.library.common.InputAttemptIdentifier;

import org.apache.tez.common.Preconditions;

public class MemoryFetchedInput extends FetchedInput {

  private final int actualSize;
  private final MemoryFetchedInputManager manager;
  private byte[] byteArray;
  private BufferLease bufferLease;

  // may throw OutOfMemoryError
  public MemoryFetchedInput(long actualSize,
      InputAttemptIdentifier inputAttemptIdentifier,
      FetchedInputCallback callbackHandler, MemoryFetchedInputManager manager) {
    super(inputAttemptIdentifier, callbackHandler);
    assert actualSize <= Integer.MAX_VALUE;
    this.actualSize = (int) actualSize;
    this.manager = manager;
    this.byteArray = manager.requestBytes(actualSize);
  }

  @Override
  public ShuffleClient.Type getType() {
    return ShuffleClient.Type.MEMORY;
  }

  @Override
  public long getSize() {
    return byteArray == null ? 0 : actualSize;
  }

  @Override
  public OutputStream getOutputStream() {
    return new InMemoryBoundedByteArrayOutputStream(byteArray, actualSize);
  }

  @Override
  public InputStream getInputStream() {
    return new NonSyncByteArrayInputStream(byteArray, 0, actualSize);
  }

  public byte[] getBytes() {
    return byteArray;
  }

  // Only the reader creates the lease, before exposing the first record.
  public void enableBufferReturns() {
    assert isState(State.COMMITTED) && bufferLease == null;
    bufferLease = new MemoryFetchedInputManager.Lease(manager, byteArray);
  }

  public BufferLease getBufferLease() {
    return bufferLease;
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
      try {
        notifyFetchFailure();
      } finally {
        byteArray = null;
      }
    }
  }
  
  @Override
  public void free() {
    Preconditions.checkState(isState(State.COMMITTED),
        "FetchedInput can only be freed after it is committed. If aborted, it is never added to completedInputs[].");
    setState(State.FREED);
    try {
      // The allocator reads getSize() to release the reservation.
      notifyFreedResource();
    } finally {
      byteArray = null;
      bufferLease = null;
    }
  }

  @Override
  public String toString() {
    return "MemoryFetchedInput [inputAttemptIdentifier="
        + getInputAttemptIdentifier() + ", size=" + getSize()
        + ", type=" + getType() + ", id="
        + getId() + ", state=" + getState() + "]";
  }

  private static class InMemoryBoundedByteArrayOutputStream extends BoundedByteArrayOutputStream {
    InMemoryBoundedByteArrayOutputStream(byte[] array, int length) {
      super(array, 0, length);
    }
  }
}
