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

package org.apache.tez.runtime.library.api;

import java.io.IOException;

import org.apache.hadoop.io.BytesWritable;
import org.apache.tez.runtime.api.ReaderEdge;

public abstract class KeyValueReaderEdge extends KeyValueReader implements ReaderEdge {
  /**
   * Returns the current key
   * @return the current key
   */
  // Invariant:
  //   The backing byte[] array of BytesWritable is immutable, so the consumer may keep pointers to it.
  @Override
  public abstract BytesWritable getCurrentKey() throws IOException;

  /**
   * Returns the current value
   * @return the current value
   *
   * @throws IOException
   */
  // Invariant:
  //   The backing byte[] array of BytesWritable is immutable, so the consumer may keep pointers to it.
  @Override
  public abstract BytesWritable getCurrentValue() throws IOException;

  /**
   * Enables returning fetched buffers for this consumer.
   * Call immediately after obtaining the reader.
   * By default, backing arrays remain immutable and callers may keep references to them.
   * After opting in, callers must retain the current buffer's lease before letting its bytes
   * outlive the current record.
   */
  public void enableBufferReturns() {
  }

  /**
   * Returns the current record's fetched buffer lease.
   * Returns null if buffer returns are disabled or the record has no in-memory fetched buffer.
   * When a lease exists, the reader holds a reference while the record is current,
   * including during consumeAll.
   */
  public BufferLease getCurrentBufferLease() {
    return null;
  }

  public interface BufferLease {
    void retain();

    void release();

    /** Releases this holder's reference and prevents the buffer from being returned. */
    void discard();
  }

  @FunctionalInterface
  public interface ThrowingBiConsumer<T, U> {
    void accept(T t, U u) throws Exception;
  }

  // Contract: next() and consumeAll() are mutually exclusive and must not be mixed.

  // Invariant:
  //   The backing byte[] arrays of both BytesWritable arguments are immutable.
  public abstract long consumeAll(
      Runnable setupForEachReader,
      ThrowingBiConsumer<BytesWritable, BytesWritable> consumer) throws Exception;
}
