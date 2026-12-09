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

package org.apache.tez.benchmark;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.TimeUnit;

import jdk.internal.misc.Unsafe;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;

@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@Warmup(iterations = 3, time = 1)
@Measurement(iterations = 5, time = 1)
@Fork(value = 2, jvmArgsAppend = "--add-exports=java.base/jdk.internal.misc=ALL-UNNAMED")
@State(Scope.Thread)
public class ShuffleBufferWriteBenchmark {

  private static final Unsafe JDK_UNSAFE = Unsafe.getUnsafe();

  // Match MultiByteArrayOutputStream's chunk growth and IFile's write buffer size.
  private static final int INITIAL_BUFFER_SIZE = 16 * 1024;
  private static final int MAX_BUFFER_SIZE = 4 * 1024 * 1024;
  private static final int BUFFER_GROWTH_FACTOR = 8;
  private static final int WRITE_BUFFER_SIZE = 4 * 1024;

  @Param({"16384", "3293184", "5390336", "10485760"})
  public int payloadBytes;

  @Param({"4"})
  public int liveOutputs;

  private final byte[] writeBuffer = new byte[WRITE_BUFFER_SIZE];
  private ArrayDeque<List<byte[]>> completedOutputs;

  @Setup
  public void setUp() {
    if (payloadBytes < 0 || liveOutputs < 1) {
      throw new IllegalArgumentException("payloadBytes must be nonnegative and liveOutputs must be positive");
    }
    new Random(0).nextBytes(writeBuffer);
    completedOutputs = new ArrayDeque<>(liveOutputs);
  }

  @Benchmark
  public List<byte[]> zeroed() {
    return writeOutput(false);
  }

  @Benchmark
  public List<byte[]> uninitialized() {
    return writeOutput(true);
  }

  private List<byte[]> writeOutput(boolean uninitialized) {
    List<byte[]> buffers = new ArrayList<>();
    int remaining = payloadBytes;
    int capacity = INITIAL_BUFFER_SIZE;
    while (remaining > 0) {
      byte[] buffer = uninitialized
          ? (byte[]) JDK_UNSAFE.allocateUninitializedArray(byte.class, capacity)
          : new byte[capacity];
      buffers.add(buffer);

      int bytesToWrite = Math.min(remaining, capacity);
      for (int offset = 0; offset < bytesToWrite; ) {
        int length = Math.min(writeBuffer.length, bytesToWrite - offset);
        System.arraycopy(writeBuffer, 0, buffer, offset, length);
        offset += length;
      }
      if (uninitialized && bytesToWrite < capacity) {
        // Initialize the final chunk's unwritten bytes before retaining the output.
        Arrays.fill(buffer, bytesToWrite, capacity, (byte) 0);
      }
      remaining -= bytesToWrite;
      capacity = Math.min(capacity * BUFFER_GROWTH_FACTOR, MAX_BUFFER_SIZE);
    }

    // Model completed shuffle outputs waiting to be fetched.
    if (completedOutputs.size() == liveOutputs) {
      completedOutputs.removeFirst();
    }
    completedOutputs.addLast(buffers);
    return buffers;
  }
}
