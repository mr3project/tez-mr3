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

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Arrays;

import org.apache.hadoop.conf.Configuration;
import org.apache.tez.runtime.library.api.TezRuntimeConfiguration;
import org.apache.tez.runtime.library.common.InputAttemptIdentifier;
import org.apache.tez.runtime.library.common.shuffle.impl.SimpleFetchedInputAllocator;
import org.apache.tez.runtime.library.common.sort.impl.IFile;
import org.apache.tez.runtime.library.common.sort.impl.IFileOutputStream;
import org.junit.Test;

public class TestShuffleToMemory {

  @Test
  public void testFetchIntoOversizedBuffer() throws IOException {
    byte[] encoded = emptyIFile();
    int decompressedLength = encoded.length - IFileOutputStream.CHECKSUM_SIZE;

    byte[] buffer = new byte[1024];
    Arrays.fill(buffer, (byte) 0x5a);
    byte[] expected = buffer.clone();
    System.arraycopy(encoded, 0, expected, 0, decompressedLength);

    ShuffleUtils.shuffleToMemory(buffer, new ByteArrayInputStream(encoded), decompressedLength,
        encoded.length, null, false, 0, null, null, false);

    assertArrayEquals(expected, buffer);
  }

  @Test
  public void testFetchIntoMemoryFetchedInput() throws IOException {
    byte[] encoded = emptyIFile();
    int decompressedLength = encoded.length - IFileOutputStream.CHECKSUM_SIZE;
    InputAttemptIdentifier attempt = new InputAttemptIdentifier(0, 0);
    MemoryFetchedInput input = new MemoryFetchedInput(decompressedLength, attempt, null);
    assertEquals(1024, input.getBytes().length);
    assertEquals(decompressedLength, input.getSize());

    ShuffleUtils.shuffleToMemory(input.getBytes(), new ByteArrayInputStream(encoded), decompressedLength,
        encoded.length, null, false, 0, attempt, null, false);

    try (InputStream data = input.getInputStream()) {
      assertArrayEquals(Arrays.copyOf(encoded, decompressedLength), data.readAllBytes());
    }
  }

  @Test
  public void testRoundedCapacities() {
    int kib = 1 << 10;
    int mib = 1 << 20;
    assertEquals(kib, MemoryFetchedInput.getRoundedCapacity(0));
    for (int capacity = kib; capacity <= 16 * mib; capacity *= 2) {
      assertEquals(capacity, MemoryFetchedInput.getRoundedCapacity(capacity / 2 + 1));
      assertEquals(capacity, MemoryFetchedInput.getRoundedCapacity(capacity));
    }
    assertEquals(20 * mib, MemoryFetchedInput.getRoundedCapacity(16 * mib + 1));
    assertEquals(20 * mib, MemoryFetchedInput.getRoundedCapacity(20 * mib));
    assertEquals(24 * mib, MemoryFetchedInput.getRoundedCapacity(20 * mib + 1));
    assertEquals(2044 * mib, MemoryFetchedInput.getRoundedCapacity(2044 * mib - 1));
    assertEquals(2044 * mib + 1, MemoryFetchedInput.getRoundedCapacity(2044 * mib + 1));
    assertEquals(Integer.MAX_VALUE, MemoryFetchedInput.getRoundedCapacity(Integer.MAX_VALUE));
  }

  @Test
  public void testAllocatorChargesAndReleasesRoundedCapacity() throws IOException {
    Configuration conf = new Configuration(false);
    conf.setFloat(TezRuntimeConfiguration.TEZ_RUNTIME_SHUFFLE_MEMORY_LIMIT_PERCENT, 0.75f);
    conf.setBoolean(TezRuntimeConfiguration.TEZ_RUNTIME_USE_FREE_MEMORY_FETCHED_INPUT, false);
    conf.setBoolean(TezRuntimeConfiguration.TEZ_RUNTIME_SHUFFLE_UNORDERED_MEMORY_STREAMING, true);
    SimpleFetchedInputAllocator allocator = new SimpleFetchedInputAllocator(
        "test", "test", 0, conf, 4096, 4096, "container", 0, false);
    InputAttemptIdentifier attempt = new InputAttemptIdentifier(0, 0);

    FetchedInput first = allocator.allocate(1025, 128, attempt, false, false);
    FetchedInput second = allocator.allocate(1025, 128, attempt, false, false);
    assertEquals(ShuffleClient.Type.MEMORY, first.getType());
    assertEquals(ShuffleClient.Type.MEMORY, second.getType());
    assertEquals(ShuffleClient.Type.WAIT, allocator.allocate(1, 1, attempt, false, false).getType());

    first.abort();
    FetchedInput replacement = allocator.allocate(1025, 128, attempt, false, false);
    assertEquals(ShuffleClient.Type.MEMORY, replacement.getType());

    second.commit();
    second.free();
    FetchedInput finalInput = allocator.allocate(1025, 128, attempt, false, false);
    assertEquals(ShuffleClient.Type.MEMORY, finalInput.getType());
    replacement.abort();
    finalInput.abort();
  }

  private static byte[] emptyIFile() throws IOException {
    ByteArrayOutputStream ifile = new ByteArrayOutputStream();
    ifile.write(IFile.HEADER);
    try (DataOutputStream out = new DataOutputStream(new IFileOutputStream(ifile))) {
      out.writeInt(IFile.EOF_MARKER);
      out.writeInt(IFile.EOF_MARKER);
    }
    return ifile.toByteArray();
  }
}
