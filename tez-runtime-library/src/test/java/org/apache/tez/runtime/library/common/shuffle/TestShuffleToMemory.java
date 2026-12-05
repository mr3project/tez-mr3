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

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.util.Arrays;

import org.apache.tez.runtime.library.common.sort.impl.IFile;
import org.apache.tez.runtime.library.common.sort.impl.IFileOutputStream;
import org.junit.Test;

public class TestShuffleToMemory {

  @Test
  public void testFetchIntoOversizedBuffer() throws IOException {
    ByteArrayOutputStream ifile = new ByteArrayOutputStream();
    ifile.write(IFile.HEADER);
    try (DataOutputStream out = new DataOutputStream(new IFileOutputStream(ifile))) {
      out.writeInt(IFile.EOF_MARKER);
      out.writeInt(IFile.EOF_MARKER);
    }
    byte[] encoded = ifile.toByteArray();
    int decompressedLength = encoded.length - IFileOutputStream.CHECKSUM_SIZE;

    byte[] buffer = new byte[1024];
    Arrays.fill(buffer, (byte) 0x5a);
    byte[] expected = buffer.clone();
    System.arraycopy(encoded, 0, expected, 0, decompressedLength);

    ShuffleUtils.shuffleToMemory(buffer, new ByteArrayInputStream(encoded), decompressedLength,
        encoded.length, null, false, 0, null, null, false);

    assertArrayEquals(expected, buffer);
  }
}
