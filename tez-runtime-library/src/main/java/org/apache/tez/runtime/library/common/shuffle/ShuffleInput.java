package org.apache.tez.runtime.library.common.shuffle;

import java.io.IOException;

public interface ShuffleInput {
  /** Releases resources owned by an uncommitted input. */
  void abort() throws IOException;
}
