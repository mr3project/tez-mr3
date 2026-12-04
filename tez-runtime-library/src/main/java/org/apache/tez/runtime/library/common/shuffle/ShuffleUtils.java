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

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.MalformedURLException;
import java.net.URL;
import java.nio.ByteBuffer;
import java.util.AbstractMap;
import java.util.BitSet;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import java.util.zip.Deflater;

import javax.annotation.Nullable;
import javax.crypto.SecretKey;

import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.tez.common.Preconditions;
import com.google.protobuf.ByteString;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.LocalDirAllocator;
import org.apache.hadoop.io.DataOutputBuffer;
import org.apache.tez.http.BaseHttpConnection;
import org.apache.tez.http.HttpConnectionParams;
import org.apache.tez.runtime.api.ConcurrentByteCache;
import org.apache.tez.runtime.api.IndexPathCache;
import org.apache.tez.runtime.api.TaskContext;
import org.apache.tez.runtime.api.TezOffsetRecord;
import org.apache.tez.runtime.api.events.DataMovementEvent;
import org.apache.tez.runtime.library.api.TezRuntimeConfiguration;
import org.apache.tez.runtime.library.common.CompositeInputAttemptIdentifier;
import org.apache.tez.runtime.library.common.Constants;
import org.apache.tez.runtime.library.common.TezRuntimeUtils;
import org.apache.tez.runtime.api.MultiByteArrayOutputStream;
import org.apache.tez.runtime.library.utils.DATA_RANGE_IN_MB;
import org.roaringbitmap.RoaringBitmap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.apache.hadoop.io.DataInputByteBuffer;
import org.apache.tez.runtime.api.CompressionProvider;
import org.apache.hadoop.security.token.Token;
import org.apache.tez.common.TezCommonUtils;
import org.apache.tez.common.TezUtilsInternal;
import org.apache.tez.common.counters.TaskCounter;
import org.apache.tez.runtime.api.Event;
import org.apache.tez.runtime.api.OutputContext;
import org.apache.tez.runtime.api.events.CompositeDataMovementEvent;
import org.apache.tez.runtime.api.events.VertexManagerEvent;
import org.apache.tez.runtime.library.common.InputAttemptIdentifier;
import org.apache.tez.runtime.library.common.sort.impl.IFile;
import org.apache.tez.runtime.library.common.sort.impl.TezIndexRecord;
import org.apache.tez.runtime.library.common.sort.impl.TezSpillRecord;
import org.apache.tez.runtime.library.shuffle.impl.ShuffleUserPayloads;
import org.apache.tez.runtime.library.shuffle.impl.ShuffleUserPayloads.DataMovementEventPayloadProto;
import org.apache.tez.runtime.library.shuffle.impl.ShuffleUserPayloads.DetailedPartitionStatsProto;

import com.datamonad.mr3.common.security.JobTokenIdentifier;
import com.datamonad.mr3.common.security.JobTokenSecretManager;

public class ShuffleUtils {

  private static final Logger LOG = LoggerFactory.getLogger(ShuffleUtils.class);

  public static final long MB = 1024L * 1024L;
  public static final long KB = 1024L;

  // used for the invariant on SourceVertexInfo.statsInKB[]
  public static final long KB_THRESHOLD_FOR_TB = 1024L * 1024L * 1024L;   // corresponds to 1TB

  public static SecretKey getJobTokenSecretFromTokenBytes(ByteBuffer meta)
      throws IOException {
    DataInputByteBuffer in = new DataInputByteBuffer();
    in.reset(meta);
    Token<JobTokenIdentifier> jt = new Token<JobTokenIdentifier>();
    jt.readFields(in);
    SecretKey sk = JobTokenSecretManager.createSecretKey(jt.getPassword());
    return sk;
  }

  public static ByteBuffer convertJobTokenToBytes(
      Token<JobTokenIdentifier> jobToken) throws IOException {
    DataOutputBuffer dob = new DataOutputBuffer();
    jobToken.write(dob);
    ByteBuffer bb = ByteBuffer.wrap(dob.getData(), 0, dob.getLength());
    return bb;
  }

  public static int[] deserializeShuffleProviderMetaData(ByteBuffer meta)
      throws IOException {
    return TezRuntimeUtils.deserializeShuffleProviderMetaData(meta);
  }

  public static boolean containsPort(int[] localPorts, int remotePort) {
    for (int i = 0; i < localPorts.length; i++) {
      if (localPorts[i] == remotePort) {
        return true;
      }
    }
    return false;
  }

  public static void shuffleToMemory(byte[] shuffleData,
      InputStream input, int decompressedLength, int compressedLength,
      CompressionProvider codec, boolean ifileReadAhead, int ifileReadAheadLength,
      InputAttemptIdentifier identifier,
      TaskContext taskContext, boolean useThreadLocalDecompressor) throws IOException {
    try {
      IFile.Reader.readToMemory(shuffleData, input, decompressedLength, compressedLength, codec,
          ifileReadAhead, ifileReadAheadLength, taskContext, useThreadLocalDecompressor);
      // metrics.inputBytes(shuffleData.length);
      // finished reading shuffleData.length bytes from identifier
    } catch (InternalError | Exception e) {
      // Close the streams
      // taskContext.getUniqueIdentifier() == ShuffleServerDaemonTaskAttempt, so no need to print it.
      // Fetcher was likely stalled and disconnected, e.g., after speculative Fetchers are created.
      LOG.info("Failed to read data to memory for {}. len={}, decomp={}. ExceptionMessage={}",
          identifier, compressedLength, decompressedLength, e.getMessage());
      ioCleanup(input);
      if (e instanceof InternalError) {
        // The codec for lz0,lz4,snappy,bz2,etc. throw java.lang.InternalError
        // on decompression failures. Catching and re-throwing as IOException
        // to allow fetch failure logic to be processed.
        throw new IOException("Codec internal error while decompressing shuffle input " + identifier
            + " into memory; compressed length=" + compressedLength
            + ", decompressed length=" + decompressedLength, e);
      } else if (e instanceof IOException) {
        throw new IOException("I/O failure while reading or decompressing shuffle input " + identifier
            + " into memory; compressed length=" + compressedLength
            + ", decompressed length=" + decompressedLength, e);
      } else {
        // Re-throw as an IOException
        throw new IOException("Error while reading or decompressing shuffle input " + identifier
            + " into memory; compressed length=" + compressedLength
            + ", decompressed length=" + decompressedLength, e);
      }
    }
  }
  
  public static void shuffleToDisk(OutputStream output, String hostIdentifier,
      InputStream input, long compressedLength, long decompressedLength, Logger LOG, InputAttemptIdentifier identifier,
      boolean ifileReadAhead, int ifileReadAheadLength, boolean verifyChecksum) throws IOException {
    // Copy data to local-disk
    long bytesLeft = compressedLength;
    try {
      if (verifyChecksum) {
        bytesLeft -= IFile.Reader.readToDisk(output, input, compressedLength,
            ifileReadAhead, ifileReadAheadLength);
      } else {
        final int BYTES_TO_READ = 64 * 1024;
        byte[] buf = new byte[BYTES_TO_READ];
        while (bytesLeft > 0) {
          int n = input.read(buf, 0, (int) Math.min(bytesLeft, BYTES_TO_READ));
          if (n < 0) {
            throw new IOException("read past end of stream reading " + identifier);
          }
          output.write(buf, 0, n);
          bytesLeft -= n;
          // metrics.inputBytes(n);
        }
      }
      // finished reading (compressedLength - bytesLeft) bytes

      output.close();
    } catch (IOException ioe) {
      // Close the streams
      // Fetcher was likely stalled and disconnected, e.g., after speculative Fetchers are created.
      LOG.info("Failed to read data to disk for {}. len={}, decomp={}. ExceptionMessage={}",
          identifier, compressedLength, decompressedLength, ioe.getMessage());
      ioCleanup(input, output);
      // Re-throw
      throw ioe;
    }

    // Sanity check
    if (bytesLeft != 0) {
      throw new IOException("Incomplete map output received for " + identifier + " from " + hostIdentifier +
          " (" + bytesLeft + " bytes missing of " + compressedLength + ")");
    }
  }

  public static void ioCleanup(Closeable... closeables) {
    for (Closeable c : closeables) {
      if (c == null)
        continue;
      try {
        c.close();
      } catch (IOException e) {
        if (LOG.isDebugEnabled())
          LOG.debug("Exception in closing " + c, e);
      }
    }
  }

  public static StringBuilder constructBaseURIForShuffleHandler(String host,
      int port, InputHost.PartitionRange range, @Nullable String appId, boolean sslShuffle) {
    final String http_protocol = (sslShuffle) ? "https://" : "http://";
    StringBuilder sb = new StringBuilder(http_protocol);
    sb.append(host);
    sb.append(":");
    sb.append(port);
    if (appId != null) {
      sb.append("/mapOutput?job=");
      sb.append(appId.replace("application", "job"));
      sb.append("&reduce=");
    } else {
      sb.append("/mapOutput?reduce=");
    }
    sb.append(range.toString());
    sb.append("&map=");
    return sb;
  }

  public static URL constructInputURL(String baseURI,
                                      Collection<CompositeInputAttemptIdentifier> inputs, boolean keepAlive) throws MalformedURLException {
    StringBuilder url = new StringBuilder(baseURI);
    boolean first = true;
    for (CompositeInputAttemptIdentifier input : inputs) {
      if (first) {
        first = false;
        url.append(input.getPathComponent());
      } else {
        url.append(",").append(input.getPathComponent());
      }
    }
    //It is possible to override keep-alive setting in cluster by adding keepAlive in url.
    //Refer MAPREDUCE-5787 to enable/disable keep-alive in the cluster.
    if (keepAlive) {
      url.append("&keepAlive=true");
    }
    return new URL(url.toString());
  }

  public static BaseHttpConnection getHttpConnection(URL url,
      HttpConnectionParams params, String logIdentifier, JobTokenSecretManager jobTokenSecretManager) {
    return TezRuntimeUtils.getHttpConnection(url, params, logIdentifier, jobTokenSecretManager);
  }

  public static String stringify(DataMovementEventPayloadProto dmProto) {
    StringBuilder sb = new StringBuilder();
    sb.append("[");
    if (dmProto.hasEmptyPartitions()) {
      sb.append("hasEmptyPartitions: ").append(dmProto.hasEmptyPartitions()).append(", ");
    }
    sb.append("host: " + dmProto.getHost()).append(", ");
    sb.append("containerId: " + dmProto.getContainerId()).append(", ");
    sb.append("vertexId: " + dmProto.getVertexId()).append(", ");
    sb.append("pathComponent: " + dmProto.getPathComponent()).append(", ");
    int numPorts = dmProto.hasNumPorts() ? dmProto.getNumPorts() : 0;
    sb.append("ports: ");
    for (int i = 0; i < numPorts; i++) {
      sb.append(dmProto.getPorts(i)).append(", ");
    }
    sb.append("hasDataInEvent: " + dmProto.hasData());
    sb.append("]");
    return sb.toString();
  }

  /**
   * Generate DataMovementEvent
   *
   * @param numPhysicalOutputs
   * @param spillRecord
   * @param context
   * @param spillId
   * @param finalMergeEnabled
   * @param isLastEvent
   * @param pathComponent
   * @param auxiliaryService
   * @param deflater
   * @return ByteBuffer
   * @throws IOException
   */
  static ByteBuffer generateDMEPayload(
      int numPhysicalOutputs, TezSpillRecord spillRecord, OutputContext context,
      int spillId, boolean finalMergeEnabled, boolean isLastEvent, String pathComponent, String auxiliaryService,
      Deflater deflater)
      throws IOException {
    DataMovementEventPayloadProto.Builder payloadBuilder = DataMovementEventPayloadProto.newBuilder();

    BitSet emptyPartitionDetails = new BitSet();
    for(int i = 0; i < spillRecord.size(); i++) {
      TezIndexRecord indexRecord = spillRecord.getIndex(i);
      if (!indexRecord.hasData()) {
        emptyPartitionDetails.set(i);
      }
    }
    int emptyPartitions = emptyPartitionDetails.cardinality();
    boolean outputGenerated = (spillRecord.size() != emptyPartitions);
    if (emptyPartitions > 0) {
      ByteString emptyPartitionsBytesString = TezCommonUtils.compressByteArrayToByteString(
          TezUtilsInternal.toByteArray(emptyPartitionDetails), deflater);
      payloadBuilder.setEmptyPartitions(emptyPartitionsBytesString);
      LOG.info("EmptyPartition bitsetSize={}, numOutputs={}, emptyPartitions={}, compressedSize={}",
          emptyPartitionDetails.cardinality(), numPhysicalOutputs, emptyPartitions, emptyPartitionsBytesString.size());
    }

    if (outputGenerated) {
      String containerId = context.getExecutionContext().getEnvContainerId();
      int vertexId = context.getTaskVertexIndex();
      payloadBuilder.setContainerId(containerId);
      payloadBuilder.setVertexId(vertexId);
      payloadBuilder.setPathComponent(pathComponent);

      String host = context.getExecutionContext().getHostName();
      payloadBuilder.setHost(host);
      ByteBuffer shuffleMetadata = context.getServiceProviderMetaData(auxiliaryService);
      int[] shufflePorts = ShuffleUtils.deserializeShuffleProviderMetaData(shuffleMetadata);
      payloadBuilder.setNumPorts(shufflePorts.length);  // shufflePorts[] can be empty
      for (int i = 0; i < shufflePorts.length; i++) {
        payloadBuilder.addPorts(shufflePorts[i]);
      }
    }

    if (!finalMergeEnabled) {
      payloadBuilder.setSpillId(spillId);
      payloadBuilder.setLastEvent(isLastEvent);
    }

    DataMovementEventPayloadProto payloadProto = payloadBuilder.build();
    ByteBuffer payload = payloadProto.toByteString().asReadOnlyByteBuffer();
    return payload;
  }

  /**
   * Generate events for outputs which have not been started.
   * @param eventList
   * @param numPhysicalOutputs
   * @param context
   * @param generateVmEvent whether to generate a vm event or not
   * @param isCompositeEvent whether to generate a CompositeDataMovementEvent or a DataMovementEvent
   * @param isUnorderedOutput whether the output uses unordered shuffle
   * @param deflater
   * @throws IOException
   */
  public static void generateEventsForNonStartedOutput(List<Event> eventList,
                                                       int numPhysicalOutputs,
                                                       OutputContext context,
                                                       boolean generateVmEvent,
                                                       boolean isCompositeEvent, boolean isUnorderedOutput,
                                                       Deflater deflater) throws IOException {
    DataMovementEventPayloadProto.Builder payloadBuilder = DataMovementEventPayloadProto.newBuilder();

    // A non-started single-partition unordered output is a completed zero-record sample
    // for the approximate input-record estimator.
    if (isUnorderedOutput && numPhysicalOutputs == 1) {
      payloadBuilder.setNumLogicalRecords(0);
    }

    // Construct the VertexManager event if required.
    if (generateVmEvent) {
      ShuffleUserPayloads.VertexManagerEventPayloadProto.Builder vmBuilder =
          ShuffleUserPayloads.VertexManagerEventPayloadProto.newBuilder();
      vmBuilder.setOutputSize(0);
      VertexManagerEvent vmEvent = VertexManagerEvent.create(
          context.getDestinationVertexName(),
          vmBuilder.build().toByteString().asReadOnlyByteBuffer());
      eventList.add(vmEvent);
    }

    // Construct the DataMovementEvent
    // Always set empty partition information since no files were generated.
    LOG.info("Setting all {} partitions as empty for non-started output", numPhysicalOutputs);
    BitSet emptyPartitionDetails = new BitSet(numPhysicalOutputs);
    emptyPartitionDetails.set(0, numPhysicalOutputs, true);
    ByteString emptyPartitionsBytesString = TezCommonUtils.compressByteArrayToByteString(
        TezUtilsInternal.toByteArray(emptyPartitionDetails), deflater);
    payloadBuilder.setEmptyPartitions(emptyPartitionsBytesString);
    DataMovementEventPayloadProto payloadProto = payloadBuilder.build();
    ByteBuffer dmePayload = payloadProto.toByteString().asReadOnlyByteBuffer();

    if (isCompositeEvent) {
      CompositeDataMovementEvent cdme = CompositeDataMovementEvent.create(
          0, numPhysicalOutputs, dmePayload);
      eventList.add(cdme);
    } else {
      DataMovementEvent dme = DataMovementEvent.create(0, dmePayload);
      eventList.add(dme);
    }
  }

  public static DataMovementEvent generateEmptyDataMovementEvent(int numPhysicalOutputs) throws IOException {
    DataMovementEventPayloadProto.Builder payloadBuilder = DataMovementEventPayloadProto.newBuilder();

    BitSet emptyPartitionDetails = new BitSet(numPhysicalOutputs);
    emptyPartitionDetails.set(0, numPhysicalOutputs, true);
    ByteString emptyPartitionsBytesString =
      TezCommonUtils.compressByteArrayToByteString(
        TezUtilsInternal.toByteArray(emptyPartitionDetails), TezCommonUtils.newBestCompressionDeflater());
    payloadBuilder.setEmptyPartitions(emptyPartitionsBytesString);
    DataMovementEventPayloadProto payloadProto = payloadBuilder.build();
    ByteBuffer dmePayload = payloadProto.toByteString().asReadOnlyByteBuffer();

    return DataMovementEvent.create(-1, -1, 0, dmePayload);
  }

  public static VertexManagerEvent generateEmptyVertexManagerEvent(String destVertexName) {
    ShuffleUserPayloads.VertexManagerEventPayloadProto.Builder vmBuilder =
      ShuffleUserPayloads.VertexManagerEventPayloadProto.newBuilder();
    vmBuilder.setOutputSize(0);
    return VertexManagerEvent.create(
      destVertexName, vmBuilder.build().toByteString().asReadOnlyByteBuffer());
  }

  /**
   * Generate events when spill happens
   *
   * @param eventList events would be added to this list
   * @param finalMergeEnabled
   * @param isLastEvent
   * @param context
   * @param spillId
   * @param spillRecord
   * @param numPhysicalOutputs
   * @param pathComponent
   * @param partitionStats
   * @param auxiliaryService
   * @throws IOException
   */
  public static void generateEventOnSpill(List<Event> eventList, boolean finalMergeEnabled,
      boolean isLastEvent, OutputContext context, int spillId, TezSpillRecord spillRecord,
      int numPhysicalOutputs, String pathComponent,
      @Nullable long[] partitionStats, boolean reportDetailedPartitionStats, String auxiliaryService,
      Deflater deflater)
      throws IOException {
    Preconditions.checkArgument(eventList != null, "EventList can't be null");

    if (finalMergeEnabled) {
      Preconditions.checkArgument(isLastEvent, "Can not send multiple events when final merge is enabled");
    }

    if (LOG.isDebugEnabled()) {
      LOG.debug("pathComponent=" + pathComponent + ", isLastEvent="
          + isLastEvent + ", spillId=" + spillId + ", finalMergeDisabled=" + finalMergeEnabled +
          ", numPhysicalOutputs=" + numPhysicalOutputs);
    }

    ByteBuffer payload = generateDMEPayload(numPhysicalOutputs,
        spillRecord, context, spillId,
        finalMergeEnabled, isLastEvent, pathComponent, auxiliaryService, deflater);

    if (finalMergeEnabled || isLastEvent) {
      VertexManagerEvent vmEvent = generateVMEvent(context, partitionStats,
          reportDetailedPartitionStats, deflater);
      eventList.add(vmEvent);
    }

    CompositeDataMovementEvent csdme =
        CompositeDataMovementEvent.create(0, numPhysicalOutputs, payload);
    eventList.add(csdme);
  }

  public static VertexManagerEvent generateVMEvent(OutputContext context,
      long[] sizePerPartition, boolean reportDetailedPartitionStats, Deflater deflater)
          throws IOException {
    ShuffleUserPayloads.VertexManagerEventPayloadProto.Builder vmBuilder =
        ShuffleUserPayloads.VertexManagerEventPayloadProto.newBuilder();

    long outputSize = context.getCounters().
        findCounter(TaskCounter.OUTPUT_BYTES).getValue();

    // Set this information only when required.  In pipelined shuffle,
    // multiple events would end up adding up to final output size.
    // This is needed for auto-reduce parallelism to work properly.
    vmBuilder.setOutputSize(outputSize);
    vmBuilder.setNumRecord(context.getCounters().findCounter(TaskCounter.OUTPUT_RECORDS).getValue()
     + context.getCounters().findCounter(TaskCounter.OUTPUT_LARGE_RECORDS).getValue());

    // set partition stats
    if (sizePerPartition != null && sizePerPartition.length > 0) {
      if (reportDetailedPartitionStats) {
        vmBuilder.setDetailedPartitionStats(
            getDetailedPartitionStatsForPhysicalOutput(sizePerPartition));
      } else {
        RoaringBitmap stats = getPartitionStatsForPhysicalOutput(sizePerPartition);
        DataOutputBuffer dout = new DataOutputBuffer();
        stats.serialize(dout);
        ByteString partitionStatsBytes =
            TezCommonUtils.compressByteArrayToByteString(dout.getData(), deflater);
        vmBuilder.setPartitionStats(partitionStatsBytes);
      }
    }

    VertexManagerEvent vmEvent = VertexManagerEvent.create(
        context.getDestinationVertexName(),
        vmBuilder.build().toByteString().asReadOnlyByteBuffer());
    return vmEvent;
  }

  /**
   * Data size for the destinations
   *
   * @param sizes for physical outputs
   */
  public static RoaringBitmap getPartitionStatsForPhysicalOutput(long[] sizes) {
    RoaringBitmap partitionStats = new RoaringBitmap();
    if (sizes == null || sizes.length == 0) {
      return partitionStats;
    }
    final int RANGE_LEN = DATA_RANGE_IN_MB.values().length;
    for (int i = 0; i < sizes.length; i++) {
      int bucket = DATA_RANGE_IN_MB.getRange(sizes[i]).ordinal();
      int index = i * (RANGE_LEN);
      partitionStats.add(index + bucket);
    }
    return partitionStats;
  }

  static long ceil(long a, long b) {
    return (a + (b - 1)) / b;
  }

  /**
   * Detailed partition stats
   *
   * @param sizes actual partition sizes
   */
  public static DetailedPartitionStatsProto getDetailedPartitionStatsForPhysicalOutput(long[] sizes) {
    DetailedPartitionStatsProto.Builder builder = DetailedPartitionStatsProto.newBuilder();
    for (int i = 0; i < sizes.length; i++) {
      // Round the size up. So 1 byte -> the value of sizeInKB == 1
      // Throws IllegalArgumentException if value is greater than Integer.MAX_VALUE.
      // That should be ok given Integer.MAX_VALUE * KB means TB.
      long sizeInKB = ceil(sizes[i], KB);
      long adjustedSizeInKB = Math.min(sizeInKB, KB_THRESHOLD_FOR_TB);
      builder.addSizeInKb((int)adjustedSizeInKB);
    }
    return builder.build();
  }

  public static class FetchStatsLogger {
    private final Logger activeLogger;
    private final Logger aggregateLogger;
    private final AtomicLong logCount = new AtomicLong();
    private final AtomicLong compressedSize = new AtomicLong();
    private final AtomicLong decompressedSize = new AtomicLong();
    private final AtomicLong totalTime = new AtomicLong();

    public FetchStatsLogger(Logger activeLogger, Logger aggregateLogger) {
      this.activeLogger = activeLogger;
      this.aggregateLogger = aggregateLogger;
    }

    private static StringBuilder toShortString(InputAttemptIdentifier inputAttemptIdentifier, StringBuilder sb) {
      sb.append("{");
      sb.append(inputAttemptIdentifier.getInputIdentifier());
      sb.append(", ").append(inputAttemptIdentifier.getAttemptNumber());
      sb.append(", ").append(inputAttemptIdentifier.getPathComponent());
      if (inputAttemptIdentifier.getFetchTypeInfo()
          != InputAttemptIdentifier.SPILL_INFO.FINAL_MERGE_ENABLED) {
        sb.append(", ").append(inputAttemptIdentifier.getFetchTypeInfo().ordinal());
        sb.append(", ").append(inputAttemptIdentifier.getSpillEventId());
      }
      sb.append("}");
      return sb;
    }

    /**
     * Log individual fetch complete event.
     * This log information would be used by tez-tool/perf-analzyer/shuffle tools for mining
     * - amount of data transferred between source to destination machine
     * - time taken to transfer data between source to destination machine
     * - details on DISK/DISK_DIRECT/MEMORY based shuffles
     *
     * @param millis
     * @param bytesCompressed
     * @param bytesDecompressed
     * @param srcAttemptIdentifier
     */
    public void logIndividualFetchComplete(long millis, long bytesCompressed,
        long bytesDecompressed, ShuffleClient.Type type, InputAttemptIdentifier srcAttemptIdentifier) {

      // Unlike in Tez, we do not use fast math to avoid creating ThreadLocal formatters.

      if (activeLogger.isDebugEnabled()) {
        long wholeMBs = 0;
        long partialMBs = 0;
        millis = Math.max(1L, millis);
        wholeMBs = (bytesCompressed * 3125) / (millis * 32768);
        partialMBs = wholeMBs % 100;
        wholeMBs /= 100;
        StringBuilder sb = new StringBuilder("Completed fetch for attempt: ");
        toShortString(srcAttemptIdentifier, sb);
        sb.append(" to ");
        sb.append(type.toString());
        sb.append(", csize=");
        sb.append(bytesCompressed);
        sb.append(", dsize=");
        sb.append(bytesDecompressed);
        sb.append(", EndTime=");
        sb.append(System.currentTimeMillis());
        sb.append(", TimeTaken=");
        sb.append(millis);
        sb.append(", Rate=");
        sb.append(wholeMBs);
        sb.append(".");
        sb.append(partialMBs);
        sb.append(" MB/s");
        activeLogger.debug(sb.toString());
      } else {
        long currentCount, currentCompressedSize, currentDecompressedSize, currentTotalTime;
        currentCount = logCount.incrementAndGet();
        currentCompressedSize = compressedSize.addAndGet(bytesCompressed);
        currentDecompressedSize = decompressedSize.addAndGet(bytesDecompressed);
        currentTotalTime = totalTime.addAndGet(millis);
        if (currentCount == 1000) {
          compressedSize.set(0);
          decompressedSize.set(0);
          totalTime.set(0);
        }
        if (currentCount % 1000 == 0) {
          aggregateLogger.info("Completed {} fetches in total; Stats for last 1000 fetches: average csize: {}, average dsize: {}, average time: {}ms",
              currentCount,
              currentCompressedSize / 1000, currentDecompressedSize / 1000,
              currentTotalTime / 1000);
        }
      }
    }
  }

  /**
   * Build {@link org.apache.tez.http.HttpConnectionParams} from configuration
   *
   * @param conf
   * @return HttpConnectionParams
   */
  public static HttpConnectionParams getHttpConnectionParams(
      Configuration conf, boolean compositeFetch) {
    return TezRuntimeUtils.getHttpConnectionParams(conf, compositeFetch);
  }

  public static boolean isTezShuffleHandler(Configuration config) {
    return config.get(
        TezRuntimeConfiguration.TEZ_AM_SHUFFLE_AUXILIARY_SERVICE_ID,
        TezRuntimeConfiguration.TEZ_AM_SHUFFLE_AUXILIARY_SERVICE_ID_DEFAULT).contains("tez");
  }

  public static String getTezShuffleHandlerServiceId(Configuration conf) {
    return conf.get(
        TezRuntimeConfiguration.TEZ_AM_SHUFFLE_AUXILIARY_SERVICE_ID,
        TezRuntimeConfiguration.TEZ_AM_SHUFFLE_AUXILIARY_SERVICE_ID_DEFAULT);
  }

  public static String adjustPathComponent(boolean compositeFetch, int dagIdentifier, String pathComponent) {
    if (compositeFetch) {  // == isTezShuffleHandler
      // pathComponent is the local-disk path component, which includes ${containerId}/${vertexId}/.
      return Constants.DAG_PREFIX + dagIdentifier + Path.SEPARATOR + pathComponent;
    } else {
      return Constants.TEZ_RUNTIME_TASK_OUTPUT_DIR + Path.SEPARATOR + pathComponent;
    }
  }

  public static String getPathComponent(OutputContext outputContext, boolean compositeFetch) {
    return compositeFetch ? outputContext.getUniqueIdentifier() :
        outputContext.getUniqueIdentifierForOutputFiles();
  }

  public static String getPathComponentSpillId(OutputContext outputContext,
      boolean compositeFetch, int spillId) {
    return compositeFetch ? outputContext.getUniqueIdentifier() + "_" + spillId :
      outputContext.getUniqueIdentifierForOutputFiles() + "_" + spillId ;
  }

  // spillId is not included in pathComponent
  // only one of outputFilePath and byteArrayOutput is valid, and specifies the location of the output
  // should be called only when using tez_shuffle (i.e., compositeFetch == true)
  public static void writeToIndexPathCacheAndByteCache(
      OutputContext outputContext,
      @Nullable Path outputFilePath,
      TezSpillRecord spillRecord,
      @Nullable MultiByteArrayOutputStream byteArrayOutput,
      @Nullable Map<Integer, TezOffsetRecord> offsetRecordMap) {
    assert !(outputFilePath != null && byteArrayOutput != null);
    String pathComponent = outputContext.getUniqueIdentifier();
    String mapId = ShuffleUtils.buildTezShuffleMapId(outputContext.getTaskVertexIndex(), pathComponent);

    IndexPathCache indexPathCache = outputContext.getIndexPathCache();
    indexPathCache.add(mapId, outputFilePath, spillRecord.getByteBuffer(), offsetRecordMap);

    if (byteArrayOutput != null) {
      ConcurrentByteCache concurrentByteCache = outputContext.getConcurrentByteCache();
      concurrentByteCache.add(mapId, byteArrayOutput);
      LOG.info("Write to IndexPathCache and ByteCache: mapId={}, totalBytes={}", mapId, byteArrayOutput.getTotalBytes());
    }
  }

  // spillId is appended to pathComponent
  // only one of outputFilePath and byteArrayOutput is valid, and specifies the location of the output
  // should be called only when using tez_shuffle (i.e., compositeFetch == true)
  public static void writeSpillInfoToIndexPathCacheAndByteCache(
      OutputContext outputContext,
      int spillId,
      @Nullable Path outputFilePath,
      TezSpillRecord spillRecord,
      @Nullable MultiByteArrayOutputStream byteArrayOutput,
      @Nullable Map<Integer, TezOffsetRecord> offsetRecordMap) {
    assert !(outputFilePath != null && byteArrayOutput != null);
    String pathComponent = getPathComponentSpillId(outputContext, true, spillId);
    String mapId = buildTezShuffleMapId(outputContext.getTaskVertexIndex(), pathComponent);

    IndexPathCache indexPathCache = outputContext.getIndexPathCache();
    indexPathCache.add(mapId, outputFilePath, spillRecord.getByteBuffer(), offsetRecordMap);

    if (byteArrayOutput != null) {
      ConcurrentByteCache concurrentByteCache = outputContext.getConcurrentByteCache();
      concurrentByteCache.add(mapId, byteArrayOutput);
      if (LOG.isDebugEnabled()) {
        LOG.debug("Write SpillInfo to IndexPathCache and ByteCache: mapId={}, totalBytes={}", mapId, byteArrayOutput.getTotalBytes());
      }
    }
  }

  public static String buildTezShuffleMapId(int vertexId, String pathComponent) {
    StringBuilder sb = new StringBuilder();
    sb.append(Constants.VERTEX_PREFIX);
    sb.append(vertexId);
    sb.append(Path.SEPARATOR);
    sb.append(pathComponent);
    return sb.toString();
  }

  public static TezSpillRecord getTezSpillRecord(
      TaskContext taskContext,
      String pathComponent,   // map id used by shuffle fetch/cache lookup
      Path finalIndexFile,
      RawLocalFileSystem localFs) throws IOException {
    IndexPathCache.MapOutputInfo mapOutputInfo = taskContext.getIndexPathCache().get(pathComponent);
    if (mapOutputInfo != null) {
      return new TezSpillRecord(mapOutputInfo.getSpillRecord());
    } else {
      // We may have to read back TezSpillRecord written on disk, e.g.,
      // in order to retrieve partition statistics that are not yet reported.
      return new TezSpillRecord(finalIndexFile, localFs);
    }
  }

  public static AbstractMap.SimpleEntry<TezSpillRecord, Path> getTezSpillRecordInputFilePath(
      TaskContext taskContext,
      String pathComponent,   // map id used by shuffle fetch/cache lookup
      String sourceContainerId, boolean compositeFetch, int dagId, Configuration conf,
      LocalDirAllocator localDirAllocator,
      RawLocalFileSystem localFs) throws IOException {
    IndexPathCache.MapOutputInfo mapOutputInfo = taskContext.getIndexPathCache().get(pathComponent);
    if (mapOutputInfo != null) {
      return new AbstractMap.SimpleEntry<>(
          new TezSpillRecord(mapOutputInfo.getSpillRecord()), mapOutputInfo.getMapOutputFilePath());
    } else {
      String diskPathComponent = compositeFetch ?
          sourceContainerId + Path.SEPARATOR + pathComponent : pathComponent;
      String inputDir = compositeFetch ?
          Constants.DAG_PREFIX + dagId + Path.SEPARATOR + diskPathComponent:
          Constants.TEZ_RUNTIME_TASK_OUTPUT_DIR + Path.SEPARATOR + diskPathComponent;

      String inputFile = inputDir + Path.SEPARATOR + Constants.TEZ_RUNTIME_TASK_OUTPUT_FILENAME_STRING;
      String indexFile = inputFile + Constants.TEZ_RUNTIME_TASK_OUTPUT_INDEX_SUFFIX_STRING;
      Path indexFilePath = localDirAllocator.getLocalPathToRead(indexFile, conf);

      return new AbstractMap.SimpleEntry<>(
          new TezSpillRecord(indexFilePath, localFs),
          localDirAllocator.getLocalPathToRead(inputFile, conf));
    }
  }

  public static void restoreMdc(Map<String, String> contextMap) {
    if (contextMap == null || contextMap.isEmpty()) {
      MDC.clear();
    } else {
      MDC.setContextMap(contextMap);
    }
  }
}
