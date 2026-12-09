<!--
  Licensed to the Apache Software Foundation (ASF) under one or more
  contributor license agreements. See the NOTICE file distributed with
  this work for additional information regarding copyright ownership.
  The ASF licenses this file to You under the Apache License, Version 2.0
  (the "License"); you may not use this file except in compliance with
  the License. You may obtain a copy of the License at

      http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
-->

# Byte array allocation benchmark

Using Maven and JDK 21, run from the Tez repository root.

```sh
mvn -f tez-jmh/pom.xml clean package
java -jar tez-jmh/target/benchmarks.jar ByteArrayAllocationBenchmark
```

The standalone build requires JMH and its dependencies. The benchmark reports
average nanoseconds per allocation for `new byte[size]` and
`JDK_UNSAFE.allocateUninitializedArray` at the Tez shuffle writer's buffer sizes
of 16 KiB, 128 KiB, 1 MiB, and 4 MiB. JMH consumes the array reference without
reading its contents and supplies the JDK module export to each fork.

Use `-p size=131072` to select a size in bytes and `-prof gc` to report allocation
and GC metrics alongside timing. The JVM can still zero arrays on some allocation
paths, so results depend on the JVM and its configuration.

## In-memory shuffle writes

```sh
java -jar tez-jmh/target/benchmarks.jar ShuffleBufferWriteBenchmark -prof gc
```

`ShuffleBufferWriteBenchmark` reports microseconds per completed output. Each
operation allocates buffers with the shuffle stream's 16 KiB, 128 KiB, 1 MiB,
and 4 MiB growth sequence and copies prepared data in IFile-sized 4 KiB blocks.
The Unsafe variant clears the final chunk's unwritten bytes before retaining
the output. Each writer keeps its most recent four completed outputs live by
default to approximate outputs waiting for fetchers.

The `payloadBytes` defaults include a single full 16 KiB chunk, a half-full
4 MiB final chunk, a full 4 MiB final chunk, and a 10 MiB output that allocates
multiple 4 MiB chunks. The half-full and full final-chunk cases allocate the
same capacities and exercise different amounts of tail clearing. Use
`-p payloadBytes=3293184,5390336` to select those cases and `-p liveOutputs=8`
to model a longer output lifetime. Run with the target Tez JVM's heap and GC
settings when comparing results for a deployment.
