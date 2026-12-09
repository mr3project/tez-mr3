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
