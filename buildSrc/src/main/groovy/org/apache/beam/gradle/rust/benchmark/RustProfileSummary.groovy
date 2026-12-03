/*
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
package org.apache.beam.gradle.rust.benchmark

import groovy.json.JsonSlurper
import groovy.transform.CompileDynamic
import groovy.transform.CompileStatic
import java.util.regex.Matcher
import java.util.regex.Pattern
import java.util.zip.GZIPInputStream

/**
 * Summarizes a {@code samply} Firefox Profiler JSON archive and optional {@code /usr/bin/time}
 * log into Markdown.
 */
@CompileStatic
class RustProfileSummary {

  private static final List<Map.Entry<String, List<String>>> STAGE_PATTERNS = [
    new AbstractMap.SimpleImmutableEntry<String, List<String>>('Row bytes -> Arrow', [
      'beam_io_arrow::convert', 'beam_io_arrow::array', 'beam_io_arrow::schema',
      'apache_beam_io_arrow::convert', 'apache_beam_io_arrow::array', 'apache_beam_io_arrow::schema',
    ]),
    new AbstractMap.SimpleImmutableEntry<String, List<String>>('Kafka JSON', [
      'beam_io_json::', 'json_io::', 'apache_beam_io_json::',
      'beam_io_kafka::codec::', 'kafka_io::codec::', 'apache_beam_io_kafka::codec::', 'serde_json::',
    ]),
    new AbstractMap.SimpleImmutableEntry<String, List<String>>('Kafka connector', [
      'beam_io_kafka::', 'kafka_io::', 'apache_beam_io_kafka::',
    ]),
    new AbstractMap.SimpleImmutableEntry<String, List<String>>('librdkafka', [
      'rdkafka::', 'rdkafka_sys::',
    ]),
    new AbstractMap.SimpleImmutableEntry<String, List<String>>('Harness data plane', [
      'beam_harness::', 'apache_beam_harness::', 'harness::',
    ]),
    new AbstractMap.SimpleImmutableEntry<String, List<String>>('Core coders', [
      'apache_beam_core::coders::', 'apache_beam_core::coders', 'core::coders::',
      'beam::coders::', 'beam::coders',
    ]),
    new AbstractMap.SimpleImmutableEntry<String, List<String>>('Core transforms', [
      'apache_beam_core::transforms::', 'apache_beam_core::transforms',
      'beam::transforms::', 'beam::transforms',
    ]),
    new AbstractMap.SimpleImmutableEntry<String, List<String>>('gRPC / protobuf / TLS', [
      'tonic::', 'h2::', 'rustls::', 'prost::',
    ]),
    new AbstractMap.SimpleImmutableEntry<String, List<String>>('Tokio/runtime', ['tokio::']),
  ]

  private static final List<String[]> C_PREFIXES = [
    ['rd_', 'librdkafka'] as String[],
    ['crc32c', 'librdkafka'] as String[],
  ]

  private static final Map<String, String> EXACT_MATCHES = [
    malloc           : 'Allocation/memcpy',
    free             : 'Allocation/memcpy',
    madvise          : 'Allocation/memcpy',
    _platform_memmove: 'Allocation/memcpy',
    mi_malloc        : 'Allocation/memcpy',
    mi_free          : 'Allocation/memcpy',
    mi_calloc        : 'Allocation/memcpy',
    mi_realloc       : 'Allocation/memcpy',
  ]

  // Leaves of a waiting thread: samples here do not catch the thread running.
  private static final Set<String> IDLE_FUNCS = Collections.unmodifiableSet(new HashSet<String>([
    '__psynch_cvwait', 'kevent', '__semwait_signal', 'mach_msg2_trap', '__workq_kernreturn',
    'semaphore_wait_trap', 'semaphore_timedwait_trap', '__psynch_mutexwait', '__ulock_wait',
    '__ulock_wait2', 'poll', '__select', 'epoll_wait', 'syscall', 'futex_wait',
    '__futex_abstimed_wait_common',
  ]))

  private static final Pattern GNU_REAL_RE = Pattern.compile(
      /(?m)^\s*Elapsed \(wall clock\) time \(h:mm:ss or m:ss\):\s*([\d:.]+)/)
  private static final Pattern GNU_USER_RE = Pattern.compile(/(?m)^\s*User time \(seconds\):\s*([\d.]+)/)
  private static final Pattern GNU_SYS_RE = Pattern.compile(/(?m)^\s*System time \(seconds\):\s*([\d.]+)/)
  private static final Pattern GNU_RSS_RE = Pattern.compile(/(?m)^\s*Maximum resident set size \(kbytes\):\s*(\d+)/)
  private static final Pattern MAC_TIME_RE = Pattern.compile(
      /(?m)^\s*([\d.]+)\s+real\s+([\d.]+)\s+user\s+([\d.]+)\s+sys/)
  private static final Pattern MAC_RSS_RE = Pattern.compile(/(?m)^\s*(\d+)\s+maximum resident set size/)

  private static class Totals {
    long rustNonIdleSamples
    long rustIdleSamples
    long rustBusySamples
    long prismNonIdleSamples
    long prismIdleSamples
    long rustCpuUs
    long prismCpuUs
    Map<String, Long> funcSelfTime = new LinkedHashMap<>()
    Map<String, Long> stageSelfTime = new LinkedHashMap<>()
    Map<String, Long> stageInclusiveTime = new LinkedHashMap<>()
  }

  private static class TimeStats {
    double realTime
    double userTime
    double sysTime
    double peakRssMb
  }

  /** Renders the Markdown summary and writes it to {@code summaryOut}. */
  static void writeSummary(File profileGz, File timeFile, Long rows, File summaryOut) {
    Object prof = loadProfile(profileGz)
    Object syms = loadSymbols(profileGz)
    Totals totals = aggregate(prof, syms)
    TimeStats stats = parseTime(timeFile)
    boolean hasProf = profileGz != null
    double intervalMs = hasProf ? extractIntervalMs(prof) : 1.0d
    String rendered = render(hasProf, syms != null, intervalMs, totals, stats, rows)
    summaryOut.parentFile.mkdirs()
    summaryOut.setText(rendered, 'UTF-8')
  }

  private static Object loadProfile(File profileGz) {
    if (profileGz == null || !profileGz.isFile()) {
      return null
    }
    new GZIPInputStream(new FileInputStream(profileGz)).withCloseable { InputStream gis ->
      return new JsonSlurper().parse(gis, 'UTF-8')
    }
  }

  private static Object loadSymbols(File profileGz) {
    if (profileGz == null) {
      return null
    }
    File symsFile = new File(profileGz.path.replace('.gz', '.syms.json'))
    if (!symsFile.isFile()) {
      return null
    }
    return new JsonSlurper().parse(symsFile, 'UTF-8')
  }

  @CompileDynamic
  private static double extractIntervalMs(Object prof) {
    if (prof == null || prof.meta == null || prof.meta.interval == null) {
      return 1.0d
    }
    return ((Number) prof.meta.interval).doubleValue()
  }

  private static String classify(String name) {
    if (EXACT_MATCHES.containsKey(name)) {
      return EXACT_MATCHES[name]
    }
    if (name.startsWith('_xzm_')) {
      return 'Allocation/memcpy'
    }
    for (String[] pair : C_PREFIXES) {
      if (name.startsWith(pair[0])) {
        return pair[1]
      }
    }
    String[] segments = name.replace('<', '').replace('>', '').replace(' as ', '::').split('::', -1)
    for (Map.Entry<String, List<String>> entry : STAGE_PATTERNS) {
      for (String prefix : entry.value) {
        if (matchesPrefix(segments, prefix)) {
          return entry.key
        }
      }
    }
    return 'User code / other crates'
  }

  private static Set<String> classifyInclusive(List<String> frames) {
    Set<String> stages = new LinkedHashSet<>()
    for (String name : frames) {
      if (EXACT_MATCHES.containsKey(name) || name.startsWith('_xzm_')) {
        stages.add('Allocation/memcpy')
        continue
      }
      boolean cHit = false
      for (String[] pair : C_PREFIXES) {
        if (name.startsWith(pair[0])) {
          stages.add(pair[1])
          cHit = true
          break
        }
      }
      if (cHit) {
        continue
      }
      String[] segments = name.replace('<', '').replace('>', '').replace(' as ', '::').split('::', -1)
      boolean matched = false
      for (Map.Entry<String, List<String>> entry : STAGE_PATTERNS) {
        for (String prefix : entry.value) {
          if (matchesPrefix(segments, prefix)) {
            stages.add(entry.key)
            matched = true
            break
          }
        }
        if (matched) {
          break
        }
      }
    }
    return stages
  }

  private static boolean matchesPrefix(String[] segments, String prefix) {
    String trimmed = prefix.endsWith('::') ? prefix.substring(0, prefix.length() - 2) : prefix
    String[] parts = trimmed.split('::', -1)
    if (segments.length < parts.length) {
      return false
    }
    for (int i = 0; i < parts.length; i++) {
      if (segments[i] != parts[i]) {
        return false
      }
    }
    return true
  }

  @CompileDynamic
  private static Integer findSymbol(List st, long address) {
    int low = 0
    int high = st.size() - 1
    int best = -1
    while (low <= high) {
      int mid = (low + high) >>> 1
      long rva = ((Number) st[mid].rva).longValue()
      if (rva <= address) {
        best = mid
        low = mid + 1
      } else {
        high = mid - 1
      }
    }
    if (best >= 0) {
      def sym = st[best]
      if (sym.size != null) {
        long end = ((Number) sym.rva).longValue() + ((Number) sym.size).longValue()
        if (address < end) {
          return ((Number) sym.symbol).intValue()
        }
      } else {
        return ((Number) sym.symbol).intValue()
      }
    }
    return null
  }

  @CompileDynamic
  private static String symbolize(String name, Long address, String debugName, String codeId, Object syms) {
    if (!name.startsWith('0x') || address == null || syms == null) {
      return name
    }
    List data = syms.data ?: []
    for (def slib : data) {
      if ((codeId != null && slib.code_id == codeId) || slib.debug_name == debugName) {
        List st = slib.symbol_table ?: []
        if (!st.isEmpty()) {
          Integer symIdx = findSymbol(st, address)
          if (symIdx != null && symIdx < syms.string_table.size()) {
            return syms.string_table[symIdx].toString()
          }
        }
        break
      }
    }
    return name
  }

  @CompileDynamic
  private static Totals aggregate(Object prof, Object syms) {
    Totals totals = new Totals()
    if (prof == null) {
      return totals
    }
    List threads = prof.threads ?: []
    Set<Object> prismPids = new HashSet<>()
    for (def t : threads) {
      String processName = (t.processName ?: t.name ?: '').toString().toLowerCase(Locale.ROOT)
      if (processName.contains('prism')) {
        prismPids.add(t.pid)
      }
    }

    def shared = prof.shared ?: [:]
    List libs = prof.libs ?: []
    for (def t : threads) {
      boolean isPrism = prismPids.contains(t.pid)
      def frameTable = t.frameTable ?: shared.frameTable ?: [:]
      def funcTable = t.funcTable ?: shared.funcTable ?: [:]
      def resourceTable = t.resourceTable ?: shared.resourceTable ?: [:]
      def stackTable = t.stackTable ?: shared.stackTable ?: [:]
      List stringArray = t.stringArray ?: t.stringTable ?: shared.stringArray ?: shared.stringTable ?: []

      def samples = t.samples ?: [:]
      List stackData = samples.stack ?: []
      List weightData = samples.weight ?: []
      List cpuDeltaData = samples.threadCPUDelta ?: []
      List stackFrames = stackTable.frame ?: []
      List stackPrefix = stackTable.prefix ?: []
      List frameFuncs = frameTable.func ?: []
      List frameAddrs = frameTable.address ?: []
      List funcNames = funcTable.name ?: []
      List funcResources = funcTable.resource ?: []
      List resLibs = resourceTable.lib ?: []

      for (int idx = 0; idx < stackData.size(); idx++) {
        def stackObj = stackData[idx]
        if (stackObj == null) {
          continue
        }
        long weight = idx < weightData.size() && weightData[idx] != null
            ? ((Number) weightData[idx]).longValue() : 1L
        long deltaUs = idx < cpuDeltaData.size() && cpuDeltaData[idx] != null
            ? ((Number) cpuDeltaData[idx]).longValue() : 0L
        if (isPrism) {
          totals.prismCpuUs += deltaUs
        } else {
          totals.rustCpuUs += deltaUs
        }

        Integer curr = ((Number) stackObj).intValue()
        List<String> frames = []
        while (curr != null) {
          if (curr >= stackFrames.size()) {
            break
          }
          int fIdx = ((Number) stackFrames[curr]).intValue()
          if (fIdx >= frameFuncs.size()) {
            break
          }
          int funcIdx = ((Number) frameFuncs[fIdx]).intValue()
          Long address = (fIdx < frameAddrs.size() && frameAddrs[fIdx] != null)
              ? ((Number) frameAddrs[fIdx]).longValue() : null
          String name = ''
          if (funcIdx < funcNames.size()) {
            int nameIdx = ((Number) funcNames[funcIdx]).intValue()
            if (nameIdx < stringArray.size()) {
              name = stringArray[nameIdx].toString()
            }
          }
          String debugName = null
          String codeId = null
          if (address != null && syms != null && funcIdx < funcResources.size() && funcResources[funcIdx] != null) {
            int resIdx = ((Number) funcResources[funcIdx]).intValue()
            if (resIdx < resLibs.size() && resLibs[resIdx] != null) {
              int libIdx = ((Number) resLibs[resIdx]).intValue()
              if (libIdx < libs.size()) {
                def libEntry = libs[libIdx]
                debugName = libEntry.debugName?.toString()
                codeId = libEntry.codeId?.toString()
              }
            }
          }
          if (debugName == 'prism-darwin-arm64') {
            debugName = ''
          }
          frames.add(symbolize(name, address, debugName, codeId, syms))
          curr = (curr < stackPrefix.size() && stackPrefix[curr] != null)
              ? ((Number) stackPrefix[curr]).intValue() : null
        }

        if (frames.isEmpty()) {
          if (isPrism) {
            totals.prismIdleSamples += weight
          } else {
            totals.rustIdleSamples += weight
          }
          continue
        }

        String leaf = frames[0]
        boolean isIdle = IDLE_FUNCS.contains(leaf) || (!cpuDeltaData.isEmpty() && deltaUs == 0L)
        if (isPrism) {
          if (isIdle) {
            totals.prismIdleSamples += weight
          } else {
            totals.prismNonIdleSamples += weight
          }
        } else if (isIdle) {
          totals.rustIdleSamples += weight
        } else {
          totals.rustNonIdleSamples += weight
          totals.rustBusySamples += weight
          totals.funcSelfTime[leaf] = (totals.funcSelfTime[leaf] ?: 0L) + weight
          String stage = classify(leaf)
          totals.stageSelfTime[stage] = (totals.stageSelfTime[stage] ?: 0L) + weight
          for (String inc : classifyInclusive(frames)) {
            totals.stageInclusiveTime[inc] = (totals.stageInclusiveTime[inc] ?: 0L) + weight
          }
        }
      }
    }
    return totals
  }

  private static TimeStats parseTime(File timeFile) {
    if (timeFile == null || !timeFile.isFile()) {
      return null
    }
    String content = timeFile.getText('UTF-8')
    TimeStats stats = new TimeStats()
    Matcher m = GNU_REAL_RE.matcher(content)
    if (m.find()) {
      String[] parts = m.group(1).split(':')
      if (parts.length == 2) {
        stats.realTime = Double.parseDouble(parts[0]) * 60.0d + Double.parseDouble(parts[1])
      } else if (parts.length == 3) {
        stats.realTime = Double.parseDouble(parts[0]) * 3600.0d +
            Double.parseDouble(parts[1]) * 60.0d + Double.parseDouble(parts[2])
      } else {
        stats.realTime = Double.parseDouble(parts[0])
      }
    }
    m = GNU_USER_RE.matcher(content)
    if (m.find()) {
      stats.userTime = Double.parseDouble(m.group(1))
    }
    m = GNU_SYS_RE.matcher(content)
    if (m.find()) {
      stats.sysTime = Double.parseDouble(m.group(1))
    }
    m = GNU_RSS_RE.matcher(content)
    if (m.find()) {
      stats.peakRssMb = Double.parseDouble(m.group(1)) / 1024.0d
    }
    m = MAC_TIME_RE.matcher(content)
    if (m.find()) {
      stats.realTime = Double.parseDouble(m.group(1))
      stats.userTime = Double.parseDouble(m.group(2))
      stats.sysTime = Double.parseDouble(m.group(3))
    }
    m = MAC_RSS_RE.matcher(content)
    if (m.find()) {
      stats.peakRssMb = Double.parseDouble(m.group(1)) / 1024.0d / 1024.0d
    }
    return (stats.userTime > 0.0d || stats.peakRssMb > 0.0d) ? stats : null
  }

  private static String render(
      boolean hasProf, boolean hasSyms, double intervalMs, Totals totals, TimeStats stats, Long rows) {
    List<String> lines = []
    if (hasProf) {
      lines.add('## CPU Breakdown by Stage')
      if (!hasSyms) {
        lines.add('\n> **Note**: No `<profile>.syms.json` sidecar found. Frame names are raw addresses. ' +
            'Provide the sidecar or run `samply record` with `--unstable-presymbolicate` to see Rust ' +
            'function names.\n')
      }
      lines.add('Percentages reflect self-time distribution among categorized non-idle frames in the Rust process.\n')
      lines.add('| Stage | Self CPU % |')
      lines.add('|---|---|')
      totals.stageSelfTime.entrySet().toList().sort { Map.Entry<String, Long> a, Map.Entry<String, Long> b ->
        b.value <=> a.value
      }.each { Map.Entry<String, Long> e ->
        double pct = totals.rustNonIdleSamples > 0L ? (100.0d * e.value / totals.rustNonIdleSamples) : 0.0d
        lines.add(String.format(Locale.US, '| %s | %.1f%% |', e.key, pct))
      }

      lines.add('\n## Inclusive % by Stage')
      lines.add('A sample counts once per stage present in its stack. Unmatched fallback stages are excluded.\n')
      lines.add('| Stage | Inclusive CPU % |')
      lines.add('|---|---|')
      totals.stageInclusiveTime.entrySet().toList().sort { Map.Entry<String, Long> a, Map.Entry<String, Long> b ->
        b.value <=> a.value
      }.each { Map.Entry<String, Long> e ->
        double pct = totals.rustNonIdleSamples > 0L ? (100.0d * e.value / totals.rustNonIdleSamples) : 0.0d
        lines.add(String.format(Locale.US, '| %s | %.1f%% |', e.key, pct))
      }

      long totalRust = totals.rustBusySamples + totals.rustIdleSamples
      long totalNonIdle = totals.rustNonIdleSamples + totals.prismNonIdleSamples
      if (totalNonIdle > 0L) {
        lines.add(String.format(Locale.US, '\n- **Prism**: %.1f%% of the non-idle CPU',
            100.0d * totals.prismNonIdleSamples / totalNonIdle))
        lines.add(String.format(Locale.US, '- **Rust**: %.1f%% of the non-idle CPU',
            100.0d * totals.rustNonIdleSamples / totalNonIdle))
      }
      if (totalRust > 0L) {
        lines.add(String.format(Locale.US, '*(Rust threads were idle in %.1f%% of their samples)*\n',
            100.0d * totals.rustIdleSamples / totalRust))
      }

      lines.add('## Top 15 Hot Frames (Self Time, Non-Idle)\n')
      lines.add('| Frame | Self CPU % |')
      lines.add('|---|---|')
      totals.funcSelfTime.entrySet().toList().sort { Map.Entry<String, Long> a, Map.Entry<String, Long> b ->
        b.value <=> a.value
      }.take(15).each { Map.Entry<String, Long> e ->
        double pct = totals.rustNonIdleSamples > 0L ? (100.0d * e.value / totals.rustNonIdleSamples) : 0.0d
        String display = e.key.length() > 80 ? (e.key.substring(0, 77) + '...') : e.key
        lines.add(String.format(Locale.US, '| `%s` | %.1f%% |', display, pct))
      }
    }

    if (stats != null) {
      lines.add(hasProf ? '## Profile Execution Metrics' : '\n## Profile Execution Metrics')
      if (stats.peakRssMb > 0.0d) {
        lines.add(String.format(Locale.US, '- **Peak RSS**: %.1f MB', stats.peakRssMb))
      }
      if (stats.userTime > 0.0d || stats.sysTime > 0.0d) {
        lines.add(String.format(Locale.US, '- **Real Time**: %.2fs', stats.realTime))
        lines.add(String.format(Locale.US,
            '- **Total CPU Time (user+sys)**: %.2fs (includes waited-for children like Prism)',
            stats.userTime + stats.sysTime))
      }
    }

    if (hasProf) {
      double rustCpuS = totals.rustCpuUs > 0L
          ? (totals.rustCpuUs / 1_000_000.0d)
          : (totals.rustNonIdleSamples * intervalMs / 1000.0d)
      double prismCpuS = totals.prismCpuUs > 0L
          ? (totals.prismCpuUs / 1_000_000.0d)
          : (totals.prismNonIdleSamples * intervalMs / 1000.0d)
      if (stats == null) {
        lines.add('\n## Profile Execution Metrics')
      }
      if (rows != null && rows > 0L) {
        lines.add(String.format(Locale.US, '- **Rows Processed**: %,d', rows))
      }
      lines.add(String.format(Locale.US, '- **Rust CPU Time**: %.2f s', rustCpuS))
      lines.add(String.format(Locale.US, '- **Prism CPU Time**: %.2f s', prismCpuS))
      if (rows != null && rows > 0L) {
        lines.add(String.format(Locale.US, '- **CPU Time / 1M rows (Rust only)**: %.2f CPU seconds',
            rustCpuS / (rows / 1_000_000.0d)))
      }
    }
    return lines.join('\n') + '\n'
  }
}
