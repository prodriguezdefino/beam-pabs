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
package org.apache.beam.gradle.rust.workspace

import groovy.json.JsonSlurper
import groovy.transform.CompileDynamic
import groovy.transform.CompileStatic
import java.util.regex.Matcher
import java.util.regex.Pattern
import org.gradle.api.logging.Logger

/**
 * Host-side test quality analysis: per-test coverage overlap, mutation kill matrix and
 * remove/merge candidate classification.
 */
@CompileStatic
class RustTestQualityReport {

  private static final Pattern STR_OR_CHAR_RE = Pattern.compile(/"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'/)
  private static final Pattern FAIL_RE = Pattern.compile(
      /^\s*(?:FAIL|TIMEOUT|SIGSEGV|SIGABRT)\s+\[.*?\]\s+(?:\(\s*\d+\/\d+\)\s+)?\S+?::(\S+)\s+(\S+)/)
  private static final Pattern FAIL_LIB_RE = Pattern.compile(
      /^\s*(?:FAIL|TIMEOUT|SIGSEGV|SIGABRT)\s+\[.*?\]\s+(?:\(\s*\d+\/\d+\)\s+)?([^\s:]+)\s+(\S+)\s*$/)
  private static final Set<String> CAUGHT = Collections.unmodifiableSet(
      new LinkedHashSet<String>(['CaughtMutant', 'Timeout']))

  private static final String REVIEW = 'review (kills no mutant)'
  private static final String SOLE = 'keep (sole killer)'
  private static final String CANDIDATE = 'REMOVE/MERGE candidate'
  private static final String MUTATION_ONLY = 'mutation-redundant only'
  private static final String KEEP = 'keep'

  /** Returns 1-based inclusive line ranges of {@code #[cfg(test)]} items in Rust source. */
  static List<int[]> rustCfgTestRanges(String src) {
    String[] lines = src.split('\n', -1)
    List<int[]> ranges = []
    int i = 0
    while (i < lines.length) {
      if (!lines[i].trim().startsWith('#[cfg(test)]')) {
        i++
        continue
      }
      int j = i + 1
      while (j < lines.length && lines[j].trim().startsWith('#[')) {
        j++
      }
      int depth = 0
      boolean opened = false
      while (j < lines.length) {
        String noComment = lines[j].split('//', 2)[0]
        String clean = STR_OR_CHAR_RE.matcher(noComment).replaceAll('')
        if (!opened && !clean.contains('{') && clean.replaceFirst(/\s+$/, '').endsWith(';')) {
          break
        }
        for (int k = 0; k < clean.length(); k++) {
          char c = clean.charAt(k)
          if (c == (char) '{') {
            depth++
            opened = true
          } else if (c == (char) '}') {
            depth--
          }
        }
        if (opened && depth <= 0) {
          break
        }
        j++
      }
      ranges.add([i + 1, Math.min(j, lines.length - 1) + 1] as int[])
      i = j + 1
    }
    return ranges
  }

  /** Removes {@code #[cfg(test)]} items from Rust source. */
  static String stripRustCfgTest(String src) {
    String[] lines = src.split('\n', -1)
    Set<Integer> drop = new HashSet<>()
    for (int[] r : rustCfgTestRanges(src)) {
      for (int ln = r[0]; ln <= r[1]; ln++) {
        drop.add(ln)
      }
    }
    StringBuilder sb = new StringBuilder()
    boolean first = true
    for (int idx = 0; idx < lines.length; idx++) {
      if (!drop.contains(idx + 1)) {
        if (!first) {
          sb.append('\n')
        }
        sb.append(lines[idx])
        first = false
      }
    }
    return sb.toString()
  }

  private static class TestMeta {
    String binary
    String test
    String status
    double seconds

    String fullName() {
      return "${binary}::${test}"
    }
  }

  private static class MutantRow {
    String key
    String desc
    String summary
    Set<String> tests = new LinkedHashSet<>()
  }

  private static class CandidateRow {
    String category
    String test
    String lines
    String uniqueLines
    int mutantsKilled
    int soleKills
    String other
    String seconds
  }

  /** Analyzes per-test lcov output and writes the overlap report and redundancy TSV. */
  static void analyzeOverlap(File outDir, File repoRoot, String focus, Logger logger) {
    String normFocus = (focus != null && !focus.isEmpty()) ? focus : null
    Map<String, List<int[]>> cfgCache = new HashMap<>()
    Set<String> unreadable = new HashSet<>()
    Map<String, TestMeta> meta = new LinkedHashMap<>()
    Map<String, Set<String>> tests = new LinkedHashMap<>()
    Set<String> instAll = new HashSet<>()

    List<String> rows = new File(outDir, 'tests.tsv').readLines('UTF-8')
    for (int idx = 1; idx < rows.size(); idx++) {
      String row = rows[idx]
      if (row.isEmpty()) {
        continue
      }
      String[] parts = row.split('\t', -1)
      if (parts.length < 5) {
        continue
      }
      String id = parts[0]
      meta[id] = new TestMeta(
          binary: parts[1],
          test: parts[2],
          status: parts[3],
          seconds: Double.parseDouble(parts[4]))
      File lcovFile = new File(outDir, "lcov/${id}.info")
      if (lcovFile.isFile()) {
        Set<String> cov = new HashSet<>()
        Set<String> inst = new HashSet<>()
        parseLcov(lcovFile, repoRoot, cfgCache, unreadable, cov, inst)
        instAll.addAll(inst)
        if (normFocus != null) {
          cov = cov.findAll { String k -> k.contains(normFocus) } as Set<String>
        }
        tests[id] = cov
      }
    }
    if (normFocus != null) {
      instAll = instAll.findAll { String k -> k.contains(normFocus) } as Set<String>
    }

    Set<String> union = new HashSet<>()
    Map<String, Integer> hitCount = new HashMap<>()
    tests.values().each { Set<String> s ->
      union.addAll(s)
      s.each { String k -> hitCount[k] = (hitCount[k] ?: 0) + 1 }
    }

    StringBuilder report = new StringBuilder()
    report.append("# Per-test overlap report  (focus=${normFocus ?: 'whole crate'})\n\n")
    if (!unreadable.isEmpty()) {
      report.append("warning: ${unreadable.size()} source files not readable; their #[cfg(test)] " +
          'lines count as production\n\n')
    }
    int failed = (int) meta.values().count { TestMeta m -> m.status != 'pass' }
    double totalSec = meta.values().collect { TestMeta m -> m.seconds }.sum() as Double ?: 0.0d
    report.append(String.format('tests run: %d  failed/timeout: %d  total test time: %.1fs%n',
        meta.size(), failed, totalSec))
    if (!instAll.isEmpty()) {
      int coveredUnion = (int) instAll.count { String k -> union.contains(k) }
      report.append(String.format('instrumented prod lines: %d  covered by union: %d (%.1f%%)%n',
          instAll.size(), coveredUnion, 100.0d * coveredUnion / instAll.size()))
    }
    Map<String, Set<String>> touching = new LinkedHashMap<>()
    tests.each { String id, Set<String> s ->
      if (!s.isEmpty()) {
        touching[id] = s
      }
    }
    report.append("tests touching focus code: ${touching.size()}\n")

    Map<Integer, Integer> hist = new HashMap<>()
    hitCount.values().each { Integer v ->
      int capped = Math.min(v, 50)
      hist[capped] = (hist[capped] ?: 0) + 1
    }
    int[][] buckets = [[1, 1], [2, 5], [6, 20], [21, 50]] as int[][]
    report.append('\nlines covered by N tests:\n')
    for (int[] b : buckets) {
      int n = 0
      for (int k = b[0]; k <= b[1]; k++) {
        n += (hist[k] ?: 0)
      }
      report.append(String.format('  %2d-%-2d%s: %6d lines (%.1f%%)%n',
          b[0], b[1], b[1] == 50 ? '+' : ' ', n, 100.0d * n / Math.max(hitCount.size(), 1)))
    }

    Map<Set<String>, List<String>> groups = new LinkedHashMap<>()
    touching.each { String id, Set<String> s ->
      groups.computeIfAbsent(s, { new ArrayList<String>() }).add(id)
    }
    List<List<String>> dups = groups.values().findAll { List<String> g -> g.size() > 1 }
        .toList().sort { List<String> a, List<String> b -> b.size() <=> a.size() }
    int dupTests = (dups.collect { List<String> g -> g.size() }.sum() as Integer) ?: 0
    int removable = (dups.collect { List<String> g -> g.size() - 1 }.sum() as Integer) ?: 0
    report.append("\nidentical-coverage groups: ${dups.size()} (covering ${dupTests} tests; " +
        "${removable} removable without line loss)\n")
    dups.take(15).each { List<String> g ->
      String preview = g.take(6).collect { String id -> meta[id].fullName() }.join(', ')
      report.append("  [${g.size()}] ${preview}${g.size() > 6 ? ' ...' : ''}\n")
    }

    Map<String, Integer> uniq = new LinkedHashMap<>()
    Set<String> zero = new HashSet<>()
    touching.each { String id, Set<String> s ->
      int u = (int) s.count { String k -> hitCount[k] == 1 }
      uniq[id] = u
      if (u == 0) {
        zero.add(id)
      }
    }
    report.append("\ntests with zero unique lines: ${zero.size()} / ${touching.size()}\n")

    List<Map.Entry<String, Set<String>>> bySize = touching.entrySet().toList()
        .sort { Map.Entry<String, Set<String>> a, Map.Entry<String, Set<String>> b ->
          a.value.size() <=> b.value.size()
        }
    Map<String, String> subsumed = new HashMap<>()
    for (Map.Entry<String, Set<String>> e : bySize) {
      for (Map.Entry<String, Set<String>> other : touching.entrySet()) {
        if (e.key != other.key && other.value.size() > e.value.size() && other.value.containsAll(e.value)) {
          subsumed[e.key] = other.key
          break
        }
      }
    }
    report.append("tests strictly subsumed by another single test: ${subsumed.size()}\n")

    Set<String> remaining = new HashSet<>(union)
    Set<String> chosenSet = new HashSet<>()
    Map<String, Set<String>> pool = new LinkedHashMap<>(touching)
    while (!remaining.isEmpty() && !pool.isEmpty()) {
      String best = null
      int bestGain = 0
      pool.each { String id, Set<String> s ->
        int g = (int) s.count { String k -> remaining.contains(k) }
        if (g > bestGain) {
          bestGain = g
          best = id
        }
      }
      if (best == null || bestGain == 0) {
        break
      }
      chosenSet.add(best)
      remaining.removeAll(pool.remove(best))
    }
    report.append(String.format('%ngreedy minimal cover: %d tests reach the same line coverage as %d (%.0f%%)%n',
        chosenSet.size(), touching.size(), 100.0d * chosenSet.size() / Math.max(touching.size(), 1)))

    report.append('\nper test file: tests | zero-unique | subsumed | in-min-cover | seconds\n')
    Map<String, double[]> perBin = new LinkedHashMap<>()
    touching.keySet().each { String id ->
      TestMeta m = meta[id]
      double[] v = perBin.computeIfAbsent(m.binary, { new double[5] })
      v[0] += 1
      v[1] += zero.contains(id) ? 1 : 0
      v[2] += subsumed.containsKey(id) ? 1 : 0
      v[3] += chosenSet.contains(id) ? 1 : 0
      v[4] += m.seconds
    }
    perBin.entrySet().toList().sort { Map.Entry<String, double[]> a, Map.Entry<String, double[]> b ->
      Double.compare(b.value[0], a.value[0])
    }.each { Map.Entry<String, double[]> e ->
      double[] v = e.value
      report.append(String.format('  %-40s %4d %5d %5d %5d %8.1f%n',
          e.key, (int) v[0], (int) v[1], (int) v[2], (int) v[3], v[4]))
    }

    if (!instAll.isEmpty()) {
      report.append('\nper source file: covered/instrumented, mean tests per covered line\n')
      Map<String, int[]> perFile = new LinkedHashMap<>()
      instAll.each { String k ->
        String file = k.substring(0, k.lastIndexOf(':'))
        int[] v = perFile.computeIfAbsent(file, { new int[3] })
        v[1] += 1
        if (union.contains(k)) {
          v[0] += 1
          v[2] += (hitCount[k] ?: 0)
        }
      }
      perFile.entrySet().toList().sort { Map.Entry<String, int[]> a, Map.Entry<String, int[]> b ->
        Double.compare(a.value[0] / (double) Math.max(a.value[1], 1),
            b.value[0] / (double) Math.max(b.value[1], 1))
      }.each { Map.Entry<String, int[]> e ->
        int[] v = e.value
        String rel = e.key.contains('/sdks/rust/') ? e.key.substring(e.key.lastIndexOf('/sdks/rust/') + 11) : e.key
        report.append(String.format('  %-55s %5d/%-5d %5.1f%%  x%.1f%n',
            rel, v[0], v[1], 100.0d * v[0] / Math.max(v[1], 1), v[2] / (double) Math.max(v[0], 1)))
      }
    }

    String suffix = normFocus != null
        ? normFocus.replaceAll(/^\/+|\/+$/, '').replace('/', '_')
        : 'all'
    File tsvFile = new File(outDir, "redundancy_${suffix}.tsv")
    Map<String, Integer> gid = new HashMap<>()
    for (int idx = 0; idx < dups.size(); idx++) {
      for (String id : dups[idx]) {
        gid[id] = idx
      }
    }
    StringBuilder tsv = new StringBuilder(
        'test\tlines\tunique\tidentical_group\tsubsumed_by\tin_min_cover\tseconds\n')
    touching.each { String id, Set<String> s ->
      String sub = subsumed.containsKey(id) ? meta[subsumed[id]].fullName() : ''
      String groupStr = gid.containsKey(id) ? gid[id].toString() : ''
      tsv.append("${meta[id].fullName()}\t${s.size()}\t${uniq[id]}\t${groupStr}\t${sub}\t" +
          "${chosenSet.contains(id) ? 'True' : 'False'}\t${meta[id].seconds}\n")
    }
    tsvFile.setText(tsv.toString(), 'UTF-8')
    report.append("\nper-test TSV written to ${tsvFile}\n")

    File reportFile = normFocus != null
        ? new File(outDir, "overlap_report_${suffix}.txt")
        : new File(outDir, 'overlap_report.txt')
    reportFile.setText(report.toString(), 'UTF-8')
    logger.lifecycle(report.toString().stripTrailing())
  }

  private static void parseLcov(
      File lcovFile,
      File repoRoot,
      Map<String, List<int[]>> cfgCache,
      Set<String> unreadable,
      Set<String> cov,
      Set<String> inst) {
    String curFile = null
    lcovFile.eachLine('UTF-8') { String line ->
      if (line.startsWith('SF:')) {
        curFile = line.substring(3).trim()
      } else if (line.startsWith('DA:') && curFile != null) {
        String[] parts = line.substring(3).split(',', -1)
        if (parts.length >= 2) {
          int ln = Integer.parseInt(parts[0].trim())
          int cnt = Integer.parseInt(parts[1].trim())
          if (isProdLine(curFile, ln, repoRoot, cfgCache, unreadable)) {
            String key = "${curFile}:${ln}"
            inst.add(key)
            if (cnt > 0) {
              cov.add(key)
            }
          }
        }
      }
    }
  }

  private static boolean isProdLine(
      String filePath, int lineNo, File repoRoot, Map<String, List<int[]>> cache, Set<String> unreadable) {
    List<int[]> ranges = cache[filePath]
    if (ranges == null) {
      File hostFile = filePath.startsWith('/workspace/')
          ? new File(repoRoot, filePath.substring('/workspace/'.length()))
          : new File(filePath)
      if (!hostFile.isFile()) {
        unreadable.add(hostFile.path)
        ranges = Collections.emptyList()
      } else {
        ranges = rustCfgTestRanges(hostFile.getText('UTF-8'))
      }
      cache[filePath] = ranges
    }
    for (int[] r : ranges) {
      if (lineNo >= r[0] && lineNo <= r[1]) {
        return false
      }
    }
    return true
  }

  /** Analyzes cargo-mutants outcomes and writes {@code kill_matrix.txt} and {@code kill_matrix.tsv}. */
  static void killMatrix(File outDir, File redundancyFile, Logger logger) {
    File d = mutantsOutDir(outDir)
    List<MutantRow> rows = loadOutcomes(d, null)
    Map<String, Integer> summary = new LinkedHashMap<>()
    Map<String, Set<String>> kills = new LinkedHashMap<>()
    List<String> missed = []
    for (MutantRow r : rows) {
      summary[r.summary] = (summary[r.summary] ?: 0) + 1
      if (CAUGHT.contains(r.summary)) {
        kills[r.key] = r.tests
      } else if (r.summary == 'MissedMutant') {
        missed.add(r.desc)
      }
    }
    int caught = (summary['CaughtMutant'] ?: 0)
    int timeout = (summary['Timeout'] ?: 0)
    int missedCount = (summary['MissedMutant'] ?: 0)
    int viable = caught + missedCount + timeout

    StringBuilder report = new StringBuilder()
    report.append("# Mutation report: ${d}\n\n")
    report.append("outcomes: ${summary}\n")
    report.append(String.format('mutation score: %.1f%% of %d viable mutants%n%n',
        100.0d * (caught + timeout) / Math.max(viable, 1), viable))

    Map<String, Integer> killers = new LinkedHashMap<>()
    Map<String, Integer> sole = new LinkedHashMap<>()
    Map<Integer, Integer> dist = new TreeMap<>()
    kills.values().each { Set<String> ts ->
      int capped = Math.min(ts.size(), 50)
      dist[capped] = (dist[capped] ?: 0) + 1
      ts.each { String t -> killers[t] = (killers[t] ?: 0) + 1 }
      if (ts.size() == 1) {
        String only = ts.iterator().next()
        sole[only] = (sole[only] ?: 0) + 1
      }
    }
    report.append("mutants killed by N tests: ${dist}\n")
    if ((dist[0] ?: 0) > 0) {
      report.append("  (${dist[0]} caught mutants have no attributed test: build failures, " +
          'or timeouts without a FAIL line)\n')
    }
    report.append("tests that kill >=1 mutant: ${killers.size()}; " +
        "tests that are the SOLE killer of some mutant: ${sole.size()}\n")

    Set<String> remaining = new HashSet<>(kills.keySet())
    Map<String, Set<String>> testToMutants = new LinkedHashMap<>()
    kills.each { String m, Set<String> ts ->
      ts.each { String t -> testToMutants.computeIfAbsent(t, { new HashSet<String>() }).add(m) }
    }
    List<String> chosen = []
    while (!remaining.isEmpty()) {
      String best = null
      int bestGain = 0
      testToMutants.each { String t, Set<String> ms ->
        int g = (int) ms.count { String m -> remaining.contains(m) }
        if (g > bestGain) {
          bestGain = g
          best = t
        }
      }
      if (best == null || bestGain == 0) {
        break
      }
      chosen.add(best)
      remaining.removeAll(testToMutants[best])
    }
    report.append("greedy minimal test set that kills every caught mutant: ${chosen.size()} tests\n\n")

    report.append('top killers:\n')
    killers.entrySet().toList().sort { Map.Entry<String, Integer> a, Map.Entry<String, Integer> b ->
      (b.value <=> a.value) ?: (a.key <=> b.key)
    }.take(10).each { Map.Entry<String, Integer> e ->
      report.append(String.format('  %4d  %s%n', e.value, e.key))
    }

    report.append("\nmissed mutants (${missed.size()}):\n")
    missed.sort().each { String m -> report.append("  ${m}\n") }

    if (redundancyFile != null && redundancyFile.isFile()) {
      Set<String> covRedundant = new HashSet<>()
      List<String> redLines = redundancyFile.readLines('UTF-8')
      for (int i = 1; i < redLines.size(); i++) {
        String[] parts = redLines[i].split('\t', -1)
        if (parts.length >= 3 && parts[2] == '0') {
          covRedundant.add(parts[0])
        }
      }
      report.append('\ncoverage-redundant tests (0 unique lines) that are nevertheless SOLE killers of a mutant:\n')
      sole.keySet().findAll { String t -> covRedundant.contains(t) }.toList().sort().each { String t ->
        report.append("  ${t}  (sole killer of ${sole[t]})\n")
      }
    }

    File tsvFile = new File(outDir, 'kill_matrix.tsv')
    StringBuilder tsv = new StringBuilder('mutant\toutcome\tkillers\ttests\n')
    for (MutantRow r : rows) {
      tsv.append("${r.desc}\t${r.summary}\t${r.tests.size()}\t${r.tests.toList().sort().join(',')}\n")
    }
    tsvFile.setText(tsv.toString(), 'UTF-8')
    report.append("\nkill matrix written to ${tsvFile}\n")

    File txtFile = new File(outDir, 'kill_matrix.txt')
    txtFile.setText(report.toString(), 'UTF-8')
    logger.lifecycle(report.toString().stripTrailing())
  }

  /** Cross-references coverage redundancy with mutation kills and writes candidate files. */
  static void candidates(
      File redundancyFile,
      List<File> mutantDirs,
      File outTsv,
      File outTxt,
      String testFileRegex,
      Logger logger) {
    Pattern scopeRe = (testFileRegex != null && !testFileRegex.isEmpty()) ? Pattern.compile(testFileRegex) : null
    Map<String, Set<String>> sig = new LinkedHashMap<>()
    int caughtCount = 0
    for (int i = 0; i < mutantDirs.size(); i++) {
      File d = mutantDirs[i]
      String label = "${i}:${d.name}"
      for (MutantRow row : loadOutcomes(d, label)) {
        if (!CAUGHT.contains(row.summary)) {
          continue
        }
        caughtCount++
        row.tests.each { String t -> sig.computeIfAbsent(t, { new HashSet<String>() }).add(row.key) }
      }
    }

    Map<String, String[]> cov = new LinkedHashMap<>()
    List<String> redLines = redundancyFile.readLines('UTF-8')
    for (int i = 1; i < redLines.size(); i++) {
      if (!redLines[i].isEmpty()) {
        String[] parts = redLines[i].split('\t', -1)
        if (parts.length >= 3) {
          cov[parts[0]] = parts
        }
      }
    }

    Map<String, Integer> killerCount = new HashMap<>()
    sig.values().each { Set<String> ms ->
      ms.each { String m -> killerCount[m] = (killerCount[m] ?: 0) + 1 }
    }

    List<CandidateRow> rows = []
    cov.keySet().findAll { String t -> scopeRe == null || scopeRe.matcher(t).lookingAt() }.toList().sort()
        .each { String t ->
          String[] r = cov[t]
          boolean covRed = r[2] == '0'
          Set<String> s = sig[t] ?: Collections.<String>emptySet()
          int sole = (int) s.count { String m -> killerCount[m] == 1 }
          String subsumer = null
          String dup = null
          if (!s.isEmpty()) {
            for (Map.Entry<String, Set<String>> e : sig.entrySet()) {
              String u = e.key
              if (u == t || (scopeRe != null && !scopeRe.matcher(u).lookingAt())) {
                continue
              }
              if (subsumer == null && e.value.size() > s.size() && e.value.containsAll(s)) {
                subsumer = u
              }
              if (dup == null && e.value == s) {
                dup = u
              }
            }
          }
          String cat
          if (s.isEmpty()) {
            cat = REVIEW
          } else if (sole > 0) {
            cat = SOLE
          } else if (covRed && (dup != null || subsumer != null)) {
            cat = CANDIDATE
          } else if (dup != null || subsumer != null) {
            cat = MUTATION_ONLY
          } else {
            cat = KEEP
          }
          String sec = r.length > 6 ? r[6] : ''
          rows.add(new CandidateRow(
              category: cat, test: t, lines: r[1], uniqueLines: r[2],
              mutantsKilled: s.size(), soleKills: sole, other: dup ?: subsumer ?: '', seconds: sec))
        }

    Map<String, Integer> cats = new HashMap<>()
    rows.each { CandidateRow row -> cats[row.category] = (cats[row.category] ?: 0) + 1 }

    StringBuilder report = new StringBuilder()
    report.append('# Test removal/merge candidates\n\n')
    report.append("redundancy: ${redundancyFile}\n")
    report.append("mutant runs: ${mutantDirs.collect { File d -> d.path }.join(', ')} " +
        "(${caughtCount} caught mutants)\n")
    report.append("scope: ${testFileRegex ?: 'all tests in the redundancy TSV'}\n\n")
    report.append("in-scope tests: ${rows.size()}\n")
    for (String c : [KEEP, SOLE, CANDIDATE, MUTATION_ONLY, REVIEW]) {
      report.append(String.format('  %-28s %d%n', c, cats[c] ?: 0))
    }

    rows.sort { CandidateRow a, CandidateRow b -> (a.category <=> b.category) ?: (a.test <=> b.test) }
    StringBuilder tsv = new StringBuilder(
        'category\ttest\tlines\tunique_lines\tmutants_killed\tsole_kills\tsubsumed_by_or_dup_of\tseconds\n')
    for (CandidateRow row : rows) {
      tsv.append("${row.category}\t${row.test}\t${row.lines}\t${row.uniqueLines}\t" +
          "${row.mutantsKilled}\t${row.soleKills}\t${row.other}\t${row.seconds}\n")
    }
    outTsv.parentFile.mkdirs()
    outTsv.setText(tsv.toString(), 'UTF-8')

    report.append('\nREMOVE/MERGE candidates per test file:\n')
    Map<String, Integer> perFileCand = new LinkedHashMap<>()
    Map<String, Integer> perFileTot = new LinkedHashMap<>()
    rows.each { CandidateRow row ->
      String file = row.test.split('::', 2)[0]
      perFileTot[file] = (perFileTot[file] ?: 0) + 1
      if (row.category == CANDIDATE) {
        perFileCand[file] = (perFileCand[file] ?: 0) + 1
      }
    }
    perFileCand.entrySet().toList().sort { Map.Entry<String, Integer> a, Map.Entry<String, Integer> b ->
      (b.value <=> a.value) ?: (a.key <=> b.key)
    }.each { Map.Entry<String, Integer> e ->
      report.append(String.format('  %-40s %d/%d%n', e.key, e.value, perFileTot[e.key]))
    }
    double candSec = 0.0d
    rows.each { CandidateRow row ->
      if (row.category == CANDIDATE && !row.seconds.isEmpty()) {
        candSec += Double.parseDouble(row.seconds)
      }
    }
    report.append(String.format('%ncandidate test time: %.1fs%n', candSec))
    report.append("TSV written to ${outTsv}\n")

    outTxt.parentFile.mkdirs()
    outTxt.setText(report.toString(), 'UTF-8')
    logger.lifecycle(report.toString().stripTrailing())
  }

  private static File mutantsOutDir(File path) {
    File sub = new File(path, 'mutants.out')
    return sub.isDirectory() ? sub : path
  }

  private static Set<String> killingTests(File logFile) {
    Set<String> found = new LinkedHashSet<>()
    if (!logFile.isFile()) {
      return found
    }
    logFile.eachLine('UTF-8') { String line ->
      Matcher m = FAIL_RE.matcher(line)
      if (m.find()) {
        found.add("${m.group(1)}::${m.group(2)}".toString())
        return
      }
      Matcher lib = FAIL_LIB_RE.matcher(line)
      if (lib.find()) {
        found.add("${lib.group(1).replace('-', '_')}::${lib.group(2)}".toString())
      }
    }
    return found
  }

  @CompileDynamic
  private static List<MutantRow> loadOutcomes(File path, String label) {
    File d = mutantsOutDir(path)
    String effectiveLabel = label ?: d.absoluteFile.parentFile?.name ?: d.path
    Object oc = new JsonSlurper().parse(new File(d, 'outcomes.json'), 'UTF-8')
    List<MutantRow> rows = []
    oc.outcomes.each { def o ->
      def sc = o.scenario
      def m = (sc instanceof Map) ? sc.Mutant : null
      if (m == null) {
        return
      }
      def span = m.span?.start ?: [:]
      String fnName = (m.function instanceof Map) ? (m.function.function_name ?: '') : ''
      String repl = m.replacement != null ? m.replacement.toString() : (m.genre ?: '').toString()
      String desc = "${m.file}:${span.line}: ${fnName} :: ${repl}"
      String sum = o.summary.toString()
      String log = (o.log_path ?: '').toString()
      Set<String> tests = new LinkedHashSet<>()
      if (CAUGHT.contains(sum) && !log.isEmpty()) {
        File lp = new File(log)
        if (!lp.isAbsolute()) {
          lp = new File(d, log)
        }
        if (!lp.isFile()) {
          lp = new File(d, "log/${new File(log).name}")
        }
        tests = killingTests(lp)
      }
      String base = log.isEmpty() ? desc : new File(log).name
      rows.add(new MutantRow(key: "${effectiveLabel}:${base}", desc: desc, summary: sum, tests: tests))
    }
    return rows
  }
}
