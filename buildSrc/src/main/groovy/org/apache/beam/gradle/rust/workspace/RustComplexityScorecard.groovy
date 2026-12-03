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

import groovy.json.JsonOutput
import groovy.json.JsonSlurper
import groovy.transform.CompileDynamic
import groovy.transform.CompileStatic
import java.nio.file.Path
import java.util.regex.Matcher
import java.util.regex.Pattern

/**
 * Cross-SDK complexity scorecard (Rust vs Go vs Python).
 *
 * <p>Materializes production source snapshots on the host, runs {@code scc} and {@code lizard}
 * inside the builder container in one batch, and writes {@code scorecard.md} and
 * {@code scorecard.json}.
 */
@CompileStatic
class RustComplexityScorecard {

  private static final List<String> SDKS = ['rust', 'go', 'python']
  private static final List<String> AREA_ORDER = ['engine', 'platform', 'io', 'ml', 'testing']
  private static final Map<String, String> EXT = [rust: '.rs', go: '.go', python: '.py']
  private static final Map<String, String> LANG = [rust: 'rust', go: 'go', python: 'python']
  private static final Map<String, List<String>> COMMENT = [rust: ['//'], go: ['//'], python: ['#']]
  private static final Set<String> SKIP_DIRS = Collections.unmodifiableSet(new HashSet<String>(
      ['target', 'build', 'node_modules', '.git', 'vendor', '__pycache__', 'generated', 'proto']))

  private static final Map<String, String> SECTION_AREA = [
    'Core model'               : 'engine',
    'Windowing'                : 'engine',
    'State and timers'         : 'engine',
    'Splittable DoFn'          : 'engine',
    'Schemas and types'        : 'engine',
    'Portability and deployment': 'platform',
    'Testing and observability': 'testing',
    'I/O connectors'           : 'io',
    'Ecosystem'                : 'ml',
  ]
  private static final Pattern LEGACY_RE = Pattern.compile(
      '#\\[deprecated|@deprecated|\\bDeprecated:|\\bdeprecated\\b|\\blegacy\\b|backwards?[- ]compat' +
      '|for compatibility|compat(ibility)? (shim|layer|alias)|\\bkept for\\b|no longer used' +
      '|\\bold (api|name|behaviou?r)\\b|\\bformerly\\b|\\bwas renamed\\b',
      Pattern.CASE_INSENSITIVE)
  private static final Pattern TRAIT_RE = Pattern.compile(
      /^\s*pub(?:\([^)]*\))?\s+(?:unsafe\s+)?trait\s+(\w+)|^\s*trait\s+(\w+)/)

  private static class AreaSpec {
    File root
    List<String> includes
    List<String> excludes
  }

  private static class SourceFile {
    String rel
    File file
    boolean test
  }

  private static class AreaMetrics {
    int code
    int sccCx
    int files
    int comment
    int funcs
    double ccnAvg
    int ccnP90
    int ccnGt15
    double fnLen
    double params
    int publicItems
    int testLines
    Double testRatio
  }

  /** Generates {@code scorecard.md} and {@code scorecard.json} using {@code runContainerBatch} for scc/lizard. */
  static void generate(
      File repoRoot,
      File tmpDir,
      File mdOut,
      File jsonOut,
      boolean withJavaTs,
      Closure<?> runContainerBatch) {
    File rustRoot = new File(repoRoot, 'sdks/rust')
    File goRoot = new File(repoRoot, 'sdks/go/pkg/beam')
    File pyRoot = new File(repoRoot, 'sdks/python/apache_beam')
    Map<String, Map<String, AreaSpec>> areas = buildAreas(rustRoot, goRoot, pyRoot)
    Map<String, List<File>> examples = buildExamples(repoRoot, rustRoot, pyRoot)

    tmpDir.deleteDir()
    tmpDir.mkdirs()
    try {
      List<String> toolJobs = []
      Map<String, Map<String, List<SourceFile>>> areaFiles = new LinkedHashMap<>()
      Map<String, List<String[]>> legacyHits = new LinkedHashMap<>()

      for (String sdk : SDKS) {
        areaFiles[sdk] = new LinkedHashMap<>()
        File allDir = new File(tmpDir, "${sdk}/_all")
        for (String area : AREA_ORDER) {
          List<SourceFile> all = collectAreaFiles(sdk, areas[area][sdk])
          areaFiles[sdk][area] = all
          List<SourceFile> prod = all.findAll { SourceFile sf -> !sf.test }
          String relDir = "${sdk}/${area}"
          materialize(sdk, prod, new File(tmpDir, relDir))
          materializePrefixed(sdk, area, prod, allDir)
          toolJobs.add("both\t${relDir}\t${LANG[sdk]}".toString())
        }
        legacyHits[sdk] = findLegacyMarkers(allDir)
      }

      Map<String, Map<String, String>> exDirs = new LinkedHashMap<>()
      examples.each { String name, List<File> srcs ->
        exDirs[name] = new LinkedHashMap<>()
        for (int idx = 0; idx < SDKS.size(); idx++) {
          String sdk = SDKS[idx]
          File src = srcs[idx]
          if (src == null || !src.exists()) {
            continue
          }
          List<SourceFile> picked = []
          if (src.isFile()) {
            if (!isTestOrGenerated(sdk, src.name, src)) {
              picked.add(new SourceFile(rel: src.name, file: src, test: false))
            }
          } else {
            walkFiles(src, EXT[sdk]).each { File f ->
              if (!isTestOrGenerated(sdk, f.name, f)) {
                picked.add(new SourceFile(rel: f.name, file: f, test: false))
              }
            }
          }
          if (!picked.isEmpty()) {
            String relDir = "ex_${sdk}_${name}"
            materialize(sdk, picked, new File(tmpDir, relDir))
            exDirs[name][sdk] = relDir
            toolJobs.add("scc\t${relDir}\t${LANG[sdk]}".toString())
          }
        }
      }

      List<Map<String, Object>> excludedMeta = []
      Map<String, List<String[]>> excludedCtx = [
        go    : [
          ['runners/direct/', 'legacy direct runner'],
          ['runners/prism/internal/', 'Prism runner itself (Rust only launches it)'],
          ['runners/dot/', 'dot renderer'],
          ['runners/vet/', 'vet runner'],
        ] as List<String[]>,
        python: [
          ['runners/direct/', 'legacy direct runner'],
          ['runners/portability/fn_api_runner/', 'local FnApiRunner'],
          ['runners/interactive/', 'interactive runner'],
          ['runners/dask/', 'dask runner'],
          ['dataframe/', 'DataFrame API'],
          ['yaml/', 'Beam YAML'],
        ] as List<String[]>,
      ]
      excludedCtx.each { String sdk, List<String[]> items ->
        File root = sdk == 'go' ? goRoot : pyRoot
        for (String[] item : items) {
          String prefix = item[0]
          File base = new File(root, prefix)
          List<SourceFile> picked = []
          if (base.isDirectory()) {
            Path rootPath = root.toPath()
            walkFiles(base, EXT[sdk]).each { File f ->
              String rel = rootPath.relativize(f.toPath()).toString().replace(File.separator, '/')
              if (!isTestOrGenerated(sdk, rel, f)) {
                picked.add(new SourceFile(rel: rel, file: f, test: false))
              }
            }
          }
          String relDir = "ctx/${sdk}/${prefix.replaceAll(/^\/+|\/+$/, '').replace('/', '_')}"
          if (!picked.isEmpty()) {
            materialize(sdk, picked, new File(tmpDir, relDir))
            toolJobs.add("scc\t${relDir}\t${LANG[sdk]}".toString())
          }
          excludedMeta.add([sdk: sdk, path: prefix, what: item[1], relDir: relDir, hasFiles: !picked.isEmpty()])
        }
      }

      new File(tmpDir, 'jobs.tsv').setText(toolJobs.join('\n') + '\n', 'UTF-8')
      runContainerBatch.call(tmpDir)

      Map<String, Map<String, AreaMetrics>> metrics = new LinkedHashMap<>()
      for (String sdk : SDKS) {
        metrics[sdk] = new LinkedHashMap<>()
        for (String area : AREA_ORDER) {
          String relDir = "${sdk}/${area}"
          AreaMetrics am = new AreaMetrics()
          readSccInto(new File(tmpDir, "${relDir}.scc.json"), am)
          readLizardInto(new File(tmpDir, "${relDir}.lizard.csv"), am)
          am.publicItems = countPublicItems(sdk, new File(tmpDir, relDir))
          int[] counts = countAreaTestLines(sdk, areaFiles[sdk][area])
          am.testLines = counts[1]
          am.testRatio = counts[0] > 0 ? (counts[1] / (double) counts[0]) : null
          metrics[sdk][area] = am
        }
      }

      Map<String, Map<String, Double>> pts = new LinkedHashMap<>()
      Map<String, Map<String, Integer>> xlang = new LinkedHashMap<>()
      parseFeaturePoints(new File(rustRoot, 'docs/sdk-parity.md'), pts, xlang)

      Map<String, Object> data = new LinkedHashMap<>()
      data['repo_root'] = repoRoot.canonicalPath
      Map<String, Object> areasData = new LinkedHashMap<>()
      for (String area : AREA_ORDER) {
        Map<String, Object> perSdk = new LinkedHashMap<>()
        for (String sdk : SDKS) {
          AreaMetrics am = metrics[sdk][area]
          perSdk[sdk] = [
            code          : am.code,
            scc_cx        : am.sccCx,
            files         : am.files,
            comment       : am.comment,
            funcs         : am.funcs,
            ccn_avg       : am.ccnAvg,
            ccn_p90       : am.ccnP90,
            ccn_gt15      : am.ccnGt15,
            fn_len        : am.fnLen,
            params        : am.params,
            public        : am.publicItems,
            test_lines    : am.testLines,
            test_ratio    : am.testRatio,
            feature_points: pts[area]?.get(sdk) ?: 0.0d,
          ]
        }
        areasData[area] = perSdk
      }
      data['areas'] = areasData
      data['xlang'] = xlang

      List<String> md = []
      md.add('# SDK Complexity Scorecard (Rust vs Go vs Python)\n')
      md.add('Production code only: tests, generated code and local/legacy runners excluded. ' +
          'Feature points from `docs/sdk-parity.md` (✅=1, 🟡=0.5). Test lines and test/prod ' +
          'are counted without tools (non-blank, non-comment lines), both sides the same way.\n')

      md.add('## 1. Size normalized by features\n')
      md.add('| Area | SDK | Code lines | Feature pts | Lines / feature | vs Go | vs Python | ' +
          'Test lines | Test/prod |')
      md.add('|---|---|--:|--:|--:|--:|--:|--:|--:|')
      for (String area : AREA_ORDER) {
        Map<String, Double> per = [:]
        for (String sdk : SDKS) {
          double f = pts[area]?.get(sdk) ?: 0.0d
          per[sdk] = f > 0.0d ? (metrics[sdk][area].code / f) : null
        }
        for (String sdk : SDKS) {
          double f = pts[area]?.get(sdk) ?: 0.0d
          AreaMetrics r = metrics[sdk][area]
          String vsGo = (per[sdk] != null && per['go'] != null && sdk != 'go')
              ? String.format('%.2f×', per[sdk] / per['go']) : ''
          String vsPy = (per[sdk] != null && per['python'] != null && sdk != 'python')
              ? String.format('%.2f×', per[sdk] / per['python']) : ''
          md.add(("| ${area} | ${sdk} | ${fmtInt(r.code)} | ${f > 0.0d ? fmtDec(f, 1) : '—'} " +
              "| ${per[sdk] != null ? fmtInt((int) Math.round(per[sdk])) : '—'} | ${vsGo} | ${vsPy} " +
              "| ${fmtInt(r.testLines)} | ${fmtRatio(r.testRatio)} |").toString())
        }
      }
      Map<String, Integer> totCode = [:]
      Map<String, Double> totPts = [:]
      Map<String, Integer> totTest = [:]
      for (String sdk : SDKS) {
        totCode[sdk] = (AREA_ORDER.collect { String a -> metrics[sdk][a].code }.sum() as Integer) ?: 0
        totPts[sdk] = (AREA_ORDER.collect { String a -> pts[a]?.get(sdk) ?: 0.0d }.sum() as Double) ?: 0.0d
        totTest[sdk] = (AREA_ORDER.collect { String a -> metrics[sdk][a].testLines }.sum() as Integer) ?: 0
      }
      String totalSummary = SDKS.collect { String s ->
        String perPt = totPts[s] > 0.0d ? fmtInt((int) Math.round((double) (totCode[s] / totPts[s]))) : '—'
        "${s}: ${fmtInt(totCode[s])} lines, ${fmtDec(totPts[s], 1)} pts, **${perPt}**/pt, " +
            "${fmtInt(totTest[s])} test lines"
      }.join(' / ')
      md.add("| **total** | ${totalSummary} ||||||||\n".toString())

      List<String> xlangParts = []
      for (String a : AREA_ORDER) {
        Map<String, Integer> m = xlang[a]
        if (m != null && m.values().any { Integer v -> v > 0 }) {
          xlangParts.add(("${a}: " + SDKS.collect { String s -> "${s}=${m[s] ?: 0}" }.join(', ')).toString())
        }
      }
      md.add("Cross-language (`xlang`) feature cells per area (cheap to implement, inflate points): " +
          "${xlangParts.join('; ')}\n")

      Map<String, int[]> sdkTotals = new LinkedHashMap<>()
      Map<String, int[]> rustCrates = new LinkedHashMap<>()
      computeSdkTestTotals(repoRoot, rustRoot, pyRoot, withJavaTs, sdkTotals, rustCrates)
      data['sdk_test_totals'] = sdkTotals.collectEntries { String k, int[] v ->
        [(k): [prod_lines: v[0], test_lines: v[1]]]
      }
      data['rust_crates'] = rustCrates.collectEntries { String k, int[] v ->
        [(k): [prod_lines: v[0], test_lines: v[1]]]
      }
      renderTestTotals(md, sdkTotals, rustCrates)

      md.add('## 2. Logic complexity (lizard, per function)\n')
      md.add('| Area | SDK | Functions | Avg CCN | p90 CCN | Fns CCN>15 | Avg fn length | ' +
          'Avg params | scc complexity / kLOC | Public items |')
      md.add('|---|---|--:|--:|--:|--:|--:|--:|--:|--:|')
      for (String area : AREA_ORDER) {
        for (String sdk : SDKS) {
          AreaMetrics r = metrics[sdk][area]
          double dens = r.code > 0 ? (r.sccCx / (double) r.code * 1000.0d) : 0.0d
          md.add(String.format('| %s | %s | %s | %.2f | %d | %d | %.1f | %.2f | %.0f | %s |',
              area, sdk, fmtInt(r.funcs), r.ccnAvg, r.ccnP90, r.ccnGt15, r.fnLen, r.params, dens,
              fmtInt(r.publicItems)))
        }
      }
      md.add('')

      md.add('## 3. User-facing complexity (same example, code lines)\n')
      md.add('| Example | Rust | Go | Python |')
      md.add('|---|--:|--:|--:|')
      Map<String, Object> exData = new LinkedHashMap<>()
      examples.keySet().each { String name ->
        Map<String, Integer> vals = new LinkedHashMap<>()
        for (String sdk : SDKS) {
          String relDir = exDirs[name][sdk]
          if (relDir != null) {
            AreaMetrics tmpAm = new AreaMetrics()
            readSccInto(new File(tmpDir, "${relDir}.scc.json"), tmpAm)
            vals[sdk] = tmpAm.code
          } else {
            vals[sdk] = (Integer) null
          }
        }
        exData[name] = vals
        md.add("| ${name} | ${SDKS.collect { String s -> vals[s] != null ? fmtInt(vals[s]) : '—' }.join(' | ')} |"
            .toString())
      }
      data['examples'] = exData
      md.add('')

      md.add('## 4. Legacy markers (per kLOC of production code)\n')
      md.add('| SDK | Hits | Per kLOC |')
      md.add('|---|--:|--:|')
      Map<String, Integer> legacyCounts = new LinkedHashMap<>()
      for (String sdk : SDKS) {
        int n = legacyHits[sdk].size()
        legacyCounts[sdk] = n
        double perK = totCode[sdk] > 0 ? (n / (double) totCode[sdk] * 1000.0d) : 0.0d
        md.add(String.format('| %s | %d | %.2f |', sdk, n, perK))
      }
      md.add('\nRust hits (goal: zero):\n')
      data['legacy'] = legacyCounts
      List<Map<String, Object>> rustLegacyList = []
      for (String[] hit : legacyHits['rust']) {
        String text = hit[2].length() > 140 ? hit[2].substring(0, 140) : hit[2]
        rustLegacyList.add([file: hit[0], line: Integer.parseInt(hit[1]), text: text])
        md.add("- `${hit[0]}:${hit[1]}` — ${text}".toString())
      }
      data['legacy_rust_hits'] = rustLegacyList
      md.add('')

      md.add('## 5. Code the other SDKs carry that Rust must never need\n')
      md.add('| SDK | Path | What | Code lines |')
      md.add('|---|---|---|--:|')
      List<Map<String, Object>> ctxData = []
      for (Map<String, Object> item : excludedMeta) {
        int code = 0
        if (item.hasFiles) {
          AreaMetrics tmpAm = new AreaMetrics()
          readSccInto(new File(tmpDir, "${item.relDir}.scc.json"), tmpAm)
          code = tmpAm.code
        }
        ctxData.add([sdk: item.sdk, path: item.path, what: item.what, code: code])
        md.add("| ${item.sdk} | `${item.path}` | ${item.what} | ${fmtInt(code)} |".toString())
      }
      data['excluded_context'] = ctxData
      md.add('')

      md.add('## 6. Rust over-abstraction signals (engine + platform)\n')
      Map<String, Object> rs = analyzeRustStructure(new File(tmpDir, 'rust/_all'))
      List<Map<String, Object>> le1 = (List<Map<String, Object>>) rs['traits_le1_impl']
      md.add("- Traits declared: **${rs['traits']}**, with ≤1 `impl ... for`: **${le1.size()}**".toString())
      md.add(String.format('- Generic fn ratio: %.1f%% · `where` clauses: %d · `Box<dyn>`: %d · ' +
          '`Arc<Mutex|RwLock>`: %d · `macro_rules!`: %d',
          ((Double) rs['generic_fn_ratio']) * 100.0d, rs['where_clauses'], rs['box_dyn'],
          rs['arc_mutex'], rs['macro_rules']))
      md.add('\nTraits with ≤1 implementation (candidates to inline; blanket impls and ' +
          'user-implemented extension points are legitimate):\n')
      for (Map<String, Object> entry : le1) {
        md.add("- `${entry.trait}` (${entry.impls} impl) — `${entry.file}:${entry.line}`".toString())
      }
      data['rust_structure'] = rs

      mdOut.parentFile.mkdirs()
      mdOut.setText(md.join('\n') + '\n', 'UTF-8')
      jsonOut.parentFile.mkdirs()
      jsonOut.setText(JsonOutput.prettyPrint(JsonOutput.toJson(data)) + '\n', 'UTF-8')
    } finally {
      tmpDir.deleteDir()
    }
  }

  private static Map<String, Map<String, AreaSpec>> buildAreas(File rustRoot, File goRoot, File pyRoot) {
    File rustBeam = new File(rustRoot, 'beam')
    return [
      engine  : [
        rust  : new AreaSpec(root: rustBeam,
            includes: ['core/', 'harness/', 'derive/', 'fluent/', 'model/', 'src/'], excludes: []),
        go    : new AreaSpec(root: goRoot, includes: [''],
            excludes: ['runners/', 'io/', 'testing/', 'model/', 'transforms/xlang/', 'transforms/sql/',
                       'xlang.go', 'external.go', 'core/runtime/xlangx/', 'x/debug/']),
        python: new AreaSpec(root: pyRoot,
            includes: ['pipeline.py', 'pvalue.py', 'error.py', 'coders/', 'transforms/', 'typehints/',
                       'runners/worker/', 'runners/common.py', 'runners/pipeline_context.py',
                       'runners/sdf_utils.py', 'portability/', 'options/', 'metrics/', 'internal/', 'utils/'],
            excludes: ['portability/api/', 'transforms/external.py', 'transforms/external_transform_provider.py',
                       'transforms/sql.py', 'utils/subprocess_server.py']),
      ],
      platform: [
        rust  : new AreaSpec(root: rustBeam, includes: ['runners/', 'expansion/', 'external/'], excludes: []),
        go    : new AreaSpec(root: goRoot,
            includes: ['runners/dataflow/', 'runners/universal/', 'runners/prism/prism.go', 'runners/flink/',
                       'runners/spark/', 'runners/flag.go', 'xlang.go', 'external.go', 'core/runtime/xlangx/',
                       'transforms/xlang/', 'transforms/sql/'],
            excludes: ['transforms/xlang/inference/']),
        python: new AreaSpec(root: pyRoot,
            includes: ['runners/runner.py', 'runners/dataflow/', 'runners/portability/', 'runners/job/',
                       'transforms/external.py', 'transforms/external_transform_provider.py',
                       'transforms/sql.py', 'utils/subprocess_server.py'],
            excludes: ['runners/dataflow/internal/clients/', 'runners/portability/fn_api_runner/']),
      ],
      io      : [
        rust  : new AreaSpec(root: rustBeam, includes: ['io/'], excludes: []),
        go    : new AreaSpec(root: goRoot, includes: ['io/'], excludes: []),
        python: new AreaSpec(root: pyRoot, includes: ['io/'],
            excludes: ['io/gcp/internal/clients/', 'io/source_test_utils.py']),
      ],
      ml      : [
        rust  : new AreaSpec(root: rustBeam, includes: ['ml/'], excludes: []),
        go    : new AreaSpec(root: goRoot, includes: ['transforms/xlang/inference/'], excludes: []),
        python: new AreaSpec(root: pyRoot, includes: ['ml/inference/'], excludes: []),
      ],
      testing : [
        rust  : new AreaSpec(root: rustBeam, includes: ['testing/'], excludes: []),
        go    : new AreaSpec(root: goRoot, includes: ['testing/'], excludes: []),
        python: new AreaSpec(root: pyRoot,
            includes: ['testing/util.py', 'testing/test_stream.py', 'testing/test_pipeline.py',
                       'testing/pipeline_verifiers.py', 'testing/test_utils.py'],
            excludes: []),
      ],
    ]
  }

  private static Map<String, List<File>> buildExamples(File repoRoot, File rustRoot, File pyRoot) {
    return [
      minimal_wordcount : [new File(rustRoot, 'examples/minimal_wordcount/src'),
                           new File(repoRoot, 'sdks/go/examples/minimal_wordcount'),
                           new File(pyRoot, 'examples/wordcount_minimal.py')],
      wordcount         : [new File(rustRoot, 'examples/wordcount/src'),
                           new File(repoRoot, 'sdks/go/examples/wordcount'),
                           new File(pyRoot, 'examples/wordcount.py')],
      windowed_wordcount: [new File(rustRoot, 'examples/windowed_wordcount/src'),
                           new File(repoRoot, 'sdks/go/examples/windowed_wordcount'),
                           new File(pyRoot, 'examples/windowed_wordcount.py')],
      leaderboard       : [new File(rustRoot, 'examples/leaderboard/src'),
                           null,
                           new File(pyRoot, 'examples/complete/game/leader_board.py')],
    ]
  }

  private static boolean isGenerated(String sdk, String rel, File path) {
    String name = path.name
    if (sdk == 'rust') {
      return 'target' in rel.split('/')
    }
    if (sdk == 'go') {
      if (name.endsWith('.pb.go')) {
        return true
      }
      String head = readHead(path, 2000)
      return head.contains('Code generated') && head.contains('DO NOT EDIT')
    }
    if (sdk == 'python') {
      return name.contains('_pb2')
    }
    return false
  }

  private static String readHead(File path, int maxChars) {
    char[] buf = new char[maxChars]
    path.withReader('UTF-8') { Reader r ->
      int n = r.read(buf, 0, maxChars)
      return n > 0 ? new String(buf, 0, n) : ''
    }
  }

  private static boolean isTest(String sdk, String rel, File path) {
    String name = path.name
    if (sdk == 'rust') {
      for (String p : rel.split('/')) {
        if (p in ['tests', 'benches', 'runner-tests', 'test-utils']) {
          return true
        }
      }
      return name in ['tests.rs', 'test.rs'] || name.endsWith('_tests.rs') || name.startsWith('test_')
    }
    if (sdk == 'go') {
      return name.endsWith('_test.go')
    }
    if (sdk == 'python') {
      return name.endsWith('_test.py') || (name.startsWith('test_') && !rel.contains('testing/')) ||
          "/${rel}".contains('/tests/')
    }
    return false
  }

  private static boolean isTestOrGenerated(String sdk, String rel, File path) {
    return isTest(sdk, rel, path) || isGenerated(sdk, rel, path)
  }

  private static List<File> walkFiles(File base, String ext) {
    List<File> found = []
    if (!base.isDirectory()) {
      return found
    }
    Deque<File> stack = new ArrayDeque<>([base])
    while (!stack.isEmpty()) {
      File cur = stack.pop()
      File[] entries = cur.listFiles()
      if (entries == null) {
        continue
      }
      for (File f : entries) {
        if (f.isDirectory()) {
          if (!SKIP_DIRS.contains(f.name)) {
            stack.push(f)
          }
        } else if (f.name.endsWith(ext)) {
          found.add(f)
        }
      }
    }
    return found
  }

  private static List<SourceFile> collectAreaFiles(String sdk, AreaSpec spec) {
    List<SourceFile> out = []
    if (!spec.root.isDirectory()) {
      return out
    }
    Path rootPath = spec.root.toPath()
    walkFiles(spec.root, EXT[sdk]).each { File f ->
      String rel = rootPath.relativize(f.toPath()).toString().replace(File.separator, '/')
      if (!spec.includes.any { String p -> rel.startsWith(p) }) {
        return
      }
      if (spec.excludes.any { String p -> rel.startsWith(p) }) {
        return
      }
      if (isGenerated(sdk, rel, f)) {
        return
      }
      out.add(new SourceFile(rel: rel, file: f, test: isTest(sdk, rel, f)))
    }
    return out
  }

  private static void materialize(String sdk, List<SourceFile> files, File dest) {
    dest.mkdirs()
    for (SourceFile sf : files) {
      File target = new File(dest, sf.rel)
      target.parentFile.mkdirs()
      String text = sf.file.getText('UTF-8')
      if (sdk == 'rust') {
        text = RustTestQualityReport.stripRustCfgTest(text)
      }
      target.setText(text, 'UTF-8')
    }
  }

  private static void materializePrefixed(String sdk, String area, List<SourceFile> files, File dest) {
    dest.mkdirs()
    for (SourceFile sf : files) {
      File target = new File(dest, "${area}/${sf.rel}")
      target.parentFile.mkdirs()
      String text = sf.file.getText('UTF-8')
      if (sdk == 'rust') {
        text = RustTestQualityReport.stripRustCfgTest(text)
      }
      target.setText(text, 'UTF-8')
    }
  }

  private static int countCodeLines(String text, List<String> commentPrefixes) {
    int count = 0
    for (String line : text.split('\n', -1)) {
      String s = line.trim()
      if (!s.isEmpty() && !commentPrefixes.any { String p -> s.startsWith(p) }) {
        count++
      }
    }
    return count
  }

  private static int[] countAreaTestLines(String sdk, List<SourceFile> files) {
    int prod = 0
    int test = 0
    List<String> prefixes = COMMENT[sdk]
    for (SourceFile sf : files) {
      String text = sf.file.getText('UTF-8')
      int n = countCodeLines(text, prefixes)
      if (sf.test) {
        test += n
      } else if (sdk == 'rust') {
        int p = countCodeLines(RustTestQualityReport.stripRustCfgTest(text), prefixes)
        prod += p
        test += n - p
      } else {
        prod += n
      }
    }
    return [prod, test] as int[]
  }

  private static int[] splitRustWholeTree(File file) {
    String norm = file.path.replace(File.separator, '/')
    String text = file.getText('UTF-8')
    if ((norm =~ /\/(tests|benches)\//).find() || norm.contains('/runner-tests/') ||
        norm.contains('/test-utils/') || norm.contains('/testing/')) {
      return [0, countCodeLines(text, ['//'])] as int[]
    }
    String[] lines = text.split('\n', -1)
    int prod = 0
    int test = 0
    int i = 0
    while (i < lines.length) {
      String s = lines[i].trim()
      if (s.startsWith('#[cfg(test)]') || s.startsWith('#[cfg(all(test')) {
        int depth = 0
        boolean started = false
        while (i < lines.length) {
          String l = lines[i]
          String lt = l.trim()
          if (!lt.isEmpty() && !lt.startsWith('//')) {
            test++
          }
          for (int k = 0; k < l.length(); k++) {
            char c = l.charAt(k)
            if (c == (char) '{') {
              depth++
              started = true
            } else if (c == (char) '}') {
              depth--
            }
          }
          i++
          if (started && depth <= 0) {
            break
          }
          if (!started && lt.endsWith(';')) {
            break
          }
        }
        continue
      }
      if (!s.isEmpty() && !s.startsWith('//')) {
        prod++
      }
      i++
    }
    return [prod, test] as int[]
  }

  private static boolean isPythonTreeTest(String normPath) {
    String base = new File(normPath).name
    return base.endsWith('_test.py') || normPath.contains('_it_test') || normPath.contains('/tests/') ||
        (normPath.contains('/testing/') && !normPath.contains('/testing/benchmarks/'))
  }

  private static int[] genericTreeTotals(File base, String ext, Closure<Boolean> isTestPred, List<String> comments) {
    int prod = 0
    int test = 0
    walkFiles(base, ext).each { File f ->
      int c = countCodeLines(f.getText('UTF-8'), comments)
      if (isTestPred.call(f.path.replace(File.separator, '/'))) {
        test += c
      } else {
        prod += c
      }
    }
    return [prod, test] as int[]
  }

  private static void computeSdkTestTotals(
      File repoRoot,
      File rustRoot,
      File pyRoot,
      boolean withJavaTs,
      Map<String, int[]> totals,
      Map<String, int[]> rustCrates) {
    Path rustPath = rustRoot.toPath()
    walkFiles(rustRoot, '.rs').each { File f ->
      String[] parts = rustPath.relativize(f.toPath()).toString().replace(File.separator, '/').split('/')
      String key
      if (parts.length > 2 && ((parts[0] == 'beam' && parts[1] in ['runners', 'io']) ||
          (parts[0] == 'benchmarks' && parts[1] == 'io'))) {
        key = "${parts[0]}/${parts[1]}/${parts[2]}"
      } else if (parts.length >= 2) {
        key = "${parts[0]}/${parts[1]}"
      } else {
        key = parts[0]
      }
      int[] split = splitRustWholeTree(f)
      int[] acc = rustCrates.computeIfAbsent(key, { new int[2] })
      acc[0] += split[0]
      acc[1] += split[1]
    }
    int rProd = (rustCrates.values().collect { int[] v -> v[0] }.sum() as Integer) ?: 0
    int rTest = (rustCrates.values().collect { int[] v -> v[1] }.sum() as Integer) ?: 0
    totals['rust'] = [rProd, rTest] as int[]
    totals['go'] = genericTreeTotals(new File(repoRoot, 'sdks/go'), '.go',
        { String p -> p.endsWith('_test.go') || p.contains('/test/') }, ['//'])
    totals['python'] = genericTreeTotals(pyRoot, '.py', { String p -> isPythonTreeTest(p) }, ['#'])
    if (withJavaTs) {
      for (String sub : ['sdks/java/core', 'sdks/java/harness', 'sdks/java/io', 'runners']) {
        String name = sub.substring(sub.lastIndexOf('/') + 1)
        totals["java:${name}".toString()] = genericTreeTotals(new File(repoRoot, sub), '.java',
            { String p -> p.contains('/src/test/') || p.contains('/testing/') }, ['//', '*', '/*'])
      }
      totals['ts'] = genericTreeTotals(new File(repoRoot, 'sdks/typescript/src'), '.ts',
          { String p -> p.contains('/test') || p.endsWith('.test.ts') }, ['//', '*', '/*'])
    }
  }

  private static void renderTestTotals(List<String> md, Map<String, int[]> totals, Map<String, int[]> crates) {
    md.add('## 1b. Test code (whole SDK trees)\n')
    md.add('Non-blank, non-comment lines, split by path and by `#[cfg(test)]` items; shared test ' +
        'infrastructure (Rust `testing/`, `runner-tests/`, `test-utils/`; Python `testing/`) counts ' +
        'as test code here.\n')
    md.add('| SDK | Prod lines | Test lines | Test/prod |')
    md.add('|---|--:|--:|--:|')
    totals.each { String sdk, int[] v ->
      md.add(("| ${sdk} | ${fmtInt(v[0])} | ${fmtInt(v[1])} | " +
          "${fmtRatio(v[0] > 0 ? v[1] / (double) v[0] : null)} |").toString())
    }
    md.add('\nRust per crate:\n')
    md.add('| Crate | Prod lines | Test lines | Test/prod |')
    md.add('|---|--:|--:|--:|')
    crates.entrySet().toList().sort { Map.Entry<String, int[]> a, Map.Entry<String, int[]> b ->
      (b.value[0] + b.value[1]) <=> (a.value[0] + a.value[1])
    }.each { Map.Entry<String, int[]> e ->
      int[] v = e.value
      md.add(("| `${e.key}` | ${fmtInt(v[0])} | ${fmtInt(v[1])} | " +
          "${fmtRatio(v[0] > 0 ? v[1] / (double) v[0] : null)} |").toString())
    }
    md.add('')
  }

  @CompileDynamic
  private static void readSccInto(File sccFile, AreaMetrics out) {
    if (!sccFile.isFile()) {
      return
    }
    String raw = sccFile.getText('UTF-8').trim()
    if (raw.isEmpty()) {
      return
    }
    Object parsed = new JsonSlurper().parseText(raw)
    if (parsed instanceof List) {
      parsed.each { def lang ->
        if (lang.Name in ['Rust', 'Go', 'Python']) {
          out.code += (lang.Code as int)
          out.sccCx += (lang.Complexity as int)
          out.files += (lang.Count as int)
          out.comment += (lang.Comment as int)
        }
      }
    }
  }

  private static void readLizardInto(File csvFile, AreaMetrics out) {
    if (!csvFile.isFile()) {
      return
    }
    List<Integer> ccns = []
    List<Integer> nlocs = []
    List<Integer> params = []
    csvFile.eachLine('UTF-8') { String line ->
      String[] row = line.split(',', -1)
      if (row.length < 5) {
        return
      }
      try {
        nlocs.add(Integer.parseInt(row[0].trim()))
        ccns.add(Integer.parseInt(row[1].trim()))
        params.add(Integer.parseInt(row[3].trim()))
      } catch (NumberFormatException ignored) {
        // Skip header or malformed lines.
      }
    }
    if (ccns.isEmpty()) {
      return
    }
    List<Integer> sorted = ccns.toList().sort()
    out.funcs = ccns.size()
    out.ccnAvg = ((ccns.sum() as Double) ?: 0.0d) / ccns.size()
    out.ccnP90 = sorted[(int) (0.9d * (sorted.size() - 1))]
    out.ccnGt15 = (int) ccns.count { Integer c -> c > 15 }
    out.fnLen = ((nlocs.sum() as Double) ?: 0.0d) / nlocs.size()
    out.params = ((params.sum() as Double) ?: 0.0d) / params.size()
  }

  private static int countPublicItems(String sdk, File dir) {
    Pattern pat
    if (sdk == 'rust') {
      pat = Pattern.compile(/^\s*pub\s+(?:async\s+|unsafe\s+|const\s+)*(fn|struct|enum|trait|type)\s/)
    } else if (sdk == 'go') {
      pat = Pattern.compile(/^(?:func\s+(?:\([^)]*\)\s*)?[A-Z]|type\s+[A-Z])/)
    } else {
      pat = Pattern.compile(/^\s*(?:def|class)\s+[A-Za-z]/)
    }
    int count = 0
    walkFiles(dir, EXT[sdk]).each { File f ->
      f.eachLine('UTF-8') { String line ->
        if (pat.matcher(line).find()) {
          count++
        }
      }
    }
    return count
  }

  private static List<String[]> findLegacyMarkers(File dir) {
    List<String[]> hits = []
    if (!dir.isDirectory()) {
      return hits
    }
    Path root = dir.toPath()
    Deque<File> stack = new ArrayDeque<>([dir])
    while (!stack.isEmpty()) {
      File cur = stack.pop()
      File[] entries = cur.listFiles()
      if (entries == null) {
        continue
      }
      for (File f : entries) {
        if (f.isDirectory()) {
          stack.push(f)
        } else {
          String rel = root.relativize(f.toPath()).toString().replace(File.separator, '/')
          int no = 0
          f.eachLine('UTF-8') { String line ->
            no++
            if (LEGACY_RE.matcher(line).find()) {
              hits.add([rel, no.toString(), line.trim()] as String[])
            }
          }
        }
      }
    }
    return hits.sort { String[] a, String[] b ->
      (a[0] <=> b[0]) ?: (Integer.parseInt(a[1]) <=> Integer.parseInt(b[1]))
    }
  }

  private static Map<String, Object> analyzeRustStructure(File dir) {
    StringBuilder blob = new StringBuilder()
    Map<String, String[]> traits = new LinkedHashMap<>()
    Path root = dir.toPath()
    walkFiles(dir, '.rs').each { File f ->
      String text = f.getText('UTF-8')
      blob.append(text).append('\n')
      String rel = root.relativize(f.toPath()).toString().replace(File.separator, '/')
      int no = 0
      for (String line : text.split('\n', -1)) {
        no++
        Matcher m = TRAIT_RE.matcher(line)
        if (m.find()) {
          String name = m.group(1) ?: m.group(2)
          traits[name] = [rel, no.toString()] as String[]
        }
      }
    }
    String all = blob.toString()
    List<Map<String, Object>> le1 = []
    traits.keySet().toList().sort().each { String name ->
      int implCount = countMatches(all,
          Pattern.compile('\\bimpl\\b[^{;]*?\\b' + Pattern.quote(name) + '\\b(?:<[^{;]*?>)?\\s+for\\b'))
      if (implCount <= 1) {
        le1.add([trait: name, impls: implCount, file: traits[name][0], line: Integer.parseInt(traits[name][1])])
      }
    }
    int genericFns = countMatches(all, Pattern.compile(/\bfn\s+\w+\s*</))
    int allFns = countMatches(all, Pattern.compile(/\bfn\s+\w+/))
    return [
      traits          : traits.size(),
      traits_le1_impl : le1,
      generic_fn_ratio: genericFns / (double) Math.max(allFns, 1),
      macro_rules     : countMatches(all, Pattern.compile(/\bmacro_rules!\s*\w+/)),
      where_clauses   : countMatches(all, Pattern.compile(/\bwhere\b/)),
      box_dyn         : countMatches(all, Pattern.compile(/\bBox<dyn\b/)),
      arc_mutex       : countMatches(all, Pattern.compile(/Arc<(?:Mutex|RwLock)/)),
    ]
  }

  private static int countMatches(String text, Pattern pattern) {
    Matcher m = pattern.matcher(text)
    int n = 0
    while (m.find()) {
      n++
    }
    return n
  }

  private static void parseFeaturePoints(
      File parityFile, Map<String, Map<String, Double>> pts, Map<String, Map<String, Integer>> xlang) {
    if (!parityFile.isFile()) {
      return
    }
    String section = null
    List<String> cols = []
    parityFile.eachLine('UTF-8') { String line ->
      if (line.startsWith('## ')) {
        section = line.substring(3).trim()
        cols = []
        return
      }
      if (!line.startsWith('|') || !SECTION_AREA.containsKey(section)) {
        return
      }
      List<String> cells = line.trim().replaceAll(/^\||\|$/, '').split('\\|', -1)
          .collect { String c -> c.trim() }
      if (cols.isEmpty()) {
        cols = cells.collect { String c -> c.replace('*', '').trim().toLowerCase() }
        return
      }
      if (cells[0] ==~ /^[-: ]+$/) {
        return
      }
      String featureName = cells[0].replace('`', '').trim()
      if (section == 'Ecosystem' && !featureName.startsWith('RunInference')) {
        return
      }
      String area = SECTION_AREA[section]
      Map<String, Double> areaPts = pts.computeIfAbsent(area, { new LinkedHashMap<String, Double>() })
      Map<String, Integer> areaXlang = xlang.computeIfAbsent(area, { new LinkedHashMap<String, Integer>() })
      for (String sdk : ['go', 'python', 'rust']) {
        int idx = cols.indexOf(sdk)
        if (idx < 0 || idx >= cells.size()) {
          continue
        }
        String cell = cells[idx]
        if (cell.startsWith('✅')) {
          areaPts[sdk] = (areaPts[sdk] ?: 0.0d) + 1.0d
        } else if (cell.startsWith('🟡')) {
          areaPts[sdk] = (areaPts[sdk] ?: 0.0d) + 0.5d
        }
        if (cell.contains('xlang')) {
          areaXlang[sdk] = (areaXlang[sdk] ?: 0) + 1
        }
      }
    }
  }

  private static String fmtInt(int v) {
    return String.format(Locale.US, '%,d', v)
  }

  private static String fmtDec(double v, int nd) {
    return String.format(Locale.US, "%,.${nd}f", v)
  }

  private static String fmtRatio(Double x) {
    return x == null ? '—' : String.format(Locale.US, '%.2f', x)
  }
}
