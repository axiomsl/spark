#!/usr/bin/env python3
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""
Compares the Java code Spark generates with and without the strip-margin-remover compiler plugin.

Runs the Scala test suites of the given modules twice: in --candidate-dir, by default this checkout ("candidate",
built with the plugin), and in a worktree of --baseline-ref with the plugin removed from its pom ("baseline", where
.stripMargin runs at runtime as upstream). Each run dumps every source CodeGenerator compiles. The script then compares the two sets of sources
after normalising whitespace, line numbers and expression ids, and compares the test failures. It exits with 1 if a
candidate source has a line that starts with a `|` margin, or if the candidate fails a test the baseline passes.

Two runs differ even without the plugin: suites such as GenerateUnsafeRowJoinerSuite compile code for random schemas,
and UDF code names JVM lambdas. So the sources that differ are listed in report.txt for review, but fail the run only
with --strict, for a selection of suites that generate the same code on each run.

Results go to --work-dir: <label>-mvn.log, <label>-generated-code.log per module, and report.txt with the
differences.

Example: dev/compare-generated-code.py --baseline-ref origin/branch-4.1
         dev/compare-generated-code.py --baseline-ref origin/branch-4.1 --suites codegen
         dev/compare-generated-code.py --baseline-ref origin/branch-4.1 --suites \\
             org.apache.spark.sql.catalyst.expressions.RegexpExpressionsSuite
"""

import argparse
import difflib
import glob
import os
import re
import shutil
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
MARKER = "=====GENERATED-CODE====="
DUMP = "target/generated-code.log"
LOG4J_DUMP = f"""
# Added by dev/compare-generated-code.py: dump every source CodeGenerator compiles, and write nothing else. The
# test log goes to /dev/null at its usual levels, so tests that check log events still see them.
appender.file.fileName = /dev/null
appender.codegendump.type = File
appender.codegendump.name = CodegenDump
appender.codegendump.fileName = {DUMP}
appender.codegendump.append = true
appender.codegendump.layout.type = PatternLayout
appender.codegendump.layout.pattern = %n{MARKER}%m%n
appender.codegendump.filter.level.type = LevelRangeFilter
appender.codegendump.filter.level.minLevel = DEBUG
appender.codegendump.filter.level.maxLevel = DEBUG
logger.codegendump.name = org.apache.spark.sql.catalyst.expressions.codegen.CodeGenerator
logger.codegendump.level = debug
logger.codegendump.additivity = false
logger.codegendump.appenderRef.codegendump.ref = CodegenDump
"""
# The code-generation-heavy suites: all of Catalyst, the SQL golden files, and the SQL suites of functions,
# expressions, joins, aggregates, columnar and whole-stage code generation.
CODEGEN_SUITES = ",".join([
    "org.apache.spark.sql.catalyst",
    "org.apache.spark.sql.SQLQueryTestSuite",
    "org.apache.spark.sql.SQLQuerySuite",
    "org.apache.spark.sql.DataFrameSuite",
    "org.apache.spark.sql.DataFrameAggregateSuite",
    "org.apache.spark.sql.DataFrameFunctionsSuite",
    "org.apache.spark.sql.DataFrameWindowFunctionsSuite",
    "org.apache.spark.sql.DatasetSuite",
    "org.apache.spark.sql.ColumnExpressionSuite",
    "org.apache.spark.sql.StringFunctionsSuite",
    "org.apache.spark.sql.MathFunctionsSuite",
    "org.apache.spark.sql.DateFunctionsSuite",
    "org.apache.spark.sql.JsonFunctionsSuite",
    "org.apache.spark.sql.CsvFunctionsSuite",
    "org.apache.spark.sql.UrlFunctionsSuite",
    "org.apache.spark.sql.JoinSuite",
    "org.apache.spark.sql.GeneratorFunctionSuite",
    "org.apache.spark.sql.UDFSuite",
    "org.apache.spark.sql.collation",
    "org.apache.spark.sql.expressions",
    "org.apache.spark.sql.execution.joins",
    "org.apache.spark.sql.execution.aggregate",
    "org.apache.spark.sql.execution.columnar",
    "org.apache.spark.sql.execution.WholeStageCodegenSuite",
])
PLUGIN_BLOCK = re.compile(
    r"<compilerPlugins>\s*<compilerPlugin>\s*<groupId>com\.adenza\.scalaplugin</groupId>.*?</compilerPlugins>", re.S)
MARGIN_LINE = re.compile(r"^\|", re.M)
LINE_NUMBER = re.compile(r"^/\* \d+ \*/ ?", re.M)
EXPR_ID = re.compile(r"#\d+L?")
RESULTS = re.compile(r"^Tests: succeeded (\d+), failed (\d+), canceled (\d+), ignored (\d+)", re.M)
FAILED = re.compile(r"^- (.*) \*\*\* FAILED \*\*\*", re.M)


def run(cmd, **kwargs):
    print("+ " + " ".join(cmd), flush=True)
    return subprocess.run(cmd, check=True, **kwargs)


def prepare_baseline(path, ref):
    if not os.path.exists(path):
        run(["git", "-C", ROOT, "worktree", "add", "--detach", path, ref])
    else:
        run(["git", "-C", path, "checkout", "--detach", "--force", ref])
    pom = os.path.join(path, "pom.xml")
    with open(pom, encoding="utf-8") as f:
        text = f.read()
    text, count = PLUGIN_BLOCK.subn("", text)
    if count != 1:
        sys.exit(f"expected one strip-margin-remover <compilerPlugins> block in {pom}, found {count}")
    with open(pom, "w", encoding="utf-8") as f:
        f.write(text)
    # Reuse this checkout's Maven so build/mvn does not download it again.
    for maven in glob.glob(os.path.join(ROOT, "build", "apache-maven-*")):
        target = os.path.join(path, "build", os.path.basename(maven))
        if os.path.isdir(maven) and not os.path.exists(target):
            os.symlink(os.path.realpath(maven), target)


def maven(tree, label, args, work_dir):
    """Starts the test run of `tree` and returns (process, log file, restore function)."""
    originals = {}
    for module in args.modules:
        log4j = os.path.join(tree, module, "src", "test", "resources", "log4j2.properties")
        with open(log4j, encoding="utf-8") as f:
            originals[log4j] = f.read()
        with open(log4j, "a", encoding="utf-8") as f:
            f.write(LOG4J_DUMP)
        dump = os.path.join(tree, module, DUMP)
        if os.path.exists(dump):
            os.remove(dump)

    def restore():
        for log4j, text in originals.items():
            with open(log4j, "w", encoding="utf-8") as f:
                f.write(text)

    cmd = [os.path.join(tree, "build", "mvn"), "-B", "-pl", ",".join(args.modules), "-am", "test",
           "-Dmaven.test.failure.ignore=true", "-Dtest=none", "-DfailIfNoTests=false",
           "-Dsurefire.failIfNoSpecifiedTests=false", f"-DwildcardSuites={args.suites}"] + args.maven_arg
    log_path = os.path.join(work_dir, f"{label}-mvn.log")
    log = open(log_path, "w", encoding="utf-8")
    print(f"+ [{label}] " + " ".join(cmd) + f" > {log_path}", flush=True)
    return subprocess.Popen(cmd, cwd=tree, stdout=log, stderr=subprocess.STDOUT), log_path, restore


def collect(tree, label, modules, work_dir):
    for module in modules:
        dump = os.path.join(tree, module, DUMP)
        if not os.path.exists(dump):
            sys.exit(f"{label}: no generated code dump at {dump}")
        shutil.copy(dump, os.path.join(work_dir, f"{label}-{module.replace('/', '-')}-generated-code.log"))


def sources(work_dir, label, modules):
    """Normalised sources in dump order, per module."""
    result = {}
    for module in modules:
        with open(os.path.join(work_dir, f"{label}-{module.replace('/', '-')}-generated-code.log"),
                  encoding="utf-8", errors="replace") as f:
            chunks = f.read().split(MARKER)[1:]
        result[module] = [normalise(chunk) for chunk in chunks]
    return result


def normalise(source):
    source = LINE_NUMBER.sub("", source)
    source = EXPR_ID.sub("#N", source)
    lines = (" ".join(line.split()) for line in source.splitlines())
    return "\n".join(line for line in lines if line)


def failures(log_path):
    with open(log_path, encoding="utf-8", errors="replace") as f:
        text = f.read()
    counts = [tuple(map(int, m.groups())) for m in RESULTS.finditer(text)]
    succeeded = sum(c[0] for c in counts)
    failed = sum(c[1] for c in counts)
    return succeeded, failed, set(FAILED.findall(text))


def compare(baseline, candidate, out):
    """Compares the distinct normalised sources: CodeGenerator caches by exact source text, so how often a source is
    compiled depends on differences the normalisation removes."""
    differs = False
    for module in baseline:
        base_only = distinct([s for s in baseline[module]], set(candidate[module]))
        cand_only = distinct([s for s in candidate[module]], set(baseline[module]))
        out.write(f"== {module}: {len(set(baseline[module]))} baseline and {len(set(candidate[module]))} candidate "
                  f"distinct sources, {len(base_only)} only in baseline, {len(cand_only)} only in candidate\n")
        if not base_only and not cand_only:
            continue
        differs = True
        # Pair the differing sources in dump order: both runs compile in the same test order.
        for i, (b, c) in enumerate(zip(base_only, cand_only)):
            out.write(f"\n--- {module} difference {i + 1}\n")
            out.writelines(difflib.unified_diff(b.splitlines(True), c.splitlines(True), "baseline", "candidate", n=2))
            out.write("\n")
        for extra, label in ((base_only[len(cand_only):], "baseline"), (cand_only[len(base_only):], "candidate")):
            for s in extra:
                out.write(f"\n--- {module}: source only in {label}\n{s}\n")
    return differs


def distinct(sources_in_order, other):
    """The sources not in `other`, once each, in dump order."""
    seen = set()
    result = []
    for s in sources_in_order:
        if s not in other and s not in seen:
            seen.add(s)
            result.append(s)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--baseline-ref", required=True, help="git ref built without the plugin, e.g. origin/branch-4.1")
    parser.add_argument("--modules", default="sql/catalyst,sql/core", type=lambda s: s.split(","),
                        help="modules whose Scala test suites run (default: sql/catalyst,sql/core)")
    parser.add_argument("--suites", default="org.apache.spark.sql",
                        help="scalatest wildcardSuites: suite or package names, or `codegen` for the "
                             "code-generation-heavy suites (default: org.apache.spark.sql, every Scala suite)")
    parser.add_argument("--candidate-dir", default=ROOT, help="checkout built with the plugin (default: this one)")
    parser.add_argument("--work-dir", default=os.path.join(ROOT, "target", "generated-code-diff"))
    parser.add_argument("--maven-arg", action="append", default=[], help="extra Maven argument, repeatable")
    parser.add_argument("--sequential", action="store_true", help="run baseline and candidate one after the other")
    parser.add_argument("--compare-only", action="store_true", help="compare the dumps of a previous run")
    parser.add_argument("--strict", action="store_true", help="also fail if any generated source differs")
    args = parser.parse_args()
    if args.suites == "codegen":
        args.suites = CODEGEN_SUITES

    work_dir = os.path.abspath(args.work_dir)
    baseline_tree = os.path.join(work_dir, "baseline")
    os.makedirs(work_dir, exist_ok=True)
    trees = {"baseline": baseline_tree, "candidate": os.path.abspath(args.candidate_dir)}

    if not args.compare_only:
        prepare_baseline(baseline_tree, args.baseline_ref)
        runs = {}
        try:
            for label, tree in trees.items():
                runs[label] = maven(tree, label, args, work_dir)
                if args.sequential:
                    runs[label][0].wait()
            for label, (process, log_path, _) in runs.items():
                code = process.wait()
                print(f"[{label}] Maven exited with {code}: {log_path}", flush=True)
        finally:
            for _, _, restore in runs.values():
                restore()
        for label, tree in trees.items():
            collect(tree, label, args.modules, work_dir)

    report_path = os.path.join(work_dir, "report.txt")
    with open(report_path, "w", encoding="utf-8") as report:
        baseline = sources(work_dir, "baseline", args.modules)
        candidate = sources(work_dir, "candidate", args.modules)
        differs = compare(baseline, candidate, report)
        leaks = {module: sum(1 for s in set(candidate[module]) if MARGIN_LINE.search(s)) for module in candidate}
        report.write("\n== margin leaks: candidate sources with a line starting with `|`: " +
                     ", ".join(f"{module} {count}" for module, count in leaks.items()) + "\n")
        results = {label: failures(os.path.join(work_dir, f"{label}-mvn.log")) for label in trees}
        new_failures = sorted(results["candidate"][2] - results["baseline"][2])
        report.write("\n== tests\n")
        for label, (succeeded, failed, _) in results.items():
            report.write(f"{label}: {succeeded} succeeded, {failed} failed\n")
        report.write("failing only in candidate:\n" + "".join(f"  {name}\n" for name in new_failures))
        report.write("failing only in baseline:\n" +
                     "".join(f"  {name}\n" for name in sorted(results["baseline"][2] - results["candidate"][2])))

    with open(report_path, encoding="utf-8") as report:
        summary = [line for line in report if line.startswith(("== ", "baseline:", "candidate:", "  "))]
    print("".join(summary) + f"report: {report_path}")
    if any(leaks.values()) or new_failures or (args.strict and differs):
        sys.exit(1)


if __name__ == "__main__":
    main()
