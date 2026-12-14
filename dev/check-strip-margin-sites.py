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
Checks the sites where the strip-margin-remover compiler plugin does more than strip an explicit .stripMargin:
literals it strips because they look margined, and calls it keeps for runtime. Runs only the parser and the plugin
over the main Scala sources and compares the sites with dev/strip-margin-sites.txt, so a new site (for example from
an upstream merge) fails until it is reviewed and the file is updated with --update. Plugin errors fail too.

Needs java, git and the Scala compiler and plugin jars in the local Maven repository (as after a Maven build).

Usage: dev/check-strip-margin-sites.py [--update] [--plugin-jar JAR] [--maven-repo DIR]
"""

import argparse
import os
import re
import subprocess
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SNAPSHOT = os.path.join(ROOT, "dev", "strip-margin-sites.txt")
PLUGIN = "strip-margin-remover"
HEADER = """\
# Sites where the strip-margin-remover compiler plugin strips a literal that has no .stripMargin of its own
# ("margined ... stripped") or keeps a .stripMargin for runtime ("kept for runtime"), as
# <file>: <what>: <enclosing definition>: <source line>.
# Checked by dev/check-strip-margin-sites.py; review a new site, then run it with --update.
"""
REPORT = re.compile(r"^(?P<file>.+\.scala):(?P<line>\d+): (?P<error>error: )?\[" + PLUGIN + r"\] (?P<what>.*)$")
TYPE = re.compile(r"\b(?:class|object|trait)\s+(\w+)")
DEF = re.compile(r"\bdef\s+(\w+)")


def pom_value(pattern):
    with open(os.path.join(ROOT, "pom.xml"), encoding="utf-8") as pom:
        match = re.search(pattern, pom.read(), re.S)
    if not match:
        sys.exit(f"cannot find {pattern} in pom.xml")
    return match.group(1)


def jar(repo, group, artifact, version):
    path = os.path.join(repo, *group.split("."), artifact, version, f"{artifact}-{version}.jar")
    if not os.path.exists(path):
        sys.exit(f"missing {path}: build Spark with Maven first, or pass --maven-repo")
    return path


def enclosing(lines, index):
    """Class.method around 0-based line `index`, from the nearest type and def above it."""
    method = owner = None
    for text in reversed(lines[:index + 1]):
        if method is None and DEF.search(text):
            method = DEF.search(text).group(1)
        if TYPE.search(text):
            owner = TYPE.search(text).group(1)
            break
    return ".".join(name for name in (owner, method) if name) or "<top level>"


def scan(args):
    scala_version = pom_value(r"<scala\.version>([^<]+)</scala\.version>")
    plugin_version = pom_value(r"<artifactId>" + PLUGIN + r"_\$\{scala\.binary\.version\}</artifactId>\s*"
                               r"<version>([^<]+)</version>")
    plugin_jar = args.plugin_jar or jar(args.maven_repo, "com.adenza.scalaplugin", f"{PLUGIN}_2.13", plugin_version)
    classpath = os.pathsep.join(jar(args.maven_repo, "org.scala-lang", name, scala_version)
                                for name in ("scala-compiler", "scala-library", "scala-reflect"))
    files = subprocess.run(["git", "-C", ROOT, "ls-files", "*.scala"], check=True, capture_output=True,
                           text=True).stdout.split()
    sources = [os.path.join(ROOT, f) for f in files if "/src/main/" in f]
    with tempfile.NamedTemporaryFile("w", suffix=".args", delete=False) as listing:
        listing.write("\n".join(sources))
    try:
        result = subprocess.run(
            ["java", "-Xss8m", "-cp", classpath, "scala.tools.nsc.Main", "-usejavacp",
             f"-Xplugin:{plugin_jar}", f"-Xplugin-require:{PLUGIN}", f"-P:{PLUGIN}:verbose",
             f"-Ystop-after:{PLUGIN.replace('-remover', '-removal')}", "-Xmaxerrs", "10000",
             f"@{listing.name}"],
            capture_output=True, text=True)
    finally:
        os.unlink(listing.name)

    sites, errors = [], []
    source_lines = {}
    for line in (result.stdout + result.stderr).splitlines():
        match = REPORT.match(line)
        if not match:
            continue
        path = os.path.relpath(match.group("file"), ROOT)
        if match.group("error"):
            errors.append(f"{path}:{match.group('line')}: {match.group('what')}")
            continue
        if path not in source_lines:
            with open(os.path.join(ROOT, path), encoding="utf-8") as source:
                source_lines[path] = source.read().splitlines()
        index = int(match.group("line")) - 1
        text = source_lines[path][index].strip()
        sites.append(f"{path}: {match.group('what')}: {enclosing(source_lines[path], index)}: {text}")
    if result.returncode != 0 and not errors:
        sys.exit(f"scalac failed:\n{result.stdout}{result.stderr}")
    return sorted(sites), errors, sources


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--update", action="store_true", help=f"rewrite {os.path.relpath(SNAPSHOT, ROOT)}")
    parser.add_argument("--plugin-jar", help="plugin jar to use instead of the pom's version")
    parser.add_argument("--maven-repo", default=os.path.expanduser("~/.m2/repository"))
    args = parser.parse_args()

    sites, errors, sources = scan(args)
    if errors:
        print(f"{PLUGIN} reports {len(errors)} error(s):\n  " + "\n  ".join(errors))
        sys.exit(1)
    if args.update:
        with open(SNAPSHOT, "w", encoding="utf-8") as snapshot:
            snapshot.write(HEADER + "".join(site + "\n" for site in sites))
        print(f"wrote {len(sites)} site(s) to {os.path.relpath(SNAPSHOT, ROOT)}")
        return

    with open(SNAPSHOT, encoding="utf-8") as snapshot:
        expected = sorted(line.rstrip("\n") for line in snapshot if line.strip() and not line.startswith("#"))
    added = [site for site in sites if site not in expected]
    removed = [site for site in expected if site not in sites]
    if added or removed:
        print(f"{PLUGIN} sites differ from {os.path.relpath(SNAPSHOT, ROOT)}. Review them, then run "
              f"dev/check-strip-margin-sites.py --update.")
        for site in added:
            print(f"  + {site}")
        for site in removed:
            print(f"  - {site}")
        sys.exit(1)
    print(f"{PLUGIN}: {len(sources)} files, {len(sites)} site(s) match {os.path.relpath(SNAPSHOT, ROOT)}")


if __name__ == "__main__":
    main()
