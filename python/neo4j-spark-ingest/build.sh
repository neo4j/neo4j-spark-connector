#!/usr/bin/env bash
set -euo pipefail

function fatal {
  local action="$1"

  printf "%bfatal:%b could not %s\n" '\033[0;31m' '\033[0m' "$action" >&2
  exit 1
}

if [[ $# -lt 1 || $# -gt 2 || -z "${1:-}" ]]; then
  printf 'Usage: %s <version> [<ingest-jar>]\n' "$0" >&2
  exit 1
fi

version="$1"
project_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_root="$(git -C "$project_dir" rev-parse --show-toplevel)"

test_dir="$(mktemp -d "${repo_root}/.spark-ingest-wheel.XXXXXXXX")"
trap 'rm -rf -- "$test_dir"' EXIT

if [[ $# -eq 2 ]]; then
  if [[ ! -f "$2" || ! -r "$2" ]]; then
    printf 'Cannot read ingest JAR: %s\n' "$2" >&2
    exit 1
  fi
  # Stage the input before git clean in case it lives under the Python project.
  ingest_jar="${test_dir}/input.jar"
  cp -- "$2" "$ingest_jar"
fi

git -C "$project_dir" clean -fdx -- .
printf '%s\n' "$version" >"${project_dir}/VERSION"

if [[ $# -eq 1 ]]; then
  "${repo_root}/mvnw" -f "${repo_root}/pom.xml" \
    -pl spark-ingest -am \
    -DskipTests -DskipITs \
    package

  ingest_jars=()
  for jar in "${repo_root}"/spark-ingest/target/spark-ingest-*.jar; do
    case "$jar" in
      *-sources.jar | *-javadoc.jar) ;;
      *) ingest_jars+=("$jar") ;;
    esac
  done
  if ((${#ingest_jars[@]} != 1)) || [[ ! -f "${ingest_jars[0]}" ]]; then
    printf 'Expected exactly one spark-ingest JAR, found %s\n' "${#ingest_jars[@]}" >&2
    exit 1
  fi
  ingest_jar="${ingest_jars[0]}"
fi

mkdir -p "${project_dir}/src/neo4j_spark_ingest/lib"

if ! cp "$ingest_jar" "${project_dir}/src/neo4j_spark_ingest/lib/neo4j-spark-ingest.jar"; then
  fatal "copy ingest JAR to python library"
fi

if ! cp "${repo_root}/LICENSE.txt" "${project_dir}/LICENSE.txt"; then
  fatal "move repo root LICENSE.txt to python library"
fi

if ! cp "${repo_root}/spark-ingest/NOTICE.txt" "${project_dir}/NOTICE.txt"; then
  fatal "move spark-ingest/NOTICE.txt to python library"
fi

if ! cp "${repo_root}/spark-ingest/LICENSES.txt" "${project_dir}/LICENSES.txt"; then
  fatal "move spark-ingest/LICENSES.txt to python library"
fi

if ! python3 -m pip wheel --no-deps --wheel-dir "${project_dir}/dist" "${project_dir}"; then
  fatal "build the wheel, check output!"
fi

wheels=("${project_dir}"/dist/*.whl)
if ((${#wheels[@]} != 1)) || [[ ! -f "${wheels[0]}" ]]; then
  fatal "select exactly one wheel from dist"
fi

unzip -q "${wheels[0]}" -d "$test_dir"

if ! PYTHONPATH="$test_dir" python3 "${project_dir}/tests/test_plan.py"; then
  fatal "pass smoke tests"
fi

printf "success!\n"
exit 0
