#!/bin/sh
set -eu

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
JAVA_HOME="$ROOT/.tools/jdk-17.0.20.1+1/Contents/Home"
export JAVA_HOME
exec "$ROOT/.tools/apache-maven-3.10.0/bin/mvn" "$@"

