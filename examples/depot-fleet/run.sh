#!/usr/bin/env bash
# Runs a use case of the depot-fleet example:   ./run.sh live | federated
# The first run builds the plugin and the example (Maven, JDK 17+); ./run.sh build does it again after a change.
# HUB_PORT changes the hub's port on 127.0.0.1 (default 4200). Each node logs to run/<name>.log.
set -euo pipefail
cd "$(dirname "$0")"

build() { # target/built marks a build that finished
  rm -f target/built
  ${MVN:-mvn} -q -f ../pom.xml package -DskipTests
  touch target/built
}

case ${1:-} in
  live) main=LiveAnalyticsDemo ;;
  federated) main=FederatedQueryDemo ;;
  build) build; exit ;;
  *) echo "usage: $0 live|federated|build" >&2; exit 2 ;;
esac
[ -f target/built ] || build
exec java -cp 'target/classes:target/lib/*' "org.cqels.examples.fleet.$main"
