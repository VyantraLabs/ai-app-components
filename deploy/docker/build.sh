#!/bin/sh
# Builds every aiplane image from the repository root. Usage: deploy/docker/build.sh [tag]
# One line per image: name and the extras it installs (docs/DECISIONS.md, "Entrypoints").
set -eu
tag="${1:-dev}"
sha=$("$(dirname "$0")/git-sha.sh")   # label org.aiplane.git-sha: deploy/local/verify-images.sh compares it with the tree
ver=$(git describe --tags --abbrev=0 2>/dev/null | sed 's/^v//' || true)   # tag v0.5.0 -> 0.5.0
# ONLY="name ..." builds just those images (e.g. ONLY="worker bridge").
build() {
  case " ${ONLY:-$1} " in *" $1 "*) ;; *) return 0 ;; esac
  docker build -f deploy/docker/Dockerfile --build-arg "EXTRAS=$2" --build-arg "AIPLANE_VERSION=${ver:-0.0.0+unknown}" \
    --label com.docker.compose.project=aiplane --label "org.aiplane.git-sha=$sha" -t "aiplane-$1:$tag" .
}
build retrieval-api retrieval,otel,bus
build job-api genflow,limiter,connectors,staging,otel
build chat-api agents,retrieval,ctxbuild,limiter,realtime,connectors,otel,bus
build worker genflow,retrieval,ctxbuild,limiter,bus,connectors,otel
# The pools that parse (parse, ingest): docling, torch and the models, far larger than the rest.
build worker-parse genflow,retrieval,ctxbuild,limiter,bus,connectors,parsing,otel
build bridge realtime,bus,limiter,otel,pg
build migrate retrieval,genflow,speech,connectors,agents,otel
