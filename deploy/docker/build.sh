#!/bin/sh
# Builds every aiplane image from the repository root. Usage: deploy/docker/build.sh [tag]
# One line per image: name and the extras it installs (docs/DECISIONS.md, "Entrypoints").
set -eu
tag="${1:-dev}"
# ONLY="name ..." builds just those images (e.g. ONLY="worker bridge"). EXTRA_EXTRAS="otel,bus" adds extras to each image built.
build() {
  case " ${ONLY:-$1} " in *" $1 "*) ;; *) return 0 ;; esac
  docker build -f deploy/docker/Dockerfile --build-arg "EXTRAS=$2${EXTRA_EXTRAS:+,$EXTRA_EXTRAS}" \
    --label com.docker.compose.project=aiplane -t "aiplane-$1:$tag" .
}
build retrieval-api retrieval
build job-api genflow,limiter,connectors,staging
build chat-api agents,retrieval,ctxbuild,limiter,realtime,connectors
build worker genflow,retrieval,ctxbuild,limiter,bus,connectors
# The pools that parse (parse, ingest): docling, torch and the models, far larger than the rest.
build worker-parse genflow,retrieval,ctxbuild,limiter,bus,connectors,parsing
build bridge realtime,bus,limiter
build migrate retrieval,genflow,speech,connectors,agents
