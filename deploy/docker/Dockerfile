# One image per service, built from this file with a different EXTRAS value
# (see deploy/docker/build.sh). Build from the repository root:
#   docker build -f deploy/docker/Dockerfile --build-arg EXTRAS=retrieval \
#   --label com.docker.compose.project=aiplane -t aiplane-retrieval-api .

FROM python:3.11-slim-bookworm@sha256:239247b4474bd06f64928957080b8b3f0e6b889288c1d1c9cbe77ad489628254 AS build
ARG EXTRAS
# The build context has no .git, so the version comes from here (build.sh passes the git tag).
ARG AIPLANE_VERSION=0.0.0+unknown
ENV SETUPTOOLS_SCM_PRETEND_VERSION=${AIPLANE_VERSION}
# Must list every `tokenizer:` in config/default.yaml (a test checks this). tiktoken fetches an
# encoding on first use with no timeout, which stalls start-up when egress is restricted.
ARG ENCODINGS=o200k_base
ENV PIP_DISABLE_PIP_VERSION_CHECK=1 PIP_NO_CACHE_DIR=1
WORKDIR /src
# uv and the build backend (hatchling, hatch-vcs) come from hash-locked files; the uv version is in requirements-uv.in.
# Regenerate: uv pip compile deploy/docker/requirements-{uv,build}.in --generate-hashes --universal --python-version 3.11 -o <same name>.txt
COPY deploy/docker/requirements-uv.txt deploy/docker/requirements-build.txt deploy/docker/
RUN pip install --no-cache-dir --require-hashes -r deploy/docker/requirements-uv.txt \
 && uv venv /opt/venv \
 && uv pip install --require-hashes --python /opt/venv/bin/python -r deploy/docker/requirements-build.txt
COPY pyproject.toml README.md LICENSE NOTICE ./
COPY src ./src
# Non-editable install: the final stage gets site-packages only, not the source tree.
# CPU torch: docling (parsing) pulls torch, whose PyPI Linux wheel adds gigabytes of CUDA
# libraries, and the chart schedules no GPU.
RUN test -n "${EXTRAS}" && uv pip install --torch-backend=cpu --no-build-isolation --python /opt/venv/bin/python ".[${EXTRAS}]"
# tiktoken names cached files after the sha1 of the download URL, so the cache is filled by
# tiktoken itself rather than by copying files by name.
RUN mkdir /opt/tiktoken-cache \
 && case ",${EXTRAS}," in *,ctxbuild,*) \
      for name in ${ENCODINGS}; do \
        TIKTOKEN_CACHE_DIR=/opt/tiktoken-cache /opt/venv/bin/python -c "import sys, tiktoken; tiktoken.get_encoding(sys.argv[1])" "${name}"; \
      done ;; \
    esac

# Docling would download its models on first use, which blocked egress and a read-only root both
# prevent. These are the ones its default PDF pipeline loads: layout, table structure and OCR.
RUN mkdir /opt/docling-models \
 && case ",${EXTRAS}," in *,parsing,*) \
      /opt/venv/bin/docling-tools models download -o /opt/docling-models layout tableformer rapidocr ;; \
    esac

FROM python:3.11-slim-bookworm@sha256:239247b4474bd06f64928957080b8b3f0e6b889288c1d1c9cbe77ad489628254
ENV PATH=/opt/venv/bin:$PATH \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    HOME=/tmp \
    TMPDIR=/tmp \
    TIKTOKEN_CACHE_DIR=/opt/tiktoken-cache \
    DOCLING_ARTIFACTS_PATH=/opt/docling-models \
    HF_HUB_OFFLINE=1
COPY --from=build /opt/venv /opt/venv
COPY --from=build /opt/tiktoken-cache /opt/tiktoken-cache
COPY --from=build /opt/docling-models /opt/docling-models
# Fixed UID so Kubernetes runAsNonRoot checks and volume ownership are predictable.
# Nothing installs packages at run time, so the base image's installers go.
RUN /usr/local/bin/python -m pip uninstall -y setuptools wheel pip \
 && groupadd --gid 10001 aiplane \
 && useradd --uid 10001 --gid 10001 --no-create-home --home-dir /tmp --shell /usr/sbin/nologin aiplane
USER 10001:10001
WORKDIR /tmp
# Command: `docker run --name aiplane-worker \
#   --label com.docker.compose.project=aiplane IMAGE aiplane.services.worker interactive`.
# No config or secret is baked in;
# everything arrives through AIPLANE_* environment variables and mounted files.
ENTRYPOINT ["python", "-m"]
