# Build (arm64 and amd64 both work, the base is multi-arch):
#   docker build --label com.docker.compose.project=aiplane -t aiplane-stubhost -f deploy/stubhost/Dockerfile deploy/stubhost
FROM python:3.15-slim@sha256:0f67aa500f18586fe4e9bb124c4431661e28e5254fddab76027fc8b8fc751b8a
# Hash-locked for all platforms (lxml and pillow ship per-arch wheels). Regenerate:
#   uv pip compile requirements.in --generate-hashes --universal --python-version 3.11 -o requirements.txt
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --require-hashes -r /tmp/requirements.txt && useradd -u 10001 -m stub
COPY stubhost.py /app/stubhost.py
USER 10001
EXPOSE 8080
CMD ["python", "/app/stubhost.py"]
