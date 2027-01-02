# Build (arm64 and amd64 both work, the base is multi-arch):
#   docker build --label com.docker.compose.project=aiplane -t aiplane-stubhost -f deploy/stubhost/Dockerfile deploy/stubhost
FROM python:3.11-slim@sha256:460ebf263e489b10d56154d7e3f4380623a3dbbb28c1c71d49a0a9766864801d
# Hash-locked for all platforms (lxml and pillow ship per-arch wheels). Regenerate:
#   uv pip compile requirements.in --generate-hashes --universal --python-version 3.11 -o requirements.txt
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --require-hashes -r /tmp/requirements.txt && useradd -u 10001 -m stub
COPY stubhost.py /app/stubhost.py
USER 10001
EXPOSE 8080
CMD ["python", "/app/stubhost.py"]
