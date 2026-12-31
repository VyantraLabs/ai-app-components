# Build (arm64 and amd64 both work, the base is multi-arch):
#   docker build --label com.docker.compose.project=aiplane -t aiplane-stubhost -f deploy/stubhost/Dockerfile deploy/stubhost
FROM python:3.15-slim
RUN pip install --no-cache-dir "python-docx>=1.1" "python-pptx>=1.0" && useradd -u 10001 -m stub
COPY stubhost.py /app/stubhost.py
USER 10001
EXPOSE 8080
CMD ["python", "/app/stubhost.py"]
