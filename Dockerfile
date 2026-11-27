FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app

COPY pyproject.toml README.md ./
COPY src ./src
RUN pip install --no-cache-dir . && useradd --create-home app && mkdir -p /app/data \
    && chown app /app/data

COPY config.yaml ./
USER app
EXPOSE 8000
HEALTHCHECK --interval=30s --timeout=3s CMD python -c \
  "import urllib.request; urllib.request.urlopen('http://localhost:8000/health')" || exit 1

CMD ["signalpipe", "run", "--config", "config.yaml"]
