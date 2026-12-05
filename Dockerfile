# One image for the producer, both consumers and the dashboard.
# docker-compose.yml runs it with a different command for each.
FROM python:3.12-slim

# Unbuffered output, so `docker compose logs -f` is live.
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1

# Run as a non-root user.
RUN useradd --create-home --uid 1000 app
WORKDIR /app

# Dependencies first, so this layer is cached until requirements.txt changes.
COPY requirements.txt .
RUN pip install -r requirements.txt

COPY --chown=app:app . .
USER app

CMD ["python", "producer.py"]
