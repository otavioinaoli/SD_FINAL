FROM python:3.12-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY app/ ./app/
COPY templates/ ./templates/
COPY wsgi.py .

EXPOSE 5000

# gthread com timeout=0 garante suporte a múltiplas conexões SSE de longa duração
CMD ["gunicorn", "--worker-class", "gthread", "--workers", "2", "--threads", "32", "--timeout", "0", "--bind", "0.0.0.0:5000", "wsgi:app"]