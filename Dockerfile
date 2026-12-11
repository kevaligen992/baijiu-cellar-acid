FROM python:3.11-slim

WORKDIR /app
COPY . /app

ENV PYTHONPATH=/app/src
ENV PYTHONUNBUFFERED=1

EXPOSE 8080

CMD ["python3", "-m", "baijiu_cellar_acid.cli", "serve", "--host", "0.0.0.0", "--port", "8080"]
