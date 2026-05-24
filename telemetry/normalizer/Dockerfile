FROM python:3.12-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1

COPY telemetry/normalizer/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt

COPY telemetry/normalizer/app ./app

EXPOSE 8080
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8080"]
