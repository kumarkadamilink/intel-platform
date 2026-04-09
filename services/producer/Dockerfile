FROM python:3.11-slim
WORKDIR /app
RUN pip install --no-cache-dir kafka-python==2.0.2 minio==7.2.7
COPY main.py .
CMD ["python", "main.py"]
