FROM python:3.11-slim
WORKDIR /app
RUN pip install --no-cache-dir fastapi==0.110.0 uvicorn==0.27.1 httpx==0.27.0 minio==7.2.7 pandas==2.2.0 pyarrow==14.0.2
COPY main.py .
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8001"]
