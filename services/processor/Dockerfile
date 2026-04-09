FROM python:3.11-slim
WORKDIR /app
RUN pip install --no-cache-dir kafka-python==2.0.2 pandas==2.2.0 pyarrow==14.0.2 scikit-learn==1.4.0 joblib==1.3.2 numpy==1.26.4
COPY main.py .
CMD ["python", "main.py"]
