FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir flask redis kafka-python
COPY app.py counter_worker.py audit_worker.py ./
CMD ["python", "app.py"]
