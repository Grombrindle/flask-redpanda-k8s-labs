FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir flask redis kafka-python
COPY event_security.py app.py counter_worker.py audit_worker.py test_tools.py ./
CMD ["python", "app.py"]
