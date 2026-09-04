FROM python:3.12-slim

WORKDIR /app

COPY file_ingestor/results/requirements.txt /tmp/requirements.txt

RUN pip install \
    --no-cache-dir \
    -r /tmp/requirements.txt

COPY file_ingestor/results/watcher.py .

CMD ["python", "-u", "watcher.py"]
