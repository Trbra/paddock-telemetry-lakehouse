FROM python:3.12-slim

WORKDIR /app

COPY transformations/warehouse/requirements.txt /tmp/requirements.txt

RUN pip install \
    --no-cache-dir \
    -r /tmp/requirements.txt

COPY transformations/warehouse/load.py .

CMD ["python", "-u", "load.py"]
