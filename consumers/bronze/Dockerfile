FROM python:3.12-slim

WORKDIR /app

COPY consumers/bronze/requirements.txt /tmp/requirements.txt

RUN pip install \
    --no-cache-dir \
    -r /tmp/requirements.txt

COPY schemas /tmp/schemas

RUN pip install \
    --no-cache-dir \
    /tmp/schemas

COPY consumers/bronze/consumer.py .

CMD ["python", "-u", "consumer.py"]
