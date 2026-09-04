FROM python:3.12-slim

WORKDIR /app

COPY transformations/silver/requirements.txt /tmp/requirements.txt

RUN pip install \
    --no-cache-dir \
    -r /tmp/requirements.txt

COPY transformations/silver/transform.py .

CMD ["python", "-u", "transform.py"]
