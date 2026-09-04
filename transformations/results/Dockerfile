FROM python:3.12-slim

WORKDIR /app

COPY transformations/results/requirements.txt /tmp/requirements.txt

RUN pip install \
    --no-cache-dir \
    -r /tmp/requirements.txt

COPY transformations/results/transform.py .

CMD ["python", "-u", "transform.py"]
