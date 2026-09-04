FROM python:3.12-slim

WORKDIR /app

COPY transformations/reconcile/requirements.txt /tmp/requirements.txt

RUN pip install \
    --no-cache-dir \
    -r /tmp/requirements.txt

COPY transformations/reconcile/reconcile.py .

CMD ["python", "-u", "reconcile.py"]
