FROM python:3.12-slim

WORKDIR /app

COPY api/requirements.txt /tmp/requirements.txt

RUN pip install \
    --no-cache-dir \
    -r /tmp/requirements.txt

COPY schemas /tmp/schemas

RUN pip install \
    --no-cache-dir \
    /tmp/schemas

COPY api/app ./app

CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]
