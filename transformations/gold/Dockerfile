FROM python:3.12-slim

WORKDIR /app

COPY transformations/gold/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY transformations/gold/transform.py .

CMD ["python", "-u", "transform.py"]
