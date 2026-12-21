FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir websockets

COPY producer_file.py .

CMD ["python", "-u", "producer_file.py"]
