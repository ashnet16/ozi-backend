FROM python:3.11-slim

WORKDIR /app

RUN apt-get update && \
    apt-get install -y gcc libpq-dev && \
    rm -rf /var/lib/apt/lists/*

COPY consumers/requirements.txt requirements.txt
# The base image's pip and setuptools have known vulnerabilities.
RUN pip install --no-cache-dir --upgrade pip setuptools wheel && \
    pip install --no-cache-dir -r requirements.txt

COPY consumers/ ./

CMD ["python", "-m", "consumer"]
