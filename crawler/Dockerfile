FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

COPY . .
COPY --from=database /__init__.py /app/searchx_db/__init__.py

CMD ["python", "crawler.py", "kafka"]


