FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .
COPY --from=database /__init__.py /app/searchx_db/__init__.py

# Expose port 8000 so other containers can reach it
EXPOSE 8000

# Run FastAPI with uvicorn
COPY --from=security /__init__.py /app/searchx_security/__init__.py
CMD ["uvicorn", "main:app", "--no-access-log", "--host", "0.0.0.0", "--port", "8000"]