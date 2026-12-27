FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY download_model.py .
RUN python download_model.py
ENV HF_HUB_OFFLINE=1 TOKENIZERS_PARALLELISM=false
COPY app/ app/
USER 10001
COPY --from=security /__init__.py /app/searchx_security/__init__.py
CMD ["uvicorn", "app.main:app", "--no-access-log", "--host", "0.0.0.0", "--port", "8001"]
