FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    SCHEMAS_DIR=/app/schemas
WORKDIR /app

COPY wms/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY schemas/ schemas/
COPY wms/app/ app/

USER 10001
EXPOSE 8000
CMD ["uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000", "--no-access-log"]
