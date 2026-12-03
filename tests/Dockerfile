FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /tests

COPY tests/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# the domain rules of the consumer are unit-tested without containers
COPY consumer/app/ app/
COPY wms/app/clock.py wms_clock.py
COPY tests/ .

CMD ["pytest", "-v", "-p", "no:cacheprovider"]
