FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY alembic.ini .
COPY alembic ./alembic
COPY app ./app

USER 10001:10001
EXPOSE 8000 8001

ENTRYPOINT ["python", "-m", "app.entrypoint"]
CMD ["api"]
