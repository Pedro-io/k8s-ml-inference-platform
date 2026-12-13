FROM python:3.12.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app
# Dependencies before the code: changing only the code reuses this cached layer.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY settings.py db.py broker.py leader.py tasks.py main.py schema.sql ./

# Never run as root.
RUN useradd --uid 10001 --no-create-home app
USER 10001

EXPOSE 8000
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
