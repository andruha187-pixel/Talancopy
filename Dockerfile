FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

# База и выгрузки — в /app/data: подключи туда постоянное хранилище (Persistent Storage),
# иначе история пропадёт при каждом деплое. HTTP-порта у бота нет — это фоновый воркер.
CMD ["python", "-m", "src.main"]
