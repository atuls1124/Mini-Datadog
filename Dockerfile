FROM python:3.13-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src/ ./src/
COPY sql/ ./sql/

EXPOSE 8000 9000 9001/udp

CMD ["uvicorn", "src.app:app", "--host", "0.0.0.0", "--port", "8000"]
