FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY . .
# Script akan jalan secara terus-menerus atau hingga selesai di main.py
CMD ["python", "main.py"]