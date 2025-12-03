FROM python:3.11-slim

# 1) 작업 디렉토리
WORKDIR /app

# 2) 시스템 패키지 (psycopg2 등 빌드를 위해)
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    libpq-dev \
 && rm -rf /var/lib/apt/lists/*

# 3) 파이썬 의존성 설치
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

# 4) backend 코드를 /app/backend 로 복사
COPY . /app/backend

# 5) PYTHONPATH 에 /app 추가 → backend 패키지 인식
ENV PYTHONPATH=/app

# 6) FastAPI 서버 실행
CMD ["uvicorn", "backend.app:app", "--host", "0.0.0.0", "--port", "8000"]
