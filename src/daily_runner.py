# /app/daily_runner.py
import os, time
from datetime import datetime, timezone, timedelta
import historical_loader  # 같은 이미지 안에서 import 가능하도록

def seconds_until_next_utc_midnight():
    now = datetime.now(timezone.utc)
    tomorrow = (now + timedelta(days=1)).date()
    target = datetime.combine(tomorrow, datetime.min.time(), tzinfo=timezone.utc)
    return max(1, int((target - now).total_seconds()))

def run_once():
    # 실행 모드: daily + 스마트 업데이트 + 심볼 단위 순차
    os.environ["RUN_MODE"] = os.getenv("RUN_MODE","daily")
    os.environ["FILL_MODE"] = os.getenv("FILL_MODE","missing_only")
    os.environ["PROCESS_ORDER"] = os.getenv("PROCESS_ORDER","by_symbol")
    os.environ["ONLY_NEW_SYMBOLS"] = os.getenv("ONLY_NEW_SYMBOLS","1")
    # 필요시 TF_LIST/RECENT_WINDOW_DAYS/LOOKBACK_YEARS/RATE_LIMIT_PER_SEC도 환경변수로 주입
    historical_loader.main()

if __name__ == "__main__":
    # 최초 기동 직후 "즉시 1회" 실행하고, 그 다음부터는 매일 00:00 UTC마다 실행
    run_immediately = os.getenv("RUN_IMMEDIATELY","true").lower() == "true"
    if run_immediately:
        run_once()
    while True:
        secs = seconds_until_next_utc_midnight()
        print(f"[scheduler] sleeping {secs} seconds until next UTC 00:00")
        time.sleep(secs)
        run_once()
