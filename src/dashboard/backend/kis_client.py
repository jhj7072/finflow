# backend/kis_client.py
import os
import time
import threading
import requests
from dotenv import load_dotenv

BASE_DIR = os.path.dirname(__file__)
load_dotenv(os.path.join(BASE_DIR, ".env"))

KIS_BASE_URL = os.getenv("KIS_BASE_URL", "https://openapivts.koreainvestment.com:29443")
KIS_APP_KEY = os.getenv("KIS_APP_KEY")
KIS_APP_SECRET = os.getenv("KIS_APP_SECRET")
KIS_CANO = os.getenv("KIS_CANO")
KIS_ACNT_PRDT_CD = os.getenv("KIS_ACNT_PRDT_CD", "01")

# ---------------- 거래소 자동 매핑 ----------------
ETF_EX = {"SPY": "ARCX", "DIA": "ARCX", "QQQ": "NASD"}
NYSE_LIST = {"KO","JPM","CVX","XOM","MCD","WMT","HD","BA","DIS"}  # 일부

def get_exchange(symbol: str):
    symbol = symbol.upper()
    if symbol in ETF_EX:
        return ETF_EX[symbol]
    if symbol in NYSE_LIST:
        return "NYSE"
    return "NASD"

# ---------------- KIS Client ----------------

class KoreaInvestmentClient:
    _token_lock = threading.Lock()

    def __init__(self):
        self.base_url = KIS_BASE_URL.rstrip("/")
        self.app_key = KIS_APP_KEY
        self.app_secret = KIS_APP_SECRET
        self.cano = KIS_CANO
        self.acnt = KIS_ACNT_PRDT_CD
        self.access_token = None
        self.expire = 0

    # ---------------- Token ----------------
    def _get_token(self):
        now = time.time()
        if self.access_token and now < self.expire - 10:
            return self.access_token

        with self._token_lock:
            url = self.base_url + "/oauth2/tokenP"
            body = {
                "grant_type": "client_credentials",
                "appsecret": self.app_secret,
                "appkey": self.app_key,
            }
            r = requests.post(url, json=body)
            data = r.json()
            self.access_token = data["access_token"]
            self.expire = now + int(data.get("expires_in", 86400))
        return self.access_token

    # ---------------- Helpers ----------------
    def _headers(self, tr_id):
        token = self._get_token()
        return {
            "authorization": f"Bearer {token}",
            "appkey": self.app_key,
            "appsecret": self.app_secret,
            "tr_id": tr_id,
            "custtype": "P",
        }

    # ---------------- 해외 현재가 ----------------
    def get_price(self, symbol: str):
        """
        해외주식 실시간 현재가 조회 (모의투자)
        TR ID: HHDFS00000300
        """

        token = self._get_token()
        path = "/uapi/overseas-price/v1/quotations/price"

        headers = {
            "content-type": "application/json; charset=utf-8",
            "authorization": f"Bearer {token}",
            "appkey": self.app_key,
            "appsecret": self.app_secret,
            "tr_id": "HHDFS00000300",
        }

        def call_price(excd):
            params = {
                "AUTH": "P",
                "EXCD": excd,
                "SYMB": symbol.upper()
            }

            now = time.time()
            if hasattr(self, "_last_call") and now - self._last_call < 0.12:
                time.sleep(0.12 - (now - self._last_call))
            self._last_call = time.time()

            resp = requests.get(self.base_url + path, headers=headers, params=params)
            return resp.json()

        # 1) NASDAQ 먼저 시도
        data = call_price("NAS")
        if data.get("output", {}).get("last"):
            return data

        # 2) NYSE fallback
        data2 = call_price("NYS")
        if data2.get("output", {}).get("last"):
            return data2

        # 3) 둘 다 빈 경우 그대로 반환
        return data

    # ---------------- 해외 잔고 ----------------
    def get_balance(self, ovrs_excg_cd="NASD"):
        url = f"{self.base_url}/uapi/overseas-stock/v1/trading/inquire-balance"
        params = {
            "CANO": self.cano,
            "ACNT_PRDT_CD": self.acnt,
            "OVRS_EXCG_CD": ovrs_excg_cd,
            "TR_CRCY_CD": "USD",
            "CTX_AREA_FK200": "",
            "CTX_AREA_NK200": "",
        }
        r = requests.get(url, headers=self._headers("VTTS3012R"), params=params)
        return r.json()

    # ---------------- 해외 모의 매수 ----------------
    def buy(self, symbol, qty, price):
        exchange = get_exchange(symbol)
        url = f"{self.base_url}/uapi/overseas-stock/v1/trading/order"
        body = {
            "CANO": self.cano,
            "ACNT_PRDT_CD": self.acnt,
            "OVRS_EXCG_CD": exchange,
            "PDNO": symbol,
            "ORD_QTY": str(qty),
            "OVRS_ORD_UNPR": str(price),  # 지정가 가격 필수
            "ORD_DVSN": "00",             # 지정가 ONLY
            "ORD_SVR_DVSN_CD": "0"        # 필수값
        }
        r = requests.post(url, headers=self._headers("VTTT1002U"), json=body)
        return r.json()


    # ---------------- 해외 모의 매도 ----------------
    def sell(self, symbol, qty, price):
        exchange = get_exchange(symbol)
        url = f"{self.base_url}/uapi/overseas-stock/v1/trading/order"
        body = {
            "CANO": self.cano,
            "ACNT_PRDT_CD": self.acnt,
            "OVRS_EXCG_CD": exchange,
            "PDNO": symbol,
            "ORD_QTY": str(qty),
            "OVRS_ORD_UNPR": str(price),
            "ORD_DVSN": "00",             # 지정가 ONLY
            "ORD_SVR_DVSN_CD": "0"
        }
        r = requests.post(url, headers=self._headers("VTTT1001U"), json=body)
        return r.json()

    def get_ps_amount(self, exchange="NASD", symbol="AAPL"):
        url = f"{self.base_url}/uapi/overseas-stock/v1/trading/inquire-psamount"
        params = {
            "CANO": self.cano,
            "ACNT_PRDT_CD": self.acnt,
            "OVRS_EXCG_CD": exchange,
            "OVRS_ORD_UNPR": "0",
            "ITEM_CD": symbol,
        }
        r = requests.get(url, headers=self._headers("VTTS3007R"), params=params)
        return r.json()




kis_client = KoreaInvestmentClient()
