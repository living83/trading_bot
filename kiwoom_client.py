"""
kiwoom_client.py — 키움증권 REST API 클라이언트

기존 kiwoom.py (COM/PyQt5 기반)와 별개로,
HTTP REST API를 통해 32-bit 제약 없이 동작합니다.

기능:
  - 로그인 / OAuth2 토큰 발급 (appkey + secretkey)
  - 토큰 만료 시 자동 갱신 (만료 5분 전 선제 갱신)
  - 현재가 조회
  - 일봉 OHLCV 조회
  - 매수 주문 (시장가 / 지정가)
  - 매도 주문 (시장가 / 지정가)
  - 미체결 주문 조회
  - 주문 취소
  - 잔고 / 예수금 조회

환경변수 (.env):
  KIWOOM_APP_KEY       — Open API 앱 키
  KIWOOM_APP_SECRET    — Open API 앱 시크릿
  KIWOOM_ACCOUNT       — 계좌번호 (10자리)
  KIWOOM_REAL          — true=실전, false=모의
  KIWOOM_REST_BASE_URL — 기본값: https://openapi.koreainvestment.com:9443

참고: 키움증권 Open API REST는 한국투자증권과 동일한 OpenAPI 게이트웨이를
      사용하는 파트너 증권사 구조를 따릅니다. 실제 베이스 URL / TR ID는
      키움 OpenAPI 사이트에서 발급받은 값으로 교체하세요.
"""

from __future__ import annotations

import os
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from config.settings import settings
from utils.logger import get_logger

log = get_logger("kiwoom_client")

# ─────────────────────────────────────────────────────────────────
# 설정
# ─────────────────────────────────────────────────────────────────

_BASE_URL   = os.getenv("KIWOOM_REST_BASE_URL", "https://openapi.koreainvestment.com:9443")
_APP_KEY    = os.getenv("KIWOOM_APP_KEY", "")
_APP_SECRET = os.getenv("KIWOOM_APP_SECRET", "")

# 실전/모의 구분 TR ID 접두사
_TR_PREFIX = "T" if settings.IS_REAL else "V"

# 토큰 선제 갱신 여유 시간 (초)
_TOKEN_REFRESH_MARGIN_SEC = 300   # 만료 5분 전


# ─────────────────────────────────────────────────────────────────
# 응답 데이터 클래스
# ─────────────────────────────────────────────────────────────────

@dataclass
class PriceInfo:
    code: str
    name: str
    current_price: int
    open_price: int
    high_price: int
    low_price: int
    volume: int
    prev_close: int
    change_pct: float


@dataclass
class OHLCVBar:
    date: str       # YYYYMMDD
    open: int
    high: int
    low: int
    close: int
    volume: int


@dataclass
class OrderResult:
    order_no: str
    code: str
    action: str     # 매수 / 매도
    qty: int
    price: int
    order_type: str
    success: bool
    message: str = ""


@dataclass
class UnfilledOrder:
    order_no: str
    code: str
    action: str
    total_qty: int
    filled_qty: int
    remaining_qty: int
    order_price: int
    order_time: str


@dataclass
class BalanceInfo:
    cash: int                           # 예수금
    total_eval: int                     # 총 평가금액
    total_pnl: int                      # 총 손익
    holdings: list[dict] = field(default_factory=list)


# ─────────────────────────────────────────────────────────────────
# KiwoomClient
# ─────────────────────────────────────────────────────────────────

class KiwoomClient:
    """
    키움증권 REST API 클라이언트.
    스레드 안전(lock 기반 토큰 갱신)하며, 싱글턴으로 사용하세요.
    """

    def __init__(
        self,
        app_key: str = _APP_KEY,
        app_secret: str = _APP_SECRET,
        account_no: str = settings.ACCOUNT_NUMBER,
        is_real: bool = settings.IS_REAL,
    ):
        self._app_key    = app_key
        self._app_secret = app_secret
        self._account    = account_no
        self._is_real    = is_real

        self._token: str = ""
        self._token_expires_at: float = 0.0  # monotonic 기준
        self._token_lock = threading.Lock()

        self._session = self._build_session()
        log.info(
            "KiwoomClient 초기화 — 계좌=%s*** 모드=%s",
            account_no[:4], "실전" if is_real else "모의",
        )

    # ── 공개 API ──────────────────────────────────────────────────

    def login(self) -> bool:
        """
        OAuth2 토큰 발급.
        최초 1회 또는 만료 전 호출합니다.
        Returns:
            True=성공, False=실패
        """
        return self._refresh_token()

    def get_price(self, code: str) -> PriceInfo | None:
        """
        현재가 조회 (주식현재가 시세).
        TR ID: FHKST01010100
        """
        resp = self._get(
            "/uapi/domestic-stock/v1/quotations/inquire-price",
            headers={"tr_id": "FHKST01010100"},
            params={"FID_COND_MRKT_DIV_CODE": "J", "FID_INPUT_ISCD": code},
        )
        if resp is None:
            return None
        try:
            o = resp["output"]
            return PriceInfo(
                code=code,
                name=o.get("hts_kor_isnm", ""),
                current_price=_i(o, "stck_prpr"),
                open_price=_i(o, "stck_oprc"),
                high_price=_i(o, "stck_hgpr"),
                low_price=_i(o, "stck_lwpr"),
                volume=_i(o, "acml_vol"),
                prev_close=_i(o, "stck_sdpr"),
                change_pct=_f(o, "prdy_ctrt"),
            )
        except Exception as exc:
            log.error("[%s] 현재가 파싱 실패: %s", code, exc)
            return None

    def get_daily_ohlcv(self, code: str, count: int = 30) -> list[OHLCVBar]:
        """
        일봉 OHLCV 조회.
        TR ID: FHKST03010100
        Args:
            code: 종목코드
            count: 조회 봉 수 (최대 100)
        Returns:
            최신 → 과거 순 OHLCV 리스트
        """
        today = datetime.now().strftime("%Y%m%d")
        resp = self._get(
            "/uapi/domestic-stock/v1/quotations/inquire-daily-itemchartprice",
            headers={"tr_id": "FHKST03010100"},
            params={
                "FID_COND_MRKT_DIV_CODE": "J",
                "FID_INPUT_ISCD": code,
                "FID_INPUT_DATE_1": "19000101",
                "FID_INPUT_DATE_2": today,
                "FID_PERIOD_DIV_CODE": "D",
                "FID_ORG_ADJ_PRC": "0",
            },
        )
        if resp is None:
            return []
        bars: list[OHLCVBar] = []
        try:
            for item in resp.get("output2", [])[:count]:
                bars.append(OHLCVBar(
                    date=item.get("stck_bsop_date", ""),
                    open=_i(item, "stck_oprc"),
                    high=_i(item, "stck_hgpr"),
                    low=_i(item, "stck_lwpr"),
                    close=_i(item, "stck_clpr"),
                    volume=_i(item, "acml_vol"),
                ))
        except Exception as exc:
            log.error("[%s] 일봉 파싱 실패: %s", code, exc)
        return bars

    def buy(
        self,
        code: str,
        qty: int,
        price: int = 0,
        order_type: str = "시장가",
    ) -> OrderResult:
        """
        매수 주문.
        TR ID: {prefix}TTT1002U (실전) / VTTC0802U (모의)
        Args:
            code: 종목코드
            qty: 주문 수량
            price: 주문 가격 (시장가=0)
            order_type: "시장가" | "지정가"
        """
        return self._send_order("매수", code, qty, price, order_type)

    def sell(
        self,
        code: str,
        qty: int,
        price: int = 0,
        order_type: str = "시장가",
    ) -> OrderResult:
        """
        매도 주문.
        TR ID: {prefix}TTT1006U (실전) / VTTC0801U (모의)
        """
        return self._send_order("매도", code, qty, price, order_type)

    def get_unfilled_orders(self) -> list[UnfilledOrder]:
        """
        미체결 주문 조회.
        TR ID: TTTC8036R
        """
        resp = self._get(
            "/uapi/domestic-stock/v1/trading/inquire-psbl-rvsecncl",
            headers={"tr_id": f"{_TR_PREFIX}TTC8036R"},
            params={
                "CANO": self._account[:8],
                "ACNT_PRDT_CD": self._account[8:],
                "CTX_AREA_FK100": "",
                "CTX_AREA_NK100": "",
                "INQR_DVSN_1": "0",
                "INQR_DVSN_2": "0",
            },
        )
        if resp is None:
            return []
        orders: list[UnfilledOrder] = []
        try:
            for item in resp.get("output", []):
                orders.append(UnfilledOrder(
                    order_no=item.get("odno", ""),
                    code=item.get("pdno", ""),
                    action="매수" if item.get("sll_buy_dvsn_cd") == "02" else "매도",
                    total_qty=_i(item, "ord_qty"),
                    filled_qty=_i(item, "tot_ccld_qty"),
                    remaining_qty=_i(item, "rmn_qty"),
                    order_price=_i(item, "ord_unpr"),
                    order_time=item.get("ord_tmd", ""),
                ))
        except Exception as exc:
            log.error("미체결 주문 파싱 실패: %s", exc)
        return orders

    def cancel_order(self, order_no: str, code: str, qty: int) -> bool:
        """
        주문 취소.
        TR ID: TTTC0803U (실전) / VTTC0803U (모의)
        Returns:
            True=취소 성공, False=실패
        """
        tr_id = f"{_TR_PREFIX}TTC0803U"
        body = {
            "CANO":             self._account[:8],
            "ACNT_PRDT_CD":    self._account[8:],
            "KRX_FWDG_ORD_ORGNO": "",
            "ORGN_ODNO":       order_no,
            "ORD_DVSN":        "00",
            "RVSE_CNCL_DVSN_CD": "02",    # 02=취소
            "ORD_QTY":         str(qty),
            "ORD_UNPR":        "0",
            "QTY_ALL_ORD_YN":  "Y",
            "PDNO":            code,
        }
        resp = self._post(
            "/uapi/domestic-stock/v1/trading/order-rvsecncl",
            headers={"tr_id": tr_id},
            body=body,
        )
        if resp and resp.get("rt_cd") == "0":
            log.info("주문 취소 성공 — 주문번호=%s", order_no)
            return True
        log.error("주문 취소 실패 — %s", resp)
        return False

    def get_balance(self) -> BalanceInfo:
        """
        잔고 / 예수금 조회.
        TR ID: TTTC8434R (실전) / VTTC8434R (모의)
        """
        tr_id = f"{_TR_PREFIX}TTC8434R"
        resp = self._get(
            "/uapi/domestic-stock/v1/trading/inquire-account-balance",
            headers={"tr_id": tr_id},
            params={
                "CANO":          self._account[:8],
                "ACNT_PRDT_CD": self._account[8:],
                "AFHR_FLPR_YN":  "N",
                "OFL_YN":        "N",
                "INQR_DVSN":     "02",
                "UNPR_DVSN":     "01",
                "FUND_STTL_ICLS_YN": "N",
                "FNCG_AMT_AUTO_RDPT_YN": "N",
                "PRCS_DVSN":     "01",
                "CTX_AREA_FK100": "",
                "CTX_AREA_NK100": "",
            },
        )
        if resp is None:
            return BalanceInfo(cash=0, total_eval=0, total_pnl=0)
        try:
            summary = resp.get("output2", [{}])[0]
            cash       = _i(summary, "dnca_tot_amt")     # 예수금 총액
            total_eval = _i(summary, "tot_evlu_amt")     # 총 평가금액
            total_pnl  = _i(summary, "evlu_pfls_smtl_amt")  # 평가손익 합계

            holdings = []
            for item in resp.get("output1", []):
                holdings.append({
                    "code":          item.get("pdno", ""),
                    "name":          item.get("prdt_name", ""),
                    "qty":           _i(item, "hldg_qty"),
                    "avg_price":     _i(item, "pchs_avg_pric"),
                    "current_price": _i(item, "prpr"),
                    "eval_amt":      _i(item, "evlu_amt"),
                    "pnl_amt":       _i(item, "evlu_pfls_amt"),
                    "pnl_pct":       _f(item, "evlu_pfls_rt"),
                })

            return BalanceInfo(
                cash=cash,
                total_eval=total_eval,
                total_pnl=total_pnl,
                holdings=holdings,
            )
        except Exception as exc:
            log.error("잔고 파싱 실패: %s", exc)
            return BalanceInfo(cash=0, total_eval=0, total_pnl=0)

    # ── 주문 공통 ─────────────────────────────────────────────────

    def _send_order(
        self,
        action: str,
        code: str,
        qty: int,
        price: int,
        order_type: str,
    ) -> OrderResult:
        """매수/매도 주문 공통 로직"""
        # TR ID 매핑
        if self._is_real:
            tr_id = "TTTC0802U" if action == "매수" else "TTTC0801U"
        else:
            tr_id = "VTTC0802U" if action == "매수" else "VTTC0801U"

        # 주문구분 코드
        # 01=지정가, 05=시장가
        ord_dvsn = "05" if order_type == "시장가" else "00"
        ord_price = "0" if order_type == "시장가" else str(price)

        if settings.DRY_RUN:
            log.info(
                "[DRY_RUN] %s — %s %d주 %s price=%d",
                action, code, qty, order_type, price,
            )
            return OrderResult(
                order_no=f"DRY{int(time.time())}",
                code=code, action=action, qty=qty,
                price=price, order_type=order_type,
                success=True, message="DRY_RUN",
            )

        body = {
            "CANO":          self._account[:8],
            "ACNT_PRDT_CD": self._account[8:],
            "PDNO":          code,
            "ORD_DVSN":      ord_dvsn,
            "ORD_QTY":       str(qty),
            "ORD_UNPR":      ord_price,
        }

        resp = self._post(
            "/uapi/domestic-stock/v1/trading/order-cash",
            headers={"tr_id": tr_id},
            body=body,
        )

        if resp and resp.get("rt_cd") == "0":
            order_no = resp.get("output", {}).get("ODNO", "")
            log.info(
                "%s 주문 성공 — %s %d주 %s (번호=%s)",
                action, code, qty, order_type, order_no,
            )
            return OrderResult(
                order_no=order_no, code=code, action=action,
                qty=qty, price=price, order_type=order_type,
                success=True,
            )

        msg = resp.get("msg1", "알 수 없는 오류") if resp else "응답 없음"
        log.error("%s 주문 실패 — %s: %s", action, code, msg)
        return OrderResult(
            order_no="", code=code, action=action,
            qty=qty, price=price, order_type=order_type,
            success=False, message=msg,
        )

    # ── HTTP 메서드 ───────────────────────────────────────────────

    def _get(
        self,
        path: str,
        headers: dict,
        params: dict | None = None,
    ) -> dict | None:
        self._ensure_token()
        try:
            r = self._session.get(
                _BASE_URL + path,
                headers=self._base_headers() | headers,
                params=params or {},
                timeout=5,
            )
            return self._handle_response(r)
        except Exception as exc:
            log.error("GET %s 실패: %s", path, exc)
            return None

    def _post(
        self,
        path: str,
        headers: dict,
        body: dict,
    ) -> dict | None:
        self._ensure_token()
        try:
            r = self._session.post(
                _BASE_URL + path,
                headers=self._base_headers() | headers,
                json=body,
                timeout=5,
            )
            return self._handle_response(r)
        except Exception as exc:
            log.error("POST %s 실패: %s", path, exc)
            return None

    def _handle_response(self, r: requests.Response) -> dict | None:
        if r.status_code != 200:
            log.error("HTTP %d — %s", r.status_code, r.text[:200])
            return None
        data = r.json()
        rt_cd = data.get("rt_cd", "")
        if rt_cd != "0":
            log.warning("API 오류 rt_cd=%s msg=%s", rt_cd, data.get("msg1", ""))
        return data

    def _base_headers(self) -> dict:
        return {
            "Content-Type":  "application/json; charset=utf-8",
            "authorization": f"Bearer {self._token}",
            "appkey":        self._app_key,
            "appsecret":     self._app_secret,
            "custtype":      "P",   # P=개인
        }

    # ── 토큰 관리 ─────────────────────────────────────────────────

    def _ensure_token(self) -> None:
        """토큰이 없거나 만료 임박이면 자동 갱신"""
        now = time.monotonic()
        if self._token and now < self._token_expires_at - _TOKEN_REFRESH_MARGIN_SEC:
            return
        with self._token_lock:
            # double-check (다른 스레드가 이미 갱신했을 수 있음)
            if self._token and now < self._token_expires_at - _TOKEN_REFRESH_MARGIN_SEC:
                return
            self._refresh_token()

    def _refresh_token(self) -> bool:
        """POST /oauth2/tokenP — 토큰 발급/갱신"""
        if not self._app_key or not self._app_secret:
            log.warning("KIWOOM_APP_KEY / KIWOOM_APP_SECRET 미설정 — 토큰 발급 건너뜀")
            return False
        try:
            r = self._session.post(
                _BASE_URL + "/oauth2/tokenP",
                headers={"Content-Type": "application/json; charset=utf-8"},
                json={
                    "grant_type": "client_credentials",
                    "appkey":      self._app_key,
                    "appsecret":   self._app_secret,
                },
                timeout=10,
            )
            r.raise_for_status()
            data = r.json()
            self._token = data.get("access_token", "")
            # 만료 시각 계산 (expires_in 단위: 초)
            expires_in = int(data.get("expires_in", 86400))
            self._token_expires_at = time.monotonic() + expires_in
            expire_dt = datetime.now() + timedelta(seconds=expires_in)
            log.info(
                "토큰 발급 성공 — 만료: %s",
                expire_dt.strftime("%Y-%m-%d %H:%M:%S"),
            )
            return True
        except Exception as exc:
            log.error("토큰 발급 실패: %s", exc)
            return False

    # ── HTTP 세션 ─────────────────────────────────────────────────

    @staticmethod
    def _build_session() -> requests.Session:
        """재시도 로직이 포함된 requests Session"""
        session = requests.Session()
        retry = Retry(
            total=3,
            backoff_factor=0.5,
            status_forcelist=[429, 500, 502, 503, 504],
        )
        adapter = HTTPAdapter(max_retries=retry)
        session.mount("https://", adapter)
        session.mount("http://", adapter)
        return session


# ─────────────────────────────────────────────────────────────────
# 유틸
# ─────────────────────────────────────────────────────────────────

def _i(d: dict, k: str) -> int:
    """딕셔너리에서 정수 파싱 (None-safe)"""
    try:
        return int(str(d.get(k, "0")).replace(",", "").replace("+", "") or "0")
    except (ValueError, TypeError):
        return 0


def _f(d: dict, k: str) -> float:
    """딕셔너리에서 실수 파싱 (None-safe)"""
    try:
        return float(str(d.get(k, "0")).replace(",", "").replace("+", "") or "0")
    except (ValueError, TypeError):
        return 0.0


# ─────────────────────────────────────────────────────────────────
# 전역 싱글턴
# ─────────────────────────────────────────────────────────────────

_client: KiwoomClient | None = None


def get_client() -> KiwoomClient:
    """전역 KiwoomClient 싱글턴 반환"""
    global _client
    if _client is None:
        _client = KiwoomClient()
    return _client


# ─────────────────────────────────────────────────────────────────
# 단독 실행 테스트
# ─────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    client = KiwoomClient()

    print("\n[1] 로그인 / 토큰 발급")
    ok = client.login()
    print(f"    → {'성공' if ok else '실패 (APP_KEY 미설정 확인)'}")

    TEST_CODE = settings.WATCH_LIST[0] if settings.WATCH_LIST else "005930"

    print(f"\n[2] 현재가 조회 — {TEST_CODE}")
    price = client.get_price(TEST_CODE)
    print(f"    → {price}")

    print(f"\n[3] 일봉 OHLCV (5일) — {TEST_CODE}")
    bars = client.get_daily_ohlcv(TEST_CODE, count=5)
    for b in bars:
        print(f"    {b.date}: O={b.open:,} H={b.high:,} L={b.low:,} C={b.close:,} V={b.volume:,}")

    print("\n[4] 잔고 조회")
    bal = client.get_balance()
    print(f"    예수금={bal.cash:,}원  총평가={bal.total_eval:,}원  손익={bal.total_pnl:+,}원")
    for h in bal.holdings:
        print(f"    {h['code']} {h['name']} — {h['qty']}주 @{h['avg_price']:,} 평가손익={h['pnl_pct']:+.2f}%")

    print("\n[5] 미체결 주문 조회")
    unfilled = client.get_unfilled_orders()
    print(f"    미체결 {len(unfilled)}건")
    for o in unfilled:
        print(f"    {o.order_no} {o.code} {o.action} 잔여{o.remaining_qty}주")
