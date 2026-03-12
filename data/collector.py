"""
collector.py — 키움증권 API 시세 수집기
키움 Open API+는 PyQt5 이벤트 루프 기반 COM 객체입니다.
Orchestrator의 QApplication 컨텍스트 안에서 동작합니다.

주요 기능:
  - 현재가 조회 (opt10001)
  - 분봉 데이터 조회 (opt10080)
  - 계좌 잔고 조회 (opw00018)
  - 장전 종목 데이터 일괄 수집
"""

from __future__ import annotations

import time
from collections import defaultdict
from datetime import datetime
from typing import TYPE_CHECKING

from utils.logger import get_logger

if TYPE_CHECKING:
    from kiwoom import Kiwoom  # 런타임에는 실제 키움 객체

log = get_logger("collector")


class DataCollector:
    """키움 API를 통한 시세 / 잔고 데이터 수집"""

    def __init__(self, kiwoom: "Kiwoom"):
        self.kw = kiwoom
        # 종목코드 → {"price", "volume", "minutely": [close, ...]}
        self._cache: dict[str, dict] = defaultdict(dict)

    # ─────────────────────────────────────────
    # 공개 API
    # ─────────────────────────────────────────

    def pre_market_load(self, codes: list[str]) -> None:
        """장전(08:50) 종목별 분봉 데이터 일괄 수집"""
        log.info("장전 데이터 수집 시작 — %d개 종목", len(codes))
        for code in codes:
            try:
                self._fetch_minute_candles(code, count=60)  # 60분봉
                time.sleep(0.3)  # API 호출 제한 준수 (초당 5회)
            except Exception as exc:
                log.error("[%s] 장전 데이터 수집 실패: %s", code, exc)
        log.info("장전 데이터 수집 완료")

    def get_current_price(self, code: str) -> int:
        """현재가 반환 (opt10001 트랜잭션)"""
        try:
            price = self._fetch_current_price(code)
            self._cache[code]["price"] = price
            return price
        except Exception as exc:
            log.error("[%s] 현재가 조회 실패: %s", code, exc)
            return self._cache[code].get("price", 0)

    def get_minute_closes(self, code: str) -> list[float]:
        """분봉 종가 리스트 반환 (최신 → 과거 순)"""
        return self._cache[code].get("minutely", [])

    def get_balance(self) -> dict:
        """계좌 잔고 조회 (opw00018)
        반환: {"cash": int, "holdings": [{"code", "name", "qty", "buy_price", "current_price", "pnl_pct"}]}
        """
        try:
            return self._fetch_balance()
        except Exception as exc:
            log.error("잔고 조회 실패: %s", exc)
            return {"cash": 0, "holdings": []}

    def refresh_all(self, codes: list[str]) -> None:
        """1분 사이클: 감시 종목 전체 현재가 갱신"""
        for code in codes:
            self.get_current_price(code)
            try:
                self._fetch_minute_candles(code, count=30)
                time.sleep(0.2)
            except Exception as exc:
                log.warning("[%s] 분봉 갱신 실패: %s", code, exc)

    # ─────────────────────────────────────────
    # 내부 구현 (키움 API 호출)
    # ─────────────────────────────────────────

    def _fetch_current_price(self, code: str) -> int:
        """opt10001: 주식기본정보요청"""
        self.kw.SetInputValue("종목코드", code)
        self.kw.CommRqData("주식기본정보요청", "opt10001", 0, "0101")
        # 키움 API는 이벤트 기반 — Orchestrator가 QApplication.processEvents()로 처리
        self.kw.waitfor_event(timeout=3)
        raw = self.kw.GetCommData("주식기본정보요청", "opt10001", 0, "현재가")
        return abs(int(raw.strip()))

    def _fetch_minute_candles(self, code: str, count: int = 30) -> list[float]:
        """opt10080: 주식분봉차트조회요청"""
        self.kw.SetInputValue("종목코드", code)
        self.kw.SetInputValue("틱범위", "1")          # 1분봉
        self.kw.SetInputValue("수정주가구분", "1")
        self.kw.CommRqData("주식분봉차트조회요청", "opt10080", 0, "0101")
        self.kw.waitfor_event(timeout=5)

        closes = []
        for i in range(count):
            try:
                raw = self.kw.GetCommData(
                    "주식분봉차트조회요청", "opt10080", i, "현재가"
                )
                closes.append(abs(float(raw.strip())))
            except Exception:
                break

        self._cache[code]["minutely"] = closes
        return closes

    def _fetch_balance(self) -> dict:
        """opw00018: 계좌평가잔고내역요청"""
        from config.settings import settings

        self.kw.SetInputValue("계좌번호", settings.ACCOUNT_NUMBER)
        self.kw.SetInputValue("비밀번호", settings.ACCOUNT_PWD)
        self.kw.SetInputValue("비밀번호입력매체구분", "00")
        self.kw.SetInputValue("조회구분", "1")
        self.kw.CommRqData("계좌평가잔고내역요청", "opw00018", 0, "0101")
        self.kw.waitfor_event(timeout=5)

        # 예수금
        cash_raw = self.kw.GetCommData("계좌평가잔고내역요청", "opw00018", 0, "예수금")
        cash = abs(int(cash_raw.strip())) if cash_raw.strip() else 0

        holdings = []
        cnt = self.kw.GetRepeatCnt("opw00018", "계좌평가잔고내역요청")
        for i in range(cnt):
            def _get(field: str) -> str:
                return self.kw.GetCommData(
                    "계좌평가잔고내역요청", "opw00018", i, field
                ).strip()

            code = _get("종목번호").replace("A", "")
            name = _get("종목명")
            qty = int(_get("보유수량") or "0")
            buy_price = abs(int(_get("매입가") or "0"))
            cur_price = abs(int(_get("현재가") or "0"))
            pnl_pct = (
                (cur_price - buy_price) / buy_price * 100 if buy_price else 0.0
            )
            holdings.append(
                {
                    "code": code,
                    "name": name,
                    "qty": qty,
                    "buy_price": buy_price,
                    "current_price": cur_price,
                    "pnl_pct": round(pnl_pct, 2),
                }
            )

        log.debug(
            "잔고 조회 완료 — 예수금=%s원, 보유종목=%d개",
            f"{cash:,}",
            len(holdings),
        )
        return {"cash": cash, "holdings": holdings}
