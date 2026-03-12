"""
executor.py — 키움증권 주문 실행기
키움 Open API+ SendOrder() 호출을 래핑합니다.

주문 유형 코드:
  1: 신규매수  2: 신규매도  3: 매수취소  4: 매도취소
  5: 매수정정  6: 매도정정

거래구분:
  "03" = 시장가  "00" = 지정가
"""

from __future__ import annotations

import time
from typing import TYPE_CHECKING

from config.settings import settings
from utils.logger import get_logger
import utils.telegram as tg

if TYPE_CHECKING:
    from kiwoom import Kiwoom

log = get_logger("executor")

# 키움 주문 타입
_BUY  = 1
_SELL = 2

# 종목코드→종목명 간단 캐시
_name_cache: dict[str, str] = {}


class OrderExecutor:
    """키움 API를 통한 주문 실행"""

    def __init__(self, kiwoom: "Kiwoom"):
        self.kw = kiwoom
        self._order_no_buf: str = ""   # 직전 주문번호

    # ─────────────────────────────────────────
    # 공개 API
    # ─────────────────────────────────────────

    def buy(self, code: str, price: int, amount: int) -> bool:
        """
        시장가 매수 실행.
        Args:
            code: 종목코드
            price: 현재가 (수량 계산용)
            amount: 매수 금액 (원)
        Returns:
            True=주문 성공, False=실패
        """
        if price <= 0:
            log.error("[%s] 매수 실패: 현재가 0", code)
            return False

        qty = amount // price
        if qty <= 0:
            log.warning("[%s] 매수 수량 0 — (금액=%d, 현재가=%d)", code, amount, price)
            return False

        return self._send_order(
            req_name="주식매수",
            code=code,
            order_type=_BUY,
            qty=qty,
            price=0,        # 시장가 → price=0
            hoga="03",      # 시장가
        )

    def sell(self, code: str, qty: int, reason: str = "") -> bool:
        """
        시장가 매도 실행.
        Args:
            code: 종목코드
            qty: 보유 수량 전량
            reason: 매도 사유 (로그/텔레그램용)
        """
        if qty <= 0:
            log.warning("[%s] 매도 수량 0 — 건너뜀", code)
            return False

        return self._send_order(
            req_name="주식매도",
            code=code,
            order_type=_SELL,
            qty=qty,
            price=0,
            hoga="03",
            reason=reason,
        )

    def sell_all(self, holdings: list[dict]) -> None:
        """보유 종목 전량 청산 (장 마감 시 호출)"""
        if not holdings:
            log.info("청산할 보유 종목 없음")
            return

        log.info("전량 청산 시작 — %d개 종목", len(holdings))
        for h in holdings:
            try:
                self.sell(h["code"], h["qty"], reason="장 마감 청산")
                time.sleep(0.3)
            except Exception as exc:
                log.error("[%s] 청산 실패: %s", h["code"], exc)
        log.info("전량 청산 완료")

    # ─────────────────────────────────────────
    # 내부 구현
    # ─────────────────────────────────────────

    def _send_order(
        self,
        req_name: str,
        code: str,
        order_type: int,
        qty: int,
        price: int,
        hoga: str,
        reason: str = "",
    ) -> bool:
        action = "매수" if order_type == _BUY else "매도"

        if settings.DRY_RUN:
            log.info(
                "[DRY_RUN] %s — 종목=%s, 수량=%d, 시장가, 사유=%s",
                action, code, qty, reason or "-",
            )
            return True

        try:
            ret = self.kw.SendOrder(
                req_name,
                "0101",                   # 화면번호
                settings.ACCOUNT_NUMBER,
                order_type,
                code,
                qty,
                price,
                hoga,
                "",                       # 원주문번호 (신규=공백)
            )

            if ret == 0:
                log.info(
                    "%s 주문 접수 — 종목=%s, 수량=%d, 사유=%s",
                    action, code, qty, reason or "-",
                )
                name = _name_cache.get(code, code)
                # 체결 알림은 전략엔진 레벨 현재가 사용 (근사치)
                tg.notify_order(code, name, action, qty, price, reason)
                return True
            else:
                log.error("%s 주문 실패 — 코드=%s ret=%d", action, code, ret)
                return False

        except Exception as exc:
            log.error("%s 주문 예외 — 종목=%s: %s", action, code, exc)
            return False
