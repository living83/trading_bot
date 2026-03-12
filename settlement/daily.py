"""
daily.py — 일일 정산 및 리포트
장 종료(15:30) 후 당일 매매 내역을 집계하고
텔레그램 + CSV 파일로 저장합니다.
"""

from __future__ import annotations

import csv
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path

from config.settings import settings
from utils.logger import get_logger
import utils.telegram as tg

log = get_logger("settlement")

REPORT_DIR = settings.LOG_DIR / "daily_reports"



@dataclass
class TradeRecord:
    """개별 주문 기록"""
    time: str
    code: str
    name: str
    action: str        # 매수 / 매도
    qty: int
    price: int
    amount: int        # qty * price
    reason: str = ""


class DailySettlement:
    """당일 매매 내역 집계 및 리포트"""

    def __init__(self):
        self._trades: list[TradeRecord] = []
        self._start_balance: int = 0

    def set_start_balance(self, balance: int) -> None:
        self._start_balance = balance

    def record_trade(
        self,
        code: str,
        name: str,
        action: str,
        qty: int,
        price: int,
        reason: str = "",
    ) -> None:
        """주문 기록 추가 (Executor에서 호출)"""
        self._trades.append(
            TradeRecord(
                time=datetime.now().strftime("%H:%M:%S"),
                code=code,
                name=name,
                action=action,
                qty=qty,
                price=price,
                amount=qty * price,
                reason=reason,
            )
        )

    def run(self, final_balance: dict) -> dict:
        """
        정산 실행 — 텔레그램 보고 + CSV 저장
        Args:
            final_balance: DataCollector.get_balance() 반환값
        Returns:
            report dict
        """
        today = datetime.now().strftime("%Y-%m-%d")
        cash = final_balance.get("cash", 0)
        holdings_val = sum(
            h["current_price"] * h["qty"]
            for h in final_balance.get("holdings", [])
        )
        total_val = cash + holdings_val

        # 실현 손익 계산 (매수 금액 합계 vs 매도 금액 합계)
        buy_total  = sum(t.amount for t in self._trades if t.action == "매수")
        sell_total = sum(t.amount for t in self._trades if t.action == "매도")
        realized_pnl = sell_total - buy_total

        pnl_pct = (
            (total_val - self._start_balance) / self._start_balance * 100
            if self._start_balance > 0 else 0.0
        )

        report = {
            "date": today,
            "total_pnl": realized_pnl,
            "pnl_pct": round(pnl_pct, 2),
            "trade_count": len(self._trades),
            "balance": total_val,
            "buy_total": buy_total,
            "sell_total": sell_total,
        }

        log.info(
            "일일 정산 완료 | 손익=%+.0f원(%.2f%%) | 거래=%d건",
            realized_pnl, pnl_pct, len(self._trades),
        )

        # 텔레그램 발송
        tg.notify_daily_report(report)

        # CSV 저장
        self._save_csv(today)

        # 다음 날을 위해 초기화
        self._trades.clear()
        self._start_balance = 0

        return report

    # ─────────────────────────────────────────
    # 내부
    # ─────────────────────────────────────────

    def _save_csv(self, date_str: str) -> None:
        """당일 매매 기록을 CSV로 저장"""
        REPORT_DIR.mkdir(parents=True, exist_ok=True)
        filepath = REPORT_DIR / f"trades_{date_str}.csv"

        with open(filepath, "w", newline="", encoding="utf-8-sig") as f:
            writer = csv.writer(f)
            writer.writerow(["시간", "종목코드", "종목명", "구분", "수량", "가격", "금액", "사유"])
            for t in self._trades:
                writer.writerow([
                    t.time, t.code, t.name, t.action,
                    t.qty, t.price, t.amount, t.reason,
                ])

        log.info("매매 기록 저장 완료: %s", filepath)
