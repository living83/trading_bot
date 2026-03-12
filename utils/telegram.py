"""
telegram.py — 텔레그램 알림 유틸리티
- 비동기(requests) 방식으로 Bot API 호출
- 전송 실패 시 로그만 남기고 예외는 삼킴 (거래 흐름 방해 방지)
"""

import requests
from datetime import datetime

from config.settings import settings
from utils.logger import get_logger

log = get_logger("telegram")

_BASE_URL = "https://api.telegram.org/bot{token}/sendMessage"


def _send(text: str, parse_mode: str = "HTML") -> bool:
    """텔레그램 메시지 전송 (내부 공통 함수)"""
    if not settings.TELEGRAM_TOKEN or not settings.TELEGRAM_CHAT_ID:
        log.debug("텔레그램 미설정 — 메시지 생략: %s", text[:50])
        return False
    try:
        url = _BASE_URL.format(token=settings.TELEGRAM_TOKEN)
        resp = requests.post(
            url,
            json={
                "chat_id": settings.TELEGRAM_CHAT_ID,
                "text": text,
                "parse_mode": parse_mode,
            },
            timeout=5,
        )
        resp.raise_for_status()
        return True
    except Exception as exc:
        log.error("텔레그램 전송 실패: %s", exc)
        return False


# ─────────────────────────────────────────────────────────────────
# 공개 API
# ─────────────────────────────────────────────────────────────────

def notify_start(mode: str = "모의") -> None:
    """장 시작 알림"""
    msg = (
        f"🟢 <b>자동매매 시작</b>\n"
        f"⏰ {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n"
        f"🏷 모드: <b>{mode}</b>\n"
        f"📋 감시 종목: {', '.join(settings.WATCH_LIST)}"
    )
    _send(msg)


def notify_order(code: str, name: str, action: str, qty: int, price: int, reason: str = "") -> None:
    """주문 체결 알림 (매수/매도)"""
    emoji = "🔴" if action == "매도" else "🔵"
    msg = (
        f"{emoji} <b>{action} 체결</b>\n"
        f"📌 종목: {name}({code})\n"
        f"💰 가격: {price:,}원 × {qty}주\n"
        f"💵 금액: {price * qty:,}원"
    )
    if reason:
        msg += f"\n📝 사유: {reason}"
    _send(msg)


def notify_risk(code: str, name: str, pnl_pct: float, action: str) -> None:
    """리스크 발동 알림"""
    emoji = "⚠️" if pnl_pct < 0 else "✅"
    msg = (
        f"{emoji} <b>리스크 감시 발동</b>\n"
        f"📌 종목: {name}({code})\n"
        f"📉 손익률: {pnl_pct:+.2f}%\n"
        f"🔄 조치: {action}"
    )
    _send(msg)


def notify_error(error_msg: str, critical: bool = False) -> None:
    """에러 알림 — critical=True이면 긴급 중지 표기"""
    emoji = "🚨" if critical else "❗"
    msg = (
        f"{emoji} <b>{'[긴급] ' if critical else ''}오류 발생</b>\n"
        f"⏰ {datetime.now().strftime('%H:%M:%S')}\n"
        f"<code>{error_msg[:300]}</code>"
    )
    _send(msg)


def notify_daily_report(report: dict) -> None:
    """일일 정산 리포트 알림"""
    pnl_emoji = "📈" if report.get("total_pnl", 0) >= 0 else "📉"
    msg = (
        f"📊 <b>일일 정산 리포트</b>\n"
        f"📅 {report.get('date', '')}\n"
        f"━━━━━━━━━━━━━━━━━━\n"
        f"{pnl_emoji} 실현 손익: <b>{report.get('total_pnl', 0):+,.0f}원</b>\n"
        f"📐 수익률: {report.get('pnl_pct', 0):+.2f}%\n"
        f"🔄 총 거래: {report.get('trade_count', 0)}회\n"
        f"💼 잔고: {report.get('balance', 0):,.0f}원"
    )
    _send(msg)


def notify_stop(reason: str) -> None:
    """자동매매 중지 알림"""
    msg = (
        f"🛑 <b>자동매매 중지</b>\n"
        f"⏰ {datetime.now().strftime('%H:%M:%S')}\n"
        f"📝 사유: {reason}"
    )
    _send(msg)
