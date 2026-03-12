"""
data_agent.py — 시세 수집 에이전트
키움 API로 데이터를 수집하고 Redis에 저장합니다.
타 에이전트(strategy_agent, risk_agent 등)는 Redis에서 데이터를 읽습니다.

Redis 키 설계:
  stock:{code}:price          → 현재가 (int)
  stock:{code}:volume         → 실시간 거래량 (int)
  stock:{code}:prev_high      → 전일 고가 (int)
  stock:{code}:prev_avg_vol   → 전일 평균 거래량 20일 (int)
  stock:{code}:minute_closes  → 분봉 종가 JSON 리스트 (최신→과거)
  stock:{code}:updated_at     → 마지막 갱신 시각

수집 항목:
  [장전]  전일 고가, 전일 평균 거래량 (돌파 기준선 / 거짓 돌파 필터)
  [장중]  실시간 현재가, 실시간 거래량, 분봉 종가
"""

from __future__ import annotations

import json
import time
from datetime import datetime
from typing import TYPE_CHECKING

import redis

from config.settings import settings
from utils.logger import get_logger

if TYPE_CHECKING:
    from kiwoom import Kiwoom

log = get_logger("data_agent")

# ─────────────────────────────────────────────────────────────────
# Redis 연결
# ─────────────────────────────────────────────────────────────────
_REDIS_HOST = "localhost"
_REDIS_PORT = 6379
_REDIS_DB   = 0
_TTL_SEC    = 60 * 60 * 10  # 10시간 (당일 유효)


def _get_redis() -> redis.Redis:
    """Redis 클라이언트를 반환합니다 (연결 실패 시 예외)."""
    client = redis.Redis(
        host=_REDIS_HOST,
        port=_REDIS_PORT,
        db=_REDIS_DB,
        decode_responses=True,
        socket_connect_timeout=3,
    )
    client.ping()   # 연결 확인
    return client


# ─────────────────────────────────────────────────────────────────
# Redis 키 헬퍼
# ─────────────────────────────────────────────────────────────────

class _Keys:
    @staticmethod
    def price(code: str)       -> str: return f"stock:{code}:price"
    @staticmethod
    def volume(code: str)      -> str: return f"stock:{code}:volume"
    @staticmethod
    def prev_high(code: str)   -> str: return f"stock:{code}:prev_high"
    @staticmethod
    def prev_avg_vol(code: str)-> str: return f"stock:{code}:prev_avg_vol"
    @staticmethod
    def minute_closes(code: str)->str: return f"stock:{code}:minute_closes"
    @staticmethod
    def updated_at(code: str)  -> str: return f"stock:{code}:updated_at"


K = _Keys()


# ─────────────────────────────────────────────────────────────────
# DataAgent
# ─────────────────────────────────────────────────────────────────

class DataAgent:
    """
    키움 API 시세 수집 → Redis 저장 에이전트.
    Orchestrator에서 생성하여 pre_market_load() / refresh() 를 호출합니다.
    """

    def __init__(self, kiwoom: "Kiwoom"):
        self.kw = kiwoom
        self._redis: redis.Redis | None = None
        self._connect_redis()

    # ── 공개 API ──────────────────────────────────────────────────

    def pre_market_load(self, codes: list[str]) -> None:
        """
        [08:50 호출] 장전 기준 데이터 수집
          - 전일 고가 (돌파 기준선)
          - 전일 평균 거래량 20일 (거짓 돌파 필터)
          - 분봉 초기 데이터 60개
        """
        log.info("▶ 장전 데이터 수집 시작 (%d개 종목)", len(codes))
        for code in codes:
            try:
                self._load_daily_stats(code)
                time.sleep(0.35)   # TR 호출 제한 준수 (초당 5회)
                self._load_minute_closes(code, count=60)
                time.sleep(0.35)
            except Exception as exc:
                log.error("[%s] 장전 수집 실패: %s", code, exc)
        log.info("▶ 장전 데이터 수집 완료")

    def refresh(self, codes: list[str]) -> None:
        """
        [매 1분 사이클 호출] 실시간 현재가 / 거래량 / 분봉 갱신
        """
        ts = datetime.now().strftime("%H:%M:%S")
        for code in codes:
            try:
                price, volume = self._fetch_realtime(code)
                self._load_minute_closes(code, count=30)
                self._set(K.price(code),     str(price))
                self._set(K.volume(code),    str(volume))
                self._set(K.updated_at(code), ts)
                log.debug("[%s] 갱신 완료 — 현재가=%d 거래량=%d", code, price, volume)
                time.sleep(0.2)
            except Exception as exc:
                log.warning("[%s] 실시간 갱신 실패: %s", code, exc)

    # ── 데이터 읽기 (타 에이전트용 공개 메서드) ──────────────────

    @classmethod
    def read_price(cls, code: str, r: redis.Redis) -> int:
        """Redis에서 현재가 읽기"""
        val = r.get(K.price(code))
        return int(val) if val else 0

    @classmethod
    def read_volume(cls, code: str, r: redis.Redis) -> int:
        """Redis에서 실시간 거래량 읽기"""
        val = r.get(K.volume(code))
        return int(val) if val else 0

    @classmethod
    def read_prev_high(cls, code: str, r: redis.Redis) -> int:
        """Redis에서 전일 고가 읽기"""
        val = r.get(K.prev_high(code))
        return int(val) if val else 0

    @classmethod
    def read_prev_avg_vol(cls, code: str, r: redis.Redis) -> int:
        """Redis에서 전일 평균 거래량(20일) 읽기"""
        val = r.get(K.prev_avg_vol(code))
        return int(val) if val else 0

    @classmethod
    def read_minute_closes(cls, code: str, r: redis.Redis) -> list[float]:
        """Redis에서 분봉 종가 리스트 읽기"""
        raw = r.get(K.minute_closes(code))
        if not raw:
            return []
        try:
            return json.loads(raw)
        except Exception:
            return []

    def get_redis(self) -> redis.Redis | None:
        """타 에이전트에 Redis 클라이언트 공유"""
        return self._redis

    # ── Kiwoom API 내부 구현 ──────────────────────────────────────

    def _load_daily_stats(self, code: str) -> None:
        """
        opt10081 (주식일봉차트조회) 로 전일 고가 + 20일 평균 거래량 수집
        closes[0]  = 당일 (또는 최신 완성 봉)
        closes[1]  = 전일  ← 전일 고가 기준
        closes[1:21] = 20일치 거래량 평균
        """
        self.kw.SetInputValue("종목코드", code)
        self.kw.SetInputValue("기준일자", datetime.now().strftime("%Y%m%d"))
        self.kw.SetInputValue("수정주가구분", "1")
        self.kw.CommRqData("주식일봉차트조회요청", "opt10081", 0, "0102")
        self.kw.waitfor_event(timeout=5)

        # 전일 고가 (index=1)
        raw_high = self.kw.GetCommData(
            "주식일봉차트조회요청", "opt10081", 1, "고가"
        )
        prev_high = abs(int(raw_high.strip())) if raw_high.strip() else 0

        # 20일 거래량 평균 (index 1~20)
        volumes = []
        for i in range(1, 21):
            raw_vol = self.kw.GetCommData(
                "주식일봉차트조회요청", "opt10081", i, "거래량"
            )
            if raw_vol.strip():
                volumes.append(abs(int(raw_vol.strip())))

        avg_vol = int(sum(volumes) / len(volumes)) if volumes else 0

        # Redis 저장
        self._set(K.prev_high(code),    str(prev_high))
        self._set(K.prev_avg_vol(code), str(avg_vol))

        log.info(
            "[%s] 전일고가=%d  20일평균거래량=%d",
            code, prev_high, avg_vol,
        )

    def _fetch_realtime(self, code: str) -> tuple[int, int]:
        """
        opt10001 (주식기본정보요청) 로 현재가 + 누적 거래량 조회
        Returns:
            (현재가, 거래량)
        """
        self.kw.SetInputValue("종목코드", code)
        self.kw.CommRqData("주식기본정보요청", "opt10001", 0, "0101")
        self.kw.waitfor_event(timeout=3)

        raw_price = self.kw.GetCommData(
            "주식기본정보요청", "opt10001", 0, "현재가"
        )
        raw_vol = self.kw.GetCommData(
            "주식기본정보요청", "opt10001", 0, "거래량"
        )

        price  = abs(int(raw_price.strip())) if raw_price.strip() else 0
        volume = abs(int(raw_vol.strip()))   if raw_vol.strip()   else 0
        return price, volume

    def _load_minute_closes(self, code: str, count: int = 30) -> None:
        """
        opt10080 (주식분봉차트조회) 로 분봉 종가 리스트 수집 후 Redis 저장
        """
        self.kw.SetInputValue("종목코드", code)
        self.kw.SetInputValue("틱범위", "1")          # 1분봉
        self.kw.SetInputValue("수정주가구분", "1")
        self.kw.CommRqData("주식분봉차트조회요청", "opt10080", 0, "0103")
        self.kw.waitfor_event(timeout=5)

        closes = []
        for i in range(count):
            raw = self.kw.GetCommData(
                "주식분봉차트조회요청", "opt10080", i, "현재가"
            )
            if not raw.strip():
                break
            closes.append(abs(float(raw.strip())))

        if closes:
            self._set(K.minute_closes(code), json.dumps(closes))

    # ── Redis 유틸 ────────────────────────────────────────────────

    def _connect_redis(self) -> None:
        try:
            self._redis = _get_redis()
            log.info("Redis 연결 성공 (%s:%d)", _REDIS_HOST, _REDIS_PORT)
        except Exception as exc:
            log.error("Redis 연결 실패 — 데이터 공유 불가: %s", exc)
            self._redis = None

    def _set(self, key: str, value: str) -> None:
        """Redis에 값 저장 (TTL 포함). Redis 없으면 무시."""
        if self._redis is None:
            return
        try:
            self._redis.setex(key, _TTL_SEC, value)
        except Exception as exc:
            log.warning("Redis 저장 실패 [%s]: %s", key, exc)


# ─────────────────────────────────────────────────────────────────
# 단독 실행 테스트 (python data_agent.py)
# ─────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    import sys
    from PyQt5.QtWidgets import QApplication
    from kiwoom import Kiwoom

    app = QApplication(sys.argv)
    kw  = Kiwoom()
    kw.login()

    agent = DataAgent(kw)
    codes = settings.WATCH_LIST

    print("\n[1] 장전 데이터 수집")
    agent.pre_market_load(codes)

    print("\n[2] 실시간 데이터 갱신")
    agent.refresh(codes)

    r = agent.get_redis()
    if r:
        for code in codes:
            print(
                f"  {code} | 현재가={DataAgent.read_price(code, r):,} "
                f"| 전일고가={DataAgent.read_prev_high(code, r):,} "
                f"| 전일평균거래량={DataAgent.read_prev_avg_vol(code, r):,} "
                f"| 거래량={DataAgent.read_volume(code, r):,}"
            )

    sys.exit(0)
