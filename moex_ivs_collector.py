#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
moex_ivs_collector.py — сборщик EOD/live-данных с MOEX ISS для датасета DDPM-генератора IVS.
Схема полей: ddpm_ivs_dataset_spec.yaml (блоки tables, data_quality, calendar_reference).

Режимы работы:
  --mode eod   : исторические срезы по датам (история: SETTLEPRICE, VOLUME, NUMTRADES,
                 OPENPOSITION). bid/ask, IV и греки в истории ISS недоступны -> NaN;
                 IV пересчитывается собственным модулем в таблицу iv_snapshot (Black-76).
  --mode live  : текущий срез доски (bid/ask=BID/OFFER, теорцена прошлого клиринга
                 SETTLEPRICE_CLR, объём, OI) — запускать в фиксированное время
                 (18:30 мск, до вечернего клиринга 18:50-19:05) синхронно для опционов
                 и фьючерсов; фаза клиринга пишется в колонку snapshot_phase.

Примеры:
  python moex_ivs_collector.py --from 2025-06-02 --till 2025-06-30 --force
  python moex_ivs_collector.py --mode live --tables options,futures,iv
  python moex_ivs_collector.py --selftest          # офлайн-проверка без сети

Зависимости: pandas (обязательно), pyarrow (для parquet; иначе CSV), PyYAML (для конфига).
Сеть: не используется в selftest. Живые пути/колонки ISS с происхождением каждого —
в README (раздел «Подтверждённые эндпоинты ISS») и комментариях у констант путей ниже.
"""
from __future__ import annotations

import argparse
import bisect
import json
import logging
import math
import os
import random
import re
import ssl
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET  # SOAP Банка России (CBRClient)
from collections import deque
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

try:
    import yaml
except ImportError:  # конфиг необязателен: есть встроенные значения по умолчанию
    yaml = None

try:
    import requests  # keep-alive транспорт к ISS (Session); нет библиотеки — urllib-fallback
except ImportError:
    requests = None  # type: ignore[assignment]

try:
    import pandas as pd
except ImportError:
    sys.exit("Нужен pandas: pip install pandas")

try:
    import pyarrow  # noqa: F401
    HAS_PA = True
except ImportError:
    HAS_PA = False

log = logging.getLogger("moex_ivs")

ISS_BASE = "https://iss.moex.com/iss/"
# --- Политика доступа к ISS (анти-бан; детали — README «Надёжность и лимиты ISS») ---
# Официального числового лимита у MOEX нет: руководство разработчика ISS рекомендует
# паузы 0.5–1 с между запросами и кэширование ответов. На практике частота с одного IP
# ограничена: сначала HTTP 429/таймауты, при продолжении долбёжки — тихий троттлинг
# вплоть до блокировки IP. Поэтому: пейсинг, джиттер-бэкофф, Retry-After и
# circuit breaker (стоп прогона вместо часового долбления при бане).
MIN_INTERVAL_S = float(os.environ.get("MOEX_ISS_MIN_INTERVAL_S", "1.0"))  # пауза между запросами ISS, с
MAX_RETRIES = 5
CIRCUIT_FAILURES = int(os.environ.get("MOEX_ISS_CIRCUIT_FAILURES", "3"))  # провалов в окне breaker'а -> стоп
PAGE_LIMIT = int(os.environ.get("MOEX_ISS_PAGE_LIMIT", "100"))    # PAGESIZE пагинации ISS (докум. максимум — 100)
BLOCK_COOLDOWN_S = 900.0      # 15 мин — рекомендуемая пауза после сигналов троттлинга
RETRY_BASE_S = 1.0            # база экспоненциального бэкоффа (полный джиттер)
RETRY_CAP_S = 60.0            # потолок одной паузы бэкоффа без Retry-After
RETRY_AFTER_CAP_S = 900.0     # потолок уважаемого Retry-After (защита от битого заголовка)
USER_AGENT = "MOEX-IVS-Collector/2.1 (+https://github.com/vip-repetitor/moex_data_loader)"
PAGE_SIZE = 100               # стандартный шаг пагинации history-endpoint'ов
MSK = timezone(timedelta(hours=3), "MSK")   # фиксированный сдвиг МСК (без tzdata)

# ---------------------------------------------------------------------------
# Эндпоинты ISS. Происхождение (подробно — README, раздел 2):
# [П] подтверждён опубликованными зеркалами columns.json / боевыми коллекторами;
# [К] кандидат (паттерн рабочего пути), прямой проверки из песочницы не было.
# ---------------------------------------------------------------------------
# [П] история всей опционной доски за дату: history/engines/futures/markets/options/securities?date=
OPTIONS_HISTORY_PATH = "history/engines/futures/markets/options/securities"
# [П] история всех фьючерсов FORTS за дату
FUTURES_HISTORY_PATH = "history/engines/futures/markets/forts/securities"
# [П] справочник + marketdata опционов: engines/futures/markets/options/securities
#     iss.only=securities,marketdata; фильтр по активам — параметр assets=ASSETCODE
OPTIONS_BOARD_PATH = "engines/futures/markets/options/securities"
# [П] справочник + marketdata фьючерсов: тот же паттерн на рынке forts
FUTURES_BOARD_PATH = "engines/futures/markets/forts/securities"
# [П] справочник серий: statistics/engines/futures/markets/options/series?asset_code=
#     блок "series" (name, expiration_date, option_on_spot, is_traded, central_strike,
#     underlying_asset); параметр series_type=Q отфильтровывает квартальные серии [П]
SERIES_PATH = "statistics/engines/futures/markets/options/series"
# [П] история значений индекса без указания доски: history/engines/stock/markets/index/securities/<SECID>
INDEX_HISTORY_TMPL = "history/engines/stock/markets/index/securities/{secid}"
# [П] (верификация внешнего канала, docshub/ISS reference) доска опционов по активу:
# только ближайшие серии, без bid/offer, С открытым интересом
OPTBOARD_STATS_TMPL = "statistics/engines/futures/markets/options/assets/{asset}/optionboard"
# [П] MOEX Options Calculator API (публичный, OpenAPI; iss.moex.com/iss/apps/option-calc/v1/docs):
# любая серия, греки/IV/теорцена, без OI. Формы ответа — по модели OptionBoardRow
# сгенерированного Go-клиента (acidsailor/moexoptcalc).
OPTCALC_BASE = "apps/option-calc/v1"
# RVI — индекс волатильности (код индекса RVI, методика MOEX a6322; история свободно
# отдаётся через ISS — см. README). Первый путь — подтверждённый паттерн индексов [П]/[К для RVI],
# остальные — fallback-кандидаты [К].
RVI_PATHS = [
    "history/engines/stock/markets/index/securities/RVI",
    "history/engines/stock/markets/index/boards/SNDX/securities/RVI",
]

# ---------------------------------------------------------------- константы предметной области
# Буквы месяцев фьючерсов FORTS: F=янв ... Z=дек (пропущены I, O, S, T, W, Y во избежание путаницы).
FUT_MONTH_LETTERS = dict(F=1, G=2, H=3, J=4, K=5, M=6,
                         N=7, Q=8, U=9, V=10, X=11, Z=12)
FUT_YEAR_DIGITS = {d: 2020 + d for d in range(10)}   # '0'->2020 ... '9'->2029

# Кодирование опционов FORTS (официальная страница MOEX «Спецификации кодов
# срочных контрактов», moex.com/a214): буква месяца A..X кодирует И месяц, И сторону:
# A-L = CALL с янв по дек, M-X = PUT с янв по дек.
OPT_MONTH_LETTERS = {chr(c): (c - ord("A")) % 12 + 1 for c in range(ord("A"), ord("X") + 1)}
# Буква типа расчётов K в кратком коде: B = фьючерс/американский/маржируемый,
# C = спот (акция, валюта)/европейский/премиальный, A = фьючерс/американский/уплата премии.
OPT_SETTLE_LETTER = {
    "B": ("margined_futures", "american"),
    "C": ("premium", "european"),
    "A": ("margined_futures", "american"),  # на фьючерс; дисконтирование в IV не учитываем (см. README)
}
# Каноникализация ASSETCODE <-> префикса SECID для связей опцион<->фьючерс.
# Наблюдалось в боевом коде: ASSETCODE опционов на индекс РТС = "RTS" при SECID-префиксе "RI";
# фьючерсы CNY торгуются как CR*, золото — GD*, фьючерсы Сбербанка — SR*, Газпрома — GZ*.
ASSET_ALIASES = {"RTS": "RI", "CNY": "CR", "GOLD": "GD", "SBRF": "SR", "GAZR": "GZ"}


def canonical_asset(code: Any) -> str | None:
    """ASSETCODE/префикс -> канонический префикс SECID (для джойнов опционов и фьючерсов)."""
    if code is None or (isinstance(code, float) and pd.isna(code)):
        return None
    s = str(code).strip()
    if not s:
        return None
    return ASSET_ALIASES.get(s.upper(), s)


FUT_RE = re.compile(r"^([A-Za-z]+?)([FGHJKMNQUVXZ])(\d)$")
FUT_RE_NO_MONTH = re.compile(r"^([A-Za-z]+?)(\d)$")
# Процентные фьючерсы MOEX (официальная кодировка кодов срочных контрактов):
# KK<месяц><год> — фьючерс на индекс ключевой ставки KEYRATE;
# RF<месяц><год> — фьючерс на ИНДЕКС RUONIA;
# RR<месяц><год> — фьючерс на СРЕДНЮЮ ставку RUONIA (полный код RUON-<мм>.<гг>,
# напр. RRF6 = RUON-1.26). Именно RR, а не RUON, — префикс короткого SECID.
RATE_FUTURE_RE = re.compile(r"^(KK|RF|RUON|RR)([FGHJKMNQUVXZ])(\d)(?:_\d{4})?$")
RATE_FUTURE_FAMILY = {"KK": "keyrate", "RF": "ruonia_index", "RR": "ruonia_average", "RUON": "ruonia_average"}
RATE_FUTURE_UNDERLYING = {"keyrate": "KEYRATE", "ruonia_average": "RUON", "ruonia_index": "RUONIA"}
RATE_FUTURE_TYPE = {"keyrate": "keyrate_futures", "ruonia_average": "ruonia_average_futures",
                    "ruonia_index": "ruonia_index_futures"}
RATE_FUTURE_ORDER = {"keyrate": 0, "ruonia_average": 1, "ruonia_index": 2}
# Глубина истории семейств (верификация внешнего канала 31.12.2026):
# KK торгуется с 29.09.2026, RF — с 19.05.2026: на обучающий период истории не дают.
# RR (RUON) существует как минимум с 2024, но торги прерывались и возобновились 26.06.2025;
# точную последнюю дату перед разрывом подтвердить живым сканом ISS history по годам.
KEYRATE_LIVE_FROM = date(2026, 9, 29)
RUONIA_INDEX_LIVE_FROM = date(2026, 5, 19)
RUONIA_AVERAGE_RESUMED_DATE = date(2025, 6, 26)
# Краткий код опциона FORTS: {префикс}{страйк}[K]{буква месяца A-X}{год-цифра}[недельная A-E][_YYYY]
OPT_FORTS_RE = re.compile(r"^([A-Za-z]+?)(\d+(?:[.,]\d+)?)([ABC])?([A-X])(\d)([A-E])?(?:_(\d{4}))?$")
# «Длинный» код (SHORTNAME премиальных/маржируемых): {БА}{P|M}{DDMMYY}{C|P}{E|A}{страйк}
OPT_FULL_RE = re.compile(r"^([A-Za-z0-9.\-]+?)([PM])(\d{2})(\d{2})(\d{2})([CP])([AE])(\d+(?:[.,]\d+)?)$")
# Устаревший формат с пробелом: {код фьючерса} {страйк}[K]{буква месяца}, напр. «GZRH6 25000BL»
OPT_SPACED_RE = re.compile(r"^([A-Za-z][A-Za-z0-9.\-]*?)\s+(\d+(?:[.,]\d+)?)\s*([ABC])?([A-X])$")
# Легаси: {контракт}.{CALL|PUT}, напр. RI170500.CALL (страйк в хвосте не надёжен)
OPT_LEGACY_RE = re.compile(r"^([A-Za-z0-9\-]+)\.(CALL|PUT)$")
# Кандидат каркаса {БА}{YYMMDD}{C|P}{страйк} (Si250805CA5): НИ одним источником не подтверждён,
# оставлен последним фолбэком на случай исторических кодов; реальный формат — OPT_FORTS_RE выше.
OPT_UNVERIFIED_RE = re.compile(r"^([A-Za-z]+?)(\d{6})([CP])[A-Z]?(\d+(?:[.,]\d+)?)$")

# Политика контрактов — только фолбэк, когда нет ни буквы K в SECID, ни справочника серий.
# margined_futures — маржируемый американский на фьючерс (Black-76 без дисконтирования);
# premium — премиальный европейский на спот (Black с дисконтирование по ставке).
CONTRACT_POLICY = {
    "Si":   ("margined_futures", "american"),
    "RI":   ("margined_futures", "american"),
    "CR":   ("margined_futures", "american"),
    "BR":   ("margined_futures", "american"),
    "GD":   ("margined_futures", "american"),
    "SR":   ("margined_futures", "american"),
    "GZ":   ("margined_futures", "american"),
}
DEFAULT_POLICY = ("margined_futures", "american")

# Условия (conditioning) — базовые активы. Пути: [П] для IMOEX (рабочий код из публикаций без
# доски), остальные — [К] стандартный паттерн с доской. Переопределяется YAML (spot_sources).
SPOT_SOURCES: list[dict[str, Any]] = [
    # Индексы: основной кандидат — from/till (точечный день); ?date= на одиночной бумаге
    # дату не фильтрует и тянет историю с начала листинга (run#16: FORTS с 2022 года).
    {"ticker": "IMOEX", "paths": [
        "history/engines/stock/markets/index/securities/IMOEX?from={d}&till={d}",
        "history/engines/stock/markets/index/boards/SNDX/securities/IMOEX?from={d}&till={d}",
        "history/engines/stock/markets/index/securities/IMOEX?date={d}"]},
    {"ticker": "RTSI", "paths": [
        "history/engines/stock/markets/index/boards/RTSI/securities/RTSI?from={d}&till={d}",
        "history/engines/stock/markets/index/boards/SNDX/securities/RTSI?from={d}&till={d}",
        "history/engines/stock/markets/index/boards/RTSI/securities/RTSI?date={d}"]},
    # Валюты: CETS-доска мертва (run#14/#15: HTML/пусто), selt отдаёт 0 строк — USDRUBF/EURRUBF/CNYRUBF
    # по сути FORTS-фьючерсы: основной кандидат — FORTS from/till, затем FORTS ?date=, CETS — последний фолбэк.
    {"ticker": "USDRUBF", "paths": [
        "history/engines/futures/markets/forts/securities/USDRUBF?from={d}&till={d}",
        "history/engines/futures/markets/forts/securities/USDRUBF?date={d}",
        "history/engines/forex/markets/currencies/boards/CETS/securities/USDRUBF?from={d}&till={d}"]},
    {"ticker": "EURRUBF", "paths": [
        "history/engines/futures/markets/forts/securities/EURRUBF?from={d}&till={d}",
        "history/engines/futures/markets/forts/securities/EURRUBF?date={d}",
        "history/engines/forex/markets/currencies/boards/CETS/securities/EURRUBF?from={d}&till={d}"]},
    {"ticker": "CNYRUBF", "paths": [
        "history/engines/futures/markets/forts/securities/CNYRUBF?from={d}&till={d}",
        "history/engines/futures/markets/forts/securities/CNYRUBF?date={d}",
        "history/engines/forex/markets/currencies/boards/CETS/securities/CNYRUBF?from={d}&till={d}"]},
]

# Фильтры ликвидности из data_quality.filters (YAML-схема).
LIQUIDITY_DEFAULTS = {
    "min_num_trades": 1,
    "min_volume": 1,
    "min_open_interest": 0,
    "max_spread_frac": 0.5,          # спред к середине, доля
    "delta_min": 0.05,               # по модулю дельты, применяется только если дельта есть
    "delta_max": 0.95,
}
TENOR_DEFAULTS = {"near_drop_days": 7}   # серии с DTE <= порога помечаются is_near_expiry

# Клиринги срочного рынка (МСК): дневной 14:00–14:05, вечерний 18:50–19:05.
# Срез 18:30 — до вечернего клиринга: теорцена/IV ещё не пересчитаны вечерним клирингом.
DAY_CLEARING = ("14:00", "14:05")
EVE_CLEARING = ("18:50", "19:05")


def snapshot_phase(dt_msk: datetime) -> str:
    """Фаза относительно клирингов срочного рынка для live-среза (время МСК, naive или aware)."""
    t = dt_msk.strftime("%H:%M")
    if DAY_CLEARING[0] <= t < DAY_CLEARING[1]:
        return "day_clearing"
    if EVE_CLEARING[0] <= t < EVE_CLEARING[1]:
        return "evening_clearing"
    if t < "09:00":
        return "pre_open"
    if t < DAY_CLEARING[0]:
        return "morning_session"
    if t < EVE_CLEARING[0]:
        return "day_session_after_clearing"
    if t < "23:50":
        return "evening_session"
    return "night"


NUMERIC_OPTIONS = ["STRIKE", "best_bid", "best_ask", "last_price", "settle_price", "settle_price_day",
                   "wap_price", "trade_value", "central_strike",
                   "theor_price", "iv_exchange", "delta", "gamma", "vega", "theta",
                   "underlying_settle_price"]
NUMERIC_FUTURES = ["best_bid", "best_ask", "last_price", "settle_price", "settle_price_rub", "high_bid",
                   "low_offer", "swap_rate", "open", "high", "low", "close"]

OPTIONS_SCHEMA = [
    "trade_date", "secid", "shortname", "underlying_future", "underlying_asset",
    "callput", "strike", "expiration_date", "expiration_is_approx", "series_type",
    "contract_kind", "exercise_style",
    "best_bid", "best_ask", "last_price", "last_trade_time", "theor_price", "iv_exchange",
    "delta", "gamma", "vega", "theta", "num_trades", "volume_today", "open_positions",
    "settle_price", "settle_price_day", "wap_price", "trade_value", "central_strike",
    "underlying_type", "underlying_settle_price", "underlying_spot_ticker", "snapshot_time", "snapshot_basis",
    "snapshot_phase", "era", "is_halted", "is_liquid", "iv_mismatch_flag", "dte", "is_near_expiry",
    "has_trades", "oi_zero", "is_far_wing", "source",
]
FUTURES_SCHEMA = ["trade_date", "secid", "shortname", "best_bid", "best_ask", "last_price",
                  "settle_price", "settle_price_rub", "high_bid", "low_offer", "swap_rate",
                  "open", "high", "low", "close", "volume_today", "num_trades",
                  "open_positions", "expiration_date", "expiration_is_approx", "last_trade_date",
                  "is_quote_suspicious", "underlying_asset",
                  "snapshot_time", "snapshot_basis", "snapshot_phase", "era", "dte", "is_near_expiry",
                  "is_liquid", "has_trades", "oi_zero"]

# rates_implied — ОТДЕЛЬНАЯ таблица рыночных ожиданий из фьючерсов срочного рынка.
# Она НЕ является историей ставок и не подменяет реализованные rates ЦБ:
# цена фьючерса на дату t содержит только ожидание будущей ставки.
RATES_IMPLIED_SCHEMA = ["trade_date", "secid", "shortname", "instrument_type", "underlying_asset",
                        "short_code_prefix", "settle_price", "volume_today", "num_trades",
                        "open_positions", "expiration_date", "last_trade_date",
                        "implied_rate", "implied_ruonia_fwd_pct", "fwd_period_start", "fwd_period_end",
                        "days_between", "ruonia_fwd_rr_avg", "ruonia_fwd_diff_pp", "ruonia_fwd_crosscheck_flag",
                        "current_key_rate", "current_ruonia",
                        "spread_implied_vs_current", "days_to_expiration",
                        "next_meeting_date", "target_meeting_date", "dte_to_meeting",
                        "dte_to_next_meeting", "index_value", "prev_settle_price",
                        "index_change", "index_return_pct", "series_rank", "settle_change",
                        "implied_rate_change", "history_epoch", "is_liquid", "is_quote_suspicious",
                        "snapshot_time", "snapshot_basis", "snapshot_phase", "era", "source_path"]


# ---------------------------------------------------------------- ISS-клиент
class ISSBlockedError(RuntimeError):
    """ISS подряд несколько раз недоступен: похоже на троттлинг/бан IP — прогон прерывается.

    Поднимается circuit breaker'ом в ``ISSClient.get_json``, когда исчерпаны ретраи у
    CIRCUIT_FAILURES подряд идущих запросов. Смысл: не долбить биржу часами (это
    продлевает бан) и не сжигать таймауты, а честно остановиться и дать оператору
    повторить запуск позже (рекомендуемая пауза — BLOCK_COOLDOWN_S, 15 минут).
    ``main`` ловит это исключение и завершается с кодом 3.
    """


def _parse_retry_after(value: str | None) -> float | None:
    """Retry-After в секундах: число — напрямую, HTTP-дата — через разность с UTC-now.

    ``None`` — заголовка нет или он не распарсился (тогда работает джиттер-бэкофф).
    Значение ограничено RETRY_AFTER_CAP_S, чтобы битый/гигантский заголовок не
    усыплял прогон на часы.
    """
    if not value:
        return None
    value = value.strip()
    if value.isdigit():
        return min(float(value), RETRY_AFTER_CAP_S)
    try:
        from email.utils import parsedate_to_datetime
        dt = parsedate_to_datetime(value)
    except (TypeError, ValueError):
        return None
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return max(0.0, min((dt - datetime.now(timezone.utc)).total_seconds(), RETRY_AFTER_CAP_S))


@dataclass
class ISSClient:
    """Клиент MOEX ISS на stdlib urllib: пейсинг, ретраи с джиттером, circuit breaker.

    TLS: системный trust store или bundle из MOEX_ISS_CA (российский корень Минцифры —
    iss.moex.com подписан не публичным CA, см. README). Проверка сертификата включена.
    """
    base_url: str = ISS_BASE
    min_interval: float = MIN_INTERVAL_S
    timeout: int = 30
    retries: int = MAX_RETRIES
    ssl_context: Any = None        # напр. из MOEX_ISS_CA (российский корневой CA, см. README)
    circuit_failures: int = CIRCUIT_FAILURES  # провалов в окне исходов до останова прогона
    page_limit: int = PAGE_LIMIT              # limit пагинации ISS (PAGESIZE, строка limit= в запросе)
    _last_call: float = field(default=0.0, repr=False)
    _outcomes: Any = field(default_factory=lambda: deque(maxlen=10), repr=False, compare=False)  # окно breaker'а
    _session: Any = field(default=None, repr=False, compare=False)  # requests.Session (keep-alive)
    _verify: Any = field(default=True, repr=False, compare=False)   # verify для Session: SSLContext/путь/True

    def __post_init__(self) -> None:
        """iss.moex.com подписан Russian Trusted Root CA (Минцифры): без этого корня в trust store
        каждый запрос падает CERTIFICATE_VERIFY_FAILED. Если MOEX_ISS_CA задан и контекст явно не
        передан — строим его из bundle (системные корни + российский корень; проверка TLS включена)."""
        if self.ssl_context is None and os.environ.get("MOEX_ISS_CA"):
            try:
                self.ssl_context = ssl.create_default_context(cafile=os.environ["MOEX_ISS_CA"])
            except Exception as e:  # noqa: BLE001
                log.warning("MOEX_ISS_CA=%s не загрузился (%s) — иду с системным trust store", os.environ["MOEX_ISS_CA"], e)
                self.ssl_context = None
        # Keep-alive сессия: один TLS-хендшейк на прогон вместо сотен (urllib открывает
        # новое соединение на каждый запрос — лишняя нагрузка и на нас, и на биржу).
        # MOEX_ISS_NO_SESSION=1 — принудительный urllib-fallback.
        # ВНИМАНИЕ (регрессия run#13): requests/urllib3 не принимают SSLContext в verify —
        # туда идут только путь к CA-bundle или True; контекст без пути -> urllib-fallback.
        _ca_path = os.environ.get("MOEX_ISS_CA")
        if requests is not None and not os.environ.get("MOEX_ISS_NO_SESSION"):
            if self.ssl_context is not None and not _ca_path:
                log.warning("задан явный ssl_context без MOEX_ISS_CA: verify=SSLContext "
                            "неподдерживаем в requests — иду через urllib")
            else:
                try:
                    from requests.adapters import HTTPAdapter
                    sess = requests.Session()
                    adapter = HTTPAdapter(pool_connections=2, pool_maxsize=4, max_retries=0)
                    sess.mount("https://", adapter)
                    sess.mount("http://", adapter)
                    sess.headers.update({"User-Agent": USER_AGENT, "Accept": "application/json"})
                    self._session = sess
                    self._verify = _ca_path if _ca_path and Path(_ca_path).exists() else True
                except Exception as e:  # noqa: BLE001
                    log.warning("requests.Session не создался (%s) — иду через urllib", e)
                    self._session = None

        # Окно breaker'а обязано вмещать circuit_failures провалов: при maxlen=10 и
        # --circuit-failures > 10 защита была недостижима (аудит 2027-01-02).
        self._outcomes = deque(self._outcomes, maxlen=max(10, int(self.circuit_failures)))

    def _throttle(self) -> None:
        """Пейсинг: не чаще одного запроса в min_interval секунд (анти-бан)."""
        now = time.monotonic()
        wait = self.min_interval - (now - self._last_call)
        if wait > 0:
            time.sleep(wait)
        self._last_call = time.monotonic()

    @staticmethod
    def _backoff_wait(attempt: int, retry_after_s: float | None) -> float:
        """Пауза перед повтором: Retry-After уважаем дословно; иначе — полный джиттер.

        Джиттер (uniform в [0, min(cap, base·2^attempt)]) рассинхронизирует повторы:
        без него волна клиентов после троттлинга бьёт в ISS синхронно и снова ловит бан.
        """
        if retry_after_s is not None:
            return retry_after_s
        return random.uniform(0.0, min(RETRY_CAP_S, RETRY_BASE_S * (2 ** attempt)))

    def _breaker_tripped(self) -> bool:
        """Circuit breaker сработал: в скользящем окне последних исходов >= circuit_failures провалов.

        Окно, а не «подряд»: на деградировавшем канале редкие случайные успехи не должны
        сбрасывать защиту (run#12: таймауты пачками с редкими успехами — «подряд» не
        набиралось, и прогон долбил биржу до shell-таймаута).
        """
        return sum(1 for ok in self._outcomes if not ok) >= self.circuit_failures

    def _blocked_error(self, url: str, err: BaseException | None) -> ISSBlockedError:
        """Текст останова circuit breaker'а: вероятен троттлинг/бан IP, долбёжка вредна."""
        fails = sum(1 for ok in self._outcomes if not ok)
        tail = f" (последний: {url}: {err})" if err is not None else f" (перед: {url})"
        return ISSBlockedError(
            f"ISS: {fails} провалов в последних {len(self._outcomes)} запросах{tail}. "
            f"Похоже на троттлинг/бан IP: прогон прерван, повторите запуск "
            f"не раньше чем через {BLOCK_COOLDOWN_S / 60:.0f} мин.")

    def _note_success(self) -> None:
        """Успешный запрос фиксируется в окне breaker'а (старые провалы вытесняются)."""
        self._outcomes.append(True)

    def _note_failure(self, url: str, err: BaseException | None) -> None:
        """Фиксирует полный провал одного запроса (все ретраи исчерпаны) в окне исходов.

        После CIRCUIT_FAILURES провалов в окне из 10 последних запросов поднимает
        ISSBlockedError; дальнейшие запросы блокируются fail-fast в начале get_json.
        """
        self._outcomes.append(False)
        if self._breaker_tripped():
            raise self._blocked_error(url, err)

    def _fetch(self, url: str) -> tuple[int, Any, bytes]:
        """Один HTTP GET без ретраев и без разбора JSON.

        Транспорт: requests.Session (keep-alive, пул соединений) или urllib-fallback.
        Возвращает (status, headers, body); HTTP-статусы ошибками не бросает — политика
        ретраев, бэкоффа и circuit breaker'а живёт в get_json. Сетевые исключения
        (URLError/RequestException/Timeout) пробрасывает вызывающему.
        """
        if self._session is not None:
            # Таймаут кортежем (connect, read): мёртвый канал (ConnectTimeout пачками,
            # пробы runs 19/20) детектируется за ~5 с вместо 30 — breaker останавливает
            # прогон за минуты, а не за четверть часа долбёжки в таймаут.
            resp = self._session.get(url, timeout=(5, self.timeout), verify=self._verify)
            return resp.status_code, resp.headers, resp.content
        req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, "Accept": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=self.timeout, context=self.ssl_context) as resp:
                return resp.status, resp.headers, resp.read()
        except urllib.error.HTTPError as e:
            try:
                body = e.read()
            except Exception:  # noqa: BLE001 — тело ошибки не критично, важен статус
                body = b""
            return e.code, e.headers or {}, body

    def get_json(self, path: str, params: dict | None = None, retries: int | None = None, raw: bool = False) -> dict:
        """GET одного эндпоинта ISS с пейсингом, ретраями, джиттер-бэкоффом и circuit breaker'ом.

        Ответы 429/5xx и сетевые сбои повторяются до ``retries`` раз (пауза — Retry-After
        либо джиттер-бэкофф); прочие 4xx — сразу ошибка. Если подряд недоступны
        ``circuit_failures`` запросов, поднимается ISSBlockedError (похоже на бан IP).
        """
        retries = self.retries if retries is None else retries
        url = self.base_url + path.lstrip("/")
        if params:
            url += "?" + urllib.parse.urlencode(params)
        if not raw:
            # ISS без расширения отдаёт HTML вместо JSON: .json обязателен и ставится ПЕРЕД query string
            head, sep, qs = url.partition("?")
            if not head.endswith((".json", ".xml", ".csv")):
                url = head + ".json" + (sep + qs if sep else "")
        if self._breaker_tripped():
            raise self._blocked_error(url, None)   # fail-fast: breaker уже сработал, в сеть не ходим
        net_errors: tuple[type[BaseException], ...] = (urllib.error.URLError, TimeoutError, ConnectionError)
        if requests is not None:
            net_errors = net_errors + (requests.RequestException,)
        last_err: BaseException | None = None
        wait_s = 0.0
        for attempt in range(retries):
            self._throttle()
            try:
                status, headers, body = self._fetch(url)
            except net_errors as e:
                last_err = e
                wait_s = self._backoff_wait(attempt, None)
            else:
                if status == 429 or status >= 500:
                    # 429/5xx — ретраи с бэкоффом (Retry-After уважаем дословно)
                    last_err = RuntimeError(f"HTTP {status}")
                    wait_s = self._backoff_wait(attempt, _parse_retry_after(headers.get("Retry-After") if headers else None))
                elif status >= 400:
                    raise RuntimeError(f"ISS HTTP {status}: {url}")   # прочие 4xx — ошибка запроса, без ретраев
                else:
                    try:
                        payload = json.loads(body.decode("utf-8"))
                    except (ValueError, UnicodeDecodeError) as e:
                        last_err = e
                        wait_s = self._backoff_wait(attempt, None)
                    else:
                        self._note_success()
                        return payload
            if attempt < retries - 1:
                log.debug("ISS %s: попытка %d неудачна (%s), пауза %.0f c", path, attempt + 1, last_err, wait_s)
                time.sleep(wait_s)
        self._note_failure(url, last_err)   # может поднять ISSBlockedError (circuit breaker)
        raise RuntimeError(f"ISS недоступен после {retries} попыток: {url} ({last_err})")

    def get_paginated(self, path: str, params: dict | None = None,
                      prefer: list[str] | None = None, retries: int | None = None) -> dict[str, dict[str, Any]]:
        """Исторические эндпоинты отдают максимум 100 строк на страницу; склеиваем по cursor.

        Возвращает {имя_блока: {"columns": [...], "data": [[...], ...]}} (как в ответе ISS).
        """
        params = dict(params or {})
        params.setdefault("limit", self.page_limit)
        start = 0
        cols: list[str] | None = None
        rows: list[list] = []
        block_name: str | None = None
        pages = 0
        prev_first: list | None = None
        while True:
            params["start"] = start
            js = self.get_json(path, params, retries=retries)
            pages += 1
            if pages > 5000:
                log.warning("%s: лимит страниц пагинации, стоп на start=%d", path, start)
                break
            blocks = {k: v for k, v in js.items()
                      if isinstance(v, dict) and "columns" in v and isinstance(v.get("data"), list)}
            if prefer:
                ordered = [b for b in prefer if b in blocks] + [b for b in blocks if b not in prefer]
            else:
                ordered = list(blocks)
            if not ordered:
                return {}
            name = ordered[0]
            block = blocks[name]
            if block_name is None:
                block_name = name
            elif name != block_name:
                # блок с данными сменился между страницами — не склеиваем чужое
                log.warning("%s: блок данных сменился %s -> %s на start=%d, стоп", path, block_name, name, start)
                break
            bcols = block["columns"]
            if cols is None:
                cols = bcols
            elif bcols != cols:
                raise RuntimeError(f"Схема колонок изменилась между страницами: {path}")
            if block["data"] and prev_first is not None and block["data"][0] == prev_first:
                log.warning("%s: ISS повторяет первую строку страницы на start=%d (start игнорируется?), стоп", path, start)
                break
            if block["data"]:
                prev_first = block["data"][0]
            rows.extend(block["data"])
            if not block["data"]:
                break
            cursor = js.get(name + ".cursor", {})
            total = cursor.get("TOTAL")
            if total is not None and start + len(block["data"]) >= total:
                break
            if total is None and len(block["data"]) < self.page_limit:
                break           # курсора нет, а страница короткая — дальше пусто
            start += len(block["data"])
        assert block_name is not None  # ordered непуст — блок выбран на первой странице
        return {block_name: {"columns": cols or [], "data": rows}}

    def try_paths(self, paths: list[str], params: dict | None = None,
                  prefer: list[str] | None = None) -> tuple[str | None, dict]:
        """Пробует эндпоинты-кандидаты по порядку; логирует итог по каждому (честный перебор)."""
        for path in paths:
            try:
                js = self.get_json(path, params, retries=2)
            except ISSBlockedError:
                raise   # circuit breaker: не долбить дальше, прогон прерывается
            except Exception as e:  # noqa: BLE001 — перебор кандидатов по определению шумный
                log.info("endpoint %s: недоступен (%s)", path, e)
                continue
            if not isinstance(js, dict):
                log.info("endpoint %s: не-dict ответ (%s)", path, type(js).__name__)
                continue
            blocks = {k: v for k, v in js.items()
                      if isinstance(v, dict) and "columns" in v and v.get("data")}
            if blocks:
                log.info("endpoint %s: работает (блоки: %s)", path, ", ".join(blocks))
                return path, js
            log.info("endpoint %s: пустой ответ (нет блоков с данными)", path)
        return None, {}


# ---------------------------------------------------------------- парсеры кодов инструментов
def _is_leap(y: int) -> bool:
    """Високосный ли год y (григорианское правило) — для календарных расчётов экспираций."""
    return y % 4 == 0 and (y % 100 != 0 or y % 400 == 0)


def _month_last_day(y: int, m: int) -> int:
    """Последний календарный день месяца (y, m): таблица дней с учётом високосного февраля."""
    return [31, 29 if _is_leap(y) else 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31][m - 1]


def _nth_weekday(y: int, m: int, weekday: int, n: int) -> date:
    """n-й (1-based) день недели weekday (пн=0) месяца; n=5 при отсутствии — последний такой день."""
    first = date(y, m, 1)
    d = first + timedelta(days=(weekday - first.weekday()) % 7 + 7 * (n - 1))
    if d.month != m:
        d -= timedelta(days=7)
    return d


def _resolve_year(digit: int, ref: date, month: int) -> int:
    """Год по последней цифре года: ближайший год с этой цифрой, чья номинальная дата
    (середина месяца) не раньше чем ref-40д (недельные серии кодируются по месяцу четверга/среды,
    поэтому реальная экспирация может быть на несколько дней раньше номинального месяца)."""
    for y in range(ref.year - 2, ref.year + 4):
        if y % 10 == digit and date(y, month, 15) >= ref - timedelta(days=40):
            return y
    return ref.year


def _approx_expiry(year: int, month: int, settle_letter: str | None,
                   weekly_letter: str | None) -> str:
    """Номинальная экспирация по коду (ПРИБЛИЖЕНИЕ, справочник перекрывает):
    фьючерсные опционы — четверг (еженедельные — W-й четверг месяца по букве недели,
    остальные — третий четверг); премиальные на спот — среда аналогично."""
    weekday = 2 if settle_letter == "C" else 3        # среда=2, четверг=3
    if weekly_letter:
        n = ord(weekly_letter) - ord("A") + 1
        return _nth_weekday(year, month, weekday, n).isoformat()
    return _nth_weekday(year, month, weekday, 3).isoformat()


def parse_future_code(code: str, trade_date: str | date | None = None) -> tuple[str | None, str | None]:
    """Код фьючерса FORTS ('RIH6', 'SiZ4', 'GMKR6') -> (актив-префикс, экспирация ~конец месяца).

    Коды без буквы месяца (GMKR6 — вечные/иные циклы) дают экспирацию None; суффикс _YYYY
    (переименование после переиспользования кода, напр. SiH6_2016) отбрасывается.
    Приближение годится только для связки опцион-серия; точнее — LASTTRADEDATE справочника.
    """
    raw = str(code).strip().split("_")[0]
    ref = trade_date if isinstance(trade_date, date) else (
        date.fromisoformat(str(trade_date)) if trade_date else date.today())
    m = FUT_RE.match(raw)
    if m:
        asset, month_l, y = m.group(1), m.group(2), int(m.group(3))
        month = FUT_MONTH_LETTERS[month_l]
        year = _resolve_year(y, ref, month)
        return asset, f"{year:04d}-{month:02d}-{_month_last_day(year, month):02d}"
    m = FUT_RE_NO_MONTH.match(raw)
    if m:
        return m.group(1), None
    return None, None


def parse_option_code(code: str, trade_date: str | date | None = None) -> dict[str, Any]:
    """Код опциона -> underlying/callput/strike/expiration (где парсится) + подсказки типа.

    Приоритет форматов (реальный рынок — первым):
    1) «длинный» код SHORTNAME {БА}{P|M}{DDMMYY}{C|P}{E|A}{страйк} — точная экспирация;
    2) краткий код FORTS {префикс}{страйк}[K]{месяц A-X}{год}{недельная} — основной SECID;
    3) устаревший с пробелом {код фьючерса} {страйк}[K]{месяц};
    4) легаси {контракт}.{CALL|PUT}; 5) неподтверждённый кандидат каркаса (см. OPT_UNVERIFIED_RE).
    Справочник ISS (STRIKE/OPTIONTYPE/LASTTRADEDATE) всегда перекрывает результат парсера.
    """
    empty = {"underlying_asset": None, "callput": None, "strike": None, "expiration_date": None,
             "expiration_is_approx": True, "is_weekly": False, "weekly_letter": None,
             "settlement_letter": None, "contract_kind_hint": None, "exercise_style_hint": None,
             "code_format": "unknown"}
    raw = str(code).strip()
    if not raw:
        return empty
    ref = trade_date if isinstance(trade_date, date) else (
        date.fromisoformat(str(trade_date)) if trade_date else date.today())

    m = OPT_FULL_RE.match(raw)
    if m:
        asset, kind_l, dd, mm, yy, cp, ex, strike = m.groups()
        kind: str | None
        style: str | None
        kind, style = ("premium", "european") if kind_l == "P" else ("margined_futures",
                                                                      "american" if ex == "A" else "european")
        return {"underlying_asset": asset, "callput": "CALL" if cp == "C" else "PUT",
                "strike": float(strike.replace(",", ".")),
                "expiration_date": f"20{yy}-{mm}-{dd}", "expiration_is_approx": False,
                "is_weekly": False, "weekly_letter": None, "settlement_letter": None,
                "contract_kind_hint": kind, "exercise_style_hint": style, "code_format": "full"}

    m = OPT_FORTS_RE.match(raw)
    if m:
        prefix, strike_s, settle_l, month_l, ydig, week_l, _suffix = m.groups()
        month = OPT_MONTH_LETTERS[month_l]
        is_call = month_l <= "L"
        year = _resolve_year(int(ydig), ref, month)
        kind, style = OPT_SETTLE_LETTER.get(settle_l, (None, None)) if settle_l else (None, None)
        return {"underlying_asset": prefix, "callput": "CALL" if is_call else "PUT",
                "strike": float(strike_s.replace(",", ".")),
                "expiration_date": _approx_expiry(year, month, settle_l, week_l),
                "expiration_is_approx": True, "is_weekly": week_l is not None,
                "weekly_letter": week_l, "settlement_letter": settle_l,
                "contract_kind_hint": kind, "exercise_style_hint": style, "code_format": "forts_short"}

    m = OPT_SPACED_RE.match(raw)
    if m:
        base, strike_s, settle_l, month_l = m.groups()
        asset, _fut_exp = parse_future_code(base, ref)
        month = OPT_MONTH_LETTERS[month_l]
        # год — из кода базового фьючерса, если там есть цифра года; иначе по месяцу и trade_date
        ydig = re.search(r"(\d)$", base)
        year = _resolve_year(int(ydig.group(1)), ref, month) if ydig else _resolve_year(0, ref, month)
        kind, style = OPT_SETTLE_LETTER.get(settle_l, (None, None)) if settle_l else (None, None)
        lead = re.match(r"^[A-Za-z]+", base)
        return {"underlying_asset": asset or (lead.group(0) if lead else base),
                "callput": "CALL" if month_l <= "L" else "PUT",
                "strike": float(strike_s.replace(",", ".")),
                "expiration_date": _approx_expiry(year, month, settle_l, None),
                "expiration_is_approx": True, "is_weekly": False, "weekly_letter": None,
                "settlement_letter": settle_l, "contract_kind_hint": kind,
                "exercise_style_hint": style, "code_format": "spaced"}

    m = OPT_LEGACY_RE.match(raw)
    if m:
        base, kind_s = m.groups()
        lead = re.match(r"^[A-Za-z]+", base)
        return {**empty, "underlying_asset": lead.group(0) if lead else None,
                "callput": kind_s, "strike": _strike_from_tail(base), "code_format": "legacy"}

    m = OPT_UNVERIFIED_RE.match(raw)
    if m:
        asset, ymd, cp, strike = m.group(1), m.group(2), m.group(3), m.group(4)
        return {**empty, "underlying_asset": asset, "callput": "CALL" if cp == "C" else "PUT",
                "strike": float(strike.replace(",", ".")),
                "expiration_date": f"20{ymd[:2]}-{ymd[2:4]}-{ymd[4:6]}",
                "expiration_is_approx": False, "code_format": "unverified_legacy"}

    return empty


def _strike_from_tail(base: str) -> float | None:
    """Страйк из хвоста кода: trailing-цифры базы (напр. 'Si80000' -> 80000.0); None, если цифр нет."""
    digits = re.findall(r"\d+$", base)
    return float(digits[-1]) if digits else None


def normalize_series_type(v: Any) -> str | None:
    """Серия из справочника: Q/M/W и текстовые варианты -> weekly/monthly/quarterly."""
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return None
    s = str(v).strip().upper()
    return {"Q": "quarterly", "QUARTERLY": "quarterly", "КВАРТАЛЬНАЯ": "quarterly",
            "M": "monthly", "MONTHLY": "monthly", "МЕСЯЧНАЯ": "monthly",
            "W": "weekly", "WEEKLY": "weekly", "НЕДЕЛЬНАЯ": "weekly"}.get(s)


def series_type_of(expiration: str | None, trade_date: str, weekly_letter: str | None = None,
                   directory_type: str | None = None) -> str:
    """Тип серии: справочник > недельная буква кода > эвристика (квартальные = мар/июн/сен/дек,
    до экспирации <=7 дней без недельной буквы = weekly)."""
    dt = normalize_series_type(directory_type)
    if dt:
        return dt
    if weekly_letter:
        return "weekly"
    try:
        d = date.fromisoformat(str(expiration))
        td = date.fromisoformat(str(trade_date))
    except (ValueError, TypeError):
        return "unknown"
    if (d - td).days <= 7:
        return "weekly"
    return "quarterly" if d.month in (3, 6, 9, 12) else "monthly"


def contract_policy_of(asset: str | None, config: dict) -> tuple[str, str]:
    """Политика контракта актива из конфига: кортеж (kind, exercise_style) — расчётный/поставочный, американский/европейский стиль."""
    policy = (config.get("contract_policy") or {}) if config else {}
    if asset and asset in policy:
        p = policy[asset]
        return (p.get("contract_kind", DEFAULT_POLICY[0]), p.get("exercise_style", DEFAULT_POLICY[1]))
    return DEFAULT_POLICY


RVI_NEW_METHOD_DATE = "2026-03-23"   # новая редакция методики RVI: непрерывный пересчёт весь день


def rvi_methodology(d: str) -> str:
    """Методика RVI на дату: с 23.03.2026 — непрерывный пересчёт (включая вечернюю сессию);
    ряды до/после не смешивать в одном z-score (граница эпохи — не ошибка данных)."""
    return "new_continuous" if str(d)[:10] >= RVI_NEW_METHOD_DATE else "legacy"


def era_of(d: str, config: dict) -> str:
    """Разметка эпох для стратификации сплитов (data_quality.epochs)."""
    if str(d)[:10] >= RVI_NEW_METHOD_DATE:
        return "2026_rvi_new"
    year = int(str(d)[:4])
    if year <= 2013:
        return "pre2014"
    if year == 2022:
        return "2022_stress"
    if year in (2024, 2025):
        return "2024_2025"
    if year >= 2023:
        return "2023plus_premium_options" if year == 2023 else str(year)
    return str(year)


# ---------------------------------------------------------------- конверсия блоков ISS -> DataFrame
def block_to_df(iss_json: dict, prefer: list[str] | None = None) -> pd.DataFrame:
    """Первый непустой блок (или из prefer) -> DataFrame с колонками ISS."""
    if not isinstance(iss_json, dict):
        return pd.DataFrame()   # extended-ответы ISS иногда приходят list'ом [{charsetinfo}, {...}]
    if prefer:
        for name in prefer:
            if name in iss_json and iss_json[name].get("data"):
                return _df(iss_json[name])
    for name, block in iss_json.items():
        if isinstance(block, dict) and "columns" in block and block.get("data"):
            return _df(block)
    return pd.DataFrame()


def merged_blocks(iss_json: dict, names: list[str]) -> pd.DataFrame:
    """Склеивает блоки securities+marketdata по SECID (live-доска отдаёт их двумя блоками)."""
    frames = []
    base = None
    for name in names:
        if name in iss_json and iss_json[name].get("data"):
            df = _df(iss_json[name])
            if base is None:
                base = df
            elif "SECID" in df.columns and "SECID" in base.columns:
                extra = [c for c in df.columns if c != "SECID" and c not in base.columns]
                base = base.merge(df[["SECID"] + extra], on="SECID", how="left")
            frames.append(df)
    return base if base is not None else pd.DataFrame()


def _df(block: dict) -> pd.DataFrame:
    """Блок ISS {columns, data} -> DataFrame: колонки как есть, без переименований (жадный режим)."""
    return pd.DataFrame(block["data"], columns=block["columns"])


def pick(df: pd.DataFrame, *candidates: str) -> str | None:
    """Имя колонки из списка кандидатов, реально присутствующей в выдаче ISS."""
    for c in candidates:
        if c in df.columns:
            return c
    return None


def to_num(s: pd.Series) -> pd.Series:
    """Серия -> float с коэрцией ошибок в NaN: мусор ISS не роняет сбор, а помечается пропуском."""
    return pd.to_numeric(s, errors="coerce")


def col_num(df: pd.DataFrame, *candidates: str) -> pd.Series:
    """Числовая серия по первому найденному кандидату колонки ISS; нет колонки — NaN."""
    col = pick(df, *candidates)
    if col is None:
        return pd.Series(float("nan"), index=df.index, dtype="float64")
    return to_num(df[col])


def no_zero(series: pd.Series) -> pd.Series:
    """ISS пишет 0 вместо отсутствующей цены (live-доска): 0 -> NaN, не ноль."""
    s = to_num(series)
    return s.mask(s <= 0)


# ---------------------------------------------------------------- справочники
def load_board_directory(client: ISSClient, path: str) -> pd.DataFrame:
    """Текущий справочник инструментов (блок securities) рынка; пустой df при недоступности."""
    try:
        js = client.get_json(path, {"iss.only": "securities", "iss.meta": "off"})
    except ISSBlockedError:
        raise   # бан/троттлинг: fail-fast наверх (exit 3), а не пустой справочник и прогон вхолостую
    except Exception as e:  # noqa: BLE001
        log.warning("справочник %s недоступен: %s", path, e)
        return pd.DataFrame()
    return block_to_df(js, prefer=["securities"])


def load_series_directory(client: ISSClient, asset_codes: list[str]) -> pd.DataFrame:
    """Справочник опционных серий по активам (calendar_reference.securities_directory/expirations).

    Запросы: без фильтра — все серии актива; с series_type=Q — только квартальные
    (подтверждено рабочим кодом; отдельной колонки типа может не быть, поэтому квартальные
    помечаем по принадлежности к Q-выборке). Колонки ответа: name, expiration_date,
    option_on_spot (0=на фьючерс/маржируемый, 1=на спот/премиальный), is_traded,
    central_strike, underlying_asset (+ опционально series_type).
    """
    frames = []
    assets_sorted = sorted({a for a in asset_codes if a})
    for idx, asset in enumerate(assets_sorted, 1):
        rows_all, quarterly_names = pd.DataFrame(), set()
        try:
            js = client.get_json(SERIES_PATH, {"asset_code": asset, "iss.meta": "off"})
            rows_all = block_to_df(js, prefer=["series"])
        except ISSBlockedError:
            raise   # как в load_board_directory: не обходим fail-fast breaker'а
        except Exception as e:  # noqa: BLE001
            log.warning("серии %s: %s", asset, e)
        if "series_type" not in rows_all.columns:
            # колонки типа серии в выдаче нет — квартальные помечаем отдельной Q-выборкой;
            # если series_type отдаётся напрямую, второй запрос на актив не нужен вовсе
            try:
                jsq = client.get_json(SERIES_PATH, {"asset_code": asset, "series_type": "Q", "iss.meta": "off"})
                qdf = block_to_df(jsq, prefer=["series"])
                if not qdf.empty and "name" in qdf.columns:
                    quarterly_names = set(qdf["name"].astype(str))
            except ISSBlockedError:
                raise
            except Exception as e:  # noqa: BLE001
                log.info("серии %s: Q-выборка недоступна (%s), квартальные — по эвристике", asset, e)
        if rows_all.empty:
            continue
        rows_all = rows_all.copy()
        rows_all["_asset_code_query"] = asset
        rows_all["_is_quarterly_series"] = rows_all.get("name", "").astype(str).isin(quarterly_names) \
            if "name" in rows_all.columns else False
        frames.append(rows_all)
        if idx % 25 == 0:
            log.info("серии: обработано %d/%d активов", idx, len(assets_sorted))
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True)


def _series_lookup(series_dir: pd.DataFrame) -> dict[tuple[str, str], dict]:
    """(канонический актив, дата экспирации) -> {series_type_hint, option_on_spot, name}."""
    out: dict[tuple[str, str], dict] = {}
    if series_dir is None or series_dir.empty:
        return out
    for row in series_dir.itertuples(index=False):
        d = row._asdict()
        asset = canonical_asset(d.get("_asset_code_query")) or canonical_asset(d.get("underlying_asset"))
        exp = str(d.get("expiration_date") or "")[:10]
        if not asset or not exp:
            continue
        stype = normalize_series_type(d.get("series_type")) if "series_type" in d else None
        if stype is None and d.get("_is_quarterly_series") is True:
            stype = "quarterly"
        key = (asset, exp)
        # при конфликте preference — строке с явным series_type
        if key not in out or (out[key].get("series_type_hint") is None and stype):
            out[key] = {"series_type_hint": stype, "option_on_spot": d.get("option_on_spot"),
                        "name": d.get("name")}
    return out


# ---------------------------------------------------------------- обогащение справочником
def _enrich_options(out: pd.DataFrame, directory: pd.DataFrame, series_dir: pd.DataFrame,
                    trade_date_str: str, config: dict) -> pd.DataFrame:
    """Парсер кодов + перекрытия из справочников ISS (приоритет — справочник).

    Реальные колонки справочника опционов (блок securities, см. README):
    SECID, SHORTNAME, OPTIONTYPE (C/P), STRIKE, LASTTRADEDATE (экспирация), LASTDELDATE,
    ASSETCODE, UNDERLYINGASSET (код фьючерса у маржируемых / спот у премиальных),
    SETTLEPRICE_CLR, PREVSETTLEPRICE, UNDERLYINGSETTLEPRICE, CENTRALSTRIKE, MINSTEP, STEPPRICE.
    """
    if out.empty:
        return out
    parsed = out["secid"].map(lambda s: parse_option_code(str(s), trade_date_str)).apply(pd.Series)
    for c in ["underlying_asset", "callput", "strike", "expiration_date", "expiration_is_approx",
              "is_weekly", "weekly_letter", "settlement_letter", "contract_kind_hint",
              "exercise_style_hint", "code_format"]:
        if c not in parsed.columns:
            parsed[c] = None
    out["_parsed_asset"] = parsed["underlying_asset"]
    out["_weekly_letter"] = parsed["weekly_letter"]
    out["_kind_hint"] = parsed["contract_kind_hint"]
    out["_style_hint"] = parsed["exercise_style_hint"]
    out["_settle_letter"] = parsed["settlement_letter"]

    # короткий код может не распарситься (новые форматы) — пробуем длинный SHORTNAME
    need = out["_parsed_asset"].isna() & out.get("shortname", "").astype(str).str.strip().ne("")
    if need.any() and "shortname" in out.columns:
        alt = out.loc[need, "shortname"].map(lambda s: parse_option_code(str(s), trade_date_str)).apply(pd.Series)
        for c in ["underlying_asset", "callput", "strike", "expiration_date", "contract_kind_hint",
                  "exercise_style_hint"]:
            if c in alt.columns:
                out.loc[need, {"underlying_asset": "_parsed_asset", "callput": "callput",
                               "strike": "strike", "expiration_date": "expiration_date",
                               "contract_kind_hint": "_kind_hint", "exercise_style_hint": "_style_hint"}[c]] = alt[c].values
        out.loc[need, "expiration_is_approx"] = alt.get("expiration_is_approx", True).values \
            if "expiration_is_approx" in alt.columns else True

    out["strike"] = to_num(out["strike"]) if "strike" in out else float("nan")
    out["strike"] = out["strike"].fillna(to_num(parsed["strike"]))
    out["callput"] = out["callput"].fillna(parsed["callput"]) if "callput" in out else parsed["callput"]
    # нормализация CALLPUT/OPTIONTYPE (C/P, Call/Put) к CALL/PUT
    cp = out["callput"].astype(str).str.upper().str.strip()
    out["callput"] = cp.map(lambda v: {"C": "CALL", "P": "PUT", "CALL": "CALL", "PUT": "PUT"}.get(v)).fillna(out["callput"])
    out["expiration_date"] = out["expiration_date"].fillna(parsed["expiration_date"]) \
        if "expiration_date" in out else parsed["expiration_date"]
    out["expiration_is_approx"] = out["expiration_is_approx"].fillna(parsed["expiration_is_approx"]) \
        if "expiration_is_approx" in out else parsed["expiration_is_approx"]

    dirinfo = pd.DataFrame()
    if directory is not None and not directory.empty and "SECID" in directory.columns:
        dirinfo = directory.drop_duplicates("SECID").set_index("SECID").reindex(out["secid"])
        dirinfo.index = out.index   # выравнивание по позициям (индекс dirinfo — SECID, не строки out)
        out = out.copy()
        # OPTIONTYPE перекрывает парсер
        if "OPTIONTYPE" in dirinfo.columns:
            ot = dirinfo["OPTIONTYPE"].astype(str).str.upper().str.strip()
            mapped = ot.map(lambda v: {"C": "CALL", "P": "PUT", "CALL": "CALL", "PUT": "PUT"}.get(v))
            out["callput"] = mapped.where(mapped.notna(), out["callput"])
        if "CALLPUT" in dirinfo.columns:      # на случай старых схем выдачи
            mapped = dirinfo["CALLPUT"].astype(str).str.upper()
            mapped = mapped.map(lambda v: {"C": "CALL", "P": "PUT", "CALL": "CALL", "PUT": "PUT"}.get(v))
            out["callput"] = mapped.where(mapped.notna(), out["callput"])
        if "STRIKE" in dirinfo.columns:
            out["strike"] = to_num(dirinfo["STRIKE"]).where(to_num(dirinfo["STRIKE"]).notna(), out["strike"])
        for src, dst in [("LASTTRADEDATE", "expiration_date"), ("LASTDELDATE", "expiration_date")]:
            if src in dirinfo.columns:
                vals = dirinfo[src].astype(str).str[:10]
                vals = vals.where(vals.str.match(r"\d{4}-\d{2}-\d{2}"))
                m = vals.notna()
                out.loc[m, dst] = vals[m]
                out.loc[m, "expiration_is_approx"] = False
        if "UNDERLYINGSETTLEPRICE" in dirinfo.columns:
            out["underlying_settle_price"] = to_num(dirinfo["UNDERLYINGSETTLEPRICE"])
        if "CENTRALSTRIKE" in dirinfo.columns:
            out["central_strike"] = to_num(dirinfo["CENTRALSTRIKE"])
        if "UNDERLYINGTYPE" in dirinfo.columns:
            out["underlying_type"] = dirinfo["UNDERLYINGTYPE"]
        if "ASSETCODE" in dirinfo.columns:
            out["_assetcode_dir"] = dirinfo["ASSETCODE"]
        if "UNDERLYINGASSET" in dirinfo.columns:
            out["_underlying_dir"] = dirinfo["UNDERLYINGASSET"]

    # канонический актив: парсер (префикс SECID) прежде всего, иначе ASSETCODE справочника
    dir_asset = out["_assetcode_dir"].map(canonical_asset) if "_assetcode_dir" in out.columns else pd.Series(None, index=out.index)
    out["underlying_asset"] = out["_parsed_asset"].fillna(dir_asset)
    out["underlying_asset"] = out["underlying_asset"].map(canonical_asset)

    # справочник серий: option_on_spot решает семейство (0 — фьючерс, 1 — спот/премиальный)
    sidx = _series_lookup(series_dir)
    kind, style, stype_hint, spot_flag = [], [], [], []
    for _, r in out.iterrows():
        key = (r.get("underlying_asset"), str(r.get("expiration_date") or "")[:10])
        srow = sidx.get(key)
        k = s = None
        if srow is not None:
            if srow.get("option_on_spot") is not None and not (isinstance(srow.get("option_on_spot"), float) and pd.isna(srow.get("option_on_spot"))):
                try:
                    on_spot = int(float(srow["option_on_spot"]))
                except (TypeError, ValueError):
                    on_spot = None
                spot_flag.append(on_spot)
                if on_spot == 1:
                    k, s = "premium", "european"
                elif on_spot == 0:
                    k, s = "margined_futures", "american"
            stype_hint.append(srow.get("series_type_hint"))
        else:
            spot_flag.append(None)
            stype_hint.append(None)
        if k is None:
            k, s = r.get("_kind_hint"), r.get("_style_hint")
        if not k and r.get("underlying_type") in ("F", "S"):
            # UNDERLYINGTYPE справочника: F — на фьючерс, S — на спот (подсказка слабее серии/K:
            # для валютных премиальных ISS исторически отдавал ошибочный F — см. README)
            k, s = ("margined_futures", "american") if r.get("underlying_type") == "F" else ("premium", "european")
        if not k:
            k, s = contract_policy_of(r.get("underlying_asset"), config)
        kind.append(k)
        style.append(s)
    # окончательный приоритет семейства: справочник серий > буква K/полный код > политика по активу
    # (строкой выше _kind_hint мог перезаписать серийное значение только при его отсутствии)
    out["contract_kind"], out["exercise_style"] = kind, style
    out["_option_on_spot"] = spot_flag
    out["_series_type_hint"] = stype_hint

    out["series_type"] = [
        series_type_of(r.get("expiration_date"), trade_date_str, r.get("_weekly_letter"),
                       r.get("_series_type_hint")) for _, r in out.iterrows()]

    # underlying_future из справочника — только для маржируемых (у премиальных там спот-актив:
    # его сохраняем отдельно — ключ для спот-цены премиальных опционов, напр. GAZP при активе GZ)
    out["underlying_spot_ticker"] = None
    if "_underlying_dir" in out.columns:
        m = (out["contract_kind"] == "margined_futures") & out["_underlying_dir"].notna()
        out.loc[m, "underlying_future"] = out.loc[m, "_underlying_dir"]
        mp = (out["contract_kind"] == "premium") & out["_underlying_dir"].notna()
        out.loc[mp, "underlying_spot_ticker"] = out.loc[mp, "_underlying_dir"]

    out["era"] = out["trade_date"].map(lambda t: era_of(str(t), config)) if "trade_date" in out else era_of(trade_date_str, config)
    drop = [c for c in out.columns if c.startswith("_")]
    return out.drop(columns=drop)


# ---------------------------------------------------------------- жадный режим: raw-колонки и флаги состояния
# Политика сбора: ВСЁ, что вернул ISS, пишется в одну таблицу; отбор по ликвидности — флаги
# (is_liquid/has_trades/oi_zero/is_far_wing/is_near_expiry), решает потребитель, не сборщик.
OPTIONS_HISTORY_CONSUMED = {"TRADEDATE", "SECID", "SHORTNAME", "SETTLEPRICE", "SETTLEMENTPRICE",
                            "SETTLEMENT", "VOLUME", "VOLTODAY", "NUMTRADES", "TRADES", "OPENPOSITION",
                            "OPENPOSITIONS", "OPENINTEREST", "CLOSE", "LASTPRICE", "LAST", "THEOR_PRICE",
                            "THEORPRICE", "THEORYPRICE", "SETTLEPRICEDAY", "WAPRICE", "VALUE"}
FUTURES_HISTORY_CONSUMED = {"TRADEDATE", "SECID", "SHORTNAME", "SETTLEPRICE", "SETTLEMENTPRICE",
                            "SETTLEPRICE_RUB", "HIGHBID", "LOWOFFER", "SWAPRATE", "LASTTRADEDATE",
                            "OPEN", "HIGH", "LOW", "CLOSE", "VOLUME", "VOLTODAY", "NUMTRADES",
                            "OPENPOSITION", "OPENPOSITIONS", "OPENINTEREST"}
OPTIONS_LIVE_CONSUMED = {"SECID", "SHORTNAME", "BID", "BESTBID", "OFFER", "BESTASK", "ASK", "LAST",
                         "LASTPRICE", "TIME", "LASTTRADETIME", "UPDATETIME", "SETTLEPRICE_CLR",
                         "SETTLEPRICE", "THEOR_PRICE", "THEORPRICE", "THEORYPRICE", "VOLATILITY",
                         "VOLA", "IV", "DELTA", "GAMMA", "VEGA", "THETA", "NUMTRADES", "VOLTODAY",
                         "VOLUME", "OPENPOSITION", "OPENPOSITIONS", "UNDERLYINGSETTLEPRICE",
                         "CENTRALSTRIKE", "UNDERLYINGTYPE", "STRIKE", "LASTTRADEDATE", "EXPIREDATE",
                         "EXPIRATIONDATE", "OPTIONTYPE", "ASSETCODE", "UNDERLYINGASSET"}
FUTURES_LIVE_CONSUMED = {"SECID", "SHORTNAME", "BID", "BESTBID", "OFFER", "BESTASK", "ASK", "LAST",
                         "LASTPRICE", "SETTLEPRICE_CLR", "SETTLEPRICE", "LASTSETTLEPRICE",
                         "SETTLEPRICE_RUB", "HIGHBID", "LOWOFFER", "SWAPRATE", "LASTTRADEDATE",
                         "OPEN", "HIGH", "LOW", "VOLTODAY", "VOLUME", "NUMTRADES", "OPENPOSITION",
                         "OPENPOSITIONS", "LASTDELDATE", "EXPIREDATE", "ASSETCODE"}


def _raw_series(s: pd.Series) -> pd.Series:
    """Сырая колонка ISS как есть (жадный режим): числовая, если все непустые значения парсятся
    в числа; иначе строки, пропуски — NaN. Никаких no_zero/подстановок дефолтов."""
    if s.dtype != object:
        return s
    num = pd.to_numeric(s, errors="coerce")
    if int(num.notna().sum()) >= int(s.notna().sum()):
        return num
    return s.where(s.notna(), float("nan"))


def _attach_raw(out: pd.DataFrame, src: pd.DataFrame, consumed: set) -> pd.DataFrame:
    """Все колонки ISS, не натянутые в схему, докладываются в партицию как есть (raw_extra_columns YAML)."""
    if src is None or src.empty or len(src) != len(out):
        return out
    for col in src.columns:
        if col in consumed or col in out.columns:
            continue
        out[col] = _raw_series(src[col]).to_numpy()
    return out


def _ensure_greedy_flags(df: pd.DataFrame) -> pd.DataFrame:
    """Флаги состояния рынка (жадный режим). Строки не удаляются никогда — потребитель
    фильтрует сам: has_trades (факт торгов), oi_zero (OI=0), is_far_wing (крылья по |delta|,
    где дельта известна; |delta|<0.02 или >0.98). is_liquid/is_near_expiry — apply_liquidity_filters."""
    if df is None or df.empty:
        return df
    vol = to_num(df["volume_today"]) if "volume_today" in df.columns else pd.Series(float("nan"), index=df.index)
    nt = to_num(df["num_trades"]) if "num_trades" in df.columns else pd.Series(float("nan"), index=df.index)
    df["has_trades"] = ((vol > 0) | (nt > 0)).fillna(False).astype(bool)
    oi = to_num(df["open_positions"]) if "open_positions" in df.columns else pd.Series(float("nan"), index=df.index)
    df["oi_zero"] = (oi == 0).fillna(False).astype(bool)
    if "delta" in df.columns and to_num(df["delta"]).notna().any():
        ad = to_num(df["delta"]).abs()
        df["is_far_wing"] = ((ad < 0.02) | (ad > 0.98)).fillna(False).astype(bool)
    elif "is_far_wing" not in df.columns:
        df["is_far_wing"] = False
    return df


def _finalize_options(df: pd.DataFrame) -> pd.DataFrame:
    # жадный режим: колонки схемы — минимум и первыми; всё остальное (raw колонки ISS) сохраняем следом
    """Финальная схема options_snapshot: обязательные колонки SCHEMA + все raw-колонки ISS как есть."""
    extra = [c for c in df.columns if c not in OPTIONS_SCHEMA]
    df = df.reindex(columns=OPTIONS_SCHEMA + extra)
    for c in NUMERIC_OPTIONS + ["num_trades", "volume_today", "open_positions", "dte"]:
        if c in df.columns:
            df[c] = to_num(df[c])
    if "is_liquid" in df:
        df["is_liquid"] = df["is_liquid"].fillna(0).astype(bool)
    else:
        df["is_liquid"] = False
    return _ensure_greedy_flags(df)


def _finalize_futures(df: pd.DataFrame) -> pd.DataFrame:
    """Финальная схема futures_snapshot: SCHEMA + raw-колонки ISS; косой стакан помечается is_quote_suspicious."""
    if "is_quote_suspicious" in df.columns:
        df["is_quote_suspicious"] = df["is_quote_suspicious"].fillna(False).astype(bool)
    extra = [c for c in df.columns if c not in FUTURES_SCHEMA]
    df = df.reindex(columns=FUTURES_SCHEMA + extra)
    for c in NUMERIC_FUTURES + ["volume_today", "num_trades", "open_positions", "dte"]:
        if c in df.columns:
            df[c] = to_num(df[c])
    if "is_liquid" in df.columns:
        df["is_liquid"] = df["is_liquid"].fillna(0).astype(bool)
    return _ensure_greedy_flags(df)


def apply_liquidity_filters(df: pd.DataFrame, config: dict) -> pd.DataFrame:
    """data_quality.filters.liquidity: помечает is_liquid/is_near_expiry/dte, строки не удаляет."""
    if df is None or df.empty:
        return df
    liq = {**LIQUIDITY_DEFAULTS, **(config.get("liquidity") or {})} if config else LIQUIDITY_DEFAULTS
    ok = pd.Series(True, index=df.index)
    if "num_trades" in df.columns:
        ok &= df["num_trades"].fillna(0) >= liq["min_num_trades"]
    if "volume_today" in df.columns:
        ok &= df["volume_today"].fillna(0) >= liq["min_volume"]
    if "open_positions" in df.columns:
        ok &= df["open_positions"].fillna(0) >= liq["min_open_interest"]
    price_ok = pd.Series(False, index=df.index)
    for c in ("settle_price", "best_bid", "best_ask"):
        if c in df.columns:
            price_ok |= df[c].notna()
    ok &= price_ok
    if "best_bid" in df.columns and "best_ask" in df.columns and df["best_bid"].notna().any():
        mid = (df["best_bid"] + df["best_ask"]) / 2
        spread = (df["best_ask"] - df["best_bid"]) / mid.replace(0, float("nan"))
        ok &= (spread <= liq["max_spread_frac"]) | spread.isna()
    if "delta" in df.columns and df["delta"].notna().any():
        ok &= df["delta"].abs().between(liq["delta_min"], liq["delta_max"]) | df["delta"].isna()
    near = TENOR_DEFAULTS["near_drop_days"]
    ten = (config.get("tenor_window") or {}) if config else {}
    near = ten.get("near_expiration_drop_days", near)
    if "expiration_date" in df.columns and "trade_date" in df.columns:
        dte = (pd.to_datetime(df["expiration_date"], errors="coerce")
               - pd.to_datetime(df["trade_date"], errors="coerce")).dt.days
        df["dte"] = dte
        df["is_near_expiry"] = dte.fillna(9999) <= near
    df["is_liquid"] = ok
    return df


def map_option_to_future(options: pd.DataFrame, futures: pd.DataFrame) -> pd.DataFrame:
    """option_to_future_map: фьючерс той же серии (канонический актив + месяц экспирации,
    иначе ближайший с экспирацией >= опциона). Уже заполненный справочником не трогаем."""
    options = options.copy()
    if "underlying_future" not in options.columns:
        options["underlying_future"] = None
    if options.empty or futures is None or futures.empty:
        return options
    fut = futures.copy()
    fut["_exp_dt"] = pd.to_datetime(fut["expiration_date"], errors="coerce")
    fut = fut.dropna(subset=["_exp_dt", "underlying_asset"])
    groups = {a: g.sort_values("_exp_dt") for a, g in fut.groupby(fut["underlying_asset"].map(canonical_asset))}

    def find(row) -> str | None:
        """Базовый фьючерс строки опциона: underlying_future/underlying_asset из ответа ISS (регистр плавает)."""
        if isinstance(row.get("underlying_future"), str) and row.get("underlying_future"):
            return row.get("underlying_future")
        g = groups.get(canonical_asset(row.get("underlying_asset")))
        if g is None or g.empty:
            return None
        exp = pd.to_datetime(row.get("expiration_date"), errors="coerce")
        if pd.isna(exp):
            return g["secid"].iloc[0]
        same_month = g[(g["_exp_dt"].dt.year == exp.year) & (g["_exp_dt"].dt.month == exp.month)]
        if not same_month.empty:
            return same_month["secid"].iloc[0]
        nxt = g[g["_exp_dt"] >= exp]
        return nxt["secid"].iloc[0] if not nxt.empty else None

    options["underlying_future"] = options.apply(find, axis=1)
    return options


# ---------------------------------------------------------------- сбор таблиц: история (EOD)
def collect_options_history(client: ISSClient, d: str, directory: pd.DataFrame,
                            series_dir: pd.DataFrame, config: dict,
                            assetcode: str | None = None) -> pd.DataFrame:
    """EOD-срез опционов: history/.../options/securities?date= (постранично, весь рынок дня).

    Реальные колонки истории (README): TRADEDATE, SECID, BOARDID, OPEN, LOW, HIGH, CLOSE,
    VALUE, VOLUME, OPENPOSITION, OPENPOSITIONVALUE, SETTLEPRICE, WAPRICE, SETTLEPRICEDAY,
    CHANGE, QTY, NUMTRADES (+ THEOR_PRICE в последние дни на части выдач).
    """
    params = {"date": d}
    if assetcode:
        params["assetcode"] = assetcode
    js = client.get_paginated(OPTIONS_HISTORY_PATH, params, prefer=["history"])
    if not js:
        log.info("%s: опционная история пуста (выходной/праздник?)", d)
        return pd.DataFrame(columns=OPTIONS_SCHEMA)
    df = block_to_df(js, prefer=["history"])
    if df.empty:
        return pd.DataFrame(columns=OPTIONS_SCHEMA)

    out = pd.DataFrame({"trade_date": d, "secid": df.get("SECID", ""), "shortname": df.get("SHORTNAME", "")})
    out["settle_price"] = col_num(df, "SETTLEPRICE", "SETTLEMENTPRICE", "SETTLEMENT")
    out["volume_today"] = col_num(df, "VOLUME", "VOLTODAY")
    out["num_trades"] = col_num(df, "NUMTRADES", "TRADES")
    out["open_positions"] = col_num(df, "OPENPOSITION", "OPENPOSITIONS", "OPENINTEREST")
    out["last_price"] = no_zero(col_num(df, "CLOSE", "LASTPRICE", "LAST"))
    out["theor_price"] = col_num(df, "THEOR_PRICE", "THEORPRICE", "THEORYPRICE")
    out["settle_price_day"] = col_num(df, "SETTLEPRICEDAY")   # теорцена дневного клиринга (бенчмарк IV)
    out["wap_price"] = col_num(df, "WAPRICE")
    out["trade_value"] = col_num(df, "VALUE")
    for c in ["best_bid", "best_ask", "last_trade_time", "iv_exchange",
              "delta", "gamma", "vega", "theta", "underlying_settle_price"]:
        out[c] = float("nan")   # в истории ISS этих полей нет; их даёт live-срез
    out["snapshot_time"] = f"{d} 18:30:00"
    out["snapshot_basis"] = "eod_history_evening_clearing_settle"
    out["snapshot_phase"] = "evening_clearing"
    out["iv_mismatch_flag"] = False
    _attach_raw(out, df, OPTIONS_HISTORY_CONSUMED)
    out["source"] = "eod_history"
    out = _enrich_options(out, directory, series_dir, d, config)
    # приостановка: нет расчётной цены — ряд не торговался и не пересчитывался
    out["is_halted"] = out["settle_price"].isna()
    res = _finalize_options(out)
    res.attrs["iss_rows"] = len(df)   # сырая полнота для run_report (expected vs collected)
    return res


def _futures_sanity(df: pd.DataFrame) -> pd.DataFrame:
    """Проверка качества фьючерса: SETTLEPRICE должна лежать в дневном коридоре
    [HIGHBID, LOWOFFER] (наилучшая цена спроса/предложения дня); выход за коридор —
    подозрительная цена (флаг, не удаление)."""
    if df is None or df.empty:
        return df
    df = df.copy()
    bad = pd.Series(False, index=df.index)
    if {"settle_price", "high_bid", "low_offer"} <= set(df.columns):
        st, hb, lo = df["settle_price"], df["high_bid"], df["low_offer"]
        bad |= st.notna() & hb.notna() & lo.notna() & ((st < hb) | (st > lo))
        bad |= st.notna() & hb.notna() & lo.isna() & (st < hb)
        bad |= st.notna() & lo.notna() & hb.isna() & (st > lo)
    df["is_quote_suspicious"] = bad
    return df

def collect_options_symbol_history(client: ISSClient, secid: str, d0: str, d1: str,
                                   directory: pd.DataFrame, series_dir: pd.DataFrame,
                                   config: dict) -> pd.DataFrame:
    """Per-symbol история одного опциона (from/till) — только для добора (--repair).

    Основной EOD-режим — date-запрос по всему рынку (репозиторий истории не фильтруется
    по символу без необходимости); здесь тот же маппинг, но trade_date берётся из строки.
    """
    js = client.get_paginated(f"{OPTIONS_HISTORY_PATH}/{secid}", {"from": d0, "till": d1}, prefer=["history"])
    if not js:
        return pd.DataFrame(columns=OPTIONS_SCHEMA)
    df = block_to_df(js, prefer=["history"])
    if df.empty:
        return pd.DataFrame(columns=OPTIONS_SCHEMA)
    out = pd.DataFrame({"trade_date": df.get("TRADEDATE", ""), "secid": df.get("SECID", secid),
                        "shortname": df.get("SHORTNAME", "")})
    out["trade_date"] = out["trade_date"].astype(str).str[:10]
    out["settle_price"] = col_num(df, "SETTLEPRICE", "SETTLEMENTPRICE", "SETTLEMENT")
    out["volume_today"] = col_num(df, "VOLUME", "VOLTODAY")
    out["num_trades"] = col_num(df, "NUMTRADES", "TRADES")
    out["open_positions"] = col_num(df, "OPENPOSITION", "OPENPOSITIONS", "OPENINTEREST")
    out["last_price"] = no_zero(col_num(df, "CLOSE", "LASTPRICE", "LAST"))
    out["theor_price"] = col_num(df, "THEOR_PRICE", "THEORPRICE", "THEORYPRICE")
    out["settle_price_day"] = col_num(df, "SETTLEPRICEDAY")
    out["wap_price"] = col_num(df, "WAPRICE")
    out["trade_value"] = col_num(df, "VALUE")
    for c in ["best_bid", "best_ask", "last_trade_time", "iv_exchange",
              "delta", "gamma", "vega", "theta", "underlying_settle_price"]:
        out[c] = float("nan")
    out["snapshot_time"] = out["trade_date"].astype(str) + " 18:30:00"
    out["snapshot_basis"] = "repair_per_symbol_evening_clearing_settle"
    out["snapshot_phase"] = "evening_clearing"
    out["iv_mismatch_flag"] = False
    _attach_raw(out, df, OPTIONS_HISTORY_CONSUMED)
    out["source"] = "repair_history"
    out = _enrich_options(out, directory, series_dir, d1, config)
    out["is_halted"] = out["settle_price"].isna()
    res = _finalize_options(out)
    res.attrs["iss_rows"] = len(df)
    return res


def run_repair(client: ISSClient, args: argparse.Namespace, config: dict) -> None:
    """Добор пропущенных дней по конкретным SECID (per-symbol from/till -> партиции по датам).

    IV здесь не пересчитывается: для полного дня с фьючерсами прогоните обычный EOD
    за тот же диапазон; repair чинит только сырые options_snapshot.
    """
    out_dir = Path(args.out)
    secids = [x.strip() for x in (args.repair_secids or "").split(",") if x.strip()]
    opt_dir, _fut_dir, series_dir = _load_directories(client, config)
    frames, report = [], []
    for secid in secids:
        try:
            got = collect_options_symbol_history(client, secid, args.from_date, args.till_date,
                                                 opt_dir, series_dir, config)
        except Exception as e:  # noqa: BLE001
            log.warning("repair %s: %s", secid, e)
            report.append({"trade_date": "", "table": f"repair:{secid}", "rows": 0, "liquid_rows": 0,
                           "status": "skipped", "reason": str(e)})
            continue
        log.info("repair %s: %d строк за [%s..%s]", secid, len(got), args.from_date, args.till_date)
        frames.append(got)
    if not frames:
        _write_report(out_dir, report)
        return
    options = pd.concat(frames, ignore_index=True)
    options = apply_liquidity_filters(options, config)
    options = _finalize_options(options)
    for ds, g in options.groupby("trade_date"):
        group_and_save(g, out_dir, "options_snapshot", str(ds), "underlying_asset", args.force)
        log_coverage("options_snapshot(repair)", str(ds), g)
        _report_row(report, str(ds), "options_snapshot", g)
    _write_report(out_dir, report)



def collect_futures_history(client: ISSClient, d: str, directory: pd.DataFrame,
                            config: dict, assetcode: str | None = None) -> pd.DataFrame:
    """EOD-срез фьючерсов: history/.../forts/securities?date= (тот же торговый день, что и опционы).

    Колонки истории фьючерсов: TRADEDATE, SECID, BOARDID, OPEN, HIGH, LOW, CLOSE,
    SETTLEPRICE, VOLUME, OPENPOSITION, NUMTRADES, VALUE (см. README).
    """
    params = {"date": d}
    if assetcode:
        params["assetcode"] = assetcode
    js = client.get_paginated(FUTURES_HISTORY_PATH, params, prefer=["history"])
    if not js:
        return pd.DataFrame(columns=FUTURES_SCHEMA)
    df = block_to_df(js, prefer=["history"])
    if df.empty:
        return pd.DataFrame(columns=FUTURES_SCHEMA)

    out = pd.DataFrame({"trade_date": d, "secid": df.get("SECID", ""), "shortname": df.get("SHORTNAME", "")})
    out["settle_price"] = col_num(df, "SETTLEPRICE", "SETTLEMENTPRICE")
    out["settle_price_rub"] = col_num(df, "SETTLEPRICE_RUB")
    out["high_bid"] = no_zero(col_num(df, "HIGHBID"))
    out["low_offer"] = no_zero(col_num(df, "LOWOFFER"))
    out["swap_rate"] = col_num(df, "SWAPRATE")
    out["last_trade_date"] = df[pick(df, "LASTTRADEDATE")].astype(str).str[:10] if pick(df, "LASTTRADEDATE") else float("nan")
    out["open"] = no_zero(col_num(df, "OPEN"))
    out["high"] = no_zero(col_num(df, "HIGH"))
    out["low"] = no_zero(col_num(df, "LOW"))
    out["close"] = no_zero(col_num(df, "CLOSE"))
    out["last_price"] = out["close"]
    out["volume_today"] = col_num(df, "VOLUME", "VOLTODAY")
    out["num_trades"] = col_num(df, "NUMTRADES")
    out["open_positions"] = col_num(df, "OPENPOSITION", "OPENPOSITIONS", "OPENINTEREST")
    for c in ["best_bid", "best_ask"]:
        out[c] = float("nan")   # в истории нет; live-срез дополнит

    parsed = out["secid"].map(lambda s: parse_future_code(str(s), d)).apply(pd.Series)
    out["underlying_asset"] = parsed[0]
    out["expiration_date"] = parsed[1]
    _exp_hist = out["last_trade_date"].where(out["last_trade_date"].astype(str).str.match(r"\d{4}-\d{2}-\d{2}"))
    out["expiration_date"] = _exp_hist.combine_first(out["expiration_date"].astype(object)).astype(object)
    out["expiration_is_approx"] = out["expiration_date"].isna() | out["expiration_date"].eq(parsed[1])
    if directory is not None and not directory.empty and "SECID" in directory.columns:
        dirinfo = directory.drop_duplicates("SECID").set_index("SECID").reindex(out["secid"])
        dirinfo.index = out.index
        if "LASTTRADEDATE" in dirinfo.columns:
            vals = dirinfo["LASTTRADEDATE"].astype(str).str[:10]
            m = vals.notna() & vals.str.match(r"\d{4}-\d{2}-\d{2}")
            out.loc[m, "expiration_date"] = vals[m]
            out.loc[m, "expiration_is_approx"] = False
        if "ASSETCODE" in dirinfo.columns:
            dasset = dirinfo["ASSETCODE"].map(canonical_asset)
            out["underlying_asset"] = out["underlying_asset"].fillna(dasset)
    out["underlying_asset"] = out["underlying_asset"].map(canonical_asset)
    out["snapshot_time"] = f"{d} 18:30:00"
    out["snapshot_basis"] = "eod_history_evening_clearing_settle"
    out["snapshot_phase"] = "evening_clearing"
    out["era"] = out["trade_date"].map(lambda t: era_of(str(t), config))
    _attach_raw(out, df, FUTURES_HISTORY_CONSUMED)
    res = _finalize_futures(_futures_sanity(out))
    res.attrs["iss_rows"] = len(df)
    return res


def collect_spot_history(client: ISSClient, d: str, config: dict) -> pd.DataFrame:
    """underlying_spot: OHLC базовых активов (пути из YAML spot_sources или SPOT_SOURCES).

    Кандидаты путей перебираются ПО ПОРЯДКУ, пока один не даст непустую историю на день d:
    недоступность (исключение), пустой block history (класс selt-ответов, run#15) и строки
    только чужих дат (?date= игнорирует дату, run#16) — всё это «кандидат не годится»,
    а не успех. После трипа breaker'а кандидаты отваливаются fail-fast без сети (дёшево),
    поэтому изоляция тикеров друг от друга сохраняется.
    """
    sources: list[dict[str, Any]] = (config.get("spot_sources") or SPOT_SOURCES) if config else SPOT_SOURCES
    frames = []
    for src in sources:
        tpl_list = src.get("paths") or ([src["path"]] if src.get("path") else [])
        out: pd.DataFrame | None = None
        for ci, tpl in enumerate(tpl_list):
            path_part, _, qs = tpl.partition("?")
            params = {"from": d, "till": d} if "from=" in qs else {"date": d}
            try:
                js = client.get_paginated(path_part, params, prefer=["history"],
                                          retries=2 if ci == 0 else 1)
            except Exception as e:  # noqa: BLE001 — кандидат мёртв, пробуем следующий
                log.info("spot %s кандидат %s недоступен (%s)", src["ticker"], path_part, e)
                continue
            df = block_to_df(js, prefer=["history"])
            if df.empty:
                log.info("spot %s кандидат %s: пустой ответ истории", src["ticker"], path_part)
                continue
            # ?date= на одиночной бумаге дату игнорирует (вся история) — оставляем только день d,
            # иначе строки чужих дат получат trade_date=d и спот закрытия будет не того дня (run#16).
            if "TRADEDATE" in df.columns:
                df = df[df["TRADEDATE"].astype(str).str[:10] == d]
                if df.empty:
                    log.info("spot %s кандидат %s: нет строки на %s", src["ticker"], path_part, d)
                    continue
            out = pd.DataFrame({"trade_date": d, "ticker": src["ticker"]}, index=df.index)
            for name, cands in [("open", ["OPEN"]), ("high", ["HIGH"]), ("low", ["LOW"]),
                                ("close", ["CLOSE"]), ("volume", ["VOLUME", "VALTODAY"]),
                                ("num_trades", ["NUMTRADES"])]:
                out[name] = col_num(df, *cands) if name != "close" else no_zero(col_num(df, *cands))
            break
        if out is None:
            log.warning("spot %s: ни один путь-кандидат не дал данных на %s", src["ticker"], d)
            continue
        frames.append(out)
        log.info("spot %s: %s строк на %s", src["ticker"], len(out), d)
    if not frames:
        return pd.DataFrame()
    return pd.concat(frames, ignore_index=True)


def diagnose_rvi_path(client: ISSClient, dry_date: str = "2025-06-02") -> str | None:
    """Подтверждение пути истории RVI на живом прогоне (п.6 верификации):
    a) securities/RVI — описание/extended (engine/board/борды из ответа);
    b) engines/stock/markets/index/boards — список досок;
    c) пробы истории по найденным доскам (и без доски), отчёт по каждому кандидату.
    Возвращает рабочий относительный путь или None. Ничего не пишет на диск.
    """
    boards_found: list[str] = []
    try:
        js = client.get_json("securities/RVI", {"iss.only": "description", "iss.meta": "off"}, retries=2)
        desc = js.get("description", {})
        rows = desc.get("data", [])
        kv = {str(r[0]): r[2] for r in rows if isinstance(r, (list, tuple)) and len(r) >= 3}
        log.info("RVI description: ключи %s", ", ".join(sorted(kv)))
        for k, v in kv.items():
            if "BOARD" in k.upper():
                boards_found.append(str(v))
    except Exception as e:  # noqa: BLE001
        log.info("RVI description недоступен: %s", e)
    try:
        js = client.get_json("securities/RVI", {"iss.json": "extended", "iss.meta": "off"}, retries=2)
        bdf = block_to_df(js, prefer=["boards"])
        if not bdf.empty and "BOARDID" in bdf.columns:
            boards_found += [str(x) for x in bdf["BOARDID"].dropna().unique()]
    except Exception as e:  # noqa: BLE001
        log.info("RVI extended недоступен: %s", e)
    try:
        js = client.get_json("engines/stock/markets/index/boards", {"iss.meta": "off"}, retries=2)
        bdf = block_to_df(js, prefer=["boards"])
        if not bdf.empty and "BOARDID" in bdf.columns:
            boards_found += [str(x) for x in bdf["BOARDID"].dropna().unique()]
    except Exception as e:  # noqa: BLE001
        log.info("список досок индексов недоступен: %s", e)
    boards_found = [b for b in dict.fromkeys(boards_found) if b and b != "nan"]
    log.info("RVI: найденные доски-кандидаты: %s", ", ".join(boards_found) or "(пусто)")
    candidates = [INDEX_HISTORY_TMPL.format(secid="RVI")]
    candidates += [f"history/engines/stock/markets/index/boards/{b}/securities/RVI" for b in boards_found]
    candidates += [p for p in RVI_PATHS if p not in candidates]
    path, _js = client.try_paths(candidates, {"from": dry_date, "till": dry_date}, prefer=["history"])
    if path:
        log.info("RVI: рабочий путь истории — %s (поставьте его первым в RVI_PATHS)", path)
    else:
        log.warning("RVI: рабочий путь не найден среди %s — используйте --rvi-csv", candidates)
    return path



def collect_rvi(client: ISSClient, d: str, rvi_csv: str | None = None,
                cache: dict[str, float] | None = None) -> pd.DataFrame:
    """rvi_value на дату: история индекса RVI (CLOSE); fallback — CSV (date,rvi_value).

    cache — предзагруженный диапазон {дата: значение} (load_rvi_range); если задан, сеть не дёргаем.
    """
    if cache is not None:
        if d in cache:
            return pd.DataFrame([{"trade_date": d, "rvi_value": cache[d], "source_path": "range_cache",
                                  "rvi_methodology": rvi_methodology(d)}])
        return pd.DataFrame()
    if rvi_csv:
        rf = pd.read_csv(rvi_csv)
        col_d = pick(rf, "date", "TRADEDATE")
        col_v = pick(rf, "rvi_value", "RVI", "value", "CLOSE")
        if col_d and col_v:
            row = rf[rf[col_d].astype(str).str[:10] == d]
            if len(row):
                return pd.DataFrame([{"trade_date": d, "rvi_value": float(row[col_v].iloc[0]),
                                      "source_path": f"csv:{rvi_csv}", "rvi_methodology": rvi_methodology(d)}])
    path, js = client.try_paths(RVI_PATHS, {"from": d, "till": d}, prefer=["history"])
    if path is None:
        log.warning("RVI: ни один из эндпоинтов-кандидатов не ответил на %s; нужен --rvi-csv или --diagnose-rvi", d)
        return pd.DataFrame()
    df = block_to_df(js, prefer=["history"])
    val_col = pick(df, "CLOSE", "VALUE", "RVI", "LAST")
    out = pd.DataFrame({"trade_date": d,
                        "rvi_value": to_num(df[val_col]) if val_col else float("nan"),
                        "source_path": path, "rvi_methodology": rvi_methodology(d)})
    return out


def _load_rates_csv(rates_csv: str) -> pd.DataFrame:
    """Реализованные ставки ЦБ из пользовательского CSV (экспорт CBR / ручной файл).

    Поддерживает базовый формат date,ruonia,key_rate и распространённые варианты
    экспорта Банка России с русскими заголовками и разделителем ';' / десятичной запятой.
    Точный живой формат экспорта подтвердить на первом прогоне (см. README).
    """
    try:
        with open(rates_csv, encoding="utf-8-sig", errors="ignore") as fh:
            header = fh.readline()
    except OSError:
        header = ""
    sep = ";" if header.count(";") > header.count(",") else ","
    rf = pd.read_csv(rates_csv, sep=sep, encoding="utf-8-sig")
    rf.columns = [str(c).strip().lstrip("\ufeff") for c in rf.columns]
    lowmap = {str(c).lower(): c for c in rf.columns}

    def find(*names: str) -> str | None:
        """Первая присутствующая колонка из списка имён в CSV ставок; None, если ни одной нет."""
        for n in names:
            if n.lower() in lowmap:
                return lowmap[n.lower()]
        return None

    def numcol(col: str | None) -> pd.Series:
        """Числовая серия по имени колонки (без учёта регистра); пустая float-серия, если колонки нет."""
        if col is None:
            return pd.Series(float("nan"), index=rf.index, dtype="float64")
        vals = rf[col]
        if not pd.api.types.is_numeric_dtype(vals):
            vals = (vals.astype(str).str.replace("\xa0", "", regex=False)
                    .str.replace(" ", "", regex=False)
                    .str.replace(",", ".", regex=False))
            vals = vals.replace({"nan": float("nan"), "NaN": float("nan"), "": float("nan"), "-": float("nan")})
        return to_num(vals)

    col_d = find("date", "trade_date", "tradeda", "дата", "datamet", "datemet")
    if col_d is None:
        rf["date"] = pd.NaT
        col_d = "date"
    try:
        parsed_dates = pd.to_datetime(rf[col_d], errors="coerce", format="mixed", dayfirst=True)
    except (TypeError, ValueError):
        parsed_dates = pd.to_datetime(rf[col_d], errors="coerce", dayfirst=True)
    rf["trade_date"] = parsed_dates.dt.strftime("%Y-%m-%d")
    ruonia_col = find("ruonia", "ставка ruonia", "ruonia (%)", "ruo")
    key_col = find("key_rate", "cb_key_rate", "ключевая ставка", "ставка ключевой ставки", "rate")
    rf["ruonia"] = numcol(ruonia_col) if "ruonia" not in rf.columns else numcol("ruonia")
    rf["cb_key_rate"] = numcol(key_col) if "cb_key_rate" not in rf.columns else numcol("cb_key_rate")
    return rf


def collect_rates(client: ISSClient, d: str, rates_csv: str | None,
                  cbr: Any = None) -> pd.DataFrame:
    """rates на дату — ТОЛЬКО реализованные ставки ЦБ (факт до t): SOAP Банка России
    (CBRClient, диапазон кэшируется сборщиком) или CSV-экспорт ЦБ как приоритетный
    источник/дозаполнение. Фьючерсные цены сюда никогда не подмешиваются — ожидания
    живут в отдельной таблице rates_implied. См. README, раздел ставок."""
    ruonia = key_rate = None
    sources: list[str] = []
    if rates_csv and Path(rates_csv).exists():
        rf = _load_rates_csv(rates_csv)
        row = rf[rf["trade_date"] == d]
        if len(row):
            if "ruonia" in row and pd.notna(row["ruonia"].iloc[0]):
                ruonia = row["ruonia"].iloc[0]
                sources.append(f"csv:{rates_csv}")
            if "cb_key_rate" in row and pd.notna(row["cb_key_rate"].iloc[0]):
                key_rate = row["cb_key_rate"].iloc[0]
                sources.append(f"csv:{rates_csv}")
    if cbr is not None:
        day = cbr.get(d)
        if day:
            if ruonia is None or (isinstance(ruonia, float) and pd.isna(ruonia)):
                ruonia = day.get("ruonia")
                if ruonia is not None:
                    sources.append("cbr_soap")
            if key_rate is None or (isinstance(key_rate, float) and pd.isna(key_rate)):
                key_rate = day.get("cb_key_rate")
                if key_rate is not None:
                    sources.append("cbr_soap")
    if ruonia is None and key_rate is None:
        return pd.DataFrame()
    source = "+".join(dict.fromkeys(sources)) or "csv"
    return pd.DataFrame([{"trade_date": d, "ruonia": ruonia, "cb_key_rate": key_rate,
                          "source": source}])


# ---------------------------------------------------------------- rates_implied: ожидания из фьючерсов
# ВАЖНО: эта таблица не история ставок. Цена фьючерса на дату t — только рыночное ожидание
# будущей ставки на горизонте контракта; реализованные RUONIA/KeyRate из неё не восстанавливаются.
# Реализованный факт живёт только в rates (CBR SOAP / CSV ЦБ), сюда он попадает лишь колонками
# current_* / spread_implied_vs_current для сопоставления ожидания с фактом на ту же дату.
CBR_MEETING_DATES_FALLBACK = (
    "2026-02-13", "2026-03-20", "2026-04-24", "2026-06-19", "2026-07-24", "2026-09-11", "2026-10-23", "2026-12-18",
    "2027-02-12", "2027-03-19", "2027-04-30", "2027-06-11", "2027-07-30", "2027-09-10", "2027-10-22", "2027-12-17",
)   # плановые заседания ЦБ по ключевой ставке; источник — календарь ЦБ cbr.ru/dkp/cal_mp/;
    # на проде предпочтительно перекрывать calendar_reference.cbr_meeting_dates из YAML/CSV


def classify_rate_future(secid: Any, shortname: Any = None, underlying_asset: Any = None) -> str | None:
    """Семейство процентного фьючерса по короткому SECID (приоритет), затем SHORTNAME/ASSETCODE.

    Возвращает keyrate | ruonia_average | ruonia_index или None:
    KK* — индекс ключевой ставки; RR*/RUON* — средняя RUONIA за месяц (полный код RUON-*);
    RF* — индекс RUONIA. SECID приоритетнее текста: RFU6 и RUON-9.26 легко перепутать по имени.
    """
    code = str(secid or "").strip().upper().split("_")[0]
    m = RATE_FUTURE_RE.match(code)
    if m:
        return RATE_FUTURE_FAMILY[m.group(1)]
    sn = re.sub(r"[^A-ZА-Я0-9]+", "", str(shortname or "").upper())
    if sn.startswith("KEYRATE") or "КЛЮЧЕВОЙСТАВК" in sn or "КЛЮЧЕВАЯСТАВК" in sn:
        return "keyrate"
    if "ИНДЕКСRUONIA" in sn or "RUONIAИНДЕКС" in sn or re.match(r"^RUONIA\d", sn):
        return "ruonia_index"
    if "СТАВКАRUONIA" in sn or "RUONIAМБ" in sn or re.match(r"^RUON\d", sn):
        return "ruonia_average"
    ua = str(underlying_asset or "").strip().upper()
    if ua in ("KEYRATE", "KK"):
        return "keyrate"
    if ua in ("RUON", "RR"):
        return "ruonia_average"
    if ua in ("RUONIA", "RF"):
        return "ruonia_index"
    return None


def _coerce_meeting_dates(values: Any) -> list[date]:
    """Календарь заседаний ЦБ: значения конфига/CSV (строки, date, datetime) -> отсортированный список date."""
    out: list[date] = []
    for v in values or []:
        if isinstance(v, dict):
            v = v.get("date") or v.get("meeting_date") or v.get("trade_date") or v.get("Дата")
        if v is None or (isinstance(v, float) and pd.isna(v)):
            continue
        if isinstance(v, datetime):
            out.append(v.date())
        elif isinstance(v, date):
            out.append(v)
        else:
            try:
                out.append(date.fromisoformat(str(v)[:10]))
            except ValueError:
                continue
    return sorted(set(out))


def _cbr_meeting_dates(config: dict | None = None, meetings_csv: str | None = None) -> list[date]:
    """Календарь плановых заседаний ЦБ: CSV (--cbr-meetings-csv) > YAML calendar_reference > fallback.

    В YAML даты лежат в calendar_reference.cbr_meeting_dates (или cbr_meeting_dates верхнего уровня).
    Fallback — только 2026–2027 с календаря ЦБ; для других лет календарь нужно дополнять.
    """
    if meetings_csv and Path(meetings_csv).exists():
        try:
            with open(meetings_csv, encoding="utf-8-sig", errors="ignore") as fh:
                header = fh.readline()
            sep = ";" if header.count(";") > header.count(",") else ","
            mf = pd.read_csv(meetings_csv, sep=sep, encoding="utf-8-sig")
            mf.columns = [str(c).strip().lstrip("\ufeff") for c in mf.columns]
            lowmap = {str(c).lower(): c for c in mf.columns}
            col = next((lowmap[n] for n in ("date", "meeting_date", "trade_date", "дата")
                        if n in lowmap), mf.columns[0] if len(mf.columns) else None)
            if col is not None:
                dates = _coerce_meeting_dates(list(mf[col]))
                if dates:
                    return dates
        except Exception as e:  # noqa: BLE001
            log.warning("календарь заседаний ЦБ из CSV %s не прочитан: %s", meetings_csv, e)
    cfg = config or {}
    cal = cfg.get("calendar_reference") or {}
    for values in (cal.get("cbr_meeting_dates"), cal.get("cbr_meetings"), cfg.get("cbr_meeting_dates")):
        dates = _coerce_meeting_dates(values)
        if dates:
            return dates
    return _coerce_meeting_dates(list(CBR_MEETING_DATES_FALLBACK))


def _next_meeting_on_or_after(meetings: list[date], d: date) -> date | None:
    """Ближайшее заседание ЦБ не раньше даты d (bisect по календарю); None, если календарь пуст."""
    i = bisect.bisect_left(meetings, d)
    return meetings[i] if i < len(meetings) else None


def _rates_implied_cfg(config: dict | None) -> dict:
    """Секция rates_implied конфига с дефолтами: допуски кросс-чека RUONIA, пороги ликвидности (только флаги)."""
    cfg: dict = {}
    ri = (((config or {}).get("tables") or {}).get("rates_implied") or {})
    cfg.update(ri.get("liquidity") or {})
    cfg.update(ri.get("selection") or {})
    cfg.update((config or {}).get("rates_implied") or {})   # верхний уровень конфига приоритетнее
    defaults = {"min_volume": 1, "min_open_interest": 1, "min_num_trades": 1,
                # legacy-подсказки ПОТРЕБИТЕЛЮ (жадный режим: сборщик лимиты серий не применяет)
                "max_contracts_keyrate": 2, "max_contracts_ruonia_average": 12,
                "max_contracts_ruonia_index": 4, "ruonia_fwd_tolerance_pp": 2.0}
    return {**defaults, **cfg}


def rate_future_epoch(family: str, trade_date: Any) -> str:
    """Эпоха истории семейства по глубине листинга (не смешивать эпохи в условиях).

    KK/RF до стартовых дат торгов не существуют — строки там только синтетика/ошибка источника.
    RR: граница возобновления торгов 26.06.2025; разрыв перед ней размечается отсутствием строк
    и сменой эпохи, а не добором «дыры». Точную дату остановки подтвердить живым ISS-сканом RR.
    """
    try:
        d = trade_date if isinstance(trade_date, date) and not isinstance(trade_date, datetime) else pd.to_datetime(trade_date).date()
    except Exception:
        return f"{family}_unknown"
    if family == "keyrate":
        return "keyrate_live" if d >= KEYRATE_LIVE_FROM else "keyrate_pre_live"
    if family == "ruonia_index":
        return "ruonia_index_live" if d >= RUONIA_INDEX_LIVE_FROM else "ruonia_index_pre_live"
    if family == "ruonia_average":
        return "ruonia_average_post_resumption" if d >= RUONIA_AVERAGE_RESUMED_DATE else "ruonia_average_pre_resumption"
    return f"{family}_unknown"



def collect_rates_implied(futures: pd.DataFrame, rates_row: pd.DataFrame | None = None,
                          config: dict | None = None, previous_settle: dict[str, float] | None = None,
                          meeting_dates: Any = None, meetings_csv: str | None = None) -> pd.DataFrame:
    """rates_implied из среза futures_snapshot одного торгового дня.

    Фильтр по коротким кодам SECID: KK (KEYRATE), RR/RUON (средняя RUONIA), RF (индекс RUONIA) —
    без обхода по инструментам; сам срез фьючерсов уже собран историей forts ?date=.
    Формулы (% годовых): KK implied_rate=SETTLEPRICE; RUON implied_rate=100-SETTLEPRICE;
    RF — цена есть ожидаемый индекс на экспирацию, прямой ставки НЕ инвертируем (implied_rate=NaN);
    производные: index_change/index_return_pct к предыдущему торговому дню того же SECID и
    форвардная RUONIA из соседней пары RF: ((RF_next/RF_prev)**(365/days_between)-1)*100,
    где days_between — календарные дни между датами исполнения серий (даты — первые торговые дни
    из справочника). Кросс-чек: квартальная RF-форвардная против среднего RR на перекрытии
    (ruonia_fwd_crosscheck_flag при |diff| > ruonia_fwd_tolerance_pp, по умолчанию 2 п.п.).
    spread_implied_vs_current: KK минус текущая ключевая ЦБ, RUON минус текущая RUONIA (факт rates).
    Ролловеры: SECID хранится в каждой строке; settle_change/implied_rate_change считаются только
    внутри той же серии к предыдущему торговому дню. Ряды разных серий подряд не склеивать —
    между сериями сравнивать только в один календарный день (series_rank — срез, не идентификатор).
    """
    empty = pd.DataFrame(columns=RATES_IMPLIED_SCHEMA)
    if futures is None or futures.empty or "secid" not in futures.columns:
        return empty
    cfg = _rates_implied_cfg(config)
    meetings = _coerce_meeting_dates(meeting_dates) if meeting_dates is not None \
        else _cbr_meeting_dates(config, meetings_csv)
    meeting_set = set(meetings)
    prev = {str(k).upper(): v for k, v in (previous_settle or {}).items()}

    def first_rate(col: str) -> float:
        """Первая ставка из rates_row по колонке (key_rate/ruonia) — якорь спредов; NaN при отсутствии данных."""
        if rates_row is None or rates_row.empty or col not in rates_row.columns:
            return float("nan")
        v = rates_row.iloc[0].get(col)
        return float(v) if pd.notna(v) else float("nan")

    current_key, current_ruonia = first_rate("cb_key_rate"), first_rate("ruonia")
    trade_col = "trade_date" if "trade_date" in futures.columns else None
    raw_rows: list[dict] = []
    for _, r in futures.iterrows():
        fam = classify_rate_future(r.get("secid"), r.get("shortname"), r.get("underlying_asset"))
        if fam is None:
            continue
        trade_raw = r.get(trade_col) if trade_col else None
        trade_dt = pd.to_datetime(trade_raw, errors="coerce") if trade_raw is not None else pd.NaT
        if pd.isna(trade_dt):
            continue
        trade_d = trade_dt.date()
        exp_dt = pd.to_datetime(r.get("expiration_date"), errors="coerce")
        exp_d = None if pd.isna(exp_dt) else exp_dt.date()
        if exp_d is not None and exp_d < trade_d:
            continue                      # истёкший контракт — не будущее ожидание
        secid = str(r.get("secid") or "").strip()
        code = secid.upper().split("_")[0]
        m = RATE_FUTURE_RE.match(code)
        prefix = m.group(1) if m else {"keyrate": "KK", "ruonia_average": "RR", "ruonia_index": "RF"}[fam]
        raw_rows.append({"_family": fam, "_trade_d": trade_d, "_exp_d": exp_d, "_secid": secid,
                         "_prefix": prefix, "_row": r})
    if not raw_rows:
        return empty
    # ЖАДНЫЙ РЕЖИМ: все серии каждого семейства, без лимитов сборщика. max_contracts_* в конфиге —
    # подсказка ПОТРЕБИТЕЛЮ (downstream-отбор), сборщик их не применяет.
    raw_rows.sort(key=lambda x: (RATE_FUTURE_ORDER[x["_family"]], x["_exp_d"] is None,
                                 x["_exp_d"] or date.max, x["_secid"].upper()))
    selected: list[dict] = []
    for fam in ("keyrate", "ruonia_average", "ruonia_index"):
        fam_items = [x for x in raw_rows if x["_family"] == fam]
        for rank, x in enumerate(fam_items):
            x["_series_rank"] = rank      # ранг внутри среза дня; идентификатор серии — только SECID
        selected += fam_items

    def _settle_of(item: dict) -> float:
        """Settle-цена процентного фьючерса из служебной строки _row исходного кадра фьючерсов."""
        v = item["_row"].get("settle_price")
        return float(v) if pd.notna(v) else float("nan")

    # Форвардная RUONIA из соседних RF-серий: интервал [exp(prev), exp(next)] пишем на строку prev.
    rf_fwd: dict[str, dict] = {}
    rf_items = [x for x in selected if x["_family"] == "ruonia_index"]
    rr_implied = [(x["_exp_d"], 100.0 - _settle_of(x)) for x in selected
                  if x["_family"] == "ruonia_average" and x["_exp_d"] is not None and pd.notna(_settle_of(x))]
    tol_pp = float(cfg.get("ruonia_fwd_tolerance_pp") or 2.0)
    for a, b in zip(rf_items, rf_items[1:]):
        if a["_exp_d"] is None or b["_exp_d"] is None:
            continue
        days_between = (b["_exp_d"] - a["_exp_d"]).days
        sa, sb = _settle_of(a), _settle_of(b)
        fwd = float(((sb / sa) ** (365.0 / days_between) - 1.0) * 100.0) \
            if days_between > 0 and pd.notna(sa) and pd.notna(sb) and sa > 0 and sb > 0 else float("nan")
        overlap = [imp for exp_d, imp in rr_implied if a["_exp_d"] < exp_d <= b["_exp_d"]]
        rr_avg = float(sum(overlap) / len(overlap)) if overlap else float("nan")
        diff = fwd - rr_avg if pd.notna(fwd) and pd.notna(rr_avg) else float("nan")
        rf_fwd[a["_secid"].upper()] = {
            "implied_ruonia_fwd_pct": fwd, "fwd_period_start": a["_exp_d"].isoformat(),
            "fwd_period_end": b["_exp_d"].isoformat(), "days_between": float(days_between),
            "ruonia_fwd_rr_avg": rr_avg, "ruonia_fwd_diff_pp": diff,
            "ruonia_fwd_crosscheck_flag": bool(pd.notna(diff) and abs(diff) > tol_pp),
        }

    out_rows: list[dict] = []
    for item in selected:
        r, fam = item["_row"], item["_family"]
        secid, trade_d, exp_d = item["_secid"], item["_trade_d"], item["_exp_d"]
        settle = float(r.get("settle_price")) if pd.notna(r.get("settle_price")) else float("nan")
        volume = float(r.get("volume_today")) if pd.notna(r.get("volume_today")) else float("nan")
        oi = float(r.get("open_positions")) if pd.notna(r.get("open_positions")) else float("nan")
        ntrades = float(r.get("num_trades")) if "num_trades" in futures.columns and pd.notna(r.get("num_trades")) else float("nan")
        is_liquid = bool(pd.notna(settle) and pd.notna(volume) and volume >= float(cfg.get("min_volume") or 0)
                         and pd.notna(oi) and oi >= float(cfg.get("min_open_interest") or 0)
                         and (pd.isna(ntrades) or ntrades >= float(cfg.get("min_num_trades") or 0)))
        if fam == "keyrate":
            implied = settle
            spread = implied - current_key if pd.notna(implied) and pd.notna(current_key) else float("nan")
        elif fam == "ruonia_average":
            implied = 100.0 - settle if pd.notna(settle) else float("nan")
            spread = implied - current_ruonia if pd.notna(implied) and pd.notna(current_ruonia) else float("nan")
        else:
            implied = float("nan")      # RF: уровень индекса не инвертируется в ставку напрямую
            spread = float("nan")
        next_meeting = _next_meeting_on_or_after(meetings, trade_d)
        if fam == "keyrate" and exp_d is not None and exp_d in meeting_set:
            target_meeting = exp_d      # KK экспирируется в плановую дату заседания
        else:
            target_meeting = next_meeting
        prev_raw: Any = prev.get(secid.upper())
        prev_settle = float(prev_raw) if pd.notna(prev_raw) else float("nan")
        settle_change = settle - prev_settle if pd.notna(settle) and pd.notna(prev_settle) else float("nan")
        if fam == "keyrate":
            implied_prev = prev_settle
        elif fam == "ruonia_average":
            implied_prev = 100.0 - prev_settle if pd.notna(prev_settle) else float("nan")
        else:
            implied_prev = float("nan")
        implied_change = implied - implied_prev if pd.notna(implied) and pd.notna(implied_prev) else float("nan")
        index_change = settle_change if fam == "ruonia_index" else float("nan")
        index_return = (settle / prev_settle - 1.0) * 100.0 \
            if fam == "ruonia_index" and pd.notna(settle) and pd.notna(prev_settle) and prev_settle > 0 else float("nan")
        fwd_info: dict[str, Any] = rf_fwd.get(secid.upper(), {}) if fam == "ruonia_index" else {}
        out_rows.append({
            "trade_date": trade_d.isoformat(), "secid": secid,
            "shortname": r.get("shortname") if pd.notna(r.get("shortname")) else "",
            "instrument_type": RATE_FUTURE_TYPE[fam], "underlying_asset": RATE_FUTURE_UNDERLYING[fam],
            "short_code_prefix": "RR" if item["_prefix"] == "RUON" else item["_prefix"],
            "settle_price": settle, "volume_today": volume, "num_trades": ntrades, "open_positions": oi,
            "expiration_date": exp_d.isoformat() if exp_d else "",
            "last_trade_date": str(r.get("last_trade_date"))[:10] if pd.notna(r.get("last_trade_date")) else "",
            "implied_rate": implied,
            "implied_ruonia_fwd_pct": fwd_info.get("implied_ruonia_fwd_pct", float("nan")),
            "fwd_period_start": fwd_info.get("fwd_period_start", ""), "fwd_period_end": fwd_info.get("fwd_period_end", ""),
            "days_between": fwd_info.get("days_between", float("nan")),
            "ruonia_fwd_rr_avg": fwd_info.get("ruonia_fwd_rr_avg", float("nan")),
            "ruonia_fwd_diff_pp": fwd_info.get("ruonia_fwd_diff_pp", float("nan")),
            "ruonia_fwd_crosscheck_flag": bool(fwd_info.get("ruonia_fwd_crosscheck_flag", False)),
            "current_key_rate": current_key, "current_ruonia": current_ruonia,
            "spread_implied_vs_current": spread,
            "days_to_expiration": float((exp_d - trade_d).days) if exp_d else float("nan"),
            "next_meeting_date": next_meeting.isoformat() if next_meeting else "",
            "target_meeting_date": target_meeting.isoformat() if target_meeting else "",
            "dte_to_meeting": float((target_meeting - trade_d).days) if target_meeting else float("nan"),
            "dte_to_next_meeting": float((next_meeting - trade_d).days) if next_meeting else float("nan"),
            "index_value": settle if fam == "ruonia_index" else float("nan"),
            "prev_settle_price": prev_settle, "index_change": index_change, "index_return_pct": index_return,
            "series_rank": int(item.get("_series_rank", 0)), "settle_change": settle_change,
            "implied_rate_change": implied_change, "history_epoch": rate_future_epoch(fam, trade_d),
            "is_liquid": is_liquid,
            "is_quote_suspicious": bool(r.get("is_quote_suspicious")) if pd.notna(r.get("is_quote_suspicious")) else False,
            "snapshot_time": r.get("snapshot_time") if pd.notna(r.get("snapshot_time")) else f"{trade_d.isoformat()} 18:30:00",
            "snapshot_basis": r.get("snapshot_basis") if pd.notna(r.get("snapshot_basis")) else "futures_history_evening_clearing_settle",
            "snapshot_phase": r.get("snapshot_phase") if pd.notna(r.get("snapshot_phase")) else "evening_clearing",
            "era": r.get("era") if pd.notna(r.get("era")) else era_of(trade_d.isoformat(), config or {}),
            "source_path": FUTURES_HISTORY_PATH,
        })
    out = pd.DataFrame(out_rows).reindex(columns=RATES_IMPLIED_SCHEMA)
    for c in ["settle_price", "volume_today", "num_trades", "open_positions", "implied_rate",
              "implied_ruonia_fwd_pct", "days_between", "ruonia_fwd_rr_avg", "ruonia_fwd_diff_pp",
              "current_key_rate", "current_ruonia", "spread_implied_vs_current", "days_to_expiration",
              "dte_to_meeting", "dte_to_next_meeting", "index_value", "prev_settle_price",
              "index_change", "index_return_pct", "series_rank", "settle_change", "implied_rate_change"]:
        out[c] = to_num(out[c])
    if "is_liquid" in out.columns:
        out["is_liquid"] = out["is_liquid"].fillna(False).astype(bool)
    if "is_quote_suspicious" in out.columns:
        out["is_quote_suspicious"] = out["is_quote_suspicious"].fillna(False).astype(bool)
    if "ruonia_fwd_crosscheck_flag" in out.columns:
        out["ruonia_fwd_crosscheck_flag"] = out["ruonia_fwd_crosscheck_flag"].fillna(False).astype(bool)
    counts = out.groupby("instrument_type").size().to_dict() if not out.empty else {}
    log.info("rates_implied %s: %d строк %s", out["trade_date"].iloc[0] if not out.empty else "?", len(out), counts)
    return out


def _update_prev_rate_settle(prev: dict[str, float], futures: pd.DataFrame | None) -> dict[str, float]:
    """Предыдущие SETTLEPRICE процентных фьючерсов — база index_change для RF на следующий день."""
    if futures is None or futures.empty or "secid" not in futures.columns:
        return prev
    for _, r in futures.iterrows():
        if classify_rate_future(r.get("secid"), r.get("shortname"), r.get("underlying_asset")) is None:
            continue
        if pd.notna(r.get("settle_price")):
            prev[str(r.get("secid")).strip().upper()] = float(r.get("settle_price"))
    return prev



# ---------------------------------------------------------------- ставки ЦБ: публичный SOAP DailyInfo.asmx
# Источник подтверждён документацией Банка России (cbr.ru/development/dws):
# методы KeyRate(fromDate, ToDate) и Ruonia(fromDate, ToDate) веб-сервиса
# https://www.cbr.ru/DailyInfoWebServ/DailyInfo.asmx (namespace http://web.cbr.ru/).
# Ответ — вложенный XML-датасет: KeyRate -> <KR><DateMet/><Rate/></KR> (только даты смены ставки),
# Ruonia -> <ro><DateMet/><ruo/></ro> (рабочие дни). Формы полей сверены с открытой
# библиотекой cbrapi (mbk-dev/cbrapi), парсер покрыт фикстурами ниже в selftest.

CBR_SOAP_URL = "https://www.cbr.ru/DailyInfoWebServ/DailyInfo.asmx"
CBR_NS = "http://web.cbr.ru/"


def _cbr_envelope(method: str, d0: str, d1: str) -> bytes:
    """SOAP-конверт запроса Банка России: метод (KeyRate/Ruonia) и диапазон дат -> XML в bytes."""
    return (
        '<?xml version="1.0" encoding="utf-8"?>'
        '<soap:Envelope xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"'
        ' xmlns:xsd="http://www.w3.org/2001/XMLSchema"'
        ' xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">'
        f'<soap:Body><{method} xmlns="{CBR_NS}"><fromDate>{d0}</fromDate><ToDate>{d1}</ToDate></{method}>'
        '</soap:Body></soap:Envelope>'
    ).encode("utf-8")


def parse_cbr_dataset(xml_text: str, row_tag: str, value_tag: str) -> list[tuple[str, float]]:
    """Датасет CBR (строка XML внутри SOAP-ответа *Result) -> [(дата, значение % годовых)].

    Числа могут быть с запятой; даты вида 2023-01-01T00:00:00 — берём дату.
    """
    out: list[tuple[str, float]] = []
    if not xml_text:
        return out
    try:
        root = ET.fromstring(xml_text)
    except ET.ParseError:
        return out
    for row in root.iter():
        if row.tag.split("}")[-1] != row_tag:
            continue
        vals = {c.tag.split("}")[-1]: (c.text or "").strip() for c in row}
        dt = vals.get("DateMet", "")[:10]
        v = vals.get(value_tag, "")
        try:
            out.append((dt, float(v.replace(",", "."))))
        except ValueError:
            continue
    return out


class CBRClient:
    """Кэширующий клиент ставок ЦБ: один диапазонный запрос на весь прогон (не per-day)."""

    def __init__(self, timeout: int = 30, retries: int = 3):
        """Клиент SOAP Банка России: таймаут одного вызова и число ретраев."""
        self.timeout, self.retries = timeout, retries
        self._by_date: dict[str, dict[str, float | None]] = {}
        self._span: tuple[str, str] | None = None

    def _call(self, method: str, d0: str, d1: str) -> str:
        """Один SOAP-вызов ЦБ за диапазон дат; возвращает XML-текст ответа (ретраи с бэкоффом)."""
        body = _cbr_envelope(method, d0, d1)
        last_err: Exception | None = None
        for attempt in range(self.retries):
            try:
                req = urllib.request.Request(
                    CBR_SOAP_URL, data=body, method="POST",
                    headers={"Content-Type": "text/xml; charset=utf-8",
                             "SOAPAction": f'"{CBR_NS}{method}"',
                             "User-Agent": "ivs-collector/2.0"})
                with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                    text = resp.read().decode("utf-8", errors="replace")
                root = ET.fromstring(text)
                for el in root.iter():
                    if el.tag.split("}")[-1] == f"{method}Result" and el.text:
                        return el.text
                return text        # неожиданная форма — парсер датасета попытается сам
            except Exception as e:  # noqa: BLE001
                last_err = e
                if attempt < self.retries - 1:
                    time.sleep(min(2 ** attempt, 10))
        raise RuntimeError(f"CBR SOAP {method} недоступен: {last_err}")

    def preload(self, d0: str, d1: str) -> None:
        """Загружает [d0, d1] одним запросом на метод; ключевая ставка — ffill по датам смены,
        RUONIA — значение рабочего дня с ffill на выходные (дата ставки публикуется на след. раб. день)."""
        self._span = (d0, d1)
        series: dict[str, list[tuple[str, float]]] = {
            "cb_key_rate": parse_cbr_dataset(self._call("KeyRate", d0, d1), "KR", "Rate"),
            "ruonia": parse_cbr_dataset(self._call("Ruonia", d0, d1), "ro", "ruo"),
        }
        start = date.fromisoformat(d0) - timedelta(days=31)   # запас для ffill на левом крае
        end = date.fromisoformat(d1)
        state: dict[str, float | None] = {k: None for k in series}
        idx = {k: 0 for k in series}
        cur = start
        while cur <= end:
            ds = cur.isoformat()
            for key, rows in series.items():
                while idx[key] < len(rows) and rows[idx[key]][0] <= ds:
                    state[key] = rows[idx[key]][1]
                    idx[key] += 1
                if cur >= date.fromisoformat(d0):
                    self._by_date.setdefault(ds, {})[key] = state[key]
            cur += timedelta(days=1)
        log.info("CBR ставки: загружено дат %d за [%s..%s]", len(self._by_date), d0, d1)

    def get(self, d: str) -> dict | None:
        """Ставка ЦБ на дату d: точная строка диапазона, иначе ближайшая предыдущая (выходные); None при отсутствии."""
        row = self._by_date.get(d)
        if not row or all(v is None for v in row.values()):
            return None
        return {"ruonia": row.get("ruonia"), "cb_key_rate": row.get("cb_key_rate")}


def _maybe_cbr(args: argparse.Namespace, d0: str, d1: str) -> CBRClient | None:
    """SOAP ЦБ нужен для rates и для дисконтирования премиальных в IV; при недоступности — CSV."""
    args._cbr_cache = None
    if getattr(args, "no_cbr", False):
        return None
    if ("rates" not in args.tables and "rates_implied" not in args.tables
            and (getattr(args, "no_iv", False) or "iv" not in args.tables)):
        return None
    client = CBRClient()
    try:
        client.preload(d0, d1)
    except Exception as e:  # noqa: BLE001
        log.warning("ставки ЦБ недоступны (%s) — останется CSV (--rates-csv) или пустая таблица rates", e)
        return None
    args._cbr_cache = client
    if getattr(args, "rates_csv", None) and Path(args.rates_csv).exists():
        _compare_cbr_csv(client, args.rates_csv)
    return client


def _compare_cbr_csv(client: CBRClient, rates_csv: str) -> None:
    """Сверка первого живого прогона (п.7): API ЦБ против пользовательского CSV —
    первое/последнее общие значения и средняя разница, чтобы поймать сдвиг дат/единиц."""
    try:
        rf = _load_rates_csv(rates_csv)
    except Exception as e:  # noqa: BLE001
        log.warning("сверка CSV ставок: %s", e)
        return
    for ours, theirs in (("ruonia", "ruonia"), ("cb_key_rate", "cb_key_rate")):
        if theirs not in rf.columns:
            continue
        rows = []
        for r in rf.itertuples(index=False):
            d = r._asdict()
            got = client.get(str(d.get("trade_date") or "")[:10])
            if got and pd.notna(d.get(theirs)) and got.get(ours) is not None:
                rows.append((str(d["trade_date"])[:10], float(d[theirs]), float(got[ours])))
        if not rows:
            log.info("сверка ставок %s: общих дат с CSV нет", ours)
            continue
        diffs = [abs(a - b) for _dt, a, b in rows]
        log.info("сверка ставок %s vs CSV: дат %d, первая %s (API %.2f / CSV %.2f), последняя %s (API %.2f / CSV %.2f), средняя |diff| %.3f п.п.",
                 ours, len(rows), rows[0][0], rows[0][2], rows[0][1], rows[-1][0], rows[-1][2], rows[-1][1],
                 sum(diffs) / len(diffs))


def load_rvi_range(client: ISSClient, d0: str, d1: str, rvi_csv: str | None) -> dict[str, float]:
    """RVI за диапазон одним запросом (или из CSV): {дата: значение}. Пустой {} = источники молчат."""
    if rvi_csv and Path(rvi_csv).exists():
        rf = pd.read_csv(rvi_csv)
        col_d, col_v = pick(rf, "date", "TRADEDATE"), pick(rf, "rvi_value", "RVI", "value", "CLOSE")
        if col_d and col_v:
            return {str(a)[:10]: float(b) for a, b in zip(rf[col_d], rf[col_v]) if pd.notna(b)}
        log.warning("RVI CSV %s: нет нужных колонок (date, rvi_value)", rvi_csv)
    path, js = client.try_paths(RVI_PATHS, {"from": d0, "till": d1}, prefer=["history"])
    if path is None:
        return {}
    df = block_to_df(js, prefer=["history"])
    val_col = pick(df, "CLOSE", "VALUE", "RVI", "LAST")
    dcol = pick(df, "TRADEDATE", "date")
    if not val_col or not dcol:
        return {}
    return {str(a)[:10]: float(b) for a, b in zip(df[dcol], to_num(df[val_col])) if pd.notna(b)}



# ---------------------------------------------------------------- live-режим
def _now_msk() -> datetime:
    """Текущий момент в МСК (UTC+3 фиксированным сдвигом, без tzdata)."""
    return datetime.now(MSK)


def _upper_cols(df: pd.DataFrame) -> pd.DataFrame:
    """Копия DataFrame с именами колонок в верхнем регистре — сопоставление с колонками ISS без учёта регистра."""
    df = df.copy()
    df.columns = [str(c).upper() for c in df.columns]
    return df


def collect_statistics_optionboard(client: ISSClient, asset: str) -> pd.DataFrame:
    """Statistics-доска актива: ближайшие серии, OI по инструментам (без bid/offer).

    Колонки ответа фиксируем в логе (DEBUG) — точный состав не подтверждён документацией,
    маппинг ниже защитный (SECID + OPENPOSITION/VOLUME кандидатами).
    """
    path = OPTBOARD_STATS_TMPL.format(asset=asset)
    try:
        js = client.get_json(path, {"iss.meta": "off"})
    except Exception as e:  # noqa: BLE001
        log.warning("optionboard statistics %s: %s", asset, e)
        return pd.DataFrame()
    df = _upper_cols(block_to_df(js))
    if df.empty:
        log.info("optionboard statistics %s: пусто", asset)
        return df
    log.debug("optionboard statistics %s: колонки %s", asset, list(df.columns))
    return df


def _calc_series_codes(client: ISSClient, asset: str) -> list[tuple[str, str]]:
    """Список серий option-calc по активу: [(optionseries_code, дата экспирации)]."""
    path = f"{OPTCALC_BASE}/assets/{asset}/optionseries"
    try:
        payload = client.get_json(path, {"iss.meta": "off"}, raw=True)
    except Exception as e:  # noqa: BLE001
        log.warning("option-calc серии %s: %s", asset, e)
        return []
    rows = payload if isinstance(payload, list) else None
    if rows is None and isinstance(payload, dict):
        for k in ("data", "optionseries", "series"):
            if isinstance(payload.get(k), list):
                rows = payload[k]
                break
    if not rows:
        return []
    df = _upper_cols(pd.DataFrame(rows))
    code_col = pick(df, "OPTIONSERIES_CODE", "OPTION_SERIES_CODE", "CODE", "NAME", "SERIES_CODE")
    if not code_col:
        return []
    exp_col = pick(df, "EXPIRING_DATE", "EXPIRATION_DATE", "EXPIREDATE")
    out = []
    for r in df.itertuples(index=False):
        d = r._asdict()
        out.append((str(d[code_col]), str(d[exp_col])[:10] if exp_col and pd.notna(d.get(exp_col)) else ""))
    return out


def collect_calc_boards(client: ISSClient, asset: str, wanted_expirations: set[str]) -> pd.DataFrame:
    """Доски option-calc по сериям актива: греки/IV/теорцена (volatility в API — проценты).

    Ответ GET .../optionseries/{code}/optionboard: {"call": [OptionBoardRow], "put": [...]}.
    """
    series_codes = _calc_series_codes(client, asset)
    if wanted_expirations:
        filtered = [(c, e) for c, e in series_codes if not e or e in wanted_expirations]
        series_codes = filtered or series_codes
    frames = []
    for code, _exp in series_codes:   # жадный режим: все серии актива, без среза [:20]
        path = f"{OPTCALC_BASE}/assets/{asset}/optionseries/{code}/optionboard"
        try:
            payload = client.get_json(path, {"iss.meta": "off"}, raw=True)
        except Exception as e:  # noqa: BLE001
            log.warning("option-calc доска %s/%s: %s", asset, code, e)
            continue
        if not isinstance(payload, dict):
            continue
        for side_key, cp in (("call", "CALL"), ("put", "PUT")):
            rows = payload.get(side_key)
            if rows:
                f = _upper_cols(pd.DataFrame(rows))
                f["_CALC_CALLPUT"] = cp
                frames.append(f)
    if not frames:
        return pd.DataFrame()
    out = pd.concat(frames, ignore_index=True)
    log.info("option-calc %s: греки по %d строкам досок", asset, len(out))
    return out


def _add_missing_live_rows(out: pd.DataFrame, asset: str, secids: set[str]) -> pd.DataFrame:
    """Жадный live-мерж: SECID, пришедшие только из statistics/option-calc, добавляются строками
    в срез (остальные поля — как у базовой доски; отсутствующее — NaN; разбор кода — enrich позже)."""
    if not secids:
        return out
    new = pd.DataFrame({"secid": sorted(secids)}).reindex(columns=out.columns)
    new["secid"] = sorted(secids)
    if "underlying_asset" in out.columns:
        new["underlying_asset"] = str(asset)
    for c in ("trade_date", "snapshot_time", "snapshot_basis", "snapshot_phase", "era"):
        if c in out.columns and len(out):
            new[c] = out[c].iloc[0]
    log.info("live-мерж %s: добавлено строк только из досок: %d", asset, len(new))
    return pd.concat([out, new], ignore_index=True)


def _merge_live_boards(client: ISSClient, out: pd.DataFrame, assetcodes: list[str] | None) -> pd.DataFrame:
    """Live-мерж досок (верификация п.5, жадный режим): marketdata даёт BID/OFFER/LAST/объём,
    statistics optionboard — OI ближайших серий, option-calc — греки/IV/теорцену любой серии.
    Серии — ВСЕ, которые отдаёт хотя бы один источник: SECID, отсутствующие в базовой доске,
    добавляются строками; каждая строка получает source (statistics / option-calc / merged /
    marketdata). Доски без OI/грек дополняют только пустые ячейки."""
    if out.empty or "secid" not in out.columns:
        return out
    out = out.copy()
    if "source" not in out.columns:
        out["source"] = pd.Series([None] * len(out), index=out.index, dtype=object)
    assets = assetcodes or sorted({str(a) for a in out.get("underlying_asset", pd.Series(dtype=str)).dropna().unique()})
    for asset in assets:
        if not asset or asset == "nan":
            continue
        # --- OI из statistics-доски; SECID только из statistics добавляем строками (жадный режим)
        stats = collect_statistics_optionboard(client, asset)
        stats_ids: set[str] = set()
        if not stats.empty and "SECID" in stats.columns:
            stats_ids = {str(x).upper() for x in stats["SECID"].dropna().unique()}
            out = _add_missing_live_rows(out, asset, stats_ids - {str(x).upper() for x in out["secid"].dropna().unique()})
            oi_col = pick(stats, "OPENPOSITION", "OPEN_POSITION", "OPENPOSITIONS")
            vol_col = pick(stats, "VOLTODAY", "VOLUME")
            smap = stats.drop_duplicates("SECID").set_index(stats["SECID"].astype(str).str.upper())
            if oi_col:
                add = out["secid"].astype(str).str.upper().map(to_num(smap[oi_col])).rename("_oi_stats")
                m = out["open_positions"].isna() & add.notna() if "open_positions" in out else add.notna()
                out.loc[m, "open_positions"] = add[m]
            if vol_col and "volume_today" in out:
                addv = out["secid"].astype(str).str.upper().map(to_num(smap[vol_col])).rename("_vol_stats")
                m = out["volume_today"].isna() & addv.notna()
                out.loc[m, "volume_today"] = addv[m]
        # --- греки/IV/теорцена из option-calc по ВСЕМ сериям актива (жадный режим;
        # раньше — только экспирации базовой доски); SECID только из option-calc добавляем строками
        calc = collect_calc_boards(client, asset, set())
        calc_ids: set[str] = set()
        if not calc.empty and "SECID" in calc.columns:
            calc_ids = {str(x).upper() for x in calc["SECID"].dropna().unique()}
            out = _add_missing_live_rows(out, asset, calc_ids - {str(x).upper() for x in out["secid"].dropna().unique()})
            cmap = calc.drop_duplicates("SECID").set_index(calc["SECID"].astype(str).str.upper())
            key = out["secid"].astype(str).str.upper()
            for ours, theirs in [("delta", "DELTA"), ("gamma", "GAMMA"), ("vega", "VEGA"), ("theta", "THETA")]:
                if theirs in cmap.columns and ours in out.columns:
                    vals = to_num(key.map(cmap[theirs])) if theirs in cmap else pd.Series(float("nan"), index=out.index)
                    m = out[ours].isna() & vals.notna()
                    out.loc[m, ours] = vals[m]
            if "THEORPRICE" in cmap.columns and "theor_price" in out.columns:
                vals = to_num(key.map(cmap["THEORPRICE"]))
                m = out["theor_price"].isna() & vals.notna()
                out.loc[m, "theor_price"] = vals[m]
            if "VOLATILITY" in cmap.columns and "iv_exchange" in out.columns:
                vals = to_num(key.map(cmap["VOLATILITY"])) / 100.0     # в API — проценты
                m = out["iv_exchange"].isna() & vals.notna()
                out.loc[m, "iv_exchange"] = vals[m]
            if "STRIKE" in cmap.columns and "strike" in out.columns:
                vals = to_num(key.map(cmap["STRIKE"]))
                m = out["strike"].isna() & vals.notna()
                out.loc[m, "strike"] = vals[m]
        # --- source по наличию SECID в досках (жадный режим)
        if stats_ids or calc_ids:
            mine = out["underlying_asset"].astype(str) == str(asset)
            kk = out["secid"].astype(str).str.upper()
            def _src_for(k: str) -> str:
                """Источник live-строки по наличию secid в statistics/option-calc: statistics, option-calc или merged."""
                s_, c_ = k in stats_ids, k in calc_ids
                return "merged" if s_ and c_ else "statistics" if s_ else "option-calc" if c_ else "marketdata"
            out.loc[mine, "source"] = [_src_for(k) for k in kk[mine]]
    return out



def collect_options_live(client: ISSClient, config: dict, directory: pd.DataFrame,
                         series_dir: pd.DataFrame, assetcodes: list[str] | None = None) -> pd.DataFrame:
    """Текущий срез доски: BID/OFFER, LAST, VOLTODAY, OPENPOSITION + справочный блок.

    Путь [П]: engines/futures/markets/options/securities?iss.only=securities,marketdata
    (по одному активу — параметр assets=ASSETCODE, как в боевом рабочем коде).
    Коэффициент 15-минутной задержки бесплатных данных ISS учитывайте при интерпретации.
    """
    now = _now_msk()
    frames = []
    paths = [(None, OPTIONS_BOARD_PATH)]
    if assetcodes:
        paths = [(a, OPTIONS_BOARD_PATH) for a in assetcodes]
    for asset, path in paths:
        params = {"iss.only": "securities,marketdata", "iss.meta": "off"}
        if asset:
            params["assets"] = asset
        try:
            js = client.get_json(path, params)
        except Exception as e:  # noqa: BLE001
            log.warning("options live (%s): %s", asset or "вся доска", e)
            continue
        frames.append(merged_blocks(js, ["securities", "marketdata"]))
    df = pd.concat([f for f in frames if not f.empty], ignore_index=True) if frames else pd.DataFrame()
    if df.empty:
        log.warning("options live: пустая доска (вне сессии?)")
        return pd.DataFrame(columns=OPTIONS_SCHEMA)

    out = pd.DataFrame({"trade_date": now.date().isoformat(),
                        "secid": df.get("SECID", ""), "shortname": df.get("SHORTNAME", "")})
    out["best_bid"] = no_zero(col_num(df, "BID", "BESTBID"))
    out["best_ask"] = no_zero(col_num(df, "OFFER", "BESTASK", "ASK"))
    out["last_price"] = no_zero(col_num(df, "LAST", "LASTPRICE"))
    tcol = pick(df, "TIME", "LASTTRADETIME", "UPDATETIME")
    out["last_trade_time"] = df[tcol] if tcol else float("nan")
    out["settle_price"] = col_num(df, "SETTLEPRICE_CLR", "SETTLEPRICE")   # расчётная последнего клиринга
    out["theor_price"] = col_num(df, "THEOR_PRICE", "THEORPRICE", "THEORYPRICE")
    out["iv_exchange"] = col_num(df, "VOLATILITY", "VOLA", "IV")
    for c, cands in [("delta", ["DELTA"]), ("gamma", ["GAMMA"]), ("vega", ["VEGA"]), ("theta", ["THETA"])]:
        out[c] = col_num(df, *cands)     # в публичной выдаче marketdata обычно отсутствуют -> NaN
    out["num_trades"] = col_num(df, "NUMTRADES")
    out["volume_today"] = col_num(df, "VOLTODAY", "VOLUME")
    out["open_positions"] = col_num(df, "OPENPOSITION", "OPENPOSITIONS")
    out["underlying_settle_price"] = col_num(df, "UNDERLYINGSETTLEPRICE")
    out["central_strike"] = col_num(df, "CENTRALSTRIKE")
    out["underlying_type"] = df[pick(df, "UNDERLYINGTYPE")] if pick(df, "UNDERLYINGTYPE") else float("nan")
    out["strike"] = col_num(df, "STRIKE")
    ecol = pick(df, "LASTTRADEDATE", "EXPIREDATE", "EXPIRATIONDATE")
    out["expiration_date"] = df[ecol].astype(str).str[:10] if ecol else float("nan")
    out["expiration_is_approx"] = out["expiration_date"].isna()
    out["callput"] = col_num(df, "OPTIONTYPE") if pick(df, "OPTIONTYPE") else ""
    if pick(df, "OPTIONTYPE"):
        out["callput"] = df[pick(df, "OPTIONTYPE")]
    out["underlying_asset"] = df[pick(df, "ASSETCODE")] if pick(df, "ASSETCODE") else float("nan")
    out["underlying_future"] = df[pick(df, "UNDERLYINGASSET")] if pick(df, "UNDERLYINGASSET") else float("nan")
    out["snapshot_time"] = now.strftime("%Y-%m-%d %H:%M:%S")
    out["snapshot_basis"] = "live_board_delayed15min"
    out["snapshot_phase"] = snapshot_phase(now)
    out["iv_mismatch_flag"] = False
    _attach_raw(out, df, OPTIONS_LIVE_CONSUMED)
    # мерж досок: OI — statistics optionboard, греки/IV/теорцена — option-calc (п.5 верификации)
    if not getattr(client, "_no_board_merge", False):
        out = _merge_live_boards(client, out, assetcodes)
    if "source" not in out.columns or out["source"].isna().all():
        out["source"] = "marketdata"
    log.info("options live: строк %d, с дельтой %d, с биржевой IV %d",
             len(out), int(out["delta"].notna().sum()) if "delta" in out else 0,
             int(out["iv_exchange"].notna().sum()) if "iv_exchange" in out else 0)
    # справочник доски уже в ответе — используем его как directory (без лишнего запроса)
    dir_src = directory if directory is not None and not directory.empty else df
    out = _enrich_options(out, dir_src, series_dir, now.date().isoformat(), config)
    out["is_halted"] = out["best_bid"].isna() & out["best_ask"].isna()
    return _finalize_options(out)


def collect_futures_live(client: ISSClient, config: dict, assetcodes: list[str] | None = None) -> pd.DataFrame:
    """Текущие котировки фьючерсов (securities+marketdata): BID/OFFER/LAST — форвард для moneyness."""
    now = _now_msk()
    params = {"iss.only": "securities,marketdata", "iss.meta": "off"}
    try:
        js = client.get_json(FUTURES_BOARD_PATH, params)
    except Exception as e:  # noqa: BLE001
        log.warning("futures live: %s", e)
        return pd.DataFrame(columns=FUTURES_SCHEMA)
    df = merged_blocks(js, ["securities", "marketdata"])
    if df.empty:
        return pd.DataFrame(columns=FUTURES_SCHEMA)
    out = pd.DataFrame({"trade_date": now.date().isoformat(),
                        "secid": df.get("SECID", ""), "shortname": df.get("SHORTNAME", "")})
    out["best_bid"] = no_zero(col_num(df, "BID", "BESTBID"))
    out["best_ask"] = no_zero(col_num(df, "OFFER", "BESTASK", "ASK"))
    out["last_price"] = no_zero(col_num(df, "LAST", "LASTPRICE"))
    out["settle_price"] = col_num(df, "SETTLEPRICE_CLR", "SETTLEPRICE", "LASTSETTLEPRICE")
    out["settle_price_rub"] = col_num(df, "SETTLEPRICE_RUB")
    out["high_bid"] = no_zero(col_num(df, "HIGHBID"))
    out["low_offer"] = no_zero(col_num(df, "LOWOFFER"))
    out["swap_rate"] = col_num(df, "SWAPRATE")
    out["last_trade_date"] = df[pick(df, "LASTTRADEDATE")].astype(str).str[:10] if pick(df, "LASTTRADEDATE") else float("nan")
    for c in ["open", "high", "low"]:
        out[c] = no_zero(col_num(df, c.upper()))
    out["close"] = no_zero(col_num(df, "LAST"))
    out["volume_today"] = col_num(df, "VOLTODAY", "VOLUME")
    out["num_trades"] = col_num(df, "NUMTRADES")
    out["open_positions"] = col_num(df, "OPENPOSITION", "OPENPOSITIONS")
    parsed = out["secid"].map(lambda s: parse_future_code(str(s), out["trade_date"].iloc[0])).apply(pd.Series)
    ecol = pick(df, "LASTTRADEDATE", "LASTDELDATE", "EXPIREDATE")
    out["expiration_date"] = df[ecol].astype(str).str[:10] if ecol else parsed[1]
    out["expiration_is_approx"] = pd.Series(ecol is None, index=out.index)
    acol = pick(df, "ASSETCODE")
    out["underlying_asset"] = (df[acol].map(canonical_asset) if acol else parsed[0].map(canonical_asset))
    out["underlying_asset"] = out["underlying_asset"].fillna(parsed[0].map(canonical_asset))
    out["snapshot_time"] = now.strftime("%Y-%m-%d %H:%M:%S")
    out["snapshot_basis"] = "live_board_delayed15min"
    out["snapshot_phase"] = snapshot_phase(now)
    out["era"] = out["trade_date"].map(lambda t: era_of(str(t), config))
    _attach_raw(out, df, FUTURES_LIVE_CONSUMED)
    res = _finalize_futures(_futures_sanity(out))
    res.attrs["iss_rows"] = len(df)
    return res


# ---------------------------------------------------------------- модуль пересчёта IV (Black-76 / Black-Scholes)
# EOD-история ISS не отдаёт IV и греки. Считаем сами:
#  - margined_futures (американские на фьючерс): Black-76 по форварду F без дисконтирования
#    (DF=1; вариационная маржа — премии как таковой нет). Американскость в settle-ценах
#    биржа уже учитывает своей моделью; Black-76 — стандартная аппроксимация, см. README.
#  - premium (европейские на спот): та же формула по форварду F=S*exp((r-q)T) с дисконтом
#    DF=exp(-rT); q=0 (дивидендная доходность не моделируется, для акций это оговорка README).
# Решатель: Ньютон по веге внутри бисеционной вилки [1e-4, 5.0], ценовой eps=1e-6.
IV_SIGMA_LO, IV_SIGMA_HI, IV_PRICE_EPS = 1e-4, 5.0, 1e-6
IV_MISMATCH_PP = 0.02          # расхождение с биржевой IV > 2 п.п. -> карантин (data_quality)


def _norm_cdf(x: float) -> float:
    """Стандартная нормальная функция распределения через math.erf — база Black-76."""
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def _norm_pdf(x: float) -> float:
    """Плотность стандартного нормального распределения — база греков Black-76."""
    return math.exp(-0.5 * x * x) / math.sqrt(2.0 * math.pi)


def _d1d2(F: float, K: float, T: float, sigma: float) -> tuple[float, float]:
    """d1 и d2 модели Блэка-76 по форварду F, страйку K, времени T в годах и волатильности sigma."""
    v = sigma * math.sqrt(T)
    d1 = (math.log(F / K) + 0.5 * v * v) / v
    return d1, d1 - v


def black_price(F: float, K: float, T: float, sigma: float, is_call: bool, discount: float = 1.0) -> float:
    """Цена по Black-76 (discount=1 — маржируемые; discount=exp(-rT) и F=форвард — премиальные)."""
    if F <= 0 or K <= 0 or T <= 0:
        return float("nan")
    if sigma <= 0:
        return discount * max((F - K) if is_call else (K - F), 0.0)
    d1, d2 = _d1d2(F, K, T, sigma)
    if is_call:
        return discount * (F * _norm_cdf(d1) - K * _norm_cdf(d2))
    return discount * (K * _norm_cdf(-d2) - F * _norm_cdf(-d1))


def black_greeks(F: float, K: float, T: float, sigma: float, is_call: bool,
                 discount: float = 1.0, rate: float = 0.0) -> dict[str, float]:
    """delta/gamma/vega/theta. theta — в пунктах в день (аннуализированная /365).

    Для премиальных (discount<1) дельта здесь — по форварду F; дельта по споту в compute
    пересчитывается отдельно (для call N(d1), put N(d1)-1 — без изменений, т.к. dF/dS=exp((r-q)T)
    сокращается с дисконтом при q=0 ровно до этих выражений).
    """
    if sigma <= 0 or T <= 0 or F <= 0 or K <= 0:
        return {"delta": float("nan"), "gamma": float("nan"), "vega": float("nan"), "theta": float("nan")}
    d1, d2 = _d1d2(F, K, T, sigma)
    v = sigma * math.sqrt(T)
    delta = discount * (_norm_cdf(d1) if is_call else -_norm_cdf(-d1))
    gamma = discount * _norm_pdf(d1) / (F * v)
    vega = discount * F * _norm_pdf(d1) * math.sqrt(T)
    theta_year = -discount * F * _norm_pdf(d1) * sigma / (2.0 * math.sqrt(T)) + rate * black_price(F, K, T, sigma, is_call, discount)
    return {"delta": delta, "gamma": gamma, "vega": vega, "theta": theta_year / 365.0}


def solve_iv(price: float, F: float, K: float, T: float, is_call: bool,
             discount: float = 1.0, eps: float = IV_PRICE_EPS) -> float | None:
    """IV из цены: Ньютон по веге + бисекция в вилке. None, если цены ниже внутренней
    стоимости или выше цены при sigma=500% (арбитраж/протухшая котировка)."""
    if price is None or any(pd.isna(x) for x in (price, F, K, T)) or F <= 0 or K <= 0 or T <= 0 or price <= 0:
        return None
    intrinsic = black_price(F, K, T, 0.0, is_call, discount)
    if price <= intrinsic + 1e-12:
        return None
    lo, hi = IV_SIGMA_LO, IV_SIGMA_HI
    f_lo = black_price(F, K, T, lo, is_call, discount) - price
    f_hi = black_price(F, K, T, hi, is_call, discount) - price
    if f_lo > 0 or f_hi < 0:
        return None
    sigma = 0.25 if lo < 0.25 < hi else (lo + hi) / 2
    for _ in range(200):
        px = black_price(F, K, T, sigma, is_call, discount)
        diff = px - price
        if abs(diff) <= eps or (hi - lo) < 1e-10:
            return sigma
        if diff > 0:
            hi = sigma
        else:
            lo = sigma
        d1, _ = _d1d2(F, K, T, sigma)
        vega = discount * F * _norm_pdf(d1) * math.sqrt(T)
        cand = sigma - diff / vega if vega > 1e-12 else (lo + hi) / 2
        sigma = cand if lo < cand < hi else (lo + hi) / 2
    return sigma if lo < sigma < hi else None


def _parity_forwards(options: pd.DataFrame) -> dict[tuple, float]:
    """Форвард из паритета маржируемых: F = медиана(K + C - P) по страйкам с обеими ценами settle.
    Запасной путь, когда фьючерс той же серии в снимке отсутствует."""
    out: dict[tuple, float] = {}
    m = options[(options["contract_kind"] == "margined_futures") & options["settle_price"].notna()
                & (options["settle_price"] > 0) & options["strike"].notna()]
    if m.empty:
        return out
    for (asset, exp), g in m.groupby(["underlying_asset", "expiration_date"], dropna=False):
        piv = g.pivot_table(index="strike", columns="callput", values="settle_price", aggfunc="first").dropna()
        if len(piv) < 2 or "CALL" not in piv.columns or "PUT" not in piv.columns:
            continue
        und = g["underlying_settle_price"].median() if "underlying_settle_price" in g else float("nan")
        fwd = piv.index.to_numpy() + piv["CALL"].to_numpy() - piv["PUT"].to_numpy()
        if pd.notna(und) and und > 0:
            keep = (piv.index.to_numpy() > 0.8 * und) & (piv.index.to_numpy() < 1.25 * und)
            if keep.sum() >= 2:
                fwd = fwd[keep]
        out[(asset, exp)] = float(pd.Series(fwd).median())
    return out


def _futures_forward_map(futures: pd.DataFrame) -> dict[str, float]:
    """SECID фьючерса -> цена форварда: settle (EOD) > середина BID/OFFER > LAST (live)."""
    out: dict[str, float] = {}
    if futures is None or futures.empty:
        return out
    for r in futures.itertuples(index=False):
        d = r._asdict()
        v = d.get("settle_price")
        if v is None or (isinstance(v, float) and pd.isna(v)):
            bid, ask = d.get("best_bid"), d.get("best_ask")
            v = (bid + ask) / 2 if pd.notna(bid) and pd.notna(ask) and bid > 0 and ask > 0 else d.get("last_price")
        if v is not None and not (isinstance(v, float) and pd.isna(v)) and v > 0:
            out[str(d.get("secid"))] = float(v)
    return out


def _day_rate(rates_row: pd.DataFrame | None, config: dict) -> tuple[float, str]:
    """Ставка для премиальных (десятичная доля): ключевая ЦБ > RUONIA > конфиг > 0."""
    if rates_row is not None and not rates_row.empty:
        r = rates_row.iloc[0]
        for col in ("cb_key_rate", "ruonia"):
            if col in rates_row.columns and pd.notna(r.get(col)):
                return float(r[col]) / 100.0, col
    return float((config or {}).get("discount_rate_default", 0.0)), "config_default"


def compute_iv_snapshot(options: pd.DataFrame, futures: pd.DataFrame,
                        spot: pd.DataFrame | None, rates_row: pd.DataFrame | None,
                        config: dict) -> pd.DataFrame:
    """Таблица iv_snapshot: IV по bid/ask/mid/settle + дельта + маска cell_valid + карантин.

    Форвард F: маржируемые — settle/котировка базового фьючерса той же серии (тот же торговый
    день), fallback — паритет по settle тех же опционов; премиальные — спот из underlying_spot
    (ключ underlying_spot_ticker, напр. GAZP) или UNDERLYINGSETTLEPRICE, F=S*exp(rT).
    """
    cols = ["trade_date", "secid", "underlying_asset", "underlying_future", "underlying_spot_ticker",
            "callput", "strike", "expiration_date", "expiration_is_approx", "series_type",
            "contract_kind", "exercise_style", "dte", "forward", "forward_source", "moneyness",
            "rate_used", "rate_source", "settle_price", "settle_price_day", "best_bid", "best_ask", "mid_price",
            "iv_bid", "iv_ask", "iv_mid", "iv_settle", "iv_settlepriceday", "iv_primary", "iv_exchange", "theor_price",
            "delta", "gamma", "vega", "theta", "iv_mismatch_flag", "suspicious_iv", "is_liquid", "is_near_expiry",
            "cell_valid", "invalid_reason", "snapshot_time", "snapshot_phase", "era"]
    if options is None or options.empty:
        return pd.DataFrame(columns=cols)
    rate, rate_source = _day_rate(rates_row, config)
    fwd_map = _futures_forward_map(futures)
    parity = _parity_forwards(options)
    spot_close: dict[str, float] = {}
    if spot is not None and not spot.empty and "close" in spot.columns:
        for r in spot.itertuples(index=False):
            d = r._asdict()
            if pd.notna(d.get("close")) and float(d["close"]) > 0:
                spot_close[str(d.get("ticker"))] = float(d["close"])
                canon = canonical_asset(d.get("ticker"))
                if canon:
                    spot_close.setdefault(canon, float(d["close"]))
    near_days = int(((config or {}).get("tenor_window") or {}).get("near_expiration_drop_days",
                                                                   TENOR_DEFAULTS["near_drop_days"]))
    liq_cfg = {**LIQUIDITY_DEFAULTS, **((config or {}).get("liquidity") or {})}
    rows = []
    exp_dt_all = pd.to_datetime(options["expiration_date"], errors="coerce") \
        if "expiration_date" in options else pd.Series(pd.NaT, index=options.index)
    td_dt_all = pd.to_datetime(options["trade_date"], errors="coerce") \
        if "trade_date" in options else pd.Series(pd.NaT, index=options.index)
    for i, r in enumerate(options.itertuples(index=False)):
        d = r._asdict()
        reasons = []
        F = float("nan")
        fwd_source = ""
        exp = str(d.get("expiration_date") or "")[:10]
        dte = (exp_dt_all.iloc[i] - td_dt_all.iloc[i]).days \
            if pd.notna(exp_dt_all.iloc[i]) and pd.notna(td_dt_all.iloc[i]) else None
        T = dte / 365.0 if dte is not None and dte > 0 else None
        is_call = str(d.get("callput") or "").upper() == "CALL"
        K = d.get("strike")
        discount = 1.0
        if d.get("contract_kind") == "premium":
            S = spot_close.get(str(d.get("underlying_spot_ticker") or "")) \
                or spot_close.get(str(d.get("underlying_asset") or "")) \
                or (float(d["underlying_settle_price"]) if pd.notna(d.get("underlying_settle_price")) else None)
            if S and T:
                discount = math.exp(-rate * T)
                F = S * math.exp(rate * T)
                fwd_source = "spot"
            else:
                reasons.append("нет спота для премиального опциона")
        else:
            uf = str(d.get("underlying_future") or "")
            if uf in fwd_map:
                F, fwd_source = fwd_map[uf], "futures_settle_or_mid"
            elif (d.get("underlying_asset"), exp) in parity:
                F, fwd_source = parity[(d.get("underlying_asset"), exp)], "put_call_parity"
            elif pd.notna(d.get("underlying_settle_price")) and float(d.get("underlying_settle_price") or 0) > 0:
                F, fwd_source = float(d["underlying_settle_price"]), "underlying_settle_price"
            else:
                reasons.append("нет форварда: фьючерс серии не найден и паритет не строится")
        if T is None:
            reasons.append("dte<=0 или нет экспирации")
        if pd.isna(K) or d.get("callput") not in ("CALL", "PUT"):
            reasons.append("нет страйка/стороны")
        bid, ask = d.get("best_bid"), d.get("best_ask")
        mid = (bid + ask) / 2 if pd.notna(bid) and pd.notna(ask) and bid > 0 and ask > 0 else float("nan")
        ivs: dict[str, float | None] = {"iv_bid": None, "iv_ask": None, "iv_mid": None, "iv_settle": None}
        greeks = {"delta": float("nan"), "gamma": float("nan"), "vega": float("nan"), "theta": float("nan")}
        if not reasons and F and not pd.isna(F) and T:
            for key, px in [("iv_bid", bid), ("iv_ask", ask), ("iv_mid", mid),
                            ("iv_settle", d.get("settle_price"))]:
                ivs[key] = solve_iv(px, F, float(K), T, is_call, discount) \
                    if pd.notna(px) and px > 0 else None
            primary = ivs["iv_mid"] if ivs["iv_mid"] is not None else ivs["iv_settle"]
            if primary is not None:
                greeks = black_greeks(F, float(K), T, primary, is_call, discount, rate if discount < 1 else 0.0)
            else:
                reasons.append("цена не даёт IV (ниже внутренней/выше рынка)")
        else:
            primary = None
        # бенчмарк EOD: IV из SETTLEPRICEDAY (теорцена дневного клиринга) против IV из SETTLEPRICE
        iv_spd = solve_iv(float(d["settle_price_day"]), F, float(K), T, is_call, discount) \
            if pd.notna(d.get("settle_price_day")) and float(d.get("settle_price_day") or 0) > 0 and F and not pd.isna(F) and T else None
        suspicious_iv = bool(ivs["iv_settle"] is not None and iv_spd is not None
                             and abs(ivs["iv_settle"] - iv_spd) > IV_MISMATCH_PP)
        iv_ex = d.get("iv_exchange")
        mismatch = False
        if primary is not None and pd.notna(iv_ex):
            mismatch = abs(primary - float(iv_ex)) > IV_MISMATCH_PP
        elif primary is not None and pd.notna(d.get("theor_price")) and float(d.get("theor_price") or 0) > 0 and T:
            iv_theor = solve_iv(float(d["theor_price"]), F, float(K), T, is_call, discount)
            if iv_theor is not None:
                mismatch = abs(primary - iv_theor) > IV_MISMATCH_PP
        is_liquid = bool(d.get("is_liquid")) if pd.notna(d.get("is_liquid")) else False
        delta_ok = pd.notna(greeks["delta"]) and liq_cfg["delta_min"] <= abs(greeks["delta"]) <= liq_cfg["delta_max"]
        cell_valid = bool(primary is not None and F and not pd.isna(F) and dte is not None
                          and dte > near_days and is_liquid and delta_ok and not mismatch and not suspicious_iv)
        if primary is not None:
            if not is_liquid:
                reasons.append("неликвиден по фильтрам ликвидности")
            if dte is not None and dte <= near_days:
                reasons.append(f"dte<={near_days} (окно у экспирации)")
            if not delta_ok:
                reasons.append("дельта вне [0.05,0.95]")
            if mismatch:
                reasons.append("карантин: своя IV против биржевой расходится >2 п.п.")
            if suspicious_iv:
                reasons.append("suspicious_iv: IV(settle) против IV(SETTLEPRICEDAY) >2 п.п.")
        fwd_val = float(F) if F and not pd.isna(F) else float("nan")
        rows.append({
            "trade_date": d.get("trade_date"), "secid": d.get("secid"),
            "underlying_asset": d.get("underlying_asset"), "underlying_future": d.get("underlying_future"),
            "underlying_spot_ticker": d.get("underlying_spot_ticker"),
            "callput": d.get("callput"), "strike": K, "expiration_date": exp or None,
            "expiration_is_approx": bool(d.get("expiration_is_approx")) if pd.notna(d.get("expiration_is_approx")) else True,
            "series_type": d.get("series_type"), "contract_kind": d.get("contract_kind"),
            "exercise_style": d.get("exercise_style"), "dte": dte, "forward": fwd_val,
            "forward_source": fwd_source,
            "moneyness": math.log(float(K) / fwd_val) if fwd_val and pd.notna(K) and K > 0 else float("nan"),
            "rate_used": rate if d.get("contract_kind") == "premium" else 0.0,
            "rate_source": rate_source if d.get("contract_kind") == "premium" else "",
            "settle_price": d.get("settle_price"), "settle_price_day": d.get("settle_price_day"),
            "best_bid": bid, "best_ask": ask, "mid_price": mid,
            "iv_bid": ivs["iv_bid"], "iv_ask": ivs["iv_ask"], "iv_mid": ivs["iv_mid"],
            "iv_settle": ivs["iv_settle"], "iv_settlepriceday": iv_spd, "iv_primary": primary,
            "iv_exchange": float(iv_ex) if pd.notna(iv_ex) else float("nan"),
            "theor_price": d.get("theor_price"), **greeks,
            "iv_mismatch_flag": bool(mismatch), "suspicious_iv": suspicious_iv, "is_liquid": is_liquid,
            "is_near_expiry": bool(dte is not None and dte <= near_days),
            "cell_valid": cell_valid, "invalid_reason": "; ".join(reasons),
            "snapshot_time": d.get("snapshot_time"), "snapshot_phase": d.get("snapshot_phase"),
            "era": d.get("era"),
        })
    iv = pd.DataFrame(rows, columns=cols)
    for c in ["strike", "forward", "moneyness", "settle_price", "best_bid", "best_ask", "mid_price",
              "iv_bid", "iv_ask", "iv_mid", "iv_settle", "iv_settlepriceday", "iv_primary", "iv_exchange", "theor_price",
              "delta", "gamma", "vega", "theta", "dte"]:
        iv[c] = to_num(iv[c])
    return iv


def build_validity_mask(iv: pd.DataFrame) -> pd.DataFrame:
    """Маска валидности ячеек сетки (derived_tensors.masks): широкая таблица
    expiration_date x {CALL|PUT:страйк} -> 0/1 (cell_valid). По активам режется вызывающим."""
    if iv is None or iv.empty:
        return pd.DataFrame()
    g = iv.copy()
    g["cell_valid"] = g["cell_valid"].fillna(False).astype(int)
    wide = g.pivot_table(index="expiration_date", columns=["callput", "strike"],
                         values="cell_valid", aggfunc="max", fill_value=0)
    wide.columns = [f"{cp}:{float(k):g}" for cp, k in wide.columns]
    return wide.reset_index()


def _log_iv_quality(iv: pd.DataFrame) -> None:
    """Контроль качества IV против биржевой (там, где есть): медиана расхождения в п.п."""
    if iv is None or iv.empty:
        return
    for asset, g in iv.groupby(iv["underlying_asset"].fillna("(нет)")):
        both = g[g["iv_primary"].notna() & g["iv_exchange"].notna()]
        msg = f"iv_snapshot {asset}: {len(g)} строк, валидных ячеек {int(g['cell_valid'].sum())}, карантин {int(g['iv_mismatch_flag'].sum())}"
        if "suspicious_iv" in g.columns:
            msg += f", suspicious_iv {int(g['suspicious_iv'].sum())}"
        if len(both):
            med = float((both["iv_primary"] - both["iv_exchange"]).abs().median()) * 100
            msg += f", медианное |своя-IV − IV биржи| = {med:.2f} п.п. по {len(both)} страйкам"
        spd = g[g["iv_settle"].notna() & g.get("iv_settlepriceday", pd.Series(dtype=float)).notna()] \
            if "iv_settlepriceday" in g.columns else g.iloc[0:0]
        if len(spd):
            med2 = float((spd["iv_settle"] - spd["iv_settlepriceday"]).abs().median()) * 100
            msg += f", медианное |IV(settle) − IV(SETTLEPRICEDAY)| = {med2:.2f} п.п. по {len(spd)} страйкам"
        log.info(msg)


# ---------------------------------------------------------------- сохранение
def save_partition(df: pd.DataFrame, out_dir: Path, table: str, d: str,
                   asset: str | None = None, force: bool = True) -> Path | None:
    """Партиция data/raw/{таблица}/date=YYYY-MM-DD/{asset}._all.{parquet|csv}.

    Атомарно: запись во временный файл в том же каталоге + os.replace —
    повторный запуск за тот же день перезаписывает партицию целиком, дублей нет.
    (force сохранён для совместимости CLI; перезапись теперь всегда атомарная.)
    """
    if df is None or df.empty:
        return None
    parts = [table, f"date={d}"]
    if asset:
        parts.append(f"{asset}")
    ext = "parquet" if HAS_PA else "csv"
    target = out_dir.joinpath(*parts) / f"{'_' if asset else ''}{asset or 'all'}.{ext}"
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(f".{target.name}.tmp{os.getpid()}")
    try:
        if HAS_PA:
            df.to_parquet(tmp, index=False)
        else:
            df.to_csv(tmp, index=False, encoding="utf-8")
        os.replace(tmp, target)
    finally:
        if tmp.exists():
            tmp.unlink()
    return target


def group_and_save(df: pd.DataFrame, out_dir: Path, table: str, d: str,
                   asset_col: str | None = None, force: bool = True) -> int:
    """Сохраняет срез; при asset_col — по активам. ЖАДНЫЙ РЕЖИМ: одна полная таблица,
    никаких *_liquid дублей — отбор по ликвидности делает потребитель флагами."""
    n = 0
    if df is None or df.empty:
        return 0
    if asset_col:
        for asset, g in df.groupby(asset_col, dropna=False):
            if save_partition(g, out_dir, table, d, str(asset), force) is not None:
                n += 1
    elif save_partition(df, out_dir, table, d, None, force) is not None:
        n += 1
    return n


def log_coverage(table: str, d: str, df: pd.DataFrame) -> None:
    """Честное покрытие: строк всего / ликвидных, по активам."""
    if df is None or df.empty:
        log.info("%s %s: пусто", table, d)
        return
    msg = f"{table} {d}: {len(df)} строк"
    if "is_liquid" in df.columns:
        msg += f", ликвидных {int(df['is_liquid'].fillna(False).sum())}"
    if "is_quote_suspicious" in df.columns:
        msg += f", подозрительных цен {int(df['is_quote_suspicious'].fillna(False).sum())}"
    log.info(msg)
    if "underlying_asset" in df.columns:
        for asset, g in df.groupby(df["underlying_asset"].fillna("(нет актива)")):
            liq = int(g["is_liquid"].fillna(False).sum()) if "is_liquid" in g.columns else len(g)
            log.info("  %s: %s — %d строк, ликвидных %d", table, asset, len(g), liq)


# ---------------------------------------------------------------- конфиг
def load_config(path: str | None) -> dict:
    """Читает ddpm_ivs_dataset_spec.yaml; нет файла или PyYAML — пустой конфиг (дефолты в коде)."""
    if path and Path(path).exists() and yaml is not None:
        with open(path, encoding="utf-8") as f:
            return yaml.safe_load(f) or {}
    log.info("YAML-конфиг не найден — работаю со встроенными значениями по умолчанию")
    return {}


def _load_directories(client: ISSClient, config: dict, assets_filter: list[str] | None = None,
                      need_series: bool = True) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Справочники один раз на прогон: опционы, фьючерсы, серии (текущая доска; для EOD-истории
    обогащение истёкших инструментов ограничено парсером кодов — см. README, раздел ограничений).

    Серии нужны только активам с опционами и только когда собираются опции/IV: фьючерсные
    ASSETCODE без опционов (KK/RR/RF/MXI/...) их не требуют. При assets_filter (CLI --assets)
    серии тянутся только по этим активам — иначе сотни запросов по всему рынку."""
    opt_dir = load_board_directory(client, OPTIONS_BOARD_PATH)
    fut_dir = load_board_directory(client, FUTURES_BOARD_PATH)
    asset_codes = set()
    if need_series and not opt_dir.empty and "ASSETCODE" in opt_dir.columns:
        asset_codes = {str(a) for a in opt_dir["ASSETCODE"].dropna().unique()}
        if assets_filter:
            asset_codes &= {str(a) for a in assets_filter}
    series_dir = load_series_directory(client, sorted(asset_codes)) if asset_codes else pd.DataFrame()
    log.info("справочники: опционы=%d, фьючерсы=%d, серии=%d (активов: %d)",
             len(opt_dir), len(fut_dir), len(series_dir), len(asset_codes))
    return opt_dir, fut_dir, series_dir


# ---------------------------------------------------------------- прогоны
def _report_row(report: list[dict], d: str, table: str, df: pd.DataFrame | None, reason: str = "",
                expected: int | None = None) -> None:
    """Строка run_report.csv: дата, таблица, rows/expected_rows/liquid_rows, статус и причина пропуска."""
    n = 0 if df is None else len(df)
    liq = int(df["is_liquid"].fillna(False).sum()) if df is not None and not df.empty and "is_liquid" in df.columns else 0
    report.append({"trade_date": d, "table": table, "rows": n,
                   "expected_rows": int(expected) if expected else None, "liquid_rows": liq,
                   "status": "ok" if n else "skipped", "reason": reason})


def _collect_history_frames(client, ds, args, tables, config, opt_dir, fut_dir, series_dir, report):
    """Фьючерсы и опционы за один торговый день; IV включён — фьючерсы нужны даже без таблицы futures."""
    futures = pd.DataFrame(columns=FUTURES_SCHEMA)
    options = pd.DataFrame(columns=OPTIONS_SCHEMA)
    assetcodes = [a.strip() for a in (args.assets or "").split(",") if a.strip()] or [None]
    iv_on = "iv" in tables or not getattr(args, "no_iv", False)
    exp_fut = exp_opt = 0
    fut_asset_codes = list(assetcodes)
    if "rates_implied" in tables and None not in fut_asset_codes:
        fut_asset_codes.append(None)   # KK/RR/RF нужны целиком, без фильтра --assets по Si/RI/...
    if "futures" in tables or iv_on or "rates_implied" in tables:
        frames = []
        for ac in fut_asset_codes:
            try:
                frames.append(collect_futures_history(client, ds, fut_dir, config, ac))
            except Exception as e:  # noqa: BLE001
                log.warning("futures %s asset=%s: %s", ds, ac, e)
                _report_row(report, ds, "futures_snapshot", None, f"asset={ac}: {e}")
        exp_fut = sum(int(f.attrs.get("iss_rows", len(f))) for f in frames)
        if frames:
            futures = pd.concat(frames, ignore_index=True)
            if len(fut_asset_codes) > 1 and {"trade_date", "secid"} <= set(futures.columns):
                futures = futures.drop_duplicates(subset=["trade_date", "secid"], keep="first")
        futures = _finalize_futures(apply_liquidity_filters(futures, config))
        if exp_fut:
            log.info("%s futures: ISS строк %d, в срезе %d (жадный режим: без отбора)", ds, exp_fut, len(futures))
    if "options" in tables or iv_on:
        frames = []
        for ac in assetcodes:
            try:
                frames.append(collect_options_history(client, ds, opt_dir, series_dir, config, ac))
            except Exception as e:  # noqa: BLE001
                log.warning("options %s asset=%s: %s", ds, ac, e)
                _report_row(report, ds, "options_snapshot", None, f"asset={ac}: {e}")
        exp_opt = sum(int(f.attrs.get("iss_rows", len(f))) for f in frames)
        if frames:
            options = pd.concat(frames, ignore_index=True)
        options = apply_liquidity_filters(options, config)
        if exp_opt:
            log.info("%s options: ISS строк %d, в срезе %d (жадный режим: без отбора)", ds, exp_opt, len(options))
        options = map_option_to_future(options, futures)
        options = _finalize_options(options)
    return futures, options, iv_on, {"futures_snapshot": exp_fut, "options_snapshot": exp_opt}


def _save_iv(iv: pd.DataFrame, out_dir: Path, ds: str, args) -> None:
    """iv_snapshot по активам + маски валидности; флаг карантина — обратно в options_snapshot."""
    if iv is None or iv.empty:
        return
    group_and_save(iv, out_dir, "iv_snapshot", ds, "underlying_asset", args.force)
    for asset, g in iv.groupby(iv["underlying_asset"].fillna("(нет)")):
        mask = build_validity_mask(g)
        if not mask.empty:
            save_partition(mask, out_dir, "iv_validity_mask", ds, str(asset), args.force)
    _log_iv_quality(iv)


def _apply_mismatch_to_options(options: pd.DataFrame, iv: pd.DataFrame) -> pd.DataFrame:
    """Подмешивает IV-столбцы iv_snapshot (iv_own/iv_exchange/iv_diff/iv_mismatch_flag) в options_snapshot по secid; пересчитывает is_far_wing."""
    if options is None or options.empty or iv is None or iv.empty:
        return options
    flag = iv.drop_duplicates("secid").set_index("secid")["iv_mismatch_flag"]
    options = options.copy()
    options["iv_mismatch_flag"] = options["secid"].map(flag).fillna(False).astype(bool)
    if "delta" in iv.columns:
        dmap = iv.drop_duplicates("secid").set_index("secid")["delta"]
        options["delta"] = options["secid"].map(dmap)
        options = _ensure_greedy_flags(options)   # is_far_wing по свежей дельте
    return options


def _partition_done(out_dir: Path, table: str, ds: str, asset: str | None = None) -> bool:
    """Партиция таблицы на месте и непуста (для --skip-existing): как laid_out в save_partition."""
    base = Path(out_dir) / table / f"date={ds}"
    path = (base / asset / f"_{asset}.parquet") if asset else (base / "all.parquet")
    return path.exists() and path.stat().st_size > 0


def _date_fully_collected(out_dir: Path, ds: str, tables: list[str],
                          assets_filter: list[str] | None, fut_assets_all: list[str]) -> bool:
    """Все ли запрошенные таблицы за дату уже собраны (--skip-existing; backfill «дырами»).

    Для futures/options партиции идут по активам: требуемые активы — фильтр --assets,
    иначе все активы справочника фьючерсов этого прогона. rates_implied/rates/rvi лежат
    одним all.parquet. Хотя бы одной таблицы не хватает — дату собираем (идемпотентная
    перезапись существующих партиций при этом безопасна).
    """
    assets: list[str | None] = []
    assets.extend(assets_filter or fut_assets_all or [])
    if not assets:
        assets = [None]
    for table in tables:
        if table in ("futures", "options"):
            tname = "futures_snapshot" if table == "futures" else "options_snapshot"
            if not all(_partition_done(out_dir, tname, ds, a) for a in assets):
                return False
        elif table == "rates_implied":
            if not _partition_done(out_dir, "rates_implied", ds):
                return False
        elif table == "spot":
            if not list((Path(out_dir) / "underlying_spot" / f"date={ds}").rglob("*.parquet")):
                return False
        elif table == "rvi":
            if not _partition_done(out_dir, "rvi", ds):
                return False
        elif table == "rates":
            if not _partition_done(out_dir, "rates", ds):
                return False
    return True


def run_eod(client: ISSClient, args: argparse.Namespace, config: dict) -> None:
    """EOD-прогон: справочники один раз, история по датам --from..--till, идемпотентная атомарная запись партиций."""
    out_dir = Path(args.out)
    d0 = date.fromisoformat(args.from_date)
    d1 = date.fromisoformat(args.till_date)
    tables = args.tables
    _assets = [a.strip() for a in (args.assets or "").split(",") if a.strip()]
    _need_series = "options" in tables or ("iv" in tables or not getattr(args, "no_iv", False))
    opt_dir, fut_dir, series_dir = _load_directories(client, config, _assets or None, _need_series)
    _fut_asset_col = "underlying_asset" if "underlying_asset" in fut_dir.columns else \
        "ASSETCODE" if "ASSETCODE" in fut_dir.columns else None
    fut_assets_all = sorted({str(a) for a in fut_dir[_fut_asset_col].dropna().unique()}) if _fut_asset_col else []
    _maybe_cbr(args, args.from_date, args.till_date)
    if "rvi" in tables:
        args._rvi_cache = load_rvi_range(client, args.from_date, args.till_date, getattr(args, "rvi_csv", None))
    report: list[dict] = []
    prev_rate_settle: dict[str, float] = {}
    meeting_dates = _cbr_meeting_dates(config, getattr(args, "cbr_meetings_csv", None)) \
        if "rates_implied" in tables else []
    d = d0
    while d <= d1:
        ds = d.isoformat()
        log.info("=== %s ===", ds)
        if getattr(args, "skip_existing", False) and _date_fully_collected(
                out_dir, ds, tables, _assets or None, fut_assets_all):
            log.info("=== %s === пропущено (--skip-existing: партиции уже собраны)", ds)
            for _t in tables:
                _report_row(report, ds, _t, None, "skip-existing: партиции уже на месте")
            d += timedelta(days=1)
            continue
        futures, options, iv_on, expected = _collect_history_frames(
            client, ds, args, tables, config, opt_dir, fut_dir, series_dir, report)
        spot = pd.DataFrame()
        if "spot" in tables or iv_on:
            spot = collect_spot_history(client, ds, config)
            if "spot" in tables:
                save_partition(spot, out_dir, "underlying_spot", ds)
                _report_row(report, ds, "underlying_spot", spot,
                            "" if not spot.empty else "все источники недоступны/пусты")
        rates_row = pd.DataFrame()
        if "rates" in tables or iv_on or "rates_implied" in tables:
            rates_row = collect_rates(client, ds, args.rates_csv, cbr=getattr(args, "_cbr_cache", None))
            if "rates" in tables:
                save_partition(rates_row, out_dir, "rates", ds)
                _report_row(report, ds, "rates", rates_row,
                            "" if not rates_row.empty else "нет источника ставок (CBR/CSV)")
        if "rates_implied" in tables:
            rates_implied = collect_rates_implied(futures, rates_row, config, prev_rate_settle,
                                                  meeting_dates=meeting_dates)
            save_partition(rates_implied, out_dir, "rates_implied", ds)
            log_coverage("rates_implied", ds, rates_implied)
            _report_row(report, ds, "rates_implied", rates_implied,
                        "" if not rates_implied.empty else "нет фьючерсов KK/RR/RF в futures_snapshot дня")
            prev_rate_settle = _update_prev_rate_settle(prev_rate_settle, futures)
        iv = pd.DataFrame()
        if iv_on and not options.empty:
            iv = compute_iv_snapshot(options, futures, spot, rates_row, config)
            options = _apply_mismatch_to_options(options, iv)
        if "futures" in tables:
            group_and_save(futures, out_dir, "futures_snapshot", ds, "underlying_asset", args.force)
            log_coverage("futures_snapshot", ds, futures)
            _report_row(report, ds, "futures_snapshot", futures,
                        "" if not futures.empty else "история пуста (нет торгов/выходной)",
                        expected=expected.get("futures_snapshot"))
        if "options" in tables:
            group_and_save(options, out_dir, "options_snapshot", ds, "underlying_asset", args.force)
            log_coverage("options_snapshot", ds, options)
            _report_row(report, ds, "options_snapshot", options,
                        "" if not options.empty else "история пуста (нет торгов/выходной)",
                        expected=expected.get("options_snapshot"))
        if iv_on:
            _save_iv(iv, out_dir, ds, args)
            _report_row(report, ds, "iv_snapshot", iv,
                        "" if not iv.empty else "опции пусты — IV считать не из чего")
        if "rvi" in tables:
            rvi = collect_rvi(client, ds, getattr(args, "rvi_csv", None), cache=getattr(args, "_rvi_cache", None))
            save_partition(rvi, out_dir, "rvi", ds)
            _report_row(report, ds, "rvi", rvi, "" if not rvi.empty else "RVI недоступен (нужен --rvi-csv)")
        d += timedelta(days=1)
    _write_report(out_dir, report)


def _live_snapshot_once(client: ISSClient, args: argparse.Namespace, config: dict) -> None:
    """Один live-срез досок (statistics + option-calc) «прямо сейчас»; партиции — на сегодня.

    Каденцию между срезами задаёт вызывающий: внешний планировщик (single-shot) или
    _live_daemon (--live-loop) с персистентным пейсингом.
    """
    out_dir = Path(args.out)
    now = _now_msk()
    ds = now.date().isoformat()
    log.info("live-срез %s, фаза клиринга: %s (МСК)", now.strftime("%Y-%m-%d %H:%M:%S"), snapshot_phase(now))
    _assets_live = [a.strip() for a in (args.assets or "").split(",") if a.strip()]
    _need_series_live = "options" in args.tables or ("iv" in args.tables
                                                     or not getattr(args, "no_iv", False))
    _, _, series_dir = _load_directories(client, config, _assets_live or None, _need_series_live)
    _maybe_cbr(args, ds, ds)
    if "rvi" in args.tables:
        args._rvi_cache = load_rvi_range(client, ds, ds, getattr(args, "rvi_csv", None))
    assetcodes = [a.strip() for a in (args.assets or "").split(",") if a.strip()] or None
    report: list[dict] = []
    iv_on = "iv" in args.tables or not getattr(args, "no_iv", False)
    fut = pd.DataFrame(columns=FUTURES_SCHEMA)
    if "futures" in args.tables or iv_on or "rates_implied" in args.tables:
        fut = collect_futures_live(client, config, None if "rates_implied" in args.tables else assetcodes)
        fut = _finalize_futures(apply_liquidity_filters(fut, config))
    spot = collect_spot_history(client, ds, config) if ("spot" in args.tables or iv_on) else pd.DataFrame()
    rates_row = collect_rates(client, ds, args.rates_csv, cbr=getattr(args, "_cbr_cache", None)) \
        if ("rates" in args.tables or iv_on or "rates_implied" in args.tables) else pd.DataFrame()
    if "rates_implied" in args.tables:
        rates_implied = collect_rates_implied(
            fut, rates_row, config, {}, meetings_csv=getattr(args, "cbr_meetings_csv", None))
        save_partition(rates_implied, out_dir, "rates_implied", ds)
        log_coverage("rates_implied", ds, rates_implied)
        _report_row(report, ds, "rates_implied", rates_implied)
    if "futures" in args.tables:
        group_and_save(fut, out_dir, "futures_snapshot", ds, "underlying_asset", args.force)
        log_coverage("futures_snapshot", ds, fut)
        _report_row(report, ds, "futures_snapshot", fut)
    if "options" in args.tables or iv_on:
        opts = collect_options_live(client, config, pd.DataFrame(), series_dir, assetcodes)
        opts = apply_liquidity_filters(opts, config)
        opts = map_option_to_future(opts, fut)
        opts = _finalize_options(opts)
        iv = compute_iv_snapshot(opts, fut, spot, rates_row, config) if iv_on else pd.DataFrame()
        opts = _apply_mismatch_to_options(opts, iv)
        if "options" in args.tables:
            group_and_save(opts, out_dir, "options_snapshot", ds, "underlying_asset", args.force)
            log_coverage("options_snapshot", ds, opts)
            _report_row(report, ds, "options_snapshot", opts)
        if iv_on:
            _save_iv(iv, out_dir, ds, args)
            _report_row(report, ds, "iv_snapshot", iv)
    if "spot" in args.tables:
        save_partition(spot, out_dir, "underlying_spot", ds)
    if "rvi" in args.tables:
        rvi = collect_rvi(client, ds, getattr(args, "rvi_csv", None), cache=getattr(args, "_rvi_cache", None))
        save_partition(rvi, out_dir, "rvi", ds)
        _report_row(report, ds, "rvi", rvi)
    if "rates" in args.tables:
        save_partition(rates_row, out_dir, "rates", ds)
        _report_row(report, ds, "rates", rates_row)
    _write_report(out_dir, report)


def _live_state_path(out_dir: Path) -> Path:
    """Файл состояния live-демона (<out>/.live_state.json): время последнего цикла.

    Персистентный пейсинг: интервал между циклами выдерживается и после рестарта
    процесса — демон не может случайно «постучаться» к ISS чаще разрешённого.
    """
    return Path(out_dir) / ".live_state.json"


def _live_state_read(out_dir: Path) -> dict:
    """Читает состояние демона; битый/отсутствующий файл — пустое состояние (не падаем)."""
    try:
        return json.loads(_live_state_path(out_dir).read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001 — состояние не должно ронять демон
        return {}


def _live_state_write(out_dir: Path, state: dict) -> None:
    """Пишет состояние демона атомарно (tmp + os.replace), как партиции данных."""
    path = _live_state_path(out_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(json.dumps(state), encoding="utf-8")
    os.replace(tmp, path)


def _live_daemon(client: ISSClient, args: argparse.Namespace, config: dict) -> None:
    """Цикл live-демона: срез -> пауза по расписанию состояния -> повтор.

    Пауза между циклами — не менее ``live_interval_s`` от старта прошлого цикла
    (с учётом простоя до рестарта процесса, по .live_state.json). После сигналов
    троттлинга — ISSBlockedError из среза или исчерпанный счётчик провалов клиента
    (коллекторы могут проглотить исключение) — пауза BLOCK_COOLDOWN_S (15 мин),
    счётчик breaker'а сбрасывается, демон продолжается: бан не умирает процесс,
    а ставит его на выдержку. Завершение — по ``live_cycles`` (0 = бесконечно)
    или Ctrl-C; партиции атомарны, дублей не будет в любом случае.
    """
    out_dir = Path(args.out)
    interval = max(0.0, float(getattr(args, "live_interval_s", 60) or 0))
    max_cycles = int(getattr(args, "live_cycles", 0) or 0)
    state = _live_state_read(out_dir)
    cycle = 0
    while max_cycles <= 0 or cycle < max_cycles:
        last_ts = float(state.get("last_cycle_ts") or 0.0)
        if last_ts:
            wait = interval - (time.time() - last_ts)
            if wait > 0:
                log.info("live-демон: пауза по расписанию %.0f c (min cycle %.0f c)", wait, interval)
                time.sleep(wait)
        state["last_cycle_ts"] = time.time()
        _live_state_write(out_dir, state)
        cycle += 1
        log.info("live-демон: цикл %d%s", cycle, f"/{max_cycles}" if max_cycles else "")
        blocked = False
        try:
            _live_snapshot_once(client, args, config)
        except ISSBlockedError as e:
            log.warning("live-демон: %s", e)
            blocked = True
        except RuntimeError as e:
            # Транспорт исчерпал ретраи, но breaker не сорвался ("ISS недоступен после N
            # попыток"): демон не умирает трейсбеком — тот же кулдаун, что при троттлинге
            # (аудит 2027-01-02). Программные ошибки (KeyError и т.п.) по-прежнему фатальны.
            log.warning("live-демон: срез не собрался (%s) — пауза %.0f мин", e, BLOCK_COOLDOWN_S / 60)
            blocked = True
        except KeyboardInterrupt:
            log.info("live-демон: остановлен оператором на цикле %d", cycle)
            return
        if client._breaker_tripped():
            blocked = True   # коллекторы могли проглотить ISSBlockedError — проверяем счётчик
        if blocked:
            state["blocks"] = int(state.get("blocks") or 0) + 1
            _live_state_write(out_dir, state)
            log.warning("live-демон: похоже на троттлинг ISS (блок %d) — пауза %.0f мин",
                        state["blocks"], BLOCK_COOLDOWN_S / 60)
            try:
                time.sleep(BLOCK_COOLDOWN_S)
            except KeyboardInterrupt:
                log.info("live-демон: остановлен оператором во время паузы")
                return
            client._outcomes.clear()   # после кулдауна начинаем с чистого окна
            continue
        state["blocks"] = 0
        _live_state_write(out_dir, state)
    log.info("live-демон: выполнено циклов %d, завершение по лимиту", cycle)


def run_live(client: ISSClient, args: argparse.Namespace, config: dict) -> None:
    """Live-режим: single-shot по умолчанию; с --live-loop — демон (_live_daemon).

    Single-shot — один срез на вызов (каденцию задаёт внешний планировщик — cron).
    Демон — циклы с персистентным пейсингом и авто-кулдауном после троттлинга;
    состояние в <out>/.live_state.json переживает рестарт процесса.
    """
    if not getattr(args, "live_loop", False):
        _live_snapshot_once(client, args, config)
        return
    _live_daemon(client, args, config)


def _write_report(out_dir: Path, report: list[dict]) -> None:
    """Сводка прогона: пропущенные дни и причины — в run_report.csv + компактный вывод в лог."""
    if not report:
        return
    out_dir.mkdir(parents=True, exist_ok=True)
    frame = pd.DataFrame(report, columns=["trade_date", "table", "rows", "expected_rows", "liquid_rows", "status", "reason"])
    path = out_dir / "run_report.csv"
    frame.to_csv(path, index=False, encoding="utf-8")
    skipped = frame[frame["status"] == "skipped"]
    log.info("Сводка прогона -> %s: строк таблиц %d, пропусков %d", path, len(frame), len(skipped))
    for r in skipped.itertuples(index=False):
        log.warning("пропущено: %s %s — %s", r.trade_date, r.table, r.reason or "нет данных")


# ---------------------------------------------------------------- selftest (офлайн)
def selftest() -> None:
    # --- коды фьючерсов (реальные SECID)
    """Офлайн-проверки без сети: парсеры кодов, Black-76/IV, rates_implied, жадный режим, circuit breaker — на фейковом ISS."""
    cases_fut = [("RIH6", "RI", "2026-03-31", "2026-01-05"), ("SiZ4", "Si", "2024-12-31", "2024-06-03"),
                 ("GMKR6", "GMKR", None, "2026-01-05"), ("BRJ6", "BR", "2026-04-30", "2026-01-05"),
                 ("SiH6_2016", "Si", "2016-03-31", "2016-01-01")]
    for code, asset, exp, ref in cases_fut:
        asset_got, exp_got = parse_future_code(code, ref)
        assert asset_got == asset, f"{code}: {asset_got} != {asset}"
        assert exp_got == exp, f"{code}: {exp_got} != {exp}"

    # --- коды опционов: реальные SECID с рынка (проверено по данным ISS/биржевой документации)
    # краткий формат FORTS: {префикс}{страйк}[K]{месяц A-L call / M-X put}{год}[недельная]
    o = parse_option_code("Si72500BC4", "2024-01-15")   # Si, B=марж., C=мар call, страйк 72500, 2024
    assert (o["underlying_asset"], o["callput"], o["strike"]) == ("Si", "CALL", 72500.0), o
    assert o["expiration_date"] == "2024-03-21" and o["contract_kind_hint"] == "margined_futures", o  # 3-й чт мар 2024
    o = parse_option_code("RI120000BL5D", "2025-11-03")  # L=дек call, 5=2025, D=4-я неделя
    assert (o["underlying_asset"], o["callput"], o["strike"], o["is_weekly"]) == ("RI", "CALL", 120000.0, True), o
    assert o["expiration_date"] == "2025-12-25", o       # 4-й четверг дек 2025
    o = parse_option_code("GD3600BL6", "2026-01-12")     # золото: дек-2026 call
    assert (o["underlying_asset"], o["callput"], o["strike"]) == ("GD", "CALL", 3600.0), o
    o = parse_option_code("GD3600BX6", "2026-01-12")     # X=дек put
    assert o["callput"] == "PUT", o
    o = parse_option_code("GZ18000BL2", "2022-10-03")    # Газпром фьюч.: дек-2022 call, страйк в пунктах фьючерса
    assert (o["underlying_asset"], o["callput"], o["strike"]) == ("GZ", "CALL", 18000.0), o
    assert o["expiration_date"].startswith("2022-12"), o
    o = parse_option_code("GZ18000BX2", "2022-10-03")
    assert o["callput"] == "PUT", o
    o = parse_option_code("SR29000BA5D", "2025-01-10")   # SBRF фьюч.: янв-2025 call, недельная D; экспирация по коду = 4-й чт (реальная — среда 22.01, см. README)
    assert (o["underlying_asset"], o["callput"], o["strike"], o["is_weekly"]) == ("SR", "CALL", 29000.0, True), o
    assert o["expiration_date"] == "2025-01-23", o
    o = parse_option_code("Si22300I8_2008", "2008-01-15")  # до ~2009 без буквы K: I=сен call
    assert (o["underlying_asset"], o["callput"], o["strike"], o["settlement_letter"]) == ("Si", "CALL", 22300.0, None), o
    assert o["expiration_date"].startswith("2008-09"), o
    o = parse_option_code("GZ140CD6D", "2026-04-01")     # премиальный GAZP: C=премиум, D=апр call, 6=2026, D=4-я неделя -> среда 22.04.2026 (пример MOEX one-pager)
    assert (o["underlying_asset"], o["callput"], o["strike"]) == ("GZ", "CALL", 140.0), o
    assert o["contract_kind_hint"] == "premium" and o["expiration_date"] == "2026-04-22", o
    o = parse_option_code("GAZPP220426CE140")            # длинный код: точная экспирация 22.04.2026
    assert (o["callput"], o["strike"], o["expiration_date"], o["contract_kind_hint"]) == \
        ("CALL", 140.0, "2026-04-22", "premium"), o
    # BL/BR: это НЕ call/put-суффиксы. BL = маржир. + дек-call, BR = маржир. + июн-put (месячная буква решает)
    o = parse_option_code("GZRH6 25000BL", "2026-01-12")
    assert (o["callput"], o["strike"]) == ("CALL", 25000.0), o
    o = parse_option_code("GZRH6 25000BR", "2026-01-12")
    assert o["callput"] == "PUT", o
    o = parse_option_code("RI170500.CALL")               # легаси
    assert o["callput"] == "CALL" and o["code_format"] == "legacy", o

    # --- типы серий: недельная буква > справочник > эвристика
    assert series_type_of("2026-06-18", "2026-05-01") == "quarterly"
    assert series_type_of("2026-06-18", "2026-05-01", weekly_letter="B") == "weekly"
    assert series_type_of("2026-06-18", "2026-05-01", directory_type="monthly") == "monthly"
    assert series_type_of("2026-06-10", "2026-06-05") == "weekly"      # эвристика последнего резерва
    assert era_of("2022-09-15", {}) == "2022_stress"
    assert canonical_asset("RTS") == "RI" and canonical_asset("Si") == "Si"

    # --- фазы клиринга
    assert snapshot_phase(datetime(2026, 1, 12, 18, 30)) == "day_session_after_clearing"
    assert snapshot_phase(datetime(2026, 1, 12, 18, 55)) == "evening_clearing"
    assert snapshot_phase(datetime(2026, 1, 12, 14, 2)) == "day_clearing"
    assert snapshot_phase(datetime(2026, 1, 12, 10, 0)) == "morning_session"

    # --- фильтры ликвидности (delta — по модулю: у путов дельта отрицательна)
    df = pd.DataFrame({"num_trades": [5, 0], "volume_today": [100, 0], "open_positions": [10, 0],
                       "settle_price": [1.0, None], "best_bid": [float("nan")] * 2, "best_ask": [float("nan")] * 2,
                       "delta": [-0.4, float("nan")], "expiration_date": ["2026-03-31", "2026-03-31"],
                       "trade_date": ["2026-03-01", "2026-03-01"]})
    fl = apply_liquidity_filters(df, {})
    assert list(fl["is_liquid"]) == [True, False] and "is_near_expiry" in fl.columns
    _gf = _ensure_greedy_flags(pd.DataFrame({"volume_today": [0.0, 5.0], "num_trades": [0.0, 0.0],
                                              "open_positions": [0.0, 10.0], "delta": [0.01, 0.5]}))
    assert list(_gf["has_trades"]) == [False, True] and list(_gf["oi_zero"]) == [True, False], _gf
    assert list(_gf["is_far_wing"]) == [True, False], _gf      # |delta|=0.01 — далеко от денег

    # --- Black-76: IV из цены и обратная цена, греки, отказ при цене ниже внутренней
    for is_call in (True, False):
        px = black_price(80000.0, 85000.0, 90 / 365, 0.20, is_call)
        got = solve_iv(px, 80000.0, 85000.0, 90 / 365, is_call)
        assert got is not None and abs(got - 0.20) < 1e-6, (is_call, got)
        assert abs(black_price(80000.0, 85000.0, 90 / 365, got, is_call) - px) < 1e-6
    assert solve_iv(black_price(100.0, 90.0, 0.25, 0.2, True) - 5.0, 100.0, 90.0, 0.25, True) is None
    g_c = black_greeks(100.0, 100.0, 0.25, 0.3, True)
    g_p = black_greeks(100.0, 100.0, 0.25, 0.3, False)
    assert 0.4 < g_c["delta"] < 0.65 and abs(g_p["delta"] - (g_c["delta"] - 1.0)) < 1e-9, (g_c, g_p)
    assert g_c["gamma"] > 0 and g_c["vega"] > 0
    # премиальная схема: F=S*exp(rT), DF=exp(-rT)
    r0, T0, S0 = 0.16, 120 / 365, 170.0
    px = black_price(S0 * math.exp(r0 * T0), 180.0, T0, 0.25, True, math.exp(-r0 * T0))
    got = solve_iv(px, S0 * math.exp(r0 * T0), 180.0, T0, True, math.exp(-r0 * T0))
    assert got is not None and abs(got - 0.25) < 1e-6, got

    # --- compute_iv_snapshot на синтетической доске с известной IV=20%: margined + паритет-фолбэк
    def _opt(secid, cp, K, settle, **kw):
        """Фейковая строка опциона для тестов IV и ликвидности (дата 2026-01-12, поля — ключами)."""
        row = {"trade_date": "2026-01-12", "secid": secid, "shortname": secid, "underlying_asset": "Si",
               "underlying_future": "SiH6", "underlying_spot_ticker": None, "callput": cp, "strike": K,
               "expiration_date": "2026-03-19", "expiration_is_approx": True, "series_type": "quarterly",
               "contract_kind": "margined_futures", "exercise_style": "american",
               "best_bid": float("nan"), "best_ask": float("nan"), "last_price": float("nan"),
               "theor_price": float("nan"), "iv_exchange": float("nan"), "settle_price": settle, "settle_price_day": float("nan"),
               "underlying_settle_price": 80000.0, "num_trades": 5, "volume_today": 100,
               "open_positions": 50, "snapshot_time": "2026-01-12 18:30:00",
               "snapshot_phase": "evening_clearing", "era": "2026", "is_liquid": True, "dte": 66,
               "is_near_expiry": False}
        row.update(kw)
        return row
    F0, T1 = 80000.0, 66 / 365
    rows = []
    for K in (75000.0, 80000.0, 85000.0):
        rows.append(_opt(f"Si{int(K)}BC6", "CALL", K, black_price(F0, K, T1, 0.20, True)))
        rows.append(_opt(f"Si{int(K)}BO6", "PUT", K, black_price(F0, K, T1, 0.20, False)))
    rows[2]["iv_exchange"] = 0.20          # ATM call: биржевая IV совпадает -> валиден
    rows[4]["iv_exchange"] = 0.35          # call 85000: расхождение 15 п.п. -> карантин
    opts = pd.DataFrame(rows)
    futs = pd.DataFrame([{"secid": "SiH6", "settle_price": F0, "best_bid": float("nan"),
                          "best_ask": float("nan"), "last_price": float("nan")}])
    iv = compute_iv_snapshot(opts, futs, None, None, {})
    atm = iv[iv["secid"] == "Si80000BC6"].iloc[0]
    assert abs(atm["iv_settle"] - 0.20) < 1e-4 and atm["cell_valid"], atm
    bad = iv[iv["secid"] == "Si85000BC6"].iloc[0]
    assert bad["iv_mismatch_flag"] and not bad["cell_valid"], bad
    iv_none = compute_iv_snapshot(opts, pd.DataFrame(), None, None, {})   # паритет восстанавливает F
    atm2 = iv_none[iv_none["secid"] == "Si80000BC6"].iloc[0]
    assert atm2["forward_source"] == "put_call_parity" and abs(atm2["iv_settle"] - 0.20) < 2e-3, atm2
    mask = build_validity_mask(iv)
    assert list(mask.columns)[0] == "expiration_date" and mask.shape[0] >= 1

    # --- премиальный опцион: спот из underlying_spot, ставка из rates
    S1, r1, T2 = 170.0, 0.16, 45 / 365
    Fp = S1 * math.exp(r1 * T2)
    prem = _opt("GZ170CC6", "CALL", 170.0, black_price(Fp, 170.0, T2, 0.25, True, math.exp(-r1 * T2)),
                underlying_asset="GZ", underlying_future=None, contract_kind="premium",
                exercise_style="european", expiration_date="2026-02-26", dte=45, underlying_spot_ticker="GAZP",
                underlying_settle_price=float("nan"))
    ivp = compute_iv_snapshot(pd.DataFrame([prem]), pd.DataFrame(),
                              pd.DataFrame([{"ticker": "GAZP", "close": S1}]),
                              pd.DataFrame([{"cb_key_rate": 16.0, "ruonia": 15.5}]), {})
    prow = ivp.iloc[0]
    assert abs(prow["iv_settle"] - 0.25) < 1e-4 and prow["forward_source"] == "spot" and prow["cell_valid"], prow



    # --- санити фьючерса: settle вне [HIGHBID, LOWOFFER] -> подозрительная цена
    ftest = _futures_sanity(pd.DataFrame({"settle_price": [100.0, 100.0, 100.0],
                                          "high_bid": [90.0, 110.0, float("nan")],
                                          "low_offer": [105.0, 120.0, 95.0]}))
    assert list(ftest["is_quote_suspicious"]) == [False, True, True], ftest

    # --- suspicious_iv: IV(settle)=20% против IV(SETTLEPRICEDAY)=35% -> флаг и невалидная ячейка
    susp_row = _opt("Si80000BC6", "CALL", 80000.0, black_price(F0, 80000.0, T1, 0.20, True),
                    settle_price_day=black_price(F0, 80000.0, T1, 0.35, True))
    ivsusp = compute_iv_snapshot(pd.DataFrame([susp_row]), futs, None, None, {})
    assert ivsusp.iloc[0]["suspicious_iv"] and not ivsusp.iloc[0]["cell_valid"], ivsusp.iloc[0]


    # --- rates_implied: классификация коротких кодов KK / RR(RUON) / RF и формулы ожиданий
    assert classify_rate_future("KKZ6") == "keyrate"
    assert classify_rate_future("RRF6") == "ruonia_average"       # RRF6 = RUON-1.26, префикс SECID именно RR
    assert classify_rate_future("RUONZ6") == "ruonia_average"
    assert classify_rate_future("RFZ6") == "ruonia_index"
    assert classify_rate_future("XXXX", "KEYRATE-12.26") == "keyrate"
    assert classify_rate_future("XXXX", "RUONIA-9.26") == "ruonia_index"
    assert classify_rate_future("XXXX", "СтавкаRUONIA_МБ-1.26") == "ruonia_average"
    assert classify_rate_future("SiM5") is None
    def _rate_fut(secid, settle, exp, vol=10, oi=100, ntr=2, td="2026-10-01"):
        """Фейковый процентный фьючерс (KK/RR/RF) для тестов rates_implied."""
        return {"trade_date": td, "secid": secid, "shortname": secid, "settle_price": settle,
                "volume_today": vol, "open_positions": oi, "num_trades": ntr,
                "expiration_date": exp, "last_trade_date": exp, "is_quote_suspicious": False,
                "snapshot_time": f"{td} 18:30:00", "snapshot_basis": "test", "snapshot_phase": "evening_clearing",
                "era": "2026_rvi_new"}
    _fut_day = pd.DataFrame([
        _rate_fut("KKV6", 13.9, "2026-10-23"),                                  # ближайшее заседание
        _rate_fut("KKZ6", 13.5, "2026-12-18", vol=0, ntr=0),                   # второе, но без сделок -> неликвид
        _rate_fut("KKG7", 14.2, "2027-02-12"),                                 # третье — раньше за лимитом; жадный режим: собираем все
        _rate_fut("RRX6", 86.0, "2026-11-30", vol=5, oi=50, ntr=1),            # средняя RUONIA: 100-86=14
        _rate_fut("RFZ6", 4.6308, "2026-12-01", vol=5, oi=100, ntr=1),         # индекс RUONIA
        _rate_fut("RFH7", 4.79, "2027-03-01", vol=5, oi=100, ntr=1),           # следующая квартальная RF
        _rate_fut("RRF7", 86.0, "2027-01-31", vol=5, oi=50, ntr=1),            # янв-2027 средняя RUONIA -> 14.0
        _rate_fut("RRG7", 86.5, "2027-02-27", vol=5, oi=50, ntr=1),            # фев-2027 -> 13.5 (кросс-чек RF-fwd)
        _rate_fut("SiZ6", 80000.0, "2026-12-18"),                              # не процентный — отфильтрован
    ])
    _ri = collect_rates_implied(
        _fut_day, pd.DataFrame([{"cb_key_rate": 14.0, "ruonia": 13.8}]),
        {"calendar_reference": {"cbr_meeting_dates": ["2026-10-23", "2026-12-18", "2027-02-12"]}},
        previous_settle={"RFZ6": 4.6200, "RFH7": 4.7800, "KKV6": 13.85, "RRX6": 86.4})
    _kk = _ri[_ri["instrument_type"] == "keyrate_futures"].reset_index(drop=True)
    assert list(_kk["secid"]) == ["KKV6", "KKZ6", "KKG7"], _kk   # ЖАДНЫЙ РЕЖИМ: все серии KK, без лимита двух ближайших
    assert abs(_kk.loc[0, "implied_rate"] - 13.9) < 1e-9 and abs(_kk.loc[0, "spread_implied_vs_current"] + 0.1) < 1e-9, _kk.loc[0]
    assert _kk.loc[0, "target_meeting_date"] == "2026-10-23" and _kk.loc[0, "dte_to_meeting"] == 22, _kk.loc[0]
    assert _kk.loc[0, "is_liquid"] and not _kk.loc[1, "is_liquid"], _kk      # объём/OI: KKZ6 без сделок
    _ruon = _ri[_ri["instrument_type"] == "ruonia_average_futures"].iloc[0]
    assert abs(_ruon["implied_rate"] - 14.0) < 1e-9 and abs(_ruon["spread_implied_vs_current"] - 0.2) < 1e-9, _ruon
    assert _ruon["underlying_asset"] == "RUON" and _ruon["dte_to_meeting"] == 22, _ruon
    _rf = _ri[_ri["instrument_type"] == "ruonia_index_futures"].iloc[0]
    assert pd.isna(_rf["implied_rate"]) and pd.isna(_rf["spread_implied_vs_current"]), _rf
    assert abs(_rf["index_change"] - 0.0108) < 1e-9 and abs(_rf["index_value"] - 4.6308) < 1e-9, _rf
    # RF-пара: форвардная RUONIA на [2026-12-01, 2027-03-01] (90 дней) на строке RFZ6 + кросс-чек с RR
    _exp_fwd = ((4.79 / 4.6308) ** (365.0 / 90.0) - 1.0) * 100.0
    assert abs(_rf["implied_ruonia_fwd_pct"] - _exp_fwd) < 1e-9, _rf
    assert _rf["fwd_period_start"] == "2026-12-01" and _rf["fwd_period_end"] == "2027-03-01" and _rf["days_between"] == 90, _rf
    assert abs(_rf["ruonia_fwd_rr_avg"] - 13.75) < 1e-9 and not _rf["ruonia_fwd_crosscheck_flag"], _rf
    _rfh = _ri[_ri["secid"] == "RFH7"].iloc[0]
    assert pd.isna(_rfh["implied_ruonia_fwd_pct"]) and _rf["series_rank"] == 0 and _rfh["series_rank"] == 1, _rfh
    # внутрисерийная динамика (тот же SECID к пред. дню), серии не склеиваются
    assert abs(_kk.loc[0, "settle_change"] - 0.05) < 1e-9 and abs(_kk.loc[0, "implied_rate_change"] - 0.05) < 1e-9, _kk.loc[0]
    assert abs(_ruon["settle_change"] + 0.4) < 1e-9 and abs(_ruon["implied_rate_change"] - 0.4) < 1e-9, _ruon
    assert _kk.loc[0, "history_epoch"] == "keyrate_live" and _rf["history_epoch"] == "ruonia_index_live", _ri
    assert _ruon["history_epoch"] == "ruonia_average_post_resumption", _ruon
    assert rate_future_epoch("ruonia_average", "2024-09-30") == "ruonia_average_pre_resumption"
    assert rate_future_epoch("keyrate", "2025-06-02") == "keyrate_pre_live"
    _ri_strict = collect_rates_implied(
        _fut_day, pd.DataFrame([{"cb_key_rate": 14.0, "ruonia": 13.8}]),
        {"calendar_reference": {"cbr_meeting_dates": ["2026-10-23", "2026-12-18", "2027-02-12"]},
         "rates_implied": {"ruonia_fwd_tolerance_pp": 0.5}},
        previous_settle={"RFZ6": 4.6200, "RFH7": 4.7800, "KKV6": 13.85, "RRX6": 86.4})
    assert bool(_ri_strict.loc[_ri_strict["secid"] == "RFZ6", "ruonia_fwd_crosscheck_flag"].iloc[0])   # |diff|~0.9 > 0.5
    assert _cbr_meeting_dates({})[0].isoformat() == "2026-02-13"            # fallback календаря ЦБ
    assert _rates_implied_cfg({"tables": {"rates_implied": {"liquidity": {"min_volume": 5}}}})["min_volume"] == 5

    # --- CSV реализации ставок ЦБ: экспорт с ';' и десятичной запятой
    import tempfile as _tf_rates
    with _tf_rates.TemporaryDirectory() as _tdr:
        _p = Path(_tdr) / "rates.csv"
        _p.write_text("Дата;Ставка RUONIA;Ключевая ставка\n02.06.2025;15,5;16,0\n", encoding="utf-8")
        _loaded = _load_rates_csv(str(_p))
        assert _loaded.loc[0, "trade_date"] == "2025-06-02", _loaded
        assert abs(_loaded.loc[0, "ruonia"] - 15.5) < 1e-9 and abs(_loaded.loc[0, "cb_key_rate"] - 16.0) < 1e-9, _loaded

    # --- CBR SOAP: парсер датасетов по реальным формам KeyRate/Ruonia, конверт запроса
    kr_xml = ("<root><KR><DateMet>2023-01-01T00:00:00</DateMet><Rate>7.5</Rate></KR>"
              "<KR><DateMet>2023-06-01T00:00:00</DateMet><Rate>8,5</Rate></KR></root>")
    assert parse_cbr_dataset(kr_xml, "KR", "Rate") == [("2023-01-01", 7.5), ("2023-06-01", 8.5)]
    ro_xml = "<root><ro><DateMet>2023-01-03T00:00:00</DateMet><ruo>7.50</ruo></ro></root>"
    assert parse_cbr_dataset(ro_xml, "ro", "ruo") == [("2023-01-03", 7.5)]
    env = _cbr_envelope("KeyRate", "2025-06-01", "2025-06-30").decode()
    assert "KeyRate" in env and "2025-06-01" in env and "DailyInfo" not in env

    # --- офлайн smoke: EOD-прогон на фейковом ISS (реальные формы блоков/колонок), партиции + IV
    import tempfile
    class _FakeISS(ISSClient):
        """Отдаёт canned-страницы в реальных формах ISS; история строится от даты запроса."""

        def _opt_rows(self, d):
            """Фейковые строки истории опционов на дату d в реальных колонках ISS; у дальнего страйка объём и сделки нулевые."""
            F0, T0 = 80000.0, (date(2025, 6, 19) - date.fromisoformat(d)).days / 365
            cols = ["TRADEDATE", "SECID", "BOARDID", "OPEN", "HIGH", "LOW", "CLOSE", "VALUE",
                    "VOLUME", "OPENPOSITION", "OPENPOSITIONVALUE", "SETTLEPRICE", "WAPRICE",
                    "SETTLEPRICEDAY", "CHANGE", "QTY", "NUMTRADES"]
            rows = []
            for K in (75000.0, 80000.0, 85000.0):
                for cp, ml in (("CALL", "F"), ("PUT", "R")):      # июнь-2025: F=call, R=put
                    liquid = int(K) != 75000
                    _px = round(black_price(F0, K, T0, 0.20, cp == "CALL"), 3)
                    rows.append([d, f"Si{int(K)}B{ml}5", "ROPD", None, None, None, None, None,
                                 100 if liquid else 0, 500, None, _px, None, _px, None, None,
                                 5 if liquid else 0])
            return cols, rows

        def get_json(self, path, params=None, retries=None, **kw):  # type: ignore[override]
            """Фейковый get_json: canned-ответы ISS по путям (справочники, серии, statistics-доска, option-calc, RVI)."""
            p = path.strip("/")
            if "option-calc" in p:
                if p.endswith("/optionseries"):
                    return [{"optionseries_code": "Si-6.25M190625XA", "expiring_date": "2025-06-19"}]
                if "optionboard" in p:
                    return {"call": [{"secid": "Si80000BF5", "strike": 80000.0, "bid": 100.0, "offer": 104.0,
                                      "delta": 0.5, "gamma": 0.001, "vega": 120.0, "theta": -3.0,
                                      "theorprice": 102.0, "volatility": 20.0, "numtrades": 3}],
                            "put": [{"secid": "Si80000BR5", "strike": 80000.0, "delta": -0.5,
                                      "theorprice": 98.0, "volatility": 20.5},
                                     {"secid": "Si75000BR5", "strike": 75000.0, "delta": -0.9,
                                      "volatility": 25.0}]}
                return {}
            if p.endswith("/optionboard"):   # statistics-доска: только OI ближайших серий
                return {"optionboard": {"columns": ["SECID", "OPENPOSITION"],
                                         "data": [["Si80000BF5", 777], ["Si80000BR5", 555], ["Si75000BF5", 444]]}}
            if p == OPTIONS_BOARD_PATH:      # справочник опционов; с marketdata — live-доска
                cols = ["SECID", "SHORTNAME", "OPTIONTYPE", "STRIKE", "LASTTRADEDATE", "ASSETCODE",
                        "UNDERLYINGASSET", "UNDERLYINGSETTLEPRICE", "SETTLEPRICE_CLR",
                        "CENTRALSTRIKE", "UNDERLYINGTYPE"]
                rows = []
                for K in (75000, 80000, 85000):
                    for ot, ml in (("C", "F"), ("P", "R")):
                        rows.append([f"Si{K}B{ml}5", f"Si-6.25M190625{ot}A{K}", ot, K,
                                     "2025-06-19", "Si", "SiM5", 80000.0, 100.0, 80000.0, "F"])
                payload = {"securities": {"columns": cols, "data": rows}}
                if "marketdata" in str((params or {}).get("iss.only", "")):
                    payload["marketdata"] = {"columns": ["SECID", "BID", "OFFER", "LAST", "VOLTODAY",
                                                          "OPENPOSITION", "NUMTRADES"],
                                              "data": [["Si80000BF5", 100.0, 104.0, 102.0, 10, None, 3],
                                                       ["Si80000BR5", 90.0, 95.0, 92.0, 7, None, 2]]}
                return payload
            if p == FUTURES_BOARD_PATH:
                return {"securities": {"columns": ["SECID", "SHORTNAME", "ASSETCODE", "LASTTRADEDATE"],
                                        "data": [["SiM5", "Si-6.25", "Si", "2025-06-19"],
                                                 ["SiU5", "Si-9.25", "Si", "2025-09-18"]]}}
            if p == SERIES_PATH:
                if (params or {}).get("series_type") == "Q":
                    return {"series": {"columns": ["name"], "data": []}}
                return {"series": {"columns": ["name", "expiration_date", "option_on_spot", "is_traded",
                                                "central_strike", "underlying_asset"],
                                    "data": [["Si-6.25M190625XA", "2025-06-19", 0, 1, 80000, "SiM5"]]}}
            if "index/securities/RVI" in p:
                d = (params or {}).get("from", "2025-06-02")
                return {"history": {"columns": ["TRADEDATE", "CLOSE"], "data": [[d, 25.5]]}}
            return {}

        def get_paginated(self, path, params=None, prefer=None, retries=None):  # type: ignore[override]
            """Фейковая пагинация: history-блоки опционов/фьючерсов в реальных колонках ISS по параметру date."""
            p = path.strip("/")
            params = params or {}
            if p == OPTIONS_HISTORY_PATH:
                cols, rows = self._opt_rows(params.get("date", "2025-06-02"))
                return {"history": {"columns": cols, "data": rows}}
            if p == FUTURES_HISTORY_PATH:
                cols = ["TRADEDATE", "SECID", "OPEN", "HIGH", "LOW", "CLOSE", "SETTLEPRICE",
                        "VOLUME", "OPENPOSITION", "NUMTRADES", "SETTLEPRICE_RUB", "HIGHBID", "LOWOFFER", "SWAPRATE"]
                d = params.get("date", "2025-06-02")
                rows = [[d, "SiM5", 79900, 80100, 79800, 80050, 80000.0, 1000, 100000, 50, 80000.0, 79950.0, 80020.0, 0.0],
                        [d, "SiU5", 80400, 80600, 80300, 80550, 80500.0, 200, 30000, 10, 80500.0, 80400.0, 80600.0, 0.0],
                        [d, "KKZ6", 13.4, 13.6, 13.3, 13.5, 13.5, 10, 100, 2, 13.5, 13.4, 13.6, 0.0],
                        [d, "RRF6", 91.8, 92.2, 91.5, 92.0, 92.0, 0, 100, 0, 92.0, 91.9, 92.1, 0.0],
                        [d, "RFZ6", 4.59, 4.61, 4.58, 4.60, 4.60, 5, 20, 1, 4.6, 4.59, 4.61, 0.0]]
                return {"history": {"columns": cols, "data": rows}}
            if p.startswith(OPTIONS_HISTORY_PATH + "/"):
                cols = ["TRADEDATE", "SECID", "SETTLEPRICE", "VOLUME", "OPENPOSITION", "NUMTRADES", "CLOSE"]
                d0, d1 = params.get("from", "2025-06-02"), params.get("till", "2025-06-03")
                rows = [[d0, "Si80000BF5", 120.0, 10, 100, 2, 118.0], [d1, "Si80000BF5", 130.0, 12, 110, 3, 128.0]]
                return {"history": {"columns": cols, "data": rows}}
            if "index/securities/IMOEX" in p:
                return {"history": {"columns": ["TRADEDATE", "CLOSE"], "data": [["2025-06-02", 3200.0]]}}
            return {}

    import types as _types
    with tempfile.TemporaryDirectory() as td:
        sargs = _types.SimpleNamespace(
            out=td, from_date="2025-06-02", till_date="2025-06-03",
            tables=["options", "futures", "spot", "rvi", "rates", "rates_implied"],
            assets=None, rates_csv=None, rvi_csv=None, cbr_meetings_csv=None,
            no_iv=False, no_cbr=True, force=True, _cbr_cache=None)
        run_eod(_FakeISS(), sargs, {})  # type: ignore[arg-type]
        root = Path(td)
        opt_files = list(root.glob("options_snapshot/date=2025-06-02/*/*.parquet"))
        iv_files = list(root.glob("iv_snapshot/date=2025-06-02/*/*.parquet"))
        fut_files = list(root.glob("futures_snapshot/date=2025-06-02/*/*.parquet"))
        assert opt_files and iv_files and fut_files, sorted(str(p) for p in root.rglob("*") if p.is_file())
        assert (root / "run_report.csv").exists()
        opts_day = pd.concat([pd.read_parquet(p) for p in opt_files])
        iv_day = pd.concat([pd.read_parquet(p) for p in iv_files])
        assert len(opts_day) == 6 and opts_day["strike"].notna().all(), opts_day
        atm_opt = opts_day[(opts_day["secid"] == "Si80000BF5")].iloc[0]
        assert atm_opt["callput"] == "CALL" and atm_opt["underlying_future"] == "SiM5"             and atm_opt["contract_kind"] == "margined_futures" and atm_opt["series_type"] == "quarterly", atm_opt
        med_iv = iv_day["iv_settle"].median()
        assert abs(med_iv - 0.20) < 0.005, iv_day[["secid", "iv_settle"]]          # медиана своя IV vs 20% (биржевой нет в истории)
        assert int(iv_day["cell_valid"].sum()) >= 2, iv_day
        ri_files = list(root.glob("rates_implied/date=2025-06-03/*.parquet"))   # второй день: prev settle уже есть
        assert ri_files, sorted(str(p) for p in root.rglob("rates_implied/*"))
        ri_day = pd.concat([pd.read_parquet(p) for p in ri_files])
        assert set(ri_day["instrument_type"]) == {"keyrate_futures", "ruonia_average_futures", "ruonia_index_futures"}, ri_day
        assert abs(float(ri_day.loc[ri_day["secid"] == "KKZ6", "implied_rate"].iloc[0]) - 13.5) < 1e-9, ri_day
        assert abs(float(ri_day.loc[ri_day["secid"] == "RRF6", "implied_rate"].iloc[0]) - 8.0) < 1e-9, ri_day
        assert not bool(ri_day.loc[ri_day["secid"] == "RRF6", "is_liquid"].iloc[0]), ri_day
        assert abs(float(ri_day.loc[ri_day["secid"] == "RFZ6", "index_change"].iloc[0])) < 1e-9, ri_day
        # ЖАДНЫЙ РЕЖИМ: *_liquid дублей нет; неликвидные страйки в партиции с флагами; raw-колонки ISS на месте
        assert not list(root.glob("*_liquid/**/*.parquet")), sorted(str(p) for p in root.rglob("*_liquid*"))
        assert "BOARDID" in opts_day.columns and "OPENPOSITIONVALUE" in opts_day.columns and "QTY" in opts_day.columns, opts_day.columns
        _nonliq = opts_day[opts_day["strike"] == 75000]
        assert len(_nonliq) == 2 and not _nonliq["has_trades"].any() and not _nonliq["is_liquid"].any(), _nonliq
        assert opts_day["source"].eq("eod_history").all(), opts_day["source"].unique()


    # --- repair per-symbol: две даты одним символом
    _rep = collect_options_symbol_history(_FakeISS(), "Si80000BF5", "2025-06-02", "2025-06-03",
                                          pd.DataFrame(), pd.DataFrame(), {})
    assert list(_rep["trade_date"]) == ["2025-06-02", "2025-06-03"], _rep
    assert _rep.iloc[0]["strike"] == 80000.0 and _rep.iloc[0]["callput"] == "CALL", _rep.iloc[0]


    # --- live: мерж досок (marketdata + statistics OI + option-calc греки/IV)
    live = collect_options_live(_FakeISS(), {}, pd.DataFrame(), pd.DataFrame(), ["Si"])
    bf = live[live["secid"] == "Si80000BF5"].iloc[0]
    assert bf["best_bid"] == 100.0 and bf["best_ask"] == 104.0 and bf["open_positions"] == 777, bf
    assert bf["delta"] == 0.5 and abs(bf["iv_exchange"] - 0.20) < 1e-9 and bf["theor_price"] == 102.0, bf
    assert bf["central_strike"] == 80000.0 and bf["underlying_type"] == "F", bf
    assert bf["source"] == "merged", bf        # есть и в statistics, и в option-calc
    _st = live[live["secid"] == "Si75000BF5"]
    assert len(_st) == 1 and _st.iloc[0]["source"] == "statistics" and _st.iloc[0]["open_positions"] == 444, _st
    _oc = live[live["secid"] == "Si75000BR5"]
    assert len(_oc) == 1 and _oc.iloc[0]["source"] == "option-calc" and _oc.iloc[0]["delta"] == -0.9, _oc


    # --- эпоха новой методики RVI и колонка methodology (п.6)
    assert era_of("2026-03-20", {}) == "2026"
    assert era_of("2026-03-23", {}) == "2026_rvi_new"
    assert rvi_methodology("2026-03-22") == "legacy" and rvi_methodology("2026-03-24") == "new_continuous"

    # --- diagnose RVI: description -> boards -> history (первые кандидаты на фейке)
    class _DiagFake(ISSClient):
        """Фейковый клиент для проверки перебора путей RVI в diagnose без сети."""
        def get_json(self, path, params=None, retries=None, raw=False):
            """Фейковый get_json diagnose: пустые блоки по всем путям — перебор должен дойти до конца списка."""
            p = path.strip("/")
            if p == "securities/RVI":
                return {"description": {"columns": ["name", "title", "value"],
                                         "data": [["SECID", "Код", "RVI"], ["BOARDID", "Доска", "SNDX"]]}}
            if p == "engines/stock/markets/index/boards":
                return {"boards": {"columns": ["BOARDID"], "data": [["SNDX"], ["RTSI"]]}}
            return {}
    _diag_client = _DiagFake()
    _diag_client.get_json_real = _DiagFake.get_json  # type: ignore[method-assign]
    _orig_try = ISSClient.try_paths
    _found = []
    def _fake_try(self, paths, params=None, prefer=None):
        """Подмена try_paths в тесте diagnose: запоминает запрошенные пути-кандидаты RVI."""
        _found.append(list(paths))
        return paths[0], {}
    try:
        ISSClient.try_paths = _fake_try  # type: ignore[method-assign]
        _path = diagnose_rvi_path(_diag_client)
    finally:
        ISSClient.try_paths = _orig_try  # type: ignore[method-assign]
    assert _path == "history/engines/stock/markets/index/securities/RVI", _path
    assert any("boards/SNDX/securities/RVI" in p for p in _found[0]), _found

    # --- анти-бан: Retry-After (секунды/HTTP-дата) и circuit breaker ---
    assert _parse_retry_after("120") == 120.0
    assert _parse_retry_after("") is None and _parse_retry_after("мусор") is None
    _future = (datetime.now(timezone.utc) + timedelta(seconds=300)).strftime("%a, %d %b %Y %H:%M:%S GMT")
    _ra = _parse_retry_after(_future)
    assert _ra is not None and 250 < _ra <= 300, _ra
    assert ISSClient._backoff_wait(0, 42.0) == 42.0          # Retry-After уважаем дословно
    for _att in range(6):
        _w = ISSClient._backoff_wait(_att, None)             # иначе — полный джиттер в вилке бэкоффа
        assert 0.0 <= _w <= min(RETRY_CAP_S, RETRY_BASE_S * 2 ** _att), (_att, _w)
    from unittest.mock import patch as _patch
    _calls = {"n": 0}
    def _boom_fetch(url):
        """Заглушка транспорта breaker-теста: всегда сетевой таймаут, считаем вызовы."""
        _calls["n"] += 1
        raise urllib.error.URLError("timed out")
    _bc = ISSClient(min_interval=0.0, retries=2, circuit_failures=3, timeout=1)
    _bc._fetch = _boom_fetch  # type: ignore[method-assign]
    with _patch.object(time, "sleep", lambda *_a: None):
        for _i in range(2):
            try:
                _bc.get_json("engines")
                raise AssertionError("ожидался провал запроса")
            except RuntimeError:
                pass
        try:
            _bc.get_json("engines")
            raise AssertionError("ожидался ISSBlockedError")
        except ISSBlockedError:
            pass
        assert _calls["n"] == 6, _calls          # 3 запроса x 2 попытки, breaker сработал
        try:
            _bc.get_json("engines")
            raise AssertionError("ожидался fail-fast ISSBlockedError")
        except ISSBlockedError:
            pass
        assert _calls["n"] == 6, _calls          # fail-fast: в сеть больше не ходили

    # --- live-демон: циклы + состояние, кулдаун после троттлинга ---
    with tempfile.TemporaryDirectory() as td:
        dargs = _types.SimpleNamespace(
            out=td, tables=["options", "futures"], assets="Si", rates_csv=None, rvi_csv=None,
            cbr_meetings_csv=None, no_iv=False, no_cbr=True, force=True, _cbr_cache=None,
            live_loop=True, live_interval_s=0.0, live_cycles=2)
        run_live(_FakeISS(), dargs, {})  # type: ignore[arg-type]
        _st = json.loads((Path(td) / ".live_state.json").read_text(encoding="utf-8"))
        assert _st.get("last_cycle_ts"), _st
        assert list(Path(td).glob("options_snapshot/date=*/*/*.parquet")), "демон должен писать партиции"
    _sleeps: list[float] = []
    _orig_snap = globals()["_live_snapshot_once"]
    _snap_calls = {"n": 0}
    def _snap_raise(client_, args_, config_):
        """Снимок, который всегда упирается в троттлинг (для проверки кулдауна демона)."""
        _snap_calls["n"] += 1
        raise ISSBlockedError("тест: троттлинг")
    with tempfile.TemporaryDirectory() as td:
        dargs2 = _types.SimpleNamespace(out=td, live_loop=True, live_interval_s=0.0, live_cycles=1)
        globals()["_live_snapshot_once"] = _snap_raise
        try:
            with _patch.object(time, "sleep", lambda s_: _sleeps.append(s_)):
                run_live(_FakeISS(), dargs2, {})  # type: ignore[arg-type]
        finally:
            globals()["_live_snapshot_once"] = _orig_snap
        assert _snap_calls["n"] == 1 and BLOCK_COOLDOWN_S in _sleeps, (_snap_calls, _sleeps)

    print("selftest OK")


def main() -> None:
    """Точка входа CLI: аргументы, конфиг, клиент ISS (CA-bundle из MOEX_ISS_CA), маршрутизация eod/live/repair/diagnose."""
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--config", default="ddpm_ivs_dataset_spec.yaml")
    ap.add_argument("--mode", choices=["eod", "live"], default="eod")
    ap.add_argument("--from", dest="from_date", default=None)
    ap.add_argument("--till", dest="till_date", default=None)
    ap.add_argument("--tables", default="options,futures,spot,rvi,rates,rates_implied",
                    help="подмножество: options,futures,spot,rvi,rates,rates_implied (iv добавляет iv_snapshot)")
    ap.add_argument("--assets", default=None,
                    help="ASSETCODE через запятую (Si,RTS,BR,...): запросы истории/доски по этим активам")
    ap.add_argument("--out", default="data/raw")
    ap.add_argument("--rates-csv", default=None, help="CSV реализованных ставок ЦБ: date,ruonia,key_rate (%% годовых)")
    ap.add_argument("--cbr-meetings-csv", default=None, help="CSV календаря заседаний ЦБ по ключевой ставке (колонка date)")
    ap.add_argument("--rvi-csv", default=None, help="CSV с колонками date,rvi_value (fallback для RVI)")
    ap.add_argument("--no-cbr", action="store_true", help="не ходить в SOAP Банка России за ставками")
    ap.add_argument("--no-iv", action="store_true", help="не считать iv_snapshot (Black-76)")
    ap.add_argument("--repair", action="store_true", help="добор per-symbol истории (from/till) по --repair-secids")
    ap.add_argument("--repair-secids", default=None, help="SECID через запятую для --repair")
    ap.add_argument("--diagnose-rvi", action="store_true", help="найти рабочий путь истории RVI (a/b/c) и выйти")
    ap.add_argument("--force", action="store_true", help="совместимость: партиции и так перезаписываются атомарно")
    ap.add_argument("--min-interval-s", type=float, default=None,
                    help="пауза между запросами ISS, с (по умолчанию MOEX_ISS_MIN_INTERVAL_S или 1.0)")
    ap.add_argument("--circuit-failures", type=int, default=None,
                    help="стоп прогона после N подряд недоступных запросов ISS (по умолчанию 3)")
    ap.add_argument("--live-loop", action="store_true",
                    help="live-демон: циклы снимков с персистентным пейсингом (состояние в <out>/.live_state.json)")
    ap.add_argument("--live-interval-s", type=float, default=60.0,
                    help="минимальный интервал между циклами live-демона, с (по умолчанию 60)")
    ap.add_argument("--live-cycles", type=int, default=0,
                    help="число циклов live-демона; 0 = бесконечно (до Ctrl-C)")
    ap.add_argument("--page-limit", type=int, default=None,
                    help="PAGESIZE пагинации ISS (по умолчанию MOEX_ISS_PAGE_LIMIT или 100)")
    ap.add_argument("--skip-existing", action="store_true",
                    help="eod: даты с уже собранными партициями не пересобирать (backfill без лишнего трафика)")
    ap.add_argument("--selftest", action="store_true", help="офлайн-проверка парсеров и фильтров")
    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args()

    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s", datefmt="%H:%M:%S")

    if args.selftest:
        selftest()
        return

    args.till_date = args.till_date or args.from_date
    config = load_config(args.config)
    args.tables = [t.strip() for t in args.tables.split(",") if t.strip()]
    client_kwargs: dict[str, Any] = {}
    ca_bundle = os.environ.get("MOEX_ISS_CA")
    if ca_bundle:
        import ssl
        try:
            ctx = ssl.create_default_context(cafile=ca_bundle)
            client_kwargs["ssl_context"] = ctx
        except Exception as e:  # noqa: BLE001
            log.warning("MOEX_ISS_CA=%s не загрузился (%s) — иду с системным trust store", ca_bundle, e)
    if getattr(args, "min_interval_s", None) is not None:
        client_kwargs["min_interval"] = args.min_interval_s
    if getattr(args, "circuit_failures", None) is not None:
        client_kwargs["circuit_failures"] = args.circuit_failures
    if getattr(args, "page_limit", None) is not None:
        client_kwargs["page_limit"] = args.page_limit
    client = ISSClient(**client_kwargs)
    try:
        if args.diagnose_rvi:
            diagnose_rvi_path(client)
            return
        if args.mode == "eod" and not args.from_date:
            ap.error("--mode eod требует --from")
        if args.repair:
            if not args.repair_secids:
                ap.error("--repair требует --repair-secids SEC1,SEC2,...")
            run_repair(client, args, config)
        elif args.mode == "live":
            run_live(client, args, config)
        else:
            run_eod(client, args, config)
    except ISSBlockedError as e:
        # Троттлинг/бан по IP: честно завершаемся (код 3), а не долбим биржу дальше.
        log.error("%s", e)
        log.error("Повторите запуск не раньше чем через %.0f мин; при повторах поднимите "
                  "--min-interval-s и проверьте, что с этого IP не работает второй экземпляр сборщика",
                  BLOCK_COOLDOWN_S / 60)
        raise SystemExit(3) from e
    log.info("Готово. Данные: %s", args.out)


if __name__ == "__main__":
    main()
