# Сборщик данных MOEX ISS для датасета DDPM поверхности подразумеваемой волатильности (IVS)

`moex_ivs_collector.py` собирает дневные (EOD) и внутридневные (live) данные с ISS Московской биржи
по схеме [`ddpm_ivs_dataset_spec.yaml`](ddpm_ivs_dataset_spec.yaml) и пишет партиции parquet
`data/raw/{таблица}/date=YYYY-MM-DD/` (+ `run_report.csv`). Зависимости: `requests`, `pandas`, `pyarrow`
(опционально `scipy` для солвера — без него работает бисекция).

## Быстрый старт

```bash
pip install -r requirements.txt
python moex_ivs_collector.py --selftest

# ставки: свой CSV (date,ruonia,key_rate) — приоритетнее CBR SOAP
python moex_ivs_collector.py --mode eod --from 2025-06-02 --till 2025-06-30 \
    --rates-csv rates.csv --rvi-csv rvi.csv

# добор пропущенных символов (per-symbol, не основной режим EOD):
python moex_ivs_collector.py --repair --repair-secids Si80000BF5,Si85000BR5 \
    --from 2025-06-02 --till 2025-06-30
```

## Подключение к ISS: TLS-корень Минцифры (обязательно вне RU trust store)

С 2026 года `iss.moex.com` подписан цепочкой Russian Trusted Root CA / Sub CA (НУЦ Минцифры) —
биржа прямо предупреждает, что зарубежные CA начали отзывать её TLS-сертификаты и сервисы
переносятся на российские сертификаты (страница Госуслуг `gosuslugi.ru/crt`). Этого корня нет
в стандартном Mozilla trust store (Ubuntu/GitHub Actions/macOS), поэтому «из коробки» запросы
падают с `CERTIFICATE_VERIFY_FAILED: self-signed certificate in certificate chain` — это
подтвердилось живым probe-прогоном на GitHub Actions. Проверка TLS при этом **не отключается**:
правильный путь — добавить официальный корень в bundle. Коллектор подхватывает его из переменной
`MOEX_ISS_CA` (и в `main()`, и в `ISSClient` напрямую):

```bash
curl -fsSL -o russian_trusted_root_ca_pem.crt https://gu-st.ru/content/lending/russian_trusted_root_ca_pem.crt
curl -fsSL -o russian_trusted_sub_ca_pem.crt   https://gu-st.ru/content/lending/russian_trusted_sub_ca_pem.crt
# отпечаток корня (SHA-256) должен быть D2:6D:2D:02:31:B7:C3:9F:92:CC:73:85:12:BA:54:10:35:19:E4:40:5D:68:B5:BD:70:3E:97:88:CA:8E:CF:31
openssl x509 -in russian_trusted_root_ca_pem.crt -noout -fingerprint -sha256
cat /etc/ssl/certs/ca-certificates.crt russian_trusted_root_ca_pem.crt russian_trusted_sub_ca_pem.crt > moex_ca_bundle.pem
MOEX_ISS_CA=$PWD/moex_ca_bundle.pem python moex_ivs_collector.py --mode eod --from 2025-06-02 --till 2025-06-30
```

На Windows системное хранилище обычно уже содержит корень Минцифры; если нет — тот же PEM можно
передать через `MOEX_ISS_CA` (контекст строится только для ISS). Workflow `moex-live-probe`
делает ровно этот шаг перед всеми запросами.

## Подтверждённые эндпоинты и фактические колонки

> `[П]` — подтверждено (docshub/ISS reference, OpenAPI option-calc, публичный клиент MOEX Options
> Calculator API) или тестом в `--selftest`. `[К]` — кандидат (непроверенный); `[В]` — проверено
> внешней верификацией заказчика от 31.12.2026 (live-колонки, `SETTLEPRICEDAY`, усечённость досок,
> шаблон RVI). `[О]` — официальный SOAP ЦБ. `[Ж]` — подтверждено живым прогоном GitHub Actions
> 31.12.2026 (workflow `moex-live-probe`, отчёт комментарием в PR): прямой egress из песочницы
> к ISS/CBR закрыт (TLS-обрыв), живой канал сбора — GitHub Actions с российским корневым CA
> (раздел про TLS выше). Известные нюансы канала: iss.moex.com подписан Russian Trusted Root CA
> Минцифры (без `MOEX_ISS_CA` запросы падают `CERTIFICATE_VERIFY_FAILED`); без расширения `.json`
> ISS отдаёт HTML вместо JSON; с раннеров бывают таймауты (ретраи/бэкофф в клиенте).

| Путь (относительно `https://iss.moex.com/iss/`) | Источник | Фактические колонки |
|---|---|---|
| `history/engines/futures/markets/options/securities?date=YYYY-MM-DD(&assetcode=…)&start=` | `[П][Ж]` EOD основной: одним запросом по дате пагинацией (живой EOD 2025-06-02: Si 1402 строки, BR 828; Eu — таймаут раннера после 5 ретраев) | `TRADEDATE, SECID, OPEN, HIGH, LOW, CLOSE, VALUE, VOLUME, OPENPOSITION, OPENPOSITIONVALUE, SETTLEPRICE, WAPRICE, SETTLEPRICEDAY, NUMTRADES`; bid/ask и IV/грек в истории нет `[О]` |
| `history/engines/futures/markets/options/securities/{secid}?from=&till=` | обычная история ISS | только `--repair` (добор) |
| `history/engines/futures/markets/forts/securities?date=…` | `[П][В][Ж]` (842 строки на 2026-10-01 живым прогоном; точные имена санити-колонок `SETTLEPRICE_RUB/HIGHBID/LOWOFFER/SWAPRATE/LASTTRADEDATE` — сверить в sample-партициях следующего прогона) | `SETTLEPRICE, SETTLEPRICE_RUB, HIGHBID, LOWOFFER, SWAPRATE, LASTTRADEDATE, NUMTRADES, VOLUME, VALUE, OPENPOSITION` |
| `engines/futures/markets/options/boards/ROPD/securities.json?iss.only=securities,marketdata&iss.json=extended` + пагинация | `[В]` live-колонки (не менять) | securities: `SECID, SHORTNAME, OPTIONTYPE, STRIKE, CENTRALSTRIKE, LASTTRADEDATE, ASSETCODE, UNDERLYINGASSET, UNDERLYINGTYPE, UNDERLYINGSETTLEPRICE, SETTLEPRICE_CLR`; marketdata: `BID, OFFER, LAST, VOLTODAY, OPENPOSITION, NUMTRADES` |
| `statistics/engines/futures/markets/options/assets/{asset}/optionboard` | `[В]` доска статистики | ближайшие серии, **с OI, без bid/offer/last**; точный набор колонок фиксируем в DEBUG-логе |
| `apps/option-calc/v1/assets/{asset}/optionseries/{series}/optionboard` | `[П]` Options Calculator API (OpenAPI) | любая серия, `call/put: {secid, strike, bid, offer, last, delta, gamma, vega, theta, theorprice, theorprice_rub, volatility(%)}`; **без OI** |
| `history/engines/stock/markets/index/securities/{SECID}?from=&till=` (IMOEX, поиск по `NAME=INDEX`) | `[П]` | `TRADEDATE, CLOSE, …` |
| RVI: `history/engines/stock/markets/index/securities/RVI` — см. «Подтверждение RVI» ниже | `[В][Ж]` | подтверждён живым diagnose 31.12.2026 (блоки `history`, `history.cursor`); description отдаёт ключи `SECID/SHORTNAME/NAME/CALCMODE/…` |
| `engines/futures/markets/options/securities/{secid}` (справочник) | `[П]` | `SECID, OPTIONTYPE, STRIKE, ASSETCODE, UNDERLYINGASSET, UNDERLYINGTYPE` (канонизация RTS→RI, CNY→CR, GOLD→GD, SBRF→SR, GAZR→GZ) |
| `engines/futures/markets/forts/securities/{secid}` (справочник) | `[П]` | `SECID, SHORTNAME, ASSETCODE, LASTTRADEDATE` |
| `engines/futures/markets/options/series.json` (справочник серий) model `[П]` | `SERIES_CODE, SERIES_TYPE, ASSET, EXPIRING_DATE, …` → `series_type` |
| `DailyInfo.asmx` SOAP `KeyRate(d1,d2)` / `Ruonia(d1,d2)` | `[О]` | `<KR><DateMet/><Rate/></KR>`; `<ro><DateMet/><ruo/></ro>` — ставки в процентах |
| `cbr.ru/hd_base/ruonia/` и `cbr.ru/hd_base/keyrate/` | `[О]` реализованные ставки ЦБ | экспорт истории RUONIA (ставка/объём/индекс) и истории ключевой ставки; точный CSV-формат подтвердить на первом живом прогоне |
| `history/.../forts/securities?date=` (фильтр rates_implied) | `[П][В][Ж]` | те же колонки futures_snapshot; производная таблица выбирает SECID `KK*` / `RR*` (RUON) / `RF*` (живой `rates_implied` на 2026-10-01: 6 строк, 4 ликвидных) |

Live-доски merged в `_merge_live_boards`: **marketdata** — BID/OFFER/LAST/volume;
**statistics optionboard** — OI ближайших серий; **option-calc** — греки, IV, theorprice,
страйки любой серии. Заполняются только пустые ячейки базовой доски.

Особенности реальных ответов, которые учитывает парсер:

- **Коды FORTS** (`Si72500BC4`): `{Asset}{Strike}[A|B|C]{месяц A–X: A–L call, M–X put}{цифра года}[недельная A–E][_YYYY]`.
  Буква месяца — единственный надёжный признак call/put; `BL=PUT/BR=CALL` каркаса было неверно.
  Каркасное `BL=PUT/BR=CALL` неверно. Парсер (`parse_option_code`) тестируется на реальных кодах
  в `--selftest`; `series_type` из справочника серий приоритетнее эвристики.
- Короткий и длинный виды кодов имеют разные правила суффиксов (недельные в длинном — буква после
  D/C; суффикс `_YYYY` — год). Листание опционов за 2008 год: `Si22300I8_2008`.

## Подтверждение RVI на первом живом прогоне

Рабочий путь подтверждён живым diagnose 31.12.2026: `history/engines/stock/markets/index/securities/RVI`
отвечает блоками `history` + `history.cursor` — он и стоит первым в `RVI_PATHS`. До этого публичного
подтверждённого пути не было (история с 2014 подтверждена независимой выгрузкой); процедура ниже —
та, которой путь был найден, и пригодится для эпох/доскок:

```bash
python moex_ivs_collector.py --diagnose-rvi
```

а) `securities/RVI` (description/extended) → engine/board;
б) `engines/stock/markets/index/boards.json` → доски;
в) проба истории `history/engines/stock/markets/index/boards/{board}/securities/RVI` и шаблонные кандидаты.
Рабочий путь печатается в лог (и ставится первым в `RVI_PATHS`). До подтверждения — предпочитайте `--rvi-csv`.

С **23.03.2026** действует новая методика RVI (непрерывный пересчёт блоками в течение всего дня,
включая вечернюю сессию, а не два финальных расчёта): `rvi_methodology=new_continuous` с этой даты,
`era=2026_rvi_new`; границу эпохи не смешивать в одном z-score. Разрыв конца марта 2026 — смена
методики, а не ошибка.

## IV-модуль и критерий приёмки №2

Black-76 для маржируемых (DF=1; форвард: settle фьючерса → паритет `K+C−P` → `UNDERLYINGSETTLEPRICE`),
премиальная Black для спотов (`F=S·exp((r−q)T)`, q=0); решатель Ньютон+бисекция `[1e-4, 5.0]`, целевой `eps=1e-6`.
Sem'и семейств не смешиваются в одну модель IV: тип сделки берётся из series/буквы K, затем
`UNDERLYINGTYPE` справочника (слабая подсказка: у валютных премиальных ISS исторически отдавал F).

Карантин: `iv_mismatch_flag` при |своя IV − биржевая| > 2 п.п.; **`suspicious_iv`** при
|IV(`SETTLEPRICE`) − IV(`SETTLEPRICEDAY`)| > 2 п.п. — биржевой EOD-benchmarkом IV служит
`SETTLEPRICEDAY` (теоретическая цена дневного клиринга). Критерий приёмки №2 в EOD теперь проверяем:
лог «медианное |IV(settle) − IV(SETTLEPRICEDAY)|» по страйкам дня ≤ 2 п.п.

`cell_valid`: IV есть, |delta|∈[0.05,0.95], ликвиден, dte>7, без карантина и suspicious.

**Санити фьючерсов:** `is_quote_suspicious`, если `SETTLEPRICE ∉ [HIGHBID, LOWOFFER]`
(дневной коридор). Разумно ли поднимать флаг для ликвидных фьючерсов [В] — проверим на живых данных.

## Ставки: `rates` — только факт ЦБ, `rates_implied` — только ожидания

### rates: реализованные ставки Банка России

RUONIA — публичная история Банка России (`cbr.ru/hd_base/ruonia/`, экспорт содержит ставку, объём
сделок, индекс RUONIA и срочную версию) или SOAP `Ruonia`; ключевая ставка — история ЦБ
(`cbr.ru/hd_base/keyrate/`) или SOAP `KeyRate`. В сборщике это публичный SOAP ЦБ
(`KeyRate`/`Ruonia`, диапазонный preload с ffill) или CSV `--rates-csv`. Загрузчик CSV понимает
базовый формат `date,ruonia,key_rate`, а также экспорт с разделителем `;`, русскими заголовками
и десятичной запятой; точный живой формат экспорта подтвердить на первом прогоне. На первом живом
прогоне цены API и CSV сверяются автоматически (`_compare_cbr_csv`): первое/последнее общее
значение и средняя разница — поймает сдвиг дат/единиц.

**Фьючерсные цены в `rates` никогда не подмешиваются.** Реализованную RUONIA/KeyRate из цены
фьючерса на дату `t` восстановить нельзя: там только ожидание будущей ставки.

### rates_implied: ожидания из срочного рынка (новая таблица)

Производная таблица из уже собранного дневного `futures_snapshot` (история forts `?date=`:
`TRADEDATE, SECID, SETTLEPRICE, VOLUME, OPENPOSITION, NUMTRADES`), фильтр по коротким SECID,
без обхода по инструментам:

| SECID | Инструмент | Формула `implied_rate`, % годовых |
|---|---|---|
| `KK*` (KEYRATE) | фьючерс на индекс ключевой ставки; два ближайших контракта, экспирация в плановые даты заседаний ЦБ | `SETTLEPRICE` (пункты = %) |
| `RR*` (полный код RUON, напр. `RRF6 = RUON-1.26`) | фьючерс на **среднюю** RUONIA за месяц; серия помесячно | `100 − SETTLEPRICE` |
| `RF*` (RUONIA) | фьючерс на **индекс** RUONIA с 19.05.2026 | прямой ставки нет (`implied_rate=NaN`); из соседней пары серий — `implied_ruonia_fwd_pct` (ниже), признак — `index_change` |

Важно: «RUON» — полный/базовый код месячного фьючерса, а короткий SECID в ISS у него начинается
с `RR` (официальная кодировка срочных контрактов MOEX), поэтому фильтр ищет `RR*`, а не `RUON*`.
`RF*` не путать с `RR*`: первый — индекс, второй — средняя ставка.

**Форвардная RUONIA из пары RF.** Для соседних квартальных серий (`prev`, `next`) в одном срезе дня:
`implied_ruonia_fwd_pct = ((RF_next / RF_prev) ** (365 / days_between) − 1) * 100`, где
`days_between` — календарные дни между датами исполнения серий (исполнение RF — первый рабочий день
мар/июн/сен/дек; для рыночной цены это ожидаемое значение индекса на дату экспирации). Поле пишется
на строку `prev` (интервал форварда `[exp(prev), exp(next)]`), на последней серии пары нет.
Кросс-чек: квартальная RF-форвардная сверяется со средним помесячным RR на перекрывающемся интервале
(`ruonia_fwd_rr_avg`, `ruonia_fwd_diff_pp`); расхождение больше `ruonia_fwd_tolerance_pp` (по умолчанию
2 п.п.) ставит `ruonia_fwd_crosscheck_flag`.

**Ролловеры.** SECID хранится в каждой строке. Между заседаниями индекс KEYRATE равен текущей ключевой
ставке, поэтому ближний KK сходится к ней к экспирации, а его `spread_implied_vs_current` — это ожидание
следующего решения; после заседания ближняя серия снимается, и в `implied_rate` возникают механические
скачки. То же у помесячных RR и квартальных RF. Поэтому динамику для условий строить **только внутри
серии** (`settle_change`/`implied_rate_change` к предыдущему торговому дню того же SECID; для RF —
`index_change`), а между сериями сравнивать только в один календарный день по срезу (`series_rank` —
ранг в срезе, не идентификатор). Ряды разных серий подряд не склеивать.

Официальные параметры RF (пресс-релиз MOEX 14.05.2026 и страница RFZ6): торги с 19.05.2026, шаг цены
0,0001 пункта (1 руб./шаг), исполнение — первый торговый день марта/июня/сентября/декабря, 19:00;
цена исполнения — значение Индекса RUONIA Банка России в последний день заключения (округление до
4 знаков). Индекс RUONIA — накопленная стоимость 1 рубля по ставке RUONIA с 11.01.2010 (ЦБ).
Первые серии: RFU6/RFZ6/RFH7/RFM7 (сент/дек 2026, мар/июн 2027).

**Глубина и эпохи.** KK торгуется с 29.09.2026, RF — с 19.05.2026: на обучающий период эти семейства
истории не дают, в `rates_implied` они помечены эпохами `keyrate_live` / `ruonia_index_live`, и в
conditions нельзя закладывать признаки, требующие их постоянного покрытия. У RR (RUON) серии есть как
минимум с 2024 (RUON-9.24), но торги прерывались и возобновились 26.06.2025: до возобновления эпоха
`ruonia_average_pre_resumption`, после — `ruonia_average_post_resumption`. Живой скан ISS history
(31.12.2026, шаг `Probe RR history depth`): 12 серий RR на всех пробных датах 2024-09-30 …
2025-10-01 включительно, включая 24.06.2025 и 26.06.2025, — перерыва перед возобновлением пробы
не показали (цены справочные: на дату все 12 серий ≈ `100 − RUONIA`, объёмов нет). При этом на
2026-10-01 серий RR нет вовсе (0 при 842 инструментах дня) — середину 2026 проверяем следующим
прогоном (2026-06-15). Страница контракта RFZ6 на сайте MOEX показывает соседние RR‑серии:
RRF4 (RUON‑1.24, начало обращения 01.02.2023), RRF6 (RUON‑1.26, с 03.02.2025) — глубина RR как
минимум с февраля 2023, а пробел по RUON‑1.25 (январь 2025; в наших пробах этой даты не было)
требует отдельной проверки сканом. Границу эпох пока держим по дате возобновления 26.06.2025;
разрыв размечаем эпохой, а не «дырой» для добора.

Обязательные поля/флаги: `is_liquid` по объёму/OI/сделкам (конфиг `rates_implied`, инструменты
молодые и тонкие), `days_to_expiration`, `dte_to_meeting`. Календарь плановых заседаний ЦБ лежит
в `calendar_reference.cbr_meeting_dates` YAML-схемы (2026–2027 с календаря ЦБ
`cbr.ru/dkp/cal_mp/`; fallback того же списка — в коде), перекрывается `--cbr-meetings-csv`.
Для KK `target_meeting_date` — заседание экспирации, `dte_to_meeting` — дни до него; для остальных
семейств — ближайшее заседание после `trade_date` (`dte_to_next_meeting` всегда рядом).

Историческая справка (методика срочного рынка MOEX, 2017, «расчёт вероятности изменения ключевой
ставки из котировок фьючерсов на RUONIA»): `R(m)=100−f(m)` — средняя ожидаемая RUONIA месяца;
фактор ликвидности LF(m) — разница ключевой ставки и средней RUONIA (профицит/дефицит ликвидности);
заседания ЦБ (1 раз в 6–7 недель) привязываются к месячным контрактам по календарю. Сборщик
вероятности не считает (это downstream), но семантика RR и привязка к заседаниям подтверждены
этой методикой; презентация «Фьючерсы на RUONIA» (срочный рынок MOEX) подтверждает параметры
RUON-контракта (12 месячных контрактов, экспирация — последний торговый день месяца).

Производные признаки: `implied_rate`; `spread_implied_vs_current` (KK минус текущая ключевая
ставка, RUON минус текущая RUONIA — факт берётся только из `rates`); `days_to_expiration`;
для RF дополнительно `index_value`, `prev_settle_price`, `index_change`, `index_return_pct`.

Официальные параметры KK (страница контракта MOEX, KKZ6): торги с 29.09.2026, расчётный контракт,
котировка в пунктах (шаг 0,01 п.; 1 пункт = 1000 руб.), экспирация 19:00 в плановые даты заседаний ЦБ,
одновременно в обращении два ближайших контракта. Индекс KEYRATE: I=r×100 по действующей ключевой
ставке, публикуется каждый рабочий день до 17:00 МСК (если заседание публикует ставку после 15:00 —
пересчёт в течение 2 часов); внеплановое заседание досрочного исполнения не вызывает.

Индекс KEYRATE через ISS в обучающий период **не** тянем: расчёт индекса только с 24.08.2026,
для ожиданий достаточно фьючерсов KK. Факт существования подтверждён живым поиском 31.12.2026:
`securities?q=KEYRATE` → `KEYRATE` (`stock_index_ot`, доска `RTSI`, «Индекс МосБиржи ключевой
ставки»); там же KK-контракты `KKG7` (KEYRATE-2.27 — экспирация в февральское заседание 2027),
`KKH7` (3.27) и спреды `KK*KK*`. Истёкшие KKZ6/RFZ6 в текущем справочнике уже отсутствуют
(свежий поиск по точному коду пуст) — для истории работает `date=`-режим. Историю самого индекса
KEYRATE (шаблон как у RVI) при необходимости проверяем отдельной процедурой, в обучение не берём.

## Жадный режим сбора (политика)

Сборщик пишет **всё, что вернул ISS**, в одну полную таблицу на источник; отбор
«ликвидно/неликвидно» — решение потребителя на этапе поверхностей, не сборщика.
Сборщик отвечает за полноту и корректность, а не за пригодность ячейки.

- **Опционы и фьючерсы**: все страйки и серии за дату, включая без сделок, с OI=0,
  далёкие от денег и недельные серии. Никаких `*_liquid`-таблиц: одна полная
  `options_snapshot`/`futures_snapshot` с флагами состояния — `is_liquid`,
  `is_near_expiry`, `has_trades`, `oi_zero`, `is_far_wing` (крылья по |delta|, где
  дельта известна: live option-calc и EOD после расчёта IV). Карантин качества
  (`iv_mismatch_flag`, `suspicious_iv`, `is_quote_suspicious`, crossed market) —
  отдельный слой про **качество записи**, с флагами ликвидности не сливается.
- **rates_implied**: без лимитов числа серий (раньше KK≤2/RR≤12/RF≤4) — все серии
  каждого семейства, включая прошлые месяцы, пока ISS их отдаёт. Старые
  `max_contracts_*` остались в конфиге как consumer hint для downstream-отбора
  (`consumer_hint_max_contracts_*` в YAML), сборщик их не применяет.
- **Колонки**: схема YAML — минимум. Все колонки ISS, не натянутые в fields,
  сохраняются в parquet как есть (без `no_zero`/подстановок) и перечислены в
  `raw_extra_columns` схемы. Отсутствующая колонка — NaN, не ноль.
- **Live**: мерж statistics + option-calc собирается по **всем** сериям, которые
  отдаёт хотя бы один источник (раньше option-calc — только серии базовой доски,
  и не более 20 серий на актив); SECID только из досок добавляются строками,
  каждая строка получает `source`: `statistics` / `option-calc` / `merged` /
  `marketdata` (только базовая доска).
- **Отчёты**: `run_report.csv` показывает сырую полноту — `expected_rows` (сколько
  строк вернул ISS) vs `rows` (сколько в партиции) vs `liquid_rows` (справочно:
  сколько прошло бы фильтры data_quality). Валидатор «ожидаемое» = всё, что отдаёт
  справочник/история ISS, а не «ликвидный минимум». Объём вырос — партиции по
  дате/активу без искусственных лимитов.

Реализованная история ЦБ (`rates`), RVI и споты собираются как раньше, полностью.
Идемпотентность, атомарная запись, ретраи и карантины качества — без изменений.

## Надёжность (как в ТЗ)

По официальному руководству разработчика ISS официальных лимитов числа запросов нет;
рекомендуемая пауза между запросами 0,5–1 с (`MIN_INTERVAL_S=0.7`), страница пагинации по
умолчанию 100 строк (`PAGE_SIZE`, cursor INDEX/TOTAL/PAGESIZE), бесплатные данные — с задержкой
15 минут (индексы — real-time). Ретраи с экспоненциальным бэкоффом (try_paths пробует кандидатов), пагинация всех history
(`start/limit` до пустой страницы), идемпотентная атомарная запись партиций (tmp+`os.replace`,
готовые партиции не переписываются без `--force`), лог покрытия по активам/дням и `run_report.csv`
(`skipped`-строки с причинами), `--force` для перезаписи.

## Непроверено — подтвердить на первом живом прогоне

- История фьючерсов: точные колонки `SETTLEPRICE_RUB, HIGHBID, LOWOFFER, SWAPRATE, LASTTRADEDATE` `[В]`.
- Live-колонки `BID/OFFER, SETTLEPRICE, OPENPOSITION, NUMTRADES, VOLTODAY` `[В]` (не менять).
- `CENTRALSTRIKE, UNDERLYINGASSET, UNDERLYINGSETTLEPRICE, UNDERLYINGTYPE` в live-securities `[В]`.
- `SETTLEPRICEDAY` как бенчмарк IV [В]; EOD-месяц 2025-06 с медианой |своя IV − `SETTLEPRICEDAY`| ≤2 п.п. —
  на машине с сетью (в песочнице egress к ISS закрыт: `curl` даёт HTTP 000).
- Формат статистики optionboard (точный состав колонок — в DEBUG-логе) и устойчивость option-calc
  к частичным отказам (форум MOEX фиксировал 503 в декабре 2026).
- Путь истории RVI — **подтверждён** живым diagnose 31.12.2026 (см. раздел RVI).
- Что подразумевается под «разумной» санити is_quote_suspicious для ликвидных фьючерсов (e.g. settle
  внутри коридора — норма; выход наружу — флаг).
- SOAP ЦБ живьём ещё не вызывался; точный формат CSV-экспорта CBR (RUONIA/ключевая ставка)
  подтвердить на первом живом прогоне и сверить первое/последнее значение с API.
- Процентные фьючерсы в ISS history: фактический набор SECID/колонок `KK*`/`RR*`/`RF*`
  (особенно соответствие RUON ↔ `RR*`) и даты экспирации KK относительно календаря заседаний.
- Глубина RR (RUON): скан 31.12.2026 дал 12 серий на 2024-09-30…2025-10-01 без видимого перерыва
  и 0 серий на 2026-10-01; уточнить середину 2026 (2026-06-15 уже в списке следующего прогона) и,
  если серии исчезли именно к осени 2026, границу эпох пересчитать по факту.
- Календарь заседаний ЦБ: в YAML/коде пока 2026–2027; пополнять по годам с `cbr.ru/dkp/cal_mp/`.
- КИД (ключевой информационный документ) для фьючерсов срочного рынка в обязательном виде нет
  (КИД обязателен в страховании с 2023 и в ДСЖ/страховании жизни с 2025); риск-информация по KK/RR/RF —
  спецификации контрактов MOEX, Правила клиринга НКЦ на срочном рынке и страница «Исполнение
  фьючерсов» на сайте биржи — сверяться при интерпретации цен (клиринг 14:00–14:05 и 18:50–19:05 МСК).
