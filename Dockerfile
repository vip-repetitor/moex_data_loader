# Образ сборщика для RU-хоста (продакшн): зависимости + российский CA Минцифры.
# iss.moex.com подписан не публичным CA: корни кладём в системный trust store
# и собираем bundle для MOEX_ISS_CA (проверка TLS включена и не отключается).
FROM python:3.12-slim

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Корень и sub-CA — из репозитория (certs/, отпечатки запинены ниже); gu-st.ru в образе не нужен.
COPY certs/russian_trusted_root_ca_pem.crt certs/russian_trusted_sub_ca_pem.crt /tmp/certs/

RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates curl openssl \
    && mkdir -p /usr/local/share/ca-certificates/mintzifry \
    && for f in /tmp/certs/*.crt; do \
         openssl x509 -in "$f" -out "$f.new" 2>/dev/null || openssl x509 -inform DER -in "$f" -out "$f.new"; \
         mv "$f.new" "$f"; done \
    && test "$(openssl x509 -in /tmp/certs/russian_trusted_root_ca_pem.crt -noout -fingerprint -sha256 | cut -d= -f2)" = "D2:6D:2D:02:31:B7:C3:9F:92:CC:73:85:12:BA:54:10:35:19:E4:40:5D:68:B5:BD:70:3E:97:88:CA:8E:CF:31" \
    && test "$(openssl x509 -in /tmp/certs/russian_trusted_sub_ca_pem.crt -noout -fingerprint -sha256 | cut -d= -f2)" = "21:55:78:50:36:C9:00:DB:B5:F1:BB:2A:15:69:C8:0C:55:59:5B:D6:BF:94:86:7A:29:BB:DD:BC:7D:88:A3:F2" \
    && cp /tmp/certs/russian_trusted_root_ca_pem.crt /usr/local/share/ca-certificates/mintzifry/russian_trusted_root_ca.crt \
    && cp /tmp/certs/russian_trusted_sub_ca_pem.crt /usr/local/share/ca-certificates/mintzifry/russian_trusted_sub_ca.crt \
    && update-ca-certificates \
    && rm -rf /var/lib/apt/lists/*
ENV MOEX_ISS_CA=/etc/ssl/certs/ca-certificates.crt

COPY moex_ivs_collector.py ddpm_ivs_dataset_spec.yaml ./
VOLUME ["/app/data"]

ENTRYPOINT ["python", "moex_ivs_collector.py"]
# По умолчанию — live-демон: циклы с персистентным пейсингом (min cycle 60 c, состояние в data/raw/.live_state.json).
CMD ["--mode", "live", "--live-loop", "--live-interval-s", "60", "--tables", "options,futures,rates_implied", "--out", "data/raw"]
