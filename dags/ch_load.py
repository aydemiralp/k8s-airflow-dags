"""Gold -> ClickHouse yükleyici (Airflow görevi bunu çağırır).

Iceberg'deki lake.gold.sales_wide tablosunun BİR gününü, Trino üzerinden ClickHouse'a aktarır.
Yalnızca standart kütüphane kullanır (Airflow imajına ek paket gerekmez) ve ClickHouse parolasına ihtiyaç duymaz:
ClickHouse'a yazma/DDL işlerinin hepsi Trino'nun 'clickhouse' kataloğu üzerinden yapılır.

Aynı günü tekrar çalıştırmak güvenlidir (idempotent): veri önce bir hazırlık tablosuna (sales_wide_stg) yüklenir,
doğrulanır, sonra ALTER TABLE ... REPLACE PARTITION ile tek hamlede asıl tabloya geçirilir. Gün hiçbir anda
yarım ya da eksik görünmez ve satırlar ikilenmez.
"""
import json
import os
import re
import time
import urllib.error
import urllib.request
from decimal import Decimal

TRINO_URL = os.environ.get("TRINO_URL", "http://trino.lakehouse.svc.cluster.local:8080")
SRC = "lake.gold.sales_wide"                 # Trino: Iceberg kaynağı
CH_CATALOG = "clickhouse"                    # Trino kataloğu
CH_DB = "gold"                               # ClickHouse veritabanı
CH_TABLE = "sales_wide"
CH_STAGE = "sales_wide_stg"

COLUMNS = "order_date, order_id, order_hour, category, segment, country, region, status, amount"

# ClickHouse tablosu: günlük bölüm (günü tek hamlede değiştirebilmek için), sık süzülen kolonlar sıralama anahtarında.
CH_DDL = f"""CREATE TABLE IF NOT EXISTS {CH_DB}.{CH_TABLE} (
  order_date Date, order_id String, order_hour Int32, category String, segment String,
  country String, region String, status String, amount Decimal(12, 2)
) ENGINE = MergeTree PARTITION BY order_date ORDER BY (order_date, category, segment)"""


def trino_run(sql, user="airflow", timeout=900, url=None):
    """Trino REST protokolü: sorguyu gönderir, bitene kadar sayfaları okur, satırları döndürür."""
    base = (url or TRINO_URL).rstrip("/")
    req = urllib.request.Request(
        f"{base}/v1/statement", data=sql.encode("utf-8"), method="POST",
        headers={"X-Trino-User": user, "X-Trino-Source": "airflow-clickhouse-load", "Content-Type": "text/plain; charset=utf-8"},
    )
    rows, deadline, retries = [], time.time() + timeout, 0
    while True:
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                body = json.load(r)
        except urllib.error.HTTPError as e:
            if e.code in (502, 503, 504) and retries < 6:      # Trino'nun "meşgul, tekrar dene" yanıtları
                retries += 1
                time.sleep(min(2 * retries, 10))
                continue
            raise RuntimeError(f"Trino HTTP {e.code}: {e.read()[:300]!r}") from e
        err = body.get("error")
        if err:
            raise RuntimeError(f"Trino hatası ({err.get('errorName')}): {err.get('message')}\nSQL: {sql[:400]}")
        rows.extend(body.get("data") or [])
        nxt = body.get("nextUri")
        if not nxt:
            return rows
        if time.time() > deadline:
            raise TimeoutError(f"Trino sorgusu {timeout} sn içinde bitmedi: {sql[:200]}")
        time.sleep(0.2)
        req = urllib.request.Request(nxt, headers={"X-Trino-User": user})


def _q(s):
    """Trino SQL string değişmezi içine yerleştirmek için tek tırnakları ikiler."""
    return s.replace("'", "''")


def ch_execute(ch_sql, **kw):
    """ClickHouse'ta sonuç kümesi döndürmeyen bir ifade (DDL, ALTER, TRUNCATE) çalıştırır."""
    return trino_run(f"CALL {CH_CATALOG}.system.execute(query => '{_q(ch_sql)}')", **kw)


def stats(table, ds, **kw):
    """(satır sayısı, tutar toplamı) - iki tarafı karşılaştırmak için."""
    r = trino_run(f"SELECT count(*), coalesce(sum(amount), 0) FROM {table} WHERE order_date = DATE '{ds}'", **kw)
    return int(r[0][0]), Decimal(str(r[0][1]))


def load_day(ds, log=print, **kw):
    """ds (YYYY-MM-DD) gününü Iceberg'den ClickHouse'a aktarır; sonuç sözlüğü döndürür."""
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", ds or ""):
        raise ValueError(f"geçersiz tarih: {ds!r}")
    ch_table = f"{CH_CATALOG}.{CH_DB}.{CH_TABLE}"
    ch_stage = f"{CH_CATALOG}.{CH_DB}.{CH_STAGE}"

    src_n, src_sum = stats(SRC, ds, **kw)
    log(f"[{ds}] Iceberg kaynağı: {src_n} satır, tutar {src_sum}")
    if src_n == 0:
        raise RuntimeError(f"{SRC} içinde {ds} günü boş; Gold adımı çalıştı mı? ClickHouse'a dokunulmadı.")

    ch_execute(CH_DDL, **kw)
    ch_execute(f"CREATE TABLE IF NOT EXISTS {CH_DB}.{CH_STAGE} AS {CH_DB}.{CH_TABLE}", **kw)
    ch_execute(f"TRUNCATE TABLE {CH_DB}.{CH_STAGE}", **kw)

    trino_run(f"INSERT INTO {ch_stage} SELECT {COLUMNS} FROM {SRC} WHERE order_date = DATE '{ds}'", **kw)
    stg_n, stg_sum = stats(ch_stage, ds, **kw)
    log(f"[{ds}] hazırlık tablosu: {stg_n} satır, tutar {stg_sum}")
    if (stg_n, stg_sum) != (src_n, src_sum):
        raise RuntimeError(f"Doğrulama başarısız (hazırlık): kaynak {src_n}/{src_sum}, ClickHouse {stg_n}/{stg_sum}. Asıl tablo değişmedi.")

    ch_execute(f"ALTER TABLE {CH_DB}.{CH_TABLE} REPLACE PARTITION '{ds}' FROM {CH_DB}.{CH_STAGE}", **kw)
    dst_n, dst_sum = stats(ch_table, ds, **kw)
    log(f"[{ds}] ClickHouse asıl tablo: {dst_n} satır, tutar {dst_sum}")
    if (dst_n, dst_sum) != (src_n, src_sum):
        raise RuntimeError(f"Doğrulama başarısız (son): kaynak {src_n}/{src_sum}, ClickHouse {dst_n}/{dst_sum}")

    try:
        ch_execute(f"TRUNCATE TABLE {CH_DB}.{CH_STAGE}", **kw)     # hazırlık tablosunu boşalt (disk)
    except Exception as e:                                         # kritik değil
        log(f"uyarı: hazırlık tablosu boşaltılamadı: {e}")
    return {"date": ds, "rows": dst_n, "amount": str(dst_sum)}