#!/usr/bin/env python3
"""
FinTech PSP / Acquiring DWH sākotnējo datu ģenerators (PostgreSQL).
Izmanto ātro COPY protokolu un precīzu veselo skaitļu (centu / 1e-4 EUR) aritmētiku,
lai ielādētu 2 000 000 maksājumu (90 dienu vēsture) un visas 10 avota tabulas.

Iekļautie scenāriji:
  - 3-līmeņu klīringa konsistence:
      processing_settlements (CLEARED, derīgie) + refunds (SETTLED) + chargebacks
      precīzi sakrīt ar mc_visa_clearing_batches un mc_visa_settlement_files.
  - fees_rules_client SCD Type 2 tarifu izmaiņas (~33% tirgotāju mainījuši tarifus 90 dienu laikā).
  - fx_rates_ecb darba dienu (P-Pk) valūtu kursi pret EUR (nedēļas nogalēs jālieto piektdienas kurss).
  - ~5% augsta riska tirgotāji ar Chargeback Ratio > 1.2% (pārsniedz Visa/MC 0.90% slieksni).
  - Deterministiski 10 brāķa (Quarantine) darījumi (payment_id 1000001..1000010):
      * 3 darījumi pirms tarifa valid_from (nav aktīva tarifa)
      * 3 darījumi CHF valūtā (nav kursa fx_rates_ecb)
      * 2 darījumi ar nesakrītošu ARN starp processing_settlements un gw_transactions
      * 2 darījumi ar settlement_amount_eur <= 0
  - Kompakta aktīvā rinda (50 AUTHORIZED, 80 PENDING_CLEARING) regulārajam ģeneratoram.
    Daļa refund var palikt PENDING; to skaits nav fiksēts.
"""

import argparse
import csv
import io
import os
import random
import time
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone

import psycopg2

PG_CONFIG = {
    "host": os.getenv("PG_HOST", "localhost"),
    "port": int(os.getenv("PG_PORT", "5432")),
    "dbname": os.getenv("PG_DB", "postgres"),
    "user": os.getenv("PG_USER", "postgres"),
    "password": os.getenv("PG_PASSWORD", "postgres"),
}

CURRENCIES = ("EUR", "EUR", "EUR", "EUR", "USD", "USD", "GBP", "PLN", "SEK")
NON_EUR_CURRENCIES = ("USD", "GBP", "PLN", "SEK")
SCHEMES = ("VISA", "MASTERCARD")
REGIONS = ("EEA", "EEA", "EEA", "NON_EEA")
GW_PROVIDERS = ("Adyen", "Worldline", "CheckoutCom")
EEA_COUNTRIES = ("LV", "LT", "EE", "DE", "SE", "FI", "PL", "NL", "FR")
NON_EEA_COUNTRIES = ("GB", "US", "CH", "NO", "CA", "AU")
MCC_CODES = ("5411", "5812", "5999", "4816", "5732", "7995", "4511")
ECI_FLAGS = ("05", "02", "07")

DECLINE_CODES = (
    "05_DO_NOT_HONOR",
    "51_INSUFFICIENT_FUNDS",
    "54_EXPIRED_CARD",
    "61_LIMIT_EXCEEDED",
)
REJECT_CODES = ("59_SUSPECTED_FRAUD", "63_SECURITY_VIOLATION", "R1_VELOCITY_LIMIT")
FAIL_CODES = ("91_ISSUER_TIMEOUT", "96_SYSTEM_MALFUNCTION", "3DS_AUTH_TIMEOUT")
REFUND_REASONS = ("CUSTOMER_REQUEST", "DUPLICATE", "PRODUCT_NOT_RECEIVED", "PARTIAL_RETURN")
CB_REASONS = (
    "10.4_FRAUD_NO_CARD",
    "13.1_MERCHANDISE_NOT_RECEIVED",
    "4837_NO_CARDHOLDER_AUTH",
    "4853_CARDHOLDER_DISPUTE",
)

BASE_FX_MICROS = {
    "EUR": 1_000_000,
    "USD": 925_000,
    "GBP": 1_175_000,
    "PLN": 232_000,
    "SEK": 88_000,
}

IC_BPS = {"EEA": 28, "NON_EEA": 145}          # 0.28% EEA, 1.45% NON_EEA
SCHEME_BPS = {"VISA": 14, "MASTERCARD": 16}   # 0.14% VISA, 0.16% MASTERCARD


def fmt_cents(v: int) -> str:
    sign = "-" if v < 0 else ""
    av = abs(v)
    return f"{sign}{av // 100}.{av % 100:02d}"


def fmt_e4(v: int) -> str:
    sign = "-" if v < 0 else ""
    av = abs(v)
    return f"{sign}{av // 10_000}.{av % 10_000:04d}"


def fmt_e5(v: int) -> str:
    sign = "-" if v < 0 else ""
    av = abs(v)
    return f"{sign}{av // 100_000}.{av % 100_000:05d}"


def fmt_micros(v: int) -> str:
    sign = "-" if v < 0 else ""
    av = abs(v)
    return f"{sign}{av // 1_000_000}.{av % 1_000_000:06d}"


def copy_rows(cur, table_name: str, columns: list[str], rows: list[tuple]) -> None:
    if not rows:
        return
    buf = io.StringIO()
    writer = csv.writer(buf, lineterminator="\n")
    writer.writerows(rows)
    buf.seek(0)
    cols_sql = ", ".join(columns)
    cur.copy_expert(
        f"COPY {table_name} ({cols_sql}) FROM STDIN WITH (FORMAT csv, NULL '')",
        buf,
    )


def build_ecb_rates(start_date: date, end_date: date):
    """Ģenerē ECB valūtu kursus darba dienās (P-Pk)."""
    cur_rates = dict(BASE_FX_MICROS)
    rows = []
    lookup: dict[tuple[date, str], int] = {}

    d = start_date
    while d <= end_date:
        if d.weekday() < 5:
            ts = datetime(d.year, d.month, d.day, 15, 0, 0, tzinfo=timezone.utc).isoformat()
            rows.append((d.isoformat(), "EUR", "1.000000", "ECB", ts))
            for curr in NON_EUR_CURRENCIES:
                drift = random.randint(-400, 400)
                base = BASE_FX_MICROS[curr]
                updated = cur_rates[curr] + (base * drift) // 100_000
                low = (base * 94) // 100
                high = (base * 106) // 100
                cur_rates[curr] = max(low, min(high, updated))
                rows.append((d.isoformat(), curr, fmt_micros(cur_rates[curr]), "ECB", ts))

        for curr, val in cur_rates.items():
            lookup[(d, curr)] = val
        d += timedelta(days=1)

    return rows, lookup


def main() -> None:
    parser = argparse.ArgumentParser(description="FinTech PSP DWH sākotnējo datu ģenerators (PostgreSQL)")
    parser.add_argument("--payments", type=int, default=2_000_000, help="Maksājumu skaits (noklusējums: 2000000)")
    parser.add_argument("--merchants", type=int, default=200, help="Tirgotāju skaits (noklusējums: 200)")
    parser.add_argument("--days", type=int, default=90, help="Vēsturisko datu dziļums dienās (noklusējums: 90)")
    parser.add_argument("--chunk-size", type=int, default=50_000, help="COPY paketes izmērs (noklusējums: 50000)")
    parser.add_argument("--seed", type=int, default=42, help="Random seed reproducējamībai")
    args = parser.parse_args()

    if args.payments < 500:
        raise ValueError("--payments jābūt vismaz 500.")
    if args.days < 30:
        raise ValueError("--days jābūt vismaz 30 (Rolling Reserve scenārijam).")

    random.seed(args.seed)
    t_start = time.time()

    conn = psycopg2.connect(**PG_CONFIG)
    conn.autocommit = False
    cur = conn.cursor()

    now = datetime.now(timezone.utc).replace(microsecond=0)
    today = now.date()

    print("1. Iztīrām esošos datus (TRUNCATE)...")
    cur.execute("""
        TRUNCATE TABLE
            chargebacks,
            refunds,
            processing_settlements,
            mc_visa_clearing_batches,
            mc_visa_settlement_files,
            gw_transactions,
            payments,
            fx_rates_ecb,
            fees_rules_client,
            merchants
        RESTART IDENTITY CASCADE;
    """)
    conn.commit()

    # ------------------------------------------------------------------
    # 2. ECB valūtu kursi (darba dienās)
    # ------------------------------------------------------------------
    print(f"2. Ģenerējam ECB valūtu kursus ({args.days + 8} dienu logs, tikai darba dienas)...")
    fx_start = today - timedelta(days=args.days + 7)
    fx_rows, fx_lookup = build_ecb_rates(fx_start, today)
    copy_rows(
        cur,
        "fx_rates_ecb",
        ["rate_date", "currency", "rate_to_eur", "source", "updated_at"],
        fx_rows,
    )
    conn.commit()

    # ------------------------------------------------------------------
    # 3. Tirgotāji (merchants) un klientu tarifu līgumi (fees_rules_client SCD2)
    # ------------------------------------------------------------------
    print(f"3. Ielādējam {args.merchants} tirgotājus un fees_rules_client (ar SCD Type 2 vēsturi)...")
    merchant_rows = []
    fee_rows = []
    high_risk_merchants: set[int] = set()
    rule_seq = 1

    # Tarifu sākums ir tieši args.days + 1 dienu atpakaļ, lai 3 brāķa darījumi pirms šī datuma
    # garantēti nonāktu karantīnā (dwh_error_rows)!
    hist_start_ts = now - timedelta(days=args.days + 1)

    for m_id in range(1, args.merchants + 1):
        if m_id <= max(5, args.merchants // 20):
            risk_tier = "HIGH"
            high_risk_merchants.add(m_id)
            mcc = random.choice(("7995", "5999", "4511"))
            rr_pct = random.choice((8000, 10000))  # 8% vai 10%
            rr_days = random.choice((30, 45))
            m_status = "UNDER_REVIEW" if m_id % 3 == 0 else "ACTIVE"
        elif m_id <= args.merchants // 3:
            risk_tier = "MEDIUM"
            mcc = random.choice(MCC_CODES)
            rr_pct = 5000  # 5%
            rr_days = random.choice((14, 30))
            m_status = "ACTIVE"
        else:
            risk_tier = "LOW"
            mcc = random.choice(("5411", "5812", "4816", "5732"))
            rr_pct = random.choice((0, 2500))  # 0% vai 2.5%
            rr_days = 14 if rr_pct > 0 else 0
            m_status = "ACTIVE"

        created_ts = (now - timedelta(days=random.randint(args.days + 30, 720))).isoformat()
        merchant_rows.append((
            m_id,
            f"FinTech_Merchant_{m_id:04d}_SIA",
            mcc,
            random.choice(EEA_COUNTRIES),
            risk_tier,
            m_status,
            created_ts,
            created_ts,
        ))

        pricing_model = "IC_PLUS_PLUS" if m_id % 2 == 0 else "BLENDED"
        has_tariff_change = (m_id % 3 == 0)
        change_ts = now - timedelta(days=random.randint(20, min(60, args.days - 5))) if has_tariff_change else None

        for scheme in SCHEMES:
            for region in ("EEA", "NON_EEA"):
                if pricing_model == "IC_PLUS_PLUS":
                    base_mdr = random.randint(450, 1100) if region == "EEA" else random.randint(700, 1400)
                else:
                    base_mdr = random.randint(1300, 2200) if region == "EEA" else random.randint(2600, 3600)

                fixed_fee = random.choice((1000, 1500, 2000, 2500))
                refund_fee = random.choice((5000, 10000, 15000))
                cb_fee = random.choice((150000, 200000, 250000, 350000))
                fx_markup = random.choice((500, 800, 1000, 1250))

                if has_tariff_change and change_ts is not None:
                    fee_rows.append((
                        rule_seq, m_id, scheme, region, pricing_model,
                        fmt_e5(base_mdr), fmt_e4(fixed_fee), fmt_e4(refund_fee),
                        fmt_e4(cb_fee), fmt_e5(fx_markup), fmt_e5(rr_pct), rr_days,
                        hist_start_ts.isoformat(), change_ts.isoformat(), change_ts.isoformat(),
                    ))
                    rule_seq += 1

                    delta_mdr = random.choice((-250, -150, 150, 250, 350))
                    new_mdr = max(350, base_mdr + delta_mdr)
                    new_rr = rr_pct + 2500 if (risk_tier == "HIGH" and rr_pct < 10000) else rr_pct
                    fee_rows.append((
                        rule_seq, m_id, scheme, region, pricing_model,
                        fmt_e5(new_mdr), fmt_e4(fixed_fee), fmt_e4(refund_fee),
                        fmt_e4(cb_fee), fmt_e5(fx_markup), fmt_e5(new_rr), rr_days,
                        change_ts.isoformat(), "", change_ts.isoformat(),
                    ))
                    rule_seq += 1
                else:
                    fee_rows.append((
                        rule_seq, m_id, scheme, region, pricing_model,
                        fmt_e5(base_mdr), fmt_e4(fixed_fee), fmt_e4(refund_fee),
                        fmt_e4(cb_fee), fmt_e5(fx_markup), fmt_e5(rr_pct), rr_days,
                        hist_start_ts.isoformat(), "", hist_start_ts.isoformat(),
                    ))
                    rule_seq += 1

    copy_rows(
        cur,
        "merchants",
        ["merchant_id", "merchant_name", "mcc_code", "country_code", "risk_tier", "status", "created_at", "updated_at"],
        merchant_rows,
    )
    copy_rows(
        cur,
        "fees_rules_client",
        [
            "rule_id", "merchant_id", "card_scheme", "card_region", "pricing_model",
            "mdr_percent", "fixed_tx_fee_eur", "refund_fee_eur", "chargeback_fee_eur",
            "fx_markup_percent", "rolling_reserve_percent", "rolling_reserve_hold_days",
            "valid_from", "valid_to", "updated_at",
        ],
        fee_rows,
    )
    conn.commit()

    # ------------------------------------------------------------------
    # 4. MC/Visa klīringa faili un kopsavilkuma paketes
    # ------------------------------------------------------------------
    print(f"4. Sagatavojam MC/Visa klīringa failus un paketes ({args.days} dienām)...")
    file_lookup: dict[tuple[date, str], int] = {}
    file_received_ts: dict[int, datetime] = {}
    file_header_rows = []
    batch_lookup: dict[tuple[int, str, str, str], int] = {}
    batch_rows = []
    batch_stats: dict[int, list[int]] = {}
    batch_meta: dict[int, tuple[int, int, str, str, str, str]] = {}

    file_seq = 1
    batch_seq = 1

    for d_offset in range(args.days + 1):
        s_date = today - timedelta(days=d_offset)
        if d_offset == 0:
            rec_ts = now - timedelta(minutes=15)
        else:
            rec_ts = datetime(s_date.year, s_date.month, s_date.day, 23, 30, 0, tzinfo=timezone.utc)
            if rec_ts > now - timedelta(minutes=15):
                rec_ts = now - timedelta(minutes=15)
        rec_iso = rec_ts.isoformat()

        for scheme in SCHEMES:
            prefix = "MC_IPM" if scheme == "MASTERCARD" else "VISA_EP747"
            file_name = f"{prefix}_{s_date.strftime('%Y%m%d')}_EUR_001.dat"
            file_lookup[(s_date, scheme)] = file_seq
            file_received_ts[file_seq] = rec_ts
            file_header_rows.append((
                file_seq, file_name, scheme, s_date.isoformat(), "EUR",
                0, 0, "0.00", "0.00", "0.00", "0.0000", "0.0000", "0.0000", rec_iso,
            ))

            b_no = 0
            for tx_type in ("PURCHASE", "REFUND", "CHARGEBACK"):
                for tx_curr in ("EUR", "USD", "GBP", "PLN", "SEK"):
                    for region in ("EEA", "NON_EEA"):
                        b_no += 1
                        batch_lookup[(file_seq, tx_type, tx_curr, region)] = batch_seq
                        batch_stats[batch_seq] = [0, 0, 0, 0, 0]
                        batch_meta[batch_seq] = (file_seq, b_no, tx_type, tx_curr, region, rec_iso)
                        batch_rows.append((
                            batch_seq, file_seq, b_no, tx_type, tx_curr, region,
                            0, "0.00", "EUR", "0.00", "0.0000", "0.0000", rec_iso,
                        ))
                        batch_seq += 1

            file_seq += 1

    copy_rows(
        cur,
        "mc_visa_settlement_files",
        [
            "file_id", "file_name", "card_scheme", "settlement_date", "settlement_currency",
            "batch_count", "total_tx_count", "total_purchase_eur", "total_refund_eur",
            "total_chargeback_eur", "total_interchange_eur", "total_scheme_fee_eur",
            "net_clearing_eur", "received_at",
        ],
        file_header_rows,
    )
    copy_rows(
        cur,
        "mc_visa_clearing_batches",
        [
            "batch_id", "file_id", "batch_no", "tx_type", "tx_currency", "card_region",
            "tx_count", "total_tx_amount", "settlement_currency", "total_settlement_eur",
            "total_interchange_eur", "total_scheme_fee_eur", "created_at",
        ],
        batch_rows,
    )
    conn.commit()

    # ------------------------------------------------------------------
    # 5. Ģenerējam 2 000 000 maksājumu + GW + processing_settlements + refunds + chargebacks
    #    Pirmie 10 ieraksti (i=1..10) ir deterministiski karantīnas (dwh_error_rows) testi!
    #    Pēdējie 130 ieraksti veido aktīvo rindu (80 PENDING_CLEARING, 50 AUTHORIZED).
    # ------------------------------------------------------------------
    print(f"5. Ģenerējam un ielādējam {args.payments:,} maksājumus (paketes pa {args.chunk_size:,})...")
    payments_buf = []
    gw_buf = []
    proc_buf = []
    refund_buf = []
    cb_buf = []

    gw_seq = 10_000_000
    proc_seq = 30_000_000
    refund_seq = 60_000_000
    cb_seq = 70_000_000

    total_gw = 0
    total_proc = 0
    total_refunds = 0
    total_cbs = 0

    max_seconds_back = args.days * 86_400
    hist_limit = args.payments - 130
    pending_limit = args.payments - 50

    rnd = random.random
    randint = random.randint
    choice = random.choice

    for i in range(1, args.payments + 1):
        payment_id = 1_000_000 + i

        # --------------------------------------------------------------
        # Deterministiskie 10 karantīnas (dwh_error_rows) testa darījumi
        # --------------------------------------------------------------
        if i <= 10:
            merchant_id = 10 + i
            amount_cents = 10_000  # 100.00
            tx_currency = "EUR"
            card_scheme = "VISA"
            card_region = "EEA"
            bin_country = "LV"
            gw_provider = "Adyen"
            final_status = "CAPTURED"
            created_at = now - timedelta(days=5, hours=i)
            updated_at = created_at + timedelta(seconds=5)
            eur_cents = 10_000
            scheme_fx_micros = 1_000_000

            if i in (1, 2, 3):
                # 3 darījumi pirms fees_rules_client.valid_from (trūkstošs tarifs!)
                created_at = hist_start_ts - timedelta(hours=i)
                updated_at = created_at + timedelta(seconds=5)
            elif i in (4, 5, 6):
                # 3 darījumi CHF valūtā (nav fx_rates_ecb!)
                tx_currency = "CHF"
                scheme_fx_micros = 1_050_000
                eur_cents = 10_500
            elif i in (9, 10):
                # 2 darījumi ar settlement_amount_eur <= 0
                eur_cents = 0 if i == 9 else -1_550

            gw_seq += 1
            total_gw += 1
            proc_seq += 1
            total_proc += 1

            gw_arn = f"74{gw_seq:021d}"
            # i=7, 8: mākslīgi sabojāts ARN starp processing_settlements un gw_transactions
            proc_arn = f"99{gw_seq:021d}" if i in (7, 8) else gw_arn

            payments_buf.append((
                payment_id, merchant_id, f"ERR-{payment_id}-{tx_currency}",
                fmt_cents(amount_cents), tx_currency, "CAPTURED",
                created_at.isoformat(), updated_at.isoformat(),
            ))
            gw_buf.append((
                gw_seq, payment_id, 1, gw_provider, card_scheme, card_region, bin_country,
                "05", "Y", gw_arn, "A99999", "CAPTURED", "", 10,
                (created_at + timedelta(seconds=1)).isoformat(), updated_at.isoformat(),
            ))
            # Karantīnas testu darījumus atstājam bez clearing_file_id, lai tie neietekmētu
            # derīgo darījumu 3-līmeņu klīringa paritāti, bet nonāktu tieši dwh_error_rows!
            proc_buf.append((
                proc_seq, payment_id, gw_seq, merchant_id, proc_arn, card_scheme, card_region,
                "", "", fmt_cents(amount_cents), tx_currency, fmt_micros(scheme_fx_micros),
                "EUR", fmt_cents(eur_cents), "0.0000", "0.0000",
                "CLEARED", updated_at.isoformat(), updated_at.isoformat(), updated_at.isoformat(),
            ))
            continue

        # --------------------------------------------------------------
        # Standarta 1 999 990 darījumi
        # --------------------------------------------------------------
        merchant_id = randint(1, args.merchants)
        is_high_risk = merchant_id in high_risk_merchants

        amount_cents = randint(500, 120_000)
        tx_currency = choice(CURRENCIES)
        card_scheme = choice(SCHEMES)
        card_region = choice(REGIONS)
        bin_country = choice(EEA_COUNTRIES) if card_region == "EEA" else choice(NON_EEA_COUNTRIES)
        gw_provider = choice(GW_PROVIDERS)

        attempts = 2 if rnd() < 0.15 else 1

        if i <= hist_limit:
            r_st = rnd()
            if is_high_risk:
                if r_st < 0.78:
                    final_status = "CAPTURED"
                elif r_st < 0.89:
                    final_status = "DECLINED"
                elif r_st < 0.96:
                    final_status = "REJECTED"
                elif r_st < 0.99:
                    final_status = "FAILED"
                else:
                    final_status = "EXPIRED"
            else:
                if r_st < 0.845:
                    final_status = "CAPTURED"
                elif r_st < 0.945:
                    final_status = "DECLINED"
                elif r_st < 0.972:
                    final_status = "REJECTED"
                elif r_st < 0.992:
                    final_status = "FAILED"
                else:
                    final_status = "EXPIRED"

            created_at = now - timedelta(seconds=randint(7_200, max_seconds_back))
            updated_at = created_at + timedelta(seconds=randint(attempts + 2, 45))
            stage = "HIST_CLEARED"
        elif i <= pending_limit:
            final_status = "CAPTURED"
            created_at = now - timedelta(seconds=randint(900, 3_600))
            updated_at = created_at + timedelta(seconds=randint(attempts + 2, 20))
            stage = "PENDING_CLEARING"
        else:
            final_status = "AUTHORIZED"
            created_at = now - timedelta(seconds=randint(60, 850))
            updated_at = created_at + timedelta(seconds=attempts)
            stage = "AUTHORIZED"

        amt_str = fmt_cents(amount_cents)
        created_iso = created_at.isoformat()
        updated_iso = updated_at.isoformat()

        payments_buf.append((
            payment_id,
            merchant_id,
            f"ORD-{payment_id}-{tx_currency}",
            amt_str,
            tx_currency,
            final_status,
            created_iso,
            updated_iso,
        ))

        captured_gw_id = None
        captured_arn = None

        for attempt in range(1, attempts + 1):
            gw_seq += 1
            total_gw += 1
            is_last = (attempt == attempts)
            gw_status = final_status if is_last else "DECLINED"

            if gw_status == "CAPTURED":
                arn = f"74{gw_seq:021d}"
                auth_code = f"A{randint(10000, 99999)}"
                decline_code = ""
                tds_status = "Y" if rnd() < 0.92 else "A"
                risk_score = randint(1, 55) if not is_high_risk else randint(25, 78)
                captured_gw_id = gw_seq
                captured_arn = arn
            elif gw_status == "AUTHORIZED":
                arn = ""
                auth_code = f"A{randint(10000, 99999)}"
                decline_code = ""
                tds_status = "Y"
                risk_score = randint(5, 50)
            elif gw_status == "DECLINED":
                arn = ""
                auth_code = ""
                decline_code = choice(DECLINE_CODES)
                tds_status = "N" if rnd() < 0.35 else "Y"
                risk_score = randint(20, 82)
            elif gw_status == "REJECTED":
                arn = ""
                auth_code = ""
                decline_code = choice(REJECT_CODES)
                tds_status = "N"
                risk_score = randint(75, 99)
            elif gw_status == "FAILED":
                arn = ""
                auth_code = ""
                decline_code = choice(FAIL_CODES)
                tds_status = "U"
                risk_score = randint(10, 65)
            else:
                arn = ""
                auth_code = f"A{randint(10000, 99999)}"
                decline_code = "EXPIRED_AUTH"
                tds_status = "Y"
                risk_score = randint(10, 55)

            gw_created = created_at + timedelta(seconds=attempt)
            gw_updated = updated_at if (is_last and updated_at > gw_created) else gw_created

            gw_buf.append((
                gw_seq,
                payment_id,
                attempt,
                gw_provider,
                card_scheme,
                card_region,
                bin_country,
                choice(ECI_FLAGS),
                tds_status,
                arn,
                auth_code,
                gw_status,
                decline_code,
                risk_score,
                gw_created.isoformat(),
                gw_updated.isoformat(),
            ))

        if final_status == "CAPTURED" and captured_gw_id is not None:
            proc_seq += 1
            total_proc += 1

            cap_date = updated_at.date()
            ecb_micros = fx_lookup[(cap_date, tx_currency)]
            if tx_currency == "EUR":
                scheme_fx_micros = 1_000_000
                eur_cents = amount_cents
            else:
                # Shēmas kurss = ECB ± 0.0015. Nav sistemātiska × 1.002.
                scheme_fx_micros = ecb_micros + randint(-1500, 1500)
                eur_cents = (amount_cents * scheme_fx_micros + 500_000) // 1_000_000

            eur_str = fmt_cents(eur_cents)
            fx_str = fmt_micros(scheme_fx_micros)

            if stage == "HIST_CLEARED":
                settle_date = min((updated_at + timedelta(days=1)).date(), today)
                f_id = file_lookup[(settle_date, card_scheme)]
                b_id = batch_lookup[(f_id, "PURCHASE", tx_currency, card_region)]
                f_rec = file_received_ts[f_id]
                cleared_ts = f_rec if f_rec > updated_at else updated_at
                cleared_iso = cleared_ts.isoformat()

                ic_e4 = (eur_cents * IC_BPS[card_region] + 50) // 100
                sf_e4 = (eur_cents * SCHEME_BPS[card_scheme] + 50) // 100

                st = batch_stats[b_id]
                st[0] += 1
                st[1] += amount_cents
                st[2] += eur_cents
                st[3] += ic_e4
                st[4] += sf_e4

                proc_buf.append((
                    proc_seq,
                    payment_id,
                    captured_gw_id,
                    merchant_id,
                    captured_arn,
                    card_scheme,
                    card_region,
                    f_id,
                    b_id,
                    amt_str,
                    tx_currency,
                    fx_str,
                    "EUR",
                    eur_str,
                    fmt_e4(ic_e4),
                    fmt_e4(sf_e4),
                    "CLEARED",
                    updated_iso,
                    cleared_iso,
                    cleared_iso,
                ))

                post_event = rnd()
                # Chargeback varbūtība: ~1.65% augsta riska tirgotājiem (OPEN+WON+LOST kopā > 0.90%!), ~0.45% pārējiem
                cb_prob = 0.0165 if is_high_risk else 0.0045
                ref_prob = 0.025

                if post_event < cb_prob and (now - cleared_ts).days >= 3:
                    cb_seq += 1
                    total_cbs += 1
                    cb_delay_days = randint(3, min(25, max(3, (now - cleared_ts).days)))
                    cb_ts = min(cleared_ts + timedelta(days=cb_delay_days), now - timedelta(minutes=20))
                    cb_date = cb_ts.date()
                    cb_f_id = file_lookup[(cb_date, card_scheme)]
                    cb_b_id = batch_lookup[(cb_f_id, "CHARGEBACK", tx_currency, card_region)]

                    cb_fx_micros = 1_000_000 if tx_currency == "EUR" else fx_lookup[(cb_date, tx_currency)]
                    cb_eur_cents = amount_cents if tx_currency == "EUR" else (amount_cents * cb_fx_micros + 500_000) // 1_000_000

                    bst = batch_stats[cb_b_id]
                    bst[0] += 1
                    bst[1] += amount_cents
                    bst[2] += cb_eur_cents

                    age_days = (now - cb_ts).days
                    if age_days <= 7:
                        cb_st = "OPEN"
                    elif age_days <= 18:
                        cb_st = choice(("OPEN", "REPRESENTMENT"))
                    else:
                        cb_st = "LOST" if rnd() < 0.72 else "WON"

                    cb_iso = cb_ts.isoformat()
                    cb_buf.append((
                        cb_seq,
                        payment_id,
                        proc_seq,
                        merchant_id,
                        cb_f_id,
                        cb_b_id,
                        captured_arn,
                        amt_str,
                        tx_currency,
                        fmt_micros(cb_fx_micros),
                        fmt_cents(cb_eur_cents),
                        choice(CB_REASONS),
                        cb_st,
                        cb_iso,
                        cb_iso,
                    ))

                elif post_event < (cb_prob + ref_prob) and (now - cleared_ts).days >= 1:
                    refund_seq += 1
                    total_refunds += 1
                    ref_delay_days = randint(1, min(14, max(1, (now - cleared_ts).days)))
                    ref_ts = min(cleared_ts + timedelta(days=ref_delay_days), now - timedelta(minutes=20))
                    ref_date = ref_ts.date()

                    if rnd() < 0.75:
                        ref_cents = amount_cents
                    else:
                        ref_cents = max(100, (amount_cents * randint(20, 80)) // 100)

                    ref_fx_micros = 1_000_000 if tx_currency == "EUR" else fx_lookup[(ref_date, tx_currency)]
                    ref_eur_cents = ref_cents if tx_currency == "EUR" else (ref_cents * ref_fx_micros + 500_000) // 1_000_000

                    if i > hist_limit - 700 and ref_date == today:
                        ref_iso = ref_ts.isoformat()
                        refund_buf.append((
                            refund_seq,
                            payment_id,
                            proc_seq,
                            merchant_id,
                            "",
                            "",
                            fmt_cents(ref_cents),
                            tx_currency,
                            fmt_micros(ref_fx_micros),
                            fmt_cents(ref_eur_cents),
                            choice(REFUND_REASONS),
                            "PENDING",
                            ref_iso,
                            "",
                            ref_iso,
                        ))
                    else:
                        ref_f_id = file_lookup[(ref_date, card_scheme)]
                        ref_b_id = batch_lookup[(ref_f_id, "REFUND", tx_currency, card_region)]
                        ref_rec = file_received_ts[ref_f_id]
                        ref_settled = ref_rec if ref_rec > ref_ts else ref_ts

                        rst = batch_stats[ref_b_id]
                        rst[0] += 1
                        rst[1] += ref_cents
                        rst[2] += ref_eur_cents

                        refund_buf.append((
                            refund_seq,
                            payment_id,
                            proc_seq,
                            merchant_id,
                            ref_f_id,
                            ref_b_id,
                            fmt_cents(ref_cents),
                            tx_currency,
                            fmt_micros(ref_fx_micros),
                            fmt_cents(ref_eur_cents),
                            choice(REFUND_REASONS),
                            "SETTLED",
                            ref_ts.isoformat(),
                            ref_settled.isoformat(),
                            ref_settled.isoformat(),
                        ))
            else:
                proc_buf.append((
                    proc_seq,
                    payment_id,
                    captured_gw_id,
                    merchant_id,
                    captured_arn,
                    card_scheme,
                    card_region,
                    "",
                    "",
                    amt_str,
                    tx_currency,
                    fx_str,
                    "EUR",
                    eur_str,
                    "0.0000",
                    "0.0000",
                    "PENDING_CLEARING",
                    updated_iso,
                    "",
                    updated_iso,
                ))

        if len(payments_buf) >= args.chunk_size or i == args.payments:
            copy_rows(
                cur,
                "payments",
                ["payment_id", "merchant_id", "order_ref", "tx_amount", "tx_currency", "status", "created_at", "updated_at"],
                payments_buf,
            )
            copy_rows(
                cur,
                "gw_transactions",
                [
                    "gw_tx_id", "payment_id", "attempt_no", "gateway_provider", "card_scheme",
                    "card_region", "bin_country", "eci", "three_ds_status", "arn", "auth_code",
                    "gw_status", "decline_code", "risk_score", "created_at", "updated_at",
                ],
                gw_buf,
            )
            copy_rows(
                cur,
                "processing_settlements",
                [
                    "proc_settlement_id", "payment_id", "gw_tx_id", "merchant_id", "arn",
                    "card_scheme", "card_region", "clearing_file_id", "clearing_batch_id",
                    "tx_amount", "tx_currency", "fx_rate_to_eur", "settlement_currency",
                    "settlement_amount_eur", "interchange_fee_eur", "scheme_fee_eur",
                    "clearing_status", "captured_at", "cleared_at", "updated_at",
                ],
                proc_buf,
            )
            copy_rows(
                cur,
                "refunds",
                [
                    "refund_id", "payment_id", "proc_settlement_id", "merchant_id",
                    "clearing_file_id", "clearing_batch_id", "refund_amount", "refund_currency",
                    "fx_rate_to_eur", "refund_amount_eur", "reason_code", "status",
                    "created_at", "settled_at", "updated_at",
                ],
                refund_buf,
            )
            copy_rows(
                cur,
                "chargebacks",
                [
                    "chargeback_id", "payment_id", "proc_settlement_id", "merchant_id",
                    "clearing_file_id", "clearing_batch_id", "arn", "cb_amount", "cb_currency",
                    "fx_rate_to_eur", "cb_amount_eur", "reason_code", "cb_status",
                    "received_at", "updated_at",
                ],
                cb_buf,
            )
            conn.commit()
            payments_buf.clear()
            gw_buf.clear()
            proc_buf.clear()
            refund_buf.clear()
            cb_buf.clear()

            if i % 200_000 == 0 or i == args.payments:
                elapsed = time.time() - t_start
                print(
                    f"   Progress: {i:,} / {args.payments:,} payments | "
                    f"GW: {total_gw:,} | ProcSettl: {total_proc:,} | "
                    f"Refunds: {total_refunds:,} | CB: {total_cbs:,} ({elapsed:.1f}s)"
                )

    # ------------------------------------------------------------------
    # 6. Atjaunojam MC/Visa pakešu un failu galveņu kopsummas
    # ------------------------------------------------------------------
    print("6. Atjaunojam MC/Visa pakešu un failu galveņu kopsummas (3-līmeņu konsistence)...")
    file_stats: dict[int, list[int]] = defaultdict(lambda: [0, 0, 0, 0, 0, 0, 0])

    batch_updates = []
    empty_batch_ids = []
    for b_id, st in batch_stats.items():
        cnt, sum_tx_c, sum_eur_c, sum_ic_e4, sum_sf_e4 = st
        f_id, _, tx_type, _, _, _ = batch_meta[b_id]
        if cnt == 0:
            empty_batch_ids.append(b_id)
            continue
        batch_updates.append((
            cnt, fmt_cents(sum_tx_c), fmt_cents(sum_eur_c), fmt_e4(sum_ic_e4), fmt_e4(sum_sf_e4), b_id
        ))
        fs = file_stats[f_id]
        fs[0] += 1
        fs[1] += cnt
        if tx_type == "PURCHASE":
            fs[2] += sum_eur_c
        elif tx_type == "REFUND":
            fs[3] += sum_eur_c
        else:
            fs[4] += sum_eur_c
        fs[5] += sum_ic_e4
        fs[6] += sum_sf_e4

    cur.executemany(
        """
        UPDATE mc_visa_clearing_batches
        SET tx_count = %s,
            total_tx_amount = %s,
            total_settlement_eur = %s,
            total_interchange_eur = %s,
            total_scheme_fee_eur = %s
        WHERE batch_id = %s;
        """,
        batch_updates,
    )
    if empty_batch_ids:
        cur.execute("DELETE FROM mc_visa_clearing_batches WHERE batch_id = ANY(%s);", (empty_batch_ids,))

    file_updates = []
    for f_id, fs in file_stats.items():
        b_cnt, tx_cnt, p_c, r_c, cb_c, ic_e4, sf_e4 = fs
        net_e4 = (p_c - r_c - cb_c) * 100 - ic_e4 - sf_e4
        file_updates.append((
            b_cnt, tx_cnt, fmt_cents(p_c), fmt_cents(r_c), fmt_cents(cb_c),
            fmt_e4(ic_e4), fmt_e4(sf_e4), fmt_e4(net_e4), f_id,
        ))

    cur.executemany(
        """
        UPDATE mc_visa_settlement_files
        SET batch_count = %s,
            total_tx_count = %s,
            total_purchase_eur = %s,
            total_refund_eur = %s,
            total_chargeback_eur = %s,
            total_interchange_eur = %s,
            total_scheme_fee_eur = %s,
            net_clearing_eur = %s
        WHERE file_id = %s;
        """,
        file_updates,
    )
    cur.execute("DELETE FROM mc_visa_settlement_files WHERE total_tx_count = 0;")
    cur.execute("SELECT COUNT(*) FROM mc_visa_settlement_files;")
    active_files = cur.fetchone()[0]
    cur.execute("SELECT COUNT(*) FROM mc_visa_clearing_batches;")
    active_batches = cur.fetchone()[0]
    conn.commit()

    cur.execute("ANALYZE;")
    conn.commit()

    cur.close()
    conn.close()

    total_time = time.time() - t_start
    print("\n=== FinTech DWH sākotnējā ielāde pabeigta! ===")
    print(f"Kopējais laiks:           {total_time:.1f} sek")
    print(f"merchants:                {args.merchants:,} (t.sk. {len(high_risk_merchants)} HIGH risk)")
    print(f"fees_rules_client:        {len(fee_rows):,}")
    print(f"fx_rates_ecb:             {len(fx_rows):,}")
    print(f"payments:                 {args.payments:,} (t.sk. 10 deterministiski karantīnas ieraksti)")
    print(f"gw_transactions:          {total_gw:,}")
    print(f"processing_settlements:   {total_proc:,}")
    print(f"mc_visa_settlement_files: {active_files:,}")
    print(f"mc_visa_clearing_batches: {active_batches:,}")
    print(f"refunds:                  {total_refunds:,}")
    print(f"chargebacks:              {total_cbs:,}")


if __name__ == "__main__":
    main()