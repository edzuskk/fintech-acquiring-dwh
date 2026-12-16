#!/usr/bin/env python3
"""
FinTech PSP / Acquiring DWH regulārās plūsmas ģenerators (PostgreSQL).
Imitē nepārtrauktu produkcijas OLTP slodzi, kuru Flink CDC pludina uz StarRocks:
  TX 1: Jauni AUTHORIZED maksājumi + GW mēģinājumi (ar reāliem Risk atribūtiem).
  TX 2: Statusu UPDATE (AUTHORIZED -> CAPTURED / DECLINED / REJECTED / FAILED / EXPIRED)
        un processing_settlements izveide tikai CAPTURED darījumiem (EUR konvertācija).
  TX 3: Jauni refunds un chargebacks nesen klīrētiem darījumiem (1:1 uz maksājumu,
        izslēdzot atkārtotu piesaisti tam pašam payment_id).
  TX 4: MC/Visa klīringa faili + paketes (grupējot PENDING_CLEARING pirkumus,
        PENDING refunds un jaunus chargebacks vienā EUR failā pa card_scheme).
  TX 5: Periodiska SCD Type 2 tarifa maiņa vienai shēmai un reģionam ar valid_from
        7 dienas atpakaļ (jau noklīrētie maksājumi šajā logā jāpārrēķina DWH)
        un svaigi ECB kursi (fx_rates_ecb).
"""

import argparse
import os
import random
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP

import psycopg2
from psycopg2.extras import execute_values

PG_CONFIG = {
    "host": os.getenv("PG_HOST", "localhost"),
    "port": int(os.getenv("PG_PORT", "5432")),
    "dbname": os.getenv("PG_DB", "postgres"),
    "user": os.getenv("PG_USER", "postgres"),
    "password": os.getenv("PG_PASSWORD", "postgres"),
}

D_ZERO_4 = Decimal("0.0000")
D_Q2 = Decimal("0.01")
D_Q4 = Decimal("0.0001")
D_Q5 = Decimal("0.00001")
D_Q6 = Decimal("0.000001")

CURRENCIES = ("EUR", "EUR", "EUR", "EUR", "USD", "USD", "GBP", "PLN", "SEK")
SCHEMES = ("VISA", "MASTERCARD")
REGIONS = ("EEA", "EEA", "EEA", "NON_EEA")
GW_PROVIDERS = ("Adyen", "Worldline", "CheckoutCom")
EEA_COUNTRIES = ("LV", "LT", "EE", "DE", "SE", "FI", "PL", "NL", "FR")
NON_EEA_COUNTRIES = ("GB", "US", "CH", "NO", "CA", "AU")
ECI_FLAGS = ("05", "02", "07")

DECLINE_CODES = ("05_DO_NOT_HONOR", "51_INSUFFICIENT_FUNDS", "54_EXPIRED_CARD", "61_LIMIT_EXCEEDED")
REJECT_CODES = ("59_SUSPECTED_FRAUD", "63_SECURITY_VIOLATION", "R1_VELOCITY_LIMIT")
FAIL_CODES = ("91_ISSUER_TIMEOUT", "96_SYSTEM_MALFUNCTION", "3DS_AUTH_TIMEOUT")
REFUND_REASONS = ("CUSTOMER_REQUEST", "DUPLICATE", "PRODUCT_NOT_RECEIVED", "PARTIAL_RETURN")
CB_REASONS = (
    "10.4_FRAUD_NO_CARD",
    "13.1_MERCHANDISE_NOT_RECEIVED",
    "4837_NO_CARDHOLDER_AUTH",
    "4853_CARDHOLDER_DISPUTE",
)

IC_RATES = {"EEA": Decimal("0.0028"), "NON_EEA": Decimal("0.0145")}
SCHEME_RATES = {"VISA": Decimal("0.0014"), "MASTERCARD": Decimal("0.0016")}


def get_latest_fx(cur) -> dict[str, Decimal]:
    cur.execute("""
        SELECT DISTINCT ON (currency) currency, rate_to_eur
        FROM fx_rates_ecb
        ORDER BY currency, rate_date DESC;
    """)
    rates = dict(cur.fetchall())
    rates.setdefault("EUR", Decimal("1.000000"))
    return rates


def main() -> None:
    parser = argparse.ArgumentParser(description="FinTech DWH regulārais datu un dzīves cikla ģenerators")
    parser.add_argument("--interval", type=int, default=60, help="Cikla intervāls sekundēs (noklusējums: 60)")
    parser.add_argument("--new-payments", type=int, default=60, help="Jauni maksājumi ciklā (noklusējums: 60)")
    parser.add_argument("--capture-batch", type=int, default=65, help="AUTHORIZED apstrādes pakete ciklā")
    parser.add_argument("--clearing-batch", type=int, default=80, help="PENDING_CLEARING pakete MC/Visa failiem")
    parser.add_argument("--tariff-every", type=int, default=5, help="Veikt SCD2 tarifa maiņu ik pēc N cikliem")
    parser.add_argument("--tariff-backdate-days", type=int, default=7, help="Jaunā tarifa valid_from ir tik dienas atpakaļ")
    parser.add_argument("--once", action="store_true", help="Izpildīt tikai vienu ciklu un beigt darbu")
    args = parser.parse_args()

    conn = psycopg2.connect(**PG_CONFIG)
    conn.autocommit = False
    cur = conn.cursor()

    cur.execute("SELECT merchant_id, risk_tier FROM merchants;")
    merchant_risk: dict[int, str] = dict(cur.fetchall())
    merchant_ids = list(merchant_risk.keys())
    if not merchant_ids:
        raise RuntimeError("Tabula 'merchants' ir tukša! Vispirms palaidiet 02_seed_dwh_pg.py.")

    def next_id(table: str, col: str, default_val: int) -> int:
        cur.execute(f"SELECT COALESCE(MAX({col}), {default_val}) FROM {table};")
        return cur.fetchone()[0] + 1

    next_payment_id = next_id("payments", "payment_id", 1_000_000)
    next_gw_id = next_id("gw_transactions", "gw_tx_id", 10_000_000)
    next_proc_id = next_id("processing_settlements", "proc_settlement_id", 30_000_000)
    next_refund_id = next_id("refunds", "refund_id", 60_000_000)
    next_cb_id = next_id("chargebacks", "chargeback_id", 70_000_000)
    next_file_id = next_id("mc_visa_settlement_files", "file_id", 0)
    next_batch_id = next_id("mc_visa_clearing_batches", "batch_id", 0)
    next_rule_id = next_id("fees_rules_client", "rule_id", 0)
    conn.commit()

    print(
        f"Startējam FinTech DWH regulāro plūsmu (intervāls: {args.interval}s | "
        f"+{args.new_payments} payments/ciklā). Ctrl+C lai apturētu."
    )

    cycle_no = 0
    try:
        while True:
            cycle_no += 1
            now = datetime.now(timezone.utc).replace(microsecond=0)
            today = now.date()
            stage_cutoff = now - timedelta(seconds=args.interval)
            fx_rates = get_latest_fx(cur)

            if today.weekday() < 5:
                for curr, prev_rate in list(fx_rates.items()):
                    if curr == "EUR":
                        new_rate = Decimal("1.000000")
                    else:
                        delta = Decimal(random.randint(-15, 15)) / Decimal("10000")
                        new_rate = (prev_rate * (Decimal("1") + delta)).quantize(D_Q6, rounding=ROUND_HALF_UP)
                    cur.execute(
                        """
                        INSERT INTO fx_rates_ecb (rate_date, currency, rate_to_eur, source, updated_at)
                        VALUES (%s, %s, %s, 'ECB', %s)
                        ON CONFLICT (rate_date, currency) DO NOTHING;
                        """,
                        (today, curr, new_rate, now),
                    )
                conn.commit()
                fx_rates = get_latest_fx(cur)

            # ==================================================================
            # TX 1: Jauni AUTHORIZED maksājumi + 1..2 GW mēģinājumi
            # ==================================================================
            new_payments = []
            new_gws = []
            first_new_pid = next_payment_id

            for _ in range(args.new_payments):
                p_id = next_payment_id
                next_payment_id += 1
                m_id = random.choice(merchant_ids)
                amount = (Decimal(random.randint(800, 95_000)) / Decimal("100")).quantize(D_Q2)
                curr = random.choice(CURRENCIES)
                scheme = random.choice(SCHEMES)
                region = random.choice(REGIONS)
                bin_cc = random.choice(EEA_COUNTRIES) if region == "EEA" else random.choice(NON_EEA_COUNTRIES)
                provider = random.choice(GW_PROVIDERS)

                new_payments.append((
                    p_id, m_id, f"ORD-{p_id}-{curr}", amount, curr, "AUTHORIZED", now, now
                ))

                attempts = 2 if random.random() < 0.15 else 1
                for att in range(1, attempts + 1):
                    g_id = next_gw_id
                    next_gw_id += 1
                    gw_st = "AUTHORIZED" if att == attempts else "DECLINED"
                    auth_code = f"A{random.randint(10000, 99999)}" if gw_st == "AUTHORIZED" else None
                    dec_code = None if gw_st == "AUTHORIZED" else random.choice(DECLINE_CODES)
                    tds = "Y" if gw_st == "AUTHORIZED" else "N"
                    r_score = random.randint(5, 55) if gw_st == "AUTHORIZED" else random.randint(35, 85)
                    new_gws.append((
                        g_id, p_id, att, provider, scheme, region, bin_cc,
                        random.choice(ECI_FLAGS), tds, None, auth_code, gw_st,
                        dec_code, r_score, now, now,
                    ))

            execute_values(cur, "INSERT INTO payments VALUES %s", new_payments)
            execute_values(cur, "INSERT INTO gw_transactions VALUES %s", new_gws)
            conn.commit()

            # ==================================================================
            # TX 2: AUTHORIZED -> CAPTURED / DECLINED / REJECTED / FAILED / EXPIRED
            #       Tikai CAPTURED nonāk processing_settlements (PENDING_CLEARING)!
            # ==================================================================
            cur.execute(
                """
                SELECT
                    p.payment_id, p.merchant_id, p.tx_amount, p.tx_currency,
                    g.gw_tx_id, g.card_scheme, g.card_region
                FROM payments p
                JOIN gw_transactions g
                  ON g.payment_id = p.payment_id
                 AND g.gw_status = 'AUTHORIZED'
                WHERE p.status = 'AUTHORIZED'
                  AND p.created_at <= %s
                ORDER BY p.created_at ASC
                LIMIT %s
                FOR UPDATE OF p SKIP LOCKED;
                """,
                (stage_cutoff, args.capture_batch),
            )
            auth_rows = cur.fetchall()

            captured_cnt = 0
            non_captured_cnt = 0
            new_proc_rows = []

            for p_id, m_id, tx_amt, tx_curr, g_id, scheme, region in auth_rows:
                is_high = (merchant_risk.get(m_id) == "HIGH")
                r = random.random()
                cap_cut = 0.78 if is_high else 0.85

                if r < cap_cut:
                    captured_cnt += 1
                    arn = f"74{g_id:021d}"
                    cur.execute(
                        "UPDATE payments SET status = 'CAPTURED', updated_at = %s WHERE payment_id = %s;",
                        (now, p_id),
                    )
                    cur.execute(
                        "UPDATE gw_transactions SET gw_status = 'CAPTURED', arn = %s, updated_at = %s WHERE gw_tx_id = %s;",
                        (arn, now, g_id),
                    )

                    base_fx = fx_rates.get(tx_curr, Decimal("1.000000"))
                    if tx_curr == "EUR":
                        scheme_fx = Decimal("1.000000")
                        eur_amt = tx_amt
                    else:
                        # Shēmas kurss = pēdējais ECB × (1 ± 0.15%). Nav sistemātiska × 1.002.
                        jitter = Decimal(random.randint(-15, 15)) / Decimal("10000")
                        scheme_fx = (base_fx * (Decimal("1") + jitter)).quantize(D_Q6, rounding=ROUND_HALF_UP)
                        eur_amt = (tx_amt * scheme_fx).quantize(D_Q2, rounding=ROUND_HALF_UP)

                    new_proc_rows.append((
                        next_proc_id, p_id, g_id, m_id, arn, scheme, region,
                        None, None, tx_amt, tx_curr, scheme_fx, "EUR", eur_amt,
                        D_ZERO_4, D_ZERO_4, "PENDING_CLEARING", now, None, now,
                    ))
                    next_proc_id += 1
                else:
                    non_captured_cnt += 1
                    if r < 0.94:
                        st, dc, r_sc = "DECLINED", random.choice(DECLINE_CODES), random.randint(25, 80)
                    elif r < 0.975:
                        st, dc, r_sc = "REJECTED", random.choice(REJECT_CODES), random.randint(78, 99)
                    elif r < 0.992:
                        st, dc, r_sc = "FAILED", random.choice(FAIL_CODES), random.randint(15, 65)
                    else:
                        st, dc, r_sc = "EXPIRED", "EXPIRED_AUTH", random.randint(10, 50)

                    cur.execute(
                        "UPDATE payments SET status = %s, updated_at = %s WHERE payment_id = %s;",
                        (st, now, p_id),
                    )
                    cur.execute(
                        """
                        UPDATE gw_transactions
                        SET gw_status = %s, decline_code = %s, risk_score = %s, updated_at = %s
                        WHERE gw_tx_id = %s;
                        """,
                        (st, dc, r_sc, now, g_id),
                    )

            if new_proc_rows:
                execute_values(cur, "INSERT INTO processing_settlements VALUES %s", new_proc_rows)
            conn.commit()

            # ==================================================================
            # TX 3: Jauni refunds (1..2) un chargebacks (0..1) nesen klīrētiem darījumiem
            #       Stingri 1:1 uz maksājumu (izslēdzam jau esošus refunds/chargebacks
            #       un karantīnas darījumus bez clearing_file_id).
            # ==================================================================
            cur.execute(
                """
                SELECT ps.proc_settlement_id, ps.payment_id, ps.merchant_id, ps.arn,
                       ps.card_scheme, ps.card_region, ps.tx_amount, ps.tx_currency
                FROM processing_settlements ps
                WHERE ps.clearing_status = 'CLEARED'
                  AND ps.clearing_file_id IS NOT NULL
                  AND ps.cleared_at <= %s
                  AND NOT EXISTS (SELECT 1 FROM refunds r WHERE r.payment_id = ps.payment_id)
                  AND NOT EXISTS (SELECT 1 FROM chargebacks c WHERE c.payment_id = ps.payment_id)
                ORDER BY ps.cleared_at DESC
                LIMIT 3;
                """,
                (now - timedelta(minutes=2),),
            )
            recent_cleared = cur.fetchall()
            new_refunds_cnt = 0
            new_cbs_cnt = 0
            pending_cb_for_clearing = []

            for idx, (ps_id, p_id, m_id, arn, scheme, region, tx_amt, tx_curr) in enumerate(recent_cleared):
                fx_val = fx_rates.get(tx_curr, Decimal("1.000000"))
                if idx < 2:
                    r_amt = tx_amt if random.random() < 0.75 else (tx_amt * Decimal("0.50")).quantize(D_Q2, rounding=ROUND_HALF_UP)
                    r_eur = r_amt if tx_curr == "EUR" else (r_amt * fx_val).quantize(D_Q2, rounding=ROUND_HALF_UP)
                    cur.execute(
                        """
                        INSERT INTO refunds (
                            refund_id, payment_id, proc_settlement_id, merchant_id,
                            clearing_file_id, clearing_batch_id, refund_amount, refund_currency,
                            fx_rate_to_eur, refund_amount_eur, reason_code, status,
                            created_at, settled_at, updated_at
                        ) VALUES (%s, %s, %s, %s, NULL, NULL, %s, %s, %s, %s, %s, 'PENDING', %s, NULL, %s)
                        ON CONFLICT (payment_id) DO NOTHING;
                        """,
                        (
                            next_refund_id, p_id, ps_id, m_id,
                            r_amt, tx_curr, fx_val, r_eur, random.choice(REFUND_REASONS), now, now,
                        ),
                    )
                    if cur.rowcount > 0:
                        next_refund_id += 1
                        new_refunds_cnt += 1
                elif idx == 2 and random.random() < 0.45:
                    cb_eur = tx_amt if tx_curr == "EUR" else (tx_amt * fx_val).quantize(D_Q2, rounding=ROUND_HALF_UP)
                    pending_cb_for_clearing.append((
                        next_cb_id, p_id, ps_id, m_id, arn, scheme, region,
                        tx_amt, tx_curr, fx_val, cb_eur,
                    ))
                    next_cb_id += 1
                    new_cbs_cnt += 1
            conn.commit()

            # ==================================================================
            # TX 4: MC / Visa klīringa faili + paketes (grupē pa card_scheme)
            # ==================================================================
            cur.execute(
                """
                SELECT proc_settlement_id, card_scheme, card_region,
                       tx_amount, tx_currency, settlement_amount_eur
                FROM processing_settlements
                WHERE clearing_status = 'PENDING_CLEARING'
                  AND captured_at <= %s
                ORDER BY captured_at ASC
                LIMIT %s
                FOR UPDATE SKIP LOCKED;
                """,
                (stage_cutoff, args.clearing_batch),
            )
            pending_purchases = cur.fetchall()

            cur.execute(
                """
                SELECT r.refund_id, ps.card_scheme, ps.card_region,
                       r.refund_amount, r.refund_currency, r.refund_amount_eur
                FROM refunds r
                JOIN processing_settlements ps ON ps.proc_settlement_id = r.proc_settlement_id
                WHERE r.status = 'PENDING'
                  AND r.created_at <= %s
                ORDER BY r.created_at ASC
                LIMIT 20
                FOR UPDATE OF r SKIP LOCKED;
                """,
                (stage_cutoff,),
            )
            pending_refunds = cur.fetchall()

            by_scheme = defaultdict(lambda: {"PURCHASE": [], "REFUND": [], "CHARGEBACK": []})
            for row in pending_purchases:
                by_scheme[row[1]]["PURCHASE"].append(row)
            for row in pending_refunds:
                by_scheme[row[1]]["REFUND"].append(row)
            for row in pending_cb_for_clearing:
                by_scheme[row[5]]["CHARGEBACK"].append(row)

            files_created = 0
            batches_created = 0
            cleared_purchases_cnt = 0

            for scheme, buckets in by_scheme.items():
                if not (buckets["PURCHASE"] or buckets["REFUND"] or buckets["CHARGEBACK"]):
                    continue

                f_id = next_file_id
                next_file_id += 1
                files_created += 1

                prefix = "MC_IPM" if scheme == "MASTERCARD" else "VISA_EP747"
                file_name = f"{prefix}_{now.strftime('%Y%m%d')}_EUR_B{f_id:06d}.dat"

                batch_groups = defaultdict(list)
                for row in buckets["PURCHASE"]:
                    batch_groups[("PURCHASE", row[4], row[2])].append(row)
                for row in buckets["REFUND"]:
                    batch_groups[("REFUND", row[4], row[2])].append(row)
                for row in buckets["CHARGEBACK"]:
                    batch_groups[("CHARGEBACK", row[8], row[6])].append(row)

                f_tx_cnt = 0
                f_purchase_eur = Decimal("0.00")
                f_refund_eur = Decimal("0.00")
                f_cb_eur = Decimal("0.00")
                f_ic_eur = D_ZERO_4
                f_sf_eur = D_ZERO_4

                batch_inserts = []
                proc_updates = []
                refund_updates = []
                cb_inserts = []

                for b_no, ((tx_type, tx_curr, region), items) in enumerate(sorted(batch_groups.items()), start=1):
                    b_id = next_batch_id
                    next_batch_id += 1
                    batches_created += 1

                    b_tx_amt = Decimal("0.00")
                    b_eur_amt = Decimal("0.00")
                    b_ic_eur = D_ZERO_4
                    b_sf_eur = D_ZERO_4

                    if tx_type == "PURCHASE":
                        for ps_id, _, _, tx_amt, _, eur_amt in items:
                            ic = (eur_amt * IC_RATES[region]).quantize(D_Q4, rounding=ROUND_HALF_UP)
                            sf = (eur_amt * SCHEME_RATES[scheme]).quantize(D_Q4, rounding=ROUND_HALF_UP)
                            b_tx_amt += tx_amt
                            b_eur_amt += eur_amt
                            b_ic_eur += ic
                            b_sf_eur += sf
                            proc_updates.append((f_id, b_id, ic, sf, now, now, ps_id))
                            cleared_purchases_cnt += 1
                        f_purchase_eur += b_eur_amt
                    elif tx_type == "REFUND":
                        for ref_id, _, _, r_amt, _, r_eur in items:
                            b_tx_amt += r_amt
                            b_eur_amt += r_eur
                            refund_updates.append((f_id, b_id, now, now, ref_id))
                        f_refund_eur += b_eur_amt
                    else:
                        for cb_id, p_id, ps_id, m_id, arn, _, _, cb_amt, _, fx_val, cb_eur in items:
                            b_tx_amt += cb_amt
                            b_eur_amt += cb_eur
                            cb_inserts.append((
                                cb_id, p_id, ps_id, m_id, f_id, b_id, arn,
                                cb_amt, tx_curr, fx_val, cb_eur,
                                random.choice(CB_REASONS), "OPEN", now, now,
                            ))
                        f_cb_eur += b_eur_amt

                    f_tx_cnt += len(items)
                    f_ic_eur += b_ic_eur
                    f_sf_eur += b_sf_eur

                    batch_inserts.append((
                        b_id, f_id, b_no, tx_type, tx_curr, region,
                        len(items), b_tx_amt, "EUR", b_eur_amt, b_ic_eur, b_sf_eur, now,
                    ))

                f_net_eur = f_purchase_eur - f_refund_eur - f_cb_eur - f_ic_eur - f_sf_eur

                cur.execute(
                    """
                    INSERT INTO mc_visa_settlement_files (
                        file_id, file_name, card_scheme, settlement_date, settlement_currency,
                        batch_count, total_tx_count, total_purchase_eur, total_refund_eur,
                        total_chargeback_eur, total_interchange_eur, total_scheme_fee_eur,
                        net_clearing_eur, received_at
                    ) VALUES (%s, %s, %s, %s, 'EUR', %s, %s, %s, %s, %s, %s, %s, %s, %s);
                    """,
                    (
                        f_id, file_name, scheme, today, len(batch_inserts), f_tx_cnt,
                        f_purchase_eur, f_refund_eur, f_cb_eur, f_ic_eur, f_sf_eur, f_net_eur, now,
                    ),
                )
                execute_values(cur, "INSERT INTO mc_visa_clearing_batches VALUES %s", batch_inserts)

                if proc_updates:
                    cur.executemany(
                        """
                        UPDATE processing_settlements
                        SET clearing_file_id = %s,
                            clearing_batch_id = %s,
                            interchange_fee_eur = %s,
                            scheme_fee_eur = %s,
                            clearing_status = 'CLEARED',
                            cleared_at = %s,
                            updated_at = %s
                        WHERE proc_settlement_id = %s;
                        """,
                        proc_updates,
                    )
                if refund_updates:
                    cur.executemany(
                        """
                        UPDATE refunds
                        SET clearing_file_id = %s,
                            clearing_batch_id = %s,
                            status = 'SETTLED',
                            settled_at = %s,
                            updated_at = %s
                        WHERE refund_id = %s;
                        """,
                        refund_updates,
                    )
                if cb_inserts:
                    execute_values(
                        cur,
                        "INSERT INTO chargebacks VALUES %s ON CONFLICT (payment_id) DO NOTHING",
                        cb_inserts,
                    )

            conn.commit()

            # ==================================================================
            # TX 5: SCD Type 2 tarifs vienai shēmai un reģionam, valid_from 7 dienas atpakaļ.
            #       Aizver tikai tādu aktuālo rindu, kuras valid_from ir senāks par šo robežu,
            #       lai periods [vecais valid_from, backdate) paliek ar veco MDR.
            # ==================================================================
            tariff_msg = ""
            if cycle_no % args.tariff_every == 0:
                backdate = now - timedelta(days=args.tariff_backdate_days)
                cur.execute(
                    """
                    SELECT rule_id, merchant_id, card_scheme, card_region, pricing_model,
                           mdr_percent, fixed_tx_fee_eur, refund_fee_eur, chargeback_fee_eur,
                           fx_markup_percent, rolling_reserve_percent, rolling_reserve_hold_days
                    FROM fees_rules_client
                    WHERE valid_to IS NULL
                      AND valid_from < %s
                    ORDER BY random()
                    LIMIT 1
                    FOR UPDATE;
                    """,
                    (backdate,),
                )
                old_rule = cur.fetchone()
                if old_rule:
                    (
                        old_id, target_m, target_scheme, target_region, p_model, old_mdr,
                        f_tx, f_ref, f_cb, fx_mk, rr_pct, rr_days,
                    ) = old_rule
                    step = Decimal(random.choice(("-0.00100", "0.00100", "0.00150")))
                    new_mdr = max(Decimal("0.00350"), (old_mdr + step).quantize(D_Q5))
                    if new_mdr == old_mdr:
                        new_mdr = (old_mdr + Decimal("0.00100")).quantize(D_Q5)
                    cur.execute(
                        "UPDATE fees_rules_client SET valid_to = %s, updated_at = %s WHERE rule_id = %s;",
                        (backdate, now, old_id),
                    )
                    cur.execute(
                        """
                        INSERT INTO fees_rules_client (
                            rule_id, merchant_id, card_scheme, card_region, pricing_model,
                            mdr_percent, fixed_tx_fee_eur, refund_fee_eur, chargeback_fee_eur,
                            fx_markup_percent, rolling_reserve_percent, rolling_reserve_hold_days,
                            valid_from, valid_to, updated_at
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, NULL, %s);
                        """,
                        (
                            next_rule_id, target_m, target_scheme, target_region, p_model,
                            new_mdr, f_tx, f_ref, f_cb, fx_mk, rr_pct, rr_days, backdate, now,
                        ),
                    )
                    next_rule_id += 1
                    conn.commit()
                    tariff_msg = (
                        f" | SCD2 backdate {args.tariff_backdate_days}d: "
                        f"M{target_m} {target_scheme}/{target_region} {old_mdr}->{new_mdr} "
                        f"valid_from={backdate.isoformat()}"
                    )
                else:
                    tariff_msg = (
                        f" | SCD2 backdate: nav atvērta tarifa ar valid_from senāku par "
                        f"{args.tariff_backdate_days} dienām"
                    )

            print(
                f"[Cikls #{cycle_no} | {now.strftime('%H:%M:%S')}] "
                f"+{len(new_payments)} payments (no ID {first_new_pid}, +{len(new_gws)} GW) | "
                f"UPD: {captured_cnt} CAPTURED, {non_captured_cnt} other | "
                f"Clearing: +{files_created} faili ({batches_created} paketes, {cleared_purchases_cnt} proc) | "
                f"Ref: +{new_refunds_cnt}, CB: +{new_cbs_cnt}{tariff_msg}"
            )

            if args.once:
                break
            time.sleep(args.interval)

    except KeyboardInterrupt:
        print("\nRegulārā plūsma apturēta.")
    finally:
        cur.close()
        conn.close()


if __name__ == "__main__":
    main()