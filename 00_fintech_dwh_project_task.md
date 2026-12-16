# 🏦 Noslēguma projekts (1.5 mēneši): Pilna cikla FinTech PSP/Acquiring DWH iekš StarRocks (PostgreSQL CDC → Flink → StarRocks SQL & n8n → Grafana & Finance)

## 🎯 Projekta mērķis

Tavs uzdevums ir uzbūvēt pilnvērtīgu, produkcijas paraugam atbilstošu **FinTech PSP / Acquiring datu noliktavu (DWH)** iekš **StarRocks**, kas barojas no 10 operatīvajām PostgreSQL tabulām (~2 000 000 maksājumu / 90 dienu vēsture + nepārtraukta reāllaika plūsma) un apkalpo **divus galvenos biznesa patērētājus**:

1. **Risk nodaļu (Grafana reāllaika panelis):** darījumu plūsma, *Approval Rate*, 3DS un atteikumu kodi, *Refund Ratio*, *Chargeback Ratio* (ar brīdinājumu virs Visa/MC `0.90 %` sliekšņa) un riska skores anomālijas.
2. **Finance nodaļu (Norēķini un saskaņošana `EUR`):** klientu tarifu piemērošana (`IC++` un `BLENDED`, MDR %, fiksētās komisijas, FX uzcenojums), **Rolling Reserve** ieturēšana un atbrīvošana pēc turēšanas termiņa, tirgotāju neto izmaksa vienmēr **`EUR`**, PSP tīrā marža un 3-līmeņu klīringa saskaņošana (*Reconciliation*).

Visa datu transformācija notiek **tīrā StarRocks SQL** (ELT *push-down* pieeja), savukārt orķestrēšanu, kļūdu karantīnas pārbaudi un brīdinājumus nodrošina **`n8n`** *workflow* (pieslēdzoties StarRocks caur MySQL `9030` portu).

---

## ⚙️ Vides, laika joslu un StarRocks arhitektūras prasības

Pirms darba sākuma ievēro šos obligātos tehniskos nosacījumus:

1. **Fiksētās versijas un resursi:**
   * **PostgreSQL 16+** ar starta parametriem **`wal_level=logical`**, **`max_replication_slots=20`** un **`max_wal_senders=20`**. Flink SQL `postgres-cdc` konektorā katrai `CREATE TABLE` avota tabulai vajag savu unikālu `slot.name`, arī vienā `EXECUTE STATEMENT SET` darbā. Vienu kopīgu slotu dala tikai Flink CDC YAML Pipeline. Divas avota tabulas ar vienu `slot.name` krīt ar `replication slot "..." is active for PID`. Kopīgajā CDC ir 10 avota tabulas, tātad 10 `slot.name`. Noklusējuma `10` ir tieši pilns, un pēc restarta palikušais vecais slots to pārsniedz. Bez `20` parādīsies `all replication slots are in use`.
   * **StarRocks 4.0+** (`FE` + `BE` atsevišķi, MySQL ports `9030`). Tā kā laboratorijā ir 1 BE mezgls, **visām StarRocks tabulām un MV obligāti jānorāda `"replication_num" = "1"`** (pretējā gadījumā `CREATE TABLE` neizpildīsies ar noklusēto `3`).
   * **Apache Flink 1.20** + `flink-connector-postgres-cdc` + `flink-connector-starrocks`.
   * Lokālajai mašīnai ieteicami **~16 GB RAM** Docker videi. Izstrādes laikā drīkst strādāt ar `--payments 200000`, bet gala pieņemšanai jāuzrāda pilnā **`--payments 2000000`** vide.
2. **UTC sienas laiks bez laika joslām:**
   * StarRocks `DATETIME` tips neglabā laika joslu. Visi datumi un laika zīmogi no PostgreSQL (`TIMESTAMPTZ`) un Flink (`TIMESTAMP_LTZ`) jākonvertē un jāsaglabā **UTC**. SCD Type 2 robežas (`valid_from`, `valid_to`) un visi dienas griezumi tiek vērtēti stingri **UTC**.
   * **`settlement_date` nav kolonna `processing_settlements`.** Tā ir `mc_visa_settlement_files.settlement_date`, pievienota caur `processing_settlements.clearing_file_id`. `cleared_at::date` ar šo dienu var nesakrist (klīringa brīdis var būt vēlāk nekā faila diena). `PENDING_CLEARING` un 10 karantīnas rindām `clearing_file_id` ir `NULL` — tām norēķinu dienas nav, un tās neiet `fct_merchant_settlements`.
3. **Kāpēc StarRocks (fiziskā datu izvietošana):**
   * **Bronze (`fintech_raw`):** visām 10 tabulām jābūt `PRIMARY KEY` tabulām, lai PostgreSQL `UPDATE` (piem., `AUTHORIZED` $\rightarrow$ `CAPTURED`) atjauninātu esošo rindu, nevis dublētu to. *Piezīme: ja atkārtoti laid `02_seed_dwh_pg.py`, pirms tam apturi Flink CDC un iztīri StarRocks tabulas (`TRUNCATE`), jo PostgreSQL `TRUNCATE` caur Flink PK tabulām netiek pārsūtīts.*
   * **Colocate grupa:** `payments`, `gw_transactions` un `processing_settlements` izvieto vienā `"colocate_with"` grupā uz `payment_id` (`DISTRIBUTED BY HASH(payment_id) BUCKETS 16`).
   * **Silver fakti (`fct_merchant_settlements`):** particionē pa faila `settlement_date` mēnesi (`PARTITION BY date_trunc('month', settlement_date)`). StarRocks 4.0 primārajā atslēgā obligāti ir partīcijas un bucket kolonnas, un šīs kolonnas `CREATE TABLE` sarakstā ir pirms pārējām. Tāpēc **`PRIMARY KEY (payment_id, settlement_date)`**, **`DISTRIBUTED BY HASH(payment_id)`**, **`ORDER BY (created_at, merchant_id, payment_id)`**. `settlement_date` pēc ieraksta vairs nemainās (primārās atslēgas vērtību StarRocks neļauj atjaunināt). `created_at` faktā ir `payments.created_at` (UTC) kopija. `release_date` sort key neliec. Izmaksas dienu nogriež partīcija. `created_at` ir prefix indekss iekš mēneša.
4. **Idempotence bez `BEGIN/COMMIT`:**
   * StarRocks neatbalsta daudzu vaicājumu transakciju atcelšanu (`ROLLBACK`). `fct_merchant_settlements` dienas un 7 dienu pārrēķins ir **`INSERT INTO` upsert** uz `PRIMARY KEY (payment_id, settlement_date)`. **`INSERT OVERWRITE` uz mēneša partīciju šim faktam nelieto:** viena diena nodzēstu pārējās tā mēneša dienas. `INSERT OVERWRITE` drīkst tikai tad, ja vaicājums pārraksta visu mēnesi.

---

## 🗺️ Kopējā arhitektūra

```text
[PostgreSQL OLTP: 10 tabulas, 2M maksājumu / 90 dienas]
        │  Flink CDC (pgoutput, incremental snapshot)
        ▼
┌──────────────────────────────────────────────────────────────┐
│ BRONZE: fintech_raw (1:1 OLTP spogulis StarRocks)            │
└───────────────────────────────┬──────────────────────────────┘
                                │
         ┌──────────────────────┴──────────────────────┐
         │ (Reāllaiks: Async MV)                       │ (Orķestrēts ELT: n8n → StarRocks SQL)
         ▼                                             ▼
┌──────────────────────────────┐   ┌───────────────────────────────────────────────────┐
│ GOLD (RISK) no bronzas:      │   │ SILVER: fintech_dwh (Star / Snowflake + Audit)    │
│ • mv_risk_realtime_5min      │   │ • dim_merchants, dim_date, dim_fx_rates_daily     │
│ • mv_risk_decline_reasons_15m│   │ • dim_fee_rules (SCD Type 2!)                     │
│ • mv_risk_merchant_daily     │   │ • int_settlements_calc (starptabula aprēķiniem)   │
│        │                     │   │ • dwh_error_rows (karantīna) & etl_run_log        │
│        ▼                     │   │ • fct_payment_attempts & fct_merchant_settlements │
│ [Grafana Risk Dashboard]     │   │ • fct_rolling_reserve_ledger                      │
└──────────────────────────────┘   └─────────────────────────┬─────────────────────────┘
                                                             ▼
                                   ┌───────────────────────────────────────────────────┐
                                   │ GOLD (FINANCE): fintech_mart                      │
                                   │ • mart_finance_merchant_payouts_daily (EUR)       │
                                   │ • mart_finance_psp_pnl_daily (EUR)                │
                                   │ • mart_finance_reconciliation_3way                │
                                   │ • mv_clearing_check (async no bronzas, šaurs)     │
                                   └───────────────────────────────────────────────────┘
```

---

## 🛠️ 1. posms: PostgreSQL avota sagatavošana (2 000 000 maksājumu)

1. Python ģeneratoriem vajag draiveri: `pip install psycopg2-binary`. Windows vidē `python` parasti ir tas pats, kas zemāk rakstītais `python3`.
2. Izpildi avota shēmas DDL:
   ```bash
   psql -h localhost -U postgres -d postgres -f 01_pg_dwh_ddl.sql
   ```
3. Palaid sākotnējo 2 000 000 maksājumu ģeneratoru (90 dienas + 10 deterministiski karantīnas brāķa darījumi):
   ```bash
   python3 02_seed_dwh_pg.py --payments 2000000 --days 90
   ```
4. Pēc Flink CDC palaišanas palaid fonā regulāro ģeneratoru:
   ```bash
   python3 03_regular_loader_dwh_pg.py --interval 60
   ```

---

## 🔄 2. posms: Bronze slānis (`fintech_raw`) un Flink CDC

1. Izveido StarRocks datubāzi `fintech_raw` ar visām 10 `PRIMARY KEY` tabulām (`"replication_num" = "1"`).
2. Izveido Flink CDC darbu (`postgres-cdc`, `pgoutput`, publikācija `fintech_dwh_cdc_pub`) ar:
   * `'scan.incremental.snapshot.enabled' = 'true'` un `'scan.incremental.snapshot.chunk.size' = '8192'` lielajām tabulām,
   * `'changelog-mode' = 'upsert'`,
   * `'sink.buffer-flush.max-bytes' = '16777216'`, `'sink.buffer-flush.interval-ms' = '5000'`.

---

## 🏗️ 3. posms: Silver slānis (`fintech_dwh`) — Tīrs StarRocks SQL & Biznesa Loģika

Visas transformācijas raksti kā **tīrus, idempotentus StarRocks `.sql` skriptus**.

### 3.1. Dimensijas un audita tabulas
* **`dim_date`**: kalendāra dimensija (`date_key`, `year`, `month`, `day_of_week`, `is_weekend` — brīvdiena ir **sestdiena un svētdiena**, svētku kalendāru neizmantojam). Diapazonam jāaptver vismaz **`[today - 100 days, today + 120 days]`**, lai nosegtu `-91` dienas karantīnu, sēklas `+45` dienu `rolling_reserve_release_date` un regulārā ģeneratora klīringus četru nedēļu laikā.
* **`dim_merchants`**: tirgotāju dimensija (`merchant_id`, `merchant_name`, `mcc_code`, `country_code`, `risk_tier`, `status`).
* **`dim_fx_rates_daily`**: ECB dienas valūtu kursi pret `EUR` katrai kalendāra dienai. Sēklā kursi ir tikai pirmdien–piektdien. Sestdienai un svētdienai piepilda **pēdējo darba dienas kursu** (nedēļas nogale nav karantīna). Lai nākamajā UTC dienā regulārā ģeneratora maksājumi nedabūtu `NULL` kursu, šo objektu veido kā *Async MV* / `VIEW` virs `dim_date` + `fintech_raw.fx_rates_ecb` (ar 3 *equi-join* `d`, `d - 1`, `d - 2` + `COALESCE`), vai regulāri atsvaidzina caur `n8n` / `SUBMIT TASK`.
* **`dim_fee_rules` (SCD Type 2)**: satur `rule_sk`, `merchant_id`, `card_scheme`, `card_region`, `pricing_model`, visus tarifa laukus un pus-atvērto periodu (`valid_from`, `valid_to`, `is_current`). Izmanto **`PRIMARY KEY (rule_id)`** ar `rule_sk = rule_id` (neģenerē `rule_sk` ar `ROW_NUMBER()` katrā solī, citādi pie `SCD2 backdate` vecā rinda dublēsies).
* **`etl_run_log`**: fiksē katru `n8n` izpildi (`run_id`, `target_date`, `started_at`, `finished_at`, `rows_processed`, `error_rows`, `status`).
* **`dwh_error_rows` (Karantīna)**: viena rinda uz `payment_id` (primārā atslēga `payment_id`). Avots ir `processing_settlements` ar `clearing_status = 'CLEARED'` un **`LEFT JOIN`** uz `mc_visa_settlement_files` un `gw_transactions`. **`INNER JOIN` uz failu vai filtrs `clearing_file_id IS NOT NULL` šīs 10 rindas pazaudē**, jo tām faila id ir tukšs. Sākotnējais ielādes logs ir visa vēsture: trīs rindas bez tarifa ir ap `now - 91 diena`, aiz 90 dienu griezuma. Šie darījumi netiek laisti uz `fct_merchant_settlements`:
  1. nav atrasts tarifs `dim_fee_rules` uz pilno atslēgu (`merchant_id + card_scheme + card_region + payments.created_at`),
  2. valūtai **nav nevienas rindas** `fx_rates_ecb` (sēklā tā ir tikai `CHF`). Trūkstoša tieši tā datuma rinda sestdienā vai svētdienā nav šis gadījums,
  3. ARN nesakrīt. Savieno **`processing_settlements.gw_tx_id = gw_transactions.gw_tx_id`** un tad salīdzini `arn`. Nesavieno pēc `arn`: brāķiem `1000007` un `1000008` vārtejas ARN sākas ar `74`, norēķina ARN ar `99`, un join pa ARN šīs rindas pazaudē,
  4. `settlement_amount_eur <= 0`.

### 3.2. Finance Norēķinu Dzinējs (`int_settlements_calc` $\rightarrow$ `fct_merchant_settlements`)
* **Valūtu kursu noteikums:** Finance slānis ņem jau ierakstītās vērtības no `processing_settlements` (`settlement_amount_eur`, `interchange_fee_eur`, `scheme_fee_eur`, `fx_rate_to_eur`). Shēmas kurss nav ECB pārrēķins un nav `ECB × 1.002`. Sēklā ne-EUR kurss ir ECB ± `0.0015`. Regulārajā plūsmā tas ir ECB × (1 ± `0.15 %`). `settlement_amount_eur` no `dim_fx_rates_daily` nepārrēķini, citādi 3 līmeņu paritāte izjūk. `dim_fx_rates_daily` ir riska slānim pirms klīringa.
* **`settlement_date`:** `mc_visa_settlement_files.settlement_date` caur `clearing_file_id`. Faktā paliek tikai `CLEARED` rindas ar aizpildītu `clearing_file_id` un bez karantīnas iemesla.
* **Pilnā tarifa piesaistes atslēga:** katram derīgajam `CLEARED` darījumam piesaisti `dim_fee_rules` pēc **visiem 4 nosacījumiem**:
  `ps.merchant_id = r.merchant_id AND ps.card_scheme = r.card_scheme AND ps.card_region = r.card_region AND p.created_at >= r.valid_from AND (r.valid_to IS NULL OR p.created_at < r.valid_to)`. Datums ir `payments.created_at`, nevis faila `settlement_date`. `fct_merchant_settlements` primārā atslēga ir `(payment_id, settlement_date)`.
* **Aprēķina formulas (`EUR`):**
  1. `client_mdr_fee_eur`:
     * `BLENDED`: `settlement_amount_eur * mdr_percent`
     * `IC_PLUS_PLUS`: `interchange_fee_eur + scheme_fee_eur + (settlement_amount_eur * mdr_percent)`
  2. `fixed_tx_fee_eur`: no tarifa līguma.
  3. `fx_markup_fee_eur`: `0.0000`, ja `tx_currency = 'EUR'`, citādi `settlement_amount_eur * fx_markup_percent`.
  4. `rolling_reserve_held_eur`: `settlement_amount_eur * rolling_reserve_percent`, atbrīvošanas datums `rolling_reserve_release_date = DATE_ADD(settlement_date, INTERVAL rolling_reserve_hold_days DAY)`.
  5. **Tirgotāja neto izmaksa par darījumu (`net_merchant_payout_eur`):**
     $$\text{net\_merchant\_payout\_eur} = \text{settlement\_amount\_eur} - \text{client\_mdr\_fee\_eur} - \text{fixed\_tx\_fee\_eur} - \text{fx\_markup\_fee\_eur} - \text{rolling\_reserve\_held\_eur}$$
  6. **PSP tīrā peļņas marža (`psp_net_margin_eur`):**
     $$\text{psp\_net\_margin\_eur} = (\text{client\_mdr\_fee\_eur} + \text{fixed\_tx\_fee\_eur} + \text{fx\_markup\_fee\_eur}) - (\text{interchange\_fee\_eur} + \text{scheme\_fee\_eur})$$

### 3.3. Rolling Reserve virsgrāmata (`fct_rolling_reserve_ledger`)
Virsgrāmata seko katras rezerves daļas stāvoklim. Primārā atslēga ir `(payment_id, entry_type)`. `HOLD` tiek izveidots faila `settlement_date` datumā. `RELEASE` stājas spēkā datumā `rolling_reserve_release_date`, kad `rolling_reserve_release_date <= CURRENT_DATE()`.
* **Svarīgi par dienas izmaksu:** Tā kā `net_merchant_payout_eur` jau ir atņēmis `rolling_reserve_held_eur`, dienas gala izmaksā (`final_payout_eur`) **HOLD otrreiz neatņem** — dienas izmaksai pieskaita tikai tās dienas `RELEASE` summas!

### 3.4. Risk faktu tabula (`fct_payment_attempts`)
1 rinda = 1 vārtejas mēģinājums (`gw_tx_id`), apvienojot `payments` + `gw_transactions` + `dim_fx_rates_daily` (konvertējot arī `DECLINED`/`REJECTED`/`FAILED`/`AUTHORIZED` mēģinājumus uz `amount_eur`, lai Risk nodaļa redz reāllaika apjomu `EUR` vēl pirms klīringa). Kolonnai `amount_eur` jābūt **`NULL` atļautai**, jo 3 `CHF` karantīnas darījumiem (`1000004..1000006`) nav ECB kursa.

---

## 📊 4. posms: Gold slānis (`fintech_mart`) — Risk (Grafana) & Finance

### 4.1. Risk nodaļa (Grafana + 3 atsevišķi *Async Materialized Views*)
Trīs skati lasa **bronzu** `fintech_raw` (`payments`, `gw_transactions`, attiecībām arī `refunds` un `chargebacks`) un atsvaidzinās no CDC. Tos nebūvē uz `fct_payment_attempts`: to atjauno `n8n`, un 60 sekunžu logs tad vairs nav reāllaiks. Apjoms `EUR` šajos skatos ir `tx_amount × pēdējais ECB kurss` (`rate_date <=` mēģinājuma UTC diena), nevis `settlement_amount_eur`.

> **Praktiska piezīme par nedēļas nogales ECB kursiem iekš *Async MV*:** `rate_date <= diena` šajā MV neliec. `fx_rates_ecb` ir tikai pirmdien–piektdien. Izveido `dim_fx_rates_daily` ar aizpildītām sestdienām un svētdienām (pēdējā darba dienas kurss) un equi-join pa datumu un valūtu. Otra iespēja ir trīs equi-join (`d`, `d - 1 day`, `d - 2 day`) pa datumu un valūtu ar `COALESCE(fx0.rate_to_eur, fx1.rate_to_eur, fx2.rate_to_eur)`. `refresh_mode = INCREMENTAL` ārējo join neatbalsta. Parastais `REFRESH ASYNC EVERY (INTERVAL 60 SECOND)` atbalsta.

*Approval Rate* un atteikumu kodi neiet vienā `GROUP BY` (ar `decline_code` grupā apstiprinājuma procents kļūst `0 %` vai `100 %`). Tāpēc ir **3 atsevišķi skati** (`REFRESH ASYNC EVERY (INTERVAL 60 SECOND)`).

`now()`, `current_date()` un `current_timestamp()` šo skatu definīcijā neliec. `CREATE` izies, pirmā atsvaidzināšana kritīs ar `MV contains non-deterministic functions`. Laika spainis ir `time_slice(...)`. Svaigo logu filtrē Grafana vai parasts `VIEW` virsū.

1. **`mv_risk_realtime_5min`** (bez `decline_code`!): 5 minūšu logā pa `gateway_provider`, `card_scheme`, `bin_country`:
   * mēģinājumu skaits (`COUNT(gw_tx_id)`),
   * **`approval_rate_pct`**: `CAPTURED` mēģinājumu īpatsvars pret **visiem mēģinājumiem (`gw_tx_id`)**,
   * **`three_ds_rate_pct`**: mēģinājumu īpatsvars ar `three_ds_status = 'Y'`,
   * vidējais `risk_score` un apjoms `EUR`.
2. **`mv_risk_decline_reasons_15m`**: 15 minūšu logā pa `gateway_provider`, `card_scheme`, `bin_country`, `decline_code` (`WHERE gw_status <> 'CAPTURED' AND decline_code IS NOT NULL`) — atteikumu skaits un apjoms `EUR`.
3. **`mv_risk_merchant_daily`**: dienas grauds `GROUP BY DATE(payments.created_at UTC), merchant_id` ar `captured_count`, `refund_count`, `chargeback_count`. Bez `now()`. Chargeback skaita **visus** `cb_status`: `OPEN`, `REPRESENTMENT`, `WON`, `LOST`, un tikai tos, kuru `payment_id` ir šīs dienas CAPTURED kopā.
   30 dienu attiecību rēķina parasts skats **`v_risk_merchant_ratios_30d`** vai Grafana vaicājums virs šī MV: `payment_day >= CURRENT_DATE() - INTERVAL 30 DAY`, tad
   * `refund_ratio_pct = SUM(refund_count) / SUM(captured_count) * 100`
   * `chargeback_ratio_pct = SUM(chargeback_count) / SUM(captured_count) * 100` (kolonna jau ir procentos: `1.65` nozīmē 1,65 %, slieksnis ir `> 0.90`)
   * Ar noklusējuma `--merchants 200` un **`--payments 2000000`** augsts risks ir `merchant_id` 1..10, attiecība ap 1,2–1,9 %. Ar `--payments 200000` tā pati attiecība ir pārāk trokšņaina: daļa augsta riska tirgotāju paliek zem 0,90 %, un daļa parasto pārsniedz. 6. tests ir tikai uz 2 000 000.

**Grafana panelis (pieslēgts pie StarRocks MySQL `9030` porta):**
* Reāllaika *Approval Rate %*, *3DS %* un apgrozījums `EUR` pa vārtejām un shēmām.
* Top atteikumu kodi (`decline_code`) un *High-Risk* BIN valstis.
* **Risk Watchlist tabula + Alerts:** visi tirgotāji, kuriem **`chargeback_ratio_pct > 0.90 %`** (5–10 augsta riska tirgotājiem datos šim jāieslēdzas automātiski!).

### 4.2. Finance nodaļa (Norēķini `EUR` un 3-līmeņu *Reconciliation*)
Izveido 3 Gold skatus/tabulas:
1. **`mart_finance_merchant_payouts_daily`**: dienas izmaksas rēķins katram tirgotājam **`EUR`**. Pirkumu neto un marža krīt **faila `settlement_date`**. Atmaksa krīt **`refunds.settled_at` UTC datumā** un tikai statusā `SETTLED`. `PENDING` ar tukšu `settled_at` dienas izmaksā vēl neiet. Chargeback krīt **`chargebacks.received_at` UTC datumā**. `RELEASE` krīt savā `rolling_reserve_release_date`. Vaicājumu sāc no visu 4 avotu `(payout_date, merchant_id)` **`UNION` atslēgām** (nevis `FROM fct_merchant_settlements LEFT JOIN ...`), lai nepazustu dienas, kad tirgotājam nav pirkumu, bet ir rezerves `RELEASE`, atmaksa vai chargeback.
   $$\text{final\_payout\_eur} = \sum \text{net\_merchant\_payout\_eur} + \text{rr\_released\_eur} - \text{refund\_amount\_eur} - \text{refund\_fees\_eur} - \text{cb\_amount\_eur} - \text{cb\_fees\_eur}$$
   `net_merchant_payout_eur` jau satur ieturēto rezervi. `rr_released_eur` ir tikai šīs dienas atbrīvojumi. Atmaksa var būt **daļēja**: atņem `refund_amount_eur`, nevis pilno `settlement_amount_eur`. Vienam `payment_id` ir visvairāk viena atmaksa vai viens chargeback, nekad abi.
2. **`mart_finance_psp_pnl_daily`**: PSP uzņēmuma dienas ieņēmumi, shēmu/interchange izmaksas un tīrā marža `EUR` pa `pricing_model` (`IC_PLUS_PLUS` vs `BLENDED`) un `card_region` (`EEA` vs `NON_EEA`). Diena ir tā pati faila `settlement_date`.
3. **`mart_finance_reconciliation_3way`**: 3 līmeņu saskaņošana **tikai pirkumiem** pa failu (izmanto **`LEFT JOIN` + `COALESCE(..., 0)`** no `mc_visa_settlement_files`, lai faili bez pirkumiem, piemēram, tikai ar atmaksām, nedotu `NULL` starpību). Trīs summas:
   * `mc_visa_settlement_files.total_purchase_eur`, `total_interchange_eur`, `total_scheme_fee_eur`
   * `mc_visa_clearing_batches` ar `tx_type = 'PURCHASE'` (`total_settlement_eur`, `total_interchange_eur`, `total_scheme_fee_eur`, `tx_count`)
   * `processing_settlements` ar `clearing_status = 'CLEARED'` un aizpildītu `clearing_file_id` (`settlement_amount_eur`, `interchange_fee_eur`, `scheme_fee_eur`, rindu skaits)
   * **`diff_cnt`** ir pirkumu rindu skaits: `SUM(batch.tx_count)` pret `COUNT(processing_settlements)` šim failam. Tas **nav** `mc_visa_settlement_files.total_tx_count` — tur ir arī refund un chargeback, un tad nulle nesanāk.
   * `diff_gross_eur` un `diff_ic_eur` tāpat tikai no pirkumu kolonnām. Karantīnas rindas te neiet, jo tām `clearing_file_id` ir tukšs. Atmaksas un chargeback ir dienas izmaksā, šajā saskaņošanā to nav.

### 4.3. Šaurs klīringa kontrolskats (`mv_clearing_check`)
Oficiālais norēķinu skaitlis ir `fct_merchant_settlements`, ko raksta `n8n`. Blakus tam ir **viens async materiālizētais skats no bronzas**, nevis no fakta. Tas atkārto tikai klīringa summas un ļauj tās salīdzināt ar faktu. Tarifs, MDR, rolling reserve, atmaksa un chargeback šajā skatā neiet. Grauds ir viena rinda uz `payment_id`. Kolonnas:

* `payment_id`
* `settlement_amount_eur`
* `interchange_fee_eur`
* `scheme_fee_eur`
* `settlement_date` (faila diena caur `clearing_file_id`)

Avots ir `fintech_raw.processing_settlements` ar `CLEARED` un aizpildītu `clearing_file_id`, savienots ar `mc_visa_settlement_files`. Desmit karantīnas rindas te neparādās. Atsvaidzināšana: `REFRESH ASYNC EVERY (INTERVAL 60 SECOND)`, `"replication_num" = "1"`.

Salīdzinājums ar faktu ņem tikai tos `payment_id`, kuriem bronzas `processing_settlements.updated_at` ir **vecāks par pēdējo veiksmīgo** `etl_run_log.finished_at`. Šīm rindām summas un rindu skaits sakrīt. Rindas, kas bronzā parādījušās pēc šī cikla, drīkst būt skatā un vēl nebūt faktā. Tā ir nobīde, nevis kļūda.

---

## ⚙️ 5. posms: Orķestrēšana ar `n8n`

Izveido `n8n` *workflow* (`workflows/fintech_dwh_etl.json`), kas:
1. Ir palaižams gan pēc grafika (*Schedule Trigger*), gan manuāli ar parametru `target_date` (*Backfill* režīms).
2. Caur **MySQL mezglu** (`StarRocks:9030`) secībā izpilda tīros StarRocks SQL soļus (`etl_run_log` sākums $\rightarrow$ dimensijas $\rightarrow$ starptabula $\rightarrow$ karantīna `dwh_error_rows` $\rightarrow$ faktu *upsert* $\rightarrow$ Gold atjaunošana $\rightarrow$ `etl_run_log` beigas).
   Regulārais ģenerators ik pēc dažiem cikliem tarifu vienai shēmai un reģionam atver ar `valid_from = now() - 7 dienas`. Pārrēķini visus maksājumus ar `payments.created_at >= valid_from`. Kalendārā tas ir `valid_from` UTC diena līdz šodienai, ieskaitot (līdz 8 dienām, jo robeža nav pusnaktī). Raksti ar `INSERT INTO`. `INSERT OVERWRITE` uz mēneša partīciju šo logu nedrīkst.
3. Nolasa 1 kopsavilkuma rindu (`error_rows_cnt`, `recon_diff_eur`, `high_cb_merchants_cnt`) un caur **`IF` mezglu** izveido brīdinājumu, ja `recon_diff_eur <> 0` vai atrasti jauni karantīnas/riska gadījumi.

---

## ✅ 6. posms: Obligātie pieņemšanas testi (Validation)

1. **Bronze paritāte:** pēc sākotnējās 2M ielādes un vismaz 5 regulārā ģeneratora cikliem starp PostgreSQL un StarRocks `fintech_raw` ir **`0` rindu un `0.0000` kopsummu nobīde** visās 10 tabulās (apstiprinot, ka `PRIMARY KEY` *upsert* nedublē atjauninātās rindas).
2. **Karantīnas (`dwh_error_rows`) pārbaude:** tieši **10** sēklas rindas, `payment_id` `1000001`..`1000010` (3 pirms `valid_from`, ap 91 dienu atpakaļ, 3 `CHF`, 2 ar ARN `74` pret `99`, 2 ar `settlement_amount_eur <= 0`). Neviena nav `fct_merchant_settlements`. Tās atrod `LEFT JOIN` pa visiem `CLEARED`, arī bez faila id un aiz 90 dienu loga. Sestdienas un svētdienas `USD`/`GBP`/`PLN`/`SEK` šeit neparādās. Pēc regulārā ģeneratora šie 10 joprojām ir vienīgie brāķi.
3. **3-līmeņu *Reconciliation*:** `mart_finance_reconciliation_3way` uzrāda **`0` failu ar nobīdi** (`diff_cnt = 0` pirkumu rindām, `diff_gross_eur = 0.00`, `diff_ic_eur = 0.0000`). Salīdzinājums pret `total_tx_count` šo testu nenokārto.
4. **SCD Type 2 tarifu pierādījums:** izvēlies tirgotāju, kuram tarifs mainījās perioda vidū (`merchant_id % 3 = 0`), un pierādi ar SQL, ka darījumi *pirms* `valid_to` tika aprēķināti ar veco `mdr_percent`, bet *pēc* — ar jauno (saglabājot 1:1 darījumu skaitu bez 4× *fan-out* reizināšanas!).
5. **Rolling Reserve cikls un dienas izmaksa:** pierādi, ka tirgotājam ar `rolling_reserve_percent > 0` 90 dienu datos redzamas gan `HOLD`, gan pēc 14/30/45 dienām atbrīvotās `RELEASE` summas, un `final_payout_eur` neatņem `HOLD` divreiz.
6. **Idempotence un Risk Grafana:** palaid `n8n` *workflow* divas reizes pēc kārtas vienai un tai pašai `target_date` dienai — rindu skaits un summas Gold tabulās nemainās; pievieno Grafana ekrānuzņēmumu ar augsta riska tirgotājiem (`chargeback_ratio_pct > 0.90 %`).
7. **Divas datuma asis:** `EXPLAIN` vaicājumam ar vienu `settlement_date` dienu rāda vienu mēneša partīciju. `EXPLAIN` vaicājumam ar īsu `created_at` logu rāda prefix filtru uz `created_at` (pirmo `ORDER BY` kolonnu). `release_date` šajā atslēgā nav.
8. **`mv_clearing_check`:** rindām, kuru bronzas `updated_at` ir vecāks par pēdējo veiksmīgo `etl_run_log.finished_at`, skata un `fct_merchant_settlements` rindu skaits un trīs summas (`settlement_amount_eur`, `interchange_fee_eur`, `scheme_fee_eur`) sakrīt. Svaigākas bronzas rindas, kuru faktā vēl nav, pieraksti atskaitē kā nobīdi.
9. **Tarifs atpakaļ datumā:** pēc ģeneratora rindas `SCD2 backdate 7d` palaid workflow visām UTC dienām no `valid_from` datuma līdz šodienai. Maksājumiem ar šo `merchant_id + card_scheme + card_region` un `created_at >= valid_from` faktā stāv jaunais `mdr_percent`. To `payment_id` skaits faktā nemainās, jo raksts ir upsert, nevis mēneša `INSERT OVERWRITE`.

---

## 📋 Ko iesniegt pieņemšanai (Deliverables)

Visi rezultāti jāglabā **privātā GitHub repozitorijā**, kuram 1. dienā piešķirta piekļuve mentoram (*Collaborator*):

1. **`docker-compose.yml`** — pilna vide (PostgreSQL 16, Flink 1.20, StarRocks 4.0 FE+BE, `n8n`, Grafana).
2. **`sql/bronze/`** — StarRocks `fintech_raw` DDL un Flink CDC konveijers.
3. **`sql/etl/`** — tīri, numurēti StarRocks SQL skripti Silver (dimensijas, starptabula, karantīna, fakti) un Gold slāņiem.
4. **`workflows/fintech_dwh_etl.json`** — eksportēts `n8n` orķestrēšanas *workflow*.
5. **`grafana/risk_dashboard.json`** — eksportēts Grafana Risk nodaļas panelis.
6. **`REPORT.md`** — atskaite ar visu 9 pieņemšanas testu rezultātiem, `EXPLAIN` plāniem (testi 7) un Grafana ekrānuzņēmumiem.

---

## ℹ️ Kā reālais `madfin` produkts atšķiras no šī mācību modeļa

Šis uzdevums ir izveidots kā mācību un arhitektūras paraugs. Ar madfin sakrīt divas lietas. Partīcijas ass ir izmaksas datums, sort key ir otra ass (`created_at`). Oficiālais skaitlis un šaurais `mv_clearing_check` dzīvo blakus: skatā nav tarifa un rezerves, nobīde aiz pēdējā ielādes cikla nav kļūda. Produktā oficiālo žurnālu saraksta Timescale, un StarRocks to saņem ar CDC. Šeit oficiālais skaitlis ir `fct_merchant_settlements`.

Pārejot uz īsto martu, ņem vērā šīs atšķirības:
* **Tarifa piesaiste:** produktā tarifs ir piesaistīts *introducer* un datumam, nevis `(merchant_id, card_scheme, card_region)`.
* **MDR formāts:** produktā MDR glabājas kā procenti (`4.3` = `4.3 %`), šeit — kā decimāldaļa (`0.01450` = `1.45 %`).
* **Ieņēmumu un izmaksu formula:** produktā nav atsevišķa `IC++` un `BLENDED` zara. Ieņēmums ir `MDR + fiksētā maksa - interchange`. Scheme fee ieņēmumā neiet. Shēmas kursa `1.002` korekcija arī neiet ieņēmumā.
* **FX kursi:** produktā `GBP` nāk no ECB bez `1.002`, pārējās valūtas no shēmas kursa, kuru marts dala ar `1.002`. Šajā mācību modelī sistemātiska `1.002` reizinājuma nav: ne-EUR `fx_rate_to_eur` ir ECB ar mazu troksni (sēklā ± `0.0015`, regulārajā plūsmā ± `0.15 %`), un finance slānis lieto jau ierakstīto kursu.
* **Rolling Reserve:** produktā rezerve ir `rr_held` un `unhold_date` tajā pašā darījuma rindā ar maksimālo uzkrājuma griestu limitu (atbrīvošana neiegrāmato atsevišķu pozitīvu virsgrāmatas ierakstu).
* **Refunds / Chargebacks:** produktā tie ir atsevišķi darījumu ieraksti ar negatīvu `settlement_amount`, nevis divas atsevišķas avota tabulas; papildus produktā ir arī *decline fee*.