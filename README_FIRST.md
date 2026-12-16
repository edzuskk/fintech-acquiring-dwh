# 👋 Sāc šeit (`README_FIRST.md`)

Šis ir individuālā prakses projekta komplekts **FinTech PSP / Acquiring datu noliktavas (DWH)** izbūvei (`PostgreSQL CDC → Apache Flink → StarRocks → n8n & Grafana`).

---

## 📂 Faili šajā mapē un kādā secībā tos izmantot

| Secība | Fails | Kas tas ir un ko ar to darīt |
| :---: | :--- | :--- |
| **1.** | **`00_fintech_dwh_project_task.md`** | **Galvenā projekta specifikācija — sāc ar šī faila izlasīšanu!** Satur arhitektūru, tehniskās prasības, biznesa formulas, visus posmus (1.–6.) un nodošanas prasības. |
| **2.** | **`01_pg_dwh_ddl.sql`** | **Avota PostgreSQL shēma** (10 tabulas + `fintech_dwh_cdc_pub` publikācija). Apskati kolonnas un datu tipus, kad veidosi Bronze tabulas un transformācijas. |
| **3.** | **`02_seed_dwh_pg.py`** | **Sākotnējo datu ģenerators** (90 dienu vēsture + 10 deterministiski karantīnas darījumi). Nav jāstudē no galvas — palaiž pēc `00` instrukcijas. |
| **4.** | **`03_regular_loader_dwh_pg.py`** | **Regulārās plūsmas ģenerators** (jauni maksājumi, klīrings, atmaksas, chargebacki, SCD2 tarifu izmaiņas). Palaiž tikai **pēc** tam, kad Flink CDC jau strādā. |

> **Svarīgi:** failus `01`–`03` **nemaini** — tie simulē gatavu ārējo produkcijas sistēmu.

---

## 🚀 Pirmie soļi (īss ceļvedis)

1. **Izlasi `00_fintech_dwh_project_task.md`** un pievērs īpašu uzmanību sadaļai *"Vides, laika joslu un StarRocks arhitektūras prasības"* (tur ir vairāki tehniski nosacījumi, kas ietaupīs stundas debugošanas):
   * PostgreSQL: `wal_level=logical`, `max_replication_slots=20`, `max_wal_senders=20`.
   * StarRocks: viena BE mezgla vidē visām tabulām un MV obligāti `"replication_num" = "1"`.
   * Laika josla: visur **UTC**.
2. **Izveido savu privātu GitHub repozitoriju un piešķir piekļuvi mentoram** (pievieno mentoru kā *Collaborator* uzreiz 1. dienā un nosūti saiti uz repo). Ieliec tajā `00`–`03` failus, `.gitignore` un strādā ar regulāriem `commit` + `push`, lai mentors var sekot progresam.
3. **Sagatavo `docker-compose.yml`** (PostgreSQL 16, Flink 1.20 + CDC/StarRocks konektori, StarRocks 4.0 FE+BE, `n8n`, Grafana).
4. **Izstrādes laikā strādā ar mazāku datu apjomu:**
   ```bash
   python3 02_seed_dwh_pg.py --payments 200000 --days 90
   ```
   *(Tam nepieciešams `pip install psycopg2-binary`.)*
5. **Soli pa solim ej cauri posmiem no `00` dokumenta:**
   * **Bronze + Flink CDC** $\rightarrow$ pārbaudi 1. testu (0 rindu un 0.0000 summu nobīde starp PG un StarRocks).
   * **Tikai tad** palaid fonā `python3 03_regular_loader_dwh_pg.py --interval 60`.
   * **Silver (`fintech_dwh`)** $\rightarrow$ dimensijas, karantīna (tieši 10 rindas), norēķinu dzinējs, Rolling Reserve.
   * **Gold (`fintech_mart`)** $\rightarrow$ 3 Risk *Async MV*, Grafana panelis, Finance izmaksas, PnL, 3-līmeņu *Reconciliation* un `mv_clearing_check`.
   * **Orķestrēšana** $\rightarrow$ `n8n` *workflow* ar *backfill* režīmu.
6. **Gala pieņemšana:** kad viss strādā uz `200 000`, pārslēdzies uz pilno **`--payments 2000000 --days 90`**, izpildi visus **9 pieņemšanas testus** (6. tests par `chargeback_ratio_pct > 0.90 %` ir precīzs tikai uz 2M datiem) un sagatavo `REPORT.md`.
