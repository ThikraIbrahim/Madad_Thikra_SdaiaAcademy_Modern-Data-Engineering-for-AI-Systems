# Madad | Modern Data Engineering

An end-to-end **PySpark and Delta Lake Mini-Lakehouse** that turns raw order-event logs into traceable Bronze records, deduplicated and quarantined Silver events, and reliable point-in-time Gold snapshots for order fulfilment and shipping analytics.

**Developer:** Thikra Alsuwaylihi

**Project type:** Three-day cumulative hands-on capstone project

[![Open the executed notebook in GitHub](https://colab.research.google.com/assets/colab-badge.svg)](https://colab.research.google.com/github/ThikraIbrahim/Madad_Thikra_SdaiaAcademy_Modern-Data-Engineering-for-AI-Systems/blob/main/notebooks/Madad_Thikra_SdaiaAcademy_Modern_Data_Engineering_for_AI_Systems.ipynb)


## Project overview

Madad addresses a core operational question for an order-fulfilment and shipping team tracking orders across multiple warehouses (`N` = North, `S` = South):

> **At 09:00 UTC, what did we actually know about each order that is eligible for follow-up?**

The pipeline ingests synthetic JSON Lines (`JSONL`) order lifecycle events (`CREATED`, `SHIPPED`, `DELIVERED`) across a three-layer lakehouse architecture (**Bronze → Silver → Gold**), while routing invalid records to **Quarantine** and exact duplicate resends to a **Replay Audit** log. It prepares reproducible, leakage-free shipment features for downstream analytics and modelling without training an ML model, building a UI, or deploying a production system.

### Key identifiers and timestamps

| Field | Meaning |
| --- | --- |
| `order_id` | Identifies a customer order across multiple lifecycle events |
| `event_id` | Identifies a logical event (exact resends share an `event_id`) |
| `arrival_id` | Identifies each individual incoming record arrival |
| `event_time` | When the event actually occurred |
| `arrival_time` | When the record reached the system |

## Architecture

```text
Synthetic JSONL Files
  ├── Batch (initial.jsonl) ──────────┐
  └── Stream (arrivals_01/02.jsonl) ──┼──► Delta Bronze (raw JSON payload + source_file)
                                      │
                                      ├──► Quarantine (contract/key/time rejections)
                                      ├──► Replay Audit (exact_replay records)
                                      ├──► Delta Silver (1 valid row per event_id)
                                      └──► Delta Gold (1 row per eligible order & snapshot_day < 09:00 UTC)
```
- **Bronze grain:** Every raw arrival retained with its original JSON text (`payload`) and `source_file` for lineage and auditing.
- **Silver grain:** One valid, deduplicated event per `event_id` merged via Delta Lake `MERGE`.
- **Gold grain:** One row per eligible order and daily snapshot date (`2026-11-10` and `2026-11-11`).
- **Strict 09:00 UTC cutoff:** An event enters the snapshot only if **both** `event_ts` and `arrival_ts` are strictly earlier than `09:00:00 UTC` (equality is excluded).

## Verified results & evidence

Observed outputs from the notebook run (note that this project uses a small synthetic fixture on Colab CPU and does not measure production latency, cost, or scalability):

| Stage | Observed Result | Key Verification |
| --- | --- | --- |
| **Day 1 (Land & ETL/ELT)** | `12` Bronze arrivals from `initial.jsonl` | Both ETL and ELT returned distinct `CREATED` orders `O1`, `O2`, `O3` for `2026-11-10` |
| **Day 2 (Contract, Gate & Recovery)** | `12` raw = `9` Silver + `2` quarantined + `1` replay; `5` Gold rows | Deliberate `delivery_before_shipment: O1` test was blocked without changing Gold; targeted backfill of `2026-11-10` preserved `2026-11-11` |
| **Day 3 (Stream & Reconcile)** | `17` Bronze = `12` Silver + `3` quarantined (`A11`, `A12`, `A17`) + `2` replays (`A10`, `A16`); `5` Gold rows | Checkpoint reread added `0` rows; batch vs. streaming keys/Gold values and bulk vs. single-order features (`O2`, `O5`) matched |

- **Why resends are not double-counted:** Exact replays (`A10` for `E02` and `A16` for `E04`) are routed to the replay audit log as `exact_replay` and excluded from Silver merges, leaving one canonical event per `event_id`.
- **Why `E15` is in Silver but excluded from the 09:00 Gold snapshot:** `E15` occurred at `08:55` (before `09:00`) but arrived at `10:05` (after `09:00`). It remains valid in Silver, while the strict `< 09:00 UTC` arrival-time filter prevents late-arriving information from leaking into the `09:00` snapshot (it appears when queried at an `11:00:00 UTC` cutoff).
- **Evidence locations:** Detailed cell outputs, the Day 2 rejection/recovery proof, and the pasted `madad_self_check()` report live in `notebooks/Madad.ipynb`.

## Technical pipeline

1. **Setup:** Pin and install `PySpark 4.0.1` and `delta-spark 4.0.0`, verify Java 17/21 compatibility, download and SHA-256 verify Delta JARs, and initialize a UTC Spark session.
2. **Day 1:** Generate synthetic `initial.jsonl`, land raw rows into Delta Bronze, compare ETL vs. ELT queries, and inspect Spark execution plans.
3. **Day 2:** Validate Bronze against the data contract, isolate rejections in Quarantine and exact resends in Replay Audit, merge canonical events into Silver, build Gold snapshots, test the `delivery_before_shipment` gate, and perform a targeted single-day backfill.
4. **Day 3:** Ingest `arrivals_01.jsonl` and `arrivals_02.jsonl` with Spark Structured Streaming, verify checkpoint idempotency, reconcile streaming vs. batch outputs, validate single-order vs. bulk parity, and generate `run_report.json`.
5. **Self-check:** Run the automated technical self-check cell (`madad_self_check()`) in the same session to verify the live tables and outputs.

## Quick start

1. Open [notebooks/Madad.ipynb](notebooks/Madad_Thikra_SdaiaAcademy_Modern_Data_Engineering_for_AI_Systems.ipynb) in **Google Colab** using the **Open in Colab** badge at the top.
2. Select a **CPU** runtime (no GPU, Docker, API keys, or paid subscription required).
3. Run the **Setup** cell first and wait for `Setup OK` (requires internet on the first run to download PySpark/Delta dependencies).
4. Run **Setup**, **Day 1**, **Day 2**, and **Day 3** in order.
5. **Fresh runtime vs. repeat run:** Resetting the Colab runtime discards temporary Delta tables and checkpoints, so rerun Setup and earlier days to rebuild. Rerunning the Day 3 stream within the same session keeps the checkpoint and ingests `0` new rows.

## Limitations

- All data are synthetic teaching fixtures generated inside the notebook; no real customer or order records are used.
- The local file stream and Colab CPU timings are for functional verification only and do not represent production latency, cost, or scalability.
- Temporary Spark/Delta runtime folders and checkpoints are intentionally excluded from GitHub.

## Training-program attribution

This project was completed for the **Madad — Modern Data Engineering Workshop**, a three-day hands-on program guided by the **SDAIA Academy AE-306** teaching reference.

Training-program reference: [SDAIA Academy on GitHub](https://github.com/SDAIAAcademy).
