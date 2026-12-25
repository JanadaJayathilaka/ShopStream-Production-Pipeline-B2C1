# Capstone Project 01 · ShopStream Production Pipeline

**Step: Integrate.** Build, run and prove one pipeline that carries ShopStream's orders from an operational database all the way to a fast analytical API.

**Path:** CSV fixtures › PostgreSQL › your ETL tool › HDFS › Hive Bronze › Silver › Gold › marts › HBase HFile bulk load › REST API

Start with the project guide, [`Bootcamp 02 Capstone Project 01 - ShopStream Production Pipeline.pdf`](Bootcamp%2002%20Capstone%20Project%2001%20-%20ShopStream%20Production%20Pipeline.pdf). It walks through the nine phases in order, with what you should see at each step, the expected numbers, the marking scheme and the defence questions. The brief in [`shopstream-capstone/README.md`](shopstream-capstone/README.md) describes the same project. Read both end to end before you start.

Capstone Project 01 is worth 100 points. The deadline and how to hand in are on the LMS.

| File or folder | What it is |
|---|---|
| `Bootcamp 02 Capstone Project 01 - ShopStream Production Pipeline.pdf` | Project guide: setup, the nine phases, expected numbers, assessment, defence and Common Issues |
| `shopstream-capstone/datasets/` | Synthetic source data: `batch_01` (five tables) and `batch_02` (more orders, items and payments) |
| `shopstream-capstone/postgres/` | PostgreSQL DDL, repeatable loaders and source validation |
| `shopstream-capstone/schemas/` | Hive DDL: source, Bronze, Silver, Gold and mart tables |
| `shopstream-capstone/hive_queries/` | The supplied transformations, run in order 01 to 05 |
| `shopstream-capstone/specifications/` | Data dictionary, pipeline, HBase and API contracts |
| `shopstream-capstone/validation/` | Hive quality checks and the expected metrics for each batch |
| `shopstream-capstone/student_submission/` | Where your work and evidence go |

## What is supplied and what you build

The data model and the core Hive SQL are supplied. Your job is to integrate, automate, validate and operate them: pick an ETL or orchestration tool (NiFi, Airflow or another), extract PostgreSQL to HDFS, run the Hive stages in order, bulk-load HBase with real HFiles, and serve the marts through a REST API that reads HBase.

## Before you start

- Work inside `Capstone/shopstream-capstone/`. When the brief says "the repository root", it means that folder: the `psql` `\copy` paths are relative to it.
- Use PostgreSQL 9.6 or later (tested with 16) on your laptop or in Docker. Cloudera QuickStart does not include a suitable PostgreSQL.
- Do not edit the supplied datasets, schemas or queries. Put everything you write in `student_submission/`.
- Keep passwords and connection secrets out of git.

Stuck on setup? Post in **#setup-help** on Discord with the exact command and the error lines.
