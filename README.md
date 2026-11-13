# Lakehouse//RT POC test kit

This kit runs your dashboard queries on two Databricks SQL warehouses and measures them the same way:

- **`poc-dbsql`**: the baseline, a Databricks SQL Serverless warehouse with up to 3 clusters, at the size you run in production or one size smaller
- **`poc-rt`**: a [Lakehouse//RT](https://docs.databricks.com/aws/en/compute/sql-warehouse/real-time) warehouse reading the same tables

It measures three things: **latency** (each query on its own), **load** (many queries at once, at and above your busiest minute so far) and **cost** (DBUs each warehouse used).

Everything runs inside your Databricks workspace, as you, with your permissions. The kit only reads your dashboard tables. The only thing it writes is its own log table, and it calls nothing outside your workspace.

## What's in this repo

| File | What it is | Do you edit it? |
|---|---|---|
| `poc_run_test.py` | A Databricks notebook that runs the tests. It has four modes: `check`, `smoke`, `latency` and `load`. | No |
| `poc_results.py` | A Databricks notebook that turns the test runs into three tables: latency, load and cost. | No |
| `poc_queries.sql` | The query file: the dashboard queries the tests run, on both warehouses. | Yes, you fill it in |
| `RUNBOOK.md` | The full step-by-step guide: setup, each test, troubleshooting and a test log. | No |
| `sql/` | Numbered SQL files you run yourself: grants, workload numbers, checks on your tables, and tuning | Only the placeholders |
| `LICENSE.md`, `SECURITY.md` | The license, and how to report a security issue | No |

### What the four modes of `poc_run_test` do

| Mode | What it does | How long |
|---|---|---|
| `check` | Checks your settings, the two POC warehouses, your permissions, the log table and the query file, and creates or upgrades the log table. Sends SELECT 1 to each warehouse. | 1 to 3 minutes |
| `smoke` | Runs every query in the query file once on the chosen warehouse, and lists any that fail. | A few minutes |
| `latency` | Stops and restarts the chosen warehouse, then runs every query 4 times, one at a time. Round 1 is the first touch; rounds 2 to 4 are warm. | 10 to 40 minutes |
| `load` | Optionally ramps from a low rate, then holds the target for 2 or 15 minutes. At 1x the target is your busiest minute so far. | Target duration plus ramp, warm-up and cleanup |

### What `poc_results` shows

| Table | What it shows |
|---|---|
| 1. Latency | Per query and time window: first touch, median and slowest warm run on each warehouse, timeouts, and whether row counts match |
| 2. Load | Per load test: client outcomes and wait percentiles, server timings and history coverage, and peak client waits |
| 3. Cost | DBUs per POC warehouse per day, with list cost |

## How the measurements work

- Each query goes to the warehouse through the [Databricks SQL Statement Execution API](https://docs.databricks.com/aws/en/dev-tools/sql-execution-tutorial), the way an application sends it. The harness uses a monotonic client deadline. PENDING or RUNNING at that deadline counts as timed out. It then requests cancellation and checks the server state for a separate 5-second cleanup budget. A late server success remains a client timeout.
- Every run is made unique, so the result cache can't answer. The tests time the engine, not a stored answer.
- Client outcomes and wait times come from the harness log; client waits exclude cleanup. Server execution and queue times come from [query history](https://docs.databricks.com/aws/en/admin/system-tables/query-history). DBUs come from the billing system table. These measurements answer different questions and are labeled separately.
- For every query, the row counts from the two warehouses are compared.

## What happens when you click Run all

In every mode, `poc_run_test`:

1. Reads the boxes at the top of the notebook, and the query file in its own folder.
2. Finds `poc-dbsql` and `poc-rt` by name. It never starts, stops or queries any other warehouse.
3. Wraps each query so it returns one extra column with a unique tag (`poc_run_tag`). The answer is otherwise unchanged, but the result cache can't serve it, so every run is timed on the engine.
4. Sends each query to the chosen warehouse through the Statement Execution API, and waits up to the client timeout (box 7). A query still pending or running then is counted as timed out; cancellation is requested and checked separately.
5. Writes one row per query run to the log table: the run ID, the query label, the warehouse, the statement ID, the client outcome, initial and last observed server states, full API errors, cancellation diagnostics, configured warehouse limits, row counts, and client timestamps.

Then, by mode:

- **check** looks at the settings, both warehouses, your permissions, the log table and the query file. The only query it sends is `SELECT 1`, to confirm you can use each warehouse.
- **smoke** runs each query once.
- **latency** stops and restarts the warehouse first, so round 1 is a true first touch, then runs every query 4 times, one at a time.
- **load** first runs each query once as a warm-up, which isn't counted. A failed or timed-out warm-up stops the test and saves its diagnostics. It then cycles equally through the query file, sending each query independently of earlier completions. **8. Load pattern** chooses an immediate target rate (`constant`, the default) or a gradual increase (`ramp`). Box 4 is the full time at target, excluding the ramp. The target is box 6 times box 3, divided by 60. Progress shows each stage and its UTC start.

`poc_results` shows client outcomes immediately and joins server timings when query history arrives. Client percentiles include answered and timed-out requests; request errors and legacy unknown outcomes are counted separately. A server FINISHED record never overrides a logged client timeout. Cost comes from the billing system table.

## What you need first

The full steps are in [RUNBOOK.md](RUNBOOK.md), Part A. In short:

1. **Lakehouse//RT turned on** in the POC workspace (step A1).
2. **Two warehouses, named exactly as below.** The notebooks look for these names. Tag both with `project` = `lakehouse-rt-poc`, and give the POC engineer **Can manage** on both.
   - `poc-dbsql`: Serverless, the size you run in production or one size smaller, minimum 1 and maximum 3 clusters, auto stop after 10 minutes (step A2)
   - `poc-rt`: Real-Time, query size Small, auto stop after 10 minutes (step A3). Ask your Databricks account team which autoscaling setting to use for the load tests.
3. **Read access to the system tables** the tests and checks use. A metastore admin runs `sql/00_grants.sql` once (step A4). The system tables cover every workspace in the region, so the POC workspace can read the history of the warehouse your dashboards use.
4. **Read access to your dashboard tables** for the POC engineer, from the POC workspace: SELECT on the tables, plus USE CATALOG and USE SCHEMA. `sql/00_grants.sql` has optional lines for this, for the table owner to run.
5. **A schema for the log table**, for example `your_catalog.lakehouse_rt_poc`. `sql/00_grants.sql` creates it too (step A5).
6. **Your dashboard tables checked and tuned**, so both warehouses read the same optimized tables. See [step 3 below](#3-check-and-tune-your-tables).
7. **Two numbers about your workload**, which you type into the notebook:
   - **Busiest minute:** the most queries your dashboards sent in one minute so far. It sets the load-test rate. `sql/01_find_busiest_minute.sql` finds it.
   - **Client timeout:** how long your application waits for a query before giving up, in seconds, from 5 to 50. The default is 30.

To find a warehouse ID, open **Compute**, then **SQL warehouses**, then the warehouse, then the **Connection details** tab. The ID is the last part of the **HTTP path** (`/sql/1.0/warehouses/<ID>`).

## Run it in Databricks

### 1. Put the kit in your workspace

Either way, the two notebooks and `poc_queries.sql` must sit in the same folder. The notebook reads the query file from its own folder.

**Option A: a Git folder**

1. In Databricks, click **Workspace**, then **Create**, then **Git folder**.
2. Paste this repository's URL, and click **Create Git folder**.
3. `poc_run_test` and `poc_results` show up as notebooks, and `poc_queries.sql` as a file.

If you pull an update from this repo later, save a copy of your query file first. Running the notebooks on serverless also adds a small environment header to them, which the Git folder shows as a change: discard those notebook changes before you pull.

See [Create and manage Git folders](https://docs.databricks.com/aws/en/repos/git-operations-with-repos) and [Connect your Git provider to Databricks](https://docs.databricks.com/aws/en/repos/get-access-tokens-from-git-provider).

**Option B: import the files**

1. On GitHub, click **Code**, then **Download ZIP**, and unzip it.
2. In Databricks, create a folder in your workspace, for example `lakehouse-rt-poc-kit`.
3. Import `poc_run_test.py` and `poc_results.py` into it (the folder's **⋮** menu, then **Import**). Both become notebooks.
4. In the same folder, click **Create**, then **File**, and name it exactly `poc_queries.sql`. Paste in the contents of the kit's `poc_queries.sql`.

See [Import and export Databricks notebooks](https://docs.databricks.com/aws/en/notebooks/notebook-export-import) and [What are workspace files?](https://docs.databricks.com/aws/en/files/workspace).

### 2. Write the query file

1. Find your top dashboard query shapes with `sql/02_find_query_shapes.sql`. You can run it in the SQL editor of any workspace in the same region as the warehouse your dashboards use, because the system tables cover every workspace in the region. Use any SQL warehouse except the one that serves the dashboards.
2. Pick about 10 shapes: the slowest, the most frequent and the ones that time out.
3. Get the full SQL of each shape you picked. `sample_sql` shows only the first 400 characters, so paste the shape's `example_statement_id` into the second query in `sql/06_measure_queries.sql`, which returns the whole statement.
4. In `poc_queries.sql`, write 4 blocks for each shape: a typical and a large time window, each for 2 tenants or filter values. The instructions at the top of the file explain the format and the rules: real values, fixed dates, and SELECT queries only.
5. For a new dashboard or endpoint that has no query history yet, write its queries by hand, in the same 4-block format.
6. Your filled-in query file stays in your workspace. Don't push it back to this repo.

### 3. Check and tune your tables

Both warehouses read the same tables, so checking and tuning them first helps both engines and keeps the comparison fair. Run the files in `sql/` in order, in the SQL editor, on any SQL warehouse except `poc-rt` unless the file says otherwise. Replace the placeholders in angle brackets first.

| File | What it does | Changes anything? |
|---|---|---|
| `03_list_dashboard_tables.sql` | Lists the tables your dashboards read, from Unity Catalog lineage | No |
| `04_check_tables_for_lakehouse_rt.sql` | Checks that each table is managed, with no row filters, column masks or ABAC policies | No |
| `05_check_table_layout.sql` | Shows partitioning, file sizes, clustering keys, predictive optimization, and how each table is written | No |
| `06_measure_queries.sql` | Measures your slowest queries. Run it before and after tuning | No |
| `07_tune_tables.sql` | Refreshes statistics, adds liquid clustering and reorganizes the data. Pick the steps that fit each table | Yes: how tables are stored, never what's in them. Get the table owner's sign-off |
| `08_smoke_test_on_lakehouse_rt.sql` | Reads each table on `poc-rt`: the final proof that Lakehouse//RT can read it | No |

Then keep the tables' layout as it is until the tests are done, and run OPTIMIZE on them before each test day.

### 4. Run the tests

For every run:

- Connect the notebook to **Serverless** compute (the compute menu at the top right), never to a SQL warehouse. See [Serverless compute for notebooks](https://docs.databricks.com/aws/en/compute/serverless/notebooks).
- Set the boxes at the top of the notebook, click **Run all**, and wait until the last cell prints **DONE**.
- Write down the **Run ID** the notebook prints at the end. The test log in the runbook has a place for each one.
- Run one test at a time, and use the two POC warehouses for nothing else.

In `poc_run_test`, set these boxes once. The notebook remembers them.

| Box | What to enter |
|---|---|
| **5. Log table** | Your log table, for example `your_catalog.lakehouse_rt_poc.poc_runs` |
| **6. Busiest minute** | Your busiest minute so far, in queries. Needed for the load tests |
| **7. Client timeout** | Your application's client timeout, in seconds (5 to 50) |
| **8. Load pattern** | `constant` for an immediate target-rate test, or `ramp` for a gradual increase |
| **9. Ramp starting queries/sec** | `0.2` starts at one query every five seconds. Must be positive and no higher than the selected target. Ignored for constant |
| **10. Seconds per ramp step** | `60` holds each step for one minute before doubling. Allowed range 5–600 seconds. Ignored for constant |

For example, with a busiest minute of 543, **1x / 2 minutes / ramp / 0.2 / 60** sends 0.2, 0.4, 0.8, 1.6, 3.2 and 6.4 queries/sec for one minute each, then 9.05 queries/sec for two minutes. That is a six-minute ramp (756 requests) plus a two-minute target hold (1,086 requests), plus warm-up and cleanup. These doubling steps are the kit's configurable test design, not a replay of production traffic. Choose timings that match the traffic pattern you want to evaluate. Very small starting rates needing more than 60 steps are rejected.

Load mode starts the warehouse if needed; it does not restart it. After a scheduler pause, arrival slots more than one request interval overdue (at most one second) are skipped instead of replayed as a catch-up burst. The test continues on its original clock and reports skipped slots, expected versus attempted counts, and late worker starts. Any gap means the requested load was not fully achieved.

Use the same pattern, ramp settings and target duration on both warehouses. The results notebook's main Load table covers the **target hold only**; the separate Load stages table shows the ramp and target outcomes at each rate, with expected counts and UTC start times. Requests from one stage may remain active into the next. A gradual ramp tests a different arrival pattern from an immediate peak and does not guarantee that the warehouse can sustain the target.

Then run these in order:

| Step | 1. Mode | 2. Warehouse | 3. Load rate | 4. Minutes | When |
|---|---|---|---|---|---|
| 1 | `check` | either one; it checks both | | | Setup. Fix every FIX line, then rerun until the report ends with READY |
| 2 | `smoke` | `poc-dbsql`, then `poc-rt` | | | Setup. Every query must show OK on both |
| 3 | `latency` | `poc-dbsql`, then `poc-rt` | | | Test week 1 |
| 4 | `load` | `poc-dbsql` | `1x` | `15` | Test week 2 |
| 5 | `load` | `poc-rt` | `1x` | `15` | Test week 2 |
| 6 | `load` | `poc-dbsql` | `2x` | `15` | Test week 2 |
| 7 | `load` | `poc-rt` | `2x` | `15` | Test week 2 |
| 8 (optional) | `load` | `poc-rt` | `5x` | `15` | Test week 2, for headroom |

### 5. Read the results

1. Client outcomes and diagnostics are available as soon as the harness saves its log. Wait 15 to 30 minutes before interpreting server timings, because query history arrives later.
2. Open `poc_results`, connect it to **Serverless**, set **1. Log table** to the same table, and click **Run all**. If server history is incomplete, the notebook still shows client results; wait 10 minutes and rerun for server timings.
3. Boxes **2** and **3** choose which latency runs to compare. `latest` uses the most recent run on each warehouse. To compare a specific run, for example a rerun after a change, paste its Run ID.
4. For cost, run `poc_results` again the day after the load tests, because billing data arrives a few hours late.
5. Download each table as CSV with the download icon under it.

## Updating an existing workspace to version 2026-11-13

1. Save a separate copy of your populated `poc_queries.sql`. Pull `main` in the Databricks Git folder, or replace **both** notebooks by importing their latest `.py` files. Keep your populated query file in the notebooks' folder. Discard only incidental notebook environment changes when resolving a Git-folder pull.
2. Run `poc_run_test` with **Mode = check**. Confirm the printed version is **2026-11-13** and the report ends with **READY**. Check adds nullable diagnostics and ramp metadata to a compatible existing log table and preserves old rows. If ALTER TABLE is denied, ask the table owner to run the upgrade or choose a new log table.
3. Run **smoke** on each warehouse. Every query must answer before applying load.
4. For a ramp diagnostic, run **load / poc-rt / 1x / 2 minutes** with **8 = ramp**, **9 = 0.2**, **10 = 60**, and your original busiest-minute and client-timeout settings. With 543/min this takes eight minutes after warm-up, excluding cleanup. Set **8 = constant** to repeat the earlier immediate-peak test. Use 15-minute target holds on both warehouses for the comparison.
5. Open `poc_results` immediately. Share the Run ID, main Load row, Load stages table, grouped client outcome/error/cleanup diagnostics and recorded warehouse settings. Check attempted versus expected counts: partial phases cannot establish sustained performance. If cleanup is unconfirmed, check Query History for active work before another run.

This version adds optional ramping and stage reporting while preserving the client deadline and cancellation behavior. It does not change warehouse sizing or autoscaling. A configured maximum DBU/h is a ceiling, not a measurement of live compute; use the warehouse Monitoring page to observe scaling during the test.

Historical RUNNING/PENDING rows without an explicit client outcome appear as **Legacy unknown**. Their eventual server state cannot establish whether the application received an answer before its deadline. Rerun them with the updated harness for a valid deadline comparison.

A network failure before a statement ID is returned may leave a submission on the server. The harness records that uncertainty and does not resubmit. Socket timeouts are best effort: a delayed network operation can outlast its budget, but never turn a late response into an on-time answer. Cleanup time and any response overrun beyond the client deadline are logged separately.

## Rules for the whole POC

1. Use `poc-dbsql` and `poc-rt` only for the POC.
2. Run one test at a time.
3. Don't change the warehouse settings once testing starts. If you have to, run the latency tests again.
4. Don't edit the notebooks. Change only the boxes at the top and the query file.
5. Always connect the notebooks to Serverless compute.

## If something goes wrong

- The `check` mode prints OK, WARN or FIX for each item. Every FIX line says what to do.
- A query that times out on `poc-dbsql` even when nothing else is running needs a narrower window or tuning.
- An error only on `poc-rt` needs its error code and message checked; possible causes include capacity, connectivity, or unsupported SQL. See the limitations in the [Lakehouse Real-Time documentation](https://docs.databricks.com/aws/en/compute/sql-warehouse/real-time).
- The Troubleshooting section of [RUNBOOK.md](RUNBOOK.md) covers the rest.

## About this kit

This kit is provided as-is to help you run a proof of concept. It isn't an official Databricks product. For help with a POC, contact your Databricks account team.

It's licensed under the Databricks License: see [LICENSE.md](LICENSE.md). To report a security issue, see [SECURITY.md](SECURITY.md).

## Local regression checks

Run `python3 -m unittest discover -s tests -v`. The tests use a controlled clock and API boundary; no workspace credentials or PySpark installation are needed.
