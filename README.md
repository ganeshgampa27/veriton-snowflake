# Veriton Data Modeling Engine V2

# Running and Verifying the Backend

This guide walks through getting the API running locally and confirming a full job works end to end.

## 1. Install dependencies

```bash
pip install -r requirements.txt
```

If you hit a `No module named 'snowflake.snowpark'` error, your virtual environment likely isn't active, or dependencies haven't been installed into it yet. Confirm with `where python` (Windows) / `which python` (Mac/Linux) that you're pointing at the project's venv, then re-run the install.

## 2. Configure Snowflake credentials

Create a `.env` file in the project root (same folder as `requirements.txt`) with your Snowflake account, user, password/key, warehouse, and database (`VERITON_DB`). This file should not be committed to source control.

## 3. Create the required Snowflake schemas

Run once, in a Snowflake worksheet:

```sql
CREATE SCHEMA IF NOT EXISTS VERITON_DB.METADATA;
CREATE SCHEMA IF NOT EXISTS VERITON_DB.RELATIONSHIPS;
CREATE SCHEMA IF NOT EXISTS VERITON_DB.NORMALIZED;
CREATE SCHEMA IF NOT EXISTS VERITON_DB.MATERIALIZED;
```

The `INGESTION` schema and stages are created by the external ingestion service, not by this project — nothing to set up there.

## 4. Start the server

```bash
uvicorn app.api.main:app --reload
```

Expect to see `Application startup complete`. On Windows, a `WatchFiles`/`KeyboardInterrupt` traceback may appear right after a reload — this is a known harmless quirk in uvicorn's file-watcher, not a real error, as long as `Application startup complete` follows it.

## 5. Verify with a real job

Run these in order against a stage that already has real files in it.

### a) Analyze

```bash
curl -X POST http://localhost:8000/jobs/analyze \
  -H "Content-Type: application/json" \
  -d '{"ingestion_stage_name": "VERITON_DB.INGESTION.<your_stage_name>", "user_id": "<uid>", "job_id": "<jid>"}'
```

**Expected:** `"status": "success"`, with populated `metadata`, `relationships`, and `normalized_schema` in the response.

### b) Check status

```bash
curl http://localhost:8000/api/status/<uid>/<jid>
```

**Expected:** the same data as step (a) — confirms it was actually saved, not just returned once.

### c) Materialize

```bash
curl -X POST "http://localhost:8000/api/materialize?user_id=<uid>&job_id=<jid>" \
  -H "Content-Type: application/json" \
  -d '{"ingestion_stage_name": "VERITON_DB.INGESTION.<your_stage_name>"}'
```

**Verify directly in Snowflake:**

```sql
SELECT TABLE_NAME FROM VERITON_DB.INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = 'MATERIALIZED';
```

**Expected:** one table per source file, with the main table renamed to end in `_FACT_TABLE`.

### d) Preview

```bash
curl "http://localhost:8000/api/preview/tables?user_id=<uid>&job_id=<jid>"
curl "http://localhost:8000/api/preview/table?user_id=<uid>&job_id=<jid>&table_name=<one_of_your_tables>"
```

**Expected:** the second call returns real rows under `"data"`.

## 6. Confirm the job finished cleanly

```sql
LIST @VERITON_DB.NORMALIZED.NORM_STAGE_USR_<uid>_JOB_<jid>;
```

**Expected:** a `_SUCCESS.json` file present. If something failed partway through instead, you'll see `_FAILED.json` there with the real error and traceback — pull it down and read it if any step above didn't behave as expected.

---

If all six steps complete as described, the backend is working end to end for that job.

## What this project does, in plain English

Someone uploads a bunch of data files (CSVs, mostly) somewhere else — a different system handles that part and hands us the location. Our job starts from there:

1. **Read the files** — figure out what tables exist and load them.
2. **Understand each table** — how many rows, what columns, which columns look like unique IDs, which have missing values.
3. **Figure out how tables connect to each other** — which column in one table points to which column in another (like `PATIENT_ID` in an Appointments table pointing to the `Patients` table). We don't just guess based on column names — we actually check that the values genuinely line up, so we're not making things up.
4. **Decide which table is the "main" table** (the one everything else connects to — called the fact table) and which ones are supporting/reference tables (dimensions).
5. **Save real, permanent tables** in Snowflake so other tools/people can actually query the data.
6. **Let a user review and fix the connections** — if we guessed a relationship wrong, or missed one, a person can add or remove it through the app, and everything re-adjusts automatically.
7. **Hand off a clean summary** — which tables exist, how they connect, and where to find the real data — so another part of the system (built by a teammate) can let users build their own custom datasets by picking and joining columns.

Think of it like an assistant that looks at a messy pile of spreadsheets and automatically figures out "oh, these clearly go together, here's how" — and then lets a human double-check and adjust before anything is finalized.

## Why it's built this way

The company already had an older version of this (built on Azure, using pandas, and actually using AI/GPT to guess relationships). This is a rewrite on Snowflake, and — deliberately — it does **not** use AI for the relationship detection. Instead it uses real, checkable logic:

- Does this column's name look like it's referencing another table? (a helpful hint, not proof)
- Do the actual values in this column really exist in the other table's ID column? (the real proof)
- Are the data types compatible? Do the value ranges even overlap?

This means every relationship the system finds can be explained and verified — nothing is a black-box guess. The tradeoff is it can occasionally miss a relationship if the data is unusual enough (very inconsistent naming, for example) — but it will never confidently claim a wrong relationship, because everything gets checked against the real data before it's accepted.

## The three main things it produces, per job

- **A description of every table** — row counts, column names, data types, which values are missing, which columns look unique.
- **A map of how tables connect** — this table's column points to that table's column, and here's proof.
- **A classification** — which table is the "fact" table (the main one), which are "dimension" tables (supporting), and physical Snowflake table names for all of them.

## How someone actually uses it

There's a web API (built with FastAPI) with a handful of endpoints:

- **Analyze** — kick off the whole process for a given batch of uploaded files.
- **Check status** — see what was found (tables, relationships, classification).
- **Add/remove a relationship** — a human correcting or adding a connection the system missed or got wrong.
- **Edit a table** — mark a different column as the "ID" column, or manually mark something as connecting to another table.
- **Materialize** — actually create the real, permanent Snowflake tables once the user is happy with the setup.
- **Preview** — look at a sample of the real data in any table.

A separate frontend (built by someone else on the team) talks to these endpoints to show all this visually — a diagram of tables and connections that a user can click around and edit.


## Known rough edges (being upfront, not hiding these)

- If a table has duplicate values in what should be its ID column, the system tolerates a small amount of that (up to ~2%) rather than refusing to pick an ID column at all — but it flags it so a human can see it happened.
- If a table genuinely has no good "ID" column at all, or the data is unusually messy, the system may not find every real relationship — a human can always add missing ones manually through the app.
- Composite keys (an ID made of more than one column together) aren't supported yet.

## Where this is going next

- Getting this deployed on Azure (in progress) — needs proper handling of secrets/credentials and allowing the frontend, which will live on a different web address, to actually talk to this API.
- A few small correctness fixes queued up (a number-comparison edge case, more testing on the "edit a table" feature).




# Create Dataset Service

Standalone backend. Reads fact/dimension tables from Snowflake, joins them
using a saved relationship model, and writes the final dataset as a CSV to
both Blob Storage and a Snowflake stage.

Everything — dummy source tables, the relationship model, and the output
stage — lives in one database: `VERITON_DATASETS_DB`.

## Setup

```bash
python3 -m venv venv
source venv/bin/activate        # Windows PowerShell: venv\Scripts\Activate.ps1

pip install -r requirements.txt

cp .env.example .env
# edit .env with real Snowflake + Blob credentials
```

Run `setup.sql` in a Snowflake worksheet first — creates:
- Dummy `fact_table` / `dim_product` / `date_dimension` tables (simplified
  test data — see note in `setup.sql`, the real 22-column fact_table
  sample had no `ProductID` column, so this version adds one so the join
  is actually testable)
- Placeholder `RELATIONSHIP_MODELS` table + one sample row
- `DATASETS_STAGE` for output CSVs

## Run

```bash
uvicorn app.main:app --reload --port 8000
```

Swagger UI: http://localhost:8000/docs

## What's real vs. placeholder

**Real, fully implemented:**
- `app/services/relationship_graph.py` — `build_relationship_graph`,
  `choose_best_root`, `find_join_path` — actual BFS-based join path logic,
  not a stub
- Reading fact/dim tables from Snowflake into pandas
- Join logic (merge, dedup, column selection), join type configurable
- Writing final CSV to both Blob and the Snowflake stage
- `load_relationship_model()` / `load_relationship_state()` — functional
  against `RELATIONSHIP_MODELS`

**Still placeholder — swap when ready:**
- `RELATIONSHIP_MODELS` table and its dummy row are ours, not the
  teammate's real ER-modeling output. Once his integration writes real
  data into Snowflake, update `load_relationship_model()` /
  `load_relationship_state()` in `snowflake_service.py` to point at his
  actual table/columns.
- Dummy fact/dim data in `setup.sql` is simplified test data, not real
  production tables.

## Request example

```json
{
  "user_id": "cbed9953-84d6-4394-a7b5-5e2b35358d2c",
  "job_id": "829789223e794ef38a5c2b28043a14df",
  "column_mappings": [
    { "table_name": "date_dimension", "columns": ["DateKey"] },
    { "table_name": "dim_product", "columns": ["ProductName"] }
  ],
  "custom_table_name": "demo",
  "join_type": "INNER"
}
```

## Output

Writes `{user_id}/{job_id}/{custom_table_name}.csv` to:
- Blob container: `datasets`
- Snowflake stage: `@VERITON_DATASETS_DB.DATASETS.DATASETS_STAGE/{user_id}/{job_id}/{custom_table_name}.csv`


# Veriton Ingest API

Automates exactly the manual steps you already ran successfully in
Snowsight: `CREATE TEMPORARY STAGE` (pointed at S3/Blob/OneLake with the
caller's credentials) -> `COPY FILES INTO` your permanent internal stage
-> `DROP STAGE`. No tables, no parsing - files land byte-for-byte,
whatever the type (CSV, PDF, image, etc.).

## Setup

```bash
cd veriton_ingest_api
python -m venv venv
source venv/bin/activate        # Windows: venv\Scripts\activate
pip install -r requirements.txt

cp .env.example .env
# fill in your Snowflake account/user/password/warehouse
# (defaults already match VERITON_DB.INGESTION / INTERNAL_STAGE from
#  your worksheets)
```

Your internal stage should already exist from the worksheet you ran:
```sql
CREATE STAGE INTERNAL_STAGE;
```

## Run

```bash
uvicorn app.main:app --reload --port 8000
```

Docs at `http://localhost:8000/docs`.

## Call it

### S3
```bash
curl -X POST http://localhost:8000/ingest/s3 \
  -H "Content-Type: application/json" \
  -H "X-API-Key: change-me-to-a-real-secret" \
  -d '{
    "aws_access_key_id": "AKIA...",
    "aws_secret_access_key": "secret...",
    "s3_path": "s3://agntic-bl/",
    "pattern": ".*\\.csv$"
  }'
```

### Azure Blob
```bash
curl -X POST http://localhost:8000/ingest/blob \
  -H "Content-Type: application/json" \
  -H "X-API-Key: change-me-to-a-real-secret" \
  -d '{
    "account_name": "mystorageaccount",
    "container": "landing",
    "sas_token": "sv=2023...",
    "path": "incoming/"
  }'
```

### OneLake (best-effort - see caveat below)
```bash
curl -X POST http://localhost:8000/ingest/onelake \
  -H "Content-Type: application/json" \
  -H "X-API-Key: change-me-to-a-real-secret" \
  -d '{
    "oauth_token": "eyJ...",
    "workspace_id": "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx",
    "lakehouse_id": "yyyyyyyy-yyyy-yyyy-yyyy-yyyyyyyyyyyy",
    "path": "Files/incoming/"
  }'
```

## Verify files landed

Either check directly in Snowsight:
```sql
LIST @VERITON_DB.INGESTION.INTERNAL_STAGE;
```

Or use the API's own verify endpoint (no Snowsight access needed):
```bash
curl "http://localhost:8000/verify" \
  -H "X-API-Key: change-me-to-a-real-secret"

# optionally filter:
curl "http://localhost:8000/verify?pattern=azure-blob_inp/.*" \
  -H "X-API-Key: change-me-to-a-real-secret"
```

## Important notes

- **`COPY FILES INTO` limitations**: not supported for internal
  User/Table stages (only named stages - which is what you have), and
  files over 5GB aren't supported.
- **Rotate any credentials you've already exposed.** If you tested with
  real AWS keys visible in a screenshot or shared chat, treat those as
  compromised and generate new ones in IAM.
- **Auth to your own Snowflake account**: switch from password (in
  `.env`) to key-pair authentication before production use.
- **This endpoint accepts raw cloud credentials in the request body.**
  Always run behind HTTPS, and treat the `X-API-Key` check as a minimum
  bar, not real auth - swap in OAuth/JWT before this leaves a trusted
  network.
- **Blob**: this expects a SAS token directly, not a full connection
  string - Snowflake's `AZURE_SAS_TOKEN` credential needs just the token
  portion. If your callers only have a connection string, extract/derive
  the SAS token before calling this API (or ask me for that helper code).
- **OneLake**: Snowflake stages authenticate to Azure via
  `AZURE_SAS_TOKEN`; OneLake itself is OAuth/Entra ID-based, so this is a
  best-effort mapping - verify it actually works against your account
  before relying on it.
- **Idempotency**: since this creates a brand-new temp stage every call,
  there's no built-in dedup against files already copied. If the same
  file might be sent twice, check `LIST @INTERNAL_STAGE` for the filename
  before copying, or add that check into `snowflake_client.py`.
- **`COPY FILES` result columns**: the code assumes a `source` or `file`
  column in the result set - run the command manually once with
  `DETAILED_OUTPUT = TRUE` if you want to confirm the exact column names
  your account returns, and adjust `_copy_files()` if they differ.
