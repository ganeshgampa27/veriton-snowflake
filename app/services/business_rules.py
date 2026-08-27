import json
import logging
import uuid
import os
from io import BytesIO
from typing import Dict, Optional, Literal, Tuple

import pandas as pd
import boto3
from botocore.exceptions import ClientError

from fastapi import APIRouter, Body, HTTPException
from pydantic import BaseModel

import snowflake.connector
from snowflake.snowpark import Session
from snowflake.snowpark.functions import col, lit, when, coalesce, upper, lower, trim
from dotenv import load_dotenv


from app import cosmos_client  # adjust to match your actual package path
from app.utils.ids import normalize_user_id, normalize_job_id

from app.api.dq_routes_snowflake import _parse_user_job_from_stage_path

load_dotenv()
logger = logging.getLogger(__name__)




# ── Configuration (all from .env) ───────────────────────────────────────────

# Amazon Bedrock
AWS_REGION = os.getenv("AWS_REGION", "us-east-1")
BEDROCK_MODEL_ID = os.getenv(
    "BEDROCK_MODEL_ID",
    "amazon.nova-lite-v1:0"
)

# Snowflake
SNOWFLAKE_ACCOUNT = os.getenv("SNOWFLAKE_ACCOUNT")
SNOWFLAKE_USER = os.getenv("SNOWFLAKE_USER")
SNOWFLAKE_PASSWORD = os.getenv("SNOWFLAKE_PASSWORD")
SNOWFLAKE_ROLE = os.getenv("SNOWFLAKE_ROLE", "ACCOUNTADMIN")
SNOWFLAKE_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE")
SNOWFLAKE_DATABASE = os.getenv("SNOWFLAKE_DATABASE", "VERITON_DB")
SNOWFLAKE_SCHEMA = "BUSINESS_RULES"

# Auto-mode threshold: below this, use pandas; at/above, use Snowpark
AUTO_MODE_SIZE_THRESHOLD_MB = 50

# Stage paths — mirrors the Databricks version's two-volume split
# (datasets volume for input, business-rules volume for output), just as
# two separate stages rather than /input and /output subfolders of one stage.
INPUT_DATABASE = os.getenv("SNOWFLAKE_INPUT_DATABASE", SNOWFLAKE_DATABASE)
INPUT_SCHEMA = os.getenv("SNOWFLAKE_INPUT_SCHEMA", "DATASETS")
INPUT_STAGE_NAME = os.getenv("SNOWFLAKE_INPUT_STAGE", "DATASETS_STAGE")

OUTPUT_DATABASE = os.getenv("SNOWFLAKE_OUTPUT_DATABASE", SNOWFLAKE_DATABASE)
OUTPUT_SCHEMA = os.getenv("SNOWFLAKE_OUTPUT_SCHEMA", SNOWFLAKE_SCHEMA)  # BUSINESS_RULES
OUTPUT_STAGE_NAME = os.getenv("SNOWFLAKE_OUTPUT_STAGE", "FILES")

INPUT_STAGE = f"@{INPUT_DATABASE}.{INPUT_SCHEMA}.{INPUT_STAGE_NAME}"
OUTPUT_STAGE = f"@{OUTPUT_DATABASE}.{OUTPUT_SCHEMA}.{OUTPUT_STAGE_NAME}"

# ── Router ─────────────────────────────────────────────────────────────────
router = APIRouter(
    prefix="/api/v1/business-rules",
    tags=["business-rules"]
)


# ── Models ─────────────────────────────────────────────────────────────────
class RuleProcessRequest(BaseModel):
    file_path: str
    rules: Dict[str, str]
    mode: Literal["auto", "pandas", "snowpark"] = "auto"
    overwrite_source: bool = False
    output_file_path: Optional[str] = None


class RuleProcessResponse(BaseModel):
    status: str
    correlation_id: str
    mode_used: str
    message: str
    rule_summary: Optional[dict] = None
    generated_code_preview: Optional[str] = None
    generated_code_blob_path: Optional[str] = None
    output_file_path: Optional[str] = None
    failed_output_file_path: Optional[str] = None
    snowflake_query_id: Optional[str] = None
    job_status: Optional[str] = None
    processed: bool = False


# ── Helpers ────────────────────────────────────────────────────────────────
def get_snowflake_connection():
    return snowflake.connector.connect(
        account=SNOWFLAKE_ACCOUNT,
        user=SNOWFLAKE_USER,
        password=SNOWFLAKE_PASSWORD,
        role=SNOWFLAKE_ROLE,
        warehouse=SNOWFLAKE_WAREHOUSE,
        database=SNOWFLAKE_DATABASE,
        schema=SNOWFLAKE_SCHEMA,
    )


def get_snowpark_session() -> Session:
    connection_parameters = {
        "account": SNOWFLAKE_ACCOUNT,
        "user": SNOWFLAKE_USER,
        "password": SNOWFLAKE_PASSWORD,
        "role": SNOWFLAKE_ROLE,
        "warehouse": SNOWFLAKE_WAREHOUSE,
        "database": SNOWFLAKE_DATABASE,
        "schema": SNOWFLAKE_SCHEMA,
    }
    return Session.builder.configs(connection_parameters).create()


def make_output_paths(file_path: str, output_file_path: Optional[str]) -> Tuple[str, str]:
    """
    Derives the passed/failed relative paths from either the explicitly
    requested output_file_path or, by default, the original file_path.

    e.g. "user123/job1/orders.csv" ->
         passed: "user123/job1/orders_passed.csv"
         failed: "user123/job1/orders_failed.csv"
    """
    base_path = output_file_path or file_path

    if "/" in base_path:
        dir_part, filename = base_path.rsplit("/", 1)
    else:
        dir_part, filename = "", base_path

    if "." in filename:
        name, ext = filename.rsplit(".", 1)
    else:
        name, ext = filename, "csv"

    passed_name = f"{name}_passed.{ext}"
    failed_name = f"{name}_failed.{ext}"

    if dir_part:
        passed_path = f"{dir_part}/{passed_name}"
        failed_path = f"{dir_part}/{failed_name}"
    else:
        passed_path = passed_name
        failed_path = failed_name

    return passed_path, failed_path


def get_sample_data(file_path: str, nrows: int = 5) -> str:
    stage_path = f"{INPUT_STAGE}/{file_path}"
    # Snowflake's GET always downloads INTO a directory and keeps the file's
    # own stage basename — it cannot rename to an arbitrary local filename.
    # Passing a specific target filename (as the previous version did)
    # fails with "local path is not a directory".
    input_basename = file_path.rsplit("/", 1)[-1]
    conn = None
    local_download_dir = None
    try:
        conn = get_snowflake_connection()
        cur = conn.cursor()
        # cwd-relative, forward-slash path so this also behaves on Windows
        # hosts (avoids 8.3 short-path '~' mangling and backslash issues in
        # the quoted file:// string passed to SQL).
        local_dir = os.path.abspath(os.getcwd()).replace(chr(92), "/")
        local_download_dir = f"{local_dir}/dl_{uuid.uuid4().hex}"
        os.makedirs(local_download_dir, exist_ok=True)
        cur.execute(f"GET {stage_path} 'file://{local_download_dir}/'")
        local_file = f"{local_download_dir}/{input_basename}"
        df_sample = pd.read_csv(local_file, nrows=nrows, encoding="utf-8", on_bad_lines="skip")
        cur.close()
        if local_download_dir and os.path.isdir(local_download_dir):
            import shutil
            shutil.rmtree(local_download_dir, ignore_errors=True)
        if df_sample.empty:
            return "(No data or empty file)"
        markdown_table = df_sample.to_markdown(index=False)
        return (
            f"First {len(df_sample)} rows of the input data (for context):\n\n"
            f"{markdown_table}\n"
        )
    except Exception as e:
        logger.warning(f"Could not read sample data from {stage_path}: {str(e)}", exc_info=True)
        return f"(Sample data could not be loaded: {str(e)})"
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def get_file_size_mb(file_path: str) -> float:
    """
    Uses Snowflake's LIST command against the stage to determine the file
    size without downloading it, so 'auto' mode can decide pandas vs
    Snowpark the same way the Databricks version decided pandas vs Spark.
    """
    stage_path = f"{INPUT_STAGE}/{file_path}"
    conn = None
    try:
        conn = get_snowflake_connection()
        cur = conn.cursor()
        cur.execute(f"LIST {stage_path}")
        rows = cur.fetchall()
        cur.close()
        if not rows:
            logger.warning(f"LIST returned no rows for {stage_path}; defaulting to pandas path")
            return 0.0
        # LIST columns: name, size, md5, last_modified
        size_bytes = rows[0][1]
        return size_bytes / (1024 * 1024)
    except Exception as e:
        logger.warning(f"Could not determine file size for {stage_path}: {e}. Defaulting to pandas path.")
        return 0.0
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def redact_secrets(code: str) -> str:
    """
    The generated code is instructed to hardcode Snowflake credentials so it
    can run standalone. That means raw secrets can end up inside
    `generated_code_preview`, which is returned to API callers and written
    to logs. Strip them out before either happens.
    """
    redacted = code
    for secret in (SNOWFLAKE_PASSWORD, SNOWFLAKE_ACCOUNT, SNOWFLAKE_USER):
        if secret:
            redacted = redacted.replace(secret, "***REDACTED***")
    return redacted


# ── Pandas Prompt ──────────────────────────────────────────────────────────
def make_pandas_prompt(rules: Dict[str, str], file_path: str, passed_path: str, failed_path: str) -> str:
    sample_md = get_sample_data(file_path, nrows=5)
    input_stage_path = f"{INPUT_STAGE}/{file_path}"
    passed_stage_path = f"{OUTPUT_STAGE}/{passed_path}"
    failed_stage_path = f"{OUTPUT_STAGE}/{failed_path}"

    # Snowflake's GET/PUT commands always operate on DIRECTORIES and always
    # keep the file's own basename — neither can rename a file in transit.
    # Compute the exact basenames/directories here in Python (not the LLM)
    # so the generated code can't get the GET/PUT syntax wrong again.
    input_basename = file_path.rsplit("/", 1)[-1]
    passed_basename = passed_path.rsplit("/", 1)[-1]
    failed_basename = failed_path.rsplit("/", 1)[-1]

    passed_dir_part = passed_path.rsplit("/", 1)[0] if "/" in passed_path else ""
    failed_dir_part = failed_path.rsplit("/", 1)[0] if "/" in failed_path else ""

    passed_stage_dir = f"{OUTPUT_STAGE}/{passed_dir_part}" if passed_dir_part else OUTPUT_STAGE
    failed_stage_dir = f"{OUTPUT_STAGE}/{failed_dir_part}" if failed_dir_part else OUTPUT_STAGE

    return f"""
You are a Pandas expert writing code that runs OUTSIDE Snowflake and must
reach a Snowflake internal stage over the network using the Snowflake Python connector.

STRICT RULES - FOLLOW EXACTLY OR CODE WILL FAIL:

1. You MUST hardcode these values at the top:
   account   = "{SNOWFLAKE_ACCOUNT}"
   user      = "{SNOWFLAKE_USER}"
   password  = "{SNOWFLAKE_PASSWORD}"
   role      = "{SNOWFLAKE_ROLE}"
   warehouse = "{SNOWFLAKE_WAREHOUSE}"
   database  = "{SNOWFLAKE_DATABASE}"
   schema    = "{SNOWFLAKE_SCHEMA}"

2. ALWAYS create the connection yourself:
   import snowflake.connector
   conn = snowflake.connector.connect(
       account=account, user=user, password=password,
       role=role, warehouse=warehouse, database=database, schema=schema
   )

   Sample data of first 5 rows for the file: {sample_md}

3. Download the file yourself using GET then read with pandas.
   IMPORTANT — GET ALWAYS TARGETS A DIRECTORY, NEVER A FILENAME:
   - Snowflake's GET command downloads INTO a directory and always keeps
     the file's own name from the stage (here: "{input_basename}"). It
     CANNOT rename the file during download. If the file:// target is not
     an existing directory, GET fails with "local path is not a directory".
   - Do NOT use tempfile.mktemp() or tempfile.gettempdir() directly, since on
     Windows this can return an 8.3 short path containing a literal '~'
     character (e.g. NAVANE~1), which breaks the SQL GET/PUT command.
   - Do NOT put a Windows backslash path (e.g. C:\\Users\\...) inside the
     quoted file:// string passed to cur.execute(). Snowflake's SQL parser
     treats backslash as an escape character inside quoted strings, so
     backslashes get silently stripped and the path gets corrupted.
   - ALWAYS convert the path to forward slashes with .replace(chr(92), "/")
     before building the file:// string (do NOT write a literal backslash
     in your code; use chr(92) to represent it, since forward slashes work
     fine on Windows for file paths and avoid the SQL escaping problem).
   Build the path like this exactly — note the trailing "/" on the GET
   target (marks it as a directory) and that the downloaded file is read
   back using its ORIGINAL basename, not a made-up name:
   import os, uuid
   local_dir = os.path.abspath(os.getcwd()).replace(chr(92), "/")
   local_download_dir = f"{{local_dir}}/dl_{{uuid.uuid4().hex}}"
   os.makedirs(local_download_dir, exist_ok=True)
   cur = conn.cursor()
   cur.execute(f"GET {input_stage_path} 'file://{{local_download_dir}}/'")
   local_tmp = f"{{local_download_dir}}/{input_basename}"
   df = pd.read_csv(local_tmp)

3b. CRITICAL SQL/PYTHON SEPARATION RULE:
   The ONLY three cur.execute(...) calls allowed in the entire script are:
     - the GET call shown above (unmodified except for the local path)
     - the two PUT calls shown in steps 5 and 6 (unmodified except for the local path)
   Every string passed to cur.execute(...) MUST be plain SQL text (GET/PUT commands
   with file paths only). NEVER put Python operators, variable names holding
   booleans, pandas expressions, or symbols like ~, &, |, ==, .mean(), .sum(),
   df[...] inside a cur.execute(...) string. All rule/mask/filter logic
   (including negation, e.g. "not passing", "~mask") must be done in plain
   Python/pandas on the DataFrame — it must NEVER appear inside a string that
   gets passed to cur.execute(...). If you need "did not pass", write it as
   Python: failed_df = df[~(rule1_mask & rule2_mask)] — this is Python code,
   not a SQL string, and must not be wrapped in cur.execute().

4. Apply these business rules: {json.dumps(rules, indent=2)}
   - For each rule create a boolean mask (one per rule) as a LOCAL variable
     (e.g. rule1_mask, rule2_mask) — do NOT add these masks as columns on df
   - Count passed/failed for each rule
   - Build final passing_df (rows passing ALL rules) using ONLY the
     original columns from df — do NOT add any rule/mask columns to it
   - Build final failed_df (rows failing ONE OR MORE rules) using ONLY the
     original columns from df — do NOT add any rule/mask columns to it,
     and do NOT add any extra column explaining which rule failed
   - Every row from the original df must end up in exactly one of
     passing_df or failed_df, never both, never neither

5. SAVE PASSING DATA BACK TO THE OUTPUT STAGE:
   IMPORTANT — PUT ALSO ALWAYS TARGETS A DIRECTORY AND KEEPS THE LOCAL
   FILENAME. It CANNOT rename on upload. So the LOCAL file must already be
   named exactly "{passed_basename}", and the PUT target is the stage
   DIRECTORY (no filename on the end), with AUTO_COMPRESS = FALSE so the
   output isn't silently gzip-compressed:
   passing_local_dir = f"{{local_dir}}/up_{{uuid.uuid4().hex}}"
   os.makedirs(passing_local_dir, exist_ok=True)
   passing_local = f"{{passing_local_dir}}/{passed_basename}"
   passing_df.to_csv(passing_local, index=False)
   cur.execute(f"PUT 'file://{{passing_local}}' '{passed_stage_dir}/' OVERWRITE = TRUE AUTO_COMPRESS = FALSE")

6. SAVE FAILED DATA TO A SEPARATE FILE (same rule — local filename must be
   exactly "{failed_basename}", PUT target is a directory):
   failed_local_dir = f"{{local_dir}}/up_{{uuid.uuid4().hex}}"
   os.makedirs(failed_local_dir, exist_ok=True)
   failed_local = f"{{failed_local_dir}}/{failed_basename}"
   failed_df.to_csv(failed_local, index=False)
   cur.execute(f"PUT 'file://{{failed_local}}' '{failed_stage_dir}/' OVERWRITE = TRUE AUTO_COMPRESS = FALSE")
   If failed_df is empty, still upload it (with just headers) so the file always exists.
   Clean up the local temp directories (local_download_dir, passing_local_dir,
   failed_local_dir) with shutil.rmtree(..., ignore_errors=True) before the
   script ends.

7. Create dict called 'summary' with per-rule counts: {{"rule_name": {{"passed": N, "failed": M}}}}

8. Output ONLY valid Python code - NO functions, NO def, NO markdown, NO comments.
   - All logic must run directly (flat code)
   - End with: summary = {{...}}
   - Close the cursor and connection at the end

Handle nulls, case-insensitive strings, use try/except.
"""


# ── Snowpark Prompt ────────────────────────────────────────────────────────
def make_snowpark_prompt(rules: Dict[str, str], file_path: str, passed_path: str, failed_path: str) -> str:
    sample_md = get_sample_data(file_path, nrows=5)
    input_stage_path = f"{INPUT_STAGE}/{file_path}"
    passed_stage_path = f"{OUTPUT_STAGE}/{passed_path}"
    failed_stage_path = f"{OUTPUT_STAGE}/{failed_path}"

    # session.file.put(), like the SQL PUT command, keeps the LOCAL file's
    # own name on the stage — it cannot rename during upload. So the local
    # temp file must already be named exactly what we want on the stage,
    # and the put target must be the directory, not a full file path.
    passed_basename = passed_path.rsplit("/", 1)[-1]
    failed_basename = failed_path.rsplit("/", 1)[-1]
    passed_dir_part = passed_path.rsplit("/", 1)[0] if "/" in passed_path else ""
    failed_dir_part = failed_path.rsplit("/", 1)[0] if "/" in failed_path else ""
    passed_stage_dir = f"{OUTPUT_STAGE}/{passed_dir_part}" if passed_dir_part else OUTPUT_STAGE
    failed_stage_dir = f"{OUTPUT_STAGE}/{failed_dir_part}" if failed_dir_part else OUTPUT_STAGE

    return f"""
You are a Snowpark expert. A Snowpark Session is already available as the
variable `session` — do NOT create a new one.

DATA ACCESS:

1. Read the input CSV directly from the stage:
   df = session.read.option("header", True).option("inferSchema", True).csv("{input_stage_path}")

Sample data of the file:
{sample_md}

PROCESSING:

2. Apply these rules exactly:
{json.dumps(rules, indent=2)}

3. For each rule, build a boolean Column expression (e.g. rule1_pass, rule2_pass)
   using the ORIGINAL df — do NOT add these as columns onto df with with_column.
   Keep them only as local Column variables.

4. Build passing_df = df.filter(rule1_pass & rule2_pass & ...) — only original columns.
   Build failed_df = df.filter(~(rule1_pass & rule2_pass & ...)) — only original columns.
   Every row must end up in exactly one of passing_df / failed_df.

5. Compute per-rule pass/fail counts with df.filter(...).count()

OUTPUT:
   IMPORTANT — session.file.put() ALWAYS KEEPS THE LOCAL FILE'S OWN NAME. It
   CANNOT rename during upload, and its target must be a STAGE DIRECTORY,
   not a full file path with filename. So: create a fresh temp directory
   with tempfile.mkdtemp() (do NOT use tempfile.mktemp(), which is
   deprecated/racy), name the local file exactly "{passed_basename}" /
   "{failed_basename}" inside it, and put() to the DIRECTORY only:

   import tempfile, os

   passing_pd = passing_df.to_pandas()
   passing_local_dir = tempfile.mkdtemp()
   p_local = os.path.join(passing_local_dir, "{passed_basename}")
   passing_pd.to_csv(p_local, index=False)
   session.file.put(f"file://{{p_local}}", "{passed_stage_dir}/", overwrite=True, auto_compress=False)

   failed_pd = failed_df.to_pandas()
   failed_local_dir = tempfile.mkdtemp()
   f_local = os.path.join(failed_local_dir, "{failed_basename}")
   failed_pd.to_csv(f_local, index=False)
   session.file.put(f"file://{{f_local}}", "{failed_stage_dir}/", overwrite=True, auto_compress=False)

6. Create dict called 'summary' with per-rule counts and leave it in scope.

CONSTRAINTS:
- Use Snowpark DataFrame APIs for processing
- Use pandas only for the final small output write
- Do NOT add any rule/boolean/mask columns to passing_df or failed_df
- Output ONLY valid Python code
- Do NOT include explanations, comments, or markdown
"""


# ── Generate code using Amazon Bedrock ─────────────────────────────────────
def generate_code(prompt: str) -> str:
    bedrock = boto3.client(
        service_name="bedrock-runtime",
        region_name=AWS_REGION
    )

    body = {
        "messages": [
            {
                "role": "user",
                "content": [
                    {
                        "text": prompt
                    }
                ]
            }
        ],
        "inferenceConfig": {
            "maxTokens": 4096,
            "temperature": 0.1
        }
    }

    try:
        response = bedrock.invoke_model(
            modelId=BEDROCK_MODEL_ID,
            body=json.dumps(body),
            contentType="application/json",
            accept="application/json"
        )

        response_body = json.loads(response["body"].read())

        content = response_body["output"]["message"]["content"][0]["text"].strip()

        # Clean markdown fences if present
        if content.startswith("```python"):
            content = content.split("```python", 1)[1].rsplit("```", 1)[0].strip()
        elif content.startswith("```"):
            content = content.split("```", 1)[1].rsplit("```", 1)[0].strip()

        logger.info("Generated Code:\n" + redact_secrets(content))

        return content

    except ClientError as e:
        logger.error(f"Bedrock error: {e}")
        raise RuntimeError(f"Bedrock call failed: {str(e)}")


def generate_code_with_retry(prompt: str, local_scope_factory, max_attempts: int = 3) -> Tuple[str, dict]:
    """
    Generates code, executes it, and on failure sends the error back to
    Bedrock asking for a fix. Returns (final_code, final_local_scope).
    """
    current_prompt = prompt
    last_error = None
    generated_code = None

    for attempt in range(1, max_attempts + 1):
        generated_code = generate_code(current_prompt)
        local_scope = local_scope_factory()

        try:
            exec(generated_code, local_scope)
            return generated_code, local_scope
        except Exception as exec_err:
            last_error = exec_err
            logger.warning(
                f"Attempt {attempt}/{max_attempts} failed: {str(exec_err)}\n"
                f"Code was:\n{redact_secrets(generated_code)}"
            )
            current_prompt = (
                prompt
                + "\n\nYOUR PREVIOUS ATTEMPT FAILED WITH THIS ERROR:\n"
                + f"{str(exec_err)}\n\n"
                + "THE CODE YOU PREVIOUSLY GENERATED WAS:\n"
                + generated_code
                + "\n\nFix ONLY the specific issue that caused this error. "
                + "Follow ALL the original rules exactly. Output ONLY the "
                + "corrected Python code, nothing else."
            )

    raise RuntimeError(
        f"Code generation failed after {max_attempts} attempts. "
        f"Last error: {str(last_error)}\nLast code:\n{redact_secrets(generated_code or '')}"
    )


def normalize_for_json(obj):
    if isinstance(obj, dict):
        return {k: normalize_for_json(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [normalize_for_json(v) for v in obj]
    if hasattr(obj, "item"):
        return obj.item()
    return obj


# ── FastAPI Endpoint ───────────────────────────────────────────────────────
@router.post("/process", response_model=RuleProcessResponse)
async def process_business_rules(request: RuleProcessRequest = Body(...)):

    correlation_id = str(uuid.uuid4())[:12]
    passed_path, failed_path = make_output_paths(request.file_path, request.output_file_path)

    input_stage_path = f"{INPUT_STAGE}/{request.file_path}"
    passed_stage_path = f"{OUTPUT_STAGE}/{passed_path}"
    failed_stage_path = f"{OUTPUT_STAGE}/{failed_path}"

    logger.info(f"[{correlation_id}] Processing: {input_stage_path} | mode={request.mode}")

    try:
        if request.mode == "pandas":
            use_pandas = True
        elif request.mode == "snowpark":
            use_pandas = False
        else:
            # auto: mirror the Databricks version's size-based decision
            size_mb = get_file_size_mb(request.file_path)
            use_pandas = size_mb < AUTO_MODE_SIZE_THRESHOLD_MB
            logger.info(
                f"[{correlation_id}] Auto mode: file size {size_mb:.2f}MB -> "
                f"using {'pandas' if use_pandas else 'snowpark'}"
            )

        if use_pandas:
            prompt = make_pandas_prompt(request.rules, request.file_path, passed_path, failed_path)

            def _fresh_scope():
                return {
                    "pd": pd,
                    "BytesIO": BytesIO,
                    "json": json,
                    "logger": logger,
                    "tempfile": __import__("tempfile"),
                    "os": __import__("os"),
                    "snowflake": __import__("snowflake"),
                }

            try:
                generated_code, local_scope = generate_code_with_retry(
                    prompt, _fresh_scope, max_attempts=3
                )
                safe_code = redact_secrets(generated_code)
                preview = safe_code[:600] + "..." if len(safe_code) > 600 else safe_code
                raw_summary = local_scope.get("summary", {})
                summary = normalize_for_json(raw_summary)
                message = local_scope.get("message", "Pandas processing completed")

                user_id, job_id = _parse_user_job_from_stage_path(request.file_path)
                user_id = normalize_user_id(user_id)
                job_id = normalize_job_id(job_id)
                if user_id and job_id:
                    try:
                        cosmos_client.record_ingested_files(
                            user_id=user_id,
                            job_id=job_id,
                            source_type="business_rules_applied",
                            filenames=[passed_path.rsplit("/", 1)[-1], failed_path.rsplit("/", 1)[-1]],
                            source_path=f"{passed_stage_path}, {failed_stage_path}",
                            metadata={
                                "correlation_id": correlation_id,
                                "mode_used": "pandas",   # "snowpark" in that branch
                                "rules": request.rules,
                                "rule_summary": summary,
                            },
                        )
                    except Exception:
                        logger.exception(
                            f"[{correlation_id}] Failed to record Cosmos tracking for business rules "
                            f"(processing still completed OK)"
                        )

                return RuleProcessResponse(
                    status="success",
                    correlation_id=correlation_id,
                    mode_used="pandas",
                    message=message,
                    rule_summary=summary,
                    generated_code_preview=preview,
                    output_file_path=passed_stage_path,
                    failed_output_file_path=failed_stage_path,
                    processed=True
                )

            except Exception as exec_err:
                logger.error(f"Pandas code failed after retries. Error: {str(exec_err)}")
                raise HTTPException(500, f"Pandas execution failed: {str(exec_err)}")
        else:
            # Snowpark path
            prompt = make_snowpark_prompt(request.rules, request.file_path, passed_path, failed_path)
            generated_code = generate_code(prompt)
            safe_code = redact_secrets(generated_code)
            preview = safe_code[:600] + "..." if len(safe_code) > 600 else safe_code

            session = get_snowpark_session()
            try:
                local_scope = {
                    "session": session,
                    "pd": pd,
                    "col": col,
                    "lit": lit,
                    "when": when,
                    "coalesce": coalesce,
                    "upper": upper,
                    "lower": lower,
                    "trim": trim,
                    "tempfile": __import__("tempfile"),
                    "os": __import__("os"),
                    "json": json,
                }
                exec(generated_code, local_scope)
                raw_summary = local_scope.get("summary", {})
                summary = normalize_for_json(raw_summary)

                query_id = None
                try:
                    query_id = session.get_last_query_id()
                except Exception:
                    pass

                return RuleProcessResponse(
                    status="success",
                    correlation_id=correlation_id,
                    mode_used="snowpark",
                    message="Snowpark processing completed",
                    rule_summary=summary,
                    generated_code_preview=preview,
                    output_file_path=passed_stage_path,
                    failed_output_file_path=failed_stage_path,
                    snowflake_query_id=query_id,
                    processed=True
                )
            except Exception as exec_err:
                logger.error(f"Snowpark code failed. Error: {str(exec_err)}")
                raise HTTPException(500, f"Snowpark execution failed: {str(exec_err)}")
            finally:
                session.close()

    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"[{correlation_id}] Critical error: {str(e)}", exc_info=True)
        raise HTTPException(500, f"Processing failed: {str(e)}")