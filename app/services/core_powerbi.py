# app/services/core_powerbi.py
import logging
import json
import os
import io
import re
import tempfile
import gzip
import shutil
import pandas as pd
import numpy as np
import requests
from typing import Dict, Any, List, Tuple
from datetime import datetime

from app.services.snowflake_service import SnowflakeService
from app.config import get_settings

settings = get_settings()

# ========================= CONFIG =========================
OPENAI_API_KEY = os.getenv("OPENAI_API_KEY")
OPENAI_CHAT_URL = "https://api.openai.com/v1/chat/completions"
OPENAI_MODEL = os.getenv("OPENAI_MODEL", "gpt-4o-mini")

HEADERS = {
    "Content-Type": "application/json",
    "Authorization": f"Bearer {OPENAI_API_KEY}"
}

# Snowflake config now comes from the project's shared settings instead of
# separate env vars, so this module uses the same stage/database/schema as
# every other endpoint (DATASETS_STAGE), not a second, parallel config.
SNOWFLAKE_DATABASE = settings.SNOWFLAKE_DATASETS_DATABASE
SNOWFLAKE_SCHEMA = settings.SNOWFLAKE_DATASETS_SCHEMA
SNOWFLAKE_STAGE = settings.SNOWFLAKE_DATASETS_STAGE

SNOWFLAKE_ROW_LIMIT = int(os.getenv("SNOWFLAKE_ROW_LIMIT", "5000"))

ALLOWED_CHART_TYPES = [
    "card", "KPI", "line", "bar", "stacked_bar", "area",
    "pie", "donut", "funnel", "scatter", "histogram", "table", "column"
]

# ===================== HELPERS =====================
def strip_code_fences(text: str) -> str:
    if not text:
        return text
    text = re.sub(r"^```(?:python|json)?\s*", "", text.strip(), flags=re.IGNORECASE | re.MULTILINE)
    text = re.sub(r"```$", "", text, flags=re.MULTILINE)
    return text.strip()

def json_default(obj):
    if isinstance(obj, (np.integer,)):
        return int(obj)
    if isinstance(obj, (np.floating,)):
        return float(obj)
    if isinstance(obj, (pd.Timestamp, datetime)):
        return obj.isoformat()
    if isinstance(obj, (pd.Series, pd.Index, np.ndarray)):
        return obj.tolist()
    if isinstance(obj, pd.DataFrame):
        return obj.to_dict(orient="records")
    return str(obj)

def extract_json_block(text: str) -> str:
    text = text.strip()
    text = re.sub(r"^```json\s*|```$", "", text, flags=re.MULTILINE).strip()
    depth = 0
    start = -1
    for i, char in enumerate(text):
        if char == '{':
            if depth == 0:
                start = i
            depth += 1
        elif char == '}':
            depth -= 1
            if depth == 0 and start != -1:
                return text[start:i+1]
    start = text.find('{')
    end = text.rfind('}') + 1
    return text[start:end] if start != -1 and end > 0 else text

# ===================== LLM CALL =====================
def call_llm(system_prompt: str, user_prompt: str, temperature: float = 0.3, max_tokens: int = 2000) -> str:
    if not OPENAI_API_KEY:
        raise RuntimeError("OPENAI_API_KEY is missing")

    payload = {
        "model": OPENAI_MODEL,
        "messages": [
            {"role": "system", "content": system_prompt},
            {"role": "user", "content": user_prompt}
        ],
        "temperature": temperature,
        "max_tokens": max_tokens
    }
    try:
        resp = requests.post(OPENAI_CHAT_URL, headers=HEADERS, json=payload, timeout=120)
        resp.raise_for_status()
        return resp.json()["choices"][0]["message"]["content"]
    except Exception as e:
        raise RuntimeError(f"OpenAI call failed: {e}")

# ===================== SNOWFLAKE DATA SOURCE =====================
def _is_stage_file_ref(ref: str) -> bool:
    lower = ref.lower()
    return ref.startswith("@") or lower.endswith((".csv", ".parquet", ".json", ".csv.gz"))

def _resolve_stage_path(ref: str) -> str:
    ref = ref.strip()
    if ref.startswith("@"):
        return ref
    return f"@{SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.{SNOWFLAKE_STAGE}/{ref.lstrip('/')}"

def _read_local_file(local_path: str) -> pd.DataFrame:
    if local_path.lower().endswith(".gz"):
        decompressed = local_path[:-3]
        with gzip.open(local_path, "rb") as f_in, open(decompressed, "wb") as f_out:
            shutil.copyfileobj(f_in, f_out)
        local_path = decompressed

    lower = local_path.lower()
    if lower.endswith(".parquet"):
        return pd.read_parquet(local_path)
    if lower.endswith(".json"):
        return pd.read_json(local_path)
    return pd.read_csv(local_path)

def download_table_from_snowflake(source_ref: str) -> io.BytesIO:
    """
    Accepts:
      - relative stage path, e.g. 'user123/job1/orders.csv'
        -> resolved to @{DATASETS_DATABASE}.{DATASETS_SCHEMA}.{DATASETS_STAGE}/user123/job1/orders.csv
      - full stage path, e.g. '@VERITON_DB.DATASETS.DATASETS_STAGE/user123/job1/orders.csv'
      - a bare table name / 'schema.table' -> SELECT * ... LIMIT SNOWFLAKE_ROW_LIMIT
      - a full SQL SELECT query -> executed as-is
    """
    ref = (source_ref or "").strip()
    if not ref:
        raise ValueError("db_source is required")

    lower = ref.lower()
    conn = SnowflakeService.get_connection(settings)
    cur = conn.cursor()
    try:
        if lower.startswith("select"):
            cur.execute(ref)
            df = cur.fetch_pandas_all()

        elif _is_stage_file_ref(ref):
            stage_path = _resolve_stage_path(ref)
            with tempfile.TemporaryDirectory() as tmp_dir:
                # Quoted 'file://' path + forward slashes - unquoted GET
                # statements break on Windows 8.3 short-name paths (e.g.
                # "RUNNER~1") that contain a literal '~'.
                local_uri = "file://" + tmp_dir.replace("\\", "/").rstrip("/") + "/"
                cur.execute(f"GET {stage_path} '{local_uri}'")
                files = os.listdir(tmp_dir)
                if not files:
                    raise RuntimeError(f"No file found at stage path: {stage_path}")
                df = _read_local_file(os.path.join(tmp_dir, files[0]))

        else:
            table_ref = ref if "." in ref else f"{SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.{ref}"
            cur.execute(f"SELECT * FROM {table_ref} LIMIT {SNOWFLAKE_ROW_LIMIT}")
            df = cur.fetch_pandas_all()
    finally:
        cur.close()

    if df.empty:
        raise ValueError("Snowflake query returned no rows")

    csv_text = df.to_csv(index=False)
    stream = io.BytesIO(csv_text.encode("utf-8"))
    stream.seek(0)
    logging.info(f"Pulled data from Snowflake for source_ref={ref!r}")
    return stream

def _derive_name(source_ref: str) -> str:
    ref = source_ref.strip()
    lower = ref.lower()

    if _is_stage_file_ref(ref):
        base = ref.rstrip("/").split("/")[-1]
        base = re.sub(r"\.(csv|parquet|json)(\.gz)?$", "", base, flags=re.IGNORECASE)
        return base.replace(" ", "_").replace("-", "_").lower() or "snowflake_file_result"

    if lower.startswith("select"):
        return "snowflake_query_result"

    return ref.split(".")[-1].replace(" ", "_").replace("-", "_").lower()

# ===================== DATA & SCHEMA =====================
def read_csv_and_schema(csv_stream: io.BytesIO, filename: str) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    csv_stream.seek(0)
    df = pd.read_csv(csv_stream)
    if df.empty:
        raise ValueError("Dataset is empty")

    table_name = os.path.basename(filename).replace(".csv", "").replace(" ", "_").replace("-", "_").lower()

    schema = {
        "table_name": table_name,
        "row_count": len(df),
        "columns": []
    }
    for col in df.columns:
        sample = df[col].dropna().head(5).tolist()
        schema["columns"].append({
            "name": col,
            "type": str(df[col].dtype),
            "sample_values": sample
        })
    return df, schema

# ===================== PROMPTS =====================
KPI_DISCOVERY_PROMPT = """
You are a senior Business Intelligence analyst.

Given a dataset, identify all meaningful KPIs (Key Performance Indicators) that can be derived ONLY from existing numeric columns.

Return ONLY valid JSON in the exact format below:
{
  "kpis": [
    { "kpi_name": "Total Revenue" },
    { "kpi_name": "Average Order Value" }
  ]
}

Strict rules:
- Output must contain ONLY the JSON object shown above.
- Include ONLY the key "kpis" with a list of KPI objects.
- Each KPI object must contain ONLY "kpi_name".
- Do NOT include descriptions, formulas, explanations, or extra keys.
- Do NOT invent new columns or assumptions.
- Use standard aggregations only: sum, average, count, min, max.
- Use clear, professional, business-friendly KPI names.
- Generate between 5 and 10 KPIs whenever possible.
- No markdown, no comments, no additional text before or after the JSON.
"""

CHART_GENERATION_PROMPT = """
You are a senior Power BI / Tableau visualization expert.

Given the business context and dataset, suggest 6-10 insightful charts/visuals.

Return ONLY JSON:
{
  "charts": [
    {
      "chart_name": "Monthly Revenue Trend",
      "description": "Revenue over time",
      "preferred_chart_type": "line",
      "x_axis_column": "Date",
      "y_axis_columns": ["Revenue"],
      "required_columns": ["Date", "Revenue"]
    }
  ]
}

Rules:
- Use exact column names.
- preferred_chart_type must be one of: card, KPI, line, bar, stacked_bar, area, pie, donut, funnel, scatter, histogram, table, column
- For KPI/card: y_axis_columns can be one metric, x_axis_column optional.
- No DAX, no calculated columns.
"""

CODE_GENERATION_FOR_CHARTS_PROMPT = """
You are a senior Python/pandas data engineer.

Given chart specifications, write code to compute aggregated data for each chart.

Define exactly:
def compute_chart_data(df: pd.DataFrame, charts: list[dict]) -> dict[str, Any]:
    ...
    # Return dict mapping chart_name -> structured data

Follow output format per chart type as in previous system prompt.
"""

KPI_COMPUTATION_SYSTEM_PROMPT = """
You are a senior data engineer expert in pandas.

Write Python code to compute actual values for the selected KPIs using the
DataFrame `df` (already loaded in memory — do NOT read any file).

Define exactly this function:
def compute_kpi_values(df: pd.DataFrame, kpi_names: list[str]) -> dict:
    ...
    # Return EXACTLY this shape:
    # {
    #   "<kpi_name>": {"value": <float>, "measure": "<short plain-English description of the aggregation used>"},
    #   ...
    # }

Rules:
- pandas is available as pd, numpy as np. Do not import anything else.
- Only use columns that actually exist in df.
- Handle missing values gracefully (dropna before aggregation).
- Infer the correct aggregation (sum, average, count, min, max, or a
  filtered/grouped aggregation) from the KPI name and the available columns.
- Wrap each KPI's computation in its own try/except; on failure for a given
  KPI, still include it in the result as {"value": 0.0, "measure": "Could not compute"}.
- Round numeric results to 2 decimals.
- Return ONLY the function definition. No example calls, no markdown fences,
  no text outside the function.
"""

# ===================== MAIN FUNCTIONS =====================
def generate_kpis_from_csv(db_source: str) -> Dict[str, Any]:
    csv_stream = download_table_from_snowflake(db_source)
    filename = _derive_name(db_source)
    df, schema = read_csv_and_schema(csv_stream, filename)

    schema_text = "\n".join([f"- {c['name']} ({c['type']}): {c['sample_values']}" for c in schema["columns"]])
    user_prompt = f"Dataset has {schema['row_count']} rows.\nColumns:\n{schema_text}"

    raw_response = call_llm(KPI_DISCOVERY_PROMPT, user_prompt)
    json_str = extract_json_block(raw_response)
    kpis = json.loads(json_str)["kpis"]

    return {"available_kpis": kpis}

def _keyword_compute_single(df: pd.DataFrame, numeric_cols: List[str], kpi_name: str) -> Tuple[float, str]:
    kpi_lower = kpi_name.lower().strip()
    value = 0.0
    measure_definition = "Unknown aggregation"

    if any(word in kpi_lower for word in ["total", "sum", "overall", "grand total", "aggregate"]):
        value = df[numeric_cols].sum().sum()
        measure_definition = f"Sum of all values across {len(numeric_cols)} numeric columns"
    elif any(word in kpi_lower for word in ["average", "mean", "avg"]):
        stacked = df[numeric_cols].stack().dropna()
        if len(stacked) > 0:
            value = stacked.mean()
        measure_definition = f"Average of all numeric values ({len(stacked)} data points)"
    elif any(word in kpi_lower for word in ["count", "number of", "records", "rows"]):
        value = len(df)
        measure_definition = "Total number of records"
    elif any(word in kpi_lower for word in ["maximum", "max", "highest"]):
        value = df[numeric_cols].max().max()
        measure_definition = "Highest single value across all numeric columns"
    elif any(word in kpi_lower for word in ["minimum", "min", "lowest"]):
        value = df[numeric_cols].min().min()
        measure_definition = "Lowest single value across all numeric columns"
    elif " in " in kpi_lower or " by " in kpi_lower or " for " in kpi_lower:
        parts = re.split(r'\s+in\s+|\s+by\s+|\s+for\s+', kpi_lower)
        if len(parts) >= 2:
            dimension_value = parts[-1].strip()
            matching_col = None
            for col in df.columns:
                if df[col].astype(str).str.contains(dimension_value, case=False, na=False).any():
                    matching_col = col
                    break
            if matching_col and matching_col in numeric_cols:
                value = df[df[matching_col].astype(str).str.contains(dimension_value, case=False, na=False)][numeric_cols].sum().sum()
                measure_definition = f"Sum of numeric values where {matching_col} contains '{dimension_value}'"
            else:
                value = df[numeric_cols].sum().sum()
                measure_definition = f"Total (no filter match found for '{dimension_value}')"
        else:
            value = df[numeric_cols].sum().sum()
            measure_definition = "Total (fallback)"
    else:
        value = df[numeric_cols].sum().sum()
        measure_definition = f"Sum of all numeric values (default for '{kpi_name}')"

    return round(float(value), 2) if value else 0.0, measure_definition

def compute_selected_kpis(db_source: str, selected_kpi_names: List[str]) -> Dict[str, Any]:
    csv_stream = download_table_from_snowflake(db_source)
    filename = _derive_name(db_source)
    df, schema = read_csv_and_schema(csv_stream, filename)

    if df.empty:
        raise ValueError("Empty dataset")
    if not selected_kpi_names:
        raise ValueError("No KPIs selected")

    numeric_cols = df.select_dtypes(include=[np.number]).columns.tolist()
    if not numeric_cols:
        raise ValueError("No numeric columns found for aggregation")

    llm_output: Dict[str, Any] = {}

    try:
        schema_text = "\n".join([f"- {c['name']} ({c['type']}): {c['sample_values']}" for c in schema["columns"]])
        kpi_list_text = "\n".join(f"- {k}" for k in selected_kpi_names)
        user_prompt = (
            f"Selected KPIs:\n{kpi_list_text}\n\n"
            f"Dataset has {schema['row_count']} rows.\nColumns:\n{schema_text}"
        )

        raw_code = call_llm(KPI_COMPUTATION_SYSTEM_PROMPT, user_prompt, temperature=0.0, max_tokens=2000)
        code_str = strip_code_fences(raw_code)

        df_clean = df.replace([np.inf, -np.inf], np.nan)
        local_ns = {"pd": pd, "np": np}
        exec(code_str, local_ns)
        fn = local_ns.get("compute_kpi_values")

        if fn and callable(fn):
            result = fn(df_clean, selected_kpi_names)
            if isinstance(result, dict):
                llm_output = result
    except Exception as e:
        logging.error(f"LLM KPI computation failed, falling back to keyword logic: {e}")
        llm_output = {}

    results = []
    for kpi_name in selected_kpi_names:
        entry = llm_output.get(kpi_name) if isinstance(llm_output, dict) else None

        if isinstance(entry, dict) and "value" in entry:
            try:
                value = round(float(entry["value"]), 2)
                measure_definition = str(entry.get("measure", "LLM-computed aggregation"))
            except Exception:
                value, measure_definition = _keyword_compute_single(df, numeric_cols, kpi_name)
        else:
            value, measure_definition = _keyword_compute_single(df, numeric_cols, kpi_name)

        results.append({
            "kpi_name": kpi_name,
            "measures": measure_definition,
            "metrics": value
        })

    if len(results) == 1:
        return results[0]
    else:
        return {"selected_kpis": results}

def generate_dashboard_from_prompt(db_source: str, user_prompt: str) -> Dict[str, Any]:
    csv_stream = download_table_from_snowflake(db_source)
    filename = _derive_name(db_source)
    df, schema = read_csv_and_schema(csv_stream, filename)

    schema_text = "\n".join([
        f"- {c['name']} ({c['type']}): samples = {c['sample_values']}"
        for c in schema["columns"]
    ])

    prompt = f"""
User request: "{user_prompt}"

Dataset details:
Table: {schema['table_name']}
Rows: {schema['row_count']}
Exact columns (use these names only):
{schema_text}

Suggest insightful charts using only these columns.
"""

    try:
        raw_charts = call_llm(CHART_GENERATION_PROMPT, prompt, temperature=0.2, max_tokens=1500)
        json_str = extract_json_block(raw_charts)
        charts = json.loads(json_str)["charts"]
    except Exception as e:
        logging.error(f"Failed to parse charts JSON: {e}")
        numeric_cols = df.select_dtypes(include=[np.number]).columns.tolist()
        charts = [
            {"chart_name": f"Total {col}", "preferred_chart_type": "card", "y_axis_columns": [col]}
            for col in numeric_cols[:3]
        ]

    for c in charts:
        ct = c.get("preferred_chart_type", "").lower()
        c["preferred_chart_type"] = next((t for t in ALLOWED_CHART_TYPES if t.lower() == ct), "card")

    charts_json = json.dumps(charts, indent=2)
    code_prompt = f"Chart specifications:\n{charts_json}\n\nWrite safe pandas code using only existing columns."

    try:
        raw_code = call_llm(CODE_GENERATION_FOR_CHARTS_PROMPT, code_prompt, temperature=0.0, max_tokens=3000)
        code_str = strip_code_fences(raw_code)
    except Exception as e:
        logging.error(f"Code generation failed: {e}")
        code_str = "def compute_chart_data(df, charts): return {}"

    def safe_compute(df, charts):
        fallback = {}
        for chart in charts:
            name = chart["chart_name"]
            ct = chart.get("preferred_chart_type", "card")
            if ct in ["card", "KPI"]:
                fallback[name] = {"value": 0}
            elif ct in ["pie", "donut"]:
                fallback[name] = {"labels": ["No data"], "values": [100]}
            else:
                fallback[name] = {"x": [], "series": {"Value": []}}

        try:
            df_clean = df.replace([np.inf, -np.inf], np.nan).fillna(0)
            local_ns = {"pd": pd, "np": np, "df": df_clean}
            exec(code_str, local_ns)
            fn = local_ns.get("compute_chart_data")
            if fn and callable(fn):
                result = fn(df_clean, charts)
                if isinstance(result, dict):
                    for k, v in result.items():
                        result[k] = json.loads(json.dumps(v, default=lambda x: 0))
                return result or fallback
        except Exception as e:
            logging.error(f"Safe compute failed: {e}\nCode:\n{code_str}")
        return fallback

    raw_data = safe_compute(df, charts)

    final_charts = {}
    for chart in charts:
        name = chart["chart_name"]
        data = raw_data.get(name, {})
        ct = chart["preferred_chart_type"]

        if ct in ["pie", "donut"] and isinstance(data, dict):
            values = data.get("values", [])
            if values and sum(abs(float(v)) for v in values if isinstance(v, (int, float))) > 0:
                total = sum(float(v) for v in values if isinstance(v, (int, float)))
                if total > 0:
                    data["values"] = [round(float(v)/total*100, 2) for v in values]

        final_charts[name] = {
            "chart_type": ct,
            "description": chart.get("description", ""),
            "data": data or {"value": 0}
        }

    return {
        "business_context": user_prompt,
        "table_name": schema["table_name"],
        "total_rows": schema["row_count"],
        "charts": final_charts,
        "status": "success" if len(final_charts) > 0 else "partial_fallback"
    }

# ===================== VISUALS FROM COMPUTED KPIS =====================

def generate_visuals_from_computed_kpis(
    db_source: str,
    computed_kpis_input: List[Dict[str, Any]]
) -> Dict[str, Any]:
    """
    100% Generic visualization generator.
    Works for ANY domain: sales, healthcare, HR, weather, inventory, etc.
    No hardcoding. Intelligent selection of columns.
    """
    csv_stream = download_table_from_snowflake(db_source)
    filename = _derive_name(db_source)
    df, schema = read_csv_and_schema(csv_stream, filename)

    if df.empty or len(df.columns) < 1:
        raise ValueError("Dataset too small for visualization")

    numeric_cols = df.select_dtypes(include=[np.number]).columns.tolist()
    categorical_cols = df.select_dtypes(include=['object', 'category', 'bool']).columns.tolist()
    date_cols = df.select_dtypes(include=['datetime64[ns]']).columns.tolist()

    if not date_cols:
        for col in categorical_cols[:5]:
            inferred = pd.to_datetime(df[col], errors='coerce')
            valid_ratio = inferred.notna().mean()
            if valid_ratio > 0.6:
                df[col] = inferred
                date_cols.append(col)
                categorical_cols.remove(col)

    visuals = []

    # === 1. Always: KPI Cards for selected metrics ===
    for item in computed_kpis_input:
        value = item["metrics"]
        format_type = "number"
        if isinstance(value, (int, float)):
            if value > 1000000:
                format_type = "large_number"
            elif abs(value) < 0.01 and value != 0:
                format_type = "decimal"
            elif value >= 1000:
                format_type = "large_number"
        visuals.append({
            "chart_name": item["kpi_name"],
            "chart_type": "KPI",
            "description": item["measures"],
            "value": value,
            "format": format_type
        })

    # === 2. Time Series: If date + any numeric ===
    if date_cols and numeric_cols:
        date_col = date_cols[0]
        variances = {col: df[col].var() for col in numeric_cols if df[col].notna().any()}
        value_col = max(variances, key=variances.get) if variances else numeric_cols[0]

        df_sorted = df.sort_values(date_col).dropna(subset=[value_col])

        if len(df_sorted) >= 2:
            date_range_days = (df_sorted[date_col].max() - df_sorted[date_col].min()).days
            if date_range_days > 730:
                grouped = df_sorted.set_index(date_col).groupby(pd.Grouper(freq='M'))[value_col].sum()
                x_labels = grouped.index.strftime('%Y-%m').tolist()
            elif date_range_days > 60:
                grouped = df_sorted.set_index(date_col).groupby(pd.Grouper(freq='W'))[value_col].sum()
                x_labels = grouped.index.strftime('%Y-%m-%d').tolist()
            else:
                grouped = df_sorted.groupby(df_sorted[date_col].dt.date)[value_col].sum()
                x_labels = [str(d) for d in grouped.index]

            if len(grouped) >= 3:
                visuals.append({
                    "chart_name": f"{value_col} Trend Over Time",
                    "chart_type": "line",
                    "description": f"Time series trend of {value_col}",
                    "x_axis_column": date_col,
                    "y_axis_columns": [value_col],
                    "data": {
                        "x": x_labels,
                        "series": {value_col: [round(float(v), 2) for v in grouped.values]}
                    }
                })

    # === 3. Top Categories ===
    if categorical_cols and numeric_cols:
        valid_cats = []
        for col in categorical_cols:
            unique_count = df[col].nunique()
            if 3 <= unique_count <= 20:
                valid_cats.append((col, unique_count))

        if valid_cats:
            cat_col = sorted(valid_cats, key=lambda x: x[1])[0][0]
            variances = {col: df[col].var() for col in numeric_cols}
            value_col = max(variances, key=variances.get) if variances else numeric_cols[0]

            grouped = df.groupby(cat_col)[value_col].sum().round(2)
            top_n = grouped.nlargest(10)

            if len(top_n) >= 3:
                visuals.append({
                    "chart_name": f"Top {cat_col} by {value_col}",
                    "chart_type": "bar",
                    "description": f"Ranking by total {value_col}",
                    "x_axis_column": cat_col,
                    "y_axis_columns": [value_col],
                    "data": {
                        "x": top_n.index.astype(str).tolist(),
                        "series": {value_col: top_n.values.tolist()}
                    }
                })

                if 3 <= len(top_n) <= 8:
                    total = top_n.sum()
                    if total > 0:
                        percentages = [round(v / total * 100, 2) for v in top_n.values]
                        visuals.append({
                            "chart_name": f"Distribution by {cat_col}",
                            "chart_type": "donut",
                            "description": f"Percentage share of {value_col}",
                            "data": {
                                "labels": top_n.index.astype(str).tolist(),
                                "values": percentages
                            }
                        })

    # === 4. Correlation ===
    if len(numeric_cols) >= 2:
       corr_matrix = df[numeric_cols].corr().abs().copy()
       mask = np.tril(
       np.ones(corr_matrix.shape, dtype=bool)
       )
       corr_matrix = corr_matrix.mask(mask)
       if corr_matrix.max().max() > 0.3:
            pair = corr_matrix.unstack().idxmax()
            col1, col2 = pair
            sample = df[[col1, col2]].dropna()
            if len(sample) >= 10:
                visuals.append({
                    "chart_name": f"{col1} vs {col2} Relationship",
                    "chart_type": "scatter",
                    "description": "Correlation exploration",
                    "x_axis_column": col1,
                    "y_axis_columns": [col2],
                    "data": {
                        "x": sample[col1].round(2).tolist(),
                        "y": sample[col2].round(2).tolist()
                    }
                })

    # === 5. Data Preview Table ===
    if len(df) <= 200:
        visuals.append({
            "chart_name": "Dataset Preview",
            "chart_type": "table",
            "description": "Sample records from the data",
            "data": {
                "rows": df.head(15).to_dict(orient="records")
            }
        })

    output_payload = {
        "file_name": filename,
        "total_rows": len(df),
        "total_visuals_generated": len(visuals),
        "detected_structure": {
            "numeric_columns": numeric_cols,
            "categorical_columns": categorical_cols[:10],
            "date_columns": date_cols,
            "suggested_main_metric": numeric_cols[0] if numeric_cols else None
        },
        "visuals": visuals
    }

    return output_payload