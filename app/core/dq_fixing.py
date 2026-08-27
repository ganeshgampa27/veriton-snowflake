import json
import re
import pandas as pd
import numpy as np
import logging
from typing import List, Dict, Any
 
logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)
 
def generate_fix_code(client, original_df: pd.DataFrame, rules: List[Dict[str, Any]], proposed_solutions: Dict[str, Any]) -> str:
    fix_prompt = f"""
    You are an expert Python Data Quality Engineer.
 
    Context:
    - You are given a pandas DataFrame named `df` with columns: {', '.join(original_df.columns)}.
    - You are given a list of data quality rules:
 
    {json.dumps(rules, indent=2)}
 
    - You are given a dictionary of proposed solutions for fixing data quality issues:
 
    {json.dumps(proposed_solutions, indent=2)}
 
    Goal:
    Produce a single, complete, runnable Python program that:
    1) Defines a function `fix_all(df)` which:
    - Automatically fixes all issues implied by the provided rules and proposed solutions.
    - Uses scalable, vectorized operations suitable for large datasets.
    - Never mutates the input `df`; always returns a fixed copy.
    - Avoids chained assignments (e.g., `df[col].method(value, inplace=True)`) to prevent FutureWarning in pandas 3.0.
    - Uses proper pandas methods like `df[col] = df[col].method(value)` or `df = df.method({{col: value}}, inplace=False)`.
    - For integer/float columns:
        * Convert strings to numeric using `pd.to_numeric(..., errors='coerce')`.
        * Replace out-of-range values (e.g., inf, -inf) with None.
        * Convert numeric words like "fifty" to 50, "ten" to 10, "one hundred and 50" to 150 using a helper function.
        * For rules like "RATING between 1 and 5 or null", set values outside this range to None.
    - For string-based columns (emails, names, categorical values, etc.):
        * Always check `isinstance(x, str)` before applying regex, .lower(), .strip(), or any string method.
        * If x is None, NaN, float, int, or any non-string, replace with None or "UNKNOWN" as appropriate.
        * For rules like "PRODUCTNAME not null", replace nulls with "UNKNOWN".
    - For email columns:
        * Lowercase only if value is a valid string.
        * Use regex validation: a valid email must match the pattern r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{{2,}}$'.
        * If a value fails validation, replace with None.
        * If value is None, NaN, or not a string, replace with None.
    - For datetime columns:
        * Use `pd.to_datetime(..., errors="coerce", dayfirst=True)` for DD-MM-YYYY format.
        * Unparsable values should become NaT.
    - For boolean columns:
        * Map common variants like "yes"/"no", 1/0, or "FALSE"/"TRUE" (case-insensitive) to True/False.
    - For unique identifier columns (any column name containing 'id', 'code', or 'key', case-insensitive):
        * Must be unique across the column.
        * Implement uniqueness row-by-row using a dictionary to track seen values.
        * Do NOT compare entire Series objects to scalars.
        * Algorithm:
            - Iterate row-by-row.
            - If value is NaN/None/empty → generate a new unique ID with prefix (e.g., "AUTO_1").
            - If value not seen before → keep it as is.
            - If value seen before → append "_2", "_3", etc. based on occurrence count.
    - For non-null fixes (based on rules like "<column>_not_null"):
        * Replace nulls with a default value based on column type (e.g., "UNKNOWN" for strings, 0 for numerics, NaT for datetimes).
        * For identifier columns (ID, Customer_Id, row_id), use unique IDs (e.g., "AUTO_1").
    - Use `items()` for DataFrame or Series iteration to ensure compatibility with pandas 2.0+ (do NOT use `iteritems()`).
 
    2) Include any helper functions inside the same code block.
    3) Contain no top-level execution, prints, or markdown — only Python code.
    4) Use only `pandas`, `re`, `json`, and `numpy` libraries.
    5) Be complete, syntactically correct, and ready to run.
 
    Do not include explanations or markdown. Output only Python code.
    """
    try:
        response = client.chat.completions.create(
            model="gpt-4o",
            messages=[{"role": "user", "content": fix_prompt}],
            temperature=0.7
        )
        generated_fix_code = response.choices[0].message.content.strip()
        generated_fix_code = re.sub(r"^```python\s*|\s*```$", "", generated_fix_code, flags=re.MULTILINE)
        logger.debug(f"Generated fix code:\n{generated_fix_code}")
        return generated_fix_code
    except Exception as e:
        logger.error(f"Failed to generate fix code with OpenAI client: {str(e)}")
        raise ValueError(f"OpenAI client error: {str(e)}")
 
def run_dq_fixing(client, original_df: pd.DataFrame, rules: List[Dict[str, Any]], proposed_solutions: Dict[str, Any]):
    try:
        if not isinstance(original_df, pd.DataFrame):
            raise ValueError("Input must be a pandas DataFrame.")
        if original_df.empty:
            raise ValueError("Input DataFrame is empty.")
        if not rules or not proposed_solutions:
            raise ValueError("Rules and proposed_solutions must not be empty.")
 
        # Generate fix code
        generated_fix_code = generate_fix_code(client, original_df, rules, proposed_solutions)
        logger.info(f"Generated fix code successfully for {len(rules)} rules")
 
        # Prepare execution namespace
        exec_namespace = {"pd": pd, "re": re, "np": np, "json": json}
        try:
            exec(generated_fix_code, exec_namespace)
        except SyntaxError as e:
            logger.error(f"Syntax error in generated fix code: {str(e)}\nCode:\n{generated_fix_code}")
            return {"error": f"Syntax error in generated code: {str(e)}", "code": generated_fix_code}
 
        if "fix_all" not in exec_namespace:
            logger.error("Generated code missing fix_all function")
            return {"error": "Generated code missing fix_all(df) function", "code": generated_fix_code}
 
        fix_func = exec_namespace["fix_all"]
        try:
            fixed_df = fix_func(original_df.copy())  # Ensure no mutation
        except Exception as e:
            logger.error(f"Error executing fix_all function: {str(e)}\nCode:\n{generated_fix_code}")
            return {"error": f"Error in fix_all execution: {str(e)}", "code": generated_fix_code}
 
        if not isinstance(fixed_df, pd.DataFrame):
            logger.error(f"fix_all returned non-DataFrame type: {type(fixed_df)}")
            return {"error": f"fix_all must return a pandas DataFrame, got {type(fixed_df)}", "code": generated_fix_code}
 
        # Replace non-finite values for JSON compliance
        fixed_df = fixed_df.replace([np.inf, -np.inf, np.nan], None)
        logger.info(f"Fixed DataFrame with {len(fixed_df)} rows and {len(fixed_df.columns)} columns")
        return fixed_df
 
    except Exception as e:
        logger.error(f"Error in run_dq_fixing: {str(e)}", exc_info=True)
        return {"error": str(e)}
 
