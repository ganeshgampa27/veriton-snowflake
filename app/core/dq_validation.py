# import json
# import re
# import pandas as pd
# import logging
# from typing import List, Dict, Any
 
# logger = logging.getLogger(__name__)
# logger.setLevel(logging.INFO)
 
# def generate_code(client, original_df: pd.DataFrame, rules: List[Dict[str, Any]]) -> str:
#     check_prompt = f"""
#     You are an expert Python Data Quality Engineer.
 
#     Context:
#     - You are given a pandas DataFrame named `df` with columns: {', '.join(original_df.columns)}.
#     - You are given a list of data quality rules:
 
#     {json.dumps(rules, indent=2)}
 
#     Goal:
#     Produce a single, complete, runnable Python program that:
#     1) Defines a function `validate_all(df)` which:
#     - Runs all validations implied by the provided rules.
#     - Uses scalable, vectorized operations suitable for large datasets.
#     - Never mutates the input `df`.
#     - Is robust to mixed types, missing values, unexpected formats, and outliers.
#     - Returns a dictionary `issues` with the following structure:
#         * Key = actual DataFrame column name (e.g., "cus_id", "name", "status")
#         * Value = dictionary with:
#             - "rule": rule name (e.g., "cus_id_not_null")
#             - "reason_for_failure": a descriptive explanation of the issue, including counts or percentages if relevant
#             - "proposed_solution": a logical, actionable solution describing how to fix or handle the issue at a high level
#     - Handles the following rule types explicitly:
#         * Non-null checks (e.g., "cus_id_not_null"): Check for null or NaN values.
#         * Format checks (e.g., "name_format"): Ensure values are strings, non-empty, and match the regex pattern '^[a-zA-Z\s-]+$' (letters, spaces, hyphens only).
#         * Category checks (e.g., "status_category"): Ensure values are in the set ['yes', 'no'].
#         * Range checks (e.g., "RATING between 1 and 5 or null"): Ensure numeric values are within the specified range or null.
#     - Examples:
#         * Non-null violation → reason includes count of nulls and failing row indexes
#         * Format violation → reason includes % invalid and shows failing row indexes + values
#         * Category violation → reason includes count of invalid values and examples
#         * Range violation → reason includes count of out-of-range values and examples
#     - The function should never raise exceptions due to type mismatches or missing values.
#     - All validation functions must handle None, NaN, empty strings, and wrong data types gracefully.
#         They must always check `isinstance(x, str)` before applying regex or string operations.
#     - Use `items()` for DataFrame or Series iteration to ensure compatibility with pandas 2.0+ (do NOT use `iteritems()`).
 
#     2) Include any helper functions inside the same code block.
#     3) Contain no top-level execution, prints, or markdown — only Python code.
#     4) Be complete, syntactically correct, and ready to run.
 
#     Do not include explanations or markdown. Output only Python code.
#     """
#     response = client.chat.completions.create(
#         model="gpt-4o",
#         messages=[{"role": "user", "content": check_prompt}],
#         temperature=0.7
#     )
#     print("Response received from LLM for code generation.")
#     generated_code = response.choices[0].message.content.strip()
#     generated_code = re.sub(r"^```python\s*|\s*```$", "", generated_code, flags=re.MULTILINE)
#     return generated_code
 
# def run_dq_validation(client, original_df: pd.DataFrame, rules: List[Dict[str, Any]]):
#     try:
#         if not isinstance(original_df, pd.DataFrame):
#             raise ValueError("Input must be a pandas DataFrame.")
#         if original_df.empty:
#             raise ValueError("Input DataFrame is empty.")
 
#         # Generate validation code
#         generated_code = generate_code(client, original_df, rules)
#         print(f"Generated code:\n{generated_code}")
 
#         exec_namespace = {"pd": pd, "re": re}
#         exec(generated_code, exec_namespace)
 
#         if "validate_all" not in exec_namespace:
#             raise ValueError("Generated code missing validate_all(df).")
 
#         validate_func = exec_namespace["validate_all"]
#         issues = validate_func(original_df.copy())  # Ensure no mutation
 
#         proposed_solutions = {
#             col: details.get("proposed_solution")
#             for col, details in issues.items()
#             if isinstance(details, dict) and "proposed_solution" in details
#         }
 
#         return issues, len(original_df.columns), proposed_solutions
 
#     except Exception as e:
#         logger.error(f"Error in run_dq_validation: {str(e)}")
#         return {}, len(original_df.columns) if isinstance(original_df, pd.DataFrame) else 0, {"error": str(e)}


import json
import re
import pandas as pd
import logging
from typing import List, Dict, Any, Optional, Tuple

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)

PINCODE_PATTERN = re.compile(r'\b\d{6}\b')


# =========================
# 🧹 Issues-dict normalization
# =========================
# The LLM-generated validate_all() sometimes returns issues[column] as a
# single dict, and sometimes as a LIST of violation dicts for the same
# column (e.g. one entry for nulls, another for out-of-range values). Rather
# than force a single shape or lossily merge multiple violations into one
# joined string, this normalizes EVERY column's value to a LIST of dicts
# (wrapping a lone dict into a one-item list). Downstream code (proposed_
# solutions extraction here, and the email table builder in dq_notifier.py)
# then iterates that list uniformly - one row per violation, column name
# repeated if a column has more than one - so no detail is lost or merged
# away, and the shape is always predictable regardless of what the LLM
# happened to return this run.

def _normalize_issue_entries(details: Any) -> List[Dict[str, Any]]:
    if isinstance(details, dict):
        return [details]
    if isinstance(details, list):
        return [d for d in details if isinstance(d, dict)]
    return []


def _normalize_issues_dict(issues: Dict[str, Any]) -> Dict[str, List[Dict[str, Any]]]:
    if not isinstance(issues, dict):
        return {}
    normalized = {}
    for col, details in issues.items():
        entries = _normalize_issue_entries(details)
        if entries:
            normalized[col] = entries
        else:
            logger.warning(
                "Dropping unrecognized issue shape for column '%s': %r", col, details
            )
    return normalized


# =========================
# 🏠 Address → Pincode Rule (deterministic, NOT LLM-generated)
# =========================
# This rule is intentionally implemented in plain Python rather than left to
# the LLM-generated validate_all(), because:
#   1) It mutates data (fills Pincode from Address), so it needs a guaranteed,
#      testable, repeatable implementation.
#   2) The mutated DataFrame must be captured and returned to the caller so it
#      can be persisted later - relying on LLM-generated code made that easy
#      to silently lose (the mutation happened but was never surfaced).

def _is_address_pincode_rule(rule: Dict[str, Any]) -> bool:
    """Detects whether a rule dict describes the Address -> Pincode rule.

    Prefers the explicit `columns: {"address": ..., "pincode": ...}` field
    (set by dq_engine.generate_rules) when present, since that's an exact
    signal rather than a guess. Falls back to keyword matching on the rule
    text for rules that don't carry that field.
    """
    cols = rule.get("columns")
    if isinstance(cols, dict) and cols.get("address") and cols.get("pincode"):
        return True

    text = f"{rule.get('rule', '')} {rule.get('description', '')}".lower()
    has_address = "address" in text
    has_pincode = any(k in text for k in ["pincode", "postal", "zip", "postcode", "pin code"])
    # Require an explicit action word too - a plain format/null-check rule for
    # the Pincode column often mentions "address" in passing (e.g. "...matching
    # the postal code format of the respective address...") without being an
    # extraction rule at all. Only treat it as the extraction rule if it also
    # describes the fill/extract action.
    has_action = any(k in text for k in ["populate", "extract", "fill", "derive", "infer"])
    return has_address and has_pincode and has_action


def _split_out_address_pincode_rule(
    rules: List[Dict[str, Any]]
) -> Tuple[List[Dict[str, Any]], Optional[Dict[str, Any]]]:
    """Separates the Address->Pincode rule (if any) from the rest of the rules.

    Returns (remaining_rules, address_pincode_rule_or_None).

    IMPORTANT: this is a two-pass scan, not a single first-match scan.
    Ordinary per-column rules (e.g. a "Pincode format" rule whose description
    happens to mention "...matching the postal code format of the respective
    address...") can accidentally contain both the words "address" and
    "pincode" and would false-positive-match the plain text heuristic. The
    explicit `columns` field (set by dq_engine.generate_rules) is the only
    reliable signal, so it is always checked first, across the ENTIRE list,
    before any text-heuristic fallback is even considered.
    """
    # Pass 1: authoritative - explicit `columns` field, exact match.
    for i, r in enumerate(rules):
        cols = r.get("columns")
        if isinstance(cols, dict) and cols.get("address") and cols.get("pincode"):
            return rules[:i] + rules[i + 1:], r

    # Pass 2: fallback only if nothing carried the explicit field - text heuristic.
    for i, r in enumerate(rules):
        if _is_address_pincode_rule(r):
            return rules[:i] + rules[i + 1:], r

    return rules, None


def _infer_address_pincode_columns(
    df: pd.DataFrame, rule: Dict[str, Any]
) -> Tuple[Optional[str], Optional[str]]:
    """Infers the address and pincode column names using the rule text first
    (since generate_rules is instructed to use actual column names) and
    falling back to keyword matching over df.columns.
    """
    cols = rule.get("columns")
    if isinstance(cols, dict) and cols.get("address") in df.columns and cols.get("pincode") in df.columns:
        return cols["address"], cols["pincode"]

    text = f"{rule.get('rule', '')} {rule.get('description', '')}".lower()

    # Prefer exact column names mentioned in the rule text.
    mentioned = [c for c in df.columns if isinstance(c, str) and c.lower() in text]
    address_col = next((c for c in mentioned if "addr" in c.lower()), None)
    pincode_col = next(
        (c for c in mentioned if any(k in c.lower() for k in ["pin", "zip", "postal", "postcode"])),
        None,
    )

    # Fallback: keyword match across all columns.
    if address_col is None:
        address_col = next((c for c in df.columns if isinstance(c, str) and "addr" in c.lower()), None)
    if pincode_col is None:
        pincode_col = next(
            (
                c for c in df.columns
                if isinstance(c, str) and any(k in c.lower() for k in ["pin", "zip", "postal", "postcode"])
            ),
            None,
        )

    return address_col, pincode_col


def _is_blank(value: Any) -> bool:
    if value is None:
        return True
    try:
        if pd.isna(value):
            return True
    except (TypeError, ValueError):
        pass
    if isinstance(value, str) and value.strip() == "":
        return True
    return False


def apply_address_pincode_rule(
    df: pd.DataFrame, rule: Dict[str, Any]
) -> Tuple[pd.DataFrame, Dict[str, Any]]:
    """Applies the Address -> Pincode rule to df IN PLACE (df should already be
    a working copy) and returns (df, issues_for_this_rule).

    Behaviour:
      - If either the address or pincode column can't be confidently inferred
        or doesn't exist in df, the rule is skipped entirely (no mutation,
        no issue reported) - matching the "skip if either column is missing"
        requirement.
      - Existing non-blank pincode values are NEVER overwritten.
      - The Address column is NEVER modified.
      - For rows with a blank pincode: if a 6-digit pincode can be found in
        the address, the pincode column is updated. Otherwise a validation
        failure is recorded (aggregated, not per-row) against the pincode
        column.
    """
    issues: Dict[str, Any] = {}

    address_col, pincode_col = _infer_address_pincode_columns(df, rule)

    if not address_col or not pincode_col or address_col not in df.columns or pincode_col not in df.columns:
        logger.info(
            "Address->Pincode rule skipped: could not confidently infer both "
            "columns (address=%s, pincode=%s).", address_col, pincode_col
        )
        return df, issues

    updated_rows = []
    failed_rows = []

    for idx, row in df.iterrows():
        pin_val = row[pincode_col]
        if not _is_blank(pin_val):
            continue  # never overwrite existing pincode

        addr_val = row[address_col]
        if isinstance(addr_val, str):
            match = PINCODE_PATTERN.search(addr_val)
        else:
            match = None

        if match:
            df.at[idx, pincode_col] = int(match.group())
            updated_rows.append(idx)
        else:
            failed_rows.append(idx)

    if updated_rows:
        logger.info(
            "Address->Pincode rule: filled %d row(s) in '%s' from '%s'.",
            len(updated_rows), pincode_col, address_col
        )

    if failed_rows:
        sample = failed_rows[:20]
        suffix = "..." if len(failed_rows) > 20 else ""
        issues[pincode_col] = {
            "rule": rule.get("rule", "address_to_pincode"),
            "reason_for_failure": (
                f"{len(failed_rows)} row(s) have a missing/blank '{pincode_col}' "
                f"and no valid 6-digit pincode could be found in '{address_col}'. "
                f"Failing row indexes: {sample}{suffix}"
            ),
            "proposed_solution": (
                f"Manually review and populate '{pincode_col}' for the listed rows, "
                f"or correct '{address_col}' to include a valid 6-digit Indian pincode."
            ),
        }

    df = _normalize_pincode_dtype(df, pincode_col)

    return df, issues


def _normalize_pincode_dtype(df: pd.DataFrame, pincode_col: str) -> pd.DataFrame:
    """Normalizes the pincode column's representation to plain integers.

    This does NOT change any existing value's meaning - a value like 500001.0
    (a float, only because pandas upcasts an int column to float64 the moment
    it contains any NaN) becomes the int 500001, same value, cleaner dtype.
    Values that could not be filled (still blank) remain missing (pd.NA), not
    a fabricated 0 or dropped row. Any value that genuinely can't be parsed as
    an integer (unexpected malformed data) is left untouched rather than
    silently discarded.
    """

    def _to_clean_value(v):
        if _is_blank(v):
            return pd.NA
        try:
            return int(float(v))
        except (TypeError, ValueError):
            return v  # leave malformed values as-is rather than lose data

    df[pincode_col] = df[pincode_col].apply(_to_clean_value)

    # Only cast to pandas' nullable Int64 dtype if every value is now either
    # NA or a plain int - if any malformed value survived, keep the column as
    # a plain object series so that value isn't lost/coerced incorrectly.
    all_clean = df[pincode_col].apply(lambda v: v is pd.NA or isinstance(v, int)).all()
    if all_clean:
        df[pincode_col] = df[pincode_col].astype("Int64")

    return df


# =========================
# 🤖 LLM-generated validation for all other rule types
# =========================

def generate_code(client, original_df: pd.DataFrame, rules: List[Dict[str, Any]]) -> str:
    """Generates validate_all(df) for all rule types EXCEPT Address->Pincode,
    which is handled deterministically by apply_address_pincode_rule().
    """
    check_prompt = f"""
    You are an expert Python Data Quality Engineer.

    Context:
    - You are given a pandas DataFrame named `df` with columns: {', '.join(original_df.columns)}.
    - You are given a list of data quality rules:

    {json.dumps(rules, indent=2)}

    Goal:
    Produce a single, complete, runnable Python program that:
    1) Defines a function `validate_all(df)` which:
    - Runs all validations implied by the provided rules.
    - Uses scalable, vectorized operations suitable for large datasets.
    - The function receives a COPY of the original DataFrame.
    - Must NEVER modify the dataset. Do not mutate any column, only read from df.
    - Is robust to mixed types, missing values, unexpected formats, and outliers.
    - Returns a dictionary `issues` with the following structure:
        * Key = actual DataFrame column name (e.g., "cus_id", "name", "status")
        * Value = a SINGLE dictionary (NEVER a list/array) with:
            - "rule": rule name (e.g., "cus_id_not_null")
            - "reason_for_failure": a descriptive explanation of the issue, including counts or percentages if relevant
            - "proposed_solution": a logical, actionable solution describing how to fix or handle the issue at a high level
        * CRITICAL: issues[column] must ALWAYS be exactly one dict, e.g. issues["department"] = {{"rule": ..., "reason_for_failure": ..., "proposed_solution": ...}}.
          NEVER issues["department"] = [{{...}}] (a list containing a dict). If a column has multiple kinds
          of violations (e.g. both nulls and out-of-range values), combine them into ONE dict by merging
          the descriptions into a single "reason_for_failure" string (e.g. using "; " to join), not by
          returning multiple dicts in a list.
    - Handles the following rule types explicitly:
        * Non-null checks (e.g., "cus_id_not_null"): Check for null or NaN values.
        * Format checks (e.g., "name_format"): Ensure values are strings, non-empty, and match the regex pattern '^[a-zA-Z\\s-]+$' (letters, spaces, hyphens only).
        * Category checks (e.g., "status_category"): Ensure values are in the set ['yes', 'no'].
        * Range checks (e.g., "RATING between 1 and 5 or null"): Ensure numeric values are within the specified range or null.
    - Examples:
        * Non-null violation → reason includes count of nulls and failing row indexes
        * Format violation → reason includes % invalid and shows failing row indexes + values
        * Category violation → reason includes count of invalid values and examples
        * Range violation → reason includes count of out-of-range values and examples
    - The function should never raise exceptions due to type mismatches or missing values.
    - All validation functions must handle None, NaN, empty strings, and wrong data types gracefully.
        They must always check `isinstance(x, str)` before applying regex or string operations.
    - Use `items()` for DataFrame or Series iteration to ensure compatibility with pandas 2.0+ (do NOT use `iteritems()`).

    CRITICAL - pandas int-to-float upcasting:
    - If a numeric column (e.g., an ID or a fixed-length numeric code like a pincode) contains
      even ONE null/NaN value, pandas silently upcasts the ENTIRE column from integer to float64.
      This means a value that is conceptually the integer 500001 will actually be stored as the
      float 500001.0, and str(500001.0) is "500001.0" (with a trailing ".0"), NOT "500001".
    - You MUST account for this. Before applying an integer check, a digit-count check, or a
      string/regex format check to a numeric-looking rule (IDs, pincodes, codes, etc.):
        * First check if the value is null/NaN -> handle as a null violation, not a format violation.
        * If the value is a float that represents a whole number (e.g., `float(x).is_integer()`),
          convert it to int first (e.g., `int(x)`) before doing any digit-count, regex, or
          "is this an integer" check. Do NOT treat a whole-number float (like 500001.0) as invalid
          just because `isinstance(x, int)` is False or because `str(x)` has a trailing ".0".
        * Only flag a value as invalid if, after this normalization, it still fails the rule
          (e.g., it's genuinely non-integer like 500001.5, out of range, wrong digit count, or null).
    - This applies to EVERY rule type that checks numeric-looking values - non-null checks,
      "must be a positive integer" checks, fixed-digit-length format checks (e.g., 6-digit pincode),
      and range checks alike. A single null elsewhere in the column must never cause every other
      valid value in that column to be reported as invalid.
    - You MUST implement any fixed-digit-length numeric format check (e.g. pincode, zip, ID codes)
      using EXACTLY this pattern (adapt the digit count / valid range to the specific rule):

      def _is_valid_numeric_code(x, digits=6):
          if x is None:
              return False
          try:
              if pd.isna(x):
                  return False
          except (TypeError, ValueError):
              pass
          if isinstance(x, bool):
              return False
          if isinstance(x, (int, float)):
              if isinstance(x, float) and not float(x).is_integer():
                  return False
              x = int(x)
              return len(str(x)) == digits and x > 0
          if isinstance(x, str):
              s = x.strip()
              if not s:
                  return False
              try:
                  xf = float(s)
              except ValueError:
                  return False
              if not xf.is_integer():
                  return False
              xi = int(xf)
              return len(str(xi)) == digits and xi > 0
          return False

      Do NOT apply a raw regex like re.match(r'^\\d{{digits}}$', str(x)) directly to a numeric
      column's values, since str(500001.0) == "500001.0" and will always fail such a regex.
      Use the normalize-then-check pattern above instead.

    CRITICAL - boolean negation:
    - Always use the Python keyword `not` for logical negation (e.g. `not pattern.match(x)`,
      `not isinstance(x, str)`, `if not condition:`).
    - NEVER use `~` (the bitwise NOT operator) as a substitute for `not`. `~` only works on
      integers and will raise `TypeError: bad operand type for unary ~` on anything else -
      including a regex Match object (e.g. `~pattern.match(x)` crashes), a bool, a string, or
      None. This is a common mistake but is never correct for logical negation in Python.

    CRITICAL - DataFrame vs Series methods:
    - `.to_list()`, `.tolist()`, `.str.*` (e.g. `.str.strip()`, `.str.match()`), `.isna()` used
      to build a boolean mask for filtering, `.between()`, `.astype()` for a single column's
      values, and similar are SERIES methods - they only work on `df['column_name']` or
      `df.index`, NEVER on the whole DataFrame `df` itself.
    - Calling `df.to_list()` (on the whole DataFrame) raises
      `AttributeError: 'DataFrame' object has no attribute 'to_list'`. Always select the
      specific column first: `df['column_name'].to_list()` or `df['column_name'].tolist()`.
    - When you need row values for one column, always index into that column by name first -
      e.g. `values = df[col].tolist()`, not `values = df.tolist()`.

    CRITICAL - regex .match()/.search() inside a boolean mask must be wrapped in bool():
    - `pattern.match(x)` and `pattern.search(x)` return either `None` (no match) or a
      `re.Match` object (match found) - NEVER a real `True`/`False` boolean.
    - If you build a boolean mask with `series.apply(lambda x: ... and pattern.match(x))` and
      then invert it with `~mask` to find invalid rows, this WILL CRASH on every row that
      actually matched, because `~` (bitwise NOT) cannot be applied to a `re.Match` object -
      only to genuine booleans/integers. The error looks like:
      `TypeError: bad operand type for unary ~: 're.Match'`.
    - You MUST wrap any regex match/search call in `bool(...)` whenever its result feeds into
      a boolean mask, comparison, or gets negated with `~` or `not`:
        CORRECT:   series.apply(lambda x: isinstance(x, str) and bool(pattern.match(x)))
        INCORRECT: series.apply(lambda x: isinstance(x, str) and pattern.match(x))
      This applies to EVERY regex-based validation function you write (email format, address
      format, or any other pattern.match/search usage) - not just one of them. Double-check
      every single lambda that calls .match() or .search() has the bool() wrapper before
      returning your final code.

    IMPORTANT:
    - Any rule relating to inferring a pincode/postal/zip value from an address column is handled
      SEPARATELY, outside of this function, by dedicated Python logic. Do NOT implement any
      address-to-pincode extraction, inference, or mutation logic in validate_all. If no such
      rule appears in the rules list above, this note is not applicable.

    2) Include any helper functions inside the same code block.
    3) Contain no top-level execution, prints, or markdown — only Python code.
    4) Be complete, syntactically correct, and ready to run.

    Do not include explanations or markdown. Output only Python code.
    """
    response = client.chat.completions.create(
        model="gpt-4o",
        messages=[{"role": "user", "content": check_prompt}],
        temperature=0.1
    )
    print("Response received from LLM for code generation.")
    generated_code = response.choices[0].message.content.strip()
    generated_code = re.sub(r"^```python\s*|\s*```$", "", generated_code, flags=re.MULTILINE)
    return generated_code


def run_dq_validation(client, original_df: pd.DataFrame, rules: List[Dict[str, Any]]):
    """Runs full DQ validation.

    Returns a 4-tuple: (issues, num_columns, proposed_solutions, updated_df)
      - issues: dict of column -> LIST of violation dicts (each with "rule",
                "reason_for_failure", "proposed_solution"). Always a list,
                even when there's only one violation for that column, so the
                shape is predictable regardless of what the LLM-generated
                code happened to return.
      - num_columns: number of columns in the original DataFrame
      - proposed_solutions: dict of col -> proposed_solution (multiple
                solutions for the same column, if any, joined with "; ")
      - updated_df: the DataFrame after the Address->Pincode rule has been applied
                     (Address untouched, Pincode filled where possible). If no
                     Address->Pincode rule applies, this is a plain copy of the
                     original DataFrame (unmutated).
    """
    try:
        if not isinstance(original_df, pd.DataFrame):
            raise ValueError("Input must be a pandas DataFrame.")
        if original_df.empty:
            raise ValueError("Input DataFrame is empty.")

        working_df = original_df.copy()

        # Separate out the Address->Pincode rule so the LLM never sees/handles it.
        remaining_rules, ap_rule = _split_out_address_pincode_rule(rules)

        # Apply the deterministic Address->Pincode rule first (if present).
        ap_issues: Dict[str, Any] = {}
        if ap_rule is not None:
            working_df, ap_issues = apply_address_pincode_rule(working_df, ap_rule)
        # Wrap into the same list-per-column shape as the LLM-produced issues.
        ap_issues = {col: [details] for col, details in ap_issues.items()}

        # Generate + run LLM validation code for all remaining rule types.
        issues: Dict[str, Any] = {}
        if remaining_rules:
            generated_code = generate_code(client, original_df, remaining_rules)
            print(f"Generated code:\n{generated_code}")

            exec_namespace = {"pd": pd, "re": re}
            exec(generated_code, exec_namespace)

            if "validate_all" not in exec_namespace:
                raise ValueError("Generated code missing validate_all(df).")

            validate_func = exec_namespace["validate_all"]
            # validate_all must never mutate - pass it a fresh copy of the
            # ORIGINAL df (not working_df) to keep concerns fully separated.
            issues = validate_func(original_df.copy())
        issues = _normalize_issues_dict(issues)

        # Merge: Address->Pincode issues take precedence if there's a key clash,
        # since that rule is authoritative for the pincode column.
        merged_issues = {**issues, **ap_issues}

        proposed_solutions: Dict[str, str] = {}
        for col, entries in merged_issues.items():
            solutions = []
            for entry in entries:
                sol = entry.get("proposed_solution")
                if sol and str(sol) not in solutions:
                    solutions.append(str(sol))
            if solutions:
                proposed_solutions[col] = "; ".join(solutions)

        return merged_issues, len(original_df.columns), proposed_solutions, working_df

    except Exception as e:
        logger.error(f"Error in run_dq_validation: {str(e)}")
        num_cols = len(original_df.columns) if isinstance(original_df, pd.DataFrame) else 0
        fallback_df = original_df.copy() if isinstance(original_df, pd.DataFrame) else None
        return {}, num_cols, {"error": str(e)}, fallback_df