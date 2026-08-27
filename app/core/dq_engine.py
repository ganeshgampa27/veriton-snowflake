# import json
# from utils.json_utils import extract_json_array
# from openai import OpenAI

# from azure.identity import DefaultAzureCredential
# from azure.keyvault.secrets import SecretClient

# # =========================
# # 🔐 Key Vault + OpenAI (Lazy + Cached)
# # =========================

# _cached_key = None
# _openai_client = None


# from azure.identity import ManagedIdentityCredential
# from azure.keyvault.secrets import SecretClient

# _cached_key = None
# import os
# def get_openai_api_key():
#     global _cached_key

#     if _cached_key:
#         return _cached_key
#     # openai_key = os.getenv("OPENAI_API_KEY")
#     # if openai_key:
#     #     _cached_key = openai_key
#     #     return _cached_key

#     KVUri = "https://agenticbikeyvault.vault.azure.net/"

#     credential = ManagedIdentityCredential()

#     client = SecretClient(
#         vault_url=KVUri,
#         credential=credential
#     )

#     _cached_key = client.get_secret("openAI-API-Key").value
#     return _cached_key
# def get_openai_client():
#     global _openai_client

#     if _openai_client:
#         return _openai_client

#     api_key = get_openai_api_key()
#     _openai_client = OpenAI(api_key=api_key)

#     return _openai_client


# # =========================
# # 📊 DQ Rule Logic (unchanged)
# # =========================

# def default_rules(columns):
#     return [
#         {
#             "rule": f"{col} must not be null",
#             "description": f"{col} is required for data integrity.",
#             "severity": "high"
#         }
#         for col in columns
#     ]


# def generate_rules(df, columns, source_name):
#     print("Generating DQ rules using OpenAI...")

#     sample_data = df.head(5).to_json(orient="records")

#     prompt = f"""

# You are a Data Quality (DQ) Rules Generator. Your task is to analyze the provided data and generate exactly one data quality rule per column.

# Input:
# - Data source: {source_name}
# - Columns: {', '.join(columns)}
# - Sample Data: {sample_data}

# Instructions:
# 1. Generate EXACTLY ONE data quality rule for each column.
# 2. Base rules on column name, inferred data type, and sample values.
# 3. Each rule must include:
#    - Null checks, valid formats, uniqueness, ranges, categories, or logical constraints.
#    - A detailed description (2+ lines) explaining the rule's importance and edge cases.
#    - Severity: "high", "medium", or "low".
# 4. Output ONLY a valid JSON array where each element has:
#    - rule
#    - description
#    - severity
# """

#     # 🔥 Get client lazily
#     client = get_openai_client()

#     response = client.chat.completions.create(
#         model="gpt-4.1-mini",
#         temperature=0.2,
#         max_tokens=1024,
#         messages=[
#             {
#                 "role": "system",
#                 "content": "You are a Data Quality (DQ) Rules Generator."
#             },
#             {
#                 "role": "user",
#                 "content": prompt
#             }
#         ]
#     )

#     raw_output = response.choices[0].message.content

#     cleaned = extract_json_array(raw_output)

#     if not cleaned:
#         return default_rules(columns)

#     return json.loads(cleaned)


import json
from typing import List, Optional, Tuple

import pandas as pd
from app.utils.json_utils import extract_json_array
from openai import OpenAI

from azure.identity import DefaultAzureCredential
from azure.keyvault.secrets import SecretClient

# =========================
# 🔐 Key Vault + OpenAI (Lazy + Cached)
# =========================

_cached_key = None
_openai_client = None


from azure.identity import ManagedIdentityCredential
from azure.keyvault.secrets import SecretClient
_cached_key = None
import os
def get_openai_api_key():
    global _cached_key

    # if _cached_key:
    #     return _cached_key
    openai_key = os.getenv("OPENAI_API_KEY")
    if openai_key:
        _cached_key = openai_key
        return _cached_key

    KVUri = "https://agenticbikeyvault.vault.azure.net/"

    credential = ManagedIdentityCredential()

    client = SecretClient(
        vault_url=KVUri,
        credential=credential
    )

    _cached_key = client.get_secret("openAI-API-Key").value
    return _cached_key

def get_openai_client():
    global _openai_client

    if _openai_client:
        return _openai_client

    api_key = get_openai_api_key()
    _openai_client = OpenAI(api_key=api_key)

    return _openai_client


# =========================
# 📊 DQ Rule Logic
# =========================

def default_rules(columns):
    return [
        {
            "rule": f"{col} must not be null",
            "description": f"{col} is required for data integrity.",
            "severity": "high"
        }
        for col in columns
    ]


# -------------------------
# 🏠 Address / Pincode column detection (deterministic - name + sample values)
# -------------------------
# This mirrors the detection logic dq_validation.py relies on downstream, but
# runs BEFORE any LLM call, per the required flow:
#   Generate DQ Rules -> Check if Address & Pincode columns exist
#       -> No  -> normal DQ rules only
#       -> Yes -> also generate the Address->Pincode DQ rule
#
# Doing this in plain Python (rather than asking the LLM to decide) means the
# same detection logic that validation later relies on is deterministic and
# testable, and the two stages can't disagree with each other.

_ADDRESS_NAME_KEYWORDS = ["address", "addr", "street", "location"]
_PINCODE_NAME_KEYWORDS = ["pincode", "pin_code", "postal", "zip", "postcode"]
_PINCODE_REGEX = r"^\d{6}$"


def _name_matches(col: str, keywords: List[str]) -> bool:
    low = col.lower()
    return any(k in low for k in keywords)


def _sample_looks_like_pincode(series: pd.Series) -> bool:
    values = series.dropna().astype(str).str.strip()
    values = values[values != ""]
    if values.empty:
        return False
    matches = values.str.match(_PINCODE_REGEX)
    return matches.mean() >= 0.5


def _sample_looks_like_address(series: pd.Series) -> bool:
    values = series.dropna().astype(str).str.strip()
    values = values[values != ""]
    if values.empty:
        return False
    avg_len = values.str.len().mean()
    avg_word_count = values.str.split().str.len().mean()
    return avg_len >= 12 and avg_word_count >= 2


def detect_address_pincode_columns(
    df: pd.DataFrame, columns: List[str]
) -> Tuple[Optional[str], Optional[str]]:
    """Detects the address-like and pincode-like columns using BOTH column
    names and sample values, per the required detection rule. Returns
    (address_col, pincode_col), either of which may be None if not
    confidently identified. Never returns the same column for both.
    """
    address_candidates = []
    pincode_candidates = []

    for col in columns:
        if col not in df.columns:
            continue
        series = df[col]

        name_is_address = _name_matches(col, _ADDRESS_NAME_KEYWORDS)
        name_is_pincode = _name_matches(col, _PINCODE_NAME_KEYWORDS) or col.lower() == "pin"

        value_is_address = _sample_looks_like_address(series)
        value_is_pincode = _sample_looks_like_pincode(series)

        if name_is_address or value_is_address:
            # Rank: matched on both name+value > name only > value only
            score = (name_is_address and value_is_address, name_is_address, value_is_address)
            address_candidates.append((score, col))

        if name_is_pincode or value_is_pincode:
            score = (name_is_pincode and value_is_pincode, name_is_pincode, value_is_pincode)
            pincode_candidates.append((score, col))

    address_col = max(address_candidates)[1] if address_candidates else None
    pincode_col = max(pincode_candidates)[1] if pincode_candidates else None

    if address_col is not None and address_col == pincode_col:
        # Same column can't be both - treat as unresolved.
        return None, None

    return address_col, pincode_col


def _build_address_pincode_rule(address_col: str, pincode_col: str) -> dict:
    """Builds the Address->Pincode rule directly in Python (not via the LLM),
    with an explicit `columns` field so downstream validation doesn't need to
    re-parse column names out of prose.
    """
    return {
        "rule": f"{address_col}_to_{pincode_col}_extraction",
        "description": (
            f"If '{pincode_col}' is null or empty and '{address_col}' contains a valid "
            f"6-digit Indian pincode, populate '{pincode_col}' from '{address_col}' during "
            f"validation. Existing '{pincode_col}' values must never be modified, and "
            f"'{address_col}' must never be modified. If no 6-digit pincode can be found in "
            f"'{address_col}' for a row with a blank '{pincode_col}', report a validation failure. "
            f"If either column is missing, skip this rule."
        ),
        "severity": "medium",
        "columns": {"address": address_col, "pincode": pincode_col},
    }

import ast

def extract_address_pincode(df, columns):
    prompt = f"""
You are given a pandas DataFrame `df`.

Columns:
{columns}

Sample Data:
{df.head(5).to_dict(orient="records")}

Task:
Identify:
1. One address-related column.
2. One pincode/postal code/ZIP-related column.

Instructions:
- Infer the columns using the column names and, if needed, the sample data.
- Do not rely only on exact column names.
- Address column examples include:
  Address, Customer_Address, Shipping_Address, Billing_Address,
  Warehouse_Address, Delivery_Address, Location, Addr.
- Pincode column examples include:
  Pincode, Postal_Code, PostalCode, ZIP, ZipCode, Pin_Code.

Return ONLY a valid Python list in the following format:

["<address_column>", "<pincode_column>"]

If either column cannot be identified, return:

[]

Do not include any explanation, markdown, or additional text.
"""

    client = get_openai_client()

    response = client.chat.completions.create(
        model="gpt-4.1-mini",
        temperature=0.2,
        max_tokens=200,
        messages=[
            {
                "role": "system",
                "content": (
                    "You are an expert data analyst. "
                    "Identify the address and pincode columns and "
                    "return only a Python list."
                )
            },
            {
                "role": "user",
                "content": prompt
            }
        ]
    )

    result = response.choices[0].message.content.strip()

    try:
        return ast.literal_eval(result)
    except (SyntaxError, ValueError):
        return []

def generate_rules(df, columns, source_name):
    print("Generating DQ rules using OpenAI...")

    # Step 1: deterministically check whether Address & Pincode columns exist
    # BEFORE calling the LLM at all.
    # address_col, pincode_col = detect_address_pincode_columns(df, columns)
    # has_address_pincode_pair = address_col is not None and pincode_col is not None

    # Step 1: Identify Address & Pincode columns using the LLM
    column_pair = extract_address_pincode(df, columns)

    if len(column_pair) == 2:
        address_col, pincode_col = column_pair
        has_address_pincode_pair = True
        print(
            f"Detected Address->Pincode pair: "
            f"address='{address_col}', pincode='{pincode_col}'"
        )
    else:
        address_col = None
        pincode_col = None
        has_address_pincode_pair = False

    # if has_address_pincode_pair:
    #     print(f"Detected Address->Pincode pair: address='{address_col}', pincode='{pincode_col}'")

    sample_data = df.head(5).to_json(orient="records")

    prompt = f"""

You are a Data Quality (DQ) Rules Generator. Your task is to analyze the provided data and generate exactly one data quality rule per column.

Input:
- Data source: {source_name}
- Columns: {', '.join(columns)}
- Sample Data: {sample_data}

Instructions:
1. Generate EXACTLY ONE data quality rule for each column.
2. Base rules on column name, inferred data type, and sample values.
3. Each rule must include:
   - Null checks, valid formats, uniqueness, ranges, categories, or logical constraints.
   - A detailed description (2+ lines) explaining the rule's importance and edge cases.
   - Severity: "high", "medium", or "low".
4. Output ONLY a valid JSON array where each element has:
   - rule
   - description
   - severity
"""

    # 🔥 Get client lazily
    client = get_openai_client()

    response = client.chat.completions.create(
        model="gpt-4.1-mini",
        temperature=0.2,
        max_tokens=1024,
        messages=[
            {
                "role": "system",
                "content": "You are a Data Quality (DQ) Rules Generator."
            },
            {
                "role": "user",
                "content": prompt
            }
        ]
    )

    raw_output = response.choices[0].message.content

    cleaned = extract_json_array(raw_output)

    if not cleaned:
        rules = default_rules(columns)
    else:
        rules = json.loads(cleaned)

    # Step 2: only if BOTH columns were confidently identified, append the
    # Address->Pincode rule ourselves (not LLM-authored).
    if has_address_pincode_pair:
        rules.append(_build_address_pincode_rule(address_col, pincode_col))

    return rules