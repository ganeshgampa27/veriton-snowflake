"""
Snowflake-stage counterpart to the Databricks entity_resolution_service.
Matching logic unchanged. Storage goes through SnowflakeService's
read_snowflake_file/write_snowflake_file (already built for the exact
"{user_id}/{job_id}/{filename}" DATASETS_STAGE convention).
"""

import asyncio
import logging
from typing import Dict, List

import jellyfish
import networkx as nx
import pandas as pd
from recordlinkage.preprocessing import clean, phonetic

from app.services.nerwolllm import EntityResolver
from app.services.snowflake_service import SnowflakeService
from app.config import get_settings

logger = logging.getLogger(__name__)

settings = get_settings()

PLACE_COLUMN_CANDIDATES = ["City", "Country", "Place", "Location"]
PERSON_COLUMN_CANDIDATES = ["CustomerName", "Name", "FullName", "PersonName"]

PLACE_REFERENCE = [
    "United States", "United Kingdom", "India", "Canada", "Australia",
    "Germany", "France", "Japan", "China", "Brazil", "South Africa",
    "Mexico", "New York", "Los Angeles", "San Francisco", "Chicago",
    "Washington DC",
]

PERSON_MATCH_THRESHOLD = 0.90

_resolver = EntityResolver()


async def _resolve_places(df: pd.DataFrame, columns: List[str]) -> List[dict]:
    if not columns:
        return []
    resolutions = []
    for col in columns:
        unique_values = [str(v).strip() for v in df[col].dropna().unique().tolist() if str(v).strip()]
        for entity in unique_values:
            reference_list = [v for v in unique_values if v != entity] + PLACE_REFERENCE
            resolved, confidence = await _resolver.resolve_entity_fuzzy(entity, "place", reference_list)
            if resolved != entity and len(resolved) > len(entity):
                resolutions.append({
                    "type": "place", "column": col, "name": entity,
                    "resolved_name": resolved, "confidence": int(confidence),
                })
    return resolutions


def _extract_first_initial(name: str) -> str:
    parts = str(name).strip().split()
    return parts[0][0].lower() if parts and parts[0] else ""


def _select_canonical_name(members: List[str]) -> str:
    if not members:
        return ""
    freq = max(members.count(n) for n in set(members))
    frequent = [n for n in set(members) if members.count(n) == freq]
    return max(frequent, key=len)


def _resolve_persons(df: pd.DataFrame, columns: List[str]) -> List[dict]:
    if not columns:
        return []
    resolutions = []
    for col in columns:
        d = df[df[col].notna()].copy()
        if len(d) < 2:
            continue
        d["clean_name"] = clean(d[col].astype(str)).str.strip().str.lower()
        d = d[d["clean_name"] != ""]
        if len(d) < 2:
            continue
        d["metaphone"] = phonetic(d["clean_name"], "metaphone")
        d["first_initial"] = d[col].apply(_extract_first_initial)

        candidate_pairs = set()
        for block_col in ("first_initial", "metaphone"):
            for _, group in d.groupby(block_col):
                idxs = list(group.index)
                for i in range(len(idxs)):
                    for j in range(i + 1, len(idxs)):
                        a, b = idxs[i], idxs[j]
                        candidate_pairs.add((a, b) if a < b else (b, a))

        graph = nx.Graph()
        graph.add_nodes_from(d.index)
        edge_scores = {}
        for a, b in candidate_pairs:
            score = jellyfish.jaro_winkler_similarity(d.at[a, "clean_name"], d.at[b, "clean_name"])
            if score >= PERSON_MATCH_THRESHOLD:
                graph.add_edge(a, b)
                edge_scores[(a, b)] = score

        for cluster in nx.connected_components(graph):
            if len(cluster) < 2:
                continue
            indices = list(cluster)
            names = d.loc[indices, col].tolist()
            canonical = _select_canonical_name(names)
            scores = [s for (a, b), s in edge_scores.items() if a in indices and b in indices]
            confidence = int(round((sum(scores) / len(scores)) * 100)) if scores else 100
            for name in set(names):
                if name != canonical:
                    resolutions.append({
                        "type": "person", "column": col, "name": name,
                        "resolved_name": canonical, "confidence": confidence,
                    })
    return resolutions


# ---------------- storage, via existing SnowflakeService ----------------

def _read_csv_sync(user_id: str, job_id: str, filename: str) -> pd.DataFrame:
    conn = SnowflakeService.get_connection(settings)
    snowflake_path = f"{user_id}/{job_id}/{filename}"
    return SnowflakeService.read_snowflake_file(
        conn, snowflake_path,
        database=settings.SNOWFLAKE_DATASETS_DATABASE,
        schema=settings.SNOWFLAKE_DATASETS_SCHEMA,
        stage_name=settings.SNOWFLAKE_DATASETS_STAGE,
    )


def _write_csv_sync(user_id: str, job_id: str, filename: str, df: pd.DataFrame) -> str:
    conn = SnowflakeService.get_connection(settings)
    snowflake_path = f"{user_id}/{job_id}/{filename}"
    result = SnowflakeService.write_snowflake_file(
        conn, df, snowflake_path,
        database=settings.SNOWFLAKE_DATASETS_DATABASE,
        schema=settings.SNOWFLAKE_DATASETS_SCHEMA,
        stage_name=settings.SNOWFLAKE_DATASETS_STAGE,
    )
    return result["stage_path"]


async def read_csv_from_stage(user_id: str, job_id: str, filename: str) -> pd.DataFrame:
    return await asyncio.to_thread(_read_csv_sync, user_id, job_id, filename)


async def write_csv_to_stage(user_id: str, job_id: str, filename: str, df: pd.DataFrame) -> str:
    return await asyncio.to_thread(_write_csv_sync, user_id, job_id, filename, df)


# ---------------- public API ----------------

async def resolve_dataset(user_id: str, job_id: str, filename: str) -> dict:
    df = await read_csv_from_stage(user_id, job_id, filename)
    if df.empty:
        raise ValueError(f"CSV file is empty: {user_id}/{job_id}/{filename}")

    place_cols = [c for c in PLACE_COLUMN_CANDIDATES if c in df.columns]
    person_cols = [c for c in PERSON_COLUMN_CANDIDATES if c in df.columns]

    place_resolutions = await _resolve_places(df, place_cols)
    person_resolutions = _resolve_persons(df, person_cols)

    logger.info(
        "resolve_dataset %s/%s/%s: %d place, %d person suggestion(s)",
        user_id, job_id, filename, len(place_resolutions), len(person_resolutions),
    )

    return {
        "status": "success",
        "stage_path": f"{user_id}/{job_id}/{filename}",
        "total_rows": len(df.index),
        "resolutions": place_resolutions + person_resolutions,
    }


async def choose_apply_dataset(user_id: str, job_id: str, filename: str, chosen: List[Dict]) -> dict:
    df = await read_csv_from_stage(user_id, job_id, filename)
    if df.empty:
        raise ValueError(f"CSV file is empty: {user_id}/{job_id}/{filename}")

    applied_count = 0
    for res in chosen:
        col = res.get("column")
        name = res.get("name")
        resolved_name = res.get("resolved_name")
        if not all([col, name, resolved_name]) or col not in df.columns:
            logger.warning("Skipping invalid/unknown-column resolution: %s", res)
            continue
        mask = df[col].astype(str).str.strip() == str(name).strip()
        count = int(mask.sum())
        if count:
            df.loc[mask, col] = resolved_name
            applied_count += count

    stage_path = await write_csv_to_stage(user_id, job_id, filename, df)

    return {
        "status": "success",
        "applied_count": applied_count,
        "output_path": stage_path,
    }