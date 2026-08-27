"""
Trimmed from the original nerwolllm.py - only the EntityResolver class
(place/entity fuzzy matching), since that's all entity_resolution_service
_snowflake.py needs. The original file's S3/Azure/DB read-write helpers
and its own standalone FastAPI app are enterprise-integration code for a
different service and are intentionally not carried over here - importing
them eagerly instantiates a broken S3 client and an Azure Blob client
with an empty connection string, which would crash this app at import
time.
"""

import json
import logging
from typing import List, Tuple

from rapidfuzz import fuzz, process

logger = logging.getLogger(__name__)

CONFIDENCE_THRESHOLD = 70.0

_KIND_PRIORITY = {
    "exact": 10, "initials": 9, "token": 8, "prefix": 7,
    "initials_extension": 6, "initials_prefix": 5, "subsequence": 2,
    "fuzzy": 1, "none": 0,
}


def _normalize_location(value: str) -> str:
    chars = []
    for ch in str(value):
        if ch.isalnum():
            chars.append(ch)
        elif ch == ".":
            continue
        else:
            chars.append(" ")
    return " ".join("".join(chars).split()).lower()


def _initials_of(normalized: str) -> str:
    return "".join(word[0] for word in normalized.split() if word)


def _is_subsequence(needle: str, haystack: str) -> bool:
    if not needle:
        return False
    it = iter(haystack)
    return all(ch in it for ch in needle)


def _structural_score(normalized: str, candidate_normalized: str) -> Tuple[float, str]:
    tokens = candidate_normalized.split()
    if not tokens:
        return 0.0, "none"
    initials = _initials_of(candidate_normalized)
    first = tokens[0]
    if candidate_normalized == normalized:
        return 100.0, "exact"
    if initials and initials == normalized:
        return 95.0, "initials"
    if any(tok == normalized for tok in tokens):
        return 94.0, "token"
    if candidate_normalized.startswith(normalized) or first.startswith(normalized):
        return 92.0, "prefix"
    if len(initials) >= 2 and len(normalized) > len(initials) and normalized.startswith(initials):
        return 90.0, "initials_extension"
    if len(initials) >= 2 and len(normalized) < len(initials) and initials.startswith(normalized):
        return 88.0, "initials_prefix"
    if _is_subsequence(normalized, candidate_normalized):
        bonus = min(4.0, 2.0 * (len(tokens) - 1))
        return min(89.0, 80.0 + bonus), "subsequence"
    return 0.0, "none"


def _score_candidate(normalized: str, candidate: str) -> Tuple[float, str, float]:
    candidate_normalized = _normalize_location(candidate)
    if not candidate_normalized:
        return 0.0, "none", 0.0
    structural, kind = _structural_score(normalized, candidate_normalized)
    fuzzy = float(max(
        fuzz.WRatio(normalized, candidate_normalized),
        fuzz.token_set_ratio(normalized, candidate_normalized),
        fuzz.partial_ratio(normalized, candidate_normalized),
    ))
    return structural, kind, fuzzy


class EntityResolver:
    def __init__(self):
        pass

    async def resolve_entity_fuzzy(self, name: str, entity_type: str, reference_list: List[str]) -> Tuple[str, int]:
        try:
            normalized = _normalize_location(name)

            if not reference_list:
                return name, 100

            candidates = [c for c in dict.fromkeys(reference_list) if c is not None and str(c).strip()]

            if not normalized:
                return name, 100

            if len(normalized) < 2:
                for c in candidates:
                    if _normalize_location(c) == normalized:
                        return c, 100
                return name, 100

            normalized_candidates = [(c, _normalize_location(c)) for c in candidates if _normalize_location(c)]

            structural_pool = [
                c for c, cn in normalized_candidates
                if _structural_score(normalized, cn)[1] != "none"
            ]

            fuzzy_pool = []
            fuzzy_matches = process.extract(
                normalized,
                [cn for _, cn in normalized_candidates],
                scorer=fuzz.token_set_ratio,
                limit=5,
                score_cutoff=50,
            )
            for _, _f_score, _idx in fuzzy_matches:
                fuzzy_pool.append(normalized_candidates[_idx][0])

            retrieved = []
            for c in dict.fromkeys(structural_pool + fuzzy_pool):
                structural, kind, fuzzy = _score_candidate(normalized, c)
                retrieved.append({
                    "candidate": c,
                    "score": round(max(structural, fuzzy), 2),
                    "kind": kind,
                    "fuzzy": round(fuzzy, 2),
                })
            retrieved.sort(key=lambda r: (
                _KIND_PRIORITY.get(r["kind"], 0),
                r["score"],
                r["fuzzy"],
                len(r["candidate"]),
            ), reverse=True)

            best_score = retrieved[0]["score"] if retrieved else 0.0
            if retrieved and best_score >= CONFIDENCE_THRESHOLD:
                canonical = retrieved[0]["candidate"]
                confidence = best_score
            else:
                canonical = name
                confidence = best_score

            logger.info(
                "Input:\n%s\n\nNormalized:\n%s\n\nCandidates:\n%s\n\nSelected:\n%s\n\nScore:\n%.2f",
                name,
                normalized,
                json.dumps(retrieved, indent=2),
                canonical,
                confidence / 100.0,
            )    

            return canonical, int(confidence)
        except Exception as e:
            logger.error("Fuzzy matching failed for %s '%s': %s", entity_type, name, str(e))
            return name, 100