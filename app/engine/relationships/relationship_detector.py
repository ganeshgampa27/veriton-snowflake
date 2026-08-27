from typing import Dict, List

from snowflake.snowpark import Session
from snowflake.snowpark import functions as F
from snowflake.snowpark.dataframe import DataFrame


class RelationshipDetector:

    def __init__(self, session: Session, fk_aliases: Dict[str, str] = None, pk_uniqueness_threshold: float = 0.98):
        self.session = session
        self.fk_aliases = fk_aliases or {}
        self.pk_uniqueness_threshold = pk_uniqueness_threshold

    def detect(
        self,
        datasets: Dict[str, DataFrame],
        metadata: Dict[str, dict],
    ) -> dict:

        primary_keys, primary_key_warnings, primary_key_quality = self._detect_primary_keys(metadata)
        foreign_keys = self._detect_foreign_keys(datasets, metadata, primary_keys)
        relationships = RelationshipDetector._build_relationships(foreign_keys)
        bridge_tables = RelationshipDetector._detect_bridge_tables(foreign_keys, primary_keys)

        return {
            "primary_keys": primary_keys,
            "primary_key_warnings": primary_key_warnings,
            "primary_key_quality": primary_key_quality,
            "foreign_keys": foreign_keys,
            "relationships": relationships,
            "bridge_tables": bridge_tables,
        }

    def _detect_primary_keys(self, metadata: Dict[str, dict]) -> tuple:
        primary_keys = {}
        primary_key_warnings = {}
        primary_key_quality = {}

        for table_name, table_meta in metadata.items():
            row_count = table_meta["row_count"]
            if row_count == 0:
                continue

            exact_candidates = []
            near_candidates = []

            for col in table_meta["columns"]:
                null_ratio = col["null_count"] / row_count
                if null_ratio > 0.05:
                    continue

                uniqueness_ratio = col["distinct_count"] / row_count

                if col.get("is_unique"):
                    exact_candidates.append(col["name"])
                elif uniqueness_ratio >= self.pk_uniqueness_threshold:
                    near_candidates.append((col["name"], col["distinct_count"]))

            candidates = exact_candidates or [c[0] for c in near_candidates]

            if not candidates:
                print(
                    f"[PK DETECTION] NO PK FOUND for table={table_name}"
                )
                continue

            preferred = f"{table_name}_id"
            if preferred in candidates:
                chosen = preferred
            elif "id" in candidates:
                chosen = "id"
            else:
                chosen = candidates[0]
                if len(candidates) > 1:
                    primary_key_warnings[table_name] = candidates

        
            print(
                f"[PK DETECTION] table={table_name}, "
                f"candidates={candidates}, "
                f"chosen={chosen}"
            )
            primary_keys[table_name] = chosen

            if not exact_candidates:
                distinct_count = next(c[1] for c in near_candidates if c[0] == chosen)
                primary_key_quality[table_name] = {
                    "column": chosen,
                    "duplicate_rows": row_count - distinct_count,
                    "uniqueness_ratio": round(distinct_count / row_count, 4),
                }

        return primary_keys, primary_key_warnings, primary_key_quality

    def _resolve_referenced_table(
        self,
        column_name: str,
        table_names: List[str],
    ) -> str:

        column_lower = str(column_name).strip('"').lower()

        if not column_lower.endswith("_id"):
            return None

        base = column_lower[:-3]

        table_lookup = {
            str(t).strip('"').lower(): t
            for t in table_names
        }

        candidates = {
            base,
            f"{base}s",
            base.rstrip("s"),
        }

        for candidate in candidates:
            if candidate in table_lookup:
                return table_lookup[candidate]

        return None
    def _detect_foreign_keys(
        self,
        datasets: Dict[str, DataFrame],
        metadata: Dict[str, dict],
        primary_keys: Dict[str, str],
    ) -> List[dict]:

        foreign_keys = []
        table_names = list(metadata.keys())

        for table_name, table_meta in metadata.items():
            for col in table_meta["columns"]:
                column_name = col["name"]

                if primary_keys.get(table_name) == column_name:
                    continue

                candidates = self._resolve_candidates(
                    col, table_name, metadata, primary_keys, table_names
                )

                for referenced_table, referenced_pk in candidates:
                    if self._is_valid_foreign_key(
                        datasets[table_name],
                        column_name,
                        datasets[referenced_table],
                        referenced_pk,
                    ):
                        foreign_keys.append(
                            {
                                "table": table_name,
                                "column": column_name,
                                "references_table": referenced_table,
                                "references_column": referenced_pk,
                            }
                        )
                        break  # first confirmed match wins, stop trying more candidates

        return foreign_keys


    def _resolve_candidates(
        self,
        col: dict,
        table_name: str,
        metadata: Dict[str, dict],
        primary_keys: Dict[str, str],
        table_names: List[str],
    ) -> List[tuple]:

        candidates = []

        column_name = col["name"]

        referenced_table = self._resolve_referenced_table(
            column_name,
            table_names,
        )

        if (
            referenced_table
            and referenced_table != table_name
            and primary_keys.get(referenced_table)
        ):
            candidates.append(
                (
                    referenced_table,
                    primary_keys[referenced_table],
                )
            )

        return candidates
    def _is_valid_foreign_key(
        self,
        df_a: DataFrame,
        column: str,
        df_b: DataFrame,
        referenced_column: str,
    ) -> bool:

        try:
            child_values = (
                df_a.select(
                    F.col(column).cast("VARCHAR").alias("FK_VALUE")
                )
                .distinct()
                .filter(F.col("FK_VALUE").is_not_null())
            )

            parent_values = (
                df_b.select(
                    F.col(referenced_column).cast("VARCHAR").alias("FK_VALUE")
                )
                .distinct()
                .filter(F.col("FK_VALUE").is_not_null())
            )

            orphans = child_values.subtract(parent_values)

            return orphans.count() == 0

        except Exception as e:
            logger = getattr(__import__("logging"), "getLogger")(__name__)
            logger.warning(
                "FK validation skipped for %s.%s -> %s.%s: %s",
                getattr(df_a, "_plan", None),
                column,
                getattr(df_b, "_plan", None),
                referenced_column,
                str(e),
            )
            return False

    @staticmethod
    def _build_relationships(foreign_keys: List[dict]) -> List[dict]:
        relationships = []

        for fk in foreign_keys:
            from_table = fk["references_table"]
            from_column = fk["references_column"]
            to_table = fk["table"]
            to_column = fk["column"]

            relationship_id = f"{from_table}.{from_column}->{to_table}.{to_column}"

            relationships.append(
                {
                    "relationship_id": relationship_id,
                    "from_table": from_table,
                    "from_column": from_column,
                    "to_table": to_table,
                    "to_column": to_column,
                    "relationship_type": "one_to_many",
                }
            )

        return relationships
    
    @staticmethod
    def _detect_bridge_tables(
        foreign_keys: List[dict],
        primary_keys: Dict[str, str],
    ) -> List[str]:
        fks_by_table: Dict[str, List[dict]] = {}

        for fk in foreign_keys:
            fks_by_table.setdefault(fk["table"], []).append(fk)

        bridge_tables = []

        for table_name, fks in fks_by_table.items():
            if len(fks) != 2:
                continue
            if fks[0]["references_table"] == fks[1]["references_table"]:
                continue

            fk_columns = {fk["column"] for fk in fks}
            pk_column = primary_keys.get(table_name)

            if pk_column is None or pk_column in fk_columns:
                bridge_tables.append(table_name)

        return bridge_tables