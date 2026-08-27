from typing import Dict

from app.repositories.snowflake.snowflake_metadata_repository import SnowflakeMetadataRepository
from app.repositories.snowflake.snowflake_relationship_repository import SnowflakeRelationshipRepository
from app.repositories.snowflake.snowflake_normalized_repository import SnowflakeNormalizedRepository
from app.engine.normalization.schema_normalizer import SchemaNormalizer
from app.engine.relationships.relationship_detector import RelationshipDetector

class RelationshipEditor:

    def __init__(self, session):
        self.metadata_repo = SnowflakeMetadataRepository(session)
        self.relationship_repo = SnowflakeRelationshipRepository(session)
        self.normalized_repo = SnowflakeNormalizedRepository(session)
        self.schema_normalizer = SchemaNormalizer()

    def add_relationship(self, user_id: str, job_id: str, payload: dict) -> dict:
        relationship_data = self.relationship_repo.download_json(
            user_id, job_id, "relationships.json"
        )

        relationship_id = (
            f"{payload['from_table']}.{payload['from_column']}"
            f"->{payload['to_table']}.{payload['to_column']}"
        )

        new_relationship = {
            "relationship_id": relationship_id,
            "from_table": payload["from_table"],
            "from_column": payload["from_column"],
            "to_table": payload["to_table"],
            "to_column": payload["to_column"],
            "relationship_type": payload.get("relationship_type", "one_to_many"),
        }

        relationship_data["relationships"] = [
            r for r in relationship_data["relationships"]
            if r["relationship_id"] != relationship_id
        ]
        relationship_data["relationships"].append(new_relationship)

        relationship_data["foreign_keys"] = [
            fk for fk in relationship_data["foreign_keys"]
            if not (
                fk["table"] == payload["to_table"]
                and fk["column"] == payload["to_column"]
            )
        ]
        relationship_data["foreign_keys"].append(
            {
                "table": payload["to_table"],
                "column": payload["to_column"],
                "references_table": payload["from_table"],
                "references_column": payload["from_column"],
            }
        )

        return self._save_and_renormalize(user_id, job_id, relationship_data)

    def delete_relationship(self, user_id: str, job_id: str, relationship_id: str) -> dict:
        relationship_data = self.relationship_repo.download_json(
            user_id, job_id, "relationships.json"
        )

        removed = next(
            (r for r in relationship_data["relationships"] if r["relationship_id"] == relationship_id),
            None,
        )

        relationship_data["relationships"] = [
            r for r in relationship_data["relationships"]
            if r["relationship_id"] != relationship_id
        ]

        if removed:
            relationship_data["foreign_keys"] = [
                fk for fk in relationship_data["foreign_keys"]
                if not (
                    fk["table"] == removed["to_table"]
                    and fk["column"] == removed["to_column"]
                    and fk["references_table"] == removed["from_table"]
                )
            ]

        return self._save_and_renormalize(user_id, job_id, relationship_data)

    def _save_and_renormalize(self, user_id: str, job_id: str, relationship_data: dict) -> dict:
        relationship_data["bridge_tables"] = self._recompute_bridge_tables(relationship_data)

        self.relationship_repo.upload_json(
            user_id, job_id, "relationships.json", relationship_data
        )

        metadata = self.metadata_repo.download_json(user_id, job_id, "metadata.json")
        normalized_schema = self.schema_normalizer.normalize(metadata, relationship_data)

        self.normalized_repo.upload_json(
            user_id, job_id, "normalized_schema.json", normalized_schema
        )

        return normalized_schema

    def _recompute_bridge_tables(self, relationship_data: dict) -> list:
        from app.engine.relationships.relationship_detector import RelationshipDetector
        return RelationshipDetector._detect_bridge_tables(
            relationship_data["foreign_keys"], relationship_data["primary_keys"]
        )

    def patch_entity(self, user_id: str, job_id: str, entity_name: str, payload: dict) -> dict:
        metadata = self.metadata_repo.download_json(user_id, job_id, "metadata.json")
        relationship_data = self.relationship_repo.download_json(user_id, job_id, "relationships.json")

        if entity_name not in metadata:
            raise ValueError(f"Entity '{entity_name}' not found")

        entity_meta = metadata[entity_name]
        columns_by_name = {c["name"]: c for c in entity_meta["columns"]}

        # ── Primary key change ──────────────────────────────────
        if payload.get("primary_keys"):
            new_pk = payload["primary_keys"][0]

            if new_pk not in columns_by_name:
                raise ValueError(f"Column '{new_pk}' not found on '{entity_name}'")

            col = columns_by_name[new_pk]
            null_percentage = (col["null_count"] / entity_meta["row_count"]) * 100 if entity_meta["row_count"] else 0

            if null_percentage > 5:
                raise ValueError(
                    f"Column '{new_pk}' has {null_percentage:.1f}% nulls — cannot be set as primary key"
                )

            relationship_data["primary_keys"][entity_name] = new_pk

        # ── Column-level FK / data type edits ───────────────────
        for col_patch in payload.get("columns", []):
            col_name = col_patch["name"]
            if col_name not in columns_by_name:
                continue

            if col_patch.get("data_type") is not None:
                columns_by_name[col_name]["datatype"] = col_patch["data_type"]

            if col_patch.get("is_foreign_key") is True and col_patch.get("references"):
                referenced_table = col_patch["references"]
                referenced_pk = relationship_data["primary_keys"].get(referenced_table)

                if not referenced_pk:
                    raise ValueError(f"Referenced table '{referenced_table}' has no primary key set")

                relationship_data["foreign_keys"] = [
                    fk for fk in relationship_data["foreign_keys"]
                    if not (fk["table"] == entity_name and fk["column"] == col_name)
                ]
                relationship_data["foreign_keys"].append(
                    {
                        "table": entity_name,
                        "column": col_name,
                        "references_table": referenced_table,
                        "references_column": referenced_pk,
                    }
                )

            elif col_patch.get("is_foreign_key") is False:
                relationship_data["foreign_keys"] = [
                    fk for fk in relationship_data["foreign_keys"]
                    if not (fk["table"] == entity_name and fk["column"] == col_name)
                ]

        self.metadata_repo.upload_json(user_id, job_id, "metadata.json", metadata)

        relationship_data["relationships"] = RelationshipDetector._build_relationships(
            relationship_data["foreign_keys"]
        )

        return self._save_and_renormalize(user_id, job_id, relationship_data)