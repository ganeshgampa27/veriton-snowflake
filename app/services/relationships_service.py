from fileinput import filename
import json
from collections import Counter
from typing import Optional

from app.services.snowflake_service import SnowflakeService


class RelationshipsService:

    @staticmethod
    def resolve_stage_name(user_id: str, job_id: str) -> str:
        """Build the relationship stage name using the Snowflake naming convention."""
        normalized_user_id = str(user_id).replace("-", "_")
        normalized_job_id = str(job_id).replace("-", "_")

        return (
            f"REL_STAGE_USR_{normalized_user_id}_JOB_{normalized_job_id}"
        ).upper()

    @staticmethod
    def fetch_relationships_json(
        conn, database: str, schema: str, user_id: str, job_id: str, filename: str
    ) -> dict:
        """
        Reads relationships.json directly from its Snowflake stage —
        no local download, no HTTP call. Uses Snowflake's ability to
        query a staged JSON file straight via SQL.
        """
        stage_name = RelationshipsService.resolve_stage_name(user_id, job_id)
        fq_stage = f'"{database}"."{schema}"."{stage_name}"'

        cursor = conn.cursor()
        try:
            cursor.execute(
    f"""
    SELECT $1
    FROM @{fq_stage}/{filename}
    (
        FILE_FORMAT => VERITON_DATASETS_DB.DATASETS.JSON_FILE_FORMAT
    )
    """
)
            row = cursor.fetchone()
        finally:
            cursor.close()

        if not row:
            raise ValueError(
                f"No relationships file found in stage {stage_name} for "
                f"user_id={user_id}, job_id={job_id}"
            )

        return json.loads(row[0])

    @staticmethod
    def build_model(
        relationships_json: dict,
        materialized_database: str,
        materialized_schema: str,
        user_id: str,
        job_id: str,
    ) -> dict:
        """
        Transforms the real relationships.json shape into what the join
        logic needs: table_locations (derived from entity names using the
        confirmed USR_/JOB_ naming convention) + relationships + an
        inferred fact table (the entity that's the "many" side / to_table
        across relationships, since relationships.json doesn't declare
        one explicitly).
        """
        primary_keys = relationships_json.get("primary_keys", {})
        relationships = relationships_json.get("relationships", [])

        entity_names = list(primary_keys.keys())

        table_locations = {
            entity: f"{materialized_database}.{materialized_schema}."
                    f"{SnowflakeService.resolve_physical_table_name(user_id, job_id, entity)}"
            for entity in entity_names
        }

        fact_entity_override: Optional[str] = None
        if relationships:
            to_table_counts = Counter(r["to_table"] for r in relationships)
            fact_entity_override = to_table_counts.most_common(1)[0][0]

        return {
            "table_locations": table_locations,
            "relationships": relationships,
            "fact_entity_override": fact_entity_override,
        }