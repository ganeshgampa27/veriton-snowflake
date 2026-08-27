from app.ingestion.dataset_loader import DatasetLoader
from app.engine.metadata_extractor import MetadataExtractor
from app.engine.relationships.relationship_detector import RelationshipDetector
from app.engine.normalization.schema_normalizer import SchemaNormalizer
from app.repositories.snowflake.snowflake_metadata_repository import SnowflakeMetadataRepository
from app.repositories.snowflake.snowflake_relationship_repository import SnowflakeRelationshipRepository
from app.repositories.snowflake.snowflake_normalized_repository import SnowflakeNormalizedRepository
import traceback
from app.engine.table_materializer import TableMaterializer

class DataModelingPipeline:

    def __init__(self, session):
        self.dataset_loader = DatasetLoader(session)
        self.table_materializer = TableMaterializer(session)
        self.metadata_extractor = MetadataExtractor(session)
        self.relationship_detector = RelationshipDetector(
            session,
            fk_aliases={"dept": "departments", "med": "medicines"},
        )
        self.schema_normalizer = SchemaNormalizer()
        self.metadata_repo = SnowflakeMetadataRepository(session)
        self.relationship_repo = SnowflakeRelationshipRepository(session)
        self.normalized_repo = SnowflakeNormalizedRepository(session)
        

    def analyze(self, ingestion_stage_name: str, user_id: str, job_id: str) -> dict:
        try:
            datasets = self.dataset_loader.load(ingestion_stage_name)
            failed_files = getattr(self.dataset_loader, "last_failed_files", [])

            metadata = self.metadata_extractor.extract(datasets)
            relationship_data = self.relationship_detector.detect(datasets, metadata)
            normalized_schema = self.schema_normalizer.normalize(metadata, relationship_data)

            self.metadata_repo.create_stage(user_id, job_id)
            self.metadata_repo.upload_json(user_id, job_id, "metadata.json", metadata)

            self.relationship_repo.create_stage(user_id, job_id)
            self.relationship_repo.upload_json(user_id, job_id, "relationships.json", relationship_data)

            self.normalized_repo.create_stage(user_id, job_id)
            self.normalized_repo.upload_json(user_id, job_id, "normalized_schema.json", normalized_schema)

            self._mark_success(user_id, job_id)

            return {
                "metadata": metadata,
                "relationships": relationship_data,
                "normalized_schema": normalized_schema,
                "failed_files": failed_files,
            }

        except Exception as e:
            self._mark_failure(user_id, job_id, e)
            raise


    def materialize(self, ingestion_stage_name: str, user_id: str, job_id: str) -> dict:
        datasets = self.dataset_loader.load(ingestion_stage_name)

        normalized_schema = self.normalized_repo.download_json(
            user_id, job_id, "normalized_schema.json"
        )

        table_locations = self.table_materializer.materialize(
            datasets, normalized_schema["fact_tables"], user_id, job_id
        )
        normalized_schema["table_locations"] = table_locations

        self.normalized_repo.upload_json(
            user_id, job_id, "normalized_schema.json", normalized_schema
        )

        return normalized_schema
    
    def _mark_success(self, user_id: str, job_id: str):
        try:
            self.normalized_repo.upload_json(
                user_id, job_id, "_SUCCESS.json", {"status": "success"}
            )
            self.normalized_repo.delete_file(user_id, job_id, "_FAILED.json")
        except Exception:
            pass

    def _mark_failure(self, user_id: str, job_id: str, error: Exception):
        try:
            self.normalized_repo.create_stage(user_id, job_id)
            self.normalized_repo.upload_json(
                user_id,
                job_id,
                "_FAILED.json",
                {"status": "failed", "error": str(error), "traceback": traceback.format_exc()},
            )
        except Exception:
            pass