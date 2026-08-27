from typing import Dict

from snowflake.snowpark import Session
from snowflake.snowpark.dataframe import DataFrame

from app.ingestion.stage_reader import StageReader


class DatasetLoader:

    def __init__(self, session: Session):
        self.reader = StageReader(session)

    def load(self, stage_name: str) -> Dict[str, DataFrame]:
        datasets: Dict[str, DataFrame] = {}
        failed_files: List[dict] = []

        files = self.reader.list_files(stage_name)

        if not files:
            raise ValueError(f"No files found in stage '{stage_name}'")

        for file_info in files:
            print(f"Loading {file_info.name}...")

            try:
                df = self.reader.read(stage_name, file_info)
            except Exception as e:
                print(f"WARNING: failed to load {file_info.relative_path}: {e}")
                failed_files.append({"file": file_info.relative_path, "error": str(e)})
                continue

            if file_info.table_name in datasets:
                print(
                    f"WARNING: duplicate table_name '{file_info.table_name}' from "
                    f"{file_info.relative_path} — overwriting previous entry"
                )

            datasets[file_info.table_name] = df

        self.last_failed_files = failed_files
        return datasets