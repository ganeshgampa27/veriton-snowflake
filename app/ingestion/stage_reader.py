from snowflake.snowpark import Session
from snowflake.snowpark.dataframe import DataFrame
from pathlib import PurePosixPath
from typing import List, Dict
from pathlib import Path
from app.models.stage_file import StageFile

class StageReader:

    def __init__(self, session: Session):
        self.session = session

    def read(
        self,
        stage_name: str,
        file_info: StageFile,
    ) -> DataFrame:

        extension = file_info.extension


        if extension == "csv":
           return self._read_csv(stage_name, file_info.relative_path)



        if extension == "parquet":
            return self._read_parquet(stage_name, file_info.relative_path)
            
        raise ValueError(
            f"Unsupported file type: {extension}"
        )


    def list_files(self, stage_name: str) -> List[StageFile]:

        rows = self.session.sql(f"LIST @{stage_name}").collect()

        files = []

        for row in rows:
            data = row.as_dict()

            # Example:
            # s3://ingestion-01/customers.csv
            full_path = data["name"]
            without_scheme = full_path.split("://", 1)[-1]      # ingestion-01//neroutput/Book1.csv
            parts = without_scheme.split("/", 1)
            relative_path = parts[1] if len(parts) > 1 else parts[0]
            relative_path = str(PurePosixPath(relative_path)).lstrip("/")   # neroutput/Book1.csv

            filename = PurePosixPath(full_path).name

            extension = Path(filename).suffix.lstrip(".").lower()
            SUPPORTED_EXTENSIONS = {"csv", "parquet"}
            if extension not in SUPPORTED_EXTENSIONS:
                continue

            table_name = Path(filename).stem

            table_name = filename.rsplit(".", 1)[0]

            files.append(
                StageFile(
                    full_path=full_path,
                    relative_path=relative_path,
                    name=filename,
                    table_name=table_name,
                    extension=extension,
                    size=data["size"],
                )
            )

        return files

    def _read_csv(
        self,
        stage_name: str,
        relative_path: str,
    ) -> DataFrame:

        file_path = f"'@{stage_name}/{relative_path}'"

        df = (
            self.session.read
            .option("FIELD_DELIMITER", ",")
            .option("PARSE_HEADER", True)
            .option("FIELD_OPTIONALLY_ENCLOSED_BY", '"')
            .csv(file_path)
        )

        return df.to_df(*[c.strip('"') for c in df.columns])  
    def _read_parquet(
        self,
        stage_name: str,
        filename: str,
    ) -> DataFrame:

        file_path = f"'@{stage_name}/{filename}'"

        return self.session.read.parquet(file_path)