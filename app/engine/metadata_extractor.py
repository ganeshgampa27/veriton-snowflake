from typing import Dict
from snowflake.snowpark import Session
from snowflake.snowpark.dataframe import DataFrame
from snowflake.snowpark import functions as F

class MetadataExtractor:

    def __init__(self, session: Session):
        self.session = session
    @staticmethod
    def _serialize_value(value):
        if value is None:
            return None
        if isinstance(value, (int, float)):
            return value
        return str(value)

    def extract(
        self,
        datasets: Dict[str, DataFrame],
    ) -> Dict[str, dict]:

        metadata: Dict[str, dict] = {}

        for table_name, df in datasets.items():

            row_count = df.count()
            col_names = [field.name for field in df.schema.fields]

            agg_exprs = []
            for c in col_names:
                agg_exprs.append(F.count_distinct(F.col(c)).alias(f"distinct__{c}"))
                agg_exprs.append(
                    F.sum(F.when(F.col(c).is_null(), 1).otherwise(0)).alias(f"nulls__{c}")
                )
                agg_exprs.append(F.min(F.col(c)).alias(f"min__{c}"))
                agg_exprs.append(F.max(F.col(c)).alias(f"max__{c}"))

            stats_row = df.agg(*agg_exprs).collect()[0].as_dict()
            stats_row = {k.upper(): v for k, v in stats_row.items()}
            columns = []
            for field in df.schema.fields:
                distinct_count = stats_row[f"distinct__{field.name}".upper()]
                null_count = stats_row[f"nulls__{field.name}".upper()]

                columns.append(
                    {
                        "name": field.name,
                        "datatype": str(field.datatype),
                        "nullable": field.nullable,
                        "distinct_count": distinct_count,
                        "null_count": null_count,
                        "is_unique": distinct_count == row_count and null_count == 0,
                        "min_value": MetadataExtractor._serialize_value(
    stats_row[f"min__{field.name}".upper()]
),
"max_value": MetadataExtractor._serialize_value(
    stats_row[f"max__{field.name}".upper()]
),
                    }
                )

            metadata[table_name] = {
                "row_count": row_count,
                "columns": columns,
            }

        return metadata

    