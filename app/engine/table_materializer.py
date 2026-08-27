from typing import Dict, List

from snowflake.snowpark import Session
from snowflake.snowpark.dataframe import DataFrame

from app.storage.utils import build_materialized_table_name


class TableMaterializer:

    def __init__(self, session: Session):
        self.session = session

    def materialize(
        self,
        datasets: Dict[str, DataFrame],
        fact_tables: List[str],
        user_id: str,
        job_id: str,
    ) -> Dict[str, str]:

        table_locations: Dict[str, str] = {}
        multiple_facts = len(fact_tables) > 1

        for table_name, df in datasets.items():
            if table_name in fact_tables:
                logical_name = f"fact_table_{table_name}" if multiple_facts else "fact_table"
            else:
                logical_name = table_name

            qualified_name = build_materialized_table_name(user_id, job_id, logical_name)
            df.write.mode("overwrite").save_as_table(qualified_name)
            table_locations[table_name] = qualified_name

        return table_locations