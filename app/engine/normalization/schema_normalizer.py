from typing import Dict, List


class SchemaNormalizer:

    def normalize(
        self,
        metadata: Dict[str, dict],
        relationship_data: dict,
    ) -> dict:

        primary_keys = relationship_data["primary_keys"]
        foreign_keys = relationship_data["foreign_keys"]
        bridge_tables = set(relationship_data["bridge_tables"])

        fks_by_table = self._group_foreign_keys(foreign_keys)

        fact_tables = []
        dimension_tables = []

        for table_name in metadata.keys():
            if table_name in bridge_tables:
                continue

            if fks_by_table.get(table_name):
                fact_tables.append(table_name)
            else:
                dimension_tables.append(table_name)

        star_schema = self._build_star_schema(fact_tables, fks_by_table)

        return {
            "fact_tables": fact_tables,
            "dimension_tables": dimension_tables,
            "bridge_tables": sorted(bridge_tables),
            "star_schema": star_schema,
        }

    def _group_foreign_keys(self, foreign_keys: List[dict]) -> Dict[str, List[dict]]:
        grouped: Dict[str, List[dict]] = {}

        for fk in foreign_keys:
            grouped.setdefault(fk["table"], []).append(fk)

        return grouped

    def _build_star_schema(
        self,
        fact_tables: List[str],
        fks_by_table: Dict[str, List[dict]],
    ) -> Dict[str, List[dict]]:

        star_schema = {}

        for table_name in fact_tables:
            star_schema[table_name] = [
                {
                    "dimension": fk["references_table"],
                    "via": fk["column"],
                    "references_column": fk["references_column"],
                }
                for fk in fks_by_table[table_name]
            ]

        return star_schema