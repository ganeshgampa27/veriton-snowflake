from collections import deque
from typing import Dict, List, Optional, Set


def build_relationship_graph(relationships: List[dict]) -> Dict[str, List[dict]]:
    """
    Builds an adjacency list from the relationship model's `relationships`
    array. Each edge is stored in both directions so join paths can be
    found regardless of which side is picked as the root.
    """
    graph: Dict[str, List[dict]] = {}

    for rel in relationships:
        a, b = rel["from_table"], rel["to_table"]

        graph.setdefault(a, []).append(rel)

        reverse_rel = {
            "from_table": b,
            "from_column": rel["to_column"],
            "to_table": a,
            "to_column": rel["from_column"],
            "relationship_type": rel.get("relationship_type"),
            "confidence": rel.get("confidence"),
        }
        graph.setdefault(b, []).append(reverse_rel)

    return graph


def choose_best_root(
    graph: Dict[str, List[dict]],
    selected_tables: Set[str],
    fact_entity_override: Optional[str] = None,
) -> Optional[str]:
    """
    Picks the root table to join everything else onto.
    Prefers the model's declared fact_entity_override if it was actually
    selected by the user. Otherwise falls back to whichever selected
    table has the most relationship edges (most "connected").
    """
    if fact_entity_override and fact_entity_override in selected_tables:
        return fact_entity_override

    best_table = None
    best_degree = -1

    for table in selected_tables:
        degree = len(graph.get(table, []))
        if degree > best_degree:
            best_degree = degree
            best_table = table

    return best_table


def find_join_path(
    graph: Dict[str, List[dict]],
    root_table: str,
    target_table: str,
) -> Optional[List[dict]]:
    """
    BFS from root_table to target_table, returning the ordered list of
    relationship dicts to apply as merges. Returns None if no path exists.
    """
    if root_table == target_table:
        return []

    visited = {root_table}
    queue = deque([(root_table, [])])

    while queue:
        current, path = queue.popleft()

        for rel in graph.get(current, []):
            next_table = rel["to_table"]
            if next_table in visited:
                continue

            new_path = path + [rel]

            if next_table == target_table:
                return new_path

            visited.add(next_table)
            queue.append((next_table, new_path))

    return None
