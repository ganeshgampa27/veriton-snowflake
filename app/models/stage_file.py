from dataclasses import dataclass

@dataclass(frozen=True)
class StageFile:
    full_path: str
    relative_path: str
    name: str
    table_name: str
    extension: str
    size: int