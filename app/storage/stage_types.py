from enum import Enum


from enum import Enum


class StageType(Enum):
    RELATIONSHIPS = ("REL", "RELATIONSHIPS")
    METADATA = ("META", "METADATA")
    NORMALIZED = ("NORM", "NORMALIZED")

    def __init__(self, prefix: str, schema: str):
        self.prefix = prefix
        self.schema = schema
        

