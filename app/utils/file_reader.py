import pandas as pd
import io

def read_dataframe(file_bytes, filename, sheet_name=None):
    name = filename.lower()

    if name.endswith(".csv"):
        return pd.read_csv(io.StringIO(file_bytes.decode("utf-8")))

    if name.endswith(".xlsx"):
        return pd.read_excel(io.BytesIO(file_bytes), sheet_name=sheet_name)

    if name.endswith(".parquet"):
        return pd.read_parquet(io.BytesIO(file_bytes))

    raise ValueError("Unsupported file format")
