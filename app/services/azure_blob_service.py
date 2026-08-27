from azure.storage.blob import BlobServiceClient
from io import BytesIO
import pandas as pd
from core.config import (
    AZURE_STORAGE_CONNECTION_STRING,
    AZURE_DEFAULT_CONTAINER
)

# -------------------------------------------------
# READ FROM AZURE
# -------------------------------------------------
def read_azure_file(blob_path: str) -> bytes:
    """
    Reads a file from Azure Blob Storage and returns raw bytes.

    blob_path example:
        folder1/folder2/file.csv

    Actual Azure path:
        <container>/folder1/folder2/file.csv
    """

    if not blob_path:
        raise ValueError("blob_path cannot be empty")

    service = BlobServiceClient.from_connection_string(
        AZURE_STORAGE_CONNECTION_STRING
    )

    blob_client = service.get_blob_client(
        container=AZURE_DEFAULT_CONTAINER,
        blob=blob_path
    )

    return blob_client.download_blob().readall()


# -------------------------------------------------
# SAVE TO AZURE
# -------------------------------------------------
def save_to_azure(df: pd.DataFrame, blob_path: str):
    """
    Saves a DataFrame back to Azure Blob Storage.
    """

    service = BlobServiceClient.from_connection_string(
        AZURE_STORAGE_CONNECTION_STRING
    )

    blob_client = service.get_blob_client(
        container=AZURE_DEFAULT_CONTAINER,
        blob=blob_path
    )

    output = BytesIO()
    lower = blob_path.lower()

    if lower.endswith(".csv"):
        df.to_csv(output, index=False)

    elif lower.endswith((".xlsx", ".xls")):
        with pd.ExcelWriter(output, engine="openpyxl") as writer:
            df.to_excel(writer, index=False)

    elif lower.endswith(".parquet"):
        df.to_parquet(output, index=False)

    else:
        raise ValueError("Unsupported Azure file format")

    output.seek(0)
    blob_client.upload_blob(output, overwrite=True)

from azure.storage.blob import BlobServiceClient
from io import BytesIO, StringIO
import pandas as pd
from core.config import (
    AZURE_STORAGE_CONNECTION_STRING,
    AZURE_DEFAULT_CONTAINER
)

# -------------------------------------------------
# READ FROM AZURE
# -------------------------------------------------
def read_azure_file(blob_path: str) -> bytes:
    if not blob_path:
        raise ValueError("blob_path cannot be empty")

    service = BlobServiceClient.from_connection_string(
        AZURE_STORAGE_CONNECTION_STRING
    )

    blob_client = service.get_blob_client(
        container=AZURE_DEFAULT_CONTAINER,
        blob=blob_path
    )

    return blob_client.download_blob().readall()


# -------------------------------------------------
# WRITE DATAFRAME TO AZURE
# -------------------------------------------------
def write_df_to_azure_blob(
    df: pd.DataFrame,
    blob_path: str,
    container: str = AZURE_DEFAULT_CONTAINER
):
    service = BlobServiceClient.from_connection_string(
        AZURE_STORAGE_CONNECTION_STRING
    )

    blob_client = service.get_blob_client(
        container=container,
        blob=blob_path
    )

    lower = blob_path.lower()

    if lower.endswith(".csv"):
        buffer = StringIO()
        df.to_csv(buffer, index=False)
        data = buffer.getvalue().encode("utf-8")

    elif lower.endswith((".xlsx", ".xls")):
        buffer = BytesIO()
        with pd.ExcelWriter(buffer, engine="openpyxl") as writer:
            df.to_excel(writer, index=False)
        data = buffer.getvalue()

    elif lower.endswith(".parquet"):
        buffer = BytesIO()
        df.to_parquet(buffer, index=False)
        data = buffer.getvalue()

    else:
        raise ValueError("Unsupported Azure file format")

    blob_client.upload_blob(data, overwrite=True)
