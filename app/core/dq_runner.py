# from utils.file_reader import read_dataframe
# from services.s3_service import read_s3_file
# from services.azure_blob_service import read_azure_file
# from services.db_service import read_database
# from core.dq_engine import generate_rules


# def run_dq_rules(payload: dict):
#     input_type = payload["input_type"]

#     # ---------- Azure ----------
#     if input_type == "azure":
#         # ✅ FIX: single-argument call
#         file_bytes = read_azure_file(payload["azure_blob_path"])

#         df = read_dataframe(
#             file_bytes,
#             payload["azure_blob_path"]
#         )

#         return {
#             "file": generate_rules(
#                 df,
#                 df.columns.tolist(),
#                 payload["azure_blob_path"]
#             )
#         }

#     # ---------- Database ----------
#     if input_type == "database":
#         df = read_database(
#             host=payload["db_host"],
#             port=payload.get("db_port", 3306),
#             database=payload["db_name"],
#             user=payload["db_user"],
#             password=payload["db_password"],
#             table=payload.get("db_table")
#         )

#         return {
#             "file": generate_rules(
#                 df,
#                 df.columns.tolist(),
#                 payload.get("db_table", "database")
#             )
#         }

#     raise ValueError(f"Unsupported input_type: {input_type}")


# # =====================================================
# # Shared loader for Validation & Fixing
# # =====================================================
# def load_dataframe(request):
#     itype = request.input_type.lower()

#     if itype == "azure":
#         if not request.azure_blob_path:
#             raise ValueError("azure_blob_path is required")

#         file_bytes = read_azure_file(request.azure_blob_path)
#         return read_dataframe(file_bytes, request.azure_blob_path)

#     elif itype == "csv":
#         if not request.bucket_name or not request.key:
#             raise ValueError("bucket_name and key are required")

#         file_bytes = read_s3_file(
#             request.bucket_name,
#             request.key
#         )
#         return read_dataframe(
#             file_bytes,
#             request.key,
#             getattr(request, "sheet_name", None)
#         )

#     elif itype == "database":
#         return read_database(
#             host=request.db_host,
#             port=getattr(request, "db_port", 3306),
#             database=request.db_name,
#             user=request.db_user,
#             password=request.db_password,
#             table=request.db_table
#         )

#     else:
#         raise ValueError(f"Unsupported input type: {itype}")

from utils.file_reader import read_dataframe
from services.s3_service import read_s3_file
from services.azure_blob_service import read_azure_file
from services.db_service import read_database
from services.snowflake_service import read_snowflake_file
from core.dq_engine import generate_rules


def run_dq_rules(payload: dict):
    input_type = payload["input_type"]

    # ---------- Azure ----------
    if input_type == "azure":
        # ✅ FIX: single-argument call
        file_bytes = read_azure_file(payload["azure_blob_path"])

        df = read_dataframe(
            file_bytes,
            payload["azure_blob_path"]
        )

        return {
            "file": generate_rules(
                df,
                df.columns.tolist(),
                payload["azure_blob_path"]
            )
        }

    # ---------- Database ----------
    if input_type == "database":
        df = read_database(
            host=payload["db_host"],
            port=payload.get("db_port", 3306),
            database=payload["db_name"],
            user=payload["db_user"],
            password=payload["db_password"],
            table=payload.get("db_table")
        )

        return {
            "file": generate_rules(
                df,
                df.columns.tolist(),
                payload.get("db_table", "database")
            )
        }

    # ---------- Snowflake ----------
    if input_type == "snowflake":
        if not payload.get("snowflake_path"):
            raise ValueError("snowflake_path is required")

        df = read_snowflake_file(payload["snowflake_path"])

        return {
            "file": generate_rules(
                df,
                df.columns.tolist(),
                payload["snowflake_path"]
            )
        }

    raise ValueError(f"Unsupported input_type: {input_type}")


# =====================================================
# Shared loader for Validation & Fixing
# =====================================================
def load_dataframe(request):
    itype = request.input_type.lower()

    if itype == "azure":
        if not request.azure_blob_path:
            raise ValueError("azure_blob_path is required")

        file_bytes = read_azure_file(request.azure_blob_path)
        return read_dataframe(file_bytes, request.azure_blob_path)

    elif itype == "csv":
        if not request.bucket_name or not request.key:
            raise ValueError("bucket_name and key are required")

        file_bytes = read_s3_file(
            request.bucket_name,
            request.key
        )
        return read_dataframe(
            file_bytes,
            request.key,
            getattr(request, "sheet_name", None)
        )

    elif itype == "database":
        return read_database(
            host=request.db_host,
            port=getattr(request, "db_port", 3306),
            database=request.db_name,
            user=request.db_user,
            password=request.db_password,
            table=request.db_table
        )

    elif itype == "snowflake":
        if not getattr(request, "snowflake_path", None):
            raise ValueError("snowflake_path is required")

        return read_snowflake_file(request.snowflake_path)

    else:
        raise ValueError(f"Unsupported input type: {itype}")