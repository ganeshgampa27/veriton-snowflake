import pandas as pd
import sqlalchemy


def read_database(
    host: str,
    port: int,
    database: str,
    user: str,
    password: str,
    table: str | None = None
) -> pd.DataFrame:
    """
    Reads data from a MySQL-compatible database using SQLAlchemy.
    """

    if not all([host, port, database, user, password]):
        raise ValueError("Incomplete database connection details")

    conn_str = (
        f"mysql+pymysql://{user}:{password}@{host}:{port}/{database}"
    )

    engine = sqlalchemy.create_engine(conn_str)

    # If table explicitly provided
    if table:
        return pd.read_sql_table(table, con=engine)

    # Otherwise, read the first available table
    inspector = sqlalchemy.inspect(engine)
    tables = inspector.get_table_names()

    if not tables:
        raise ValueError("No tables found in the database")

    return pd.read_sql_table(tables[0], con=engine)
