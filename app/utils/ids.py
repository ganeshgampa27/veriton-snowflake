def normalize_user_id(user_id: str) -> str:
    return str(user_id).replace("-", "_")


def normalize_job_id(job_id: str) -> str:
    return str(job_id).replace("-", "_")