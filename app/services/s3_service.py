import boto3

s3_client = boto3.client("s3")

def read_s3_file(bucket: str, key: str):
    response = s3_client.get_object(Bucket=bucket, Key=key)
    return response["Body"].read()
