"""Create the lakehouse bucket once MinIO is accepting S3 requests."""

import os
from time import monotonic, sleep

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError, ConnectionClosedError, EndpointConnectionError


def main():
    client = boto3.client(
        "s3",
        endpoint_url=os.environ["MINIO_ENDPOINT"],
        region_name="us-east-1",
        config=Config(connect_timeout=2, read_timeout=2, s3={"addressing_style": "path"}),
    )
    deadline = monotonic() + 90
    while True:
        try:
            client.head_bucket(Bucket="warehouse")
            return
        except ClientError as error:
            code = error.response["Error"]["Code"]
            if code in {"404", "NoSuchBucket"}:
                client.create_bucket(Bucket="warehouse")
                return
            if code not in {"503", "ServiceUnavailable", "XMinioServerNotInitialized"}:
                raise
            if monotonic() >= deadline:
                raise
        except (ConnectionClosedError, EndpointConnectionError):
            if monotonic() >= deadline:
                raise
        sleep(2)


if __name__ == "__main__":
    main()
