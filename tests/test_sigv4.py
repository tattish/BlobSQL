"""SigV4 test vectors from the AWS documentation (service 'service', region
'us-east-1', credentials AKIDEXAMPLE / wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY')."""

import hashlib
import hmac

from blobsql.backends import S3Backend, S3Config


def _hmac(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode(), hashlib.sha256).digest()


def test_aws_get_object_vector():
    # AWS sigv4 test suite: get-object, 20130524T000000Z
    cfg = S3Config(endpoint="https://examplebucket.s3.amazonaws.com",
                   bucket="examplebucket",
                   access_key="AKIAIOSFODNN7EXAMPLE",
                   secret_key="wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
                   region="us-east-1", path_style=False)
    client = S3Backend(cfg)
    headers = client._sign(
        "GET", "/test.txt",
        {},
        {"host": "examplebucket.s3.amazonaws.com",
         "range": "bytes=0-9"},
        "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
        now=("20130524T000000Z", "20130524"),
    )
    auth = headers["authorization"]
    assert auth == (
        "AWS4-HMAC-SHA256 "
        "Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, "
        "SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, "
        "Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41")


def test_aws_put_object_vector():
    # AWS sigv4 test suite: put-object (iam-style host), 20130524T000000Z
    cfg = S3Config(endpoint="https://examplebucket.s3.amazonaws.com",
                   bucket="examplebucket",
                   access_key="AKIAIOSFODNN7EXAMPLE",
                   secret_key="wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
                   region="us-east-1", path_style=False)
    client = S3Backend(cfg)
    payload = b"Welcome to Amazon S3."
    payload_hash = hashlib.sha256(payload).hexdigest()
    headers = client._sign(
        "PUT", "/test%24file.text",
        {},
        {"host": "examplebucket.s3.amazonaws.com",
         "date": "Fri, 24 May 2013 00:00:00 GMT",
         "x-amz-storage-class": "REDUCED_REDUNDANCY"},
        payload_hash,
        now=("20130524T000000Z", "20130524"),
    )
    auth = headers["authorization"]
    assert auth == (
        "AWS4-HMAC-SHA256 "
        "Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, "
        "SignedHeaders=date;host;x-amz-content-sha256;x-amz-date;x-amz-storage-class, "
        "Signature=98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd")
