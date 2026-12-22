import base64
import hashlib
import os
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
import boto3
from botocore.exceptions import ClientError

endpoint = os.environ["S3_ENDPOINT"].rstrip("/")  # e.g. https://fsn1.your-objectstorage.com
bucket = os.environ["S3_BUCKET"]
s3 = boto3.client(
    "s3",
    endpoint_url=endpoint,
    region_name=os.environ.get("S3_REGION", "fsn1"),
    aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
    aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
)

run_id = uuid.uuid4().hex
checksum_key = f"checksum-test-{run_id}"
attrs_key = f"attrs-test-{run_id}.txt"
acl_key = f"acl-test-{run_id}.txt"

payload = b"hetzner-s3-capability-test"
ct_payload = b"plain test bytes - not pdf, png, or json"

valid_sha256 = base64.b64encode(hashlib.sha256(payload).digest()).decode()
bad_sha256 = base64.b64encode(hashlib.sha256(b"wrong-payload").digest()).decode()

expected_content_type = "text/plain; charset=utf-8"
expected_cache_control = "public, max-age=3600"
expected_mtime = f"{time.time():.6f}"  # sent as x-amz-meta-mtime

ct_cases = [
    ("no-ext + custom type", f"ct-no-ext-{run_id}", "application/x-custom-test; charset=utf-8"),
    ("mismatch (.png -> csv)", f"ct-mismatch-{run_id}.png", "text/csv; charset=utf-8"),
    ("mismatch (.txt -> pdf)", f"ct-mismatch-{run_id}.txt", "application/pdf"),
    ("control (.txt, omitted)", f"ct-control-{run_id}.txt", None),
]

ALL_USERS_URI = "http://acs.amazonaws.com/groups/global/AllUsers"
keys_to_clean = [checksum_key, attrs_key, acl_key] + [key for _, key, _ in ct_cases]


def normalize_ct(value):
    if value is None:
        return None
    return ";".join(part.strip().lower() for part in value.split(";"))


def candidate_urls(key):
    parsed = urllib.parse.urlsplit(endpoint)
    return (
        f"{parsed.scheme}://{bucket}.{parsed.netloc}/{key}",  # virtual-hosted style
        f"{endpoint}/{bucket}/{key}",                         # path style
    )


def check_public_get(key, expected_body):
    for url in candidate_urls(key):
        req = urllib.request.Request(url, method="GET")
        try:
            with urllib.request.urlopen(req, timeout=10) as resp:
                body_ok = resp.read() == expected_body
                print(
                    f"    GET {url} -> HTTP {resp.status} "
                    f"(body_ok={body_ok}, "
                    f"Content-Type={resp.headers.get('Content-Type')!r}, "
                    f"Cache-Control={resp.headers.get('Cache-Control')!r}, "
                    f"x-amz-meta-mtime={resp.headers.get('x-amz-meta-mtime')!r})"
                )
                return
        except urllib.error.HTTPError as e:
            print(f"    GET {url} -> HTTP {e.code} {e.reason}")
        except urllib.error.URLError as e:
            print(f"    GET {url} -> URL error ({e.reason})")


def public_get_ct(key):
    last = "no URL attempted"
    for url in candidate_urls(key):
        try:
            with urllib.request.urlopen(url, timeout=10) as resp:
                return f"HTTP {resp.status} {resp.headers.get('Content-Type')!r}"
        except urllib.error.HTTPError as e:
            last = f"HTTP {e.code} {e.reason}"
        except urllib.error.URLError as e:
            last = f"URL error ({e.reason})"
    return last


try:
    # 1. x-amz-checksum-sha256
    print("=== 1. x-amz-checksum-sha256 ===")
    try:
        put_resp = s3.put_object(
            Bucket=bucket,
            Key=checksum_key,
            Body=payload,
            ChecksumSHA256=valid_sha256,
        )
        print(f"  PUT valid:   OK (returned={put_resp.get('ChecksumSHA256')})")

        try:
            head_resp = s3.head_object(Bucket=bucket, Key=checksum_key, ChecksumMode="ENABLED")
            returned = head_resp.get("ChecksumSHA256")
            print(f"  HEAD check:  {returned} (matches={returned == valid_sha256})")
        except ClientError as e:
            print(f"  HEAD check:  FAILED ({e.response['Error']['Code']})")

        try:
            s3.put_object(
                Bucket=bucket,
                Key=checksum_key,
                Body=payload,
                ChecksumSHA256=bad_sha256,
            )
            print("  PUT invalid: ACCEPTED (header likely ignored)")
        except ClientError as e:
            print(f"  PUT invalid: REJECTED ({e.response['Error']['Code']})")
    except ClientError as e:
        err = e.response["Error"]
        print(f"  PUT valid:   FAILED ({err['Code']} - {err['Message']})")

    # 2. ContentType, CacheControl, and x-amz-meta-mtime
    print("\n=== 2. ContentType / CacheControl / x-amz-meta-mtime ===")
    try:
        s3.put_object(
            Bucket=bucket,
            Key=attrs_key,
            Body=payload,
            ContentType=expected_content_type,
            CacheControl=expected_cache_control,
            Metadata={"mtime": expected_mtime},  # boto3 sends x-amz-meta-mtime
        )
        head = s3.head_object(Bucket=bucket, Key=attrs_key)
        got_ct = head.get("ContentType")
        got_cc = head.get("CacheControl")
        got_mtime = head.get("Metadata", {}).get("mtime")
        print(
            f"  ContentType:      {got_ct!r} "
            f"(normalized_match={normalize_ct(got_ct) == normalize_ct(expected_content_type)}, "
            f"exact={got_ct == expected_content_type})"
        )
        print(f"  CacheControl:     {got_cc!r} (matches={got_cc == expected_cache_control})")
        print(f"  x-amz-meta-mtime: {got_mtime!r} (matches={got_mtime == expected_mtime})")
    except ClientError as e:
        err = e.response["Error"]
        print(f"  PUT/HEAD failed:  {err['Code']} - {err['Message']}")

    # 3. ContentType extension & override checks
    print("\n=== 3. ContentType extension / override checks ===")
    for label, key, sent_ct in ct_cases:
        print(f"  -- {label} ({key}) --")
        put_kwargs = {"Bucket": bucket, "Key": key, "Body": ct_payload, "ACL": "public-read"}
        if sent_ct is not None:
            put_kwargs["ContentType"] = sent_ct

        try:
            s3.put_object(**put_kwargs)
        except ClientError as e:
            err = e.response["Error"]
            print(f"    PUT (public-read) failed: {err['Code']} - {err['Message']}; retrying private")
            put_kwargs.pop("ACL", None)
            try:
                s3.put_object(**put_kwargs)
            except ClientError as e2:
                err2 = e2.response["Error"]
                print(f"    PUT (private) failed: {err2['Code']} - {err2['Message']}")
                continue

        try:
            head_ct = s3.head_object(Bucket=bucket, Key=key).get("ContentType")
            get_resp = s3.get_object(Bucket=bucket, Key=key)
            try:
                get_ct = get_resp.get("ContentType")
            finally:
                get_resp["Body"].close()
            pub_ct = public_get_ct(key) if "ACL" in put_kwargs else "skipped (private)"

            print(f"    Sent:       {sent_ct!r}")
            print(
                f"    HEAD:       {head_ct!r}"
                + (f" (normalized_match={normalize_ct(head_ct) == normalize_ct(sent_ct)})" if sent_ct else "")
            )
            print(
                f"    S3 GET:     {get_ct!r}"
                + (f" (normalized_match={normalize_ct(get_ct) == normalize_ct(sent_ct)})" if sent_ct else "")
            )
            print(f"    Public GET: {pub_ct}")
        except ClientError as e:
            err = e.response["Error"]
            print(f"    HEAD/GET failed: {err['Code']} - {err['Message']}")

    # 4. Public-read ACL (both on PUT and via PutObjectAcl)
    print("\n=== 4. Public-read ACL ===")
    try:
        s3.put_object(
            Bucket=bucket,
            Key=acl_key,
            Body=payload,
            ACL="public-read",
            ContentType=expected_content_type,
            CacheControl=expected_cache_control,
            Metadata={"mtime": expected_mtime},
        )
        print("  PUT with ACL='public-read': OK")
        try:
            acl = s3.get_object_acl(Bucket=bucket, Key=acl_key)
            public_read = any(
                g.get("Grantee", {}).get("URI") == ALL_USERS_URI
                and g.get("Permission") in ("READ", "FULL_CONTROL")
                for g in acl.get("Grants", [])
            )
            print(f"  GetObjectAcl AllUsers READ: {public_read}")
        except ClientError as e:
            print(f"  GetObjectAcl FAILED:        {e.response['Error']['Code']}")
        check_public_get(acl_key, payload)
    except ClientError as e:
        err = e.response["Error"]
        print(f"  PUT with ACL='public-read': FAILED ({err['Code']} - {err['Message']})")

    try:
        s3.put_object_acl(Bucket=bucket, Key=attrs_key, ACL="public-read")
        print("  PutObjectAcl 'public-read': OK")
        check_public_get(attrs_key, payload)
    except ClientError as e:
        err = e.response["Error"]
        print(f"  PutObjectAcl 'public-read': FAILED ({err['Code']} - {err['Message']})")

finally:
    for key in keys_to_clean:
        try:
            s3.delete_object(Bucket=bucket, Key=key)
        except ClientError:
            pass
