# Sync OpenWrt archives to S3 POC

## Download a release

This is just for testing, the plan is to upload directly from the main server (or one of the mirrors)

```
rclone sync --http-url https://openwrt.tetaneutral.net :http:releases/25.12.6/targets/ releases/25.12.6/targets/ -v --transfers 50 --progress --size-only
rclone sync --http-url https://openwrt.tetaneutral.net :http:releases/packages-25.12/ releases/packages-25.12/ -v --transfers 50 --progress --size-only
```

## Upload to S3

When uploading to S3, using the `x-amz-checksum-sha256` header,
you can ask S3 to check the integrity of the file at the end of the upload,
so you are sure that the upload worked and in the future you can quickly
check with a simple HEAD request what is stored.

`rclone` doesn't support automatically computing and adding
`x-amz-checksum-sha256`, and we already have the `sha256sums` files,
so we use a python script to do the sync:
- scan the folders, if we find a `sha256sums` file, use it to set the hashes
  and also show an error if a file is missing
- set the correct modification time in `x-amz-meta-mtime`
- set `Content-Type` (based on a map)
- set `Cache-Control` (to be revisited, not all binaries are immutable)
- set ACL to public-read (so anyone can read directly from the bucket)
- upload symlinks as `.rclonelink`
- delete files not present locally
- display upload progress / remaining / speed
- exit 1 at the end in case of error

The script also maintains file indexes in `_dirindex` so next runs and index generation is fast / doesn't need to call HEAD on all files.

```
$ python3 ../sync_s3.py --delete --bucket test-openwrt-test --worker 100
Scanning local files | 801 dir(s) | 455,958 file(s) | 1 link(s) | 129 manifest(s) | 196.35 GB | Elapsed: 01:10
Reading manifests: 129/129 (100.0%) | 455,055 entries | 0 missing | Elapsed: 00:15
Listing S3 | 458 page(s) | 456,759 obj(s) | 2,470 obj/s | Elapsed: 03:05
Listing dirindex | 1 page(s) | 801 index(es) | Elapsed: 00:00
Loading dirindex: 801/801 (100.0%) | 801 loaded | Elapsed: 00:05
06:41:56 [INFO] Starting incremental sync of 455959 item(s) (1 symlinks, 196.35 GB, 455055 matched in sha256sums, acl=public-read, dirindex=_dirindex, delete_stale=True, delete_index_html=False) with 100 workers...
06:42:14 [ERROR] Upload rejected (checksum mismatch vs sha256sums) for /home/champtar/test/releases/25.12.6/targets/qualcommax/ipq50xx/profiles.json -> releases/25.12.6/targets/qualcommax/ipq50xx/profiles.json: [BadDigest] The SHA256 you specified did not match the calculated checksum.
Progress: 455959/455959 (100.0%) | 196.4/196.4 GB | Rem: 0 | Up: 0 Skip: 455958 Err: 1 |  0.00 MB/s | Elapsed: 00:50 | ETA: 00:00
06:42:47 [INFO] Skipping deletion of 801 protected index.html object(s).
06:42:54 [INFO] Done. Uploaded: 0 | Skipped (unchanged): 455958 (455958 via dirindex, 0 HEAD call(s)) | Rejected/Failed: 1 | Deleted stale: 0 (failed: 0) | Dirindex up: 0 skip: 801 err: 0 del: 0 (err: 0) | Missing from sha256sums: 0
```

(the error is real, we have a hash mismatch on downloads.openwrt.org)

## Generating index

With https://raw.githubusercontent.com/aparcar/openwrt-download-page/ec21a7fa9580fed632c5515402bbba5ddeac6e89/dir-index.cgi as base (hopefully it's the last one)
asked AI to do a script in python that generate the index.html in each 'folders' using _dirindex

It should be the same output except:
- all files have checksums
- symlink redirect you to the target
- directory date is the date of the most recent file in the subtree 

We use `--dir-href index` when rewrite is not implemented in the CDN
```
$ python3 ../generate_s3_index.py --bucket test-openwrt-test --dir-href index
06:46:53 [INFO] Reading _dirindex/ manifests for /releases/ (no LIST, no HEAD)...
Loading dirindex: 801/801 (100.0%) | Ok: 801 Miss: 0 Err: 0 | 109 dir/s | Elapsed: 00:07
06:47:05 [INFO] Generating index.html across 801 director(y/ies) (94 target folder(s), 1 ancestor/root, 1 symlink(s), 0 resolved out-of-scope target(s), dir_href=index)...
Progress: 801/801 (100.0%) | Up: 801 Err: 0 | Elapsed: 00:19
06:47:24 [INFO] Done. Uploaded: 801 | Failed: 0 | Dirindex errors: 0
```

## Downloading from S3

```
rclone sync :s3:test-openwrt-test/ . --s3-provider Other --s3-endpoint s3.gra.io.cloud.ovh.net --s3-region gra --links --fast-list --exclude "index.html" --exclude "/_dirindex/**"  --s3-force-path-style=false --progress
```

## Fastly config

TODO / TO BE TESTED

Rewrite `XX/` in `XX/index.html`, and maybe hide index.html with 404
Rewrite `releases/A.B.C/packages` in `releases/packages-A.B` (replace the symlink)

## Providers

From 'OpenWrt download server improvements' email thread, we are looking at around:
- 7 TiB of storage
- 134 TiB of traffic a month on the origin (more than that on the CDN with caching)
- 3B requests (on the CDN ??)

-> we need free (or extremely cheap) egress and free requests (3B requests to CloudFlare R2 would cost ~1k per months

OVH:
- free egress
- free requests
- per bucket (soft) limits (https://docs.ovhcloud.com/en/guides/storage-and-backup/object-storage/s3-limitations):
  - PUT: 300 requests per second
  - GET: 900 requests per second
- 1 AZ (SLA 99.9): 0,0070956 € (excl. VAT/GiB/month)
- 3 AZ (SLA 99.99): 0,0139941 € (excl. VAT/GiB/month)
- durability 11 nines
- etag is the md5sum

Running the sync script a bunch of times (doing HEAD for ~30min each run) and never got rate limited or an error from OVH

Backblaze:
- free egress to fastly (else 3x what you store in the account per month)
- free requests
- per account 500 requests per second limit (https://www.backblaze.com/docs/cloud-storage-rate-limits)
- 1 AZ (SLA 99.9): $0.00695/GB/month / $0.00746/GiB/month
- durability 11 nines
- etag is the md5sum

Hetzner:
- egress 1 € / TB (first TB included)
- free requests
- no SLA
- 1 AZ: 6,26 € (excl. VAT/TB/month) (1TB increments)
- no durability claim
- doesn't support x-amz-checksum-sha256

## Headers in S3 providers responses

```
$ curl -I https://3f2bb812-6963-4113-9dfc-7c7a1fd2eec3.s3.us-east-005.backblazeb2.com/releases/25.12.6/targets/apm821xx/nand/llvm-bpf-21.1.6.Linux-x86_64.tar.zst -H 'x-amz-checksum-mode: ENABLED' -s | sort
Accept-Ranges: bytes
Cache-Control: public, max-age=31536000, immutable
Content-Length: 51187706
Content-Type: application/zstd
Date: Thu, 24 Dec 2026 02:15:42 GMT
ETag: "3c5900db341ca041776270e469d49c96"
Last-Modified: Wed, 23 Dec 2026 14:48:25 GMT
Strict-Transport-Security: max-age=63072000
x-amz-checksum-sha256: PwcWTIPSllvIaFu7Hx79pFOenIbkJ3n1KAhlWwOd9XQ=
x-amz-checksum-type: FULL_OBJECT
x-amz-id-2: aMf1k9zGPNHpimzXCYThkRTH0NeA5vGbL
x-amz-meta-mtime: 1792287656
x-amz-request-id: 8954e5ab638555d2
x-amz-server-side-encryption: AES256
x-amz-version-id: 4_zc11df1e48bb59a5da125091f_f11318b03c48ebb43_d20261223_m144825_c005_v0501022_t0009_u01798037305713
```

```
$ curl -I https://test-openwrt-test.s3.gra.io.cloud.ovh.net/releases/25.12.6/targets/apm821xx/nand/llvm-bpf-21.1.6.Linux-x86_64.tar.zst -H 'x-amz-checksum-mode: ENABLED' -s | sort
Accept-Ranges: bytes
Cache-Control: public, max-age=31536000, immutable
Content-Length: 51187706
Content-Type: application/zstd
Date: Thu, 24 Dec 2026 02:15:56 GMT
ETag: "3c5900db341ca041776270e469d49c96"
Last-Modified: Mon, 14 Dec 2026 03:46:30 GMT
x-amz-checksum-sha256: PwcWTIPSllvIaFu7Hx79pFOenIbkJ3n1KAhlWwOd9XQ=
x-amz-checksum-type: FULL_OBJECT
x-amz-id-2: txdca1960b29f646cc9b608-006b2c805b
x-amz-meta-mtime: 1792287656
x-amz-request-id: txdca1960b29f646cc9b608-006b2c805b
x-amz-version-id: 1797219987.805878
```

For both Backblaze and OVH, for normal (non multipart) upload,
the ETag is set to the md5sum of the file, so it is identical.

To get the `x-amz-checksum-*` headers in the responses we need
to send `x-amz-checksum-mode: ENABLED` in the requests.

In fastly config we can remove:
- `x-amz-id-2`
- `x-amz-request-id`
- `x-amz-server-side-encryption`
- `x-amz-version-id`
and we can rewrite `Last-Modified` using `x-amz-meta-mtime`.
