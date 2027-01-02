# Amazon S3

AWS S3 and S3-compatible object storage, including Cloudflare R2 and MinIO.

## At a glance

- **Category** — Object storage
- **Query language** — Object browser (no query language)
- **URI scheme** — `s3`

AWS S3 and S3-compatible object-storage driver for DBFlux, built on the [`aws-sdk-s3`](https://crates.io/crates/aws-sdk-s3) SDK. Gated behind the `s3` feature flag.

## Features

- Object-storage driver classified as `DatabaseCategory::ObjectStorage`, connecting to AWS S3 and to S3-compatible endpoints (Cloudflare R2, MinIO) via either an AWS profile/SSO `AuthProfileRef` or static access-key credentials (mutually exclusive: a connection with both a profile and an Access Key ID is rejected on save and on connect), with endpoint override and path-style addressing.
- The endpoint override may include a path, as Supabase Storage needs: `https://<project-ref>.storage.supabase.co/storage/v1/s3` with the project's region, an S3 access key from the project's Storage settings and **Force Path-Style Addressing** on. Those access keys bypass Row Level Security, and Supabase Storage has no versioning or public-access blocking through this API.
- Bucket browsing: a dedicated buckets table (name, region, object count, size, versioning, created) with search, refresh, and bucket creation; the sidebar lists buckets flat, one level deep, through the driver-declared `buckets` root section, and an empty bucket can be deleted from its sidebar context menu (confirmed and audited, since the action is classified `AdminDestructive`). The selected bucket's details strip also shows its default encryption (SSE-S3, SSE-KMS, or None) and its public-access blocking (Blocked, Partial, or Open) when the endpoint reports them.
- Paginated per-level object navigation by default (AWS-console style, using the driver-returned continuation token), with an optional tree-mode toggle for non-paginated full expansion.
- Split tree/preview layout in the object browser: object rows show key, size, storage class, and last-modified; directory rows show child object counts.
- Preview matrix: images render natively via `img()`; text-like objects (txt, md, json, csv, log, ...) open in an inline editable buffer with a dirty badge, Ctrl+S save-back (`put_object`), Discard, and an unsaved-edits confirmation on navigate-away; PDF and other binary objects fall back to metadata plus download/open-externally, with no in-app PDF rendering.
- `.csv` and `.tsv` objects also open from Open in editor as a table, whatever their size: the object is read by byte range a page at a time, and a save rewrites only the records that changed. See [CSV and TSV Files](../../docs/CSV_FILES.md).
- Full object metadata (key, size, content-type, last modified, ETag, storage class, encryption, versions where available), with storage-class styling distinguishing STANDARD/STANDARD_IA/GLACIER and archived objects degrading to metadata-only (no body fetch attempted).
- Configurable preview size limit, checked via a HEAD request before any object body is fetched.
- CRUD: single-object delete, recursive prefix/bucket delete (type-to-confirm danger modal, batched `DeleteObjects` up to 1000 keys/request), folder creation (zero-byte prefix marker), bucket creation (name validation, region, versioning/block-public-access/object-lock, default encryption with graceful degradation on unsupported endpoints), simple streaming upload (`put_object`/`ByteStream`, no multipart), and object rename (copy-then-delete, bound to `r`, never `F2`).
- Presigned URLs: GET/PUT method choice, 15-minute/1-hour/12-hour/7-day expiry, copy-URL action, and warning text naming the expiry and signing identity.
- Every CRUD/mutation operation (upload, delete, recursive delete, folder/bucket create, bucket delete, save-back edit, rename, presign) is audited under the object-storage `EventCategory` (the sidebar's Delete bucket action is audited under the governance category, like every root section action), with credentials and presigned URLs never logged or persisted.
- Permission and not-found errors (`AccessDenied`, `NoSuchBucket`, `NoSuchKey`) are formatted with the affected bucket/key named in the message, not just AWS's generic error text.
- Client identity: every request carries `dbflux-<version>` as the AWS SDK app name, visible in CloudTrail's `userAgent` field.
- Bounded byte-range reads (`get_object_range`): a half-open range is fetched with a ranged `GetObject` request instead of the whole object, and a range that starts at or past the end of the object (`InvalidRange`, HTTP 416) returns an empty result.
- Daemon mode (`dbflux-server`): the driver advertises `PROVIDED_STREAM`, so a proxy gives it a stream (an SSH tunnel is not available to this driver there) to the real service host and no local listener is opened. A server in strict egress mode, the default, accepts only TLS verified against that host name. See `docs/HEADLESS_SERVER.md` § AWS drivers.

## Limitations

- An imported connection keeps a named profile or a custom endpoint only if you allow it in the import preview, because requests to that endpoint are signed with AWS credentials.
- A profile and static access keys are mutually exclusive. Connections saved before this rule with both set fail to connect until one of them is cleared.
- No multipart upload and no dedicated Transfers panel — uploads always go through a single streaming `put_object` call, regardless of file size.
- No embedded PDF viewer; PDF and other non-image/text objects only offer metadata, download, and open-externally.
- No lifecycle rule or ACL management, and no S3 Select.
- Rename is copy-then-delete with no rollback: if the delete after a successful copy fails, both the source and destination keys are left in place and the user must retry the delete manually.
- `delete_bucket` only succeeds on an empty bucket. The buckets table rejects a non-empty bucket client-side with a message pointing at the recursive prefix/bucket delete flow instead; the sidebar's Delete bucket action relies on S3 rejecting it and reports that error.
- Preview and metadata display are HEAD-gated: an object's size and storage class are always fetched via `head_object` before any body preview is attempted.
- MinIO-backed live integration tests require Docker and run with `cargo nextest run -p dbflux_driver_s3 --run-ignored all`.
- Encryption and public access are read with `GetBucketEncryption` and `GetPublicAccessBlock` and are hidden from the details strip when the call is denied (`AccessDenied`) or unsupported (for example on some MinIO or R2 builds). A bucket without a public-access block configuration also shows no value. Public access reflects the bucket-level block settings only; account-level blocks, bucket policies, and ACLs are not evaluated.
- No write-privilege probe: `Connection::probe_write_privilege` intentionally stays at the trait default (`WritePrivilege::Unknown`), since a reliable check would need `iam:SimulatePrincipalPolicy`, a permission the connecting role typically lacks.
- On a headless server in strict egress mode (`egress_tls = "true"`) an endpoint override must be an `https://` URL with a DNS host name (no IP address, `localhost` or user information); an `AWS_ENDPOINT_URL*` variable or an `endpoint_url`/`services` entry in the `~/.aws` profile in use is refused; `credential_process` is refused; and the EC2 instance metadata and ECS container credential endpoints are unavailable because they are plain http. A private certificate authority is trusted only when the daemon's `egress_ca_file` names it. In relaxed egress mode the override itself may also use `http://`, an IP address or `localhost`, but never a link-local address; the refusals of endpoint variables, `~/.aws` endpoints and `credential_process` stay.
