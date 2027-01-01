# Driver RPC Protocol Specification

This document defines how DBFlux discovers, launches, and talks to RPC services over local IPC.

DBFlux now activates three runtime service families:

- `RpcServiceKind::Driver` -> runtime database drivers
- `RpcServiceKind::AuthProvider` -> runtime auth-provider registries in the app and MCP server
- `RpcServiceKind::SecretProvider` -> runtime secret providers in every connection's value resolver; see [Secret Provider RPC Protocol](SECRET_PROVIDER_RPC_PROTOCOL.md)

## Source of truth

For active driver services, **the service is the source of truth** for:

- driver kind (`DbKind`)
- driver metadata (`DriverMetadataDto`: name, icon, category, capabilities, query language, etc.)
- connection form definition (`DriverFormDefDto`)

DBFlux stores launch configuration in its SQLite-backed services config. RPC services are created and edited from **Settings → RPC Services**.

## Integration model

At app startup, DBFlux loads configured RPC services from `~/.local/share/dbflux/dbflux.db`, then for each service:

1. discovers the persisted service descriptor, including `RpcServiceKind`
2. branches by `kind`
3. ensures the service is running (starts it if needed)
4. performs the family-specific `Hello` handshake
5. reads runtime metadata from the service
6. registers the adapted runtime service in the appropriate in-memory registry

If any step fails, that service is skipped without aborting startup. Driver failures do not break auth providers, and auth-provider failures do not break drivers.

Important behavior:

- Service configuration is read at startup. Restart DBFlux after changing RPC service settings.
- `socket_id` is used as-is (it is not rewritten by DBFlux).
- Internal registry key is `rpc:<socket_id>`.

## Transport

DBFlux uses local sockets via `interprocess`:

- **Linux**: abstract namespace Unix sockets (`\0name`)
- **macOS**: Unix sockets in `/tmp/`
- **Windows**: named pipes (`\\.\pipe\...`)

Messages are framed as:

- 4-byte little-endian length (`u32`)
- postcard payload

Maximum message size: `16 MiB`. From driver RPC v1.14 a larger driver response is sent in fragments (see **Larger responses** below).

Socket cleanup is automatic on process exit/drop (provided by `interprocess`).

### Who may own a service socket

Socket names are predictable and, on Linux, have no file permissions, so another local user could bind one first. On Linux and macOS, before DBFlux writes anything (including the auth token), it asks the kernel which user owns the process listening on the socket. If that is not the user DBFlux runs as, or the question cannot be answered, DBFlux closes the connection with an error. This applies to driver, auth-provider, secret-provider and app-control connections.

- Run an externally started service as the same user as DBFlux. A service running as `root` or as a service account is refused.
- A socket activated by the system service manager is owned by `root` and is refused; use a user unit.
- On Linux, a service whose process is not visible from DBFlux's PID namespace (for example DBFlux runs in a container and the service does not), or whose user is not mapped in its user namespace, cannot be identified and is refused.
- Windows named pipes are not checked.

## Runtime configuration

Primary storage: `~/.local/share/dbflux/dbflux.db` (`cfg_services`, `cfg_service_args`, `cfg_service_env`)

Settings UI: **Settings → RPC Services**

Notes:

- `socket_id` is required.
- `kind` supports `driver` and `auth_provider`.
- `command` is optional.
  - If `command` is omitted and `args` is empty, DBFlux expects the service to already be running.
  - For `driver`, if `command` is omitted and `args` is non-empty, DBFlux launches `dbflux-driver-host`.
  - For `auth_provider`, managed launch requires an explicit `command`; DBFlux does not assume a default host binary.
- `args`, `env`, and `startup_timeout_ms` are optional.
- DBFlux derives an internal driver registry key as `rpc:<socket_id>`.
- Only `driver` services are registered as database drivers.
- `auth_provider` services are registered only in auth-provider registries and never receive a `rpc:<socket_id>` driver identity.

## Handshake contract

DBFlux connects and sends `Hello` first.

The active driver RPC API family is `driver_rpc`. In the current dedicated driver RPC transport, that family is implicit in the protocol itself rather than transmitted on the wire during `Hello`. Compatibility is enforced by the driver RPC endpoint plus the selected protocol major version; minor versions are negotiated deterministically within that major line. Minor versions up to v1.7 are additive; v1.8 is a wire-format fix that changes how some existing payloads are encoded, and every shape that decoded before is byte-identical (see **Wire-format fix** below). v1.9 is additive again. v1.10 is additive too: it appends two request variants and leaves every v1.9 payload byte-identical (see **Cell SQL expressions** below). v1.11 is additive: it appends one request variant and one response variant for object storage (see **Object storage** below). v1.12 is additive: it appends variants to those two enums for object content (see **Object content** below). v1.13 is additive: it appends one request variant and one response variant for secret stores (see **Secret stores** below). v1.14 is additive: it appends one response variant for responses larger than a frame (see **Larger responses** below).

Client request:

```rust
DriverRequestBody::Hello(DriverHelloRequest {
    client_name: "dbflux_driver_ipc".to_string(),
    client_version: "<version>".to_string(),
    supported_versions: vec![
        ProtocolVersion::new(1, 0),
        ProtocolVersion::new(1, 1),
        ProtocolVersion::new(1, 2),
        ProtocolVersion::new(1, 3),
        ProtocolVersion::new(1, 4),
        ProtocolVersion::new(1, 5),
        ProtocolVersion::new(1, 6),
        ProtocolVersion::new(1, 7),
        ProtocolVersion::new(1, 8),
        ProtocolVersion::new(1, 9),
        ProtocolVersion::new(1, 10),
        ProtocolVersion::new(1, 11),
    ],
    requested_capabilities: vec![
        DriverCapability::Cancellation,
        DriverCapability::ChunkedResults,
        DriverCapability::SchemaIntrospection,
        DriverCapability::MultiDatabase,
    ],
})
```

Server response must include:

- `selected_version`
- `capabilities`
- `driver_kind`
- `driver_metadata`
- `form_definition`

Example:

```rust
DriverResponseBody::Hello(DriverHelloResponse {
    server_name: "my-driver".to_string(),
    server_version: "1.0.0".to_string(),
    selected_version: DRIVER_RPC_VERSION,
    capabilities: vec![DriverCapability::SchemaIntrospection],
    driver_kind: DbKind::SQLite,
    driver_metadata: DriverMetadataDto {
        id: "my-driver".to_string(),
        display_name: "My Driver".to_string(),
        description: "External RPC driver".to_string(),
        category: DatabaseCategory::Relational,
        query_language: QueryLanguageDto::Sql,
        capabilities: DriverCapabilities::RELATIONAL_BASE.bits(),
        default_port: None,
        uri_scheme: "mydriver".to_string(),
        icon: Icon::Database,
    },
    form_definition: DriverFormDefDto {
        tabs: vec![
            // ...
        ],
    },
})
```

If multiple compatible minors overlap, the host must select the highest mutual minor version.

If no compatible version exists, return `DriverRpcErrorCode::VersionMismatch`.

After `Hello`, every request and response envelope must use the negotiated `selected_version`. A peer that receives a different post-handshake envelope version must reject it as a version mismatch.

Current validation boundary:

- DBFlux persists per-service API family/version metadata for discovery and future runtime seams.
- The live driver handshake currently validates negotiated protocol versions, but it does not transmit or separately re-validate the API family string on the wire because the driver RPC transport is already family-specific.

### Audit emission from drivers (v1.2+)

A driver that advertises `DriverCapability::AuditEmit` (driver RPC ≥ 1.2) may write to the host audit log by sending `EmitAuditEvent` intermediate frames (`done=false`) during any request/response cycle. The host sanitizes every event before persisting it to `aud_audit_events`.

Allowed categories: `Connection`, `Query`, `System`. All other categories are silently dropped.

The host overrides identity fields (`actor_type` → `ExternalDriver`, `actor_id`, `source_id`, `driver_id`, `correlation_id`) and the connection context from `AppState`, and truncates `details_json` to the configured limit. Rate limiting is shared with auth providers: 100 events per 60 seconds per `socket_id`; overflow events are dropped without erroring the session. Peers that negotiate below v1.2 or omit the capability remain silent. See [Audit § external audit emission](AUDIT.md) for the full sanitization contract.

### Key-value read size gate (v1.3+)

`KeyGetRequest` carries `max_value_bytes: Option<u64>`, an optional upper bound on the value bytes a `KvGetKey` call may transfer. `None` means unbounded, which is also what a peer negotiating below v1.3 gets: the field is additive and defaults to `None` when absent from the wire payload, so older drivers and hosts keep fetching the full value.

`KeyGetResult` carries `load_state: KeyLoadState`, reporting whether `value` is the complete payload:

- `Loaded` — the full value was fetched. Default when the field is absent from the wire payload.
- `Truncated { returned_bytes, total_bytes }` — only part of the value was fetched (for example a driver-side item cap on a collection type); `total_bytes` is the full size when the driver knows it.
- `TooLarge { size_bytes, limit_bytes }` — the value was not fetched because it exceeds `max_value_bytes`; `value` is empty.

Both fields are plain, `#[serde(default)]` struct fields on existing request/response types, not a new capability flag: no `Hello` negotiation gates them, and a driver ignoring `max_value_bytes` simply always returns `Loaded`.

### Bulk schema columns (v1.4+)

`SchemaColumns { database, schema }` fetches the columns of every relation in a schema in a single call and answers `SchemaColumns { columns: Vec<SchemaColumnInfo> }`, where each entry carries its `table_name` next to the usual `ColumnInfo`. The host dispatches the request to the connection's `schema_columns` seam, exactly like `SchemaIndexes` and `SchemaForeignKeys`.

Unlike the v1.3 fields above, this operation is not additive on the wire: frames are encoded with postcard, which tags enum variants with a varint discriminant index, never a name. `SchemaColumns` is therefore appended after the last v1.3 variant of both the request and the response enum; inserting it mid-enum would shift every later variant's index, so a peer that negotiated v1.3 would decode the shifted variants as the wrong ones and leave the rest of the frame undecoded, desynchronising the stream. The client also gates locally: `IpcConnection::schema_columns` inspects the version selected during `Hello` and returns `DbError::NotSupported` without sending anything when the negotiated minor is below 1.4, so an older host never receives the new variant at all. Consumers treat that error the same as the trait's own `NotSupported` default and fall back to per-table `table_details` loads.

### Key count (v1.5+)

`KvKeyCount { keyspace }` asks for the number of keys in a keyspace (`None` means the session's current one) and answers `KvKeyCountResult { count }`. The host dispatches the request to the connection's `KeyValueApi::key_count` seam; a driver that does not implement it answers with the trait's `NotSupported` default, which reaches the client as `UnsupportedMethod`.

Both variants are appended after the last v1.4 variant of their enum, for the wire-index reason described above. The client gates locally in the same way: `IpcConnection::key_count` returns `DbError::NotSupported` without sending anything when the negotiated minor is below 1.5. The key browser treats that error as "no total" and shows only the page count.

### Request row limit (v1.6+)

`Execute` and `ExecuteWithHandle` may carry `QueryRequestDto::limit`, the editor row limit. A host answers them with `ExecuteResultWithTruncation { result, rows_truncated }` and `ExecuteWithHandleResultWithTruncation { handle_id, result, rows_truncated }` instead of `ExecuteResult` and `ExecuteWithHandleResult`, because `QueryResultDto` has no room for the flag. `rows_truncated` is `true` only when the driver dropped rows to honour the limit.

Both response variants are appended after `KvKeyCountResult`, for the wire-index reason described above. A host sends them for execute calls only on sessions that negotiated v1.6 exactly; v1.7 replaces them with the result-set responses below, and older sessions keep the v1.5 responses. See **Protected execution** below for which requests carry a limit.

### Result sets (v1.7+)

A statement batch or a stored procedure can return several result sets, and each of them can omit rows on its own. From v1.7 a host answers with every result set instead of only the first one:

| Request | v1.7 response |
| --- | --- |
| `Execute` | `ExecuteResultSets { results }` |
| `ExecuteWithHandle` | `ExecuteWithHandleResultSets { handle_id, results }` |
| `BrowseTable`, `BrowseCollection`, `Explain`, `DescribeTable` | `BrowseResultSets { results }` |

`results` is a `QueryResultSetsDto { primary, additional }`. Each entry is a `ResultSetDto { result, rows_truncated }`: `primary` is the first result set and `additional` holds the rest in the order the driver returned them. `rows_truncated` is `true` only when the driver dropped rows from that result set, so a driver that never caps rows always sends `false`.

The three variants are appended after `ExecuteWithHandleResultWithTruncation`, for the wire-index reason described above. A host sends them only on sessions that negotiated v1.7 or newer. A v1.6 session keeps `ExecuteResultWithTruncation`, `ExecuteWithHandleResultWithTruncation` and `BrowseResult`, and an older session keeps the v1.5 responses; on those sessions only the primary result set crosses the wire. The client accepts every variant whatever the negotiated version, so a host never needs to know which client build it talks to.

### Wire-format fix (v1.8)

v1.8 adds no request or response variant. It changes how some existing payloads are encoded, so that every payload the protocol defines can be decoded with postcard:

| Payload | v1.8 encoding |
| --- | --- |
| JSON documents: the `filter`, `projection` and `sort` of `BrowseCollection` (`CollectionBrowseRequestDto`), the `filter` of `CountCollection` (`CollectionCountRequestDto`), the filter and update of `UpdateDocument` (`DocumentUpdateDto`), the documents of `InsertDocument` (`DocumentInsertDto`), the filter of `DeleteDocument` (`DocumentDeleteDto`), and the `metadata_extra` values of `CrudResult` (`CrudResultDto`) | JSON text: a postcard string holding the serialized JSON, parsed back at the protocol boundary |
| Optional and list fields that used to carry `skip_serializing_if`, such as `semantic_filter` and `columns` on browse and count requests, `enum_values` on `ColumnInfo`, `metadata_extra` on `CrudResult`, `type_name` on `ColumnAssignment`, `source` on `ExecutionContext` and `icon` on `FormSection` | always encoded, as `None` or an empty list when unset |
| `IndexData` | externally tagged: the variant index, then the list of indexes |

A raw `serde_json::Value` could be written but never read back, because it deserializes only through `deserialize_any`, which postcard does not support. A skipped field shortened the frame while the decoder still read it, so every later field shifted. An internally tagged `IndexData` could not be encoded at all, so `TableDetails` and `GenerateCode` failed for any table with indexes.

The encoding is not gated by the negotiated version. A shape that decoded before v1.8 is byte-identical in v1.8; only shapes that no peer could decode change their bytes, so peers on older minors keep working.

### Root sections (v1.9+)

A driver can declare sections shown at the root of its connection in the sidebar, such as S3 buckets. The payloads are the `dbflux_core` root section types, carried as they are:

| Request | Response |
| --- | --- |
| `RootSections` | `RootSections { sections }`, a `Vec<RootSectionDef>` in display order |
| `RootSectionItems { section_id, page_token }` | `RootSectionPage { page }`; `page_token` is `None` for the first page and the previous page's `next_page_token` afterwards |
| `ExecuteRootSectionAction { section_id, item_id, action_id }` | `RootSectionActionDone` |

The host dispatches the three requests to the connection's `Connection::root_section_source`. A driver without a source answers `UnsupportedMethod` (`Driver does not declare root sections`), and a driver error answers as any other `Error`. A host refuses the requests on a session that negotiated an older minor with `VersionMismatch` (`root section requests require driver RPC protocol 1.9 or newer`), without calling the driver.

The six variants are appended after the last v1.8 variant of their enum, for the wire-index reason described above. The client exposes root sections only when the session negotiated v1.9 or newer and the driver metadata declares `DriverCapabilities::ROOT_SECTIONS`; otherwise `IpcConnection` clears that capability and sends nothing. `IpcConnection` fetches the declaration once per connection and caches it; a failed fetch is returned as an error and not cached, so the host shows it with a retry row and asks again from there. A section id must not contain `|`; the host rejects and reports such a declaration. The host hides a section whose presentation opens an object-store document on a connection without `object_store_api`. `IpcConnection` has one only on a session that negotiated v1.11 or newer with a driver that declares `DriverCapabilities::OBJECT_STORAGE` (see **Object storage** below), and both presentations shipped so far (`ObjectContainerTable` and `ObjectBrowser`) are of that kind. Every `RootSectionAction` carries its `ExecutionClassification`, so the host confirms and audits actions the same way for external drivers as for built-in ones.

### Cell SQL expressions (v1.10)

v1.10 adds two request variants, `InsertRowV2 { insert }` and `UpdateRowV2 { patch }`, appended after the last v1.9 variant of the request enum for the wire-index reason described above. They carry `RowInsert` and `RowPatch` with one extra list each, appended after the last field: `column_expressions` and `change_expressions`, a `Vec<Option<String>>` parallel to the columns. A non-empty entry is a SQL expression the driver writes verbatim in place of the value literal (`gen_random_uuid()`, `now()`), and the value sent for that column is `Null`. A literal is never promoted to an expression: only an entry in this list is one, so text such as `now()` stays a quoted string.

`InsertRow` and `UpdateRow` keep their exact v1.9 wire shape and have no room for an expression: the encoder refuses to serialize one rather than drop it, because postcard ignores trailing bytes and an older peer would otherwise run the write with the column set to `Null`. The client therefore sends the old variants for every write without an expression, so v1.9 peers keep working in both directions. A write with an expression is sent as `InsertRowV2` or `UpdateRowV2` only on a session that negotiated v1.10 or newer; on an older session `IpcConnection` returns `NotSupported` (`the negotiated driver RPC protocol does not support SQL expressions in row writes`) without sending a frame. A driver host serves both the old and the V2 variants. A driver that is not SQL-based never builds the statement and rejects row inserts and updates as it already does. The MCP tools never produce an expression, because tool input is converted to values only.

### Object storage (v1.11+)

`DriverRequestBody::ObjectStore` and `DriverResponseBody::ObjectStore` carry the calls of `ObjectStoreConnection`. Each is the last variant of its enum, and new object calls are appended to the inner enums.

| Request | Response |
| --- | --- |
| `ListBuckets` | `Buckets { buckets }` |
| `BucketDetails { bucket }` | `BucketDetails { details }` |
| `EstimateBucketSize { bucket, object_cap }` | `SizeEstimate { estimate }` |
| `List { bucket, prefix, continuation_token }` | `Page { page }` |
| `Head { bucket, key }` | `Metadata { metadata }` |
| `Versions { bucket, key }` | `Versions { versions }` |
| `Copy { bucket, source_key, target_key }`, `CreateEmpty { bucket, key, content_type }`, `Delete { bucket, key }`, `DeleteBucket { bucket }` | `Done` |
| `DeletePrefix { bucket, prefix }` | `PrefixDeleted { outcome }` |
| `Presign { bucket, key, method, expiry_secs }` | `Presigned { url }` |
| `CreateBucket { bucket, options }` | `BucketCreated { outcome }` |

No request names a file. Content travels only in the v1.12 requests below; a `put_object` with no content, what creating a folder sends, travels as `CreateEmpty`, which v1.11 serves too.

Replies are bounded: `List` answers one page and its continuation token; `Buckets` and `Versions` hold at most 10,000 entries and fail beyond that instead of being cut; a size estimate walks at most 100,000 objects and says when it was truncated; `DeletePrefix` removes every object under the prefix, but not their older versions in a versioned bucket, and answers a count; an object that could not be removed makes it an error. A presigned URL grants access to whoever holds it and must not be logged.

A driver without `object_store_api` answers `UnsupportedMethod` (`Driver does not support object storage`). A host refuses the request on a session that negotiated an older minor with `VersionMismatch` (`object storage requests require driver RPC protocol 1.11 or newer`). The client offers the object store only on v1.11 or newer to a driver that declares `OBJECT_STORAGE`; otherwise `IpcConnection` clears that capability.

### Object content (v1.12+)

v1.12 reads and writes objects in chunks, appended to the inner `ObjectStore` enums.

| Request | Response |
| --- | --- |
| `ReadBegin { bucket, key, range }` | `ReadStarted { transfer_id, size, data }`, `Preparing { transfer_id, size }` |
| `ReadChunk { transfer_id, offset }` | `ReadData { data }`, `Preparing { transfer_id, size }` |
| `WriteBegin { bucket, key, content_type, size }` | `WriteStarted { transfer_id }` |
| `WriteChunk { transfer_id, offset, data }` | `Done` |
| `WriteCommit { transfer_id }` | `Done`, `Committing` |
| `EndTransfer { transfer_id }` | `Done` |
| `RangeReads` | `RangeReads { supported }` |

Content is raw bytes on the driver socket and base64 where the messages are JSON. A request or response carries at most 2 MiB of it.

**Reading.** `range` is a half-open byte range, or none for the whole object, and is clamped to the object. `size` is the length of what is being read and `data` its first chunk; with no `transfer_id` that is all of it. Ask `ReadChunk` from the offset received until `size` bytes arrived. All chunks belong to one version of the object: when it changes in the middle, the read fails and nothing is mixed. A server whose store cannot read ranges, or reports neither an ETag nor a date for the version it read, copies the whole object to a temporary file first and answers `Preparing` until the copy is ready.

**Writing.** `WriteBegin` announces the size. Chunks arrive in order and wait in a temporary file on the serving side; nothing reaches the store before `WriteCommit`, which hands the whole file to `upload_object`. Send `WriteCommit` again while the answer is `Committing`. A commit under way cannot be given up.

**One write per key.** While the store is being written, `WriteBegin` and `WriteCommit` for the same bucket and key are refused, saying that an earlier change is still finishing, and so are `Copy` from or to it, `CreateEmpty`, `Delete` and a `DeletePrefix` that covers it. A commit whose answer is lost may have stored the object. The other way round, a `Copy`, `CreateEmpty`, `Delete` or `DeletePrefix` holds its keys until the store has answered: `WriteBegin`, `WriteCommit` and another change that writes one of them are refused meanwhile. Deletions do not refuse each other, nor do two copies of one source.

**Cleanup.** A failed step ends the transfer. So do `EndTransfer`, closing the session, losing the connection, stopping the server and 10 minutes without a request. An ended write stores nothing and its temporary file is removed.

**Limits.** An object written, or copied for reading, is at most 5 GiB, what one S3 `PutObject` accepts. A session may have 8 transfers and 5 GiB of temporary files under way, and the server 64 and 10 GiB. A ranged read holds no file and has no size limit.

A host refuses these requests on a session that negotiated an older minor with `VersionMismatch` (`object content requests require driver RPC protocol 1.12 or newer`). On such a session `IpcConnection` returns `NotSupported` for content without sending a frame. `IpcConnection` sends `RangeReads` once when the session opens, and reads and writes local files itself: no path is sent.

### Secret stores (v1.13+)

`DriverRequestBody::SecretStore` and `DriverResponseBody::SecretStore` carry the calls of `SecretStoreSource`. Each is the last variant of its enum, and new calls are appended to the inner enums.

| Request | Response |
| --- | --- |
| `OpenInRegion { region }` | `SessionOpened` |
| `Stores` | `Stores { stores, region }` |
| `Regions` | `Regions { regions }` |
| `List { store_id, request }` | `Page { page }` |
| `Describe { store_id, name }` | `Details { details }` |
| `Versions { store_id, name }` | `Versions { versions }` |
| `GetValue { store_id, name, version }` | `Value { version, payload }` |
| `PutValue { store_id, name, payload, stage }` | `Written { version }` |
| `Create { store_id, request }` | `Created { created }` |
| `RollBack { store_id, request }` | `RolledBack { rollback }` |
| `Delete { store_id, request }` | `Deleted { deletion }` |
| `Restore { store_id, name }`, `UpdateTags { store_id, update }` | `Done` |
| `RotateNow { store_id, name }` | `RotationStarted { start }` |
| `UpdateRotation { store_id, update }` | `RotationChanged { change }` |
| `UpdateDescription { store_id, update }` | `DescriptionChanged { change }` |

Dispatched store operations report failures as `Failed { failure, refused }`: `failure` holds the kind of the error, its message and whether it may be retried, and `refused` says a rule turned it down before the store was called. On a linked-machine channel, a dispatched operation whose tunnel dies during the request, opening a session in a region, and machine policy refusals can instead return outer operator errors such as `connect_failed`, `invalid_request` or `read_only`.

**Values.** A value travels only in `GetValue`'s answer and in `PutValue` and `Create`, as `Text` (a plain string) or `Binary` (raw bytes on the driver socket, base64 where the messages are JSON). Both sides hold it in types that are redacted from `Debug` and wiped on drop. A request or answer carries at most 1 MiB of value. Errors are scrubbed of payloads, descriptions and tag values, not of everything the request sent.

**Bounds.** A listing holds at most 10,000 entries and sub-paths, a version list 10,000 versions and a region list 1,000, and fails beyond that instead of being cut.

**Region.** `OpenInRegion` is sent instead of `OpenSession` by a client of a server that holds the profile. The server moves the session's copy of the profile to the region and keeps everything else; the saved profile does not change. The region must be a region name that starts with a lowercase letter and stays in the saved profile's partition (lowercase letters, digits and hyphens, at most 32). An external driver host does not serve it.

A host refuses these requests on a session that negotiated an older minor with `VersionMismatch` (`secret store requests require driver RPC protocol 1.13 or newer`). On such a session `IpcConnection` clears `SECRET_STORE` and `REGION_SWITCH` and sends nothing. `IpcConnection` sends `Stores` once when the session opens if the session negotiated driver RPC protocol 1.13 or newer and the driver declares `SECRET_STORE`; otherwise it sends none.

### Larger responses (v1.14+)

A driver response that encodes to more than 16 MiB, usually a large result set, is sent as several `DriverResponseBody::ResponseFragment { data }` frames instead of one. It is the last variant of `DriverResponseBody`.

- **Sending.** Encode the complete response envelope once, cut the bytes into fragments, and send them in order with the same `request_id`. `done` is `false` on every fragment except the last. `dbflux_ipc::send_driver_response` does this with fragments of 8 MiB and sends a response that fits one frame unchanged.
- **Receiving.** Join the `data` of the fragments and decode the original envelope from it. `dbflux_ipc::ResponseAssembly` does this.
- **Bounds.** A fragmented response adds up to at most 1 GiB. Requests are never fragmented. The connection to a linked machine does not fragment either: it answers `response_too_large` (see [Headless server](HEADLESS_SERVER.md)).

`send_driver_response` answers a response that cannot be sent, because the session negotiated an older minor or the response passes 1 GiB, with a `Transport` error that gives its size and the limit. The connection and its sessions stay open.

## Auth-provider RPC contract

The active auth-provider RPC API family is `auth_provider_rpc` at `1.3`.

DBFlux uses persisted `api_family` / `api_major` metadata as a startup preflight. Compatible rows then negotiate the highest shared minor version during `Hello`.

Client request:

```rust
AuthProviderRequestBody::Hello(AuthProviderHelloRequest {
    client_name: "dbflux_ipc".to_string(),
    client_version: "<version>".to_string(),
    supported_versions: vec![
        ProtocolVersion::new(1, 3),
        ProtocolVersion::new(1, 2),
        ProtocolVersion::new(1, 1),
        ProtocolVersion::new(1, 0),
    ],
    auth_token: Some("<token>".to_string()),
})
```

Server response must include:

- `selected_version`
- `provider_id`
- `display_name`
- `form_definition`

The v1.2 `Hello` response additionally carries `secret_dependency_opt_in` (`bool`), declaring whether the provider opts in to receiving secret field values inside dependency maps for dynamic option lookups. When `false` (default), DBFlux strips secret values from dependency maps before forwarding `FetchDynamicOptions` requests.

The v1.3 `Hello` response additionally carries `audit_emit_opt_in` (`bool`). Set this to `true` to enable audit event emission (see below). Default is `false`.

Supported request / response flow:

| Request → Response | Purpose |
|---|---|
| `Hello` → `Hello` | protocol negotiation + provider identity |
| `ValidateSession` → `SessionState` | validate cached auth state |
| `Login` → `LoginUrlProgress?` + `LoginResult` | optional verification URL + terminal login result |
| `ResolveCredentials` → `Credentials` | resolve runtime credential fields |
| `FetchDynamicOptions` → `DynamicOptions` | resolve dynamic dropdown options for a `DynamicSelect` form field (v1.2+) |
| (any request) → `EmitAuditEvent` (intermediate) | audit event emission (v1.3+) |

Notes:

- `Login` may emit zero or one `LoginUrlProgress` event before `LoginResult`.
- If no progress event is sent, DBFlux treats the verification URL callback as `None`.
- `FetchDynamicOptions` is available only when the negotiated version is at least `1.2`. Providers that negotiate below v1.2 receive a permanent "not supported" outcome from the host without an IPC round-trip.
- `detect_importable_profiles`, profile write-back hooks, and provider-specific value-provider registration are intentionally out of scope for the RPC contract in this change.
- Auth-provider runtime failures surface through existing `DbError` handling and do not abort startup.

### Audit emission from auth providers (v1.3+)

Auth providers that negotiate v1.3+ and set `audit_emit_opt_in: true` may send `EmitAuditEvent` intermediate frames (`done=false`) during any request/response cycle. The host sanitizes and writes them to `aud_audit_events`.

Allowed category: `Connection` only. All other categories are silently dropped.

The `AuditEventEmitDto` payload follows the same structure as driver emit frames. The host overrides identity fields (`actor_type`, `actor_id`, `source_id`, `driver_id`, `correlation_id`). Rate limiting is shared with drivers: 100 events per 60 seconds per `socket_id`.

## Form contract

The connection form shown in DBFlux is built from `form_definition` returned in `Hello`.

- The service defines fields/tabs/sections.
- DBFlux validates required fields in UI.
- On connect/save, DBFlux sends collected values through `DbConfig::External.values` in `OpenSession` profile JSON.

If `form_definition.tabs` is empty, the connection form will show no driver-specific inputs.

A section whose `icon` is `Startup` declares that its fields run or load something when the connection opens. DBFlux drops them from an imported connection unless the user allows it, so put every such field there. A field of kind `AuthProfileRef` is treated the same way.

## Session lifecycle

1. `Hello`
2. `OpenSession`
3. request/response operations
4. `CloseSession`

`OpenSession` still returns `SessionOpened` with metadata. Keep this consistent with `Hello` metadata.

DBFlux sends the saved profile JSON to `OpenSession`. For external drivers, the profile config is:

```rust
DbConfig::External {
    kind: DbKind,
    values: HashMap<String, String>,
}
```

`values` contains the field values collected from your `form_definition`.

The service should parse `profile_json`, expect `DbConfig::External`, and validate required fields again server-side.

## Request/response overview

| Request → Response | Purpose |
|---|---|
| `Hello` → `Hello` | protocol negotiation + driver identity |
| `OpenSession` → `SessionOpened` | open connection/session |
| `CloseSession` → `SessionClosed` | close session |
| `Ping` → `Pong` | liveness |
| `Execute` → `ExecuteResult` (`ExecuteResultSets` from v1.7) | query execution |
| `Schema` → `Schema` | schema snapshot |
| `ListDatabases` → `Databases` | database list |
| `RootSections` → `RootSections`, `RootSectionItems` → `RootSectionPage`, `ExecuteRootSectionAction` → `RootSectionActionDone` (v1.9+) | sidebar root sections |
| `ObjectStore` → `ObjectStore` (v1.11+) | object storage |
| `SecretStore` → `SecretStore` (v1.13+) | secret stores |
| any → `ResponseFragment` (v1.14+) | a response larger than one frame |

The protocol also supports browse, CRUD, key-value, and code generation operations. See `crates/dbflux_ipc/src/driver_protocol.rs` for the full enum set.

**Protected execution:** on a session that negotiated v1.6 or newer, a driver whose metadata declares `DriverCapabilities::REQUEST_ROW_LIMIT` receives `QueryRequestDto::limit`. It must either enforce the limit while it collects rows, counting it once across all result sets, and set `rows_truncated` only when rows were dropped, or refuse the request before running anything. The host session refuses a limited request with `UnsupportedMethod` when the driver does not declare the capability. Below v1.6 the client never sends a limit: `IpcConnection` does not advertise `REQUEST_ROW_LIMIT` and rejects `Execute` and `ExecuteWithHandle` with `NotSupported` before sending the RPC when `QueryRequest.limit` is `Some(n)` (including `Some(0)`). On every version the client refuses a `statement_timeout` or read-only enforcement the same way, and the host refuses a `statement_timeout`. Below v1.7 only the primary result set crosses the wire, so additional result sets and their flags are dropped; from v1.7 every result set crosses with its own flag (see **Result sets** above). The client trusts the driver's declaration: a driver that declares `REQUEST_ROW_LIMIT` and ignores the limit returns uncapped rows marked as not truncated. Browse and CRUD operations are unaffected.

## Audit emission from drivers (v1.2+)

Drivers that negotiate protocol version v1.2 or higher may emit audit events back to the host as intermediate response frames (`done=false`). The host sanitizes, rate-limits, and writes them to `aud_audit_events`.

### Opting in

Include `DriverCapability::AuditEmit` in your `Hello` response `capabilities` list. Drivers that do not advertise this capability will have any `EmitAuditEvent` frames silently discarded by the host.

### Sending an audit frame

Emit a `DriverResponseEnvelope` with `done = false` and `body = DriverResponseBody::EmitAuditEvent(AuditEventEmitDto { .. })` at any point during a request before the terminal response:

```rust
DriverResponseEnvelope {
    protocol_version: negotiated_version,
    request_id: request.request_id,
    session_id: request.session_id,
    done: false,
    body: DriverResponseBody::EmitAuditEvent(AuditEventEmitDto {
        ts_ms: chrono::Utc::now().timestamp_millis(),
        level: EventSeverityDto::Info,
        category: EventCategoryDto::Connection,
        action: "session.open".to_string(),
        outcome: EventOutcomeDto::Success,
        summary: "Database session opened".to_string(),
        object_type: None,
        object_id: None,
        duration_ms: Some(42),
        error_code: None,
        error_message: None,
        details_json: None,
    }),
}
```

Then send the terminal response as usual.

### What the host supplies

The host always overrides these fields; do not include them in the DTO (they are intentionally absent from `AuditEventEmitDto`):

- `actor_type`, `actor_id`, `source_id`, `driver_id` — always set to `ExternalDriver` / `rpc:<socket_id>`
- `connection_id`, `database_name` — resolved from the active session context
- `correlation_id` — one per session, host-generated

### Allowed categories

Drivers may emit `Connection`, `Query`, and `System` events. All other categories are silently dropped.

### Rate limit

100 events per 60 seconds per `socket_id`. Excess frames are dropped and counted in `AuditService::external_audit_dropped_count()`.

## Error handling

Return structured errors through `DriverResponseBody::Error(DriverRpcError { ... })`.

Common codes:

- `InvalidRequest`
- `UnsupportedMethod`
- `VersionMismatch`
- `SessionNotFound`
- `Timeout`
- `Cancelled`
- `Transport`
- `Driver`
- `Internal`

Use `InvalidRequest` for malformed profiles/form values and `UnsupportedMethod` for methods intentionally not implemented. Auth-provider RPC uses the parallel `AuthProviderRpcErrorCode` set with the same operational meaning (`VersionMismatch`, `UnsupportedMethod`, `Timeout`, `Transport`, etc.).

## Process lifecycle and cleanup

When DBFlux starts a service process itself (via `command` or the supported default host command), that process is tracked as a managed host.

On DBFlux shutdown:

- all tracked managed hosts are killed (`kill + wait`)
- hosts started manually outside DBFlux are not tracked and are not killed

This guarantees DBFlux cleans up only the processes it owns.

If a managed host exits early or times out before the socket is ready, DBFlux reports the service id together with a bounded tail of recent stdout/stderr to aid troubleshooting.

## Minimal implementation checklist

Your service should:

1. bind socket via `interprocess`
2. handle `Hello` and return metadata/kind
3. return a form definition in `Hello`
4. handle `OpenSession`/`CloseSession`
5. implement at least one useful operation (`Execute`)
6. return `UnsupportedMethod` for non-implemented operations

Recommended:

7. validate `DbConfig::External.values` in `OpenSession`
8. return clear `InvalidRequest` errors for missing/invalid form values
9. keep `Hello` metadata and `SessionOpened` metadata consistent
10. stamp every post-`Hello` envelope with the negotiated version instead of assuming the latest constant

## Working example in this repository

Use:

- `examples/custom_driver/src/main.rs`
- `examples/custom_driver/README.md`
- `examples/custom_auth_provider/src/main.rs`
- `examples/custom_auth_provider/README.md`

Those examples are compatible with the current active driver-service integration model.

Quick test path:

1. add a new **Driver** service in **Settings → RPC Services**
2. point `command` to your built example binary
3. set `args` to `--socket <your-socket-id>`
4. restart DBFlux
5. create either a connection (driver example) or an auth profile (auth-provider example) through the UI forms exposed by the service

## References

- `crates/dbflux_ipc/src/driver_protocol.rs`
- `crates/dbflux_driver_ipc/src/transport.rs`
- `crates/dbflux_driver_host/src/main.rs`
- `crates/dbflux/src/app.rs`
- `crates/dbflux_driver_ipc/src/driver.rs`
- `docs/RPC_SERVICES_CONFIG.md`
