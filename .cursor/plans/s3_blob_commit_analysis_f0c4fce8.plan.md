---
name: S3 Blob Commit Analysis
overview: Analysis of the Stalwart email commit flow with S3-compatible storage (Backblaze B2), identifying critical issues in retry logic and error handling that can cause metadata-blob inconsistencies.
todos:
  - id: fix-429-retry
    content: Add HTTP 429 to the retry logic in S3Store::put_blob, get_blob, and delete_blob (crates/store/src/backend/s3/mod.rs)
    status: completed
  - id: fix-transport-retry
    content: Move transport error handling inside the retry loop instead of propagating immediately
    status: completed
  - id: optional-verify
    content: (Optional) Add blob existence verification in S3 before writing BlobOp::Commit to DB
    status: cancelled
isProject: false
---

# S3 Commit Flow Analysis and Backblaze B2 Issues

## Key Finding: S3 Retry Logic Does NOT Cover Backblaze B2 Errors

The central file is `[crates/store/src/backend/s3/mod.rs](crates/store/src/backend/s3/mod.rs)`. The `put_blob` implementation has two critical gaps:

```125:152:crates/store/src/backend/s3/mod.rs
    pub(crate) async fn put_blob(&self, key: &[u8], data: &[u8]) -> trc::Result<()> {
        let mut retries_left = self.max_retries;

        loop {
            let response = self
                .bucket
                .put_object(self.build_key(key), data)
                .await
                .map_err(into_error)?;       // <-- GAP 1: transport errors are NOT retried

            match response.status_code() {
                200..=299 => return Ok(()),
                500..=599 if retries_left > 0 => {
                    tokio::time::sleep(Duration::from_secs(
                        1 << (self.max_retries - retries_left).min(6),
                    ))
                    .await;
                    retries_left -= 1;
                }
                code => {                     // <-- GAP 2: HTTP 429 falls here, NOT retried
                    return Err(trc::StoreEvent::S3Error
                        .reason(String::from_utf8_lossy(response.as_slice()))
                        .ctx(trc::Key::Code, code));
                }
            }
        }
    }
```

**Gap 1 - Transport errors (timeout, connection refused, TLS):** The `.map_err(into_error)?` call catches errors from the `rust-s3` library and returns immediately WITHOUT retry. If Backblaze does not respond within the timeout (default 30s), the error propagates directly.

**Gap 2 - HTTP 429 (Rate Limiting):** Backblaze B2 returns HTTP 429 when the API request limit is exceeded. This code falls into the `code =>` branch and fails immediately WITHOUT retry. Only 500-599 status codes are retried.

The same logic applies to `get_blob` and `delete_blob` in the same file.

---

## Commit Flow: 3 Phases Without Atomicity

```mermaid
sequenceDiagram
    participant SMTP as SMTP Session
    participant DB as Database
    participant S3 as Backblaze B2
    participant Queue as SMTP Queue
    participant Ingest as Email Ingest

    Note over SMTP,S3: Phase 1 - Queue message (spool.rs queue())
    SMTP->>DB: 1. BlobOp::Link Temporary (reserve)
    SMTP->>S3: 2. put_blob() (write email)
    Note right of S3: CAN FAIL: 429/timeout
    SMTP->>DB: 3. BlobOp::Commit + Queue Metadata

    Note over Queue,S3: Phase 2 - Local delivery (delivery.rs)
    Queue->>S3: 4. get_blob() (read email)
    Note right of S3: CAN FAIL: 429/timeout
    Queue->>Ingest: 5. email_ingest()

    Note over Ingest,DB: Phase 3 - Save metadata (ingest.rs)
    Ingest->>DB: 6. Indexes + BlobOp::Link Document
```



### Phase 1: SMTP Queue (`[crates/smtp/src/queue/spool.rs](crates/smtp/src/queue/spool.rs)` lines 296-534)

1. **DB Reserve** (L354-366): Writes `BlobOp::Link { Temporary }` to DB
2. **S3 Write** (L375-387): `put_blob()` to S3 -- **If it fails, returns `false` and the message is NOT queued (SMTP response 451)**
3. **DB Commit + Metadata** (L414-514): Writes `BlobOp::Commit` + `BlobOp::Link { Id }` + queue metadata

If step 2 fails: step 3 never executes. The temporary link from step 1 has a TTL and expires. No DB/S3 inconsistency in this case -- the email is simply rejected.

### Phase 2: Local Delivery (`[crates/email/src/message/delivery.rs](crates/email/src/message/delivery.rs)` lines 66-276)

1. **S3 Read** (L68-109): Reads blob from S3 via `get_blob()` -- **If it fails, returns TemporaryFailure**
2. If blob not found: returns `TemporaryFailure "Blob not found"` (L76-91)
3. Calls `email_ingest()` with the `blob_hash` from the queued message

### Phase 3: Email Ingest (`[crates/email/src/message/ingest.rs](crates/email/src/message/ingest.rs)` lines 550-700)

1. **Blob handling** (L556-563): Since `blob_hash` comes from the queue, it does **NOT re-upload the blob to S3**
2. **DB Write** (L578-671): Writes email indexes + `BlobOp::Link { Document }` to DB

---

## Failure Scenarios with Backblaze B2

### Scenario A: Rate Limit During Queuing

- `put_blob()` fails with HTTP 429 or timeout
- `queue()` returns `false`
- SMTP responds `451 4.3.5 Unable to accept message`
- **Result:** Email is temporarily rejected. The remote server will retry.

### Scenario B: Rate Limit During Local Delivery

- `get_blob()` fails with HTTP 429 or timeout when trying to read the blob
- `deliver_message()` returns `TemporaryFailure`
- The message stays in the queue and is retried later
- **Result:** Delayed delivery. If rate limiting persists, the message eventually expires.

### Scenario C (MOST LIKELY for your problem): Blob Written "Successfully" but Not Persisted

- `put_blob()` receives HTTP 200 from Backblaze B2
- DB metadata and commit are written correctly
- But B2 does not persist the blob correctly (eventual consistency issue or internal failure)
- When attempting to read later, `get_blob()` returns 404
- **Result:** Metadata in DB, blob missing from S3

### Scenario D: `blob_exists()` Lies

- `[crates/store/src/write/blob.rs](crates/store/src/write/blob.rs)` line 27: `blob_exists()` only checks whether `BlobOp::Commit` exists in the DB
- **Does NOT verify whether the blob actually exists in S3**
- If the blob is lost from S3, the DB still believes it exists

---

## Current Retry Configuration

```75:78:crates/store/src/backend/s3/mod.rs
            max_retries: config
                .property_or_default((&prefix, "max-retries"), "3")
                .unwrap_or(3),
```

- `max-retries`: default 3 (only for HTTP 500-599)
- `timeout`: default 30s (configurable)
- Exponential backoff: 1s, 2s, 4s (capped at 64s via `.min(6)`)

---

## Proposed Changes to Fix the Problem

### Change 1: Add Retry for HTTP 429 in S3Store (critical)

In `[crates/store/src/backend/s3/mod.rs](crates/store/src/backend/s3/mod.rs)`, modify `put_blob`, `get_blob`, and `delete_blob` to retry on HTTP 429 with the same backoff as 500-599. Ideally, respect the `Retry-After` header from B2.

### Change 2: Add Retry for Transport Errors (critical)

Move the `.map_err(into_error)?` inside the loop so that transport errors (timeout, connection reset) are also retried.

### Change 3 (optional): Post-Commit Blob Verification

Add a verification that the blob exists in S3 after `put_blob` before writing `BlobOp::Commit` to DB, or add a periodic health check that compares blobs in DB vs S3.