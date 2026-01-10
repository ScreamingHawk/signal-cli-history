# signal-cli-history

A small Go library + CLI that ingests `signal-cli ... -o json receive` output (newline-delimited JSON) into a SQLite database, and exposes a Go query API (no raw SQL) for other apps.

Design goals:
- Treat `signal-cli` output as NDJSON (one JSON object per line)
- Store the raw JSON line for forward compatibility
- Also store a best-effort projection of messages for fast querying

## Install

```bash
go build -o signal-cli-history ./cmd/signal-cli-history
```

Or install into your Go bin:

```bash
go install ./cmd/signal-cli-history
```

## CLI usage

### Daemon (recommended)

Run a long-lived ingester like Signal Desktop: keep `signal-cli` receiving, and continuously ingest events from the daemon SSE stream.

```bash
./signal-cli-history daemon \
  --db ~/signal-history.sqlite \
  --account +6421xxxxxxx \
  --daemon-url http://127.0.0.1:8080 \
  --start-daemon \
  --daemon-log ~/signal-cli-daemon.log
```

Notes:
- `--start-daemon` is optional; omit it if you already run the daemon yourself.
- On startup it also calls JSON-RPC `sendSyncRequest` to nudge linked-device sync.

### Sync (one-shot)

Default (calls `signal-cli receive` and ingests the NDJSON output):

```bash
./signal-cli-history sync \
  --db ~/signal-history.sqlite \
  --account +6421xxxxxxx \
  -- \
  -t 1
```

Daemon mode (recommended if you want **sent message** sync events with destination/group info):

```bash
./signal-cli-history sync \
  --db ~/signal-history.sqlite \
  --account +6421xxxxxxx \
  --daemon-url http://127.0.0.1:8080 \
  --seconds 15
```

What it runs under the hood:

- Receive mode:

```text
signal-cli [--config <dir>] -a <account> -o json receive [extra args...]
```

- Daemon mode:

```text
GET http://127.0.0.1:8080/api/v1/events
```

### Export (LLM-friendly)

Export a thread as compact JSONL (one JSON object per line):

```bash
./signal-cli-history export --db ~/signal-history.sqlite --account +6421xxxxxxx --group <base64-group-id> --limit 200 > thread.jsonl
```

Each line looks like:

```json
{"ts_ms":1730000000000,"dir":"out","account":"+64...","group_id":"...","body":"hi"}
```

### Inspect

List inferred threads (computed from stored messages):

```bash
./signal-cli-history threads --db ~/signal-history.sqlite --account +6421xxxxxxx
```

List messages in a direct thread:

```bash
./signal-cli-history messages --db ~/signal-history.sqlite --account +6421xxxxxxx --with +6421yyyyyyy
```

List messages in a group thread:

```bash
./signal-cli-history messages --db ~/signal-history.sqlite --account +6421xxxxxxx --group <base64-group-id>
```

### Reindex (backfill)

If you upgrade the parser (or you previously ingested rows before group IDs were extracted for outgoing sync messages), you can backfill projection fields from `raw_json`:

```bash
./signal-cli-history reindex --db ~/signal-history.sqlite --account +6421xxxxxxx --limit 10000
```

## Go library usage

```go
store, err := history.Open(ctx, history.OpenOptions{Path: "/path/to/history.sqlite"})
if err != nil { /* ... */ }
defer store.Close()

msgs, err := store.List(ctx, history.ListFilter{Account: "+6421...", With: "+6421...", Limit: 100})
last, err := store.LastPeer(ctx, "+6421...")
```

Package:
- `history`: schema/migrations, ingestion (`SyncByReceive`, `SyncBySSE`), backfill (`Backfill`), and query APIs (`List`, `LastPeer`, ...).

## Suggested schema

This project currently creates a single `messages` table that contains both the projection fields and the raw JSON.

- `messages`
  - `id` (INTEGER primary key)
  - `account` (TEXT): local account this event belongs to
  - `direction` (TEXT): `in` or `out`
  - `timestamp_ms` (INTEGER): client timestamp (ms)
  - `server_received_ms` (INTEGER, nullable)
  - `server_delivered_ms` (INTEGER, nullable)
  - `source`, `source_uuid` (TEXT, nullable)
  - `destination`, `destination_uuid` (TEXT, nullable)
  - `group_id_base64` (TEXT, nullable)
  - `body` (TEXT, nullable)
  - `raw_json` (TEXT): the full NDJSON line
  - `created_at_ms` (INTEGER): ingestion time

Dedupe is handled via a unique index:
- `(account, timestamp_ms, direction, source, destination, group_id_base64)`

If you later want to store *all* receive events (typing, receipts, etc.), a good next step is adding an `events` table with an immutable `event_id` (hash of canonicalized JSON), and keeping `messages` as a projection.

## Parsing `signal-cli receive` JSON

With `-o json`, `signal-cli receive` typically emits one JSON object per line. Common shapes include:

1) Incoming data message:

```json
{"envelope": {"sourceNumber": "+64...", "timestamp": 1730000000000, "dataMessage": {"message": "hi"}}}
```

2) Outgoing message mirrored via sync:

```json
{"envelope": {"timestamp": 1730000000000, "syncMessage": {"sentMessage": {"destinationNumber": "+64...", "message": "hi"}}}}
```

For group sends, `destination*` may be null and the group id is under `sentMessage.groupInfo.groupId`:

```json
{"envelope": {"syncMessage": {"sentMessage": {"message": "hi", "groupInfo": {"groupId": "<base64>"}}}}}
```

The parser (`history.Envelope`) is intentionally minimal and only extracts:
- Direction (`dataMessage` → inbound, `syncMessage.sentMessage` → outbound)
- Timestamps (prefers inner message timestamp, falls back to envelope timestamp)
- Peer fields (`sourceNumber`, `destinationNumber`, UUIDs)
- Group id (`dataMessage.groupInfo.groupId` or `sentMessage.groupInfo.groupId`)
- Body (`message`)

If you upgrade the parser after you already ingested rows, run `reindex` to backfill missing fields from stored `raw_json`.

The full JSON line is stored unchanged in `raw_json`.

## License

MIT, see [LICENSE](./LICENSE).
