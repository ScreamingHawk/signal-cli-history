# signal-cli-history

A small Go library that ingests `signal-cli` JSON receive events into a SQLite database and exposes a Go query API (no raw SQL) for other apps.

Design goals:
- Treat `signal-cli` output as NDJSON (one JSON object per line)
- Store the raw JSON line for forward compatibility
- Also store a best-effort projection of messages for fast querying

## Install

```bash
go get github.com/ScreamingHawk/signal-cli-history/history
```

## Go library usage

```go
package main

import (
	"context"
	"fmt"

	"github.com/ScreamingHawk/signal-cli-history/history"
)

func main() {
	ctx := context.Background()

	store, err := history.Open(ctx, history.OpenOptions{Path: "/path/to/history.sqlite"})
	if err != nil {
		panic(err)
	}
	defer store.Close()

	msgs, err := store.List(ctx, history.ListFilter{Account: "+6421...", With: "+6421...", Limit: 100})
	if err != nil {
		panic(err)
	}
	fmt.Println("messages:", len(msgs))

	last, err := store.LastPeer(ctx, "+6421...")
	if err != nil {
		panic(err)
	}
	if last != nil {
		fmt.Println("last message:", last.Body)
	}
}
```

The `history` package provides schema/migrations, ingestion (`SyncByReceive`, `SyncBySSE`), backfill (`Backfill`), and query APIs (`List`, `LastPeer`, ...).

**Sensitive data:** the database stores message bodies and the complete raw event JSON. Keep the database and any exports private; do not commit them to source control.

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

If you upgrade the parser after you already ingested rows, call `store.Backfill(ctx, account, limit)` to backfill missing fields from stored `raw_json`.

The full JSON line is stored unchanged in `raw_json`.

## License

MIT, see [LICENSE](./LICENSE).
