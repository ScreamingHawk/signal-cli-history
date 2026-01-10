package history

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
)

type BackfillResult struct {
	Scanned int
	Updated int
}

// Backfill reparses stored raw_json and fills in missing projection fields
// (e.g. group_id_base64 for outgoing group sync messages).
func (s *Store) Backfill(ctx context.Context, account string, limit int) (BackfillResult, error) {
	if s == nil || s.db == nil {
		return BackfillResult{}, errors.New("history: store is nil")
	}
	if account == "" {
		return BackfillResult{}, errors.New("history: account is required")
	}
	if limit <= 0 || limit > 100000 {
		limit = 10000
	}

	rows, err := s.db.QueryContext(ctx, `SELECT id, raw_json FROM messages
		WHERE account = ?
		AND (group_id_base64 IS NULL OR group_id_base64 = '' OR destination IS NULL OR destination = '')
		ORDER BY timestamp_ms DESC
		LIMIT ?`, account, limit)
	if err != nil {
		return BackfillResult{}, fmt.Errorf("history: backfill query: %w", err)
	}
	defer rows.Close()

	res := BackfillResult{}
	for rows.Next() {
		var id int64
		var raw string
		if err := rows.Scan(&id, &raw); err != nil {
			return res, fmt.Errorf("history: backfill scan: %w", err)
		}
		res.Scanned++

		var env Envelope
		if err := jsonUnmarshal(raw, &env); err != nil {
			continue
		}
		ins, ok := env.ToInsertMessage(account)
		if !ok {
			continue
		}

		upd, err := s.updateProjection(ctx, id, ins)
		if err != nil {
			return res, err
		}
		if upd {
			res.Updated++
		}
	}
	if err := rows.Err(); err != nil {
		return res, fmt.Errorf("history: backfill rows: %w", err)
	}
	return res, nil
}

func (s *Store) updateProjection(ctx context.Context, id int64, ins InsertMessage) (bool, error) {
	// Only fill missing fields; never overwrite existing non-empty values.
	res, err := s.db.ExecContext(ctx, `UPDATE messages SET
		group_id_base64 = COALESCE(NULLIF(group_id_base64,''), NULLIF(?,'')),
		destination = COALESCE(NULLIF(destination,''), NULLIF(?,'')),
		destination_uuid = COALESCE(NULLIF(destination_uuid,''), NULLIF(?,'')),
		body = COALESCE(NULLIF(body,''), NULLIF(?,''))
		WHERE id = ?`,
		ins.GroupIDBase64,
		ins.Destination,
		ins.DestinationUUID,
		ins.Body,
		id,
	)
	if err != nil {
		return false, fmt.Errorf("history: backfill update: %w", err)
	}
	aff, _ := res.RowsAffected()
	return aff > 0, nil
}

func jsonUnmarshal(raw string, v any) error {
	return json.Unmarshal([]byte(raw), v)
}
