package history

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	_ "modernc.org/sqlite"
)

type Store struct {
	db *sql.DB
}

type OpenOptions struct {
	Path string
}

func Open(ctx context.Context, opts OpenOptions) (*Store, error) {
	if opts.Path == "" {
		return nil, errors.New("history: db path is required")
	}
	db, err := sql.Open("sqlite", opts.Path)
	if err != nil {
		return nil, fmt.Errorf("history: open db: %w", err)
	}
	// Keep busy timeout modest; callers can override via DSN if desired.
	if _, err := db.ExecContext(ctx, `PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON; PRAGMA busy_timeout=5000;`); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("history: init pragmas: %w", err)
	}
	store := &Store{db: db}
	if err := store.Migrate(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return store, nil
}

func (s *Store) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}

func (s *Store) Migrate(ctx context.Context) error {
	if s == nil || s.db == nil {
		return errors.New("history: store is nil")
	}
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS messages (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			account TEXT NOT NULL,
			direction TEXT NOT NULL CHECK(direction IN ('in','out')),
			timestamp_ms INTEGER NOT NULL,
			server_received_ms INTEGER,
			server_delivered_ms INTEGER,
			source TEXT,
			source_uuid TEXT,
			destination TEXT,
			destination_uuid TEXT,
			group_id_base64 TEXT,
			body TEXT,
			raw_json TEXT NOT NULL,
			created_at_ms INTEGER NOT NULL
		);`,
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_messages_account_ts_dir_src_dst_group
			ON messages(account, timestamp_ms, direction, COALESCE(source,''), COALESCE(destination,''), COALESCE(group_id_base64,''));`,
		`CREATE INDEX IF NOT EXISTS idx_messages_account_ts ON messages(account, timestamp_ms DESC);`,
		`CREATE INDEX IF NOT EXISTS idx_messages_account_peer_ts ON messages(account, COALESCE(source,''), COALESCE(destination,''), timestamp_ms DESC);`,
	}
	for _, stmt := range stmts {
		if _, err := s.db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("history: migrate: %w", err)
		}
	}
	return nil
}

type Message struct {
	ID              int64
	Account         string
	Direction       string
	Timestamp       time.Time
	ServerReceived  *time.Time
	ServerDelivered *time.Time
	Source          string
	SourceUUID      string
	Destination     string
	DestinationUUID string
	GroupIDBase64   string
	Body            string
	RawJSON         string
	CreatedAt       time.Time
}

type InsertMessage struct {
	Account           string
	Direction         string
	TimestampMS       int64
	ServerReceivedMS  *int64
	ServerDeliveredMS *int64
	Source            string
	SourceUUID        string
	Destination       string
	DestinationUUID   string
	GroupIDBase64     string
	Body              string
	RawJSON           string
}

func (s *Store) Insert(ctx context.Context, msg InsertMessage) (int64, error) {
	if s == nil || s.db == nil {
		return 0, errors.New("history: store is nil")
	}
	if msg.Account == "" {
		return 0, errors.New("history: account is required")
	}
	if msg.Direction != "in" && msg.Direction != "out" {
		return 0, errors.New("history: direction must be 'in' or 'out'")
	}
	if msg.TimestampMS == 0 {
		return 0, errors.New("history: timestamp_ms is required")
	}
	if msg.RawJSON == "" {
		return 0, errors.New("history: raw_json is required")
	}
	createdAt := time.Now().UnixMilli()
	res, err := s.db.ExecContext(ctx, `INSERT OR IGNORE INTO messages(
		account, direction, timestamp_ms, server_received_ms, server_delivered_ms,
		source, source_uuid, destination, destination_uuid,
		group_id_base64, body, raw_json, created_at_ms
	) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		msg.Account,
		msg.Direction,
		msg.TimestampMS,
		msg.ServerReceivedMS,
		msg.ServerDeliveredMS,
		nullIfEmpty(msg.Source),
		nullIfEmpty(msg.SourceUUID),
		nullIfEmpty(msg.Destination),
		nullIfEmpty(msg.DestinationUUID),
		nullIfEmpty(msg.GroupIDBase64),
		nullIfEmpty(msg.Body),
		msg.RawJSON,
		createdAt,
	)
	if err != nil {
		return 0, fmt.Errorf("history: insert: %w", err)
	}
	id, _ := res.LastInsertId()
	return id, nil
}

func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}

type ListFilter struct {
	Account string
	Limit   int
	With    string // peer (number or uuid string)
	GroupID string // base64 group id
}

func (s *Store) List(ctx context.Context, f ListFilter) ([]Message, error) {
	if s == nil || s.db == nil {
		return nil, errors.New("history: store is nil")
	}
	if f.Account == "" {
		return nil, errors.New("history: account is required")
	}
	limit := f.Limit
	if limit <= 0 || limit > 5000 {
		limit = 100
	}

	query := `SELECT id, account, direction, timestamp_ms, server_received_ms, server_delivered_ms,
		source, source_uuid, destination, destination_uuid, group_id_base64, body, raw_json, created_at_ms
		FROM messages WHERE account = ?`
	args := []any{f.Account}

	if f.GroupID != "" {
		query += ` AND group_id_base64 = ?`
		args = append(args, f.GroupID)
	}
	if f.With != "" {
		query += ` AND (source = ? OR destination = ? OR source_uuid = ? OR destination_uuid = ?)`
		args = append(args, f.With, f.With, f.With, f.With)
	}
	query += ` ORDER BY timestamp_ms DESC LIMIT ?`
	args = append(args, limit)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("history: list: %w", err)
	}
	defer rows.Close()

	var out []Message
	for rows.Next() {
		var (
			m                     Message
			timestampMS           int64
			serverReceivedMSNull  sql.NullInt64
			serverDeliveredMSNull sql.NullInt64
			sourceNull            sql.NullString
			sourceUUIDNull        sql.NullString
			destNull              sql.NullString
			destUUIDNull          sql.NullString
			groupNull             sql.NullString
			bodyNull              sql.NullString
			createdAtMS           int64
		)
		if err := rows.Scan(
			&m.ID,
			&m.Account,
			&m.Direction,
			&timestampMS,
			&serverReceivedMSNull,
			&serverDeliveredMSNull,
			&sourceNull,
			&sourceUUIDNull,
			&destNull,
			&destUUIDNull,
			&groupNull,
			&bodyNull,
			&m.RawJSON,
			&createdAtMS,
		); err != nil {
			return nil, fmt.Errorf("history: list scan: %w", err)
		}
		m.Timestamp = time.UnixMilli(timestampMS)
		if serverReceivedMSNull.Valid {
			t := time.UnixMilli(serverReceivedMSNull.Int64)
			m.ServerReceived = &t
		}
		if serverDeliveredMSNull.Valid {
			t := time.UnixMilli(serverDeliveredMSNull.Int64)
			m.ServerDelivered = &t
		}
		if sourceNull.Valid {
			m.Source = sourceNull.String
		}
		if sourceUUIDNull.Valid {
			m.SourceUUID = sourceUUIDNull.String
		}
		if destNull.Valid {
			m.Destination = destNull.String
		}
		if destUUIDNull.Valid {
			m.DestinationUUID = destUUIDNull.String
		}
		if groupNull.Valid {
			m.GroupIDBase64 = groupNull.String
		}
		if bodyNull.Valid {
			m.Body = bodyNull.String
		}
		m.CreatedAt = time.UnixMilli(createdAtMS)
		out = append(out, m)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("history: list rows: %w", err)
	}
	return out, nil
}

func (s *Store) LastPeer(ctx context.Context, account string) (*Message, error) {
	msgs, err := s.List(ctx, ListFilter{Account: account, Limit: 1})
	if err != nil {
		return nil, err
	}
	if len(msgs) == 0 {
		return nil, nil
	}
	return &msgs[0], nil
}
