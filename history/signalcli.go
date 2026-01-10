package history

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strings"
)

type SignalCLIOptions struct {
	CLIPath string
	Config  string
	Account string
	Args    []string
}

type ReceiveResult struct {
	Inserted int
	Seen     int
	Errors   int
}

func SyncByReceive(ctx context.Context, store *Store, opts SignalCLIOptions) (ReceiveResult, error) {
	if store == nil {
		return ReceiveResult{}, errors.New("history: store is nil")
	}
	if opts.CLIPath == "" {
		opts.CLIPath = "signal-cli"
	}
	if opts.Account == "" {
		return ReceiveResult{}, errors.New("history: account is required")
	}

	args := []string{}
	if opts.Config != "" {
		args = append(args, "--config", opts.Config)
	}
	args = append(args, "-a", opts.Account, "-o", "json", "receive")
	args = append(args, opts.Args...)

	cmd := exec.CommandContext(ctx, opts.CLIPath, args...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return ReceiveResult{}, fmt.Errorf("history: signal-cli stdout: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return ReceiveResult{}, fmt.Errorf("history: signal-cli stderr: %w", err)
	}

	if err := cmd.Start(); err != nil {
		return ReceiveResult{}, fmt.Errorf("history: start signal-cli: %w", err)
	}

	// Read stderr concurrently so the process can't block.
	var stderrBuf bytes.Buffer
	stderrDone := make(chan struct{})
	go func() {
		_, _ = io.Copy(&stderrBuf, stderr)
		close(stderrDone)
	}()

	res := ReceiveResult{}
	scanner := bufio.NewScanner(stdout)
	// Allow longer lines (attachments, etc.).
	scanner.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)

	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		res.Seen++

		ins, perr := parseAndInsertReceiveLine(ctx, store, opts.Account, line)
		if perr != nil {
			res.Errors++
			continue
		}
		if ins {
			res.Inserted++
		}
	}

	if err := scanner.Err(); err != nil {
		// Include stderr if present.
		<-stderrDone
		msg := strings.TrimSpace(stderrBuf.String())
		if msg != "" {
			return res, fmt.Errorf("history: read signal-cli output: %w; stderr: %s", err, msg)
		}
		return res, fmt.Errorf("history: read signal-cli output: %w", err)
	}

	err = cmd.Wait()
	<-stderrDone
	if err != nil {
		msg := strings.TrimSpace(stderrBuf.String())
		if msg != "" {
			return res, fmt.Errorf("history: signal-cli receive failed: %w; stderr: %s", err, msg)
		}
		return res, fmt.Errorf("history: signal-cli receive failed: %w", err)
	}
	return res, nil
}

func parseAndInsertReceiveLine(ctx context.Context, store *Store, account, line string) (bool, error) {
	// signal-cli json output is typically one JSON object per line.
	var env Envelope
	if err := json.Unmarshal([]byte(line), &env); err != nil {
		return false, err
	}

	ins, ok := env.ToInsertMessage(account)
	if !ok {
		return false, nil
	}
	ins.RawJSON = line
	id, err := store.Insert(ctx, ins)
	if err != nil {
		return false, err
	}
	// INSERT OR IGNORE may return 0 id depending on driver. We treat lack of error as success.
	_ = id
	return true, nil
}

// Envelope models the subset of signal-cli receive JSON we need.
// It supports both incoming data messages and sync sent messages.

type Envelope struct {
	Envelope *struct {
		Source                   string `json:"source"`
		SourceNumber             string `json:"sourceNumber"`
		SourceUuid               string `json:"sourceUuid"`
		Timestamp                int64  `json:"timestamp"`
		ServerReceivedTimestamp  int64  `json:"serverReceivedTimestamp"`
		ServerDeliveredTimestamp int64  `json:"serverDeliveredTimestamp"`

		DataMessage *struct {
			Timestamp int64  `json:"timestamp"`
			Message   string `json:"message"`
			GroupInfo *struct {
				GroupId string `json:"groupId"`
			} `json:"groupInfo"`
		} `json:"dataMessage"`

		SyncMessage *struct {
			SentMessage *struct {
				Destination       string `json:"destination"`
				DestinationNumber string `json:"destinationNumber"`
				DestinationUuid   string `json:"destinationUuid"`
				Timestamp         int64  `json:"timestamp"`
				Message           string `json:"message"`
				// For group sends, signal-cli often sets destination* to null and provides group info instead.
				GroupId   string `json:"groupId"`
				GroupInfo *struct {
					GroupId string `json:"groupId"`
				} `json:"groupInfo"`
			} `json:"sentMessage"`
		} `json:"syncMessage"`
	} `json:"envelope"`
	Account string `json:"account"`
}

func (e Envelope) ToInsertMessage(defaultAccount string) (InsertMessage, bool) {
	if e.Envelope == nil {
		return InsertMessage{}, false
	}
	account := defaultAccount
	if e.Account != "" {
		account = e.Account
	}

	// Inbound data message.
	if e.Envelope.DataMessage != nil {
		source := firstNonEmpty(e.Envelope.SourceNumber, e.Envelope.Source)
		sourceUUID := e.Envelope.SourceUuid
		groupID := ""
		if e.Envelope.DataMessage.GroupInfo != nil {
			groupID = e.Envelope.DataMessage.GroupInfo.GroupId
		}
		msg := InsertMessage{
			Account:       account,
			Direction:     "in",
			TimestampMS:   nonZero(e.Envelope.DataMessage.Timestamp, e.Envelope.Timestamp),
			Source:        source,
			SourceUUID:    sourceUUID,
			GroupIDBase64: groupID,
			Body:          e.Envelope.DataMessage.Message,
		}
		if e.Envelope.ServerReceivedTimestamp != 0 {
			x := e.Envelope.ServerReceivedTimestamp
			msg.ServerReceivedMS = &x
		}
		if e.Envelope.ServerDeliveredTimestamp != 0 {
			x := e.Envelope.ServerDeliveredTimestamp
			msg.ServerDeliveredMS = &x
		}
		return msg, true
	}

	// Outbound messages appear as syncMessage.sentMessage (if the device receives syncs).
	// For group sends, destination* fields are often null and groupInfo.groupId is provided instead.
	if e.Envelope.SyncMessage != nil && e.Envelope.SyncMessage.SentMessage != nil {
		sm := e.Envelope.SyncMessage.SentMessage
		dest := firstNonEmpty(sm.DestinationNumber, sm.Destination)
		groupID := sm.GroupId
		if groupID == "" && sm.GroupInfo != nil {
			groupID = sm.GroupInfo.GroupId
		}
		msg := InsertMessage{
			Account:         account,
			Direction:       "out",
			TimestampMS:     nonZero(sm.Timestamp, e.Envelope.Timestamp),
			Destination:     dest,
			DestinationUUID: sm.DestinationUuid,
			GroupIDBase64:   groupID,
			Body:            sm.Message,
		}
		return msg, true
	}

	return InsertMessage{}, false
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func nonZero(vals ...int64) int64 {
	for _, v := range vals {
		if v != 0 {
			return v
		}
	}
	return 0
}
