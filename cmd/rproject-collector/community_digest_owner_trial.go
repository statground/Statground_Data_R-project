package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/url"
	"os"
)

const communityDigestTable = "Data_R_Community_Service.r_community_daily_digest"

func writeCommunityDigestDirectRows(path string, records []communityDigestRecord) error {
	rows, err := communityDigestDirectRows(records, nowKST())
	if err != nil {
		return err
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	if err := json.NewEncoder(file).Encode(rows); err != nil {
		_ = file.Close()
		return err
	}
	return file.Close()
}

// The owner worker reconciles each uncertain response against the stored rows.
// A single attempt here leaves all retries under that checkpoint.
func applyIsolatedCommunityDigest(ctx context.Context, args []string) error {
	if len(args) != 0 {
		return errors.New("community digest test apply accepts rows on stdin")
	}
	cfg, err := newClickHouseQueryConfig()
	if err != nil {
		return err
	}
	endpoint, err := url.Parse(cfg.Host)
	if err != nil || endpoint.Scheme != "http" || endpoint.Hostname() != "127.0.0.1" ||
		endpoint.Port() == "" || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "" ||
		(endpoint.Path != "" && endpoint.Path != "/") || cfg.User != "owned_digest_trial_writer" ||
		cfg.Database != "Data_R_Community_Service" || !cfg.InsertDistributedSync {
		return errors.New("community digest test apply requires the isolated test writer")
	}
	interfaces, err := net.Interfaces()
	if err != nil || len(interfaces) != 1 || interfaces[0].Flags&net.FlagLoopback == 0 {
		return errors.New("community digest test apply requires an isolated network namespace")
	}
	decoder := json.NewDecoder(io.LimitReader(os.Stdin, 16<<20))
	decoder.UseNumber()
	var row map[string]any
	if err := decoder.Decode(&row); err != nil {
		return err
	}
	var extra any
	if row == nil || decoder.Decode(&extra) != io.EOF {
		return errors.New("community digest test apply requires exactly one row")
	}
	statement, err := directRowsInsertStatement(cfg, communityDigestTable, []map[string]any{row})
	if err != nil {
		return err
	}
	return cfg.exec(ctx, statement)
}
