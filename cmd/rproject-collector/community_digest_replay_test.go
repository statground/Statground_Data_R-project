package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCommunityDigestReplayPlansAllMissingDaysWithoutWriting(t *testing.T) {
	rows := []map[string]any{}
	for _, day := range []string{"2026-12-04", "2026-12-03", "2026-12-02"} {
		rows = append(rows, map[string]any{
			"digest_date":   day,
			"source_type":   "qna_feed",
			"source_id":     "community:crossvalidated:r",
			"source_name":   "Cross Validated R",
			"platform":      "crossvalidated",
			"title":         "R question from " + day,
			"canonical_url": "https://example.org/questions/" + day,
		})
	}
	existing := groupCommunityDigestRows(rows[1:2], 80)[0].DigestID
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read fixture query: %v", err)
			http.Error(w, "read failed", http.StatusBadRequest)
			return
		}
		query := strings.TrimSpace(string(body))
		switch {
		case strings.HasPrefix(query, "SELECT") && strings.Contains(query, "v_r_community_latest"):
			want := "toDate(coalesce(original_published_at, collected_at), 'Asia/Seoul') BETWEEN toDate('2026-12-02') AND toDate('2026-12-04')"
			if !strings.Contains(query, want) {
				t.Errorf("missing inclusive KST range: %s", query)
			}
			for _, row := range rows {
				_ = json.NewEncoder(w).Encode(row)
			}
		case strings.HasPrefix(query, "SELECT") && strings.Contains(query, "v_r_community_daily_digest_latest"):
			_ = json.NewEncoder(w).Encode(map[string]string{"digest_id": existing})
		default:
			t.Errorf("plan-only issued an unexpected query: %s", query)
			http.Error(w, "unexpected query", http.StatusBadRequest)
		}
	}))
	defer server.Close()
	t.Setenv("CH_HOST", server.URL)
	t.Setenv("CH_USER", "fixture")
	t.Setenv("CH_PASSWORD", "fixture")
	t.Setenv("RPROJECT_CLICKHOUSE_QUERY_ATTEMPTS", "1")
	planPath := filepath.Join(t.TempDir(), "plan.json")
	err := runCommunityDigest(context.Background(), []string{
		"--from-date", "2026-12-02", "--through-date", "2026-12-04",
		"--plan-only", "--plan-output", planPath,
		"--missing-only=false", "--latest-per-source=true", "--insert-clickhouse=true", "--publish-kafka=true",
	})
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(planPath)
	if err != nil {
		t.Fatal(err)
	}
	var plan communityDigestPlan
	if err := json.Unmarshal(data, &plan); err != nil {
		t.Fatal(err)
	}
	if len(plan.Records) != 2 || plan.Records[0].DigestDate != "2026-12-04" || plan.Records[1].DigestDate != "2026-12-02" {
		t.Fatalf("expected both missing days and no replacement, got %+v", plan.Records)
	}
}

func TestCommunityDigestReplayRejectsIncompleteOrInvalidDates(t *testing.T) {
	for _, dates := range [][2]string{
		{"2026-12-02", ""},
		{"2026-12-3", "2026-12-04"},
		{"2026-12-04", "2026-12-02"},
	} {
		if _, err := parseCommunityDigestDateRange(dates[0], dates[1]); err == nil {
			t.Errorf("accepted invalid historical range %q", dates)
		}
	}
}
