package main

import (
	"encoding/json"
	"errors"
	"io"

	"statground_data_r_project/internal/rblogger"
)

// This command has no publisher, clients, config or dry-run fetch path. The
// owner supplies only bounded local metadata. Keep native grouping and IDs.
func collectionEvidence(in io.Reader, out io.Writer) error {
	var batch struct {
		Job  string           `json:"job_type"`
		Rows []map[string]any `json:"rows"`
	}
	data, err := io.ReadAll(io.LimitReader(in, (8<<20)+1))
	if err != nil || len(data) > 8<<20 || json.Unmarshal(data, &batch) != nil || len(batch.Rows) > 1000 {
		return errors.New("invalid evidence batch")
	}
	if batch.Job == "r.digest" {
		for _, row := range batch.Rows {
			if stringAny(row["digest_date"]) == "" || stringAny(row["canonical_url"]) == "" || stringAny(row["external_id"]) == "" {
				return errors.New("missing digest identity")
			}
		}
		return json.NewEncoder(out).Encode(groupCommunityDigestRows(batch.Rows, 80))
	}
	result := make([]map[string]any, 0, len(batch.Rows))
	for _, row := range batch.Rows {
		item := map[string]any{}
		switch batch.Job {
		case "r.package":
			records := parseDCF(stringAny(row["dcf"]))
			if len(records) != 1 || records[0]["Package"] == "" || records[0]["Version"] == "" {
				return errors.New("invalid package metadata")
			}
			item["metadata"] = recordPayload(records[0])
			if row["source_id"] == "CRAN" {
				event := collectCRANMetadata(records, 1)[0]
				item["collector_payload_hash"] = event.PayloadHash
			}
		case "r.community":
			event := communityRowEvent(row)
			item["collector_payload_hash"] = event.PayloadHash
			item["dedup_key"] = communityCanonicalDedupKey(event.SourceURL)
		case "r.social", "youtube.availability":
			if row["source_id"] == "youtube" {
				id := stringAny(row["external_id"])
				if !youtubeVideoIDRE.MatchString(id) || isSuppressedYouTubeVideoID(id) {
					return errors.New("ineligible video")
				}
				if batch.Job == "youtube.availability" {
					item["observation"] = videoObservation(id, row)
				}
			} else if batch.Job == "r.social" && row["source_id"] == "r-bloggers" {
				item["url_hash"] = shaHex(rblogger.CanonicalURL(stringAny(row["canonical_url"])))
			} else if batch.Job == "r.social" && row["source_id"] == "R_Foundation" {
				item["status_id"] = stableID(stringAny(row["canonical_url"]))
			} else {
				return errors.New("invalid provider")
			}
		default:
			return errors.New("unsupported evidence")
		}
		result = append(result, item)
	}
	return json.NewEncoder(out).Encode(result)
}

// Preserve the collector's terminal evidence classification, but never map
// rejected uploads, empty API results or ambiguous access errors to deletion.
func videoObservation(id string, row map[string]any) string {
	if row["failure"] == "temporary" {
		return "temporary_failure"
	}
	if row["response_id"] != id {
		return "unknown"
	}
	status := mapAny(row["status"])
	if reason, terminal := youtubeUnavailableReason(youtubeAPIAvailabilityError(status)); terminal {
		switch reason {
		case "api_private":
			return "private"
		case "api_upload_deleted":
			return "deleted"
		default:
			return "unknown"
		}
	}
	switch row["restriction"] {
	case "region":
		return "region_restricted"
	case "access":
		return "access_restricted"
	}
	if status["privacyStatus"] == "public" && status["uploadStatus"] == "processed" && !isBadYouTubeTitleValue(row["title"]) {
		return "public"
	}
	return "unknown"
}
