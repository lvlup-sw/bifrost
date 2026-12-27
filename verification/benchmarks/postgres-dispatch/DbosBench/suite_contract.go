package main

import (
	"bytes"
	"crypto/sha256"
	_ "embed"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"
)

// This file holds the parts of ../CONTRACT.md that do not depend on DBOS: profile, cells, payloads, percentiles, rows.

// suiteProfile is the part of the resolved profile that applies to each cell. Workload settings come with the cell.
type suiteProfile struct {
	Contract struct {
		Seed                 uint64 `json:"seed"`
		Producers            int    `json:"producers"`
		MaxExecutingHandlers int    `json:"max_executing_handlers"`
		ClientPollMs         int    `json:"client_poll_ms"`
		WarmupRuns           int    `json:"warmup_runs"`
		SettleMs             int    `json:"settle_ms"`
		LeaseS               int    `json:"lease_s"`
		WorkerDBConnections  int    `json:"worker_db_connections"`
		Retry                struct {
			MaxAttempts int `json:"max_attempts"`
			DelayMs     int `json:"delay_ms"`
			FaultEvery  int `json:"fault_every"`
		} `json:"retry"`
		Terminal struct {
			MaxAttempts int `json:"max_attempts"`
		} `json:"terminal"`
	} `json:"contract"`
	Session struct {
		MinP99Samples int `json:"min_p99_samples"`
		CellTimeoutS  int `json:"cell_timeout_s"`
	} `json:"session"`
	sha256 string
}

func (p *suiteProfile) poll() time.Duration {
	return time.Duration(p.Contract.ClientPollMs) * time.Millisecond
}

func loadProfile() (*suiteProfile, error) {
	path := os.Getenv("BENCH_PROFILE")
	if path == "" {
		return nil, fmt.Errorf("BENCH_PROFILE is not set")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	p := &suiteProfile{}
	if err := decodeStrict(raw, p); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	sum := sha256.Sum256(raw)
	p.sha256 = hex.EncodeToString(sum[:])
	return p, nil
}

// suiteCell is one element of cells.json.
type suiteCell struct {
	Arm     string          `json:"arm"`
	Entry   string          `json:"entry"`
	Load    string          `json:"load"`
	Depth   int             `json:"depth"`
	Variant string          `json:"variant"`
	Params  json.RawMessage `json:"params"`
}

type suiteStore struct {
	Postgres struct {
		URL string `json:"url"`
	} `json:"postgres"`
}

func readStrict(path string, into any) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if err := decodeStrict(raw, into); err != nil {
		return fmt.Errorf("%s: %w", path, err)
	}
	return nil
}

// decodeStrict fails when the input lacks a field of the target. encoding/json alone leaves such a field at zero.
func decodeStrict(raw []byte, into any) error {
	if err := json.Unmarshal(raw, into); err != nil {
		return err
	}
	return requireKeys(raw, reflect.TypeOf(into).Elem(), "")
}

func requireKeys(raw []byte, t reflect.Type, at string) error {
	switch {
	case t.Kind() == reflect.Slice && t.Elem().Kind() == reflect.Struct:
		var items []json.RawMessage
		if err := json.Unmarshal(raw, &items); err != nil {
			return err
		}
		for i, item := range items {
			if err := requireKeys(item, t.Elem(), fmt.Sprintf("%s[%d]", at, i)); err != nil {
				return err
			}
		}
	case t.Kind() == reflect.Struct:
		var keys map[string]json.RawMessage
		if err := json.Unmarshal(raw, &keys); err != nil {
			return err
		}
		for i := range t.NumField() {
			name, tagged := t.Field(i).Tag.Lookup("json")
			if !tagged {
				continue
			}
			value, present := keys[name]
			if !present || string(value) == "null" {
				return fmt.Errorf("missing key %s.%s", at, name)
			}
			if err := requireKeys(value, t.Field(i).Type, at+"."+name); err != nil {
				return err
			}
		}
	}
	return nil
}

const (
	payloadAlphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
	payloadFixed    = `"status":"open",`
	golden          = 0x9E3779B97F4A7C15
)

// payload is the shared generator of CONTRACT.md section 7.
func payload(kind string, seed uint64, index, size int) (string, error) {
	if kind != "json" && kind != "random" {
		return "", fmt.Errorf("unknown payload kind %q", kind)
	}
	state := seed ^ uint64(index)*golden
	out := make([]byte, size)
	for at := range out {
		if kind == "json" && at/16%4 != 0 {
			out[at] = payloadFixed[at%16]
			continue
		}
		state += golden
		z := state
		z = (z ^ z>>30) * 0xBF58476D1CE4E5B9
		z = (z ^ z>>27) * 0x94D049BB133111EB
		out[at] = payloadAlphabet[(z^z>>31)&63]
	}
	return string(out), nil
}

func payloadChecksum(text string) string {
	sum := sha256.Sum256([]byte(text))
	return hex.EncodeToString(sum[:])[:16]
}

// payloadVectors is a copy of ../testdata/payloads.json, because go:embed cannot leave the module. A test compares the two.
//
//go:embed payloads.json
var payloadVectors []byte

func checkPayloadVectors() error {
	var vectors []struct {
		Kind     string `json:"kind"`
		Seed     uint64 `json:"seed"`
		Index    int    `json:"index"`
		Size     int    `json:"size"`
		Head     string `json:"head"`
		Checksum string `json:"checksum"`
	}
	if err := decodeStrict(payloadVectors, &vectors); err != nil {
		return err
	}
	for _, v := range vectors {
		text, err := payload(v.Kind, v.Seed, v.Index, v.Size)
		if err != nil {
			return err
		}
		if !strings.HasPrefix(text, v.Head) || payloadChecksum(text) != v.Checksum {
			return fmt.Errorf("payload vector %s/%d/%d does not match", v.Kind, v.Index, v.Size)
		}
	}
	if len(vectors) == 0 {
		return fmt.Errorf("no payload vectors")
	}
	return nil
}

var rowColumns = strings.Split("arm,entry,engine,store,depth,variant,units,started,window_s,runs_per_s,saturated,"+
	"p50_ms,p95_ms,p99_ms,max_ms,samples,"+
	"timer_lag_p50_ms,timer_lag_p99_ms,wake_lag_p50_ms,wake_lag_p99_ms,"+
	"quiet_p50_ms,quiet_p95_ms,quiet_p99_ms,noisy_per_s,jain,"+
	"takeover_ms,delivery_lag_p50_ms,delivery_lag_p99_ms,recall,overhead_ms,"+
	"commits_per_unit,stmts_per_unit,wal_b_per_unit,db_ms_per_unit,wal_syncs_per_unit,store_cpu_ms_per_unit,worker_cpu_ms_per_unit,"+
	"retries,compensations,children,re_executions,resends,parked_peak,parked_slots,peak_handlers,"+
	"work_verified,census_verified,profile_sha256", ",")

// suiteRow holds the measured columns of one row. A column that is absent is written blank.
type suiteRow map[string]any

func (r suiteRow) record() ([]string, error) {
	record := make([]string, len(rowColumns))
	for i, column := range rowColumns {
		switch v := r[column].(type) {
		case nil:
		case float64:
			if math.IsNaN(v) || math.IsInf(v, 0) {
				return nil, fmt.Errorf("column %s is %v", column, v)
			}
			record[i] = strconv.FormatFloat(v, 'f', 4, 64)
		default:
			record[i] = fmt.Sprint(v)
		}
	}
	for column := range r {
		if !slices.Contains(rowColumns, column) {
			return nil, fmt.Errorf("unknown column %s", column)
		}
	}
	return record, nil
}

// maxEarlyMs covers a store with millisecond timestamps. A run that ends or a timer that fires earlier is a defect.
const maxEarlyMs = 2

// percentiles sets nearest-rank columns such as prefix+"p50"+suffix. A p99 with too few samples stays blank. It fails when a
// sample is earlier than its due time.
func (r suiteRow) percentiles(p *suiteProfile, prefix, suffix string, samples []float64, ranks ...int) error {
	if len(samples) == 0 {
		return nil
	}
	sorted := slices.Sorted(slices.Values(samples))
	if sorted[0] < -maxEarlyMs {
		return fmt.Errorf("a value of %s*%s is %.3f ms before the due time", prefix, suffix, -sorted[0])
	}
	for _, rank := range ranks {
		if rank == 99 && len(sorted) < p.Session.MinP99Samples {
			continue
		}
		r[fmt.Sprintf("%sp%d%s", prefix, rank, suffix)] = sorted[(rank*len(sorted)+99)/100-1]
	}
	return nil
}

// latency sets the run latency columns.
func (r suiteRow) latency(p *suiteProfile, samples []float64) error {
	r["samples"] = len(samples)
	if len(samples) > 0 {
		r["max_ms"] = slices.Max(samples)
	}
	return r.percentiles(p, "", "_ms", samples, 50, 95, 99)
}

func csvLine(record []string) []byte {
	var line bytes.Buffer
	w := csv.NewWriter(&line)
	_ = w.Write(record)
	w.Flush()
	return line.Bytes()
}
