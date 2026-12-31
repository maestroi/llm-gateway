package store

import (
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"time"

	_ "modernc.org/sqlite"
)

type Request struct {
	ID, App, Model, Backend, Machine string
	Status, Stream                  int
	PromptTokens, CompletionTokens  int
	TTFBMs, DurationMs, QueueMs     int64
	TPS                             float64
	Cost                            float64
	Decision, Fallback              string
	CreatedAt                      time.Time
}

type Store struct{ DB *sql.DB }

func Open(path string) (*Store, error) {
	if dir := filepath.Dir(path); dir != "." && dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil { return nil, err }
	}
	db, err := sql.Open("sqlite", path+"?_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)")
	if err != nil { return nil, err }
	db.SetMaxOpenConns(1)
	_, err = db.Exec(`CREATE TABLE IF NOT EXISTS requests(
		id TEXT PRIMARY KEY, app TEXT, model TEXT, backend TEXT, machine TEXT,
		status INT, stream INT, prompt_tokens INT, completion_tokens INT,
		ttfb_ms INT, duration_ms INT, queue_ms INT, tps REAL, cost REAL,
		decision TEXT, fallback TEXT, created_at TEXT)`)
	if err != nil { return nil, err }
	_, err = db.Exec(`CREATE TABLE IF NOT EXISTS gpu_samples(
		machine TEXT, ts TEXT, mem_used_mb INT, mem_total_mb INT, util INT, temp_c INT, watts REAL, source TEXT)`)
	if err != nil { return nil, err }
	_, err = db.Exec(`CREATE TABLE IF NOT EXISTS state(k TEXT PRIMARY KEY, v TEXT)`)
	if err != nil { return nil, err }
	_, err = db.Exec(`CREATE TABLE IF NOT EXISTS api_keys(
		name TEXT PRIMARY KEY, hash TEXT, policy TEXT, models TEXT, rate_per_min INT)`)
	return &Store{DB: db}, nil
}

type APIKeyRecord struct {
	Name string; Hash string; Policy string; Models []string; RatePerMin int
}

func (s *Store) UpsertKey(r APIKeyRecord) error {
	models, _ := json.Marshal(r.Models)
	_, err := s.DB.Exec(`INSERT INTO api_keys VALUES(?,?,?,?,?) ON CONFLICT(name) DO UPDATE SET hash=excluded.hash, policy=excluded.policy, models=excluded.models, rate_per_min=excluded.rate_per_min`,
		r.Name, r.Hash, r.Policy, string(models), r.RatePerMin)
	return err
}
func (s *Store) DeleteKey(name string) (bool, error) {
	res, err := s.DB.Exec(`DELETE FROM api_keys WHERE name=?`, name)
	if err != nil { return false, err }
	n, _ := res.RowsAffected(); return n > 0, nil
}
func (s *Store) ListKeys() ([]APIKeyRecord, error) {
	rows, err := s.DB.Query(`SELECT name, hash, policy, models, rate_per_min FROM api_keys ORDER BY name`)
	if err != nil { return nil, err }
	defer rows.Close()
	var out []APIKeyRecord
	for rows.Next() {
		var r APIKeyRecord; var models string
		if err := rows.Scan(&r.Name, &r.Hash, &r.Policy, &models, &r.RatePerMin); err != nil { return nil, err }
		_ = json.Unmarshal([]byte(models), &r.Models)
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *Store) Insert(r Request) error {
	_, err := s.DB.Exec(`INSERT INTO requests VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		r.ID, r.App, r.Model, r.Backend, r.Machine, r.Status, r.Stream, r.PromptTokens,
		r.CompletionTokens, r.TTFBMs, r.DurationMs, r.QueueMs, r.TPS, r.Cost, r.Decision, r.Fallback, r.CreatedAt.Format(time.RFC3339Nano))
	return err
}

func (s *Store) Stats(since time.Time) (map[string]any, error) {
	var total, errs, pt, ct int64
	var avgDur, avgTTFB, avgTPS, avgQueue float64
	q := `SELECT COUNT(*), COALESCE(SUM(status>=400),0), COALESCE(SUM(prompt_tokens),0), COALESCE(SUM(completion_tokens),0), COALESCE(AVG(duration_ms),0), COALESCE(AVG(ttfb_ms),0), COALESCE(AVG(CASE WHEN tps>0 THEN tps END),0), COALESCE(AVG(queue_ms),0) FROM requests`
	q2 := `SELECT app, model, COUNT(*), COALESCE(SUM(prompt_tokens),0), COALESCE(SUM(completion_tokens),0), COALESCE(SUM(cost),0), COALESCE(AVG(CASE WHEN tps>0 THEN tps END),0) FROM requests GROUP BY app, model ORDER BY 3 DESC LIMIT 50`
	var args []any
	if !since.IsZero() { q += ` WHERE created_at >= ?`; q2 = `SELECT app, model, COUNT(*), COALESCE(SUM(prompt_tokens),0), COALESCE(SUM(completion_tokens),0), COALESCE(SUM(cost),0), COALESCE(AVG(CASE WHEN tps>0 THEN tps END),0) FROM requests WHERE created_at >= ? GROUP BY app, model ORDER BY 3 DESC LIMIT 50`; args = append(args, since.Format(time.RFC3339Nano)) }
	err := s.DB.QueryRow(q, args...).Scan(&total, &errs, &pt, &ct, &avgDur, &avgTTFB, &avgTPS, &avgQueue)
	if err != nil { return nil, err }
	rows, err := s.DB.Query(q2, args...)
	if err != nil { return nil, err }
	defer rows.Close()
	type agg struct{ App, Model string; Requests, Prompt, Completion int64; Cost float64; AvgTPS float64 }
	var by []agg
	for rows.Next() { var a agg; rows.Scan(&a.App, &a.Model, &a.Requests, &a.Prompt, &a.Completion, &a.Cost, &a.AvgTPS); by = append(by, a) }
	return map[string]any{"total": total, "errors": errs, "prompt_tokens": pt, "completion_tokens": ct, "avg_duration_ms": avgDur, "avg_ttfb_ms": avgTTFB, "avg_queue_ms": avgQueue, "avg_tps": avgTPS, "by_app_model": by}, nil
}

func (s *Store) Recent(n int) ([]Request, error) {
	rows, err := s.DB.Query(`SELECT id,app,model,backend,machine,status,stream,prompt_tokens,completion_tokens,ttfb_ms,duration_ms,queue_ms,tps,cost,decision,fallback,created_at FROM requests ORDER BY created_at DESC LIMIT ?`, n)
	if err != nil { return nil, err }
	defer rows.Close()
	var out []Request
	for rows.Next() {
		var r Request; var ts string
		rows.Scan(&r.ID, &r.App, &r.Model, &r.Backend, &r.Machine, &r.Status, &r.Stream, &r.PromptTokens, &r.CompletionTokens, &r.TTFBMs, &r.DurationMs, &r.QueueMs, &r.TPS, &r.Cost, &r.Decision, &r.Fallback, &ts)
		r.CreatedAt, _ = time.Parse(time.RFC3339Nano, ts)
		out = append(out, r)
	}
	return out, nil
}

// LastUsedByBackend returns the most recent created_at per backend, so
// idle timers survive a gateway restart (LastUsed is otherwise in-memory).
func (s *Store) LastUsedByBackend() (map[string]time.Time, error) {
	rows, err := s.DB.Query(`SELECT backend, MAX(created_at) FROM requests GROUP BY backend`)
	if err != nil { return nil, err }
	defer rows.Close()
	out := map[string]time.Time{}
	for rows.Next() {
		var b, ts string
		if rows.Scan(&b, &ts) == nil { if t, err := time.Parse(time.RFC3339Nano, ts); err == nil { out[b] = t } }
	}
	return out, rows.Err()
}

func (s *Store) InsertGPUSample(machine string, ts time.Time, memUsed, memTotal, util, temp int, watts float64, source string) error {
	_, err := s.DB.Exec(`INSERT INTO gpu_samples VALUES(?,?,?,?,?,?,?,?)`, machine, ts.Format(time.RFC3339Nano), memUsed, memTotal, util, temp, watts, source)
	return err
}

type GPUSample struct {
	Machine string `json:"machine"`; TS time.Time `json:"ts"`
	MemUsedMB int `json:"mem_used_mb"`; MemTotalMB int `json:"mem_total_mb"`; Util int `json:"util"`; TempC int `json:"temp_c"`
	Watts float64 `json:"watts"`; Source string `json:"source"`
}

func (s *Store) GPUHistory(machine string, since time.Time, limit int) ([]GPUSample, error) {
	if limit <= 0 || limit > 500 { limit = 120 }
	rows, err := s.DB.Query(`SELECT machine, ts, mem_used_mb, mem_total_mb, util, temp_c, watts, source FROM gpu_samples WHERE machine=? AND ts>=? ORDER BY ts DESC LIMIT ?`, machine, since.Format(time.RFC3339Nano), limit)
	if err != nil { return nil, err }
	defer rows.Close()
	var out []GPUSample
	for rows.Next() { var g GPUSample; var ts string; if rows.Scan(&g.Machine, &ts, &g.MemUsedMB, &g.MemTotalMB, &g.Util, &g.TempC, &g.Watts, &g.Source) == nil { g.TS, _ = time.Parse(time.RFC3339Nano, ts); out = append(out, g) } }
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 { out[i], out[j] = out[j], out[i] }
	return out, nil
}

// Prune deletes requests and gpu_samples older than before; returns rows deleted.
func (s *Store) Prune(before time.Time) (int64, int64, error) {
	cut := before.Format(time.RFC3339Nano)
	r1, err := s.DB.Exec(`DELETE FROM requests WHERE created_at < ?`, cut); if err != nil { return 0, 0, err }
	r2, err := s.DB.Exec(`DELETE FROM gpu_samples WHERE ts < ?`, cut); if err != nil { return 0, 0, err }
	n1, _ := r1.RowsAffected(); n2, _ := r2.RowsAffected()
	return n1, n2, nil
}

func (s *Store) SetState(k, v string) error {
	_, err := s.DB.Exec(`INSERT INTO state VALUES(?,?) ON CONFLICT(k) DO UPDATE SET v=excluded.v`, k, v)
	return err
}
func (s *Store) GetState(k string) (string, bool) {
	var v string
	err := s.DB.QueryRow(`SELECT v FROM state WHERE k=?`, k).Scan(&v)
	return v, err == nil
}
