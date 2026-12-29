package store

import (
	"database/sql"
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
	return &Store{DB: db}, nil
}

func (s *Store) Insert(r Request) error {
	_, err := s.DB.Exec(`INSERT INTO requests VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
		r.ID, r.App, r.Model, r.Backend, r.Machine, r.Status, r.Stream, r.PromptTokens,
		r.CompletionTokens, r.TTFBMs, r.DurationMs, r.QueueMs, r.TPS, r.Cost, r.Decision, r.Fallback, r.CreatedAt.Format(time.RFC3339Nano))
	return err
}

func (s *Store) Stats() (map[string]any, error) {
	var total, errs, pt, ct int64
	var avgDur, avgTTFB float64
	err := s.DB.QueryRow(`SELECT COUNT(*), COALESCE(SUM(status>=400),0), COALESCE(SUM(prompt_tokens),0), COALESCE(SUM(completion_tokens),0), COALESCE(AVG(duration_ms),0), COALESCE(AVG(ttfb_ms),0) FROM requests`).Scan(&total, &errs, &pt, &ct, &avgDur, &avgTTFB)
	if err != nil { return nil, err }
	rows, err := s.DB.Query(`SELECT app, model, COUNT(*), COALESCE(SUM(prompt_tokens),0), COALESCE(SUM(completion_tokens),0), COALESCE(SUM(cost),0) FROM requests GROUP BY app, model ORDER BY 3 DESC LIMIT 50`)
	if err != nil { return nil, err }
	defer rows.Close()
	type agg struct{ App, Model string; Requests, Prompt, Completion int64; Cost float64 }
	var by []agg
	for rows.Next() { var a agg; rows.Scan(&a.App, &a.Model, &a.Requests, &a.Prompt, &a.Completion, &a.Cost); by = append(by, a) }
	return map[string]any{"total": total, "errors": errs, "prompt_tokens": pt, "completion_tokens": ct, "avg_duration_ms": avgDur, "avg_ttfb_ms": avgTTFB, "by_app_model": by}, nil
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

func (s *Store) InsertGPUSample(machine string, ts time.Time, memUsed, memTotal, util, temp int, watts float64, source string) error {
	_, err := s.DB.Exec(`INSERT INTO gpu_samples VALUES(?,?,?,?,?,?,?,?)`, machine, ts.Format(time.RFC3339Nano), memUsed, memTotal, util, temp, watts, source)
	return err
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
