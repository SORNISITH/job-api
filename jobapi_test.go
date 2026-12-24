package jobapi

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

func openDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "jobs.db")+"?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return db
}

func start(t *testing.T, m *Module) {
	t.Helper()
	if err := m.Init(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { m.Close(context.Background()) })
}

func until(t *testing.T, ok func() bool) {
	t.Helper()
	for range 500 {
		if ok() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("waited 5 seconds")
}

func count(db *sql.DB, where string) (n int) {
	_ = db.QueryRow("SELECT COUNT(*) FROM nz_jobs WHERE " + where).Scan(&n)
	return n
}

func due(t *testing.T, db *sql.DB) {
	t.Helper()
	if _, err := db.Exec("UPDATE nz_jobs SET run_at = 0"); err != nil {
		t.Fatal(err)
	}
}

func TestEveryJobRunsOnceWithTwoServers(t *testing.T) {
	db := openDB(t)
	var mu sync.Mutex
	runs := map[string]int{}
	var servers []*Module
	for range 2 {
		m := New(Config{DB: db, Workers: 4, Poll: 10 * time.Millisecond})
		m.Handle("x", func(_ context.Context, data []byte) error {
			mu.Lock()
			defer mu.Unlock()
			runs[string(data)]++
			return nil
		})
		start(t, m)
		servers = append(servers, m)
	}
	for i := range 40 {
		if err := servers[i%2].Add(context.Background(), "x", i); err != nil {
			t.Fatal(err)
		}
	}
	until(t, func() bool { mu.Lock(); defer mu.Unlock(); return len(runs) == 40 && count(db, "1=1") == 0 })
	for data, n := range runs {
		if n != 1 {
			t.Errorf("job %s ran %d times", data, n)
		}
	}
}

func TestTriesAgainThenFails(t *testing.T) {
	db := openDB(t)
	var runs atomic.Int32
	m := New(Config{DB: db, MaxTries: 2, Poll: 10 * time.Millisecond})
	m.Handle("bad", func(context.Context, []byte) error {
		if runs.Add(1) == 1 {
			panic("first")
		}
		return errors.New("second")
	})
	start(t, m)
	if err := m.Add(context.Background(), "bad", nil); err != nil {
		t.Fatal(err)
	}
	until(t, func() bool { return count(db, "error = 'panic: first' AND failed = 0") == 1 })
	if count(db, "run_at > 0") != 1 || runs.Load() != 1 {
		t.Fatal("no waiting time before the second try")
	}
	due(t, db)
	until(t, func() bool { return count(db, "error = 'second' AND failed = 1") == 1 })
	due(t, db)
	time.Sleep(100 * time.Millisecond)
	if runs.Load() != 2 {
		t.Fatalf("ran %d times, want 2", runs.Load())
	}
}

func TestJobComesBackAfterCrash(t *testing.T) {
	db := openDB(t)
	var runs atomic.Int32
	m := New(Config{DB: db, MaxTries: 3, Poll: 10 * time.Millisecond})
	m.Handle("x", func(context.Context, []byte) error { runs.Add(1); return nil })
	start(t, m)
	if _, err := db.Exec("INSERT INTO nz_jobs VALUES ('crashed', 'x', 'null', 1, 1, 0, ''), ('gone', 'x', 'null', 1, 3, 0, '')"); err != nil {
		t.Fatal(err)
	}
	until(t, func() bool { return count(db, "id = 'crashed'") == 0 && count(db, "id = 'gone' AND failed = 1") == 1 })
	if runs.Load() != 1 {
		t.Fatalf("ran %d times, want 1", runs.Load())
	}
}

func TestEveryAndAddAt(t *testing.T) {
	db := openDB(t)
	var runs, later atomic.Int32
	for range 2 {
		m := New(Config{DB: db, Poll: 10 * time.Millisecond})
		m.Every("clean", time.Hour, func(context.Context) error { runs.Add(1); return nil })
		m.Handle("later", func(context.Context, []byte) error { later.Add(1); return nil })
		start(t, m)
		if err := m.AddAt(context.Background(), "later", nil, time.Now().Add(time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(50 * time.Millisecond)
	if runs.Load() != 0 || later.Load() != 0 || count(db, "id = 'every:clean'") != 1 {
		t.Fatal("ran too early, or saved twice")
	}
	due(t, db)
	until(t, func() bool {
		return runs.Load() == 1 && later.Load() == 2 && count(db, "tries = 0 AND run_at > 0") == 1
	})
}

func TestCloseWaits(t *testing.T) {
	db := openDB(t)
	started, done := make(chan bool), atomic.Bool{}
	m := New(Config{DB: db, Poll: 10 * time.Millisecond})
	m.Handle("slow", func(context.Context, []byte) error {
		started <- true
		time.Sleep(100 * time.Millisecond)
		done.Store(true)
		return nil
	})
	start(t, m)
	if err := m.Add(context.Background(), "slow", nil); err != nil {
		t.Fatal(err)
	}
	<-started
	if err := m.Close(context.Background()); err != nil || !done.Load() || count(db, "1=1") != 0 {
		t.Fatalf("err %v, done %v", err, done.Load())
	}
}

func TestWrongUse(t *testing.T) {
	if New(Config{}).Init() == nil || New(Config{DB: openDB(t), Table: "a; DROP"}).Init() == nil {
		t.Fatal("wrong Config works")
	}
	m := New(Config{DB: openDB(t)})
	start(t, m)
	if m.Add(context.Background(), "unknown", nil) == nil {
		t.Fatal("a job without a handler was saved")
	}
}

func TestPostgresPlaceholders(t *testing.T) {
	if got := New(Config{Dialect: "postgres"}).sql("UPDATE {t} SET a = ? WHERE b = ?"); got != "UPDATE nz_jobs SET a = $1 WHERE b = $2" {
		t.Fatal(got)
	}
}

func TestShorterInterval(t *testing.T) {
	db := openDB(t)
	run := func(context.Context) error { return nil }
	for _, interval := range []time.Duration{30 * 24 * time.Hour, time.Hour, 48 * time.Hour} {
		m := New(Config{DB: db})
		m.Every("clean", interval, run)
		start(t, m)
	}
	var at int64
	if err := db.QueryRow("SELECT run_at FROM nz_jobs").Scan(&at); err != nil || time.Until(time.UnixMilli(at)) > time.Hour {
		t.Fatalf("next run in %s, err %v", time.Until(time.UnixMilli(at)), err)
	}
}
