// Package jobapi:
//
//	jobs := jobapi.New(jobapi.Config{DB: db.DB, Dialect: string(db.Dialect)})
//	jobs.Handle("welcome", func(ctx context.Context, data []byte) error { return sendWelcome(ctx, data) })
//	err := jobs.Init()
//	err = jobs.Add(ctx, "welcome", map[string]string{"email": "user@example.com"})
//
// Custom: Config{Workers: 5, MaxTries: 10}
package jobapi

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Handler [Public]: does one job, an error runs it again later.
type Handler func(ctx context.Context, data []byte) error

// Config [Public]: settings and dependencies.
type Config struct {
	DB       *sql.DB       // required
	Dialect  string        // "sqlite" (default) | "postgres" | "mysql"
	Table    string        // "nz_jobs" (default)
	Workers  int           // 2 (default), jobs at the same time
	MaxTries int           // 5 (default)
	Timeout  time.Duration // 5 * time.Minute (default), for one try
	Poll     time.Duration // time.Second (default)
	Logger   *slog.Logger  // slog.Default() (default)
}

// Module [Public]: job queue in the database.
type Module struct {
	config   Config
	handlers map[string]Handler
	every    map[string]time.Duration
	wake     chan struct{}
	stop     context.CancelFunc
	kill     context.CancelFunc
	workers  sync.WaitGroup
}

// job [Private]: one saved job.
type job struct {
	id, name, data string
	runAt          int64
	tries          int
}

var tableName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,50}$`)

// New [Public]: creates the module.
func New(config Config) *Module {
	if config.Dialect == "" {
		config.Dialect = "sqlite"
	}
	if config.Table == "" {
		config.Table = "nz_jobs"
	}
	if config.Workers <= 0 {
		config.Workers = 2
	}
	if config.MaxTries <= 0 {
		config.MaxTries = 5
	}
	if config.Timeout <= 0 {
		config.Timeout = 5 * time.Minute
	}
	if config.Poll <= 0 {
		config.Poll = time.Second
	}
	if config.Logger == nil {
		config.Logger = slog.Default()
	}
	return &Module{config: config, handlers: map[string]Handler{}, every: map[string]time.Duration{}, wake: make(chan struct{}, 1)}
}

// Handle [Public]: sets the function for a job name, call it before Init.
func (m *Module) Handle(name string, handler Handler) { m.handlers[name] = handler }

// Every [Public]: runs a function again and again, once for all servers, call it before Init.
func (m *Module) Every(name string, interval time.Duration, run func(ctx context.Context) error) {
	m.every[name] = interval
	m.handlers[name] = func(ctx context.Context, _ []byte) error { return run(ctx) }
}

// Init [Public]: creates the table and starts the workers.
func (m *Module) Init() error {
	if m.config.DB == nil {
		return errors.New("job-api: DB is required")
	}
	if !tableName.MatchString(m.config.Table) {
		return fmt.Errorf("job-api: wrong Table %q", m.config.Table)
	}
	if m.stop != nil {
		return errors.New("job-api: Init was already called")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := m.createTable(ctx); err != nil {
		return fmt.Errorf("job-api: create table: %w", err)
	}
	for name, interval := range m.every {
		if interval < time.Second {
			return fmt.Errorf("job-api: interval of %q must be 1 second or more", name)
		}
		if err := m.addEvery(ctx, name, interval); err != nil {
			return fmt.Errorf("job-api: add %q: %w", name, err)
		}
	}
	run, kill := context.WithCancel(context.Background())
	poll, stop := context.WithCancel(run)
	m.kill, m.stop = kill, stop
	if len(m.handlers) > 0 {
		for range m.config.Workers {
			m.workers.Go(func() { m.work(poll, run) })
		}
	}
	return nil
}

// Close [Public]: waits for running jobs, stops them when ctx ends.
func (m *Module) Close(ctx context.Context) error {
	if m.stop == nil {
		return nil
	}
	m.stop()
	defer m.kill()
	done := make(chan struct{})
	go func() { m.workers.Wait(); close(done) }()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Add [Public]: saves a job to run now, data is saved as JSON.
func (m *Module) Add(ctx context.Context, name string, data any) error {
	return m.AddAt(ctx, name, data, time.Now())
}

// AddAt [Public]: saves a job to run at a time.
func (m *Module) AddAt(ctx context.Context, name string, data any, at time.Time) error {
	if _, ok := m.handlers[name]; !ok {
		return fmt.Errorf("job-api: no Handle for %q", name)
	}
	body, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("job-api: %w", err)
	}
	if err := m.insert(ctx, rand.Text(), name, string(body), at); err != nil {
		return fmt.Errorf("job-api: add %q: %w", name, err)
	}
	select {
	case m.wake <- struct{}{}:
	default:
	}
	return nil
}

// insert [Private]: saves one job.
func (m *Module) insert(ctx context.Context, id, name, data string, at time.Time) error {
	_, err := m.exec(ctx, "INSERT INTO {t} (id, name, data, run_at, tries, failed, error) VALUES (?, ?, ?, ?, 0, 0, '')", id, name, data, at.UnixMilli())
	return err
}

// addEvery [Private]: saves a repeating job when it is missing.
func (m *Module) addEvery(ctx context.Context, name string, interval time.Duration) error {
	id := "every:" + name
	exists := func() (bool, error) {
		var count int
		err := m.config.DB.QueryRowContext(ctx, m.sql("SELECT COUNT(*) FROM {t} WHERE id = ?"), id).Scan(&count)
		return count > 0, err
	}
	next := time.Now().Add(interval)
	if found, err := exists(); err != nil {
		return err
	} else if found {
		// A shorter interval counts at once, tries = 0 leaves a running job alone.
		_, err := m.exec(ctx, "UPDATE {t} SET run_at = ? WHERE id = ? AND tries = 0 AND run_at > ?", next.UnixMilli(), id, next.UnixMilli())
		return err
	}
	err := m.insert(ctx, id, name, "null", next)
	if err == nil {
		return nil
	}
	// Another server added it at the same time.
	if found, _ := exists(); found {
		return nil
	}
	return err
}

// work [Private]: runs jobs until poll ends.
func (m *Module) work(poll, run context.Context) {
	for poll.Err() == nil {
		found, err := m.next(run)
		if err != nil {
			m.config.Logger.Error("job-api: read jobs failed", "error", err)
		}
		if found && err == nil {
			continue
		}
		select {
		case <-poll.Done():
		case <-m.wake:
		case <-time.After(m.config.Poll):
		}
	}
}

// next [Private]: takes one job that is due and runs it.
func (m *Module) next(ctx context.Context) (bool, error) {
	names := make([]any, 0, len(m.handlers)+1)
	names = append(names, time.Now().UnixMilli())
	for name := range m.handlers {
		names = append(names, name)
	}
	marks := strings.TrimSuffix(strings.Repeat("?, ", len(m.handlers)), ", ")
	var j job
	err := m.config.DB.QueryRowContext(ctx, m.sql("SELECT id, name, data, run_at, tries FROM {t} WHERE failed = 0 AND run_at <= ? AND name IN ("+marks+") ORDER BY run_at LIMIT 1"), names...).
		Scan(&j.id, &j.name, &j.data, &j.runAt, &j.tries)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	// Moves run_at, so only one worker gets the job and it comes back after a crash.
	lease := time.Now().Add(m.config.Timeout + time.Minute).UnixMilli()
	taken, err := m.exec(ctx, "UPDATE {t} SET run_at = ?, tries = tries + 1 WHERE id = ? AND run_at = ? AND failed = 0", lease, j.id, j.runAt)
	if err != nil || taken == 0 {
		return true, err
	}
	j.runAt = lease
	j.tries++
	if j.tries > m.config.MaxTries {
		err = errors.New("the server stopped during the last try")
	} else {
		err = m.call(ctx, j)
	}
	return true, m.finish(j, err)
}

// call [Private]: runs the handler, a panic becomes an error.
func (m *Module) call(ctx context.Context, j job) (err error) {
	ctx, cancel := context.WithTimeout(ctx, m.config.Timeout)
	defer cancel()
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic: %v", r)
		}
	}()
	return m.handlers[j.name](ctx, []byte(j.data))
}

// finish [Private]: deletes a done job, plans the next try or marks it as failed.
func (m *Module) finish(j job, jobErr error) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	interval, repeats := m.every[j.name]
	repeats = repeats && j.id == "every:"+j.name
	message := ""
	if jobErr != nil {
		message = strings.ReplaceAll(strings.ToValidUTF8(jobErr.Error(), "?"), "\x00", "?") // PostgreSQL refuses these
		if runes := []rune(message); len(runes) > 1000 {
			message = string(runes[:1000])
		}
	}
	last := j.tries >= m.config.MaxTries
	var err error
	switch {
	case jobErr != nil && !last:
		wait := 5 * time.Second << min(j.tries, 10)
		m.config.Logger.Warn("job-api: job failed, will try again", "job", j.name, "id", j.id, "try", j.tries, "in", wait, "error", message)
		_, err = m.exec(ctx, "UPDATE {t} SET run_at = ?, error = ? WHERE id = ? AND run_at = ?", time.Now().Add(wait).UnixMilli(), message, j.id, j.runAt)
	case repeats:
		if jobErr != nil {
			m.config.Logger.Error("job-api: job failed until the next time", "job", j.name, "error", message)
		}
		_, err = m.exec(ctx, "UPDATE {t} SET run_at = ?, tries = 0, error = ? WHERE id = ? AND run_at = ?", time.Now().Add(interval).UnixMilli(), message, j.id, j.runAt)
	case jobErr != nil:
		m.config.Logger.Error("job-api: job failed for the last time", "job", j.name, "id", j.id, "error", message)
		_, err = m.exec(ctx, "UPDATE {t} SET failed = 1, error = ? WHERE id = ? AND run_at = ?", message, j.id, j.runAt)
	default:
		_, err = m.exec(ctx, "DELETE FROM {t} WHERE id = ? AND run_at = ?", j.id, j.runAt)
	}
	return err
}

// createTable [Private]: creates the table and its index.
func (m *Module) createTable(ctx context.Context) error {
	index := ""
	if m.config.Dialect == "mysql" {
		index = ", INDEX {t}_due (failed, run_at)"
	}
	text := "TEXT"
	if m.config.Dialect == "mysql" {
		text = "MEDIUMTEXT"
	}
	_, err := m.exec(ctx, "CREATE TABLE IF NOT EXISTS {t} (id VARCHAR(150) PRIMARY KEY, name VARCHAR(100) NOT NULL, data "+text+" NOT NULL, run_at BIGINT NOT NULL, tries INTEGER NOT NULL, failed INTEGER NOT NULL, error "+text+" NOT NULL"+index+")")
	if err != nil || m.config.Dialect == "mysql" {
		return err
	}
	_, err = m.exec(ctx, "CREATE INDEX IF NOT EXISTS {t}_due ON {t} (failed, run_at)")
	return err
}

// exec [Private]: runs a statement and returns the number of changed rows.
func (m *Module) exec(ctx context.Context, query string, args ...any) (int64, error) {
	result, err := m.config.DB.ExecContext(ctx, m.sql(query), args...)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

// sql [Private]: sets the table name and the placeholders of the database.
func (m *Module) sql(query string) string {
	query = strings.ReplaceAll(query, "{t}", m.config.Table)
	if m.config.Dialect != "postgres" {
		return query
	}
	for n := 1; strings.Contains(query, "?"); n++ {
		query = strings.Replace(query, "?", "$"+strconv.Itoa(n), 1)
	}
	return query
}
