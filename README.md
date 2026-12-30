# job-api: Background jobs for a Go app

**[Example](https://sornisith.github.io/example/job-api)**

Runs slow work outside the request, again after an error, and at a planned time. Jobs are saved in your SQL database, so they survive a restart and work with many servers.

## Configuration

```go
jobs := jobapi.New(jobapi.Config{DB: db.DB, Dialect: string(db.Dialect)})
jobs.Handle("welcome", func(ctx context.Context, data []byte) error {
	var in struct{ Email string }
	if err := json.Unmarshal(data, &in); err != nil {
		return err
	}
	return sendWelcome(ctx, in.Email)
})
jobs.Every("cleanup", 24*time.Hour, cleanUp) // func(ctx context.Context) error
if err := jobs.Init(); err != nil {
	log.Fatal(err)
}
defer jobs.Close(ctx)

err := jobs.Add(ctx, "welcome", map[string]string{"email": "user@example.com"})
err = jobs.AddAt(ctx, "welcome", data, time.Now().Add(time.Hour))
```

### Config

| Field | Type | Default |
| --- | --- | --- |
| `DB` | `*sql.DB` | required |
| `Dialect` | `string` | `"sqlite"`, `"postgres"`, `"mysql"` |
| `Table` | `string` | `"nz_jobs"` |
| `Workers` | `int` | `2`, jobs at the same time |
| `MaxTries` | `int` | `5`, waits 10s, 20s, 40s, 80s |
| `Timeout` | `time.Duration` | `5m`, for one try |
| `Poll` | `time.Duration` | `1s` |
| `Logger` | `*slog.Logger` | `slog.Default()` |

## Custom

```go
jobapi.Config{DB: db.DB, Workers: 10, MaxTries: 3, Table: "my_jobs"}
```

## API

- `jobapi.New(config Config) *Module`
- `(m *Module) Handle(name string, handler Handler)` before `Init`
- `(m *Module) Every(name string, interval time.Duration, run func(ctx) error)` before `Init`
- `(m *Module) Init() error`
- `(m *Module) Add(ctx, name string, data any) error`
- `(m *Module) AddAt(ctx, name string, data any, at time.Time) error`
- `(m *Module) Close(ctx) error` waits for running jobs

## Failed jobs

```sql
SELECT id, name, error FROM nz_jobs WHERE failed = 1;
UPDATE nz_jobs SET failed = 0, tries = 0, run_at = 0 WHERE id = '...'; -- run again
```

## Limits

- A job can run twice when a server stops in the middle: make handlers safe to repeat.
- `data` is saved as plain JSON: no passwords.
- `Every` runs first after one interval.
