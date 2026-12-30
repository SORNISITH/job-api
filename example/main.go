// Demo of job-api: go run ./example, then open http://127.0.0.1:8155
package main

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"html/template"
	"log"
	"net/http"
	"sync"
	"time"

	jobapi "github.com/SORNISITH/job-api"
	themeui "github.com/SORNISITH/theme-ui"
	"github.com/gin-gonic/gin"
	_ "modernc.org/sqlite"
)

//go:embed index.html
var pageText string

var page = template.Must(template.New("page").Parse(pageText))

// entry [Private]: one finished job shown on the page.
type entry struct {
	At     time.Time `json:"at"`
	Job    string    `json:"job"`
	Result string    `json:"result"`
}

// demoJobs [Private]: keeps the finished jobs in memory.
type demoJobs struct {
	mu      sync.Mutex
	entries []entry
}

// add [Private]: records a finished job.
func (d *demoJobs) add(job, result string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.entries = append(d.entries, entry{At: time.Now(), Job: job, Result: result})
}

// list [Private]: returns the finished jobs.
func (d *demoJobs) list() []entry {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]entry(nil), d.entries...)
}

// check [Private]: stops the demo on a setup error.
func check(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func main() {
	db, err := sql.Open("sqlite", ":memory:")
	check(err)
	db.SetMaxOpenConns(1)
	done := &demoJobs{}
	jobs := jobapi.New(jobapi.Config{DB: db, Dialect: "sqlite", Poll: 50 * time.Millisecond})
	jobs.Handle("greet", func(_ context.Context, data []byte) error {
		var in struct {
			Name string `json:"name"`
		}
		if err := json.Unmarshal(data, &in); err != nil {
			return err
		}
		done.add("greet", "Hello "+in.Name)
		return nil
	})
	check(jobs.Init())
	check(jobs.Add(context.Background(), "greet", map[string]string{"name": "Dara"}))
	r := gin.New()
	check(themeui.New(themeui.Config{Router: r, Pick: func(c *gin.Context) themeui.Theme {
		name, _ := c.Cookie("theme")
		theme, _ := themeui.Find(name)
		return theme
	}}).Init())
	r.GET("/", func(c *gin.Context) {
		if name, set := c.GetQuery("theme"); set {
			if theme, ok := themeui.Find(name); ok {
				c.SetCookie("theme", theme.Name, 0, "/", "", false, true)
			} else {
				c.SetCookie("theme", "", -1, "/", "", false, true)
			}
			c.Redirect(http.StatusSeeOther, "/")
			return
		}
		name, _ := c.Cookie("theme")
		theme, _ := themeui.Find(name)
		c.Header("Content-Type", "text/html; charset=utf-8")
		if err := page.Execute(c.Writer, gin.H{"Themes": themeui.Themes, "Theme": theme}); err != nil {
			log.Print(err)
		}
	})
	r.POST("/api/jobs", func(c *gin.Context) {
		var in struct {
			Name string `json:"name"`
		}
		if err := c.ShouldBindJSON(&in); err != nil || in.Name == "" {
			c.JSON(http.StatusBadRequest, gin.H{"error": "name is required"})
			return
		}
		if err := jobs.Add(c.Request.Context(), "greet", map[string]string{"name": in.Name}); err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
			return
		}
		c.Status(http.StatusNoContent)
	})
	r.GET("/api/log", func(c *gin.Context) {
		c.JSON(http.StatusOK, done.list())
	})
	check(r.Run("127.0.0.1:8155"))
}
