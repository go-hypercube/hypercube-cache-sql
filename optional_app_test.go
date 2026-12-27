package sqlcache

import (
	"log/slog"
	"testing"
	"time"

	"github.com/go-hypercube/go-hypercube/app"
	"github.com/go-hypercube/go-hypercube/config"
)

// TestIndependentSQLCache keeps its own connection while the host omits shared SQL and queue.
func TestIndependentSQLCache(t *testing.T) {
	c, db := testCache(t)
	cfg, err := config.NewEnvConfigFromString("")
	must(t, err)
	a, err := app.New(&app.Options{Config: cfg, Logger: slog.Default(), Cache: c})
	must(t, err)
	if a.DB() != nil || a.Sessions() == nil {
		t.Fatal("unexpected shared providers")
	}
	must(t, a.Setup(t.Context()))
	must(t, a.Boot(t.Context()))
	data, err := a.Sessions().Create(t.Context())
	must(t, err)
	data.Put("name", "alice")
	token, err := data.Save(t.Context())
	must(t, err)
	must(t, a.Shutdown(t.Context()))
	must(t, a.Shutdown(t.Context()))
	must(t, db.PingContext(t.Context()))
	must(t, c.Set(t.Context(), "after", "usable", time.Minute))
	wantValue(t, c, "after", "usable")
	loaded, err := a.Sessions().Load(t.Context(), token)
	must(t, err)
	if v, _ := loaded.Get("name"); v != "alice" {
		t.Fatal(v)
	}
}
