package sqlcache

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sync"
	"testing"
	"time"

	"github.com/go-co-op/gocron/v2"
	"github.com/go-hypercube/go-hypercube/cache"
	"github.com/go-hypercube/go-hypercube/database"
	"github.com/go-hypercube/go-hypercube/scheduler"
	"github.com/google/uuid"
)

// actorCommand is one pipe-framed operation on an independent client process.
type actorCommand struct {
	// Op selects acquisition, mutation, or scheduled callback execution.
	Op string
	// Key names the resource, scoped to the parent test.
	Key string
	// TTL supplies milliseconds for acquisition or renewal.
	TTL int64
}

// actorReply reports only portable ownership outcomes.
type actorReply struct {
	// Result is ok, held, lost, or a backend error message.
	Result string
}

// actorResult normalizes errors while retaining unexpected backend failures.
func actorResult(err error) string {
	if err == nil {
		return "ok"
	}
	if errors.Is(err, cache.ErrLockHeld) {
		return "held"
	}
	if errors.Is(err, cache.ErrLockLost) {
		return "lost"
	}
	return err.Error()
}

// TestLiveLockActor runs only in a child process, with a separately constructed
// backend client. Its parent owns cancellation, pipes, termination, and Wait.
func TestLiveLockActor(t *testing.T) {
	if os.Getenv("HC_LOCK_ACTOR") != "1" {
		t.Skip("process actor")
	}
	if os.Getenv("HC_LOCK_FAIL_ACTOR") == "1" {
		t.Error("injected child test failure")
		return
	}
	store := processCache(t)
	locks := make(map[string]cache.Lock)
	scanner := bufio.NewScanner(os.Stdin)
	encoder := json.NewEncoder(os.Stdout)
	var sc *scheduler.Scheduler
	var stop chan struct{}
	var completed chan error
	defer func() {
		if sc != nil {
			if err := sc.Shutdown(); err != nil {
				t.Error(err)
			}
		}
	}()
	for scanner.Scan() {
		var command actorCommand
		if err := json.Unmarshal(scanner.Bytes(), &command); err != nil {
			t.Fatal(err)
		}
		key := os.Getenv("HC_LOCK_SCOPE") + ":" + command.Key
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		var err error
		switch command.Op {
		case "acquire":
			var l cache.Lock
			l, err = store.Lock(ctx, key, time.Duration(command.TTL)*time.Millisecond)
			if err == nil {
				locks[command.Key] = l
			} else if l != nil {
				t.Fatal("failed acquire returned ownership")
			}
		case "renew":
			if l := locks[command.Key]; l != nil {
				err = l.Renew(ctx, time.Duration(command.TTL)*time.Millisecond)
			} else {
				err = cache.ErrLockLost
			}
		case "release":
			if l := locks[command.Key]; l != nil {
				err = l.Release(ctx)
			} else {
				err = cache.ErrLockLost
			}
		case "schedule":
			if sc != nil {
				if shutdownErr := sc.Shutdown(); shutdownErr != nil {
					t.Fatal(shutdownErr)
				}
			}
			sc, err = scheduler.New()
			if err != nil {
				t.Fatal(err)
			}
			started := make(chan struct{})
			stop = make(chan struct{})
			completed = make(chan error, 1)
			var j gocron.Job
			j, err = sc.Schedule("0 0 1 1 *", func(ctx context.Context) error {
				close(started)
				select {
				case <-stop:
				case <-ctx.Done():
				}
				// Return nil deliberately: the wrapper must still report local TTL loss.
				return nil
			}, scheduler.JobConfig{Name: command.Key, Namespace: "process-test", Lock: &scheduler.LockConfig{Cache: store, TTL: time.Duration(command.TTL) * time.Millisecond, Key: key}, Options: []gocron.JobOption{gocron.WithEventListeners(
				gocron.AfterJobRuns(func(uuid.UUID, string) { completed <- nil }),
				gocron.AfterJobRunsWithError(func(_ uuid.UUID, _ string, err error) { completed <- err }),
			)}})
			if err == nil {
				sc.Start()
				err = j.RunNow()
			}
			if err == nil {
				select {
				case <-started:
				case err = <-completed:
				case <-ctx.Done():
					err = ctx.Err()
				}
			}
		case "finish":
			close(stop)
			select {
			case err = <-completed:
			case <-ctx.Done():
				err = ctx.Err()
			}
		case "await":
			select {
			case err = <-completed:
			case <-ctx.Done():
				err = ctx.Err()
			}
		default:
			err = fmt.Errorf("unknown actor command %q", command.Op)
		}
		cancel()
		if err := encoder.Encode(actorReply{Result: actorResult(err)}); err != nil {
			t.Fatal(err)
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
}

// lockActor owns a child process and its pipe protocol.
type lockActor struct {
	// command is reaped exactly once.
	command *exec.Cmd
	// cancel bounds actor lifetime, including blocked reads and writes.
	cancel context.CancelFunc
	// input feeds framed commands.
	input io.WriteCloser
	// output reads framed replies.
	output *json.Decoder
	// stdout retains the pipe for draining the test runner's final output.
	stdout io.ReadCloser
	// stderr names the test-owned diagnostics file.
	stderr string
	// test reports race output even for intentionally killed crash actors.
	test *testing.T
	// once serializes process cleanup.
	once sync.Once
}

// startLockActor creates a fresh test-binary process with its own backend client.
func startLockActor(t *testing.T) *lockActor {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestLiveLockActor$")
	command.Env = append(os.Environ(), "HC_LOCK_ACTOR=1")
	stderr, err := os.CreateTemp(t.TempDir(), "actor-stderr-")
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := stderr.Close(); err != nil {
			t.Error(err)
		}
	})
	command.Stderr = stderr
	input, err := command.StdinPipe()
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	output, err := command.StdoutPipe()
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	if err := command.Start(); err != nil {
		cancel()
		t.Fatal(err)
	}
	actor := &lockActor{command: command, cancel: cancel, input: input, output: json.NewDecoder(output), stdout: output, stderr: stderr.Name(), test: t}
	t.Cleanup(func() {
		if err := actor.finish(); err != nil {
			t.Error(err)
		}
	})
	return actor
}

// stop terminates and reaps the child, including crash-recovery actors.
func (a *lockActor) stop() {
	a.once.Do(func() {
		a.cancel()
		_ = a.input.Close()
		_ = a.command.Wait()
		diagnostics, _ := os.ReadFile(a.stderr)
		if bytes.Contains(diagnostics, []byte("WARNING: DATA RACE")) {
			a.test.Errorf("crash actor race: %s", diagnostics)
		}
	})
}

// finish closes input, waits for bounded graceful exit, and surfaces child errors.
// A prior explicit crash or finish already owns cleanup and returns nil here.
func (a *lockActor) finish() error {
	var result error
	a.once.Do(func() {
		_ = a.input.Close()
		tail, _ := io.ReadAll(io.LimitReader(io.MultiReader(a.output.Buffered(), a.stdout), 1<<20))
		err := a.command.Wait()
		a.cancel()
		diagnostics, _ := os.ReadFile(a.stderr)
		if err != nil || bytes.Contains(diagnostics, []byte("WARNING: DATA RACE")) {
			result = fmt.Errorf("lock actor failed: %v; output: %s; stderr: %s", err, tail, diagnostics)
		}
	})
	return result
}

// ask exchanges one operation with the actor. Process timeout bounds pipe waits.
func (a *lockActor) ask(command actorCommand) (string, error) {
	if err := json.NewEncoder(a.input).Encode(command); err != nil {
		return "", err
	}
	var reply actorReply
	if err := a.output.Decode(&reply); err != nil {
		return "", err
	}
	return reply.Result, nil
}

// expect requires an acknowledged backend outcome from the independent actor.
func (a *lockActor) expect(t *testing.T, op, key string, ttl int64, want string) {
	t.Helper()
	got, err := a.ask(actorCommand{Op: op, Key: key, TTL: ttl})
	if err != nil {
		t.Fatalf("%s %s: %v", op, key, err)
	}
	if got != want {
		t.Fatalf("%s %s = %q, want %q", op, key, got, want)
	}
}

// processScope assigns unique keys to this process group and cleans up only them.
func processScope(t *testing.T) *Cache {
	t.Helper()
	t.Setenv("HC_LOCK_SCOPE", "process-lock:"+rand.Text())
	c := processCache(t)
	t.Cleanup(func() { cleanupProcessLocks(t, c) })
	return c
}

// TestLiveLockProcesses verifies independent-process exclusion, crash recovery,
// and stale mutations while replacement ownership is still held.
func TestLiveLockProcesses(t *testing.T) {
	forLiveLockBackend(t, func(t *testing.T) {
		t.Helper()
		c := processScope(t)
		first, second := startLockActor(t), startLockActor(t)
		actors := []*lockActor{first, second, startLockActor(t)}
		type result struct {
			actor   *lockActor
			outcome string
			err     error
		}
		results := make(chan result, len(actors))
		start := make(chan struct{})
		var wg sync.WaitGroup
		for _, actor := range actors {
			wg.Go(func() {
				<-start
				got, err := actor.ask(actorCommand{Op: "acquire", Key: "race", TTL: 5000})
				results <- result{actor, got, err}
			})
		}
		close(start)
		wg.Wait()
		close(results)
		wins := 0
		for result := range results {
			if result.err != nil {
				t.Fatal(result.err)
			}
			if result.outcome == "ok" {
				wins++
				result.actor.expect(t, "release", "race", 0, "ok")
			} else if result.outcome != "held" {
				t.Fatal(result.outcome)
			}
		}
		if wins != 1 {
			t.Fatalf("concurrent process winners = %d", wins)
		}
		first.expect(t, "acquire", "key", 5000, "ok")
		second.expect(t, "acquire", "key", 5000, "held")
		first.expect(t, "release", "key", 0, "ok")
		second.expect(t, "acquire", "key", 5000, "ok")
		second.expect(t, "release", "key", 0, "ok")
		doomed := startLockActor(t)
		doomed.expect(t, "acquire", "crash", 150, "ok")
		doomed.stop()
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		ticker := time.NewTicker(5 * time.Millisecond)
		defer ticker.Stop()
		for {
			got, err := second.ask(actorCommand{Op: "acquire", Key: "crash", TTL: 5000})
			if err != nil {
				t.Fatal(err)
			}
			if got == "ok" {
				break
			}
			if got != "held" {
				t.Fatal(got)
			}
			select {
			case <-ctx.Done():
				t.Fatal("crash ownership never expired")
			case <-ticker.C:
			}
		}
		second.expect(t, "release", "crash", 0, "ok")
		first.expect(t, "acquire", "stale", 5000, "ok")
		expireProcessLock(t, c, "stale")
		second.expect(t, "acquire", "stale", 5000, "ok")
		first.expect(t, "release", "stale", 0, "lost")
		assertProcessHeld(t, c, "stale")
		first.expect(t, "renew", "stale", 5000, "lost")
		assertProcessHeld(t, c, "stale")
		second.expect(t, "release", "stale", 0, "ok")
	})
}

// assertProcessHeld proves stale mutations did not disturb replacement ownership.
func assertProcessHeld(t *testing.T, c *Cache, key string) {
	t.Helper()
	l, err := c.Lock(t.Context(), os.Getenv("HC_LOCK_SCOPE")+":"+key, time.Minute)
	if l != nil || !errors.Is(err, cache.ErrLockHeld) {
		t.Fatalf("replacement ownership = %v, %v", l, err)
	}
}

// TestLiveScheduledCacheLock proves independent schedulers coordinate callbacks,
// cancel cooperatively at local TTL, and discover forced replacement on release.
func TestLiveScheduledCacheLock(t *testing.T) {
	forLiveLockBackend(t, func(t *testing.T) {
		t.Helper()
		c := processScope(t)
		first, second := startLockActor(t), startLockActor(t)
		first.expect(t, "schedule", "scheduled", 5000, "ok")
		second.expect(t, "schedule", "scheduled", 5000, "held")
		first.expect(t, "finish", "", 0, "ok")
		second.expect(t, "schedule", "scheduled", 5000, "ok")
		second.expect(t, "finish", "", 0, "ok")
		first.expect(t, "schedule", "ttl", 100, "ok")
		first.expect(t, "await", "", 0, "lost")
		first.expect(t, "schedule", "replacement", 5000, "ok")
		expireProcessLock(t, c, "replacement")
		second.expect(t, "acquire", "replacement", 5000, "ok")
		first.expect(t, "finish", "", 0, "lost")
		assertProcessHeld(t, c, "replacement")
		second.expect(t, "release", "replacement", 0, "ok")
	})
}

// forLiveLockBackend exercises both real shared SQL dialects with independent processes.
func forLiveLockBackend(t *testing.T, run func(*testing.T)) {
	t.Helper()
	for _, driver := range []string{"pgx", "mysql"} {
		t.Run(driver, func(t *testing.T) {
			env := "POSTGRES_DSN"
			if driver == "mysql" {
				env = "MYSQL_DSN"
			}
			if os.Getenv(env) == "" {
				t.Skip("set " + env)
			}
			t.Setenv("HC_LOCK_SQL_DRIVER", driver)
			run(t)
		})
	}
}

// processCache creates an independent SQL pool in the test's storage scope.
func processCache(t *testing.T) *Cache {
	t.Helper()
	driver := os.Getenv("HC_LOCK_SQL_DRIVER")
	env := "POSTGRES_DSN"
	dialect := database.Postgres
	if driver == "mysql" {
		env = "MYSQL_DSN"
		dialect = database.MySQL
	}
	db, err := sql.Open(driver, os.Getenv(env))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		t.Fatal(err)
	}
	c, err := New(db, dialect, WithStorageNamespace(os.Getenv("HC_LOCK_SCOPE")))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Migrate(ctx); err != nil {
		t.Fatal(err)
	}
	return c
}

// expireProcessLock expires only the specified key in this test's SQL scope.
func expireProcessLock(t *testing.T, c *Cache, key string) {
	t.Helper()
	_, err := c.db.ExecContext(t.Context(), c.dialect.Bind(`UPDATE hypercube_cache_locks SET expires_at_us=0 WHERE storage_scope=? AND lock_key=?`), c.storageScope, hashKey(os.Getenv("HC_LOCK_SCOPE")+":"+key))
	if err != nil {
		t.Fatal(err)
	}
}

// cleanupProcessLocks deletes only this process group's storage scope.
func cleanupProcessLocks(t *testing.T, c *Cache) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := c.db.ExecContext(ctx, c.dialect.Bind(`DELETE FROM hypercube_cache_locks WHERE storage_scope=?`), c.storageScope)
	if err != nil {
		t.Error(err)
	}
}

// TestLockActorFailure reports child test errors instead of silently killing them.
func TestLockActorFailure(t *testing.T) {
	t.Setenv("HC_LOCK_FAIL_ACTOR", "1")
	actor := startLockActor(t)
	if err := actor.finish(); err == nil {
		t.Fatal("child failure was discarded")
	}
}
