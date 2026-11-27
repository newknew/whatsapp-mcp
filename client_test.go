package main

import (
	"context"
	"database/sql"
	"path/filepath"
	"sync"
	"testing"

	"go.mau.fi/whatsmeow/store/sqlstore"
)

// whatsmeow decrypts messages on several goroutines, each writing
// identities, sessions and sender keys. A locked database must make a
// writer wait, not fail: a failed write drops the incoming message.
func TestSessionStoreConcurrentWrites(t *testing.T) {
	db, err := sql.Open("sqlite", sessionStoreDSN(filepath.Join(t.TempDir(), "store.db")))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TABLE identities (id TEXT PRIMARY KEY, n INTEGER)`); err != nil {
		t.Fatalf("create: %v", err)
	}

	const writers, rounds = 8, 50
	errs := make(chan error, writers*rounds)
	var wg sync.WaitGroup
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < rounds; i++ {
				errs <- bumpIdentity(db)
			}
		}()
	}
	wg.Wait()
	close(errs)

	failed := 0
	for err := range errs {
		if err != nil {
			failed++
			t.Logf("write failed: %v", err)
		}
	}
	if failed > 0 {
		t.Fatalf("%d of %d concurrent writes failed", failed, writers*rounds)
	}
}

// bumpIdentity reads then writes in one transaction, like a decrypt.
func bumpIdentity(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var n int
	if err := tx.QueryRow(`SELECT COALESCE(MAX(n), 0) FROM identities`).Scan(&n); err != nil {
		return err
	}
	if _, err := tx.Exec(`INSERT INTO identities (id, n) VALUES ('peer', ?)
		ON CONFLICT(id) DO UPDATE SET n = excluded.n`, n+1); err != nil {
		return err
	}
	return tx.Commit()
}

// The DSN must still be accepted by whatsmeow's own store and migrations.
func TestSessionStoreOpens(t *testing.T) {
	dsn := sessionStoreDSN(filepath.Join(t.TempDir(), "store.db"))
	container, err := sqlstore.New(context.Background(), "sqlite", dsn, nil)
	if err != nil {
		t.Fatalf("open session store: %v", err)
	}
	container.Close()
}

// Messages that fail to decrypt must be re-requested from the phone.
func TestClientRerequestsFromPhone(t *testing.T) {
	dsn := sessionStoreDSN(filepath.Join(t.TempDir(), "store.db"))
	container, err := sqlstore.New(context.Background(), "sqlite", dsn, nil)
	if err != nil {
		t.Fatalf("open session store: %v", err)
	}
	defer container.Close()
	if !newWhatsmeowClient(container.NewDevice()).AutomaticMessageRerequestFromPhone {
		t.Fatal("phone re-request fallback is off")
	}
}
