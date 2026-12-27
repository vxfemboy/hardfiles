package main

import (
	"errors"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

func TestCullOnce(t *testing.T) {
	future := strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10)
	for _, tc := range []struct {
		name      string
		expiry    string
		shredErr  error
		wantCalls int
	}{
		{"future", future, nil, 0},
		{"expired", "0", nil, 1},
		{"shred failure", "0", errors.New("failed"), 1},
		{"malformed", "bad", nil, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, err := bolt.Open(filepath.Join(t.TempDir(), "test.db"), 0600, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()

			var initialID int
			if err := db.Update(func(tx *bolt.Tx) error {
				initialID = tx.ID()
				b, err := tx.CreateBucket([]byte("expiry"))
				if err != nil {
					return err
				}
				if err := b.Put([]byte("a"), []byte(future)); err != nil {
					return err
				}
				return b.Put([]byte("b"), []byte(tc.expiry))
			}); err != nil {
				t.Fatal(err)
			}

			calls := 0
			cullOnce(db, func(path string) error {
				calls++
				if path != conf.FileFolder+"/b" {
					t.Errorf("unexpected path %q", path)
				}
				return tc.shredErr
			})
			if calls != tc.wantCalls {
				t.Errorf("got %d shred calls, want %d", calls, tc.wantCalls)
			}
			if err := db.View(func(tx *bolt.Tx) error {
				wantID := initialID
				if tc.wantCalls > 0 {
					wantID++
				}
				if tx.ID() != wantID {
					t.Errorf("unexpected transaction ID change from %d to %d", initialID, tx.ID())
				}
				b := tx.Bucket([]byte("expiry"))
				if string(b.Get([]byte("a"))) != future {
					t.Error("future record changed")
				}
				v := b.Get([]byte("b"))
				if (v == nil) != (tc.wantCalls == 1) || (v != nil && string(v) != tc.expiry) {
					t.Errorf("unexpected expiry %q", v)
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}
