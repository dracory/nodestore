package nodestore

import (
	"context"
	"database/sql"
	"sync"
	"testing"

	"github.com/dracory/entitystore"
	_ "modernc.org/sqlite"
)

func initEntityInboxTestStore(t *testing.T) (*EntityInboxStore, entitystore.StoreInterface) {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	st, err := entitystore.NewStore(entitystore.NewStoreOptions{
		DB:                 db,
		EntityTableName:    "node_entity",
		AttributeTableName: "node_attribute",
		AutomigrateEnabled: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	return NewEntityInboxStore(st, db, "sqlite"), st
}

func TestJournalOptionsNormalizedDefaultsMatchApprovedSemantics(t *testing.T) {
	opts := JournalOptions{}.Normalized()
	if opts.EventTier != JournalEventLifecycle {
		t.Fatalf("default event tier = %q, want %q", opts.EventTier, JournalEventLifecycle)
	}
	if opts.PayloadTier != JournalPayloadOnChange {
		t.Fatalf("default payload tier = %q, want %q", opts.PayloadTier, JournalPayloadOnChange)
	}
	if opts.Retention != DefaultJournalRetention {
		t.Fatalf("default retention = %s, want %s", opts.Retention, DefaultJournalRetention)
	}
}

func TestEntityInboxStoreJournalViewsAreIsolated(t *testing.T) {
	base, st := initEntityInboxTestStore(t)
	enabled := base.WithJournalOptions(JournalOptions{Enabled: true, EventTier: JournalEventLifecycle})
	disabled := base.WithJournalOptions(JournalOptions{Enabled: false})

	// Mutating the base store after the views exist must not rewrite the
	// per-traversal view configuration.
	base.SetJournalOptions(JournalOptions{Enabled: true, EventTier: JournalEventVerbose})
	if disabled.JournalOptions().Enabled {
		t.Fatal("disabled journal view was mutated through the shared base store")
	}
	if got := enabled.JournalOptions().EventTier; got != JournalEventLifecycle {
		t.Fatalf("enabled view tier = %q, want %q", got, JournalEventLifecycle)
	}

	enabledItem := &RunInboxItem{
		WorkflowID: "wf-journal-enabled",
		NodeID:     "target",
		Payload:    NewMessage().SetID("instance-enabled").SetPayload("enabled"),
	}
	if err := enabled.SaveInboxItem(enabledItem); err != nil {
		t.Fatalf("save enabled item: %v", err)
	}
	disabledItem := &RunInboxItem{
		WorkflowID: "wf-journal-disabled",
		NodeID:     "target",
		Payload:    NewMessage().SetID("instance-disabled").SetPayload("disabled"),
	}
	if err := disabled.SaveInboxItem(disabledItem); err != nil {
		t.Fatalf("save disabled item: %v", err)
	}

	instances, err := st.EntityList(context.Background(), entitystore.EntityQuery().WithEntityType(journalInstanceEntityType))
	if err != nil {
		t.Fatalf("list journal instances: %v", err)
	}
	if len(instances) != 1 || instances[0].ID() != "instance-enabled" {
		t.Fatalf("journal instances = %v, want only instance-enabled", instances)
	}

	if enabledItem.Sequence == 0 || disabledItem.Sequence == 0 || enabledItem.Sequence == disabledItem.Sequence {
		t.Fatalf("journal views must share FIFO pacing, got sequences %d and %d", enabledItem.Sequence, disabledItem.Sequence)
	}
}

func TestEntityInboxStoreJournalOptionsConcurrentAccess(t *testing.T) {
	base, _ := initEntityInboxTestStore(t)
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		i := i
		wg.Add(3)
		go func() {
			defer wg.Done()
			base.SetJournalOptions(JournalOptions{Enabled: i%2 == 0, EventTier: JournalEventLifecycle})
		}()
		go func() {
			defer wg.Done()
			_ = base.JournalOptions()
		}()
		go func() {
			defer wg.Done()
			_ = base.WithJournalOptions(JournalOptions{Enabled: true}).JournalOptions()
		}()
	}
	wg.Wait()
}
