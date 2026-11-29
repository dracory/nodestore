package nodestore

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Clock and time helpers for the noderun durable stores, ported from
// noderun's db_clock.go / time_compat.go when the stores moved to
// entitystore under nodestore ownership. Expiry decisions are made in
// Go against the database clock: hosts with skewed clocks still agree.
//
// portableSQLTimeFormat is the UTC text layout stored in attribute
// values. It round-trips unchanged through entitystore's string columns
// on all three dialects.
const portableSQLTimeFormat = "2006-01-02 15:04:05"

func formatPortableSQLTime(value time.Time) string {
	return value.UTC().Format(portableSQLTimeFormat)
}

// parsePortableSQLTime reads the stored UTC text form. It also accepts
// fractional seconds and RFC3339 values so values written by compatible
// builds or operators remain interpretable.
func parsePortableSQLTime(value string) (time.Time, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return time.Time{}, false
	}
	for _, layout := range []string{
		"2006-01-02 15:04:05.999999999",
		portableSQLTimeFormat,
		time.RFC3339Nano,
		time.RFC3339,
	} {
		if parsed, err := time.Parse(layout, value); err == nil {
			return parsed.UTC(), true
		}
	}
	return time.Time{}, false
}

// portableSQLTimeExpired reports whether value is at or before now.
// Empty values are not expired; corrupt non-empty values fail open and
// are treated as expired so they cannot hold a row hostage forever.
func portableSQLTimeExpired(value string, now time.Time) bool {
	if strings.TrimSpace(value) == "" {
		return false
	}
	expires, ok := parsePortableSQLTime(value)
	if !ok {
		return true
	}
	return !expires.After(now.UTC())
}

// isNeatNotFound reports whether err represents a missing record.
func isNeatNotFound(err error) bool {
	return errors.Is(err, sql.ErrNoRows) || err != nil && strings.Contains(err.Error(), "record not found")
}

// databaseClockProbe is the store's clock source. Production stores
// probe the database; focused tests can replace the probe to prove
// expiry decisions do not use the caller's clock.
type databaseClockProbe func() (time.Time, error)

// probeDatabaseClock reads the database's current timestamp through the
// driver. NOTE (flagged for GOD): SELECT CURRENT_TIMESTAMP is a raw
// statement — the one known exception to the neat-only ruling because
// neat exposes no clock primitive.
func probeDatabaseClock(sqlDB *sql.DB) (time.Time, error) {
	if sqlDB == nil {
		return time.Time{}, fmt.Errorf("database clock probe: sqlDB is nil")
	}
	var raw any
	if err := sqlDB.QueryRow("SELECT CURRENT_TIMESTAMP").Scan(&raw); err != nil {
		return time.Time{}, err
	}
	return normalizeDatabaseClockValue(raw)
}

// readDatabaseClock uses probe when present (tests) and otherwise reads
// the live database clock. One call represents one drain or claim batch.
func readDatabaseClock(sqlDB *sql.DB, probe databaseClockProbe) (time.Time, error) {
	if probe == nil {
		probe = func() (time.Time, error) { return probeDatabaseClock(sqlDB) }
	}
	now, err := probe()
	if err != nil {
		return time.Time{}, err
	}
	if now.IsZero() {
		return time.Time{}, fmt.Errorf("database clock probe returned zero time")
	}
	return now.UTC(), nil
}

func normalizeDatabaseClockValue(raw any) (time.Time, error) {
	switch value := raw.(type) {
	case time.Time:
		return value.UTC(), nil
	case string:
		return parseDatabaseClockText(value)
	case []byte:
		return parseDatabaseClockText(string(value))
	default:
		return time.Time{}, fmt.Errorf("unsupported database clock value type %T", raw)
	}
}

// parseDatabaseClockText accepts the canonical UTC text form used by
// SQLite and MySQL plus timezone-qualified forms produced when a
// PostgreSQL client or driver returns timestamp text instead of
// time.Time.
func parseDatabaseClockText(value string) (time.Time, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return time.Time{}, fmt.Errorf("database clock value is empty")
	}
	if parsed, ok := parsePortableSQLTime(value); ok {
		return parsed.UTC(), nil
	}
	for _, layout := range []string{
		"2006-01-02 15:04:05.999999999Z07:00",
		"2006-01-02 15:04:05.999999999Z07",
	} {
		if parsed, err := time.Parse(layout, value); err == nil {
			return parsed.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("unsupported database clock value %q", value)
}
