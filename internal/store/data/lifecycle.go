package data

import (
	"context"
	"database/sql"
	"fmt"
)

type lifecycleRecord string

const (
	recObject    lifecycleRecord = "object"
	recSource    lifecycleRecord = "source"
	recTransfer  lifecycleRecord = "transfer"
	recCopy      lifecycleRecord = "copy"
	recPlacement lifecycleRecord = "placement"
	recScratch   lifecycleRecord = "scratch"
	recRunOutput lifecycleRecord = "run output"
	recRemoval   lifecycleRecord = "checkpoint removal"
)

const noRecord = ""

var lifecycle = map[lifecycleRecord]map[string][]string{
	recObject: {
		noRecord:    {"packing", "packed"},
		"packing":   {"packed", "abandoned"},
		"abandoned": {"packed"},
		"packed":    {},
	},
	recSource: {
		noRecord: {SourcePresent, SourceKept},
		SourcePresent: {SourceDeleting, SourceKept, SourceEvicting,
			SourceDeleted},
		SourceDeleting: {SourceDeleted, SourceKept},
		SourceEvicting: {SourceEvicted, SourcePresent},
		SourceKept:     {SourceDeleted, SourcePresent},
		SourceDeleted:  {SourceKept},
		SourceEvicted:  {},
	},
	recTransfer: {
		noRecord:         {transferPacking},
		transferPacking:  {transferPacked, noRecord},
		transferPacked:   {transferDropping, noRecord},
		transferDropping: {noRecord},
	},
	recCopy: {
		noRecord:   {"copying", "verified"},
		"copying":  {"verified", noRecord},
		"verified": {noRecord},
	},
	recPlacement: {
		noRecord:   {"fetching"},
		"fetching": {"ready", noRecord},
		"ready":    {"evicting", noRecord},
		"evicting": {"ready", noRecord},
	},
	recScratch: {
		noRecord:        {"active"},
		"active":        {ScratchDeleting, "kept", "missing"},
		"missing":       {ScratchDeleting, "kept", "active", "deleted"},
		ScratchDeleting: {"deleted", "kept"},
		"kept":          {"missing", "deleted"},
		"deleted":       {},
	},
	recRunOutput: {
		noRecord:  {"active"},
		"active":  {"missing", "deleted", "moved"},
		"missing": {"active", "deleted"},
		"moved":   {"active"},
		"deleted": {},
	},
	recRemoval: {
		noRecord:        {RemovalRemoving},
		RemovalRemoving: {RemovalRemoved, RemovalKept},
		RemovalRemoved:  {},
		RemovalKept:     {},
	},
}

const (
	SourcePresent  = "present"
	SourceEvicting = "evicting"
	SourceEvicted  = "evicted"
)

func checkTransition(r lifecycleRecord, from, to string) error {
	if from == to {
		return nil
	}
	states, ok := lifecycle[r]
	if !ok {
		return fmt.Errorf("no lifecycle for %s", r)
	}
	for _, s := range states[from] {
		if s == to {
			return nil
		}
	}
	return fmt.Errorf("%s from %q to %q is no change the data lifecycle makes", r, from, to)
}

func checkTransitions(r lifecycleRecord, froms []string, to string) error {
	for _, from := range froms {
		if err := checkTransition(r, from, to); err != nil {
			return err
		}
	}
	return nil
}

func checkRowsTransitionTx(ctx context.Context, tx *sql.Tx, r lifecycleRecord, table, where string, to string, args ...any) error {
	rows, err := tx.QueryContext(ctx, `SELECT state FROM `+table+` WHERE `+where+` FOR UPDATE`, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var from string
		if err := rows.Scan(&from); err != nil {
			return err
		}
		if err := checkTransition(r, from, to); err != nil {
			return err
		}
	}
	return rows.Err()
}

func checkMade(r lifecycleRecord, to string) error {
	err := checkTransition(r, noRecord, to)
	if r == recObject && err == nil {
		err = checkTransition(recSource, noRecord, SourcePresent)
	}
	return err
}

func checkAdopted() error {
	for _, c := range []struct {
		r  lifecycleRecord
		to string
	}{{recObject, "packed"}, {recSource, SourceKept}, {recCopy, "verified"}} {
		if err := checkTransition(c.r, noRecord, c.to); err != nil {
			return err
		}
	}
	return nil
}
