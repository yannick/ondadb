//go:build ignore

// Generator for tests/fixtures/wavesdb-parts: a wavesdb database in wavesdb's
// own bodies (FormatEpoch1, CAP_WAVES08_BODIES) whose one family is cut into
// stamped parts, two of them holding values in shared .blob files, and
// expected.json with wavesdb's own ExportPart of each part.
//
// Run it in a module that requires the wavesdb revision expected.json names:
//
//	go run generate.go <out-dir> <wavesdb revision>
//
// It writes <out-dir>/db (LOCK removed) and <out-dir>/expected.json.
package main

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"gomod.moltavista.com/wavesdb"
)

func die(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func main() {
	out := os.Args[1]
	dir := filepath.Join(out, "db")
	db, err := wavesdb.Open(wavesdb.Options{Path: dir, Format: wavesdb.FormatEpoch1})
	die(err)
	o := wavesdb.DefaultColumnFamilyOptions()
	o.PartitionRules = []wavesdb.PartitionRule{
		{Prefix: []byte("2026-01/"), Name: "2026-01"}, // small values: no blob file
		{Prefix: []byte("2026-02/"), Name: "2026-02"}, // separated values
		{Prefix: []byte("2026-03/"), Name: "2026-03"}, // separated values, several tables
	}
	o.KlogValueThreshold = 64
	o.TargetFileSize = 16 << 10 // several tables in the big part
	cf, err := db.CreateColumnFamily("events", o)
	die(err)
	val := func(i, n int) []byte {
		return []byte(fmt.Sprintf("%06d:%s", i, strings.Repeat("v", n)))
	}
	for i := 0; i < 40; i++ {
		die(db.Put(cf, []byte(fmt.Sprintf("2026-01/%04d", i)), val(i, 8), 0))
		die(db.Put(cf, []byte(fmt.Sprintf("2026-02/%04d", i)), val(i, 300), 0))
	}
	die(db.FlushMemtable(cf))
	for i := 0; i < 200; i++ {
		die(db.Put(cf, []byte(fmt.Sprintf("2026-03/%04d", i)), val(i, 400+i%50), 0))
	}
	die(db.Put(cf, []byte("z/default"), []byte("in no part"), 0))
	die(db.FlushMemtable(cf))
	// An overwrite and a delete, so compaction rewrites what the first flush
	// wrote.
	die(db.Put(cf, []byte("2026-02/0007"), val(7, 500), 0))
	die(db.Delete(cf, []byte("2026-03/0010")))
	die(db.FlushMemtable(cf))
	die(db.Compact(cf))

	parts := map[string]any{}
	for _, p := range []string{"2026-01", "2026-02", "2026-03"} {
		m, err := db.ExportPart(cf, p)
		die(err)
		var tables []map[string]any
		for _, t := range m.Tables {
			tables = append(tables, map[string]any{
				"min_key": hex.EncodeToString(t.MinKey), "max_key": hex.EncodeToString(t.MaxKey),
				"max_seq": t.MaxSeq, "num_entries": t.NumEntries,
				"klog_bytes": t.KlogSize, "value_bytes": t.BlobSize,
				"content": hex.EncodeToString(t.Content[:]),
			})
		}
		parts[p] = map[string]any{"digest": hex.EncodeToString(m.Digest[:]), "tables": tables}
	}
	die(db.Close())
	die(os.Remove(filepath.Join(dir, "LOCK")))

	b, err := json.MarshalIndent(map[string]any{"writer": "wavesdb " + os.Args[2], "family": "events", "parts": parts}, "", " ")
	die(err)
	die(os.WriteFile(filepath.Join(out, "expected.json"), append(b, '\n'), 0o644))
}
