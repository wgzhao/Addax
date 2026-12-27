package fileformat

import (
	"crypto/rand"
	"fmt"
	"path"
	"strings"
	"sync"
	"time"
)

const randAlphabet = "0123456789abcdefghijklmnopqrstuvwxyz"

// SplitFileNamer generates and memoizes metadata-rich output file names per split:
//
//	<stem>_<YYYYMMDD_HHMMSS_mmm>_<8-char-rand><ext><compressExt>
//
// Example:
//
//	addax_20261226_020011_223_e51nbdh4.orc
//
// Memoizing per splitID guarantees OpenSplit and CommitJob observe the exact same
// file name while remaining safe under concurrent workers.
type SplitFileNamer struct {
	mu    sync.Mutex
	names map[string]string
	now   func() time.Time
}

// NewSplitFileNamer returns a SplitFileNamer using local wall-clock time.
func NewSplitFileNamer() *SplitFileNamer {
	return &SplitFileNamer{
		names: make(map[string]string),
		now:   time.Now,
	}
}

// Name returns the memoized output file name (or object key) for splitID.
// If fileName already carries an extension (e.g. "out.csv" or "dir/out.csv"),
// the timestamp and random suffix are inserted before that extension; otherwise
// defaultExt (e.g. ".orc", ".txt") is appended. compressExt (e.g. ".gz") is
// appended unless the extension already ends with it.
func (n *SplitFileNamer) Name(splitID, fileName, defaultExt, compressExt string) string {
	n.mu.Lock()
	defer n.mu.Unlock()

	if existing, ok := n.names[splitID]; ok {
		return existing
	}

	dir, base := path.Split(fileName)
	ext := path.Ext(base)
	var stem string
	if ext != "" {
		stem = strings.TrimSuffix(base, ext)
	} else {
		stem = base
		if defaultExt != "" {
			if !strings.HasPrefix(defaultExt, ".") {
				ext = "." + defaultExt
			} else {
				ext = defaultExt
			}
		}
	}

	nowFn := n.now
	if nowFn == nil {
		nowFn = time.Now
	}
	t := nowFn()
	ts := fmt.Sprintf("%s_%03d", t.Format("20060102_150405"), t.Nanosecond()/1e6)

	name := fmt.Sprintf("%s%s_%s_%s%s", dir, stem, ts, randomToken(8), ext)
	if compressExt != "" && !strings.HasSuffix(strings.ToLower(name), strings.ToLower(compressExt)) {
		name += compressExt
	}

	if n.names == nil {
		n.names = make(map[string]string)
	}
	n.names[splitID] = name
	return name
}

// MatchesOutputPrefix reports whether an existing directory entry matches files
// produced for fileName (exact name, prefix match, or timestamped split name
// when fileName includes an extension).
func MatchesOutputPrefix(entryName, fileName string) bool {
	if strings.HasPrefix(entryName, fileName) {
		return true
	}
	ext := path.Ext(fileName)
	if ext != "" {
		stem := strings.TrimSuffix(fileName, ext)
		if stem != "" && strings.HasPrefix(entryName, stem+"_") {
			return true
		}
	}
	return false
}

func randomToken(length int) string {
	buf := make([]byte, length)
	if _, err := rand.Read(buf); err != nil {
		// Fallback to wall-clock nanos only if crypto/rand is unavailable.
		seed := uint64(time.Now().UnixNano())
		for i := range buf {
			buf[i] = byte(seed >> ((i % 8) * 8))
			seed = seed*6364136223846793005 + 1
		}
	}
	out := make([]byte, length)
	for i, b := range buf {
		out[i] = randAlphabet[int(b)%len(randAlphabet)]
	}
	return string(out)
}
