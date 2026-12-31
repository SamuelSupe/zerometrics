package main

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/prompb"
)

type part struct {
	Index   int64  `json:"index"`
	Start   int64  `json:"start_ms"`
	End     int64  `json:"end_ms"`
	Samples int64  `json:"samples"`
	Digest  string `json:"sha256"`
}
type manifest struct {
	Version int    `json:"version"`
	Plan    plan   `json:"plan"`
	Parts   int64  `json:"parts"`
	Samples int64  `json:"samples"`
	Digest  string `json:"index_sha256"`
}
type checkpoint struct {
	Digest      string `json:"archive"`
	Destination peer   `json:"destination"`
	Completed   int64  `json:"completed"`
	Last        string `json:"last_part"`
}

func digest(data []byte) string {
	hash := sha256.Sum256(data)
	return hex.EncodeToString(hash[:])
}
func publish(path string, data []byte) error {
	root := filepath.Dir(path)
	f, e := os.CreateTemp(root, ".writing-")
	if e != nil {
		return e
	}
	defer os.Remove(f.Name())
	if _, e = f.Write(data); e == nil {
		e = f.Sync()
	}
	if e2 := f.Close(); e == nil {
		e = e2
	}
	if e != nil {
		return e
	}
	if e = os.Rename(f.Name(), path); e != nil {
		return e
	}
	dir, e := os.Open(root)
	if e != nil {
		return e
	}
	defer dir.Close()
	return dir.Sync()
}
func store(path string, value any) (string, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return "", err
	}
	return digest(data), publish(path, data)
}
func (j *job) partName(i int64) string { return j.path(fmt.Sprintf("%012d.snappy", i)) }

func (j *job) openPiece(p part) ([]*prompb.TimeSeries, error) {
	path := j.partName(p.Index)
	stat, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !stat.Mode().IsRegular() || stat.Size() > int64(snappy.MaxEncodedLen(j.maxBytes)) {
		return nil, tooLarge
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if digest(data) != p.Digest {
		return nil, fmt.Errorf("part %d checksum mismatch", p.Index)
	}
	rows, n, err := j.decode(data, p.Start, p.End)
	if err != nil {
		return nil, err
	}
	if n != p.Samples {
		return nil, fmt.Errorf("part %d sample count mismatch", p.Index)
	}
	return rows, nil
}

// Walk a contiguous sequence with constant index memory. A crash may leave
// an unpublished file or a partial final line. Only the exporter may truncate
// an uncommitted suffix, and published archives are immutable.
func (j *job) scan(spec plan, resume bool, visit func(part, []*prompb.TimeSeries) error) (manifest, int64, error) {
	m := manifest{Version: 1, Plan: spec}
	next := spec.Start
	flags := os.O_RDONLY
	if resume {
		flags = os.O_CREATE | os.O_RDWR
	}
	f, err := os.OpenFile(j.path("parts.jsonl"), flags, 0600)
	if err != nil {
		return m, next, err
	}
	defer f.Close()
	var offset int64
	h := sha256.New()
	rd := bufio.NewReader(f)
	for {
		line, err := rd.ReadSlice('\n')
		if errors.Is(err, io.EOF) {
			if len(line) > 0 {
				if !resume {
					return m, next, errors.New("incomplete part index")
				}
				if err = f.Truncate(offset); err != nil {
					return m, next, err
				}
				if err = f.Sync(); err != nil {
					return m, next, err
				}
			}
			break
		}
		if err != nil {
			return m, next, err
		}
		var p part
		if json.Unmarshal(line, &p) != nil || p.Index != m.Parts || p.Start != next || p.End < next || p.End > spec.End {
			return m, next, fmt.Errorf("non-contiguous index at part %d", m.Parts)
		}
		rows, err := j.openPiece(p)
		if err != nil {
			return m, next, err
		}
		if visit != nil {
			if err = visit(p, rows); err != nil {
				return m, next, fmt.Errorf("part %d: %w", p.Index, err)
			}
		}
		h.Write(line)
		offset += int64(len(line))
		m.Samples += p.Samples
		m.Parts++
		next = p.End + 1
	}
	m.Digest = hex.EncodeToString(h.Sum(nil))
	return m, next, nil
}

func (j *job) export(spec plan) error {
	filters, err := spec.filters()
	if err != nil {
		return err
	}
	encoded, err := json.Marshal(spec)
	if err != nil {
		return err
	}
	path := j.path("plan.json")
	prev, err := os.ReadFile(path)
	switch {
	case errors.Is(err, os.ErrNotExist):
		entries, e := os.ReadDir(j.dir)
		if e != nil {
			return e
		}
		if len(entries) != 0 {
			return errors.New("start export in an empty archive directory")
		}
		if err = publish(path, encoded); err != nil {
			return err
		}
	case err != nil:
		return err
	case !bytes.Equal(prev, encoded):
		return errors.New("export parameters differ from saved plan")
	}
	if data, e := os.ReadFile(j.path("manifest.json")); e == nil {
		var done manifest
		if json.Unmarshal(data, &done) != nil {
			return errors.New("invalid published manifest")
		}
		b, _ := json.Marshal(done.Plan)
		if !bytes.Equal(b, encoded) {
			return errors.New("published manifest mismatches plan")
		}
		j.pin = digest(data)
		return j.consume(false)
	} else if !errors.Is(e, os.ErrNotExist) {
		return e
	}
	m, start, err := j.scan(spec, true, nil)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(j.path("parts.jsonl"), os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer f.Close()
	for start <= spec.End {
		end := start + min(spec.End-start, spec.Window-1)
		for {
			data, e := j.fetch(filters, start, end)
			var n int64
			if e == nil {
				_, n, e = j.decode(data, start, end)
			}
			if errors.Is(e, tooLarge) && end > start {
				end = start + (end-start)/2
				continue
			}
			if e != nil {
				return fmt.Errorf("[%d,%d]: %w", start, end, e)
			}
			p := part{Index: m.Parts, Start: start, End: end, Samples: n, Digest: digest(data)}
			if err = publish(j.partName(p.Index), data); err != nil {
				return err
			}
			if err = json.NewEncoder(f).Encode(p); err != nil {
				return err
			}
			if err = f.Sync(); err != nil {
				return err
			}
			m.Parts++
			start = end + 1
			break
		}
	}
	m, start, err = j.scan(spec, false, nil)
	if err != nil {
		return err
	}
	if start != spec.End+1 {
		return errors.New("incomplete archive")
	}
	pin, err := store(j.path("manifest.json"), m)
	if err != nil {
		return err
	}
	return report(map[string]any{"digest": pin, "parts": m.Parts, "samples": m.Samples})
}

func (j *job) consume(write bool) error {
	data, err := os.ReadFile(j.path("manifest.json"))
	if err != nil {
		return err
	}
	if digest(data) != j.pin {
		return errors.New("manifest digest mismatch")
	}
	var m manifest
	if err = json.Unmarshal(data, &m); err != nil {
		return err
	}
	if m.Version != 1 || m.Plan.Start > m.Plan.End || m.Parts < 1 {
		return errors.New("invalid manifest")
	}
	// Never issue the first write until every piece and the full interval
	// have been verified against the independently supplied digest.
	actual, next, err := j.scan(m.Plan, false, nil)
	if err != nil {
		return err
	}
	if next != m.Plan.End+1 || actual.Digest != m.Digest || actual.Parts != m.Parts || actual.Samples != m.Samples {
		return errors.New("archive coverage or checksum mismatch")
	}
	result := map[string]any{"digest": j.pin, "parts": m.Parts, "samples": m.Samples}
	if write {
		cp := checkpoint{Digest: j.pin, Destination: j.remote}
		dst, _ := json.Marshal(j.remote)
		path := j.path("import-" + digest(dst) + ".json")
		if prev, e := os.ReadFile(path); e == nil {
			if json.Unmarshal(prev, &cp) != nil || cp.Digest != j.pin || cp.Destination != j.remote || cp.Completed < 0 || cp.Completed > m.Parts {
				return errors.New("incompatible import checkpoint")
			}
		} else if !errors.Is(e, os.ErrNotExist) {
			return e
		}
		result["resumed_after"] = cp.Completed
		_, _, err = j.scan(m.Plan, false, func(p part, rows []*prompb.TimeSeries) error {
			if p.Index < cp.Completed {
				if p.Index+1 == cp.Completed && cp.Last != p.Digest {
					return errors.New("invalid import checkpoint")
				}
				return nil
			}
			if e := j.send(rows); e != nil {
				return e
			}
			cp.Completed = p.Index + 1
			cp.Last = p.Digest
			_, e := store(path, cp)
			return e
		})
		if err != nil {
			return err
		}
	}
	return report(result)
}
