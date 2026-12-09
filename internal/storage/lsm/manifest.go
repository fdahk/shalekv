package lsm

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
)

type fileMeta struct {
	Number   uint64 `json:"number"`
	Size     int64  `json:"size"`
	Smallest []byte `json:"smallest"`
	Largest  []byte `json:"largest"`
}

type manifestData struct {
	Version        int           `json:"version"`
	NextFileNumber uint64        `json:"next_file_number"`
	LogNumber      uint64        `json:"log_number"`
	LastSequence   uint64        `json:"last_sequence"`
	Levels         [][]*fileMeta `json:"levels"`
}

func manifestPath(dir string) string {
	return filepath.Join(dir, manifestFilename)
}

func normalizeLevels(levels [][]*fileMeta, max int) [][]*fileMeta {
	out := make([][]*fileMeta, max)
	for i := 0; i < max && i < len(levels); i++ {
		out[i] = append([]*fileMeta(nil), levels[i]...)
	}
	return out
}

func cloneLevels(levels [][]*fileMeta) [][]*fileMeta {
	out := make([][]*fileMeta, len(levels))
	for i := range levels {
		out[i] = append([]*fileMeta(nil), levels[i]...)
	}
	return out
}

func cloneManifest(m *manifestData) *manifestData {
	if m == nil {
		return &manifestData{Version: 1}
	}
	return &manifestData{
		Version:        m.Version,
		NextFileNumber: m.NextFileNumber,
		LogNumber:      m.LogNumber,
		LastSequence:   m.LastSequence,
		Levels:         cloneLevels(m.Levels),
	}
}

func loadManifest(dir string) (*manifestData, error) {
	data, err := os.ReadFile(manifestPath(dir))
	if os.IsNotExist(err) {
		return &manifestData{Version: 1}, nil
	}
	if err != nil {
		return nil, err
	}
	var m manifestData
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("%w: manifest decode: %v", ErrCorruption, err)
	}
	if m.Version != 1 {
		return nil, fmt.Errorf("%w: unsupported manifest version %d", ErrCorruption, m.Version)
	}
	seen := make(map[uint64]struct{})
	for _, files := range m.Levels {
		for _, f := range files {
			if f == nil || f.Number == 0 || f.Size <= 0 || len(f.Smallest) < 8 || len(f.Largest) < 8 {
				return nil, fmt.Errorf("%w: invalid file metadata", ErrCorruption)
			}
			if compareInternal(f.Smallest, f.Largest) > 0 {
				return nil, fmt.Errorf("%w: invalid file key range", ErrCorruption)
			}
			if _, ok := seen[f.Number]; ok {
				return nil, fmt.Errorf("%w: duplicate file %d", ErrCorruption, f.Number)
			}
			seen[f.Number] = struct{}{}
		}
	}
	for level := 1; level < len(m.Levels); level++ {
		files := m.Levels[level]
		sort.Slice(files, func(i, j int) bool {
			return compareInternal(files[i].Smallest, files[j].Smallest) < 0
		})
		for i := 1; i < len(files); i++ {
			if compareInternal(files[i-1].Largest, files[i].Smallest) >= 0 {
				return nil, fmt.Errorf("%w: overlapping files in level %d", ErrCorruption, level)
			}
		}
	}
	return &m, nil
}

func saveManifest(dir string, m *manifestData) error {
	if m.Version == 0 {
		m.Version = 1
	}
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	path := manifestPath(dir)
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if err := writeFull(f, data); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return err
	}
	return syncDir(dir)
}

func allFiles(levels [][]*fileMeta) map[uint64]struct{} {
	set := make(map[uint64]struct{})
	for _, files := range levels {
		for _, f := range files {
			set[f.Number] = struct{}{}
		}
	}
	return set
}

func overlappingFiles(files []*fileMeta, smallest, largest []byte) []*fileMeta {
	var out []*fileMeta
	for _, f := range files {
		if bytes.Compare(userKey(f.Largest), smallest) >= 0 && bytes.Compare(userKey(f.Smallest), largest) <= 0 {
			out = append(out, f)
		}
	}
	return out
}

func userRange(files []*fileMeta) (smallest, largest []byte) {
	for _, f := range files {
		if smallest == nil || bytes.Compare(userKey(f.Smallest), smallest) < 0 {
			smallest = userKey(f.Smallest)
		}
		if largest == nil || bytes.Compare(userKey(f.Largest), largest) > 0 {
			largest = userKey(f.Largest)
		}
	}
	return smallest, largest
}
