package extract

import (
	"archive/zip"
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"

	"github.com/vibed-project/mindD/internal/ingest"
)

// Limits on an Office (OOXML) package, against zip bombs. A package over any
// of them fails for good.
const (
	maxZipEntries   = 10000
	maxPartBytes    = 64 << 20  // one XML part, decompressed
	maxPackageBytes = 256 << 20 // every part read, decompressed, together
)

// ooxml is an opened Office package.
type ooxml struct {
	files map[string]*zip.File
	read  int64 // decompressed bytes read so far
}

func openOOXML(data []byte) (*ooxml, error) {
	z, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, ingest.Permanent(fmt.Errorf("not an Office document: %w", err))
	}
	if len(z.File) > maxZipEntries {
		return nil, ingest.Permanent(fmt.Errorf("the package has %d entries, over %d", len(z.File), maxZipEntries))
	}
	p := &ooxml{files: make(map[string]*zip.File, len(z.File))}
	for _, f := range z.File {
		p.files[strings.TrimPrefix(f.Name, "/")] = f
	}
	return p, nil
}

// part reads one part, enforcing the size limits whatever the zip claims.
// A missing part is (nil, nil).
func (p *ooxml) part(name string) ([]byte, error) {
	f, ok := p.files[name]
	if !ok {
		return nil, nil
	}
	rc, err := f.Open()
	if err != nil {
		return nil, ingest.Permanent(fmt.Errorf("%s: %w", name, err))
	}
	defer func() { _ = rc.Close() }()
	limit := min(int64(maxPartBytes), maxPackageBytes-p.read)
	b, err := io.ReadAll(io.LimitReader(rc, limit+1))
	if err != nil {
		return nil, ingest.Permanent(fmt.Errorf("%s: %w", name, err))
	}
	if int64(len(b)) > limit {
		return nil, ingest.Permanent(fmt.Errorf("%s decompresses to more than the limit (%d bytes per part, %d per document)", name, maxPartBytes, maxPackageBytes))
	}
	p.read += int64(len(b))
	return b, nil
}

// rels reads a relationships part: relationship id to target part name,
// resolved against the directory of the part the relationships belong to.
func (p *ooxml) rels(owner string) (map[string]rel, error) {
	dir, base := path.Split(owner)
	b, err := p.part(dir + "_rels/" + base + ".rels")
	if err != nil || b == nil {
		return nil, err
	}
	var doc struct {
		Rels []struct {
			ID     string `xml:"Id,attr"`
			Type   string `xml:"Type,attr"`
			Target string `xml:"Target,attr"`
			Mode   string `xml:"TargetMode,attr"`
		} `xml:"Relationship"`
	}
	if err := xml.Unmarshal(b, &doc); err != nil {
		return nil, ingest.Permanent(fmt.Errorf("%s relationships: %w", owner, err))
	}
	out := make(map[string]rel, len(doc.Rels))
	for _, r := range doc.Rels {
		if r.Mode == "External" {
			continue
		}
		target := r.Target
		if strings.HasPrefix(target, "/") {
			target = strings.TrimPrefix(target, "/")
		} else {
			target = path.Join(dir, target)
		}
		out[r.ID] = rel{typ: r.Type, target: target}
	}
	return out, nil
}

type rel struct{ typ, target string }

// coreTitle is the title in the package's core properties, if any.
func (p *ooxml) coreTitle() string {
	b, _ := p.part("docProps/core.xml")
	if b == nil {
		return ""
	}
	var core struct {
		Title string `xml:"title"`
	}
	if xml.Unmarshal(b, &core) != nil {
		return ""
	}
	return strings.TrimSpace(core.Title)
}

// xmlTokens walks an XML part. fn gets every start and end element and every
// run of character data. encoding/xml expands no entities and reads no DTD,
// so a hostile part cannot grow during parsing.
func xmlTokens(name string, b []byte, fn func(t xml.Token) error) error {
	d := xml.NewDecoder(bytes.NewReader(b))
	for {
		t, err := d.Token()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return ingest.Permanent(fmt.Errorf("%s: %w", name, err))
		}
		if err := fn(t); err != nil {
			return err
		}
	}
}

// attrVal returns the value of the attribute with the given local name.
func attrVal(se xml.StartElement, local string) string {
	for _, a := range se.Attr {
		if a.Name.Local == local {
			return a.Value
		}
	}
	return ""
}
