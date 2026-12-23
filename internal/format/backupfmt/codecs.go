package backupfmt

import (
	"cmp"
	"errors"
	"fmt"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
)

// Marker is the payload of the backup destination ownership marker.
type Marker struct {
	DatabaseID        ids.DatabaseID
	CreatedAtUnixNano int64
}

// BaseFile describes one content-addressed file referenced by a BaseManifest.
type BaseFile struct {
	Path   string
	SHA256 [32]byte
	Size   uint64
	CRC32C uint32
}

// BaseManifest describes one base checkpoint of one shard.
type BaseManifest struct {
	Version         uint32
	DatabaseID      ids.DatabaseID
	ShardID         ids.ShardID
	CheckpointLSN   logentry.LSN
	Generation      BaseGen
	CutTimeUnixNano int64
	CatalogVersion  ids.CatalogVersion
	ShardMapEpoch   ids.ShardMapEpoch
	Files           []BaseFile
}

// WalEntryMeta holds ordering and cross-shard consistency metadata for one
// archived WAL entry.
type WalEntryMeta struct {
	LSN            logentry.LSN
	TimeUnixNano   int64
	CatalogVersion ids.CatalogVersion
	ShardMapEpoch  ids.ShardMapEpoch
	RefLSN         opt.Val[logentry.LSN]
}

// ShardWatermark records the contiguous shipped prefix of one shard written by
// one writer.
type ShardWatermark struct {
	ShardID          ids.ShardID
	ShippedLSN       logentry.LSN
	HighTimeUnixNano int64
}

// NodeWatermarks records the shard watermarks published by one writer.
type NodeWatermarks struct {
	DatabaseID ids.DatabaseID
	WriterID   string
	Watermarks []ShardWatermark
}

// EncodeMarker deterministically encodes m as a Protobuf payload.
func EncodeMarker(m Marker) ([]byte, error) {
	if m.DatabaseID == (ids.DatabaseID{}) {
		return nil, errors.New("encode backup marker: database ID is zero")
	}
	idBytes := m.DatabaseID.Bytes()
	out, err := proto.MarshalOptions{Deterministic: true}.Marshal(&internalv1.Marker{
		DatabaseId:        idBytes[:],
		CreatedAtUnixNano: m.CreatedAtUnixNano,
	})
	if err != nil {
		return nil, fmt.Errorf("encode backup marker: %w", err)
	}
	return out, nil
}

// DecodeMarker validates and decodes a Marker Protobuf payload.
func DecodeMarker(data []byte) (Marker, error) {
	var msg internalv1.Marker
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(data, &msg); err != nil {
		return Marker{}, fmt.Errorf("decode backup marker: %w", err)
	}
	dbID, err := ids.DatabaseIDFromBytes(msg.DatabaseId)
	if err != nil {
		return Marker{}, fmt.Errorf("decode backup marker: %w", err)
	}
	return Marker{
		DatabaseID:        dbID,
		CreatedAtUnixNano: msg.CreatedAtUnixNano,
	}, nil
}

// EncodeBaseManifest validates and deterministically encodes m as a Protobuf
// payload.
func EncodeBaseManifest(m BaseManifest) ([]byte, error) {
	if err := validateBaseManifest(m); err != nil {
		return nil, fmt.Errorf("encode backup base manifest: %w", err)
	}
	idBytes := m.DatabaseID.Bytes()
	files := make([]*internalv1.BaseFile, len(m.Files))
	for i, f := range m.Files {
		sha := f.SHA256
		files[i] = &internalv1.BaseFile{
			Path:   f.Path,
			Sha256: sha[:],
			Size:   f.Size,
			Crc32C: f.CRC32C,
		}
	}
	out, err := proto.MarshalOptions{Deterministic: true}.Marshal(&internalv1.BaseManifest{
		ManifestVersion: m.Version,
		DatabaseId:      idBytes[:],
		ShardId:         string(m.ShardID),
		CheckpointLsn:   uint64(m.CheckpointLSN),
		Generation:      uint64(m.Generation),
		CutTimeUnixNano: m.CutTimeUnixNano,
		CatalogVersion:  uint64(m.CatalogVersion),
		ShardMapEpoch:   uint64(m.ShardMapEpoch),
		Files:           files,
	})
	if err != nil {
		return nil, fmt.Errorf("encode backup base manifest: %w", err)
	}
	return out, nil
}

// DecodeBaseManifest validates and decodes a BaseManifest Protobuf payload.
func DecodeBaseManifest(data []byte) (BaseManifest, error) {
	var msg internalv1.BaseManifest
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(data, &msg); err != nil {
		return BaseManifest{}, fmt.Errorf("decode backup base manifest: %w", err)
	}
	if msg.ManifestVersion != ManifestVersion {
		return BaseManifest{}, fmt.Errorf("decode backup base manifest: unsupported version %d, want %d", msg.ManifestVersion, ManifestVersion)
	}
	dbID, err := ids.DatabaseIDFromBytes(msg.DatabaseId)
	if err != nil {
		return BaseManifest{}, fmt.Errorf("decode backup base manifest: %w", err)
	}
	var files []BaseFile
	if len(msg.Files) > 0 {
		// Cap decoded slice capacity to the encoded wire size.
		files = make([]BaseFile, 0, min(len(msg.Files), len(data)))
		for i, f := range msg.Files {
			if len(f.Sha256) != 32 {
				return BaseManifest{}, fmt.Errorf("decode backup base manifest: file %d has sha256 length %d, want 32", i, len(f.Sha256))
			}
			var sha [32]byte
			copy(sha[:], f.Sha256)
			files = append(files, BaseFile{
				Path:   f.Path,
				SHA256: sha,
				Size:   f.Size,
				CRC32C: f.Crc32C,
			})
		}
	}
	m := BaseManifest{
		Version:         msg.ManifestVersion,
		DatabaseID:      dbID,
		ShardID:         ids.ShardID(msg.ShardId),
		CheckpointLSN:   logentry.LSN(msg.CheckpointLsn),
		Generation:      BaseGen(msg.Generation),
		CutTimeUnixNano: msg.CutTimeUnixNano,
		CatalogVersion:  ids.CatalogVersion(msg.CatalogVersion),
		ShardMapEpoch:   ids.ShardMapEpoch(msg.ShardMapEpoch),
		Files:           files,
	}
	if err := validateBaseManifest(m); err != nil {
		return BaseManifest{}, fmt.Errorf("decode backup base manifest: %w", err)
	}
	return m, nil
}

func validateBaseManifest(m BaseManifest) error {
	if m.Version != ManifestVersion {
		return fmt.Errorf("unsupported version %d, want %d", m.Version, ManifestVersion)
	}
	if m.DatabaseID == (ids.DatabaseID{}) {
		return errors.New("database ID is zero")
	}
	if err := validateShardID(m.ShardID); err != nil {
		return err
	}
	if m.Generation > MaxBaseGen {
		return fmt.Errorf("generation %d exceeds max %d", m.Generation, MaxBaseGen)
	}
	for i, f := range m.Files {
		if err := validateBaseFilePath(f.Path); err != nil {
			return fmt.Errorf("file %d: %w", i, err)
		}
	}
	return checkNoDuplicate(len(m.Files), func(i, j int) int {
		return cmp.Compare(m.Files[i].Path, m.Files[j].Path)
	}, func(i int) string {
		return fmt.Sprintf("duplicate file path %q", m.Files[i].Path)
	})
}

// EncodeWalEntryMeta deterministically encodes m as a Protobuf payload.
func EncodeWalEntryMeta(m WalEntryMeta) ([]byte, error) {
	msg := &internalv1.WalEntryMeta{
		Lsn:            uint64(m.LSN),
		TimeUnixNano:   m.TimeUnixNano,
		CatalogVersion: uint64(m.CatalogVersion),
		ShardMapEpoch:  uint64(m.ShardMapEpoch),
	}
	if refLSN, ok := m.RefLSN.Get(); ok {
		msg.RefLsn = new(uint64(refLSN))
	}
	out, err := proto.MarshalOptions{Deterministic: true}.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("encode backup WAL entry metadata: %w", err)
	}
	return out, nil
}

// DecodeWalEntryMeta decodes a WalEntryMeta Protobuf payload.
func DecodeWalEntryMeta(data []byte) (WalEntryMeta, error) {
	var msg internalv1.WalEntryMeta
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(data, &msg); err != nil {
		return WalEntryMeta{}, fmt.Errorf("decode backup WAL entry metadata: %w", err)
	}
	m := WalEntryMeta{
		LSN:            logentry.LSN(msg.Lsn),
		TimeUnixNano:   msg.TimeUnixNano,
		CatalogVersion: ids.CatalogVersion(msg.CatalogVersion),
		ShardMapEpoch:  ids.ShardMapEpoch(msg.ShardMapEpoch),
	}
	if msg.RefLsn != nil {
		m.RefLSN = opt.Some(logentry.LSN(*msg.RefLsn))
	}
	return m, nil
}

// EncodeNodeWatermarks validates and deterministically encodes w as a Protobuf
// payload.
func EncodeNodeWatermarks(w NodeWatermarks) ([]byte, error) {
	if err := validateNodeWatermarks(w); err != nil {
		return nil, fmt.Errorf("encode backup node watermarks: %w", err)
	}
	idBytes := w.DatabaseID.Bytes()
	wms := make([]*internalv1.ShardWatermark, len(w.Watermarks))
	for i, sw := range w.Watermarks {
		wms[i] = &internalv1.ShardWatermark{
			ShardId:          string(sw.ShardID),
			ShippedLsn:       uint64(sw.ShippedLSN),
			HighTimeUnixNano: sw.HighTimeUnixNano,
		}
	}
	out, err := proto.MarshalOptions{Deterministic: true}.Marshal(&internalv1.NodeWatermarks{
		DatabaseId: idBytes[:],
		WriterId:   w.WriterID,
		Watermarks: wms,
	})
	if err != nil {
		return nil, fmt.Errorf("encode backup node watermarks: %w", err)
	}
	return out, nil
}

// DecodeNodeWatermarks validates and decodes a NodeWatermarks Protobuf payload.
func DecodeNodeWatermarks(data []byte) (NodeWatermarks, error) {
	var msg internalv1.NodeWatermarks
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(data, &msg); err != nil {
		return NodeWatermarks{}, fmt.Errorf("decode backup node watermarks: %w", err)
	}
	dbID, err := ids.DatabaseIDFromBytes(msg.DatabaseId)
	if err != nil {
		return NodeWatermarks{}, fmt.Errorf("decode backup node watermarks: %w", err)
	}
	var wms []ShardWatermark
	if len(msg.Watermarks) > 0 {
		// Cap decoded slice capacity to the encoded wire size.
		wms = make([]ShardWatermark, 0, min(len(msg.Watermarks), len(data)))
		for _, sw := range msg.Watermarks {
			wms = append(wms, ShardWatermark{
				ShardID:          ids.ShardID(sw.ShardId),
				ShippedLSN:       logentry.LSN(sw.ShippedLsn),
				HighTimeUnixNano: sw.HighTimeUnixNano,
			})
		}
	}
	w := NodeWatermarks{
		DatabaseID: dbID,
		WriterID:   msg.WriterId,
		Watermarks: wms,
	}
	if err := validateNodeWatermarks(w); err != nil {
		return NodeWatermarks{}, fmt.Errorf("decode backup node watermarks: %w", err)
	}
	return w, nil
}

func validateNodeWatermarks(w NodeWatermarks) error {
	if w.DatabaseID == (ids.DatabaseID{}) {
		return errors.New("database ID is zero")
	}
	if err := validateWriterID(w.WriterID); err != nil {
		return err
	}
	for i, sw := range w.Watermarks {
		if err := validateShardID(sw.ShardID); err != nil {
			return fmt.Errorf("watermark %d: %w", i, err)
		}
	}
	return checkNoDuplicate(len(w.Watermarks), func(i, j int) int {
		return cmp.Compare(w.Watermarks[i].ShardID, w.Watermarks[j].ShardID)
	}, func(i int) string {
		return fmt.Sprintf("duplicate shard ID %q", w.Watermarks[i].ShardID)
	})
}

func checkNoDuplicate(n int, compare func(i, j int) int, msg func(i int) string) error {
	if n <= 1 {
		return nil
	}
	if n <= 16 {
		for i := range n {
			for j := i + 1; j < n; j++ {
				if compare(i, j) == 0 {
					return errors.New(msg(j))
				}
			}
		}
		return nil
	}
	order := make([]int, n)
	for i := range n {
		order[i] = i
	}
	slices.SortFunc(order, compare)
	for i := 1; i < n; i++ {
		if compare(order[i-1], order[i]) == 0 {
			return errors.New(msg(order[i]))
		}
	}
	return nil
}
