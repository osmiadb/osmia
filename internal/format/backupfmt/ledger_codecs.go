package backupfmt

import (
	"bytes"
	"cmp"
	"errors"
	"fmt"
	"slices"

	"google.golang.org/protobuf/proto"

	"github.com/osmiadb/osmia/internal/format/ids"
	"github.com/osmiadb/osmia/internal/format/logentry"
	"github.com/osmiadb/osmia/internal/format/shardmap"
	"github.com/osmiadb/osmia/internal/gen/internalv1"
	"github.com/osmiadb/osmia/internal/opt"
)

// EncodeLogItem validates and deterministically encodes item as a Protobuf
// payload.
func EncodeLogItem(item Item) ([]byte, error) {
	msg, err := encodeLogItemMsg(item)
	if err != nil {
		return nil, fmt.Errorf("encode backup log item: %w", err)
	}
	out, err := proto.MarshalOptions{Deterministic: true}.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("encode backup log item: %w", err)
	}
	return out, nil
}

// DecodeLogItem validates and decodes a LogItem Protobuf payload.
func DecodeLogItem(data []byte) (Item, error) {
	var msg internalv1.LogItem
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(data, &msg); err != nil {
		return nil, fmt.Errorf("decode backup log item: %w", err)
	}
	item, err := decodeLogItemMsg(&msg)
	if err != nil {
		return nil, fmt.Errorf("decode backup log item: %w", err)
	}
	return item, nil
}

// EncodeCommit validates and deterministically encodes c as a Protobuf payload.
func EncodeCommit(c Commit) ([]byte, error) {
	msg, err := encodeCommitMsg(c)
	if err != nil {
		return nil, fmt.Errorf("encode backup commit: %w", err)
	}
	out, err := proto.MarshalOptions{Deterministic: true}.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("encode backup commit: %w", err)
	}
	return out, nil
}

// DecodeCommit validates and decodes a LedgerCommit Protobuf payload.
func DecodeCommit(data []byte) (Commit, CommitID, error) {
	var msg internalv1.LedgerCommit
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(data, &msg); err != nil {
		return Commit{}, CommitID{}, fmt.Errorf("decode backup commit: %w", err)
	}
	c, err := decodeCommitMsg(&msg)
	if err != nil {
		return Commit{}, CommitID{}, fmt.Errorf("decode backup commit: %w", err)
	}
	return c, CommitIDOf(data), nil
}

// EncodeBackupRecord validates and deterministically encodes rec as a Protobuf
// payload.
func EncodeBackupRecord(rec BackupRecord) ([]byte, error) {
	msg, err := encodeBackupRecordMsg(rec)
	if err != nil {
		return nil, fmt.Errorf("encode backup record: %w", err)
	}
	out, err := proto.MarshalOptions{Deterministic: true}.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("encode backup record: %w", err)
	}
	return out, nil
}

// DecodeBackupRecord validates and decodes a BackupRecord Protobuf payload.
func DecodeBackupRecord(data []byte) (BackupRecord, error) {
	var msg internalv1.BackupRecord
	if err := (proto.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(data, &msg); err != nil {
		return BackupRecord{}, fmt.Errorf("decode backup record: %w", err)
	}
	rec, err := decodeBackupRecordMsg(&msg)
	if err != nil {
		return BackupRecord{}, fmt.Errorf("decode backup record: %w", err)
	}
	return rec, nil
}

func encodeHistoryRefMsg(h HistoryRef) *internalv1.LogHistory {
	id := h.ID.Bytes()
	return &internalv1.LogHistory{Index: uint64(h.Index), Id: id[:]}
}

func decodeHistoryRefMsg(msg *internalv1.LogHistory) (HistoryRef, error) {
	if msg == nil {
		return HistoryRef{}, errors.New("history ref is missing")
	}
	id, err := ids.HistoryIDFromBytes(msg.Id)
	if err != nil {
		return HistoryRef{}, err
	}
	h := HistoryRef{Index: LogIndex(msg.Index), ID: id}
	if err := h.Validate(); err != nil {
		return HistoryRef{}, err
	}
	return h, nil
}

func encodePlaceMsg(p Place) *internalv1.LogPlace {
	return &internalv1.LogPlace{History: uint64(p.History), Seq: uint64(p.Seq)}
}

func decodePlaceMsg(msg *internalv1.LogPlace) (Place, error) {
	if msg == nil {
		return Place{}, errors.New("place is missing")
	}
	p := Place{History: LogIndex(msg.History), Seq: CommitSeq(msg.Seq)}
	if err := p.Validate(); err != nil {
		return Place{}, err
	}
	return p, nil
}

func encodeFloorMsg(f Floor) *internalv1.LogFloor {
	return &internalv1.LogFloor{
		Closed:             encodePlaceMsg(f.Closed),
		Oldest:             encodePlaceMsg(f.Oldest),
		OldestTimeUnixNano: new(int64(f.OldestTime)),
	}
}

func decodeFloorMsg(msg *internalv1.LogFloor) (Floor, error) {
	if msg == nil {
		return Floor{}, errors.New("floor is missing")
	}
	closed, err := decodePlaceMsg(msg.Closed)
	if err != nil {
		return Floor{}, fmt.Errorf("floor closed: %w", err)
	}
	oldest, err := decodePlaceMsg(msg.Oldest)
	if err != nil {
		return Floor{}, fmt.Errorf("floor oldest: %w", err)
	}
	if msg.OldestTimeUnixNano == nil {
		return Floor{}, errors.New("floor oldest time is missing")
	}
	f := Floor{
		Closed:     closed,
		Oldest:     oldest,
		OldestTime: UnixNanos(*msg.OldestTimeUnixNano),
	}
	if err := f.Validate(); err != nil {
		return Floor{}, err
	}
	return f, nil
}

func encodeCutMsg(c Cut) *internalv1.LogCut {
	cid := c.CommitID.Bytes()
	return &internalv1.LogCut{
		History:        encodeHistoryRefMsg(c.History),
		Seq:            uint64(c.Seq),
		CommitId:       cid[:],
		ToTimeUnixNano: new(int64(c.ToTime)),
	}
}

func decodeCutMsg(msg *internalv1.LogCut) (Cut, error) {
	if msg == nil {
		return Cut{}, errors.New("cut is missing")
	}
	hist, err := decodeHistoryRefMsg(msg.History)
	if err != nil {
		return Cut{}, fmt.Errorf("cut: %w", err)
	}
	cid, err := CommitIDFromBytes(msg.CommitId)
	if err != nil {
		return Cut{}, fmt.Errorf("cut: %w", err)
	}
	if msg.ToTimeUnixNano == nil {
		return Cut{}, errors.New("cut to_time is missing")
	}
	c := Cut{
		History:  hist,
		Seq:      CommitSeq(msg.Seq),
		CommitID: cid,
		ToTime:   UnixNanos(*msg.ToTimeUnixNano),
	}
	if err := c.Validate(); err != nil {
		return Cut{}, err
	}
	return c, nil
}

func validateCommonItem(version uint32, id ItemID, identity ids.DatabaseHistory, current HistoryRef) error {
	if version != LogItemVersion {
		return fmt.Errorf("unsupported log item version %d, want %d", version, LogItemVersion)
	}
	if id == (ItemID{}) {
		return errors.New("item ID is zero")
	}
	if err := identity.Validate(); err != nil {
		return err
	}
	if err := current.Validate(); err != nil {
		return err
	}
	if current.ID != identity.HistoryID() {
		return errors.New("current history ID does not match item identity")
	}
	return nil
}

func validateFloorAgainstCurrent(f Floor, current HistoryRef) error {
	if err := f.Validate(); err != nil {
		return err
	}
	if f.Closed.History > current.Index {
		return fmt.Errorf("floor closed history %d exceeds current history %d", f.Closed.History, current.Index)
	}
	if f.Oldest.History > current.Index {
		return fmt.Errorf("floor oldest history %d exceeds current history %d", f.Oldest.History, current.Index)
	}
	return nil
}

func validateStartItem(s StartItem) error {
	if err := validateCommonItem(s.Version, s.ID, s.Identity, s.Current); err != nil {
		return err
	}
	if cut, ok := s.Cut.Get(); ok {
		if err := cut.Validate(); err != nil {
			return err
		}
		if cut.History.Index >= s.Current.Index {
			return fmt.Errorf("start cut history %d is not before current history %d", cut.History.Index, s.Current.Index)
		}
		if s.Identity.Number() < 2 {
			return fmt.Errorf("start with cut has history number %d, want at least 2", s.Identity.Number())
		}
	}
	if s.Current.Index > 1 && !s.Cut.IsSome() && !s.Floor.IsSome() {
		return fmt.Errorf("start item at index %d has neither cut nor floor", s.Current.Index)
	}
	if fl, ok := s.Floor.Get(); ok {
		if err := validateFloorAgainstCurrent(fl, s.Current); err != nil {
			return err
		}
		first := Place{History: s.Current.Index, Seq: 1}
		if fl.Closed != first || fl.Oldest != first {
			cut, hasCut := s.Cut.Get()
			if !hasCut {
				return fmt.Errorf("start floor %v without cut must be at %v", fl, first)
			}
			cutPlace := Place{History: cut.History.Index, Seq: cut.Seq}
			if cutPlace.Before(fl.Oldest) {
				return fmt.Errorf("start cut %v is before floor oldest %v", cutPlace, fl.Oldest)
			}
		}
	}
	return nil
}

func validateCloseItem(c CloseItem) error {
	if err := validateCommonItem(c.Version, c.ID, c.Identity, c.Current); err != nil {
		return err
	}
	if err := validateFloorAgainstCurrent(c.Floor, c.Current); err != nil {
		return err
	}
	if c.Retention < 0 {
		return fmt.Errorf("close item retention %d is negative", c.Retention)
	}
	return nil
}

func encodeLogItemMsg(item Item) (*internalv1.LogItem, error) {
	if item == nil {
		return nil, errors.New("log item is nil")
	}
	switch it := item.(type) {
	case StartItem:
		if err := validateStartItem(it); err != nil {
			return nil, err
		}
		idBytes := it.ID.Bytes()
		dbBytes := it.Identity.DatabaseID().Bytes()
		msg := &internalv1.LogItem{
			Version:           it.Version,
			Kind:              internalv1.LogKind_LOG_KIND_START,
			ItemId:            idBytes[:],
			WrittenAtUnixNano: new(int64(it.WrittenAt)),
			DatabaseId:        dbBytes[:],
			Number:            uint64(it.Identity.Number()),
			Current:           encodeHistoryRefMsg(it.Current),
		}
		if cut, ok := it.Cut.Get(); ok {
			msg.Cut = encodeCutMsg(cut)
		}
		if fl, ok := it.Floor.Get(); ok {
			msg.Floor = encodeFloorMsg(fl)
		}
		return msg, nil
	case CloseItem:
		if err := validateCloseItem(it); err != nil {
			return nil, err
		}
		idBytes := it.ID.Bytes()
		dbBytes := it.Identity.DatabaseID().Bytes()
		return &internalv1.LogItem{
			Version:           it.Version,
			Kind:              internalv1.LogKind_LOG_KIND_CLOSE,
			ItemId:            idBytes[:],
			WrittenAtUnixNano: new(int64(it.WrittenAt)),
			DatabaseId:        dbBytes[:],
			Number:            uint64(it.Identity.Number()),
			Current:           encodeHistoryRefMsg(it.Current),
			Floor:             encodeFloorMsg(it.Floor),
			RetentionNanos:    new(int64(it.Retention)),
		}, nil
	default:
		return nil, fmt.Errorf("unknown log item type %T", item)
	}
}

func decodeLogItemMsg(msg *internalv1.LogItem) (Item, error) {
	if msg == nil {
		return nil, errors.New("log item is missing")
	}
	if msg.Version != LogItemVersion {
		return nil, fmt.Errorf("unsupported log item version %d, want %d", msg.Version, LogItemVersion)
	}
	id, err := ItemIDFromBytes(msg.ItemId)
	if err != nil {
		return nil, err
	}
	if msg.WrittenAtUnixNano == nil {
		return nil, errors.New("written_at is missing")
	}
	dbID, err := ids.DatabaseIDFromBytes(msg.DatabaseId)
	if err != nil {
		return nil, err
	}
	current, err := decodeHistoryRefMsg(msg.Current)
	if err != nil {
		return nil, err
	}
	identity, err := ids.NewDatabaseHistory(dbID, ids.HistoryNumber(msg.Number), current.ID)
	if err != nil {
		return nil, err
	}
	writtenAt := UnixNanos(*msg.WrittenAtUnixNano)
	switch msg.Kind {
	case internalv1.LogKind_LOG_KIND_START:
		if msg.RetentionNanos != nil {
			return nil, errors.New("start item must not carry retention_nanos")
		}
		var cut opt.Val[Cut]
		if msg.Cut != nil {
			c, err := decodeCutMsg(msg.Cut)
			if err != nil {
				return nil, err
			}
			cut = opt.Some(c)
		}
		var fl opt.Val[Floor]
		if msg.Floor != nil {
			f, err := decodeFloorMsg(msg.Floor)
			if err != nil {
				return nil, err
			}
			fl = opt.Some(f)
		}
		it := StartItem{
			Version:   msg.Version,
			ID:        id,
			WrittenAt: writtenAt,
			Identity:  identity,
			Current:   current,
			Cut:       cut,
			Floor:     fl,
		}
		if err := validateStartItem(it); err != nil {
			return nil, err
		}
		return it, nil
	case internalv1.LogKind_LOG_KIND_CLOSE:
		if msg.Cut != nil {
			return nil, errors.New("close item must not carry cut")
		}
		fl, err := decodeFloorMsg(msg.Floor)
		if err != nil {
			return nil, err
		}
		if msg.RetentionNanos == nil {
			return nil, errors.New("close item retention_nanos is missing")
		}
		it := CloseItem{
			Version:   msg.Version,
			ID:        id,
			WrittenAt: writtenAt,
			Identity:  identity,
			Current:   current,
			Floor:     fl,
			Retention: DurationNanos(*msg.RetentionNanos),
		}
		if err := validateCloseItem(it); err != nil {
			return nil, err
		}
		return it, nil
	case internalv1.LogKind_LOG_KIND_UNSPECIFIED:
		return nil, errors.New("log item kind is unspecified")
	default:
		return nil, fmt.Errorf("unsupported log item kind %d", msg.Kind)
	}
}

func validateBaseState(st BaseState) (opt.Val[DestinationID], error) {
	var dest opt.Val[DestinationID]
	for i, b := range st.Bases {
		if !shardmap.IsValidShardID(b.ShardID) {
			return opt.None[DestinationID](), fmt.Errorf("base %d: shard ID %q is not a canonical shard ID", i, b.ShardID)
		}
		parsed, ok := ParseHistoryObject(b.Manifest)
		if !ok {
			return opt.None[DestinationID](), fmt.Errorf("base %d: manifest key %q is not a base file key", i, b.Manifest.String())
		}
		fileObj, isFile := parsed.(FileObject)
		if !isFile {
			return opt.None[DestinationID](), fmt.Errorf("base %d: manifest key %q is not a base file key", i, b.Manifest.String())
		}
		if fileObj.Shard != b.ShardID {
			return opt.None[DestinationID](), fmt.Errorf("base %d: manifest key shard %q does not match shard %q", i, fileObj.Shard, b.ShardID)
		}
		if want, hasWant := dest.Get(); hasWant && fileObj.Destination != want {
			return opt.None[DestinationID](), fmt.Errorf("base %d: manifest key destination %s does not match %s", i, fileObj.Destination, want)
		}
		dest = opt.Some(fileObj.Destination)
		if err := b.WalFrom.Validate(); err != nil {
			return opt.None[DestinationID](), fmt.Errorf("base %d wal_from: %w", i, err)
		}
	}
	if err := checkNoDuplicate(len(st.Bases), func(i, j int) int {
		return cmp.Compare(st.Bases[i].ShardID, st.Bases[j].ShardID)
	}, func(i int) string {
		return fmt.Sprintf("duplicate base shard ID %q", st.Bases[i].ShardID)
	}); err != nil {
		return opt.None[DestinationID](), err
	}
	return dest, nil
}

func validateCommit(c Commit) error {
	if c.Version != CommitVersion {
		return fmt.Errorf("unsupported commit version %d, want %d", c.Version, CommitVersion)
	}
	if err := c.Place.Validate(); err != nil {
		return err
	}
	prev, hasPrev := c.PreviousCommitID.Get()
	if c.Place.Seq == 1 && hasPrev {
		return errors.New("first commit of a history must not have previous_commit_id")
	}
	if c.Place.Seq > 1 {
		if !hasPrev {
			return errors.New("previous_commit_id is missing")
		}
		if prev == (CommitID{}) {
			return errors.New("previous_commit_id is zero")
		}
	}
	if c.BootSeq == 0 || c.BootSeq > c.Place.Seq {
		return fmt.Errorf("boot_seq %d is outside 1..%d", c.BootSeq, c.Place.Seq)
	}
	if c.BootID == (ProcessID{}) {
		return errors.New("boot_id is zero")
	}
	if c.Nonce == (CommitNonce{}) {
		return errors.New("nonce is zero")
	}
	if d, ok := c.CutDate.Get(); ok && d >= c.CutTime {
		return fmt.Errorf("cut_date %d is not before cut_time %d", d, c.CutTime)
	}
	if ld, ok := c.LastDated.Get(); ok {
		if err := ld.Validate(); err != nil {
			return fmt.Errorf("last_dated: %w", err)
		}
		if !ld.Before(c.Place) {
			return fmt.Errorf("last_dated %v is not before commit place %v", ld, c.Place)
		}
	}
	if lr, ok := c.LastRestorable.Get(); ok {
		if err := lr.Validate(); err != nil {
			return fmt.Errorf("last_restorable: %w", err)
		}
		if !lr.Before(c.Place) {
			return fmt.Errorf("last_restorable %v is not before commit place %v", lr, c.Place)
		}
	}
	for i, e := range c.Ends {
		if !shardmap.IsValidShardID(e.ShardID) {
			return fmt.Errorf("end %d: shard ID %q is not a canonical shard ID", i, e.ShardID)
		}
	}
	if err := checkNoDuplicate(len(c.Ends), func(i, j int) int {
		return cmp.Compare(c.Ends[i].ShardID, c.Ends[j].ShardID)
	}, func(i int) string {
		return fmt.Sprintf("duplicate end shard ID %q", c.Ends[i].ShardID)
	}); err != nil {
		return err
	}
	var dest opt.Val[DestinationID]
	for i, w := range c.WAL {
		if !shardmap.IsValidShardID(w.ShardID) {
			return fmt.Errorf("wal %d: shard ID %q is not a canonical shard ID", i, w.ShardID)
		}
		if w.FirstLSN == 0 {
			return fmt.Errorf("wal %d: first_lsn is 0", i)
		}
		if w.LastLSN < w.FirstLSN {
			return fmt.Errorf("wal %d: last_lsn %d is before first_lsn %d", i, w.LastLSN, w.FirstLSN)
		}
		switch p := w.Payload.(type) {
		case InlineWAL:
		case ObjectWAL:
			parsed, ok := ParseHistoryObject(p.Key)
			if !ok {
				return fmt.Errorf("wal %d: object key %q is not a WAL key", i, p.Key.String())
			}
			walObj, isWAL := parsed.(WALObject)
			if !isWAL {
				return fmt.Errorf("wal %d: object key %q is not a WAL key", i, p.Key.String())
			}
			if walObj.History.Index != c.Place.History || walObj.Seq != c.Place.Seq {
				return fmt.Errorf("wal %d: object key %q belongs to history %d commit %d, not history %d commit %d", i, p.Key.String(), walObj.History.Index, walObj.Seq, c.Place.History, c.Place.Seq)
			}
			if want, hasWant := dest.Get(); hasWant && walObj.Destination != want {
				return fmt.Errorf("wal %d: object key destination %s does not match %s", i, walObj.Destination, want)
			}
			dest = opt.Some(walObj.Destination)
		case nil:
			return fmt.Errorf("wal %d: payload is missing", i)
		default:
			return fmt.Errorf("wal %d: unknown payload type %T", i, w.Payload)
		}
	}
	switch b := c.Bases.(type) {
	case NoBases:
		if c.Restorable {
			return errors.New("restorable commit must have bases")
		}
	case NewBases:
		if len(b.State.Bases) == 0 {
			return errors.New("new_state has no bases")
		}
		baseDest, err := validateBaseState(b.State)
		if err != nil {
			return err
		}
		if bd, hasBD := baseDest.Get(); hasBD {
			if want, hasWant := dest.Get(); hasWant && bd != want {
				return fmt.Errorf("new_state: manifest key destination %s does not match commit WAL destination %s", bd, want)
			}
		}
	case BasesAt:
		if b.Seq == 0 || b.Seq >= c.Place.Seq {
			return fmt.Errorf("state_seq %d is outside 1..%d", b.Seq, c.Place.Seq-1)
		}
	case nil:
		return errors.New("bases is nil")
	default:
		return fmt.Errorf("unknown bases type %T", c.Bases)
	}
	return nil
}

func encodeCommitMsg(c Commit) (*internalv1.LedgerCommit, error) {
	if err := validateCommit(c); err != nil {
		return nil, err
	}
	bootID := c.BootID.Bytes()
	nonce := c.Nonce.Bytes()
	msg := &internalv1.LedgerCommit{
		Version:         c.Version,
		Place:           encodePlaceMsg(c.Place),
		BootSeq:         uint64(c.BootSeq),
		BootId:          bootID[:],
		CutTimeUnixNano: new(int64(c.CutTime)),
		Restorable:      new(c.Restorable),
		Nonce:           nonce[:],
	}
	if prev, ok := c.PreviousCommitID.Get(); ok {
		b := prev.Bytes()
		msg.PreviousCommitId = b[:]
	}
	if d, ok := c.CutDate.Get(); ok {
		msg.CutDateUnixNano = new(int64(d))
	}
	if ld, ok := c.LastDated.Get(); ok {
		msg.LastDated = encodePlaceMsg(ld)
	}
	if lr, ok := c.LastRestorable.Get(); ok {
		msg.LastRestorable = encodePlaceMsg(lr)
	}
	if len(c.Ends) > 0 {
		msg.Ends = make([]*internalv1.ShardEnd, len(c.Ends))
		for i, e := range c.Ends {
			se := &internalv1.ShardEnd{
				ShardId:           string(e.ShardID),
				Lsn:               new(uint64(e.LSN)),
				WalBytesSinceBase: new(e.WalBytesSinceBase),
			}
			if hole, ok := e.HoleLSN.Get(); ok {
				se.HoleLsn = new(uint64(hole))
			}
			msg.Ends[i] = se
		}
	}
	if len(c.WAL) > 0 {
		msg.Wal = make([]*internalv1.CommitWal, len(c.WAL))
		for i, w := range c.WAL {
			cw := &internalv1.CommitWal{
				ShardId:  string(w.ShardID),
				FirstLsn: uint64(w.FirstLSN),
				LastLsn:  uint64(w.LastLSN),
			}
			switch p := w.Payload.(type) {
			case InlineWAL:
				frames := p.Frames
				if frames == nil {
					frames = []byte{}
				}
				cw.Payload = &internalv1.CommitWal_Frames{Frames: frames}
			case ObjectWAL:
				cw.Payload = &internalv1.CommitWal_Object{Object: p.Key.String()}
			}
			msg.Wal[i] = cw
		}
	}
	switch b := c.Bases.(type) {
	case NoBases:
		msg.Bases = &internalv1.LedgerCommit_NoBases{NoBases: &internalv1.NoBases{}}
	case NewBases:
		bs := make([]*internalv1.ShardBase, len(b.State.Bases))
		for i, sb := range b.State.Bases {
			bs[i] = &internalv1.ShardBase{
				ShardId:         string(sb.ShardID),
				CheckpointLsn:   new(uint64(sb.CheckpointLSN)),
				CutTimeUnixNano: new(int64(sb.CutTime)),
				Manifest:        sb.Manifest.String(),
				LiveBytes:       new(sb.LiveBytes),
				WalFrom:         encodePlaceMsg(sb.WalFrom),
				TakenAtUnixNano: new(int64(sb.TakenAt)),
			}
		}
		msg.Bases = &internalv1.LedgerCommit_NewState{NewState: &internalv1.BaseState{Bases: bs}}
	case BasesAt:
		msg.Bases = &internalv1.LedgerCommit_StateSeq{StateSeq: uint64(b.Seq)}
	}
	return msg, nil
}

func decodeCommitMsg(msg *internalv1.LedgerCommit) (Commit, error) {
	if msg == nil {
		return Commit{}, errors.New("commit is missing")
	}
	if msg.Version != CommitVersion {
		return Commit{}, fmt.Errorf("unsupported commit version %d, want %d", msg.Version, CommitVersion)
	}
	place, err := decodePlaceMsg(msg.Place)
	if err != nil {
		return Commit{}, err
	}
	var prev opt.Val[CommitID]
	if len(msg.PreviousCommitId) > 0 {
		id, err := CommitIDFromBytes(msg.PreviousCommitId)
		if err != nil {
			return Commit{}, fmt.Errorf("previous_commit_id: %w", err)
		}
		prev = opt.Some(id)
	}
	bootID, err := ProcessIDFromBytes(msg.BootId)
	if err != nil {
		return Commit{}, err
	}
	if msg.CutTimeUnixNano == nil {
		return Commit{}, errors.New("cut_time is missing")
	}
	if msg.Restorable == nil {
		return Commit{}, errors.New("restorable is missing")
	}
	var cutDate opt.Val[UnixNanos]
	if msg.CutDateUnixNano != nil {
		cutDate = opt.Some(UnixNanos(*msg.CutDateUnixNano))
	}
	var lastDated opt.Val[Place]
	if msg.LastDated != nil {
		ld, err := decodePlaceMsg(msg.LastDated)
		if err != nil {
			return Commit{}, fmt.Errorf("last_dated: %w", err)
		}
		lastDated = opt.Some(ld)
	}
	var lastRestorable opt.Val[Place]
	if msg.LastRestorable != nil {
		lr, err := decodePlaceMsg(msg.LastRestorable)
		if err != nil {
			return Commit{}, fmt.Errorf("last_restorable: %w", err)
		}
		lastRestorable = opt.Some(lr)
	}
	var ends []ShardEnd
	if len(msg.Ends) > 0 {
		ends = make([]ShardEnd, len(msg.Ends))
		for i, e := range msg.Ends {
			if e == nil {
				return Commit{}, fmt.Errorf("end %d is nil", i)
			}
			if e.Lsn == nil {
				return Commit{}, fmt.Errorf("end %d: lsn is missing", i)
			}
			if e.WalBytesSinceBase == nil {
				return Commit{}, fmt.Errorf("end %d: wal_bytes_since_base is missing", i)
			}
			var hole opt.Val[logentry.LSN]
			if e.HoleLsn != nil {
				hole = opt.Some(logentry.LSN(*e.HoleLsn))
			}
			ends[i] = ShardEnd{
				ShardID:           ids.ShardID(e.ShardId),
				LSN:               logentry.LSN(*e.Lsn),
				WalBytesSinceBase: *e.WalBytesSinceBase,
				HoleLSN:           hole,
			}
		}
	}
	var wal []CommitWAL
	if len(msg.Wal) > 0 {
		wal = make([]CommitWAL, len(msg.Wal))
		for i, w := range msg.Wal {
			if w == nil {
				return Commit{}, fmt.Errorf("wal %d is nil", i)
			}
			var payload WalPayload
			switch p := w.Payload.(type) {
			case *internalv1.CommitWal_Frames:
				frames := bytes.Clone(p.Frames)
				if frames == nil {
					frames = []byte{}
				}
				payload = InlineWAL{Frames: frames}
			case *internalv1.CommitWal_Object:
				key, err := ParseObjectKey(p.Object)
				if err != nil {
					return Commit{}, fmt.Errorf("wal %d: %w", i, err)
				}
				payload = ObjectWAL{Key: key}
			case nil:
				return Commit{}, fmt.Errorf("wal %d: payload is missing", i)
			}
			wal[i] = CommitWAL{
				ShardID:  ids.ShardID(w.ShardId),
				FirstLSN: logentry.LSN(w.FirstLsn),
				LastLSN:  logentry.LSN(w.LastLsn),
				Payload:  payload,
			}
		}
	}
	var bases CommitBases
	switch b := msg.Bases.(type) {
	case nil:
		return Commit{}, errors.New("bases is missing")
	case *internalv1.LedgerCommit_NoBases:
		if b.NoBases == nil {
			return Commit{}, errors.New("no_bases is nil")
		}
		bases = NoBases{}
	case *internalv1.LedgerCommit_NewState:
		if b.NewState == nil {
			return Commit{}, errors.New("new_state is nil")
		}
		var list []ShardBase
		if len(b.NewState.Bases) > 0 {
			list = make([]ShardBase, len(b.NewState.Bases))
			for i, sb := range b.NewState.Bases {
				if sb == nil {
					return Commit{}, fmt.Errorf("base %d is nil", i)
				}
				if sb.CheckpointLsn == nil {
					return Commit{}, fmt.Errorf("base %d: checkpoint_lsn is missing", i)
				}
				if sb.CutTimeUnixNano == nil {
					return Commit{}, fmt.Errorf("base %d: cut_time is missing", i)
				}
				manifest, err := ParseObjectKey(sb.Manifest)
				if err != nil {
					return Commit{}, fmt.Errorf("base %d: manifest: %w", i, err)
				}
				if sb.LiveBytes == nil {
					return Commit{}, fmt.Errorf("base %d: live_bytes is missing", i)
				}
				walFrom, err := decodePlaceMsg(sb.WalFrom)
				if err != nil {
					return Commit{}, fmt.Errorf("base %d: wal_from: %w", i, err)
				}
				if sb.TakenAtUnixNano == nil {
					return Commit{}, fmt.Errorf("base %d: taken_at is missing", i)
				}
				list[i] = ShardBase{
					ShardID:       ids.ShardID(sb.ShardId),
					CheckpointLSN: logentry.LSN(*sb.CheckpointLsn),
					CutTime:       UnixNanos(*sb.CutTimeUnixNano),
					Manifest:      manifest,
					LiveBytes:     *sb.LiveBytes,
					WalFrom:       walFrom,
					TakenAt:       UnixNanos(*sb.TakenAtUnixNano),
				}
			}
		}
		bases = NewBases{State: BaseState{Bases: list}}
	case *internalv1.LedgerCommit_StateSeq:
		bases = BasesAt{Seq: CommitSeq(b.StateSeq)}
	}
	nonce, err := CommitNonceFromBytes(msg.Nonce)
	if err != nil {
		return Commit{}, err
	}
	c := Commit{
		Version:          msg.Version,
		Place:            place,
		PreviousCommitID: prev,
		BootSeq:          CommitSeq(msg.BootSeq),
		BootID:           bootID,
		CutTime:          UnixNanos(*msg.CutTimeUnixNano),
		CutDate:          cutDate,
		LastDated:        lastDated,
		Restorable:       *msg.Restorable,
		LastRestorable:   lastRestorable,
		Ends:             ends,
		WAL:              wal,
		Bases:            bases,
		Nonce:            nonce,
	}
	if err := validateCommit(c); err != nil {
		return Commit{}, err
	}
	return c, nil
}

func validateOpenStart(open OpenStart) error {
	if err := open.Identity.Validate(); err != nil {
		return err
	}
	if n := len(open.SentItemIDs); n < 1 || n > MaxSentItemIDs {
		return fmt.Errorf("%d sent item IDs, want 1 to %d", n, MaxSentItemIDs)
	}
	for i, id := range open.SentItemIDs {
		if id == (ItemID{}) {
			return fmt.Errorf("sent item ID %d is zero", i)
		}
		if slices.Contains(open.SentItemIDs[:i], id) {
			return fmt.Errorf("sent item ID %s stands twice", id)
		}
	}
	return nil
}

func validateBackupRecord(rec BackupRecord) error {
	if rec.Version != BackupRecordVersion {
		return fmt.Errorf("unsupported backup record version %d, want %d", rec.Version, BackupRecordVersion)
	}
	for i, h := range rec.Histories {
		if h.URL == "" {
			return fmt.Errorf("history %d: url is empty", i)
		}
		switch st := h.State.(type) {
		case KnownLog:
			if st.DestinationID == (DestinationID{}) {
				return fmt.Errorf("history %d: destination ID is zero", i)
			}
			if st.LastItem.Index == 0 {
				return fmt.Errorf("history %d: last item index is 0", i)
			}
			if _, err := encodeLogItemMsg(st.LastItem.Item); err != nil {
				return fmt.Errorf("history %d: last item: %w", i, err)
			}
			if st.LastItem.Index == 1 && st.DestinationID != DestinationIDOf(st.LastItem.Item.ItemID()) {
				return fmt.Errorf("history %d: destination ID does not match log item 1 ID", i)
			}
			if lc, ok := st.LastCommit.Get(); ok {
				if lc.Seq == 0 {
					return fmt.Errorf("history %d: last commit seq is 0", i)
				}
				if lc.ID == (CommitID{}) {
					return fmt.Errorf("history %d: last commit ID is zero", i)
				}
			}
			for j, id := range st.SentCommitIDs {
				if id == (CommitID{}) {
					return fmt.Errorf("history %d: sent commit ID %d is zero", i, j)
				}
			}
		case OpenStart:
			if err := validateOpenStart(st); err != nil {
				return fmt.Errorf("history %d: open start: %w", i, err)
			}
		case nil:
			return fmt.Errorf("history %d: state is missing", i)
		default:
			return fmt.Errorf("history %d: unknown state type %T", i, h.State)
		}
	}
	if src, ok := rec.Source.Get(); ok {
		if src.DestinationID == (DestinationID{}) {
			return errors.New("source destination ID is zero")
		}
		if src.DatabaseID == (ids.DatabaseID{}) {
			return errors.New("source database ID is zero")
		}
		if err := src.Current.Validate(); err != nil {
			return fmt.Errorf("source current: %w", err)
		}
		if err := src.Cut.Validate(); err != nil {
			return fmt.Errorf("source cut: %w", err)
		}
	}
	if sup, ok := rec.Superseded.Get(); ok {
		if err := sup.Validate(); err != nil {
			return fmt.Errorf("superseded: %w", err)
		}
	}
	if err := validateTakeoverState(rec.Takeover); err != nil {
		return fmt.Errorf("takeover: %w", err)
	}
	return nil
}

func validateTakeoverStartBytes(draft TakeoverDraft, startBytes []byte) (StartItem, error) {
	if len(startBytes) == 0 {
		return StartItem{}, errors.New("start bytes are empty")
	}
	hdr, payload, err := DecodeEnvelope(startBytes)
	if err != nil {
		return StartItem{}, fmt.Errorf("start bytes envelope: %w", err)
	}
	item, err := DecodeLogItem(payload)
	if err != nil {
		return StartItem{}, fmt.Errorf("start bytes item: %w", err)
	}
	st, ok := item.(StartItem)
	if !ok {
		return StartItem{}, fmt.Errorf("start bytes hold %T, want StartItem", item)
	}
	if hdr.DatabaseID != st.Identity.DatabaseID() {
		return StartItem{}, errors.New("start bytes envelope database ID does not match item database ID")
	}
	if st.Current.Index != draft.LastItemIndex+1 {
		return StartItem{}, fmt.Errorf("start item index %d does not equal %d + 1", st.Current.Index, draft.LastItemIndex)
	}
	if st.Current.ID != draft.HistoryID {
		return StartItem{}, errors.New("start item history ID does not match draft history ID")
	}
	if st.Identity.DatabaseID() != draft.Summary.DatabaseID {
		return StartItem{}, errors.New("start item database ID does not match summary database ID")
	}
	if st.Identity.Number() != draft.Summary.HistoryNumber {
		return StartItem{}, fmt.Errorf("start item history number %d does not match summary history number %d", st.Identity.Number(), draft.Summary.HistoryNumber)
	}
	if st.Identity.HistoryID() != draft.HistoryID {
		return StartItem{}, errors.New("start item identity history ID does not match draft history ID")
	}
	if _, hasParent := draft.Summary.Parent.(TakeoverParentCut); st.Cut.IsSome() != hasParent {
		return StartItem{}, errors.New("start item cut presence does not match summary parent history presence")
	}
	return st, nil
}

func validateTakeoverState(state TakeoverState) error {
	switch st := state.(type) {
	case TakeoverNone:
		return nil
	case TakeoverSending:
		return st.Draft.Validate()
	case TakeoverAsked:
		if err := st.Draft.Validate(); err != nil {
			return err
		}
		if st.Commit1ID == (CommitID{}) {
			return errors.New("commit 1 ID is zero")
		}
		_, err := validateTakeoverStartBytes(st.Draft, st.StartBytes)
		return err
	case TakeoverWon:
		if err := st.Draft.Validate(); err != nil {
			return err
		}
		if st.Commit1ID == (CommitID{}) {
			return errors.New("commit 1 ID is zero")
		}
		item, err := validateTakeoverStartBytes(st.Draft, st.StartBytes)
		if err != nil {
			return err
		}
		if err := st.Identity.Validate(); err != nil {
			return err
		}
		if st.Identity != item.Identity {
			return errors.New("won identity does not match start item identity")
		}
		wantRestored := st.Draft.Summary.SourceKind == TakeoverSourceRestored
		if st.Restored != wantRestored {
			return fmt.Errorf("won restored=%t does not match source kind %s", st.Restored, st.Draft.Summary.SourceKind)
		}
		return nil
	case nil:
		return errors.New("state is nil")
	default:
		return fmt.Errorf("unknown takeover state %T", state)
	}
}

func encodeBackupRecordMsg(rec BackupRecord) (*internalv1.BackupRecord, error) {
	if err := validateBackupRecord(rec); err != nil {
		return nil, err
	}
	msg := &internalv1.BackupRecord{
		Version: rec.Version,
	}
	if len(rec.Histories) > 0 {
		msg.Histories = make([]*internalv1.LocalHistory, len(rec.Histories))
		for i, h := range rec.Histories {
			lh := &internalv1.LocalHistory{Url: h.URL}
			switch st := h.State.(type) {
			case KnownLog:
				destBytes := st.DestinationID.Bytes()
				lh.DestinationId = destBytes[:]
				itemMsg, err := encodeLogItemMsg(st.LastItem.Item)
				if err != nil {
					return nil, err
				}
				lh.LastItem = &internalv1.KnownItem{Index: uint64(st.LastItem.Index), Item: itemMsg}
				if lc, ok := st.LastCommit.Get(); ok {
					b := lc.ID.Bytes()
					lh.LastCommit = &internalv1.CommitRef{Seq: uint64(lc.Seq), Id: b[:]}
				}
				if len(st.SentCommitIDs) > 0 {
					lh.SentCommitIds = make([][]byte, len(st.SentCommitIDs))
					for j, id := range st.SentCommitIDs {
						b := id.Bytes()
						lh.SentCommitIds[j] = b[:]
					}
				}
			case OpenStart:
				dbBytes, histBytes := st.Identity.DatabaseID().Bytes(), st.Identity.HistoryID().Bytes()
				lh.OpenStart = &internalv1.OpenStart{
					DatabaseId:  dbBytes[:],
					Number:      uint64(st.Identity.Number()),
					HistoryId:   histBytes[:],
					SentItemIds: make([][]byte, len(st.SentItemIDs)),
				}
				for j, id := range st.SentItemIDs {
					b := id.Bytes()
					lh.OpenStart.SentItemIds[j] = b[:]
				}
			}
			msg.Histories[i] = lh
		}
	}
	if src, ok := rec.Source.Get(); ok {
		destBytes := src.DestinationID.Bytes()
		dbBytes := src.DatabaseID.Bytes()
		msg.Source = &internalv1.BackupSource{
			DestinationId: destBytes[:],
			DatabaseId:    dbBytes[:],
			Current:       encodeHistoryRefMsg(src.Current),
			Cut:           encodeCutMsg(src.Cut),
		}
		if t, ok := src.FirstLocalChange.Get(); ok {
			msg.Source.FirstLocalChangeUnixNano = new(int64(t))
		}
	}
	if sup, ok := rec.Superseded.Get(); ok {
		dbBytes, histBytes := sup.Identity.DatabaseID().Bytes(), sup.Identity.HistoryID().Bytes()
		msg.Superseded = &internalv1.SupersededMark{
			DatabaseId:          dbBytes[:],
			Number:              uint64(sup.Identity.Number()),
			HistoryId:           histBytes[:],
			SupersededByHistory: uint64(sup.ByHistory),
		}
	}
	if ts := encodeTakeoverStateMsg(rec.Takeover); ts != nil {
		msg.TakeoverState = ts
	}
	return msg, nil
}

func encodeTakeoverSummaryMsg(s TakeoverSummary) *internalv1.TakeoverSummary {
	dbBytes, histBytes := s.DatabaseID.Bytes(), s.HistoryID.Bytes()
	var kind internalv1.TakeoverSourceKind
	switch s.SourceKind {
	case TakeoverSourceRestored:
		kind = internalv1.TakeoverSourceKind_TAKEOVER_SOURCE_KIND_RESTORED
	case TakeoverSourceExisting:
		kind = internalv1.TakeoverSourceKind_TAKEOVER_SOURCE_KIND_EXISTING
	}
	msg := &internalv1.TakeoverSummary{
		DatabaseId:            dbBytes[:],
		PreviousHistoryNumber: uint64(s.PreviousHistoryNumber),
		HistoryNumber:         uint64(s.HistoryNumber),
		HistoryId:             histBytes[:],
		SourceKind:            kind,
		ShardCount:            s.ShardCount,
		UploadedBytes:         s.UploadedBytes,
		ReusedBytes:           s.ReusedBytes,
	}
	switch p := s.Parent.(type) {
	case TakeoverParentCut:
		msg.Parent = &internalv1.TakeoverSummary_ParentCut{ParentCut: &internalv1.TakeoverParentCut{
			HistoryNumber:   uint64(p.HistoryNumber),
			CutTimeUnixNano: int64(p.CutTime),
			Restorable:      p.Restorable,
		}}
	case TakeoverNoParent:
		msg.Parent = &internalv1.TakeoverSummary_NoParent{NoParent: &internalv1.TakeoverNoParent{
			Reason: encodeTakeoverNoCutReason(p.Reason),
		}}
	}
	if t, ok := s.DiscardedFrom.Get(); ok {
		msg.DiscardedFromUnixNano = new(int64(t))
	}
	if t, ok := s.DiscardedTo.Get(); ok {
		msg.DiscardedToUnixNano = new(int64(t))
	}
	return msg
}

func encodeTakeoverNoCutReason(r TakeoverNoCutReason) internalv1.TakeoverNoCutReason {
	switch r {
	case TakeoverNoCutClosed:
		return internalv1.TakeoverNoCutReason_TAKEOVER_NO_CUT_REASON_CLOSED
	case TakeoverNoCutNoCommit:
		return internalv1.TakeoverNoCutReason_TAKEOVER_NO_CUT_REASON_NO_COMMIT
	}
	return internalv1.TakeoverNoCutReason_TAKEOVER_NO_CUT_REASON_UNSPECIFIED
}

func decodeTakeoverNoCutReason(r internalv1.TakeoverNoCutReason) (TakeoverNoCutReason, error) {
	switch r {
	case internalv1.TakeoverNoCutReason_TAKEOVER_NO_CUT_REASON_CLOSED:
		return TakeoverNoCutClosed, nil
	case internalv1.TakeoverNoCutReason_TAKEOVER_NO_CUT_REASON_NO_COMMIT:
		return TakeoverNoCutNoCommit, nil
	case internalv1.TakeoverNoCutReason_TAKEOVER_NO_CUT_REASON_UNSPECIFIED:
	}
	return 0, fmt.Errorf("takeover no-cut reason %d is invalid", r)
}

func encodeTakeoverDraftMsg(d TakeoverDraft) *internalv1.TakeoverDraft {
	destBytes := d.DestinationID.Bytes()
	lastBytes := d.LastItemID.Bytes()
	histBytes := d.HistoryID.Bytes()
	return &internalv1.TakeoverDraft{
		Url:           d.URL,
		DestinationId: destBytes[:],
		LastItemIndex: uint64(d.LastItemIndex),
		LastItemId:    lastBytes[:],
		HistoryId:     histBytes[:],
		Summary:       encodeTakeoverSummaryMsg(d.Summary),
	}
}

func encodeTakeoverStateMsg(state TakeoverState) *internalv1.TakeoverState {
	switch st := state.(type) {
	case TakeoverNone:
		return nil
	case TakeoverSending:
		return &internalv1.TakeoverState{
			State: &internalv1.TakeoverState_Sending{
				Sending: &internalv1.TakeoverSending{Draft: encodeTakeoverDraftMsg(st.Draft)},
			},
		}
	case TakeoverAsked:
		cid := st.Commit1ID.Bytes()
		return &internalv1.TakeoverState{
			State: &internalv1.TakeoverState_Asked{
				Asked: &internalv1.TakeoverAsked{
					Draft:      encodeTakeoverDraftMsg(st.Draft),
					Commit1Id:  cid[:],
					StartBytes: bytes.Clone(st.StartBytes),
				},
			},
		}
	case TakeoverWon:
		cid := st.Commit1ID.Bytes()
		dbBytes, histBytes := st.Identity.DatabaseID().Bytes(), st.Identity.HistoryID().Bytes()
		return &internalv1.TakeoverState{
			State: &internalv1.TakeoverState_Won{
				Won: &internalv1.TakeoverWon{
					Draft:      encodeTakeoverDraftMsg(st.Draft),
					Commit1Id:  cid[:],
					StartBytes: bytes.Clone(st.StartBytes),
					DatabaseId: dbBytes[:],
					Number:     uint64(st.Identity.Number()),
					HistoryId:  histBytes[:],
					Restored:   st.Restored,
				},
			},
		}
	default:
		return nil
	}
}

func decodeOpenStartMsg(msg *internalv1.OpenStart) (OpenStart, error) {
	dbID, err := ids.DatabaseIDFromBytes(msg.DatabaseId)
	if err != nil {
		return OpenStart{}, err
	}
	histID, err := ids.HistoryIDFromBytes(msg.HistoryId)
	if err != nil {
		return OpenStart{}, err
	}
	identity, err := ids.NewDatabaseHistory(dbID, ids.HistoryNumber(msg.Number), histID)
	if err != nil {
		return OpenStart{}, err
	}
	if n := len(msg.SentItemIds); n < 1 || n > MaxSentItemIDs {
		return OpenStart{}, fmt.Errorf("%d sent item IDs, want 1 to %d", n, MaxSentItemIDs)
	}
	open := OpenStart{
		Identity:    identity,
		SentItemIDs: make([]ItemID, len(msg.SentItemIds)),
	}
	for i, raw := range msg.SentItemIds {
		id, err := ItemIDFromBytes(raw)
		if err != nil {
			return OpenStart{}, fmt.Errorf("sent item ID %d: %w", i, err)
		}
		open.SentItemIDs[i] = id
	}
	return open, nil
}

func decodeBackupRecordMsg(msg *internalv1.BackupRecord) (BackupRecord, error) {
	if msg == nil {
		return BackupRecord{}, errors.New("backup record is missing")
	}
	if msg.Version != BackupRecordVersion {
		return BackupRecord{}, fmt.Errorf("unsupported backup record version %d, want %d", msg.Version, BackupRecordVersion)
	}
	rec := BackupRecord{Version: msg.Version}
	if len(msg.Histories) > 0 {
		rec.Histories = make([]LocalHistory, len(msg.Histories))
		for i, h := range msg.Histories {
			if h == nil {
				return BackupRecord{}, fmt.Errorf("history %d is nil", i)
			}
			hasKnown := h.LastItem != nil || len(h.DestinationId) > 0 || h.LastCommit != nil || len(h.SentCommitIds) > 0
			hasOpen := h.OpenStart != nil
			lh := LocalHistory{URL: h.Url}
			switch {
			case hasKnown && hasOpen:
				return BackupRecord{}, fmt.Errorf("history %d: open start stands beside a known log", i)
			case hasOpen:
				open, err := decodeOpenStartMsg(h.OpenStart)
				if err != nil {
					return BackupRecord{}, fmt.Errorf("history %d: open start: %w", i, err)
				}
				lh.State = open
			case hasKnown:
				if len(h.DestinationId) == 0 {
					return BackupRecord{}, fmt.Errorf("history %d: destination ID is missing with last item", i)
				}
				destID, err := DestinationIDFromBytes(h.DestinationId)
				if err != nil {
					return BackupRecord{}, fmt.Errorf("history %d: %w", i, err)
				}
				if h.LastItem == nil {
					return BackupRecord{}, fmt.Errorf("history %d: last item is missing", i)
				}
				if h.LastItem.Index == 0 {
					return BackupRecord{}, fmt.Errorf("history %d: last item index is 0", i)
				}
				item, err := decodeLogItemMsg(h.LastItem.Item)
				if err != nil {
					return BackupRecord{}, fmt.Errorf("history %d: last item: %w", i, err)
				}
				kl := KnownLog{
					DestinationID: destID,
					LastItem:      KnownItem{Index: LogIndex(h.LastItem.Index), Item: item},
				}
				if h.LastCommit != nil {
					if h.LastCommit.Seq == 0 {
						return BackupRecord{}, fmt.Errorf("history %d: last commit seq is 0", i)
					}
					cid, err := CommitIDFromBytes(h.LastCommit.Id)
					if err != nil {
						return BackupRecord{}, fmt.Errorf("history %d: last commit: %w", i, err)
					}
					kl.LastCommit = opt.Some(CommitRef{Seq: CommitSeq(h.LastCommit.Seq), ID: cid})
				}
				if len(h.SentCommitIds) > 0 {
					kl.SentCommitIDs = make([]CommitID, len(h.SentCommitIds))
					for j, raw := range h.SentCommitIds {
						cid, err := CommitIDFromBytes(raw)
						if err != nil {
							return BackupRecord{}, fmt.Errorf("history %d: sent commit ID %d: %w", i, j, err)
						}
						kl.SentCommitIDs[j] = cid
					}
				}
				lh.State = kl
			default:
				return BackupRecord{}, fmt.Errorf("history %d: last item and open start are missing", i)
			}
			rec.Histories[i] = lh
		}
	}
	if msg.Source != nil {
		destID, err := DestinationIDFromBytes(msg.Source.DestinationId)
		if err != nil {
			return BackupRecord{}, fmt.Errorf("source: %w", err)
		}
		dbID, err := ids.DatabaseIDFromBytes(msg.Source.DatabaseId)
		if err != nil {
			return BackupRecord{}, fmt.Errorf("source: %w", err)
		}
		current, err := decodeHistoryRefMsg(msg.Source.Current)
		if err != nil {
			return BackupRecord{}, fmt.Errorf("source current: %w", err)
		}
		cut, err := decodeCutMsg(msg.Source.Cut)
		if err != nil {
			return BackupRecord{}, fmt.Errorf("source cut: %w", err)
		}
		var firstLocalChange opt.Val[UnixNanos]
		if msg.Source.FirstLocalChangeUnixNano != nil {
			firstLocalChange = opt.Some(UnixNanos(*msg.Source.FirstLocalChangeUnixNano))
		}
		rec.Source = opt.Some(BackupSource{
			DestinationID:    destID,
			DatabaseID:       dbID,
			Current:          current,
			Cut:              cut,
			FirstLocalChange: firstLocalChange,
		})
	}
	if msg.Superseded != nil {
		sup, err := decodeSupersededMarkMsg(msg.Superseded)
		if err != nil {
			return BackupRecord{}, fmt.Errorf("superseded: %w", err)
		}
		rec.Superseded = opt.Some(sup)
	}
	ts, err := decodeTakeoverStateMsg(msg.TakeoverState)
	if err != nil {
		return BackupRecord{}, fmt.Errorf("takeover: %w", err)
	}
	rec.Takeover = ts
	if err := validateBackupRecord(rec); err != nil {
		return BackupRecord{}, err
	}
	return rec, nil
}

func decodeTakeoverSummaryMsg(msg *internalv1.TakeoverSummary) (TakeoverSummary, error) {
	if msg == nil {
		return TakeoverSummary{}, errors.New("summary is missing")
	}
	dbID, err := ids.DatabaseIDFromBytes(msg.DatabaseId)
	if err != nil {
		return TakeoverSummary{}, err
	}
	histID, err := ids.HistoryIDFromBytes(msg.HistoryId)
	if err != nil {
		return TakeoverSummary{}, err
	}
	var kind TakeoverSourceKind
	switch msg.SourceKind {
	case internalv1.TakeoverSourceKind_TAKEOVER_SOURCE_KIND_RESTORED:
		kind = TakeoverSourceRestored
	case internalv1.TakeoverSourceKind_TAKEOVER_SOURCE_KIND_EXISTING:
		kind = TakeoverSourceExisting
	case internalv1.TakeoverSourceKind_TAKEOVER_SOURCE_KIND_UNSPECIFIED:
		return TakeoverSummary{}, errors.New("source kind is unspecified")
	default:
		return TakeoverSummary{}, fmt.Errorf("unsupported source kind %d", msg.SourceKind)
	}
	s := TakeoverSummary{
		DatabaseID:            dbID,
		PreviousHistoryNumber: ids.HistoryNumber(msg.PreviousHistoryNumber),
		HistoryNumber:         ids.HistoryNumber(msg.HistoryNumber),
		HistoryID:             histID,
		SourceKind:            kind,
		ShardCount:            msg.ShardCount,
		UploadedBytes:         msg.UploadedBytes,
		ReusedBytes:           msg.ReusedBytes,
	}
	switch p := msg.Parent.(type) {
	case *internalv1.TakeoverSummary_ParentCut:
		if p.ParentCut == nil {
			return TakeoverSummary{}, errors.New("parent cut is missing")
		}
		s.Parent = TakeoverParentCut{
			HistoryNumber: ids.HistoryNumber(p.ParentCut.HistoryNumber),
			CutTime:       UnixNanos(p.ParentCut.CutTimeUnixNano),
			Restorable:    p.ParentCut.Restorable,
		}
	case *internalv1.TakeoverSummary_NoParent:
		if p.NoParent == nil {
			return TakeoverSummary{}, errors.New("no-parent reason is missing")
		}
		reason, err := decodeTakeoverNoCutReason(p.NoParent.Reason)
		if err != nil {
			return TakeoverSummary{}, err
		}
		s.Parent = TakeoverNoParent{Reason: reason}
	default:
		return TakeoverSummary{}, fmt.Errorf("takeover parent %T is unsupported", msg.Parent)
	}
	if msg.DiscardedFromUnixNano != nil {
		s.DiscardedFrom = opt.Some(UnixNanos(*msg.DiscardedFromUnixNano))
	}
	if msg.DiscardedToUnixNano != nil {
		s.DiscardedTo = opt.Some(UnixNanos(*msg.DiscardedToUnixNano))
	}
	return s, nil
}

func decodeTakeoverDraftMsg(msg *internalv1.TakeoverDraft) (TakeoverDraft, error) {
	if msg == nil {
		return TakeoverDraft{}, errors.New("draft is missing")
	}
	destID, err := DestinationIDFromBytes(msg.DestinationId)
	if err != nil {
		return TakeoverDraft{}, err
	}
	lastID, err := ItemIDFromBytes(msg.LastItemId)
	if err != nil {
		return TakeoverDraft{}, err
	}
	histID, err := ids.HistoryIDFromBytes(msg.HistoryId)
	if err != nil {
		return TakeoverDraft{}, err
	}
	summary, err := decodeTakeoverSummaryMsg(msg.Summary)
	if err != nil {
		return TakeoverDraft{}, err
	}
	return TakeoverDraft{
		URL:           msg.Url,
		DestinationID: destID,
		LastItemIndex: LogIndex(msg.LastItemIndex),
		LastItemID:    lastID,
		HistoryID:     histID,
		Summary:       summary,
	}, nil
}

func decodeTakeoverStateMsg(msg *internalv1.TakeoverState) (TakeoverState, error) {
	if msg == nil {
		return TakeoverNone{}, nil
	}
	switch st := msg.State.(type) {
	case *internalv1.TakeoverState_Sending:
		if st.Sending == nil {
			return nil, errors.New("sending state is nil")
		}
		draft, err := decodeTakeoverDraftMsg(st.Sending.Draft)
		if err != nil {
			return nil, err
		}
		return TakeoverSending{Draft: draft}, nil
	case *internalv1.TakeoverState_Asked:
		if st.Asked == nil {
			return nil, errors.New("asked state is nil")
		}
		draft, err := decodeTakeoverDraftMsg(st.Asked.Draft)
		if err != nil {
			return nil, err
		}
		cid, err := CommitIDFromBytes(st.Asked.Commit1Id)
		if err != nil {
			return nil, fmt.Errorf("commit 1 ID: %w", err)
		}
		return TakeoverAsked{
			Draft:      draft,
			Commit1ID:  cid,
			StartBytes: bytes.Clone(st.Asked.StartBytes),
		}, nil
	case *internalv1.TakeoverState_Won:
		if st.Won == nil {
			return nil, errors.New("won state is nil")
		}
		draft, err := decodeTakeoverDraftMsg(st.Won.Draft)
		if err != nil {
			return nil, err
		}
		cid, err := CommitIDFromBytes(st.Won.Commit1Id)
		if err != nil {
			return nil, fmt.Errorf("commit 1 ID: %w", err)
		}
		dbID, err := ids.DatabaseIDFromBytes(st.Won.DatabaseId)
		if err != nil {
			return nil, fmt.Errorf("won database ID: %w", err)
		}
		histID, err := ids.HistoryIDFromBytes(st.Won.HistoryId)
		if err != nil {
			return nil, fmt.Errorf("won history ID: %w", err)
		}
		identity, err := ids.NewDatabaseHistory(dbID, ids.HistoryNumber(st.Won.Number), histID)
		if err != nil {
			return nil, fmt.Errorf("won identity: %w", err)
		}
		return TakeoverWon{
			Draft:      draft,
			Commit1ID:  cid,
			StartBytes: bytes.Clone(st.Won.StartBytes),
			Identity:   identity,
			Restored:   st.Won.Restored,
		}, nil
	case nil:
		return nil, errors.New("takeover state variant is missing")
	default:
		return nil, fmt.Errorf("unsupported takeover state %T", msg.State)
	}
}

func decodeSupersededMarkMsg(msg *internalv1.SupersededMark) (SupersededMark, error) {
	dbID, err := ids.DatabaseIDFromBytes(msg.DatabaseId)
	if err != nil {
		return SupersededMark{}, err
	}
	histID, err := ids.HistoryIDFromBytes(msg.HistoryId)
	if err != nil {
		return SupersededMark{}, err
	}
	identity, err := ids.NewDatabaseHistory(dbID, ids.HistoryNumber(msg.Number), histID)
	if err != nil {
		return SupersededMark{}, err
	}
	sup := SupersededMark{Identity: identity, ByHistory: ids.HistoryNumber(msg.SupersededByHistory)}
	if err := sup.Validate(); err != nil {
		return SupersededMark{}, err
	}
	return sup, nil
}
