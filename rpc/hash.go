package rpc

import (
	"encoding/binary"
	"hash/fnv"

	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/database"
)

func historyHash(msgs []database.Message) int64 {
	h := fnv.New64a()
	var b [8]byte
	for i := range msgs {
		binary.LittleEndian.PutUint64(b[:], uint64(msgs[i].ID))
		h.Write(b[:])
		binary.LittleEndian.PutUint32(b[:4], uint32(msgs[i].EditDate))
		h.Write(b[:4])
		binary.LittleEndian.PutUint32(b[:4], uint32(msgs[i].MediaFlags))
		h.Write(b[:4])
	}
	return int64(h.Sum64())
}

func dialogHash(entries []dialogHashEntry, archive *tg.DialogFolder) int64 {
	h := fnv.New64a()
	var b [8]byte
	for _, e := range entries {
		binary.LittleEndian.PutUint64(b[:], uint64(e.peerID))
		h.Write(b[:])
		binary.LittleEndian.PutUint64(b[:], uint64(e.topID))
		h.Write(b[:])
		binary.LittleEndian.PutUint32(b[:4], uint32(e.unread))
		h.Write(b[:4])
		binary.LittleEndian.PutUint64(b[:], uint64(e.readInbox))
		h.Write(b[:])
		binary.LittleEndian.PutUint64(b[:], uint64(e.readOutbox))
		h.Write(b[:])
		if e.pinned {
			h.Write([]byte{1})
		} else {
			h.Write([]byte{0})
		}
		binary.LittleEndian.PutUint32(b[:4], uint32(e.folderID))
		h.Write(b[:4])
		// written by @showurl
		binary.LittleEndian.PutUint32(b[:4], uint32(e.ttlPeriod))
		h.Write(b[:4])
		binary.LittleEndian.PutUint32(b[:4], uint32(e.chatVersion))
		h.Write(b[:4])
	}
	// include archive folder row in hash
	if archive != nil {
		h.Write([]byte{1})
		if pu, ok := archive.Peer.(*tg.PeerUser); ok {
			binary.LittleEndian.PutUint64(b[:], uint64(pu.UserID))
			h.Write(b[:])
		} else {
			h.Write(make([]byte, 8))
		}
		binary.LittleEndian.PutUint64(b[:], uint64(archive.TopMessage))
		h.Write(b[:])
		if archive.Pinned {
			h.Write([]byte{1})
		} else {
			h.Write([]byte{0})
		}
		binary.LittleEndian.PutUint32(b[:4], uint32(archive.UnreadUnmutedPeersCount))
		h.Write(b[:4])
		binary.LittleEndian.PutUint32(b[:4], uint32(archive.UnreadUnmutedMessagesCount))
		h.Write(b[:4])
	} else {
		h.Write([]byte{0})
	}
	return int64(h.Sum64())
}

type dialogHashEntry struct {
	peerID     int64
	topID      int64
	unread     int
	readInbox  int64
	readOutbox int64
	pinned     bool
	folderID   int
	// written by @showurl
	ttlPeriod   int
	chatVersion int
}

func contactsHash(entries []database.ContactEntry) int64 {
	h := fnv.New64a()
	var b [8]byte
	for _, e := range entries {
		binary.LittleEndian.PutUint64(b[:], uint64(e.UserID))
		h.Write(b[:])
		h.Write([]byte(e.FirstName))
		h.Write([]byte{0})
		h.Write([]byte(e.LastName))
		h.Write([]byte{0})
		if e.Mutual {
			h.Write([]byte{1})
		} else {
			h.Write([]byte{0})
		}
	}
	return int64(h.Sum64())
}
