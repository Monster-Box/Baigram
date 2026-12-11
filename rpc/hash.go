package rpc

import (
	"encoding/binary"
	"hash/fnv"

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

func dialogHash(entries []dialogHashEntry) int64 {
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
