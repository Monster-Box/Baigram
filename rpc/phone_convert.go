package rpc

import (
	"github.com/gotd/td/tg"

	"github.com/Monster-Box/Baigram/phone"
)

func phoneCallProtocolFromTL(p tg.PhoneCallProtocol) phone.Protocol {
	return phone.Protocol{
		UDPP2P:          p.UDPP2P,
		UDPReflector:    p.UDPReflector,
		MinLayer:        p.MinLayer,
		MaxLayer:        p.MaxLayer,
		LibraryVersions: append([]string(nil), p.LibraryVersions...),
	}
}

func tgPhoneCallProtocol(p phone.Protocol) tg.PhoneCallProtocol {
	return tg.PhoneCallProtocol{
		UDPP2P:          p.UDPP2P,
		UDPReflector:    p.UDPReflector,
		MinLayer:        p.MinLayer,
		MaxLayer:        p.MaxLayer,
		LibraryVersions: append([]string(nil), p.LibraryVersions...),
	}
}

func tgPhoneCallForViewer(call phone.Call, viewerID int64) tg.PhoneCallClass {
	switch call.State {
	case phone.StateRequested, phone.StateRinging:
		if viewerID == call.ParticipantID {
			return &tg.PhoneCallRequested{
				Video:         call.Video,
				ID:            call.ID,
				AccessHash:    call.AccessHash,
				Date:          call.Date,
				AdminID:       call.AdminID,
				ParticipantID: call.ParticipantID,
				GAHash:        append([]byte(nil), call.GAHash...),
				Protocol:      tgPhoneCallProtocol(call.CallerProtocol),
			}
		}
		return phoneCallWaitingView(call)
	case phone.StateAccepted:
		if viewerID == call.AdminID {
			return &tg.PhoneCallAccepted{
				Video:         call.Video,
				ID:            call.ID,
				AccessHash:    call.AccessHash,
				Date:          call.Date,
				AdminID:       call.AdminID,
				ParticipantID: call.ParticipantID,
				GB:            append([]byte(nil), call.GB...),
				Protocol:      tgPhoneCallProtocol(call.Protocol),
			}
		}
		return phoneCallWaitingView(call)
	case phone.StateConfirmed:
		gaOrB := call.GA
		if viewerID == call.AdminID {
			gaOrB = call.GB
		}
		connections := call.CalleeConnections
		if viewerID == call.AdminID {
			connections = call.CallerConnections
		}
		return &tg.PhoneCall{
			P2PAllowed:          call.P2PAllowed,
			Video:               call.Video,
			ConferenceSupported: true,
			ID:                  call.ID,
			AccessHash:          call.AccessHash,
			Date:                call.Date,
			AdminID:             call.AdminID,
			ParticipantID:       call.ParticipantID,
			GAOrB:               append([]byte(nil), gaOrB...),
			KeyFingerprint:      call.KeyFingerprint,
			Protocol:            tgPhoneCallProtocol(call.Protocol),
			Connections:         tgPhoneConnections(connections),
			StartDate:           call.StartDate,
		}
	case phone.StateDiscarded:
		return tgPhoneCallDiscarded(call)
	default:
		return &tg.PhoneCallEmpty{ID: call.ID}
	}
}

func tgPhoneConnections(conns []phone.Connection) []tg.PhoneConnectionClass {
	out := make([]tg.PhoneConnectionClass, 0, len(conns))
	for _, c := range conns {
		out = append(out, &tg.PhoneConnectionWebrtc{
			Turn:     c.Turn,
			Stun:     c.Stun,
			ID:       c.ID,
			IP:       c.IP,
			Port:     c.Port,
			Username: c.Username,
			Password: c.Password,
		})
	}
	return out
}

func phoneCallWaitingView(call phone.Call) *tg.PhoneCallWaiting {
	out := &tg.PhoneCallWaiting{
		Video:         call.Video,
		ID:            call.ID,
		AccessHash:    call.AccessHash,
		Date:          call.Date,
		AdminID:       call.AdminID,
		ParticipantID: call.ParticipantID,
		Protocol:      tgPhoneCallProtocol(call.Protocol),
	}
	if call.ReceiveDate > 0 {
		out.SetReceiveDate(call.ReceiveDate)
	}
	return out
}

func tgPhoneCallDiscarded(call phone.Call) *tg.PhoneCallDiscarded {
	out := &tg.PhoneCallDiscarded{
		NeedRating: call.StartDate > 0,
		Video:      call.Video,
		ID:         call.ID,
	}
	if reason := tgPhoneCallDiscardReasonWithSlug(call.DiscardReason, call.DiscardSlug); reason != nil {
		out.SetReason(reason)
	}
	if call.Duration > 0 {
		out.SetDuration(call.Duration)
	}
	return out
}

func tgPhoneCallStopRinging(call phone.Call) *tg.PhoneCallDiscarded {
	return &tg.PhoneCallDiscarded{
		Video: call.Video,
		ID:    call.ID,
	}
}

func tgPhoneCallDiscardReason(r phone.DiscardReason) tg.PhoneCallDiscardReasonClass {
	return tgPhoneCallDiscardReasonWithSlug(r, "")
}

func tgPhoneCallDiscardReasonWithSlug(r phone.DiscardReason, slug string) tg.PhoneCallDiscardReasonClass {
	switch r {
	case phone.DiscardReasonMissed:
		return &tg.PhoneCallDiscardReasonMissed{}
	case phone.DiscardReasonDisconnect:
		return &tg.PhoneCallDiscardReasonDisconnect{}
	case phone.DiscardReasonHangup:
		return &tg.PhoneCallDiscardReasonHangup{}
	case phone.DiscardReasonBusy:
		return &tg.PhoneCallDiscardReasonBusy{}
	case phone.DiscardReasonMigrateConference:
		return &tg.PhoneCallDiscardReasonMigrateConferenceCall{Slug: slug}
	default:
		return nil
	}
}

func phoneCallDiscardReasonSlugFromTL(r tg.PhoneCallDiscardReasonClass) string {
	if migrate, ok := r.(*tg.PhoneCallDiscardReasonMigrateConferenceCall); ok {
		return migrate.Slug
	}
	return ""
}

func phoneCallDiscardReasonFromTL(r tg.PhoneCallDiscardReasonClass) phone.DiscardReason {
	switch r.(type) {
	case *tg.PhoneCallDiscardReasonMissed:
		return phone.DiscardReasonMissed
	case *tg.PhoneCallDiscardReasonDisconnect:
		return phone.DiscardReasonDisconnect
	case *tg.PhoneCallDiscardReasonBusy:
		return phone.DiscardReasonBusy
	case *tg.PhoneCallDiscardReasonMigrateConferenceCall:
		return phone.DiscardReasonMigrateConference
	case *tg.PhoneCallDiscardReasonHangup:
		return phone.DiscardReasonHangup
	default:
		return phone.DiscardReasonHangup
	}
}
