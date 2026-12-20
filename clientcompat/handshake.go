package clientcompat

// Transport identifies how a handshake frame reached the server.
type Transport string

const (
	TransportStream Transport = "stream"
	TransportHTTP   Transport = "http"
)

// HandshakeEvent describes one plaintext frame during the MTProto handshake.
type HandshakeEvent struct {
	Ctor      uint32
	Transport Transport
	HasState  bool
}

// HandshakeDecision tells the gateway how to handle a handshake frame.
type HandshakeDecision uint8

const (
	HandshakeContinue HandshakeDecision = iota
	HandshakeIgnore
	HandshakeReject
)

func (d HandshakeDecision) String() string {
	switch d {
	case HandshakeIgnore:
		return "ignore"
	case HandshakeReject:
		return "reject"
	default:
		return "continue"
	}
}


type HandshakeRule interface {
	Name() string
	Match(HandshakeEvent) bool
	Decide(HandshakeEvent) (HandshakeDecision, error)
}
