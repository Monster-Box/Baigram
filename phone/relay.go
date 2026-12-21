package phone

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/pion/logging"
	"github.com/pion/turn/v5"
)

type RelayConfig struct {
	ListenPort         int
	PublicIP           string
	AuthRealm          string
	Secret             string
	MinRelayPort       int
	MaxRelayPort       int
	CredentialLifetime time.Duration
	MaxAllocations     int
	Log                *slog.Logger
}

type Relay struct {
	cfg      RelayConfig
	server   *turn.Server
	conn     net.PacketConn
	limit    *relayLimit
	once     sync.Once
	closeErr error
}

type relayLimit struct {
	mu     sync.Mutex
	max    int
	counts map[string]int
}

func newRelayLimit(max int) *relayLimit {
	if max <= 0 {
		max = 2
	}
	return &relayLimit{max: max, counts: make(map[string]int)}
}

func (q *relayLimit) canAllocate(user string) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.counts[user] < q.max
}

func (q *relayLimit) allocated(user string) {
	q.mu.Lock()
	q.counts[user]++
	q.mu.Unlock()
}

func (q *relayLimit) released(user string) {
	q.mu.Lock()
	if n := q.counts[user]; n <= 1 {
		delete(q.counts, user)
	} else {
		q.counts[user] = n - 1
	}
	q.mu.Unlock()
}

func NewRelay(cfg RelayConfig) (*Relay, error) {
	if cfg.ListenPort < 0 || cfg.ListenPort > 65535 {
		return nil, fmt.Errorf("relay: invalid listen port %d", cfg.ListenPort)
	}
	if cfg.PublicIP == "" {
		cfg.PublicIP = "127.0.0.1"
	}
	if cfg.AuthRealm == "" {
		cfg.AuthRealm = "baigram"
	}
	if cfg.Secret == "" {
		secret, err := generateSharedKey(32)
		if err != nil {
			return nil, err
		}
		cfg.Secret = secret
	}
	if cfg.MinRelayPort <= 0 || cfg.MinRelayPort > 65535 || cfg.MaxRelayPort <= 0 || cfg.MaxRelayPort > 65535 || cfg.MaxRelayPort < cfg.MinRelayPort {
		return nil, fmt.Errorf("relay: invalid relay port range [%d,%d]", cfg.MinRelayPort, cfg.MaxRelayPort)
	}
	if cfg.CredentialLifetime <= 0 {
		cfg.CredentialLifetime = 24 * time.Hour
	}
	if cfg.MaxAllocations <= 0 {
		cfg.MaxAllocations = 2
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	relayIP := net.ParseIP(cfg.PublicIP)
	if relayIP == nil {
		return nil, fmt.Errorf("relay: invalid public ip %q", cfg.PublicIP)
	}
	conn, err := net.ListenPacket("udp4", fmt.Sprintf("0.0.0.0:%d", cfg.ListenPort))
	if err != nil {
		return nil, fmt.Errorf("relay: listen udp %d: %w", cfg.ListenPort, err)
	}
	if cfg.ListenPort == 0 {
		if addr, ok := conn.LocalAddr().(*net.UDPAddr); ok {
			cfg.ListenPort = addr.Port
		}
	}
	logFactory := logging.NewDefaultLoggerFactory()
	limit := newRelayLimit(cfg.MaxAllocations)
	server, err := turn.NewServer(turn.ServerConfig{
		Realm:         cfg.AuthRealm,
		LoggerFactory: logFactory,
		AuthHandler:   turn.LongTermTURNRESTAuthHandler(cfg.Secret, logFactory.NewLogger("relay-auth")),
		// pion passes the user part after the REST timestamp prefix as userID
		QuotaHandler: func(userID, _ string, _ net.Addr) bool {
			return limit.canAllocate(userID)
		},
		EventHandler: turn.EventHandler{
			OnAllocationCreated: func(_, _ net.Addr, _, userID, _ string, _ net.Addr, _ int) {
				limit.allocated(userID)
			},
			OnAllocationDeleted: func(_, _ net.Addr, _, userID, _ string) {
				limit.released(userID)
			},
		},
		PacketConnConfigs: []turn.PacketConnConfig{{
			PacketConn: conn,
			RelayAddressGenerator: &turn.RelayAddressGeneratorPortRange{
				RelayAddress: relayIP,
				MinPort:      uint16(cfg.MinRelayPort),
				MaxPort:      uint16(cfg.MaxRelayPort),
				Address:      "0.0.0.0",
			},
		}},
	})
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("relay: start server: %w", err)
	}
	cfg.Log.Info("call relay listening",
		"udp_port", cfg.ListenPort,
		"public_ip", cfg.PublicIP,
		"relay_min_port", cfg.MinRelayPort,
		"relay_max_port", cfg.MaxRelayPort,
	)
	if cfg.PublicIP == "127.0.0.1" {
		cfg.Log.Warn("relay public ip is loopback: remote devices cannot reach the relay")
	}
	return &Relay{cfg: cfg, server: server, conn: conn, limit: limit}, nil
}

func (r *Relay) Stop() error {
	if r == nil {
		return nil
	}
	r.once.Do(func() {
		if r.server != nil {
			r.closeErr = r.server.Close()
		}
		if r.conn != nil {
			_ = r.conn.Close()
		}
	})
	return r.closeErr
}

func (r *Relay) issueCredential(user string) (string, string, error) {
	if r == nil {
		return "", "", fmt.Errorf("relay: disabled")
	}
	username, password, err := turn.GenerateLongTermTURNRESTCredentials(r.cfg.Secret, user, r.cfg.CredentialLifetime)
	if err != nil {
		return "", "", fmt.Errorf("relay: issue credential: %w", err)
	}
	return username, password, nil
}

func (r *Relay) iceConnections(userID int64) []Connection {
	if r == nil {
		return nil
	}
	username, password, err := r.issueCredential(strconv.FormatInt(userID, 10))
	if err != nil {
		r.cfg.Log.Warn("relay credential", "err", err)
		return nil
	}
	return []Connection{
		{ID: 1, IP: r.cfg.PublicIP, Port: r.cfg.ListenPort, Stun: true},
		{ID: 2, IP: r.cfg.PublicIP, Port: r.cfg.ListenPort, Username: username, Password: password, Turn: true},
	}
}

func generateSharedKey(n int) (string, error) {
	buf := make([]byte, n)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("relay: generate shared key: %w", err)
	}
	return hex.EncodeToString(buf), nil
}
