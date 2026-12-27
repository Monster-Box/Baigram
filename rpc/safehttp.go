package rpc

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"time"
)

// ipsafe
var blockedPublicPrefixes = [...]netip.Prefix{
	//ipv4
	netip.MustParsePrefix("0.0.0.0/8"), 
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("192.0.2.0/24"),
	netip.MustParsePrefix("192.88.99.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("198.51.100.0/24"),
	netip.MustParsePrefix("203.0.113.0/24"),
	netip.MustParsePrefix("240.0.0.0/4"),
	// ipv6
	netip.MustParsePrefix("2001::/23"),
	netip.MustParsePrefix("2001:db8::/32"),
	netip.MustParsePrefix("2002::/16"),
	netip.MustParsePrefix("64:ff9b::/96"),
	netip.MustParsePrefix("64:ff9b:1::/48"),
	netip.MustParsePrefix("3fff::/20"),
}

var ipv6GlobalUnicast = netip.MustParsePrefix("2000::/3")

func isPublicPreviewIP(ip net.IP) bool {
	addr, ok := netip.AddrFromSlice(ip)
	if !ok {
		return false
	}
	addr = addr.Unmap()
	if !addr.IsGlobalUnicast() || addr.IsPrivate() || addr.IsLinkLocalUnicast() ||
		(addr.Is6() && !ipv6GlobalUnicast.Contains(addr)) {
		return false
	}
	for _, prefix := range blockedPublicPrefixes {
		if prefix.Contains(addr) {
			return false
		}
	}
	return true
}


func safePreviewDialContext(ctx context.Context, network, address string) (net.Conn, error) {
	return safePreviewDial(ctx, network, address, net.DefaultResolver.LookupIPAddr, (&net.Dialer{
		Timeout:   10 * time.Second,
		KeepAlive: 30 * time.Second,
	}).DialContext)
}

func safePreviewDial(
	ctx context.Context,
	network, address string,
	lookup func(context.Context, string) ([]net.IPAddr, error),
	dial func(context.Context, string, string) (net.Conn, error),
) (net.Conn, error) {
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	addresses, err := lookup(ctx, host)
	if err != nil {
		return nil, err
	}
	if len(addresses) == 0 {
		return nil, errors.New("outbound host has no addresses")
	}
	for _, a := range addresses {
		if a.Zone != "" || !isPublicPreviewIP(a.IP) {
			return nil, errBlockedPreviewAddress
		}
	}
	var lastErr error
	for _, a := range addresses {
		conn, err := dial(ctx, network, net.JoinHostPort(a.IP.String(), port))
		if err == nil {
			return conn, nil
		}
		lastErr = err
	}
	return nil, lastErr
}
