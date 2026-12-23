package webhook

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"syscall"
	"time"
)

// Check it must be https, and can't name an address in our own network
func checkURL(raw string, production bool) error {
	u, err := url.Parse(raw)

	switch {
	case err != nil || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http"):
		return errors.New("must be an absolute http or https URL")
	case production && u.Scheme != "https":
		return errors.New(" must be https")
	case u.User != nil:
		return errors.New("must not contain username or password")
	}

	if ip, err := netip.ParseAddr(u.Hostname()); err == nil {
		return checkAddr(ip, production)
	}

	return nil // a name: dialer checks what it resolves to, every tim
}

// Refuses addr a webhook must never reach: link-local ones, like cloud's metadata service, 169.254.169.254. Loopback and private ones, our own network, in production
func checkAddr(ip netip.Addr, production bool) error {
	ip = ip.Unmap()
	if ip.IsUnspecified() || ip.IsLinkLocalUnicast() || ip.IsMulticast() || production && (ip.IsLoopback() || ip.IsPrivate()) {
		return fmt.Errorf("must not point at %s, an internal address", ip)
	}
	return nil
}

// Returns client deliveries go out with. Its dialer checks the address it connects to, after DNS: a check of URL alone is fooled by a name that resolves to 10.0.0.1, or that changes after we look
func NewClient(production bool) *http.Client {
	dialer := &net.Dialer{
		Timeout: 5 * time.Second,
		Control: func(_, address string, _ syscall.RawConn) error {
			ap, err := netip.ParseAddrPort(address)
			if err != nil {
				return err
			}
			return checkAddr(ap.Addr(), production)
		},
	}

	return &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			DialContext:         dialer.DialContext,
			TLSHandshakeTimeout: 5 * time.Second,
			MaxIdleConnsPerHost: 10,
		},
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}
