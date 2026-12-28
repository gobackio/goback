package auth

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"strings"
	"sync"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// FailureLimit is how often a peer address may fail to authenticate:
// Burst times at once, then once every Every.
type FailureLimit struct {
	Burst int
	Every time.Duration
	// ProxyHops is how many proxies in front of the server append to a
	// call's x-forwarded-for. The peer is then the address the outermost
	// of them appended, the ProxyHops-th entry from the right, and a call
	// without one is refused. Zero names the peer by its own address.
	ProxyHops int
}

// ErrTooManyFailures is returned when a store refuses every call from the
// caller's address for a while, because calls from it presented too many
// wrong keys.
var ErrTooManyFailures = errors.New("too many failed keys from this address")

// failuresReason is the ErrorInfo reason of a refusal LimitFailures makes.
const failuresReason = "TOO_MANY_FAILED_KEYS"

// LockedOut reports whether err is the refusal LockoutStatus makes, locally
// or over gRPC.
func LockedOut(err error) bool {
	if errors.Is(err, ErrTooManyFailures) {
		return true
	}

	for _, detail := range status.Convert(err).Details() {
		if info, ok := detail.(*errdetails.ErrorInfo); ok && info.GetReason() == failuresReason {
			return true
		}
	}

	return false
}

// LockoutStatus is the gRPC refusal of an address that presented too many
// wrong keys, as LimitFailures makes it; a server with a limiter of its own
// answers with it so clients report ErrTooManyFailures.
func LockoutStatus() error {
	refusal := status.New(codes.ResourceExhausted, ErrTooManyFailures.Error()+"; try again later")

	detailed, err := refusal.WithDetails(&errdetails.ErrorInfo{Reason: failuresReason, Domain: "goback.io"})
	if err != nil {
		return refusal.Err()
	}

	return detailed.Err()
}

// limitedPeers bounds the addresses a FailureLimit tracks at once.
const limitedPeers = 4096

// LimitFailures refuses the calls of a peer address that has used up its
// failures with ResourceExhausted, without checking what key they carry,
// until the limit lets it try again. A failure is a call authenticate
// answers Unauthenticated.
func LimitFailures(authenticate Authenticator, limit FailureLimit) Authenticator {
	return newLimiter(limit).wrap(authenticate)
}

func newLimiter(limit FailureLimit) *limiter {
	return &limiter{limit: limit, peers: make(map[string]*allowance), now: time.Now}
}

func (l *limiter) wrap(authenticate Authenticator) Authenticator {
	return func(ctx context.Context) (context.Context, error) {
		addr, err := l.address(ctx)
		if err != nil {
			return nil, err
		}

		// a call counts as failed until its key checks out, so calls made
		// at once can't all get past the limit
		if !l.take(addr) {
			return nil, LockoutStatus()
		}

		authenticated, err := authenticate(ctx)
		if status.Code(err) != codes.Unauthenticated {
			l.refund(addr)
		}

		return authenticated, err
	}
}

type limiter struct {
	limit FailureLimit
	now   func() time.Time

	mtx   sync.Mutex
	peers map[string]*allowance
}

// allowance is the failures a peer has left as of at.
type allowance struct {
	left float64
	at   time.Time
}

func (l *limiter) address(ctx context.Context) (string, error) {
	if l.limit.ProxyHops > 0 {
		return forwardedFor(ctx, l.limit.ProxyHops)
	}

	p, ok := peer.FromContext(ctx)
	if !ok || p.Addr == nil {
		return "", nil
	}

	host, _, err := net.SplitHostPort(p.Addr.String())
	if err != nil {
		host = p.Addr.String()
	}

	addr, err := netip.ParseAddr(host)
	if err != nil {
		return host, nil
	}

	return peerOf(addr), nil
}

// peerOf is the peer addr counts as: itself, or its /64 network for IPv6,
// which one host commonly holds whole.
func peerOf(addr netip.Addr) string {
	addr = addr.Unmap().WithZone("")
	if addr.Is4() {
		return addr.String()
	}

	return netip.PrefixFrom(addr, 64).Masked().String()
}

// forwardedFor is the hops-th x-forwarded-for entry of a call, counted from
// the right.
func forwardedFor(ctx context.Context, hops int) (string, error) {
	md, _ := metadata.FromIncomingContext(ctx)

	var entries []string
	for _, header := range md.Get("x-forwarded-for") {
		entries = append(entries, strings.Split(header, ",")...)
	}

	if len(entries) < hops {
		return "", status.Errorf(codes.PermissionDenied, "the call came through fewer than %d proxies", hops)
	}

	addr, err := netip.ParseAddr(strings.TrimSpace(entries[len(entries)-hops]))
	if err != nil {
		return "", status.Errorf(codes.PermissionDenied, "the proxy forwarded no client address: %v", err)
	}

	return peerOf(addr), nil
}

// refill brings a's failures up to date; l.mtx is held.
func (l *limiter) refill(a *allowance, now time.Time) {
	if l.limit.Every > 0 {
		a.left += float64(now.Sub(a.at)) / float64(l.limit.Every)
	}

	a.left = min(a.left, float64(l.limit.Burst))
	a.at = now
}

// take uses up one of addr's failures, and reports false when none is left.
func (l *limiter) take(addr string) bool {
	l.mtx.Lock()
	defer l.mtx.Unlock()

	now := l.now()

	a, ok := l.peers[addr]
	if !ok {
		l.makeRoom(now)

		a = &allowance{left: float64(l.limit.Burst), at: now}
		l.peers[addr] = a
	}

	l.refill(a, now)

	if a.left < 1 {
		return false
	}

	a.left--

	return true
}

// refund gives back the failure take used up.
func (l *limiter) refund(addr string) {
	l.mtx.Lock()
	defer l.mtx.Unlock()

	if a, ok := l.peers[addr]; ok {
		a.left = min(a.left+1, float64(l.limit.Burst))
	}
}

// makeRoom forgets the peers whose failures are all back, and an
// arbitrary one when that frees nothing; l.mtx is held.
func (l *limiter) makeRoom(now time.Time) {
	if len(l.peers) < limitedPeers {
		return
	}

	for addr, a := range l.peers {
		if l.refill(a, now); a.left >= float64(l.limit.Burst) {
			delete(l.peers, addr)
		}
	}

	for addr := range l.peers {
		if len(l.peers) < limitedPeers {
			return
		}

		delete(l.peers, addr)
	}
}
