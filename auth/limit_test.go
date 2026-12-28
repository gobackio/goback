package auth

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

func callFrom(addr, key string, forwarded ...string) context.Context {
	md := metadata.Pairs(secretHeader, "Bearer "+key, AgentHeader, "node-7")
	for _, hop := range forwarded {
		md.Append("x-forwarded-for", hop)
	}

	ctx := metadata.NewIncomingContext(context.Background(), md)

	return peer.NewContext(ctx, &peer.Peer{Addr: &net.TCPAddr{IP: net.ParseIP(addr), Port: 40000}})
}

func TestAnAddressThatFailsTooOftenIsRefusedUntilItsAllowanceReturns(t *testing.T) {
	now := time.Unix(1000, 0)
	limit := FailureLimit{Burst: 3, Every: time.Minute}
	l := newLimiter(limit)
	l.now = func() time.Time { return now }
	authenticate := l.wrap(SharedSecret("s3cret"))

	for range limit.Burst {
		_, err := authenticate(callFrom("192.0.2.1", "guess"))
		require.Equal(t, codes.Unauthenticated, status.Code(err))
	}

	_, err := authenticate(callFrom("192.0.2.1", "s3cret"))
	require.Equal(t, codes.ResourceExhausted, status.Code(err), "even the right key is not checked")
	require.True(t, LockedOut(err))
	require.False(t, LockedOut(status.Error(codes.ResourceExhausted, "read quota")))

	_, err = authenticate(callFrom("192.0.2.2", "s3cret"))
	require.NoError(t, err, "another address is not held back")

	now = now.Add(limit.Every)
	_, err = authenticate(callFrom("192.0.2.1", "s3cret"))
	require.NoError(t, err)
}

func TestBehindAProxyTheForwardedAddressIsLimited(t *testing.T) {
	limit := FailureLimit{Burst: 1, Every: time.Hour, ProxyHops: 1}
	authenticate := LimitFailures(SharedSecret("s3cret"), limit)

	_, err := authenticate(callFrom("10.0.0.1", "guess", "203.0.113.9, 198.51.100.7"))
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	_, err = authenticate(callFrom("10.0.0.1", "s3cret", "198.51.100.7"))
	require.Equal(t, codes.ResourceExhausted, status.Code(err))

	_, err = authenticate(callFrom("10.0.0.1", "s3cret", "198.51.100.8"))
	require.NoError(t, err, "the proxy's other clients are not held back")
}

func TestBehindAProxyACallWithoutAClientAddressIsRefused(t *testing.T) {
	authenticate := LimitFailures(SharedSecret("s3cret"), FailureLimit{Burst: 1, Every: time.Hour, ProxyHops: 1})

	for _, forwarded := range [][]string{nil, {""}, {"unknown"}} {
		_, err := authenticate(callFrom("10.0.0.1", "s3cret", forwarded...))
		require.Equal(t, codes.PermissionDenied, status.Code(err), "%q", forwarded)
	}
}

func TestBehindTwoProxiesTheAddressTheOuterOneAppendedIsLimited(t *testing.T) {
	authenticate := LimitFailures(SharedSecret("s3cret"), FailureLimit{Burst: 1, Every: time.Hour, ProxyHops: 2})

	_, err := authenticate(callFrom("10.0.0.1", "guess", "192.0.2.50, 203.0.113.9", "10.0.0.2"))
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	_, err = authenticate(callFrom("10.0.0.1", "s3cret", "192.0.2.51, 203.0.113.9, 10.0.0.2"))
	require.Equal(t, codes.ResourceExhausted, status.Code(err), "entries the client wrote itself don't change its address")

	_, err = authenticate(callFrom("10.0.0.1", "s3cret", "10.0.0.2"))
	require.Equal(t, codes.PermissionDenied, status.Code(err), "a call that came through one proxy")
}

func TestTheLimiterForgetsAddressesBeyondItsBound(t *testing.T) {
	l := newLimiter(FailureLimit{Burst: 1, Every: time.Hour})
	authenticate := l.wrap(SharedSecret("s3cret"))

	for i := range limitedPeers + 10 {
		_, _ = authenticate(callFrom(net.IPv4(10, byte(i>>16), byte(i>>8), byte(i)).String(), "guess"))
	}

	require.LessOrEqual(t, len(l.peers), limitedPeers)
}

func TestGuessesMadeAtOnceGetNoFurtherThanTheLimit(t *testing.T) {
	limit := FailureLimit{Burst: 3, Every: time.Hour}
	l := newLimiter(limit)

	checking := make(chan struct{})
	authenticate := l.wrap(func(context.Context) (context.Context, error) {
		<-checking
		return nil, status.Error(codes.Unauthenticated, "wrong secret")
	})

	results := make(chan error, 10)
	for range 10 {
		go func() {
			_, err := authenticate(callFrom("192.0.2.1", "guess"))
			results <- err
		}()
	}

	for range 10 - limit.Burst {
		select {
		case err := <-results:
			require.True(t, LockedOut(err))
		case <-time.After(5 * time.Second):
			close(checking)
			t.Fatal("more guesses than the limit are being checked at once")
		}
	}

	close(checking)
	for range limit.Burst {
		require.Equal(t, codes.Unauthenticated, status.Code(<-results))
	}
}

func TestAnIPv6NetworkFailsAsOne(t *testing.T) {
	authenticate := LimitFailures(SharedSecret("s3cret"), FailureLimit{Burst: 1, Every: time.Hour})

	_, err := authenticate(callFrom("2001:db8:1:2::1", "guess"))
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	_, err = authenticate(callFrom("2001:db8:1:2::ffff", "s3cret"))
	require.True(t, LockedOut(err))

	_, err = authenticate(callFrom("2001:db8:1:3::1", "s3cret"))
	require.NoError(t, err)
}
