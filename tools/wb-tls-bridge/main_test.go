package main

import (
	"crypto/md5"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	utls "github.com/refraction-networking/utls"
)

func isGREASE(v uint16) bool {
	return (v&0x0f0f) == 0x0a0a && (v>>8) == (v&0xff)
}

func parseClientHello(t *testing.T, rec []byte) (ver uint16, suites []uint16, exts []uint16, curves []uint16, alpn []string) {
	t.Helper()
	if len(rec) < 9 || rec[0] != 0x16 || rec[5] != 0x01 {
		t.Fatalf("not a TLS ClientHello record: len=%d head=%x", len(rec), rec[:min(12, len(rec))])
	}
	p := 9 // record header(5) + handshake header(4)
	ver = binary.BigEndian.Uint16(rec[p : p+2])
	p += 2 + 32 // version + random
	sidLen := int(rec[p])
	p += 1 + sidLen
	csLen := int(binary.BigEndian.Uint16(rec[p : p+2]))
	p += 2
	for i := 0; i < csLen; i += 2 {
		suites = append(suites, binary.BigEndian.Uint16(rec[p+i:p+i+2]))
	}
	p += csLen
	compLen := int(rec[p])
	p += 1 + compLen
	if p+2 > len(rec) {
		t.Fatalf("truncated before extensions")
	}
	extTotal := int(binary.BigEndian.Uint16(rec[p : p+2]))
	p += 2
	end := p + extTotal
	if end > len(rec) {
		end = len(rec)
	}
	for p+4 <= end {
		eid := binary.BigEndian.Uint16(rec[p : p+2])
		elen := int(binary.BigEndian.Uint16(rec[p+2 : p+4]))
		p += 4
		edata := rec[p : p+elen]
		p += elen
		exts = append(exts, eid)
		switch eid {
		case 10: // supported_groups
			if len(edata) >= 2 {
				gl := int(binary.BigEndian.Uint16(edata[:2]))
				for i := 2; i+2 <= len(edata) && i < 2+gl; i += 2 {
					curves = append(curves, binary.BigEndian.Uint16(edata[i:i+2]))
				}
			}
		case 16: // ALPN
			if len(edata) >= 2 {
				q := 2
				for q < len(edata) {
					l := int(edata[q])
					q++
					if q+l <= len(edata) {
						alpn = append(alpn, string(edata[q:q+l]))
					}
					q += l
				}
			}
		}
	}
	return
}

func joinU16NonGREASE(xs []uint16) string {
	var parts []string
	for _, x := range xs {
		if !isGREASE(x) {
			parts = append(parts, strconv.Itoa(int(x)))
		}
	}
	return strings.Join(parts, "-")
}

func TestTraeAhaClientHelloAndBridgeStrip(t *testing.T) {
	// 1. Capture raw ClientHello bytes over local TCP via serveClient + X-WB-TLS-Profile: trae-aha
	// Listen on :0 and dial localhost:<port> (a real hostname, not an IP literal) so uTLS emits SNI ext 0 just like api5-normal.mchost.guru.
	targetLn, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	defer targetLn.Close()
	_, port, err := net.SplitHostPort(targetLn.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	targetHostPort := net.JoinHostPort("localhost", port)

	helloCh := make(chan []byte, 1)
	go func() {
		conn, err := targetLn.Accept()
		if err != nil {
			helloCh <- nil
			return
		}
		defer conn.Close()
		_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		hdr := make([]byte, 5)
		if _, err := io.ReadFull(conn, hdr); err != nil {
			helloCh <- nil
			return
		}
		n := int(binary.BigEndian.Uint16(hdr[3:5]))
		body := make([]byte, n)
		if _, err := io.ReadFull(conn, body); err != nil {
			helloCh <- nil
			return
		}
		helloCh <- append(hdr, body...)
	}()

	secret := "0123456789abcdef0123456789abcdef0123456789abcdef"
	c1, c2 := net.Pipe()
	defer c1.Close()
	go serveClient(c2, secret)

	req := fmt.Sprintf(
		"CONNECT %s HTTP/1.1\r\nHost: %s\r\nX-WB-Bridge-Auth: %s\r\nX-WB-TLS-Profile: trae-aha\r\n\r\n",
		targetHostPort, targetHostPort, secret,
	)
	if _, err := io.WriteString(c1, req); err != nil {
		t.Fatal(err)
	}

	rec := <-helloCh
	if len(rec) == 0 {
		t.Fatal("failed to capture ClientHello from serveClient")
	}

	ver, suites, exts, curves, alpn := parseClientHello(t, rec)
	nonGreaseSuites := 0
	for _, s := range suites {
		if !isGREASE(s) {
			nonGreaseSuites++
		}
	}
	if len(suites) != 16 || nonGreaseSuites != 15 {
		t.Fatalf("suites total=%d nonGREASE=%d want 16/15", len(suites), nonGreaseSuites)
	}
	if len(exts) != 18 {
		t.Fatalf("extensions count=%d want 18 (%v)", len(exts), exts)
	}
	for _, g := range curves {
		if g == 4588 {
			t.Fatalf("unexpected Chromium PQ curve 4588 in trae-aha profile: %v", curves)
		}
	}
	wantCurves := []uint16{uint16(utls.X25519), uint16(utls.CurveP256), uint16(utls.CurveP384)}
	var gotNonGreaseCurves []uint16
	for _, g := range curves {
		if !isGREASE(g) {
			gotNonGreaseCurves = append(gotNonGreaseCurves, g)
		}
	}
	if len(gotNonGreaseCurves) != 3 || gotNonGreaseCurves[0] != wantCurves[0] || gotNonGreaseCurves[1] != wantCurves[1] || gotNonGreaseCurves[2] != wantCurves[2] {
		t.Fatalf("curves=%v want %v", gotNonGreaseCurves, wantCurves)
	}
	if len(alpn) != 1 || alpn[0] != "http/1.1" {
		t.Fatalf("alpn=%v want [http/1.1]", alpn)
	}

	ja3Str := fmt.Sprintf("%d,%s,%s,%s,0",
		ver, joinU16NonGREASE(suites), joinU16NonGREASE(exts), joinU16NonGREASE(curves))
	sum := md5.Sum([]byte(ja3Str))
	ja3Hash := hex.EncodeToString(sum[:])
	wantJA3 := "cd08e31494f9531f560d64c695473da9"
	if ja3Hash != wantJA3 {
		t.Fatalf("JA3=%s want %s (raw=%s)", ja3Hash, wantJA3, ja3Str)
	}
	t.Logf("CAPTURED trae-aha ClientHello: bytes=%d suites=%d(nonGREASE=%d) exts=%d(%v) curves=%v alpn=%v",
		len(rec), len(suites), nonGreaseSuites, len(exts), exts, gotNonGreaseCurves, alpn)
	t.Logf("CAPTURED trae-aha JA3=%s (%s)", ja3Hash, ja3Str)
}
