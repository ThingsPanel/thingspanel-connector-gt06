package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"io"
	"net"
	"testing"
	"time"
)

type sink struct{ ch chan map[string]any }

func (s sink) Publish(_ context.Context, n string, m map[string]any) error {
	if n != "asset-a" {
		return fail("wrong binding")
	}
	s.ch <- m
	return nil
}
func hexBytes(s string) []byte { b, _ := hex.DecodeString(s); return b }
func TestVendorLogin(t *testing.T) {
	f, e := readFrame(bytes.NewReader(hexBytes("78780d01012345678901234500018cdd0d0a")))
	if e != nil {
		t.Fatal(e)
	}
	id, e := loginID(f)
	if e != nil || id != "123456789012345" {
		t.Fatal(id, e)
	}
	if hex.EncodeToString(makeFrame(1, nil, 1)) != "787805010001d9dc0d0a" {
		t.Fatal("ack crc")
	}
}
func TestSession(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	_ = b.SetDeadline(time.Now().Add(3 * time.Second))
	tracker := &tracker{allow: map[string]string{"123456789012345": "asset-a"}, sessions: map[string]bool{}}
	s := sink{make(chan map[string]any, 1)}
	go serveSession(ctx, a, tracker, s)
	if _, e := b.Write(makeFrame(1, hexBytes("0123456789012345"), 1)); e != nil {
		t.Fatal(e)
	}
	ack := make([]byte, 10)
	if _, e := io.ReadFull(b, ack); e != nil || !bytes.Equal(ack, makeFrame(1, nil, 1)) {
		t.Fatal(e)
	}
	now := time.Now().UTC()
	p := make([]byte, 26)
	p[0] = byte(now.Year() - 2000)
	p[1] = byte(now.Month())
	p[2] = byte(now.Day())
	p[3] = byte(now.Hour())
	p[4] = byte(now.Minute())
	p[5] = byte(now.Second())
	p[6] = 0xc5
	binary.BigEndian.PutUint32(p[7:11], 1800000*3)
	binary.BigEndian.PutUint32(p[11:15], 1800000*4)
	p[15] = 20
	binary.BigEndian.PutUint16(p[16:18], 0x1800+42)
	if _, e := b.Write(makeFrame(0x12, p, 2)); e != nil {
		t.Fatal(e)
	}
	select {
	case m := <-s.ch:
		if m["latitude"] != float64(-3) || m["longitude"] != float64(-4) || m["speed_kmh"] != 20 || m["position_valid"] != true {
			t.Fatal(m)
		}
	case <-time.After(time.Second):
		t.Fatal("no sample")
	}
	if _, e := b.Write(makeFrame(0x13, make([]byte, 5), 3)); e != nil {
		t.Fatal(e)
	}
	if _, e := io.ReadFull(b, ack); e != nil || !bytes.Equal(ack, makeFrame(0x13, nil, 3)) {
		t.Fatal(e)
	}
}
func TestBadFrame(t *testing.T) {
	raw := makeFrame(1, hexBytes("0123456789012345"), 1)
	raw[3] ^= 1
	if _, e := readFrame(bytes.NewReader(raw)); e == nil {
		t.Fatal("bad CRC accepted")
	}
	if _, e := parseAllow(`{"123456789012345":"a","123456789012346":"a"}`); e == nil {
		t.Fatal("duplicate device accepted")
	}
}
func TestUnauthorized(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	_ = b.SetDeadline(time.Now().Add(time.Second))
	done := make(chan error, 1)
	go func() {
		defer a.Close()
		done <- serveSession(context.Background(), a, &tracker{allow: map[string]string{}, sessions: map[string]bool{}}, sink{make(chan map[string]any, 1)})
	}()
	_, _ = b.Write(makeFrame(1, hexBytes("0123456789012345"), 1))
	if e := <-done; e == nil {
		t.Fatal("unauthorized accepted")
	}
}
