package main

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"time"
)

const connectorID = "gt06"

func crcX25(b []byte) uint16 {
	v := uint16(0xffff)
	for _, x := range b {
		v ^= uint16(x)
		for j := 0; j < 8; j++ {
			if v&1 != 0 {
				v = (v >> 1) ^ 0x8408
			} else {
				v >>= 1
			}
		}
	}
	return ^v
}

type frame struct {
	kind    byte
	payload []byte
	serial  uint16
}

func readFrame(r io.Reader) (frame, error) {
	var h [3]byte
	if _, e := io.ReadFull(r, h[:]); e != nil {
		return frame{}, e
	}
	if h[0] != 0x78 || h[1] != 0x78 || h[2] < 5 {
		return frame{}, fail("unsupported or invalid GT06 frame")
	}
	p := make([]byte, int(h[2])+2)
	if _, e := io.ReadFull(r, p); e != nil {
		return frame{}, e
	}
	n := int(h[2])
	if p[n] != 13 || p[n+1] != 10 {
		return frame{}, fail("GT06 trailer")
	}
	check := append([]byte{h[2]}, p[:n-2]...)
	if crcX25(check) != binary.BigEndian.Uint16(p[n-2:n]) {
		return frame{}, fail("GT06 CRC")
	}
	return frame{kind: p[0], payload: p[1 : n-4], serial: binary.BigEndian.Uint16(p[n-4 : n-2])}, nil
}
func makeFrame(kind byte, p []byte, serial uint16) []byte {
	b := []byte{0x78, 0x78, byte(5 + len(p)), kind}
	b = append(b, p...)
	b = binary.BigEndian.AppendUint16(b, serial)
	b = binary.BigEndian.AppendUint16(b, crcX25(b[2:]))
	return append(b, 13, 10)
}
func loginID(f frame) (string, error) {
	if f.kind != 1 || len(f.payload) != 8 || f.payload[0]>>4 != 0 {
		return "", fail("login required")
	}
	v := hex.EncodeToString(f.payload)[1:]
	if !digits.MatchString(v) {
		return "", fail("invalid ID")
	}
	return v, nil
}
func location(f frame) (time.Time, map[string]any, error) {
	p := f.payload
	if f.kind != 0x12 || len(p) != 26 || p[6]>>4 != 12 {
		return time.Time{}, nil, fail("unsupported GT06 GPS record")
	}
	ts := time.Date(2000+int(p[0]), time.Month(p[1]), int(p[2]), int(p[3]), int(p[4]), int(p[5]), 0, time.UTC)
	if ts.Year() != 2000+int(p[0]) || int(ts.Month()) != int(p[1]) || ts.Day() != int(p[2]) || ts.Hour() != int(p[3]) || ts.Minute() != int(p[4]) || ts.Second() != int(p[5]) {
		return ts, nil, fail("invalid timestamp")
	}
	flags := binary.BigEndian.Uint16(p[16:18])
	sat := int(p[6] & 15)
	lat := float64(binary.BigEndian.Uint32(p[7:11])) / 1800000
	lon := float64(binary.BigEndian.Uint32(p[11:15])) / 1800000
	if flags&0x0400 == 0 {
		lat = -lat
	}
	if flags&0x0800 != 0 {
		lon = -lon
	}
	course := int(flags & 0x3ff)
	m := map[string]any{"satellites": sat, "position_valid": false, "fix_time": fixtureTime(ts), "observed_at": fixtureTime(time.Now())}
	if !bounds(lat, lon) || course > 360 {
		return ts, nil, fail("invalid GPS ranges")
	}
	if flags&0x1000 != 0 && sat > 0 && fresh(ts) {
		m["position_valid"] = true
		m["latitude"] = lat
		m["longitude"] = lon
		m["speed_kmh"] = int(p[15])
		m["course_deg"] = course
	}
	return ts, m, nil
}
func serveSession(ctx context.Context, c net.Conn, t *tracker, p publisher) error {
	_ = c.SetDeadline(time.Now().Add(15 * time.Second))
	f, e := readFrame(c)
	if e != nil {
		return e
	}
	id, e := loginID(f)
	if e != nil {
		return e
	}
	n, release, ok := t.claim(id)
	if !ok {
		return fail("not authorized or active duplicate")
	}
	defer release()
	if _, e = c.Write(makeFrame(1, nil, f.serial)); e != nil {
		return e
	}
	var last time.Time
	for ctx.Err() == nil {
		_ = c.SetDeadline(time.Now().Add(2 * time.Minute))
		f, e = readFrame(c)
		if e != nil {
			return e
		}
		switch f.kind {
		case 0x12:
			ts, m, e := location(f)
			if e != nil {
				return e
			}
			if !fresh(ts) || !ts.After(last) {
				continue
			}
			if e = p.Publish(ctx, n, m); e != nil {
				return e
			}
			last = ts
		case 0x13:
			if len(f.payload) != 5 {
				return errors.New("unsupported heartbeat length")
			}
			if _, e = c.Write(makeFrame(f.kind, nil, f.serial)); e != nil {
				return e
			}
		default:
			return fail("unsupported packet type; no command or alarm processing")
		}
	}
	return ctx.Err()
}
