package shard

import (
	"encoding/binary"
	"fmt"
)

// appendServers encodes a list of servers: how many, then the length and
// bytes of each.
func appendServers(b []byte, servers []string) []byte {
	b = binary.AppendUvarint(b, uint64(len(servers)))
	for _, s := range servers {
		b = binary.AppendUvarint(b, uint64(len(s)))
		b = append(b, s...)
	}
	return b
}

// appendConfig encodes everything in cfg but its number. Groups are written
// in order of their IDs, so equal configurations give equal bytes.
func appendConfig(b []byte, cfg Config) []byte {
	for _, g := range cfg.Shards {
		b = binary.AppendUvarint(b, uint64(g))
	}
	b = binary.AppendUvarint(b, uint64(len(cfg.Groups)))
	for _, id := range byID(cfg.Groups) {
		b = binary.AppendUvarint(b, uint64(id))
		b = appendServers(b, cfg.Groups[id])
	}
	return b
}

// decoder reads encoded values from b one after the other. After the first
// error, which it keeps, every read returns zero.
type decoder struct {
	b   []byte
	bad error // what err wraps
	err error
}

func (d *decoder) fail(format string, args ...any) {
	if d.err == nil {
		d.err = fmt.Errorf("%w: %s", d.bad, fmt.Sprintf(format, args...))
	}
}

// finish returns the first error, counting bytes left over as one.
func (d *decoder) finish() error {
	if d.err == nil && len(d.b) != 0 {
		d.fail("%d unexpected bytes at the end", len(d.b))
	}
	return d.err
}

func (d *decoder) byte(name string) byte {
	if d.err != nil {
		return 0
	}
	if len(d.b) == 0 {
		d.fail("missing %s", name)
		return 0
	}
	c := d.b[0]
	d.b = d.b[1:]
	return c
}

func (d *decoder) uvarint(name string) uint64 {
	if d.err != nil {
		return 0
	}
	v, n := binary.Uvarint(d.b)
	if n <= 0 {
		d.fail("missing or malformed %s", name)
		return 0
	}
	d.b = d.b[n:]
	return v
}

// count reads how many items follow. Every item takes at least one byte, so
// a count larger than what is left is refused before anything is allocated
// for it.
func (d *decoder) count(name string, limit uint64) int {
	n := d.uvarint("number of " + name)
	if n > limit || n > uint64(len(d.b)) {
		d.fail("%d %s are too many", n, name)
		return 0
	}
	return int(n)
}

func (d *decoder) servers() []string {
	n := d.count("servers", MaxServers)
	servers := make([]string, 0, n)
	for range n {
		size := d.uvarint("server length")
		if size > MaxServerBytes || size > uint64(len(d.b)) {
			d.fail("server length %d is too large", size)
			return nil
		}
		servers = append(servers, string(d.b[:size]))
		d.b = d.b[size:]
	}
	return servers
}

// config reads what appendConfig wrote.
func (d *decoder) config() Config {
	cfg := Config{Groups: make(map[GroupID][]string)}
	for i := range cfg.Shards {
		cfg.Shards[i] = GroupID(d.uvarint("shard owner"))
	}
	for range d.count("groups", 1<<40) {
		id := GroupID(d.uvarint("group ID"))
		if _, again := cfg.Groups[id]; again {
			d.fail("group %d is listed twice", id)
		}
		cfg.Groups[id] = d.servers()
		if d.err != nil {
			break
		}
	}
	return cfg
}
