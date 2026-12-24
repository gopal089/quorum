package shard

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// appendServers encodes a list of servers: how many, then the length and
// bytes of each.
func appendServers(b []byte, servers []string) []byte {
	b = binary.AppendUvarint(b, uint64(len(servers)))
	for _, s := range servers {
		b = appendServer(b, s)
	}
	return b
}

func appendServer(b []byte, s string) []byte {
	b = binary.AppendUvarint(b, uint64(len(s)))
	return append(b, s...)
}

// appendGroups encodes groups and their servers: how many groups, then the
// ID and servers of each. They are written in order of their IDs, so equal
// groups give equal bytes.
func appendGroups(b []byte, groups map[GroupID][]string) []byte {
	b = binary.AppendUvarint(b, uint64(len(groups)))
	for _, id := range byID(groups) {
		b = binary.AppendUvarint(b, uint64(id))
		b = appendServers(b, groups[id])
	}
	return b
}

// appendConfig encodes everything in cfg but its number. Equal
// configurations give equal bytes.
func appendConfig(b []byte, cfg Config) []byte {
	for _, g := range cfg.Shards {
		b = binary.AppendUvarint(b, uint64(g))
	}
	return appendGroups(b, cfg.Groups)
}

// ErrBadConfig is returned (wrapped) by Config.UnmarshalBinary for data that
// is not an encoded configuration.
var ErrBadConfig = errors.New("shard: bad configuration")

// MarshalBinary encodes c: its number, the owner of each shard, and the
// groups with their servers. Equal configurations give equal bytes.
func (c Config) MarshalBinary() ([]byte, error) {
	return appendConfig(binary.AppendUvarint(nil, c.Num), c), nil
}

// UnmarshalBinary decodes what MarshalBinary wrote, and refuses a
// configuration that fails Validate.
func (c *Config) UnmarshalBinary(data []byte) error {
	d := decoder{b: data, bad: ErrBadConfig}
	num := d.uvarint("number")
	cfg := d.config()
	cfg.Num = num
	if err := d.finish(); err != nil {
		return err
	}
	if err := cfg.Validate(); err != nil {
		return fmt.Errorf("%w: %w", ErrBadConfig, err)
	}
	*c = cfg
	return nil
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
		servers = append(servers, d.server())
	}
	return servers
}

func (d *decoder) server() string {
	size := d.uvarint("server length")
	if size > MaxServerBytes || size > uint64(len(d.b)) {
		d.fail("server length %d is too large", size)
		return ""
	}
	s := string(d.b[:size])
	d.b = d.b[size:]
	return s
}

// groups reads what appendGroups wrote.
func (d *decoder) groups() map[GroupID][]string {
	groups := make(map[GroupID][]string)
	for range d.count("groups", 1<<40) {
		id := GroupID(d.uvarint("group ID"))
		if _, again := groups[id]; again {
			d.fail("group %d is listed twice", id)
		}
		groups[id] = d.servers()
		if d.err != nil {
			break
		}
	}
	return groups
}

// config reads what appendConfig wrote.
func (d *decoder) config() Config {
	var cfg Config
	for i := range cfg.Shards {
		cfg.Shards[i] = GroupID(d.uvarint("shard owner"))
	}
	cfg.Groups = d.groups()
	return cfg
}
