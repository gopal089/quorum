package shard

import (
	"encoding/json"
	"errors"
	"testing"
)

func TestConfigRoundTrip(t *testing.T) {
	for _, c := range []Config{first(), mustJoin(t, first(), 1), mustLeave(t, mustJoin(t, first(), 4, 2, 900), 2)} {
		data, err := c.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		var got Config
		if err := got.UnmarshalBinary(data); err != nil || !got.Equal(c) {
			t.Fatalf("binary round trip of %v: %v, %v", c, got, err)
		}
		for n := range data {
			if err := new(Config).UnmarshalBinary(data[:n]); !errors.Is(err, ErrBadConfig) {
				t.Fatalf("%v cut to %d of %d bytes: %v, want ErrBadConfig", c, n, len(data), err)
			}
		}

		text, err := json.Marshal(c)
		if err != nil {
			t.Fatal(err)
		}
		got = Config{}
		if err := json.Unmarshal(text, &got); err != nil || !got.Equal(c) || got.Validate() != nil {
			t.Fatalf("JSON round trip of %v: %v, %v", c, got, err)
		}
	}
	impossible := mustJoin(t, first(), 1)
	impossible.Shards[9] = 5
	data, err := impossible.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	if err := new(Config).UnmarshalBinary(data); !errors.Is(err, ErrBadConfig) {
		t.Errorf("a configuration with an owner that does not exist: %v, want ErrBadConfig", err)
	}
}

// TestConfigJSON pins the names clients read in a configuration.
func TestConfigJSON(t *testing.T) {
	text, err := json.Marshal(Config{Num: 3, Groups: map[GroupID][]string{12: {"http://a:1"}, 2: {"http://b:1", "http://b:2"}}})
	if err != nil {
		t.Fatal(err)
	}
	want := `{"num":3,"shards":[0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,` +
		`0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0],` +
		`"groups":{"12":["http://a:1"],"2":["http://b:1","http://b:2"]}}`
	if string(text) != want {
		t.Errorf("JSON:\n %s\nwant\n %s", text, want)
	}
}

func FuzzConfig(f *testing.F) {
	c := Config{Groups: map[GroupID][]string{}}
	for range 3 {
		data, err := c.MarshalBinary()
		if err != nil {
			f.Fatal(err)
		}
		f.Add(data)
		if c, err = c.Join(groups(GroupID(c.Num*2+1), GroupID(c.Num*2+2))); err != nil {
			f.Fatal(err)
		}
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		var c, again Config
		if err := c.UnmarshalBinary(data); err != nil {
			if !errors.Is(err, ErrBadConfig) {
				t.Fatalf("%v does not wrap ErrBadConfig", err)
			}
			return
		}
		data, err := c.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		if err := again.UnmarshalBinary(data); err != nil || !again.Equal(c) {
			t.Fatalf("round trip of %v: %v, %v", c, again, err)
		}
	})
}
