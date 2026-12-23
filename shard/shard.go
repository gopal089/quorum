package shard

import "hash/crc32"

// Count is the number of shards the keys are divided into. Shards, not
// single keys, are what groups own and what moves between them.
//
// Count can never change once data is stored: almost every key would then
// belong to a different shard. It is also the most groups that can have
// something to do, since every shard has one owner.
const Count = 64

// Of returns the shard key belongs to, from 0 to Count-1: the key's CRC-32
// checksum (the one zip files use), modulo Count. Redis Cluster picks its
// slots the same way, with CRC-16. It depends on nothing but the key, so
// every node, every client and every version of Quorum agrees on it.
func Of(key string) int {
	return int(crc32.ChecksumIEEE([]byte(key)) % Count)
}
