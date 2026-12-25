package shard

import (
	"errors"
	"fmt"
	"maps"
	"slices"
)

// CheckChange says what is wrong with next as the configuration right after
// prev, or returns nil. The rules are:
//
//   - next has the next number;
//   - groups were added, or one group was removed, and the others kept their
//     servers;
//   - at least one group is left;
//   - no server is in two groups;
//   - every shard is owned by a group that exists;
//   - the shards are spread evenly: no group has two more than another;
//   - as few shards as possible changed owner.
//
// CheckChange works from these rules alone and shares no code with what
// makes configurations, so that tests and the simulator can use it to judge
// them.
func CheckChange(prev, next Config) error {
	if next.Num != prev.Num+1 {
		return fmt.Errorf("configuration %d follows configuration %d", next.Num, prev.Num)
	}
	if err := checkGroups(prev, next); err != nil {
		return fmt.Errorf("configuration %d: %w", next.Num, err)
	}
	if err := checkOwners(prev, next); err != nil {
		return fmt.Errorf("configuration %d: %w", next.Num, err)
	}
	return nil
}

// checkGroups checks that groups joined or one left, but not the last one,
// that nothing else changed, and that no server is in two groups.
func checkGroups(prev, next Config) error {
	if len(next.Groups) == 0 {
		return errors.New("no group is left to own the shards")
	}
	var joined, left []GroupID
	groupOf := make(map[string]GroupID)
	for _, id := range slices.Sorted(maps.Keys(next.Groups)) {
		old, ok := prev.Groups[id]
		if !ok {
			joined = append(joined, id)
		} else if !slices.Equal(old, next.Groups[id]) {
			return fmt.Errorf("the servers of group %d changed", id)
		}
		for _, s := range next.Groups[id] {
			if other, ok := groupOf[s]; ok {
				return fmt.Errorf("server %q is in groups %d and %d", s, other, id)
			}
			groupOf[s] = id
		}
	}
	for _, id := range slices.Sorted(maps.Keys(prev.Groups)) {
		if _, ok := next.Groups[id]; !ok {
			left = append(left, id)
		}
	}
	if len(joined) > 0 && len(left) == 0 || len(joined) == 0 && len(left) == 1 {
		return nil
	}
	return fmt.Errorf("groups %v joined and groups %v left: want some to join, or one to leave", joined, left)
}

// checkOwners checks who owns the shards, and how many moved.
func checkOwners(prev, next Config) error {
	moved := 0
	before, now := make(map[GroupID]int), make(map[GroupID]int)
	for i, g := range next.Shards {
		if _, ok := next.Groups[g]; !ok {
			return fmt.Errorf("shard %d is owned by group %d, which does not exist", i, g)
		}
		now[g]++
		before[prev.Shards[i]]++
		if g != prev.Shards[i] {
			moved++
		}
	}

	least, most := Count, 0
	for id := range next.Groups {
		least, most = min(least, now[id]), max(most, now[id])
	}
	if most > least+1 {
		return fmt.Errorf("the shards are spread unevenly: some group has %d and another has %d", most, least)
	}

	// How many shards could have stayed where they were? With n groups, an
	// even spread gives each group Count/n shards, and one more to Count%n
	// of them. So of the shards a group had, at most Count/n can stay, plus
	// one more in at most Count%n groups.
	share, extra := Count/len(next.Groups), Count%len(next.Groups)
	stay := 0
	for id := range next.Groups {
		stay += min(before[id], share)
		if before[id] > share && extra > 0 {
			stay++
			extra--
		}
	}
	if fewest := Count - stay; moved != fewest {
		return fmt.Errorf("%d shards moved, but moving %d was enough", moved, fewest)
	}
	return nil
}
