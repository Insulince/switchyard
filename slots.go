package main

import "fmt"

// A port is a VIRTUAL rig, on either protocol, and this file is the one rule
// that makes it so: how a link's extranonce space is shared between the miners
// bound to it.
//
// The gateway hands each link an extranonce prefix and some number of bytes to
// roll (SV1: extranonce1 and extranonce2_size; SV2: extranonce_prefix and
// extranonce_size -- XBT gives 4 and 8 either way). switchyard keeps the first
// rolling byte for itself and gives each miner the prefix plus that byte, with
// one byte less to roll. Nonce spaces are then disjoint by construction, so two
// miners on one port can never duplicate work, and a share is rebuilt to the
// gateway's shape by putting the byte back. The bytes that reach the coinbase
// are identical either way -- prefix||b||rest is the same 12 bytes whichever
// side of the split b is counted on -- which is why the leaf-equivalence proof
// needs nothing new to cover it.
//
// The one thing that can stop it is the miner. SV1 has no say: a miner rolls
// whatever extranonce2_size it is told. SV2 lets a device state the fewest
// bytes it can roll (OpenExtendedMiningChannel.min_extranonce_size), and the
// server must grant at least that. A device asking for all 8 cannot be given a
// slice, so it gets the whole space -- and with it the whole port, because
// there is nothing left to give anyone else. That is not a policy choice; it
// is what the device asked for.

// noPrefix marks a miner holding the link's whole extranonce rather than a
// slice of it: a device that asked for every byte, or a gateway that left only
// one byte to roll and so nothing to split.
const noPrefix = -1

// prefixBytes is how much of the gateway's rolling space switchyard keeps. One
// byte is 256 miners per port, and leaves 7 bytes of rolling space -- more than
// any firmware uses.
const prefixBytes = 1

// slotFor chooses a joining miner's share of a link's extranonce.
//
// size is the number of bytes the gateway left the link to roll. need is the
// fewest the newcomer will accept (0 when it states no minimum, as every SV1
// miner does). held is the slot of every miner already bound. It returns the
// newcomer's prefix byte, or noPrefix when it gets the whole space, or an error
// that says in an operator's terms why the port cannot take it.
//
// Nothing already bound is ever displaced to make room: refusing the newcomer
// is the same rule as everywhere else on a port.
func slotFor(size, need int, held []int) (int, error) {
	for _, p := range held {
		if p == noPrefix {
			return 0, fmt.Errorf("the miner already here holds the whole %d-byte extranonce, so this port takes no other", size)
		}
	}
	if size-prefixBytes >= max(need, 1) {
		// Lowest free byte. Freed slots are reused, so a miner that
		// reconnects all day does not walk the space.
		var taken [256]bool
		for _, p := range held {
			taken[p] = true
		}
		for p := range taken {
			if !taken[p] {
				return p, nil
			}
		}
		return 0, fmt.Errorf("all 256 extranonce slots taken")
	}
	if len(held) > 0 {
		if need > size-prefixBytes {
			return 0, fmt.Errorf("this miner asked to roll at least %d extranonce bytes, which leaves none to share, and %d miner(s) are already here", need, len(held))
		}
		return 0, fmt.Errorf("the gateway leaves only %d extranonce byte(s), nothing to split, and a miner is already here", size)
	}
	return noPrefix, nil
}

// slotPrefix renders a miner's slot onto the link's extranonce prefix: the
// gateway's prefix with switchyard's byte appended, and the size left to roll.
func slotPrefix(prefix []byte, size, slot int) ([]byte, int) {
	out := append([]byte(nil), prefix...)
	if slot == noPrefix {
		return out, size
	}
	return append(out, byte(slot)), size - prefixBytes
}

// slotExtranonce rebuilds a share's extranonce in the gateway's shape: the
// miner's roll with its slot byte put back in front. A roll of the wrong
// length is refused here rather than forwarded, because the gateway would
// reject it anyway and could not say which miner sent it.
func slotExtranonce(roll []byte, size, slot int) ([]byte, error) {
	want := size
	if slot != noPrefix {
		want = size - prefixBytes
	}
	if len(roll) != want {
		return nil, fmt.Errorf("extranonce is %d bytes, this miner was granted %d", len(roll), want)
	}
	if slot == noPrefix {
		return append([]byte(nil), roll...), nil
	}
	return append([]byte{byte(slot)}, roll...), nil
}
