package object

import "encoding/hex"

// BloomBytes is the size of the CAS summary a worker publishes in its advert
// (§11: "workers publish [their CAS index] as a bloom filter in the advert").
// 1 KiB of bits holds a few hundred objects at a percent or two of false
// positives, and the advert it rides in is read on every heartbeat.
//
// ponytail: fixed size, no scaling. §11 already names the upgrade — "a KV index
// when adverts exceed 64 KiB" — and a filter that grew with the CAS would have
// to travel with its own parameters for the reader to interpret it.
const BloomBytes = 1024

const bloomBits = BloomBytes * 8

// bloomK is how many bits each address sets. Four, taken straight out of the
// digest: the address is already a uniformly distributed SHA-256, so hashing it
// again to derive independent indices would be work with nothing to gain.
const bloomK = 4

// Bloom summarises the addresses a node holds.
func Bloom(addrs []string) []byte {
	b := make([]byte, BloomBytes)
	for _, a := range addrs {
		if !Valid(a) {
			continue
		}
		for _, i := range bloomIdx(a) {
			b[i/8] |= 1 << (i % 8)
		}
	}
	return b
}

// BloomHas is the locality question §8's placement asks of a candidate worker:
// does this node probably already hold this input? False positives cost a
// misranked node, never a wrong result — the object is fetched from the bus if
// it turns out not to be there.
//
// A filter of the wrong length answers false rather than guessing at a
// different geometry: a peer summarising with other parameters is not saying
// anything this reader can interpret, and treating its bits as ours would
// invent locality that is not there.
func BloomHas(filter []byte, addr string) bool {
	if len(filter) != BloomBytes || !Valid(addr) {
		return false
	}
	for _, i := range bloomIdx(addr) {
		if filter[i/8]&(1<<(i%8)) == 0 {
			return false
		}
	}
	return true
}

// bloomIdx takes bloomK 13-bit indices (8192 bits) out of the digest half of
// the address. An address that is not one indexes nothing it can collide with,
// so it is simply never present.
func bloomIdx(addr string) [bloomK]uint16 {
	var idx [bloomK]uint16
	if !Valid(addr) {
		return idx
	}
	// Skip the two-byte multihash prefix: it is the same in every address and
	// carries no entropy.
	raw, err := hex.DecodeString(addr[4 : 4+4*bloomK])
	if err != nil {
		return idx
	}
	for i := range idx {
		idx[i] = (uint16(raw[2*i])<<8 | uint16(raw[2*i+1])) % bloomBits
	}
	return idx
}
