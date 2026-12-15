package phone

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
)

const (
	CallDHVersion  = 20261215 //write at 12/15
	DHGenerator    = 3
	maxRandomBytes = 1024
	modulusHex     = "" +
		"c71caeb9c6b1c9048e6c522f70f13f73980d40238e3e21c14934d037563d930f48198a0aa7c14058229493d22530f4dbfa336f6e0ac925139543aed44cce7c37" +
		"20fd51f69458705ac68cd4fe6b6b13abdc9746512969328454f18faf8c595f642477fe96bb2a941d5bcd1d4ac8cc49880708fa9b378e3c4f3a9060bee67cf9a4" +
		"a4a695811051907e162753b56b0f6b410dba74d8a84b2a14b3144e0ef1284754fd17ed950d5965b4b9dd46582db1178d169c6bc465b0d6ff9ca3928fef5b9ae4" +
		"e418fc15e83ebea0f87fa9ff5eed70050ded2849f47bf959d956850ce929851f0d8115f635b105ee2e4e15d04b2454bf6f4fadf034b10403119cd8e3b92fcc5b"
)

var modulusBytes = decodeModulus()

func decodeModulus() []byte {
	raw, err := hex.DecodeString(modulusHex)
	if err != nil {
		panic(fmt.Sprintf("phone: bad modulus: %v", err))
	}
	return raw
}

func DHModulus() []byte {
	return append([]byte(nil), modulusBytes...)
}

func DHRandomBytes(n int) ([]byte, error) {
	if n < 0 {
		n = 0
	}
	if n > maxRandomBytes {
		n = maxRandomBytes
	}
	out := make([]byte, n)
	if _, err := rand.Read(out); err != nil {
		return nil, fmt.Errorf("phone: dh random bytes: %w", err)
	}
	return out, nil
}
