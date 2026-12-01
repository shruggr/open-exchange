package relay

import (
	"crypto/sha256"
	"encoding/hex"
)

// SwapID is relay.ts swapIdOf: the swap's id, the outcome read's key (David 2026-11-30: the request is unsigned, so the
// outcome is read by the swap's own hash) — the first 16 bytes of sha256("amm-swap-relay" ‖ sha256(swap)), `swap` the
// raw unsigned swap exactly as the request's body carries it (amm-p2p 0.43.0's `nonceOf` derivation, kept; skein-amm
// amm-validator messages.zig `swapId` the same: SwapID(0x0100) = bfb034080e961663efdcdfedaa68b604).
func SwapID(swap []byte) []byte {
	inner := sha256.Sum256(swap)
	outer := sha256.Sum256(append([]byte("amm-swap-relay"), inner[:]...))
	return outer[:16]
}

// SwapIDHex is SwapID as the outcome read's query writes it: 32 lowercase hex digits.
func SwapIDHex(swap []byte) string { return hex.EncodeToString(SwapID(swap)) }
