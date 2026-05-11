package main

import "testing"

func TestParsePostgresLSN(t *testing.T) {
	value, err := parsePostgresLSN("16/B374D848")
	if err != nil {
		t.Fatalf("parsePostgresLSN returned error: %v", err)
	}

	const expected uint64 = (0x16 << 32) | 0xB374D848
	if value != expected {
		t.Fatalf("unexpected parsed value: got %#x want %#x", value, expected)
	}
}

func TestComputePostgresLagBytes(t *testing.T) {
	lag := computePostgresLagBytes("16/B374D848", "16/B374D000")
	if lag == nil {
		t.Fatal("expected lag bytes, got nil")
	}
	if *lag != 0x848 {
		t.Fatalf("unexpected lag bytes: got %d want %d", *lag, 0x848)
	}
}

