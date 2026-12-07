package adocmedia

import (
	"encoding/binary"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMalformedBundleIsRejected(t *testing.T) {
	valid, err := Encode("text", nil)
	require.NoError(t, err)
	_, err = Decode(valid)
	require.NoError(t, err)
	for _, b := range [][]byte{
		nil, valid[:len(valid)-1], append(append([]byte{}, valid...), 1),
		binary.BigEndian.AppendUint32(append([]byte{}, valid...), MaxImageBytes+1),
		append(append([]byte{}, valid...), 0, 0, 0, 1, 7),
	} {
		_, err := Decode(b)
		require.Error(t, err)
	}
}

func TestBundleCapacityRequiresExplicitLimit(t *testing.T) {
	// Reuse one buffer so the rejected cases do not allocate a full snapshot.
	record := make([]byte, MaxImageBytes)
	records := make([][]byte, 13)
	for i := range records {
		records[i] = record
	}
	_, err := Encode("", records)
	require.Error(t, err)
	_, err = EncodeLimited("", records, 128<<20)
	require.Error(t, err)
	buf, err := EncodeLimited("", records, 160<<20)
	require.NoError(t, err)
	require.Greater(t, len(buf), 128<<20)
	require.LessOrEqual(t, len(buf), MaxBundleBytes)
	_, err = EncodeLimited("", append(records, record, record, record), 256<<20)
	require.Error(t, err)
}
