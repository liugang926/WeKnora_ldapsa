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
