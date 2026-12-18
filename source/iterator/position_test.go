// Copyright © 2023 Meroxa, Inc. & Yalantis
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package iterator

import (
	"math"
	"math/rand"
	"strconv"
	"testing"

	"github.com/matryer/is"
)

// TestParsePosition_KeepsExactIntegers: an integer ordering value above 2^53
// resumes as the same int64. Read back as a float64 it was rounded, and a
// resumed snapshot skipped or repeated rows.
func TestParsePosition_KeepsExactIntegers(t *testing.T) {
	t.Parallel()

	values := []int64{
		0, 1, -1, 1 << 53, 1<<53 + 1, 1<<53 + 3, -(1<<53 + 1), 1<<62 + 12345,
		math.MaxInt64, math.MinInt64, 1_700_000_000_123_456_789, // nanoseconds since the epoch
	}
	rng := rand.New(rand.NewSource(1)) //nolint:gosec // a fixed seed for a repeatable test
	for range 500 {
		values = append(values, rng.Int63(), -rng.Int63())
	}

	for _, v := range values {
		t.Run(strconv.FormatInt(v, 10), func(t *testing.T) {
			t.Parallel()
			is := is.New(t)

			raw, err := (&Position{Mode: ModeSnapshot, LastProcessedValue: v, MaxElement: v}).MarshalSDKPosition()
			is.NoErr(err)

			got, err := ParsePosition(raw)
			is.NoErr(err)
			is.Equal(got.LastProcessedValue, v)
			is.Equal(got.MaxElement, v)
		})
	}
}

// TestParsePosition_PositionOfV011: positions written by v0.1.1, which the
// current code must keep reading. v0.1.1 marshalled the value with encoding/json,
// so an int64 is in the position with all its digits; they used to be read into a
// float64.
func TestParsePosition_PositionOfV011(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		position     string
		wantMode     PositionMode
		wantLast     any
		wantMaxValue any
	}{
		{
			name:         "int64 above 2^53, as v0.1.1 wrote it",
			position:     `{"mode":"snapshot","lastProcessedValue":9007199254740995,"maxElement":9007199254740999}`,
			wantMode:     ModeSnapshot,
			wantLast:     int64(9007199254740995),
			wantMaxValue: int64(9007199254740999),
		},
		{
			name:     "a small integer",
			position: `{"mode":"snapshot","lastProcessedValue":42,"maxElement":100}`,
			wantMode: ModeSnapshot, wantLast: int64(42), wantMaxValue: int64(100),
		},
		{
			name:     "a float property",
			position: `{"mode":"snapshot_polling","lastProcessedValue":1.5,"maxElement":2.25}`,
			wantMode: ModeSnapshotPolling, wantLast: 1.5, wantMaxValue: 2.25,
		},
		{
			name:     "a float with an exponent",
			position: `{"mode":"snapshot","lastProcessedValue":1e+21}`,
			wantMode: ModeSnapshot, wantLast: 1e21,
		},
		{
			name:     "a string property (a timestamp)",
			position: `{"mode":"snapshot","lastProcessedValue":"2026-01-02T03:04:05Z","maxElement":"2026-02-01T00:00:00Z"}`,
			wantMode: ModeSnapshot, wantLast: "2026-01-02T03:04:05Z", wantMaxValue: "2026-02-01T00:00:00Z",
		},
		{
			name:     "no value yet",
			position: `{"mode":"snapshot","lastProcessedValue":null}`,
			wantMode: ModeSnapshot,
		},
		{
			name:     "an integer beyond int64 stays a float",
			position: `{"mode":"snapshot","lastProcessedValue":18446744073709551616}`,
			wantMode: ModeSnapshot, wantLast: 18446744073709551616.0,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			is := is.New(t)

			got, err := ParsePosition([]byte(tc.position))
			is.NoErr(err)
			is.Equal(got.Mode, tc.wantMode)
			is.Equal(got.LastProcessedValue, tc.wantLast)
			is.Equal(got.MaxElement, tc.wantMaxValue)
		})
	}

	t.Run("a position that is not JSON is still an error", func(t *testing.T) {
		t.Parallel()
		is := is.New(t)

		_, err := ParsePosition([]byte(`{"mode":`))
		is.True(err != nil)
	})
}
