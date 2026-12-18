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
	"errors"
	"math"
	"math/rand"
	"strconv"
	"strings"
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

// TestParsePosition_PositionOfV011: positions as v0.1.1 wrote them have no version.
// One whose integers are within 2^53 is exact and accepted. One with an integer
// above 2^53 cannot be trusted: v0.1.1 read the snapshot bound into a float64 on
// every resume and wrote it back, so the literal may be a rounded one, and it is
// refused (an upgrade that kept reading it would keep skipping rows).
func TestParsePosition_PositionOfV011(t *testing.T) {
	t.Parallel()

	accepted := []struct {
		name         string
		position     string
		wantMode     PositionMode
		wantLast     any
		wantMaxValue any
	}{
		{
			name:     "a small integer",
			position: `{"mode":"snapshot","lastProcessedValue":42,"maxElement":100}`,
			wantMode: ModeSnapshot, wantLast: int64(42), wantMaxValue: int64(100),
		},
		{
			name:         "exactly 2^53 is exact",
			position:     `{"mode":"snapshot","lastProcessedValue":9007199254740992,"maxElement":-9007199254740992}`,
			wantMode:     ModeSnapshot,
			wantLast:     int64(9007199254740992),
			wantMaxValue: int64(-9007199254740992),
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
	}
	for _, tc := range accepted {
		t.Run("accepted: "+tc.name, func(t *testing.T) {
			t.Parallel()
			is := is.New(t)

			got, err := ParsePosition([]byte(tc.position))
			is.NoErr(err)
			is.Equal(got.Mode, tc.wantMode)
			is.Equal(got.LastProcessedValue, tc.wantLast)
			is.Equal(got.MaxElement, tc.wantMaxValue)
			is.Equal(got.Version, 0)

			// Written again, it carries the version, and reads back the same.
			raw, err := got.MarshalSDKPosition()
			is.NoErr(err)
			again, err := ParsePosition(raw)
			is.NoErr(err)
			is.Equal(again.Version, CurrentPositionVersion)
			is.Equal(again.LastProcessedValue, tc.wantLast)
			is.Equal(again.MaxElement, tc.wantMaxValue)
		})
	}

	refused := map[string]string{
		"the last value above 2^53":                `{"mode":"snapshot","lastProcessedValue":9007199254740995,"maxElement":100}`,
		"the bound above 2^53":                     `{"mode":"snapshot","lastProcessedValue":42,"maxElement":9007199254740999}`,
		"both above 2^53":                          `{"mode":"snapshot","lastProcessedValue":9007199254740995,"maxElement":9007199254740999}`,
		"a bound a float64 rounded and wrote back": `{"mode":"snapshot","lastProcessedValue":42,"maxElement":123456789012345680}`,
		"a negative value above 2^53 in magnitude": `{"mode":"snapshot","lastProcessedValue":-9007199254740993}`,
		"an integer literal beyond int64":          `{"mode":"snapshot","lastProcessedValue":100000000000000000000}`,
		"polling from the maximum of the snapshot": `{"mode":"snapshot_polling","lastProcessedValue":1700000000123456789}`,
	}
	for name, position := range refused {
		t.Run("refused: "+name, func(t *testing.T) {
			t.Parallel()
			is := is.New(t)

			_, err := ParsePosition([]byte(position))
			is.True(errors.Is(err, ErrPositionPrecisionLost))
			is.True(strings.HasPrefix(err.Error(), "parse position: ") || strings.Contains(err.Error(), "neo4j.source.position_precision_lost"))
			is.True(strings.Contains(err.Error(), "reset the position")) // the remedy
			is.True(!strings.Contains(err.Error(), "9007199254740"))     // never the value
		})
	}

	t.Run("a position that is not JSON is still an error", func(t *testing.T) {
		t.Parallel()
		is := is.New(t)

		_, err := ParsePosition([]byte(`{"mode":`))
		is.True(err != nil)
	})
}

// TestParsePosition_Versioned: a position written now carries the version, an
// integer above 2^53 in it is exact and accepted, and a version from the future
// is refused.
func TestParsePosition_Versioned(t *testing.T) {
	t.Parallel()
	is := is.New(t)

	raw, err := (&Position{Mode: ModeSnapshot, LastProcessedValue: int64(9007199254740995), MaxElement: int64(9007199254740999)}).MarshalSDKPosition()
	is.NoErr(err)
	is.True(strings.Contains(string(raw), `"version":1`))

	got, err := ParsePosition(raw)
	is.NoErr(err)
	is.Equal(got.Version, CurrentPositionVersion)
	is.Equal(got.LastProcessedValue, int64(9007199254740995))
	is.Equal(got.MaxElement, int64(9007199254740999))

	_, err = ParsePosition([]byte(`{"version":2,"mode":"snapshot","lastProcessedValue":1}`))
	is.True(err != nil)
	is.True(!errors.Is(err, ErrPositionPrecisionLost))
}
