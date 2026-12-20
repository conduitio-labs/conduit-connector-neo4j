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
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/conduitio/conduit-commons/opencdc"
)

// PositionMode defines the [position] mode.
type PositionMode string

// The available position modes are listed below.
const (
	ModeSnapshot        PositionMode = "snapshot"
	ModeSnapshotPolling PositionMode = "snapshot_polling"
)

// CurrentPositionVersion is the version MarshalSDKPosition writes. A position
// without a version was written by v0.1.1 or earlier.
const CurrentPositionVersion = 1

// maxExactInteger is 2^53. An unversioned position is only trusted below it:
// 2^53 itself is what v0.1.1 rounded 2^53+1 down to.
const maxExactInteger = 1 << 53

// ErrPositionPrecisionLost is returned for a position written before positions
// had a version whose integer ordering value is of 2^53 or more in magnitude.
var ErrPositionPrecisionLost = errors.New("neo4j.source.position_precision_lost")

// ErrPositionVersionUnsupported is returned for a position written by a newer
// version of the connector than this one reads (for example after a rollback).
var ErrPositionVersionUnsupported = errors.New("neo4j.source.position_version_unsupported")

// Position is an iterator position.
type Position struct {
	// Version is the position format version. It is absent in a position
	// written by v0.1.1 or earlier, which read integers back as float64.
	Version int          `json:"version,omitempty"`
	Mode    PositionMode `json:"mode"`
	// LastProcessedValue is a value of the last processed element by the snapshot capture.
	// This value is used if the mode is snapshot.
	LastProcessedValue any `json:"lastProcessedValue"`
	// MaxElement is a max value of an ordering property at the start of a snapshot.
	// This value is used if the mode is snapshot.
	MaxElement any `json:"maxElement,omitempty"`
}

// UnmarshalJSON reads a position, keeping an integer value as the int64 it was.
//
// json.Unmarshal into an any turns every number into a float64, which rounds an
// integer above 2^53. A resumed snapshot then asks for the rows greater than a
// different value than the one it stopped at: it skips rows when the rounded
// value is above the last processed one, and repeats rows when it is below.
// A number with a fraction or an exponent is still a float64, a string stays a
// string.
//
// A position written by v0.1.1 or earlier has no version, and an integer above
// 2^53 in it may already be rounded: the snapshot bound (maxElement) was read
// into a float64 on every resume and written back into the following positions.
// Such a position is refused with ErrPositionPrecisionLost. A version-less
// position whose integers are all below 2^53 in magnitude is exact and accepted; the
// positions written from then on carry the version.
func (p *Position) UnmarshalJSON(data []byte) error {
	var raw struct {
		Version            int          `json:"version"`
		Mode               PositionMode `json:"mode"`
		LastProcessedValue any          `json:"lastProcessedValue"`
		MaxElement         any          `json:"maxElement,omitempty"`
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := dec.Decode(&raw); err != nil {
		return err //nolint:wrapcheck // ParsePosition wraps it
	}

	// Invariant 2: a version this connector does not read is refused, a negative
	// one included: it is not 0, so it would skip the precision check below.
	// guard: neo4j-position-version tests=^TestParsePosition_Versioned$
	if raw.Version < 0 || raw.Version > CurrentPositionVersion {
		return fmt.Errorf("%w: the saved position has version %d, and this version of the connector reads versions 0 to %d. "+
			"Fix: run the connector version that wrote the position, or upgrade to a version that reads it "+
			"(a position cannot be moved back to an older format; resetting it takes the snapshot again)",
			ErrPositionVersionUnsupported, raw.Version, CurrentPositionVersion)
	}

	// Invariant 2: a position whose integer cannot be proven exact is refused.
	// Before positions had a version, a resumed snapshot read its numbers into a
	// float64 and wrote them back into every following position, so an integer
	// above 2^53 in a version-less position may already be a rounded one (and
	// json.Marshal writes a float64 below 1e21 as a plain integer literal, so it
	// cannot be told apart). Resuming from it would keep skipping or repeating rows.
	// guard: neo4j-position-precision-lost tests=^TestParsePosition_|^TestSource_Open_refusesPositionWithLostPrecision$
	if raw.Version == 0 {
		for name, v := range map[string]any{"lastProcessedValue": raw.LastProcessedValue, "maxElement": raw.MaxElement} {
			if n, ok := v.(json.Number); ok && integerAboveExactRange(n) {
				return fmt.Errorf("%w: the saved position holds an integer %s of 2^53 or more that an earlier version "+
					"may have rounded, so it cannot be resumed from. Fix: reset the position of the pipeline and "+
					"take the snapshot again (rows that an earlier version skipped are delivered then)",
					ErrPositionPrecisionLost, name)
			}
		}
	}

	p.Version = raw.Version
	p.Mode = raw.Mode
	p.LastProcessedValue = exactNumber(raw.LastProcessedValue)
	p.MaxElement = exactNumber(raw.MaxElement)

	return nil
}

// integerAboveExactRange reports whether n is an integer literal of magnitude
// 2^53 or more, including one beyond int64.
func integerAboveExactRange(n json.Number) bool {
	if strings.ContainsAny(n.String(), ".eE") {
		return false
	}

	i, err := strconv.ParseInt(n.String(), 10, 64)
	if err != nil {
		return true
	}

	return i >= maxExactInteger || i <= -maxExactInteger
}

// exactNumber turns a [json.Number] into an int64 if it is an integer literal
// that fits, and into a float64 otherwise. Any other value is returned as it is.
func exactNumber(v any) any {
	n, ok := v.(json.Number)
	if !ok {
		return v
	}

	// Invariant 2: an integer position value resumes exactly as it was.
	// guard: neo4j-position-exact-integer tests=^TestParsePosition_|^TestSource_Read_resumeAboveTwoToThe53$
	if !strings.ContainsAny(n.String(), ".eE") {
		if i, err := strconv.ParseInt(n.String(), 10, 64); err == nil {
			return i
		}
	}

	f, err := n.Float64()
	if err != nil {
		return n.String()
	}

	return f
}

// MarshalSDKPosition marshals the underlying [position] into a [opencdc.Position] as JSON bytes.
func (p *Position) MarshalSDKPosition() (opencdc.Position, error) {
	versioned := *p
	versioned.Version = CurrentPositionVersion

	positionBytes, err := json.Marshal(&versioned)
	if err != nil {
		return nil, fmt.Errorf("marshal position: %w", err)
	}

	return opencdc.Position(positionBytes), nil
}

// ParsePosition converts an [opencdc.Position] into a [position].
func ParsePosition(sdkPosition opencdc.Position) (*Position, error) {
	if sdkPosition == nil {
		return nil, ErrNilSDKPosition
	}

	position := new(Position)
	if err := json.Unmarshal(sdkPosition, position); err != nil {
		return nil, fmt.Errorf("unmarshal opencdc.Position into position: %w", err)
	}

	return position, nil
}
