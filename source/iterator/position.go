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

// Position is an iterator position.
type Position struct {
	Mode PositionMode `json:"mode"`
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
// Neo4j integers are int64, and a position written by any earlier version holds
// the exact digits (json.Marshal writes an int64 in full), so reading them back
// exactly resumes every position correctly. A number with a fraction or an
// exponent is still a float64, a string stays a string.
func (p *Position) UnmarshalJSON(data []byte) error {
	var raw struct {
		Mode               PositionMode `json:"mode"`
		LastProcessedValue any          `json:"lastProcessedValue"`
		MaxElement         any          `json:"maxElement,omitempty"`
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	if err := dec.Decode(&raw); err != nil {
		return err //nolint:wrapcheck // ParsePosition wraps it
	}

	p.Mode = raw.Mode
	p.LastProcessedValue = exactNumber(raw.LastProcessedValue)
	p.MaxElement = exactNumber(raw.MaxElement)

	return nil
}

// exactNumber turns a [json.Number] into an int64 if it is an integer literal
// that fits, and into a float64 otherwise. Any other value is returned as it is.
func exactNumber(v any) any {
	n, ok := v.(json.Number)
	if !ok {
		return v
	}

	// Invariant 2: an integer position value resumes exactly as it was.
	// guard: neo4j-position-exact-integer tests=^TestParsePosition_KeepsExactIntegers$|^TestParsePosition_PositionOfV011$|^TestSource_Read_resumeAboveTwoToThe53$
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
	positionBytes, err := json.Marshal(p)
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
