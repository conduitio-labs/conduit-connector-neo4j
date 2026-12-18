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

package source

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/brianvoe/gofakeit"
	"github.com/conduitio-labs/conduit-connector-neo4j/config"
	"github.com/conduitio-labs/conduit-connector-neo4j/source/iterator"
	"github.com/conduitio/conduit-commons/opencdc"
	sdk "github.com/conduitio/conduit-connector-sdk"
	"github.com/matryer/is"
	"github.com/neo4j/neo4j-go-driver/v5/neo4j"
)

const (
	// some Cypher queries that are used within the integration tests.
	testCreateNodeQueryTemplate = "CREATE (obj:%s {id: $id, name: $name}) RETURN obj.id as id, obj.name as name"
	// testURI is a connection URI pointed to a local Neo4j instance.
	testURI = "bolt://localhost:7687"
	// testLabelPrefix is a label prefix
	// that is used for integration tests to construct label names.
	testLabelPrefix      = "test_label"
	testOrderingProperty = "id"
	testDatabase         = "neo4j"
	testBatchSize        = "1000"
	testSnapshot         = "true"
	// test credentials that are used in a Neo4j Docker container.
	testUsername = "neo4j"
	testPassword = "supersecret"
)

// testAuthToken is a [neo4j.AuthToken] that is used within the integration tests for authentication.
var testAuthToken = neo4j.BasicAuth(testUsername, testPassword, "")

func TestSource_Read_successSnapshotNode(t *testing.T) {
	is := is.New(t)

	// prepare a config, configure and open a new source
	sourceConfig := prepareConfig(t)

	source := NewSource()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := source.Configure(ctx, sourceConfig)
	is.NoErr(err)

	testNode := createTestElement(ctx, t, 1, sourceConfig)

	rawTestNode, err := json.Marshal(testNode)
	is.NoErr(err)

	err = source.Open(ctx, nil)
	is.NoErr(err)

	record, err := source.Read(ctx)
	is.NoErr(err)
	is.Equal(record.Operation, opencdc.OperationSnapshot)
	is.Equal(record.Payload.After, opencdc.RawData(rawTestNode))
}

func TestSource_Read_successResumeSnapshotNode(t *testing.T) {
	is := is.New(t)

	// prepare a config, configure and open a new source
	sourceConfig := prepareConfig(t)

	source := NewSource()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := source.Configure(ctx, sourceConfig)
	is.NoErr(err)

	firstTestNode := createTestElement(ctx, t, 1, sourceConfig)
	secondTestNode := createTestElement(ctx, t, 2, sourceConfig)

	rawFirstTestNode, err := json.Marshal(firstTestNode)
	is.NoErr(err)

	rawSecondTestNode, err := json.Marshal(secondTestNode)
	is.NoErr(err)

	err = source.Open(ctx, nil)
	is.NoErr(err)

	firstRecord, err := source.Read(ctx)
	is.NoErr(err)
	is.Equal(firstRecord.Operation, opencdc.OperationSnapshot)
	is.Equal(firstRecord.Payload.After, opencdc.RawData(rawFirstTestNode))

	is.NoErr(source.Teardown(ctx))

	is.NoErr(source.Open(ctx, firstRecord.Position))

	secondRecord, err := source.Read(ctx)
	is.NoErr(err)
	is.Equal(secondRecord.Operation, opencdc.OperationSnapshot)
	is.Equal(secondRecord.Payload.After, opencdc.RawData(rawSecondTestNode))

	_, err = source.Read(ctx)
	is.Equal(err, sdk.ErrBackoffRetry)
}

func TestSource_Read_successSnapshotPollingNode(t *testing.T) {
	is := is.New(t)

	// prepare a config, configure and open a new source
	sourceConfig := prepareConfig(t)

	source := NewSource()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	err := source.Configure(ctx, sourceConfig)
	is.NoErr(err)

	testNode := createTestElement(ctx, t, 1, sourceConfig)
	rawTestNode, err := json.Marshal(testNode)
	is.NoErr(err)

	err = source.Open(ctx, nil)
	is.NoErr(err)

	record, err := source.Read(ctx)
	is.NoErr(err)
	is.Equal(record.Operation, opencdc.OperationSnapshot)
	is.Equal(record.Payload.After, opencdc.RawData(rawTestNode))

	testNode = createTestElement(ctx, t, 2, sourceConfig)
	rawTestNode, err = json.Marshal(testNode)
	is.NoErr(err)

	record, err = source.Read(ctx)
	is.NoErr(err)
	is.Equal(record.Operation, opencdc.OperationCreate)
	is.Equal(record.Payload.After, opencdc.RawData(rawTestNode))
}

// prepareConfig prepares a config with the required fields.
func prepareConfig(t *testing.T) map[string]string {
	t.Helper()

	return map[string]string{
		ConfigUri:              testURI,
		ConfigEntityType:       string(config.EntityTypeNode),
		ConfigEntityLabels:     fmt.Sprintf("%s_%d", testLabelPrefix, time.Now().UnixNano()),
		ConfigDatabase:         testDatabase,
		ConfigAuthUsername:     testUsername,
		ConfigAuthPassword:     testPassword,
		ConfigOrderingProperty: testOrderingProperty,
		ConfigBatchSize:        testBatchSize,
		ConfigSnapshot:         testSnapshot,
	}
}

// createTestElement creates a test element in Neo4j.
func createTestElement(ctx context.Context, t *testing.T, id float64, cfg map[string]string) map[string]any {
	t.Helper()

	is := is.New(t)

	neo4jDriver, err := neo4j.NewDriverWithContext(cfg[ConfigUri], testAuthToken)
	is.NoErr(err)
	t.Cleanup(func() {
		is.NoErr(neo4jDriver.Close(context.Background()))
	})

	session := neo4jDriver.NewSession(ctx, neo4j.SessionConfig{
		DatabaseName: cfg[ConfigDatabase],
	})

	output, err := neo4j.ExecuteWrite(ctx, session, func(tx neo4j.ManagedTransaction) (map[string]any, error) {
		cypherQuery := fmt.Sprintf(testCreateNodeQueryTemplate, cfg[ConfigEntityLabels])
		result, txErr := tx.Run(ctx, cypherQuery, map[string]any{"id": id, "name": gofakeit.Name()})
		if txErr != nil {
			return nil, fmt.Errorf("run tx: %w", txErr)
		}

		record, txErr := result.Single(ctx)
		if txErr != nil {
			return nil, fmt.Errorf("get single record: %w", txErr)
		}

		output := make(map[string]any, len(record.Keys))
		for _, key := range record.Keys {
			// skip the check because we know that the key exists
			// as we iterate over all existing keys
			output[key], _ = record.Get(key)
		}

		return output, nil
	})
	is.NoErr(err)
	is.NoErr(session.Close(ctx))

	return output
}

// TestSource_Read_resumeAboveTwoToThe53 resumes a snapshot after every record,
// with ordering values above 2^53 that sit next to each other. The position used
// to be read back into a float64, which rounds such a value: a row was skipped
// when the rounded value came out above the last processed one (...995 became
// ...996, and the row ...996 was never read), and a row was repeated when it
// came out below (...993 became ...992, and ...993 was read again).
func TestSource_Read_resumeAboveTwoToThe53(t *testing.T) {
	is := is.New(t)

	sourceConfig := prepareConfig(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ids := []int64{
		9007199254740993, 9007199254740995, 9007199254740996,
		9007199254740997, 9007199254740999, 9007199254741001,
	}

	driver, err := neo4j.NewDriverWithContext(sourceConfig[ConfigUri], testAuthToken)
	is.NoErr(err)
	t.Cleanup(func() { is.NoErr(driver.Close(context.Background())) })
	for _, id := range ids {
		_, err := neo4j.ExecuteQuery(ctx, driver,
			fmt.Sprintf("CREATE (:%s {id: $id, name: $name})", sourceConfig[ConfigEntityLabels]),
			map[string]any{"id": id, "name": gofakeit.Name()}, neo4j.EagerResultTransformer,
			neo4j.ExecuteQueryWithDatabase(sourceConfig[ConfigDatabase]))
		is.NoErr(err)
	}

	var (
		got      []int64
		position opencdc.Position
	)
	for {
		source := NewSource()
		is.NoErr(source.Configure(ctx, sourceConfig))
		is.NoErr(source.Open(ctx, position))

		record, err := source.Read(ctx)
		if errors.Is(err, sdk.ErrBackoffRetry) {
			is.NoErr(source.Teardown(ctx))

			break
		}
		is.NoErr(err)

		var payload map[string]any
		dec := json.NewDecoder(bytes.NewReader(record.Payload.After.Bytes()))
		dec.UseNumber()
		is.NoErr(dec.Decode(&payload))
		number, ok := payload["id"].(json.Number)
		is.True(ok)
		id, err := number.Int64()
		is.NoErr(err)

		got = append(got, id)
		position = record.Position
		is.NoErr(source.Teardown(ctx))
		is.True(len(got) <= len(ids)+2) // a repeated row would loop here
	}

	is.Equal(got, ids) // every row once, in order
}

// TestSource_Open_refusesPositionWithLostPrecision: a position written by v0.1.1
// or earlier (no version) with an integer of 2^53 or more may hold a value that a
// resume rounded and wrote back, so Open refuses it and names the remedy. A
// version-less position below 2^53 is exact: it is accepted, and the positions
// written from it carry the version.
func TestSource_Open_refusesPositionWithLostPrecision(t *testing.T) {
	is := is.New(t)

	sourceConfig := prepareConfig(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	createTestElement(ctx, t, 1, sourceConfig)
	createTestElement(ctx, t, 2, sourceConfig)

	for _, position := range []string{
		`{"mode":"snapshot","lastProcessedValue":9007199254740995,"maxElement":2}`, // the last value above 2^53
		`{"mode":"snapshot","lastProcessedValue":1,"maxElement":9007199254740999}`, // the bound above 2^53
		`{"mode":"snapshot","lastProcessedValue":9007199254740992,"maxElement":2}`, // exactly 2^53
	} {
		source := NewSource()
		is.NoErr(source.Configure(ctx, sourceConfig))

		err := source.Open(ctx, opencdc.Position(position))
		is.True(errors.Is(err, iterator.ErrPositionPrecisionLost)) // each position in the table
		is.True(strings.Contains(err.Error(), "reset the position"))
		is.NoErr(source.Teardown(ctx))
	}

	// Below 2^53: accepted, resumed after the last processed row, and written again with the version.
	source := NewSource()
	is.NoErr(source.Configure(ctx, sourceConfig))
	is.NoErr(source.Open(ctx, opencdc.Position(`{"mode":"snapshot","lastProcessedValue":1,"maxElement":2}`)))
	record, err := source.Read(ctx)
	is.NoErr(err)
	is.True(strings.Contains(string(record.Position), `"version":1`))
	is.NoErr(source.Teardown(ctx))
}
