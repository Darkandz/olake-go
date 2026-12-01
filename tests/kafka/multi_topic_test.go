package kafka

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/integration"
	"github.com/datazip-inc/olake/tests/testutils/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// multiTopicPartitions is how many partitions each topic of the multi-topic suite has. With
// threads_equal_total_partitions (set in the source template) every partition gets its own reader,
// so a sync runs one reader per partition, each with a writer per topic.
var multiTopicPartitions = []int32{2, 3, 2}

// multiTopicSyncs is how many syncs the suite runs back to back, each resuming the one before.
const multiTopicSyncs = 4

// TestKafka2PCMultiTopicReaders syncs several multi-partition topics with one reader per partition, so
// at the end of every sync several readers commit to the same table, each with the offsets of its
// own partitions, and every reader closes its writers concurrently. Every sync is preceded by new
// messages on every partition, so every reader has something to commit to its table.
//
// After each sync, every table's olake_2pc must hold the next offset of every partition of its topic,
// equal to the offset the broker has committed for the consumer group, and the table must hold every
// message exactly once. A commit that overwrote another reader's offsets with older ones (Iceberg
// retrying a property update computed from stale metadata, say) leaves the destination behind the
// broker, and the next sync fails with the non-retryable "run clear destination" error.
func TestKafka2PCMultiTopicReaders(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	cfg := kafkaJSONBaseConfig(t)

	topics := make([]string, len(multiTopicPartitions))
	for i := range multiTopicPartitions {
		topics[i] = testutils.Combine(cfg.GetTableName(), "mt", fmt.Sprint(i))
	}
	consumerGroup := suiteConsumerGroup(t, cfg.TestConfig)

	client, err := kgo.NewClient(kgo.SeedBrokers(kafkaJSONIntegrationBroker), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	require.NoError(t, err, "failed to create the kafka client")
	defer client.Close()
	admin := kadm.NewClient(client)

	// fresh topics, no committed offsets left from an earlier run, fresh tables
	for i, topic := range topics {
		deleteKafkaTopic(ctx, t, client, topic)
		res, err := admin.CreateTopics(ctx, multiTopicPartitions[i], 1, nil, topic)
		require.NoError(t, err, "failed to create topic %s", topic)
		require.NoError(t, res.Error(), "failed to create topic %s", topic)
	}
	_, _ = admin.DeleteGroups(ctx, consumerGroup)
	require.NoError(t, cfg.IsolateDestinationDB(), "failed to isolate the destination database in the catalog")
	require.NoError(t, cfg.Catalog().Edit(func(doc map[string]interface{}) error {
		return selectTopics(doc, cfg.Namespace, cfg.GetTableName(), topics)
	}), "failed to select the topics in the catalog")
	for _, topic := range topics {
		testutils.DropIcebergTable(t, topic, cfg.DestinationDB)
	}
	defer func() {
		if testutils.KeepTestData() {
			return
		}
		for _, topic := range topics {
			testutils.DropIcebergTable(t, topic, cfg.DestinationDB)
			deleteKafkaTopic(context.WithoutCancel(ctx), t, client, topic)
		}
	}()

	// produced[topic][partition] is how many messages that partition holds, its next offset
	produced := make(map[string]map[int32]int64, len(topics))
	// snapshots[topic] is how many commits its table holds
	snapshots := make(map[string]int64, len(topics))
	for _, topic := range topics {
		produced[topic] = map[int32]int64{}
	}
	for run := 1; run <= multiTopicSyncs; run++ {
		t.Run(fmt.Sprintf("sync %d", run), func(t *testing.T) {
			for i, topic := range topics {
				for partition := range multiTopicPartitions[i] {
					// a different count per partition and per sync, so offsets differ between partitions
					for range run + int(partition) {
						n := produced[topic][partition]
						value := fmt.Sprintf(`{"int_value": %d, "float_value": 1.5, "boolean": true, "timestamp_value": "2026-03-22T14:30:00Z", "timestamp_micro_value": "2026-03-22T14:30:00.573605Z", "string_value": "p%d-%d", "col_excluded": 1}`, n, partition, n)
						writeMessagesWithRetry(ctx, t, client, &kgo.Record{Topic: topic, Partition: partition, Key: []byte(fmt.Sprintf(`{"key":"p%d-%d"}`, partition, n)), Value: []byte(value)})
						produced[topic][partition] = n + 1
					}
				}
			}

			require.NoError(t, testutils.RunSync(ctx, t, cfg.TestConfig, cfg.IcebergDestinationFile(), run > 1), "sync %d failed", run)

			brokerOffsets, err := admin.FetchOffsets(ctx, consumerGroup)
			require.NoError(t, err, "failed to fetch the committed offsets of %s", consumerGroup)
			require.NoError(t, brokerOffsets.Error(), "failed to fetch the committed offsets of %s", consumerGroup)
			for i, topic := range topics {
				destinationOffsets := olake2PCOffsets(ctx, t, cfg, topic)
				for partition := range multiTopicPartitions[i] {
					key := fmt.Sprintf("partition_%d", partition)
					committed, ok := brokerOffsets.Lookup(topic, partition)
					require.Truef(t, ok, "the broker has no committed offset for %s:%d", topic, partition)
					require.Equalf(t, produced[topic][partition], committed.At,
						"the broker's committed offset of %s:%d is not the partition's end", topic, partition)
					require.Containsf(t, destinationOffsets, key, "olake_2pc of %s has no offset for partition %d: %v", topic, partition, destinationOffsets)
					require.Equalf(t, committed.At, destinationOffsets[key],
						"olake_2pc of %s holds another offset for partition %d than the broker committed", topic, partition)
				}
				requireEveryMessageOnce(ctx, t, cfg, topic, total(produced[topic]))

				// the case under test: several readers committed to this table in this sync
				commits := snapshotCount(ctx, t, cfg, topic)
				require.Greaterf(t, commits-snapshots[topic], int64(1),
					"only %d commit(s) to %s in this sync: its partitions' readers did not commit to it separately", commits-snapshots[topic], topic)
				t.Logf("%s: %d commits in this sync, olake_2pc offsets %v", topic, commits-snapshots[topic], destinationOffsets)
				snapshots[topic] = commits
			}
		})
	}
}

// selectTopics replaces the catalog's streams with one per topic, each a copy of the template
// stream, and selects them all.
func selectTopics(doc map[string]interface{}, namespace, templateStream string, topics []string) error {
	stream := testutils.AvailableStreamEntry(doc, namespace, templateStream)
	selected := testutils.SelectedStreamEntry(doc, namespace, templateStream)
	if stream == nil || selected == nil {
		return fmt.Errorf("template stream %s not found in the catalog", templateStream)
	}
	streams := make([]interface{}, 0, len(topics))
	selectedStreams := make([]interface{}, 0, len(topics))
	for _, topic := range topics {
		topicStream := maps.Clone(stream)
		topicStream["name"] = topic
		topicStream["destination_table"] = topic
		streams = append(streams, map[string]interface{}{"stream": topicStream})

		topicSelected := maps.Clone(selected)
		topicSelected["stream_name"] = topic
		selectedStreams = append(selectedStreams, topicSelected)
	}
	doc["streams"] = streams
	doc["selected_streams"] = map[string]interface{}{namespace: selectedStreams}
	return nil
}

// olake2PCOffsets reads the partition offsets in a table's olake_2pc: the state of every reader that
// committed to it, merged, as partition_<n> -> next offset to consume.
func olake2PCOffsets(ctx context.Context, t *testing.T, cfg *integration.TestHandler, table string) map[string]int64 {
	t.Helper()
	spark, err := testutils.SparkSession(ctx, t)
	require.NoError(t, err, "failed to connect to Spark Connect server")
	fullTableName := fmt.Sprintf("%s.%s.%s", testutils.IcebergCatalog, cfg.DestinationDB, table)
	require.NoError(t, testutils.RefreshTable(ctx, spark, fullTableName), "failed to refresh %s", fullTableName)
	properties, err := testutils.IcebergTableProperties(ctx, spark, fullTableName)
	require.NoError(t, err, "failed to read the properties of %s", fullTableName)

	var doc struct {
		State string `json:"state"`
	}
	require.NoError(t, json.Unmarshal([]byte(properties["olake_2pc"]), &doc), "olake_2pc of %s is not JSON: %q", table, properties["olake_2pc"])
	var state map[string]any
	require.NoError(t, json.Unmarshal([]byte(doc.State), &state), "the state in olake_2pc of %s is not JSON: %q", table, doc.State)
	offsets := map[string]int64{}
	for key, value := range state {
		if offset, ok := value.(float64); ok {
			offsets[key] = int64(offset)
		}
	}
	return offsets
}

// requireEveryMessageOnce checks that the table holds exactly want rows, none of them twice.
func requireEveryMessageOnce(ctx context.Context, t *testing.T, cfg *integration.TestHandler, table string, want int64) {
	t.Helper()
	spark, err := testutils.SparkSession(ctx, t)
	require.NoError(t, err, "failed to connect to Spark Connect server")
	fullTableName := fmt.Sprintf("%s.%s.%s", testutils.IcebergCatalog, cfg.DestinationDB, table)
	require.NoError(t, testutils.RefreshTable(ctx, spark, fullTableName), "failed to refresh %s", fullTableName)
	df, err := spark.Sql(ctx, fmt.Sprintf("SELECT count(*) AS total, count(DISTINCT _olake_id) AS distinct_ids FROM %s", fullTableName))
	require.NoError(t, err, "failed to count the rows of %s", fullTableName)
	rows, err := df.Collect(ctx)
	require.NoError(t, err, "failed to count the rows of %s", fullTableName)
	require.Len(t, rows, 1, "a count returns one row")
	require.Equal(t, want, rows[0].Value("total"), "%s does not hold every message", table)
	require.Equal(t, want, rows[0].Value("distinct_ids"), "%s holds a message more than once", table)
}

// snapshotCount is how many snapshots, one per commit that wrote data, the table holds.
func snapshotCount(ctx context.Context, t *testing.T, cfg *integration.TestHandler, table string) int64 {
	t.Helper()
	spark, err := testutils.SparkSession(ctx, t)
	require.NoError(t, err, "failed to connect to Spark Connect server")
	fullTableName := fmt.Sprintf("%s.%s.%s", testutils.IcebergCatalog, cfg.DestinationDB, table)
	df, err := spark.Sql(ctx, fmt.Sprintf("SELECT count(*) AS commits FROM %s.snapshots", fullTableName))
	require.NoError(t, err, "failed to count the snapshots of %s", fullTableName)
	rows, err := df.Collect(ctx)
	require.NoError(t, err, "failed to count the snapshots of %s", fullTableName)
	require.Len(t, rows, 1, "a count returns one row")
	commits, ok := rows[0].Value("commits").(int64)
	require.Truef(t, ok, "count(*) is not int64: %T", rows[0].Value("commits"))
	return commits
}

func total(counts map[int32]int64) int64 {
	var sum int64
	for _, n := range counts {
		sum += n
	}
	return sum
}
