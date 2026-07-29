package unit

import (
	"context"
	"encoding/json"
	"testing"

	"dag-scheduler/internal/xcom"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestXCom_UpstreamToDownstream(t *testing.T) {
	x := xcom.NewMemoryXCom(nil)
	ctx := context.Background()

	val, _ := json.Marshal("hello from upstream")
	err := x.Push(ctx, xcom.XComEntry{
		DagID:  "dag1",
		RunID:  "run1",
		TaskID: "task_a",
		Key:    "result",
		Value:  val,
	})
	require.NoError(t, err)

	got, err := x.Pull(ctx, "dag1", "run1", "task_a", "result")
	require.NoError(t, err)

	var s string
	require.NoError(t, json.Unmarshal(got, &s))
	assert.Equal(t, "hello from upstream", s)
}

func TestXCom_SizeLimit(t *testing.T) {
	x := xcom.NewMemoryXCom(nil)
	ctx := context.Background()

	bigVal := make([]byte, xcom.MaxXComValueBytes+1)
	err := x.Push(ctx, xcom.XComEntry{
		DagID:  "dag1",
		RunID:  "run1",
		TaskID: "task_a",
		Key:    "big",
		Value:  bigVal,
	})
	assert.ErrorIs(t, err, xcom.ErrValueTooLarge)
}
