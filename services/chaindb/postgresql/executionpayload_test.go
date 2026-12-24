// Copyright © 2026 Weald Technology Trading.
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

package postgresql_test

import (
	"context"
	"math/big"
	"testing"

	"github.com/attestantio/go-eth2-client/spec/phase0"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"github.com/wealdtech/chaind/services/chaindb"
)

func TestScratchRemoveExecutionPayload(t *testing.T) {
	ctx := context.Background()
	s, conn := scratchDB(t)

	ctx, _, err := s.BeginTx(ctx)
	require.NoError(t, err)

	removed, kept := phase0.Root{0x01}, phase0.Root{0x02}
	for slot, root := range []phase0.Root{removed, kept} {
		require.NoError(t, s.SetBlock(ctx, &chaindb.Block{
			Slot:                phase0.Slot(slot),
			Root:                root,
			Graffiti:            make([]byte, 32),
			ETH1BlockHash:       make([]byte, 32),
			ExecutionPayloadBid: &chaindb.ExecutionPayloadBid{BlockHash: [32]byte{0x01}},
			ExecutionPayload: &chaindb.ExecutionPayload{
				BlockHash:     [32]byte{0x01},
				BaseFeePerGas: big.NewInt(1),
				Withdrawals: []*chaindb.Withdrawal{
					{InclusionBlockRoot: root, InclusionSlot: phase0.Slot(slot), Index: 7, ValidatorIndex: 8, Amount: 9},
				},
			},
		}))
		require.NoError(t, s.SetBlobSidecars(ctx, []*chaindb.BlobSidecar{{InclusionBlockRoot: root, InclusionSlot: phase0.Slot(slot)}}))
	}

	require.NoError(t, s.RemoveExecutionPayload(ctx, removed))
	require.NoError(t, s.CommitTx(ctx))
	ctx = context.Background()

	block, err := s.BlockByRoot(ctx, removed)
	require.NoError(t, err)
	require.Nil(t, block.ExecutionPayload)
	require.NotNil(t, block.ExecutionPayloadBid)
	block, err = s.BlockByRoot(ctx, kept)
	require.NoError(t, err)
	require.NotNil(t, block.ExecutionPayload)

	for _, table := range []string{"t_block_withdrawals", "t_blob_sidecars"} {
		rows, err := conn.Query(ctx, "SELECT f_block_root FROM "+table)
		require.NoError(t, err)
		roots, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
		require.NoError(t, err)
		require.Equal(t, [][]byte{kept[:]}, roots, table)
	}
}
