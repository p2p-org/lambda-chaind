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

package standard

import (
	"bytes"
	"context"
	"fmt"
	"testing"

	"github.com/attestantio/go-eth2-client/spec/phase0"
	"github.com/jackc/pgx/v5"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
	"github.com/wealdtech/chaind/services/chaindb"
	mockchaindb "github.com/wealdtech/chaind/services/chaindb/mock"
)

// blockStore is a chain database that keeps blocks and the metadata in memory.
type blockStore struct {
	chaindb.Service
	chaindb.BlocksProvider
	blocks   map[phase0.Root]*chaindb.Block
	metadata []byte
}

func (b *blockStore) SetBlock(_ context.Context, block *chaindb.Block) error {
	stored := *block
	if existing, exists := b.blocks[block.Root]; exists && stored.ExecutionPayload == nil {
		// As per the database, a missing payload does not remove an existing one.
		stored.ExecutionPayload = existing.ExecutionPayload
	}
	b.blocks[block.Root] = &stored

	return nil
}

func (b *blockStore) RemoveExecutionPayload(_ context.Context, root phase0.Root) error {
	b.blocks[root].ExecutionPayload = nil

	return nil
}

func (b *blockStore) BlockByRoot(_ context.Context, root phase0.Root) (*chaindb.Block, error) {
	block, exists := b.blocks[root]
	if !exists {
		return nil, pgx.ErrNoRows
	}
	res := *block

	return &res, nil
}

func (b *blockStore) BlocksByParentRoot(_ context.Context, root phase0.Root) ([]*chaindb.Block, error) {
	res := make([]*chaindb.Block, 0)
	for _, block := range b.blocks {
		if block.ParentRoot == root {
			child := *block
			res = append(res, &child)
		}
	}

	return res, nil
}

func (b *blockStore) IndeterminateBlocks(_ context.Context, _ phase0.Slot, maxSlot phase0.Slot) ([]phase0.Root, error) {
	res := make([]phase0.Root, 0)
	for root, block := range b.blocks {
		if block.Canonical == nil && block.Slot <= maxSlot {
			res = append(res, root)
		}
	}

	return res, nil
}

func (b *blockStore) SetMetadata(_ context.Context, _ string, value []byte) error {
	b.metadata = value

	return nil
}

func (b *blockStore) Metadata(_ context.Context, _ string) ([]byte, error) {
	return b.metadata, nil
}

func (b *blockStore) add(slot phase0.Slot, root byte, parent byte, hash byte, parentHash byte, payload bool) {
	block := &chaindb.Block{
		Slot:                slot,
		Root:                phase0.Root{root},
		ParentRoot:          phase0.Root{parent},
		ExecutionPayloadBid: &chaindb.ExecutionPayloadBid{BlockHash: [32]byte{hash}, ParentBlockHash: [32]byte{parentHash}},
	}
	if payload {
		block.ExecutionPayload = &chaindb.ExecutionPayload{BlockHash: [32]byte{hash}}
	}
	b.blocks[block.Root] = block
}

// TestPayloadOffTheChainRemoved has a block whose payload an orphaned child stored, while its canonical child is
// built on the payload before it.  The withdrawals of that payload are in a later payload as well.
func TestPayloadOffTheChainRemoved(t *testing.T) {
	const (
		genesis byte = 0x01
		first   byte = 0x02
		parent  byte = 0x03
		orphan  byte = 0x04
		child   byte = 0x05
		last    byte = 0x06
	)
	tests := []struct {
		name string
		// checkpoints are the blocks finality is updated to, one after the other.
		checkpoints []byte
	}{
		{name: "InOneUpdate", checkpoints: []byte{last}},
		{name: "ChildInTheNextUpdate", checkpoints: []byte{parent, last}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			store := &blockStore{Service: mockchaindb.New(), blocks: make(map[phase0.Root]*chaindb.Block)}
			store.add(0, genesis, 0x00, 0x11, 0x10, false)
			store.add(1, first, genesis, 0x12, 0x11, true)
			store.add(2, parent, first, 0x13, 0x12, true)
			store.add(3, orphan, parent, 0x14, 0x13, false)
			store.add(4, child, parent, 0x15, 0x12, true)
			store.add(5, last, child, 0x16, 0x15, false)
			// A block before Gloas has a payload and no bid.
			store.blocks[phase0.Root{genesis}].ExecutionPayloadBid = nil
			store.blocks[phase0.Root{genesis}].ExecutionPayload = &chaindb.ExecutionPayload{BlockHash: [32]byte{0x11}}

			s := &Service{log: zerolog.Nop(), chainDB: store, blocksProvider: store, blocksSetter: store}
			for _, checkpoint := range test.checkpoints {
				require.NoError(t, s.updateCanonicalBlocks(ctx, phase0.Root{checkpoint}))
			}

			require.False(t, *store.blocks[phase0.Root{orphan}].Canonical)
			for _, root := range []byte{genesis, first, parent, child, last} {
				require.True(t, *store.blocks[phase0.Root{root}].Canonical)
			}
			require.Nil(t, store.blocks[phase0.Root{parent}].ExecutionPayload)
			for _, root := range []byte{genesis, first, child} {
				require.NotNil(t, store.blocks[phase0.Root{root}].ExecutionPayload, root)
			}
		})
	}
}

// TestMissingCanonicalPayloadLogged has a canonical block without the payload its canonical child builds on.
func TestMissingCanonicalPayloadLogged(t *testing.T) {
	const (
		genesis byte = 0x01
		parent  byte = 0x02
		child   byte = 0x03
	)
	message := "Canonical block is missing its execution payload"
	// TestMain switches logging off.
	level := zerolog.GlobalLevel()
	zerolog.SetGlobalLevel(zerolog.ErrorLevel)
	t.Cleanup(func() { zerolog.SetGlobalLevel(level) })

	tests := []struct {
		name            string
		parentBlockHash byte
		payload         bool
		bid             bool
		logged          bool
	}{
		{name: "Missing", parentBlockHash: 0x12, bid: true, logged: true},
		{name: "Stored", parentBlockHash: 0x12, bid: true, payload: true},
		{name: "Empty", parentBlockHash: 0x11, bid: true},
		{name: "Removed", parentBlockHash: 0x11, bid: true, payload: true},
		{name: "BeforeGloas", parentBlockHash: 0x12},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			store := &blockStore{Service: mockchaindb.New(), blocks: make(map[phase0.Root]*chaindb.Block)}
			store.add(0, genesis, 0x00, 0x11, 0x10, true)
			store.add(1, parent, genesis, 0x12, 0x11, test.payload)
			store.add(2, child, parent, 0x13, test.parentBlockHash, false)
			if !test.bid {
				store.blocks[phase0.Root{parent}].ExecutionPayloadBid = nil
			}

			logs := &bytes.Buffer{}
			s := &Service{log: zerolog.New(logs), chainDB: store, blocksProvider: store, blocksSetter: store}
			require.NoError(t, s.updateCanonicalBlocks(context.Background(), phase0.Root{child}))

			if !test.logged {
				require.NotContains(t, logs.String(), message)

				return
			}
			require.Contains(t, logs.String(), fmt.Sprintf(`"level":"error","slot":1,"root":"%#x","message":"%s"`, phase0.Root{parent}, message))
		})
	}
}
