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
	"context"
	"testing"

	"github.com/OffchainLabs/go-bitfield"
	"github.com/attestantio/go-eth2-client/api"
	"github.com/attestantio/go-eth2-client/spec"
	"github.com/attestantio/go-eth2-client/spec/altair"
	"github.com/attestantio/go-eth2-client/spec/gloas"
	"github.com/attestantio/go-eth2-client/spec/phase0"
	"github.com/holiman/uint256"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"github.com/wealdtech/chaind/services/chaindb"
	mockchaindb "github.com/wealdtech/chaind/services/chaindb/mock"
	mockchaintime "github.com/wealdtech/chaind/services/chaintime/mock"
)

// blockStore is a chain database that keeps blocks in memory.
type blockStore struct {
	chaindb.Service
	chaindb.BlocksProvider
	blocks map[phase0.Root]*chaindb.Block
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

// envelopeClient is a consensus client that provides an envelope for any block.
type envelopeClient struct {
	requested []string
}

func (*envelopeClient) Name() string    { return "envelope" }
func (*envelopeClient) Address() string { return "envelope" }
func (*envelopeClient) IsActive() bool  { return true }
func (*envelopeClient) IsSynced() bool  { return true }

func (c *envelopeClient) SignedExecutionPayloadEnvelope(_ context.Context,
	opts *api.SignedExecutionPayloadEnvelopeOpts,
) (
	*api.Response[*spec.VersionedSignedExecutionPayloadEnvelope],
	error,
) {
	c.requested = append(c.requested, opts.Block)

	return &api.Response[*spec.VersionedSignedExecutionPayloadEnvelope]{
		Data: &spec.VersionedSignedExecutionPayloadEnvelope{
			Version: spec.DataVersionGloas,
			Gloas: &gloas.SignedExecutionPayloadEnvelope{
				Message: &gloas.ExecutionPayloadEnvelope{
					Payload: &gloas.ExecutionPayload{
						BlockHash:     phase0.Hash32{0x01},
						BaseFeePerGas: uint256.NewInt(1),
					},
				},
			},
		},
	}, nil
}

func gloasBlock(slot phase0.Slot, parentRoot phase0.Root, blockHash byte, parentBlockHash byte) *spec.VersionedSignedBeaconBlock {
	return &spec.VersionedSignedBeaconBlock{
		Version: spec.DataVersionGloas,
		Gloas: &gloas.SignedBeaconBlock{
			Message: &gloas.BeaconBlock{
				Slot:       slot,
				ParentRoot: parentRoot,
				Body: &gloas.BeaconBlockBody{
					ETH1Data:      &phase0.ETH1Data{BlockHash: make([]byte, 32)},
					SyncAggregate: &altair.SyncAggregate{SyncCommitteeBits: bitfield.NewBitvector512()},
					SignedExecutionPayloadBid: &gloas.SignedExecutionPayloadBid{
						Message: &gloas.ExecutionPayloadBid{
							BlockHash:       phase0.Hash32{blockHash},
							ParentBlockHash: phase0.Hash32{parentBlockHash},
						},
					},
					ParentExecutionRequests: &gloas.ExecutionRequests{},
				},
			},
		},
	}
}

func gloasService(client *envelopeClient) (*Service, *blockStore) {
	db := mockchaindb.New()
	store := &blockStore{Service: db, blocks: make(map[phase0.Root]*chaindb.Block)}

	return &Service{
		eth2Client:                  client,
		chainDB:                     store,
		blocksSetter:                store,
		attesterSlashingsSetter:     db.(chaindb.AttesterSlashingsSetter),
		proposerSlashingsSetter:     db.(chaindb.ProposerSlashingsSetter),
		syncAggregateSetter:         db.(chaindb.SyncAggregateSetter),
		depositsSetter:              db.(chaindb.DepositsSetter),
		voluntaryExitsSetter:        db.(chaindb.VoluntaryExitsSetter),
		syncCommitteesProvider:      db.(chaindb.SyncCommitteesProvider),
		depositRequestsSetter:       db.(chaindb.DepositRequestsSetter),
		withdrawalRequestsSetter:    db.(chaindb.WithdrawalRequestsSetter),
		consolidationRequestsSetter: db.(chaindb.ConsolidationRequestsSetter),
		chainTime:                   mockchaintime.New(),
		syncCommittees:              make(map[uint64]*chaindb.SyncCommittee),
	}, store
}

func TestGloasExecutionPayloadStored(t *testing.T) {
	const blockHash = 0x01
	tests := []struct {
		name            string
		parentBlockHash byte
		childFirst      bool
		stored          bool
	}{
		{
			name:            "BlockThenChild",
			parentBlockHash: blockHash,
			stored:          true,
		},
		{
			name:            "ChildThenBlock",
			parentBlockHash: blockHash,
			childFirst:      true,
			stored:          true,
		},
		{
			name:            "EmptyBlockThenChild",
			parentBlockHash: 0x09,
		},
		{
			name:            "EmptyChildThenBlock",
			parentBlockHash: 0x09,
			childFirst:      true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			client := &envelopeClient{}
			s, store := gloasService(client)

			block := gloasBlock(100, phase0.Root{0xff}, blockHash, 0x00)
			root, err := block.Root()
			require.NoError(t, err)
			child := gloasBlock(101, root, 0x02, test.parentBlockHash)

			blocks := []*spec.VersionedSignedBeaconBlock{block, child}
			if test.childFirst {
				blocks = []*spec.VersionedSignedBeaconBlock{child, block}
			}
			for _, b := range blocks {
				require.NoError(t, s.OnBlock(ctx, b))
			}

			if !test.stored {
				require.Nil(t, store.blocks[root].ExecutionPayload)
				require.Empty(t, client.requested)

				return
			}
			require.NotNil(t, store.blocks[root].ExecutionPayload)
			require.Equal(t, []string{root.String()}, client.requested)
		})
	}
}
