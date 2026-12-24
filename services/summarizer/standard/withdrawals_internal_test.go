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

	"github.com/attestantio/go-eth2-client/spec/phase0"
	"github.com/stretchr/testify/require"
	"github.com/wealdtech/chaind/services/chaindb"
	mockchaintime "github.com/wealdtech/chaind/services/chaintime/mock"
)

type withdrawalsProvider []*chaindb.Withdrawal

func (w withdrawalsProvider) Withdrawals(_ context.Context, _ *chaindb.WithdrawalFilter) ([]*chaindb.Withdrawal, error) {
	return w, nil
}

func TestWithdrawalStatsLeaveOutBuilders(t *testing.T) {
	s := &Service{
		chainTime: mockchaintime.New(),
		withdrawalsProvider: withdrawalsProvider{
			{ValidatorIndex: 4, Amount: 10},
			{ValidatorIndex: phase0.ValidatorIndex(4 | 1<<40), Amount: 5},
		},
	}
	summary := &chaindb.EpochSummary{}

	require.NoError(t, s.withdrawalStatsForEpoch(context.Background(), 1, summary))

	require.Equal(t, phase0.Gwei(10), summary.Withdrawals)
}
