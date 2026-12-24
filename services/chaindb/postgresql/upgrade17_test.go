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
	"testing"

	"github.com/attestantio/go-eth2-client/spec/phase0"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
	"github.com/wealdtech/chaind/services/chaindb"
)

func bidColumns(t *testing.T, conn *pgx.Conn) map[string]string {
	t.Helper()

	rows, err := conn.Query(context.Background(), `
SELECT column_name, data_type || ' ' || is_nullable
FROM information_schema.columns
WHERE table_name = 't_block_execution_payload_bids'`)
	require.NoError(t, err)
	columns := make(map[string]string)
	var name, kind string
	_, err = pgx.ForEachRow(rows, []any{&name, &kind}, func() error {
		columns[name] = kind

		return nil
	})
	require.NoError(t, err)

	return columns
}

// TestScratchUpgradeFrom16 ensures that the upgrade gives the same bids table as a new database, and keeps the blocks.
func TestScratchUpgradeFrom16(t *testing.T) {
	ctx := context.Background()
	s, conn := scratchDB(t)
	created := bidColumns(t, conn)
	require.Len(t, created, 8)

	txCtx, _, err := s.BeginTx(ctx)
	require.NoError(t, err)
	root := phase0.Root{0x01}
	require.NoError(t, s.SetBlock(txCtx, &chaindb.Block{
		Slot: 1, Root: root, Graffiti: make([]byte, 32), ETH1BlockHash: make([]byte, 32),
	}))
	require.NoError(t, s.CommitTx(txCtx))
	_, err = conn.Exec(ctx, "DROP TABLE t_block_execution_payload_bids")
	require.NoError(t, err)
	_, err = conn.Exec(ctx, `UPDATE t_metadata SET f_value = '{"version":16}' WHERE f_key = 'schema'`)
	require.NoError(t, err)

	refetch, err := s.Upgrade(ctx)
	require.NoError(t, err)
	require.False(t, refetch)

	require.Equal(t, created, bidColumns(t, conn))
	var version int
	require.NoError(t, conn.QueryRow(ctx, "SELECT (f_value->>'version')::INT FROM t_metadata WHERE f_key = 'schema'").Scan(&version))
	require.Equal(t, 17, version)
	block, err := s.BlockByRoot(ctx, root)
	require.NoError(t, err)
	require.Equal(t, phase0.Slot(1), block.Slot)
}
