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
	"fmt"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
	"github.com/wealdtech/chaind/services/chaindb/postgresql"
)

// scratchDB creates an empty database next to that of CHAINDB_URL, with the current schema, and drops it after the test.
func scratchDB(t *testing.T) (*postgresql.Service, *pgx.Conn) {
	t.Helper()
	ctx := context.Background()

	target, err := url.Parse(os.Getenv("CHAINDB_URL"))
	require.NoError(t, err)
	if target.Scheme == "" {
		t.Skip("needs CHAINDB_URL as a URL")
	}
	admin, err := pgx.Connect(ctx, target.String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = admin.Close(ctx) })

	name := fmt.Sprintf("chaind_test_%d", time.Now().UnixNano())
	_, err = admin.Exec(ctx, "CREATE DATABASE "+name)
	require.NoError(t, err)
	t.Cleanup(func() {
		_, err := admin.Exec(ctx, "DROP DATABASE "+name+" WITH (FORCE)")
		require.NoError(t, err)
	})
	target.Path = "/" + name

	s, err := postgresql.New(ctx,
		postgresql.WithLogLevel(zerolog.Disabled),
		postgresql.WithConnectionURL(target.String()),
	)
	require.NoError(t, err)
	_, err = s.Upgrade(ctx)
	require.NoError(t, err)

	conn, err := pgx.Connect(ctx, target.String())
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close(ctx) })

	return s, conn
}
