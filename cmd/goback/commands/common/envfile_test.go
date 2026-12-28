package common

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/gobackio/goback/backup/childenv"

	"github.com/stretchr/testify/require"
	"github.com/urfave/cli"
)

func TestAnEnvFileSetsWhatIsUnsetAndKeepsItFromChildPrograms(t *testing.T) {
	path := filepath.Join(t.TempDir(), "goback.env")
	require.NoError(t, os.WriteFile(path, []byte("ENVFILE_TEST_SECRET=from-file\nENVFILE_TEST_SHELL=from-file\n"), 0o600))

	t.Setenv("ENVFILE_TEST_SHELL", "from-shell")
	t.Setenv("ENVFILE_TEST_SECRET", "")
	require.NoError(t, os.Unsetenv("ENVFILE_TEST_SECRET"))

	app := cli.NewApp()
	app.Action = func(c *cli.Context) error { return LoadEnvFile(c, path) }
	require.NoError(t, app.Run([]string{"goback"}))

	require.Equal(t, "from-file", os.Getenv("ENVFILE_TEST_SECRET"))
	require.Equal(t, "from-shell", os.Getenv("ENVFILE_TEST_SHELL"))

	env := childenv.Environ()
	require.Contains(t, env, "ENVFILE_TEST_SHELL=from-shell")
	require.NotContains(t, env, "ENVFILE_TEST_SECRET=from-file")
}
