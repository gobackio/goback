package common

import (
	"fmt"
	"os"

	"github.com/gobackio/goback/backup/childenv"

	"github.com/joho/godotenv"
	"github.com/urfave/cli"
)

// LoadEnvFile sets the variables of the env file at path that the
// environment lacks, keeping them from the programs goback runs, and gives
// the global flags read from them their values, since those flags took
// theirs from the environment before the file was read. An empty path
// reads nothing.
func LoadEnvFile(c *cli.Context, path string) error {
	if path == "" {
		return nil
	}

	unset := map[string]string{}
	for _, f := range c.App.Flags {
		var name, env string
		switch f := f.(type) {
		case cli.StringFlag:
			name, env = f.Name, f.EnvVar
		case cli.BoolFlag:
			name, env = f.Name, f.EnvVar
		}

		if env != "" && !c.GlobalIsSet(name) {
			unset[name] = env
		}
	}

	vars, err := godotenv.Read(path)
	if err != nil {
		return fmt.Errorf("reading the env file: %w", err)
	}

	var loaded []string

	for name, value := range vars {
		if _, ok := os.LookupEnv(name); ok {
			continue
		}

		if err := os.Setenv(name, value); err != nil {
			return fmt.Errorf("%s from the env file: %w", name, err)
		}

		loaded = append(loaded, name)
	}

	childenv.Withhold(loaded...)

	for name, env := range unset {
		if v, ok := os.LookupEnv(env); ok {
			if err := c.GlobalSet(name, v); err != nil {
				return fmt.Errorf("%s from the env file: %w", env, err)
			}
		}
	}

	return nil
}
