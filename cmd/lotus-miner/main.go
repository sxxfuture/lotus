package main

import (
	"os"

	lcli "github.com/filecoin-project/lotus/cli"
	"github.com/filecoin-project/lotus/cli/miner"
)

func main() {
	app := miner.App()
	os.Setenv("LOTUS_WDPOST", "true")
	os.Setenv("LOTUS_WNPOST", "true")
	lcli.RunApp(app)
}
