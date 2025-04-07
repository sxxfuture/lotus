package main

import (
	lcli "github.com/filecoin-project/lotus/cli"
	"github.com/filecoin-project/lotus/cli/miner"
	"os"
)

func main() {
	app := miner.App()
	os.Setenv("LOTUS_WDPOST", "true")
	os.Setenv("LOTUS_WNPOST", "true")
	lcli.RunApp(app)
}
