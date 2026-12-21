package main

import (
	"log"
	"os"

	"github.com/denisaditya0/go-workflows/v2/internal/siblings"
)

func main() {
	const path = "docs/flow.md"

	data, err := os.ReadFile(path)
	if err != nil {
		log.Fatal(err)
	}

	out := siblings.Replace(string(data))
	if out == string(data) {
		log.Fatalf("%s: markers %s / %s not found", path, siblings.Begin, siblings.End)
	}

	if err := os.WriteFile(path, []byte(out), 0o644); err != nil {
		log.Fatal(err)
	}
}
