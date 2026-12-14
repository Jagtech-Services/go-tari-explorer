// Command backfill-achieved-difficulty repairs only the requested field on verified blocks.
// See internal/repair for shared identity checks and atomic batch semantics.
package main

import "github.com/Jagtech-Services/go-tari-explorer/internal/repair"

func main() { repair.Main(repair.Achieved) }
