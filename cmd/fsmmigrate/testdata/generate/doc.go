// Package generate writes the format 1 fixtures in ../format1. It is a module of its own so that what
// writes them is the released v0.1.1, pinned by go.sum, and never the code around it:
//
//	go test -count=1 -run TestGenerate . -args -out ../format1
//
// Each fixture is a whole bucket as v0.1.1's Manager left it on its own fake S3. A state only a crash
// leaves is reached by parking the request the crash came before, never by editing what is stored.
// A fixture that exists is never written over: add one under a new name.
package generate
