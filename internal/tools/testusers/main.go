// Command testusers prints which integration tests use each Go file of the
// module, so that a pull request can run the tests of the code it changes:
//
//	testusers [-tags TAGS] [-uses harness.SiteCluster]...
//
// It type-checks every package with its tests for Linux, once without build
// tags and once with TAGS, and follows from each test of a
// *_integration_test.go or *_manual_test.go file what its code names:
// functions, types, variables and constants of any package of the module.
//
// Three things run without being named. A method counts when its type is used
// and some interface has a method of that name, or when its name starts with
// Test, because testify calls the methods of a suite. An init function, a
// TestMain and a call assigned to the blank identifier count for every test
// that uses something of their package.
//
// It does not see what is reached only through a string, such as a directory
// given to go build. tests.py lists those. A file that does not compile is an
// error, and tests.py then falls back to rules about paths.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
)

func main() {
	var names []string
	tags := flag.String("tags", "", "build tags of the second analysis, separated by commas")
	flag.Func("uses", "also print the tests that use this function or type, such as harness.SiteCluster", func(name string) error {
		names = append(names, name)
		return nil
	})
	flag.Parse()
	if err := run(*tags, names); err != nil {
		fmt.Fprintln(os.Stderr, "testusers:", err)
		os.Exit(1)
	}
}

func run(tags string, names []string) error {
	sets := []string{""}
	if tags != "" {
		sets = append(sets, tags)
	}
	found, err := load(".", sets)
	if err != nil {
		return err
	}
	result, err := found.report(names)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(result)
}
