package main

import (
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
)

func TestCompileTags(t *testing.T) {
	data, err := os.ReadFile("../../../Makefile")
	if err != nil {
		t.Fatal(err)
	}
	target := strings.Split(strings.Split(string(data), "\ncompile-check:\n")[1], "\n\n")[0]
	every := regexp.MustCompile(`(?m)^BUG_TAGS = (\S+)$`).FindStringSubmatch(string(data))
	if every == nil {
		t.Fatal("the Makefile does not define BUG_TAGS")
	}
	tags := []string{""}
	for _, m := range regexp.MustCompile(`-tags=(\S+)`).FindAllStringSubmatch(target, -1) {
		tags = append(tags, strings.ReplaceAll(m[1], "$(BUG_TAGS)", every[1]))
	}
	if !slices.Equal(defaultTagSets, tags) {
		t.Fatalf("boundary tags %q, compile tags %q", defaultTagSets, tags)
	}
}
