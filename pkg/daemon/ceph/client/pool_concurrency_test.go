/*
Copyright 2026 The Rook Authors. All rights reserved.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/
package client

import (
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"sync"
	"testing"

	"github.com/rook/rook/pkg/clusterd"
	exectest "github.com/rook/rook/pkg/util/exec/test"
	"github.com/stretchr/testify/assert"
)

var compiledCrushRuleRegex = regexp.MustCompile(`(?m)^rule (\S+) \{\n\s+id (\d+)`)

// renderCrushRules renders the rules in the plain text format understood by crushtool
func renderCrushRules(rules []ruleSpec) string {
	rendered := ""
	for _, rule := range rules {
		rendered += fmt.Sprintf("rule %s {\n id %d\n}\n", rule.Name, rule.ID)
	}
	return rendered
}

// fakeCrushCluster is a thread safe in-memory crush map shared by concurrent rule writers
type fakeCrushCluster struct {
	mu      sync.Mutex
	rules   []ruleSpec
	version int
	pending map[string][]ruleSpec
}

func (f *fakeCrushCluster) context() *clusterd.Context {
	executor := &exectest.MockExecutor{}
	executor.MockExecuteCommandWithOutput = func(command string, args ...string) (string, error) {
		if command == "crushtool" {
			switch args[0] {
			case "--decompile":
				buf, err := os.ReadFile(args[1])
				if err != nil {
					return "", err
				}
				// #nosec G703 -- test fake writing to the temporary file path of the code under test
				return "", os.WriteFile(args[3], buf, 0o600)
			case "--compile":
				buf, err := os.ReadFile(args[1])
				if err != nil {
					return "", err
				}
				rules := []ruleSpec{}
				for _, match := range compiledCrushRuleRegex.FindAllStringSubmatch(string(buf), -1) {
					id, err := strconv.Atoi(match[2])
					if err != nil {
						return "", err
					}
					rules = append(rules, ruleSpec{ID: id, Name: match[1]})
				}
				f.mu.Lock()
				defer f.mu.Unlock()
				f.pending[args[3]] = rules
				return "", nil
			}
		}
		if args[0] != "osd" {
			return "", fmt.Errorf("unexpected command %q", command)
		}
		switch args[1] {
		case "crush":
			if args[2] == "dump" {
				f.mu.Lock()
				defer f.mu.Unlock()
				buf, err := json.Marshal(struct {
					Rules []ruleSpec `json:"rules"`
				}{f.rules})
				return string(buf), err
			}
		case "dump":
			f.mu.Lock()
			defer f.mu.Unlock()
			return fmt.Sprintf(`{"crush_version": %d}`, f.version), nil
		case "getcrushmap":
			f.mu.Lock()
			defer f.mu.Unlock()
			return "", os.WriteFile(args[3], []byte(renderCrushRules(f.rules)), 0o600)
		case "setcrushmap":
			f.mu.Lock()
			defer f.mu.Unlock()
			prior, err := strconv.Atoi(args[4])
			if err != nil {
				return "", err
			}
			if prior != f.version {
				return "", fmt.Errorf("prior_version %d does not match crush version %d", prior, f.version)
			}
			f.rules = f.pending[args[3]]
			delete(f.pending, args[3])
			f.version++
			return "", nil
		}
		return "", fmt.Errorf("unexpected ceph command %q", args)
	}
	return &clusterd.Context{Executor: executor}
}

func TestAddCrushRuleConcurrent(t *testing.T) {
	fake := &fakeCrushCluster{
		rules:   []ruleSpec{{ID: 0, Name: "replicated_rule"}},
		pending: map[string][]ruleSpec{},
	}
	context := fake.context()
	clusterInfo := AdminTestClusterInfo("mycluster")

	ruleNames := []string{"pool-a-rule", "pool-b-rule"}
	errs := make([]error, len(ruleNames))
	var wg sync.WaitGroup
	for i, ruleName := range ruleNames {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = addCrushRule(context, clusterInfo, ruleName, func(crushMap CrushMap) string {
				return buildWriteAffinityCrushRule(crushMap, ruleName, "        step emit\n")
			})
		}()
	}
	wg.Wait()

	for _, err := range errs {
		assert.NoError(t, err)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	ids := map[string]int{}
	for _, rule := range fake.rules {
		ids[rule.Name] = rule.ID
	}
	assert.Len(t, ids, len(ruleNames)+1)
	assert.Contains(t, ids, "replicated_rule")
	for _, ruleName := range ruleNames {
		assert.Contains(t, ids, ruleName)
	}
	distinctIDs := map[int]bool{}
	for _, id := range ids {
		distinctIDs[id] = true
	}
	assert.Len(t, distinctIDs, len(ids))
}
