package reactnative

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/trainstar/synchro/conformance/internal/contract"
	"github.com/trainstar/synchro/conformance/scenarios"
)

func corpusScenarioIDs(authored []scenarios.Scenario, cell string, runners map[string]func(*testing.T, string)) ([]string, error) {
	var selected []string
	seen := make(map[string]bool)
	for _, scenario := range authored {
		for _, obligation := range scenario.ProofObligations {
			if obligation.ProofType == "native-e2e" && obligation.SupportCellID != nil &&
				string(*obligation.SupportCellID) == cell {
				id := string(scenario.ID)
				if id == rebuildApplyScenarioID {
					// The rebuild-cardinality runner executes this workload.
					break
				}
				if runners[id] == nil || seen[id] {
					return nil, fmt.Errorf("React Native scenario %s has a missing or duplicate runner", id)
				}
				seen[id] = true
				selected = append(selected, id)
				break
			}
		}
	}
	if len(selected) == 0 || len(selected) != len(runners) {
		return nil, fmt.Errorf("React Native corpus has %d authored scenarios and %d runners", len(selected), len(runners))
	}
	return selected, nil
}

var rnIOSHeavyScenarioIDs = []string{
	multiScopeProvenanceScenarioID,
	pendingCycleScenarioID,
	queueReplayScenarioID,
	rebuildCardinalityScenarioID,
	schemaCheckScenarioID,
}

func corpusIOSShardScenarioIDs(authored []scenarios.Scenario, cell string, runners map[string]func(*testing.T, string), shard string) ([]string, bool, error) {
	selected, err := corpusScenarioIDs(authored, cell, runners)
	if err != nil {
		return nil, false, err
	}
	primary, heavy, err := corpusIOSPartitions(selected, rnIOSHeavyScenarioIDs)
	if err != nil {
		return nil, false, err
	}
	switch shard {
	case "primary":
		return primary, true, nil
	case "heavy":
		return heavy, false, nil
	default:
		return nil, false, fmt.Errorf("unknown React Native iOS corpus shard %q", shard)
	}
}

func corpusIOSPartitions(selected, heavyIDs []string) (primary, heavy []string, err error) {
	pending := make(map[string]bool, len(heavyIDs))
	for _, id := range heavyIDs {
		if pending[id] {
			return nil, nil, fmt.Errorf("duplicate heavy iOS scenario %s", id)
		}
		pending[id] = true
	}
	// Assign each validated catalog entry exactly once, in authored order.
	for _, id := range selected {
		if pending[id] {
			heavy = append(heavy, id)
			delete(pending, id)
		} else {
			primary = append(primary, id)
		}
	}
	for id := range pending {
		return nil, nil, fmt.Errorf("heavy iOS scenario %s is missing from the corpus", id)
	}
	if len(primary) == 0 || len(heavy) == 0 {
		return nil, nil, fmt.Errorf("both React Native iOS corpus shards must be nonempty")
	}
	return primary, heavy, nil
}

func TestCorpusIOSShards(t *testing.T) {
	const cell = "SUP-RN-IOS-CURRENT-001"
	authored, err := scenarios.LoadAll(context.Background(), "../..")
	if err != nil {
		t.Fatal(err)
	}
	wantHeavy := []string{
		multiScopeProvenanceScenarioID, pendingCycleScenarioID, queueReplayScenarioID,
		rebuildCardinalityScenarioID, schemaCheckScenarioID,
	}
	wantPrimary := []string{
		rebuildRequestsScenarioID, seededEmptyStartupScenarioID, steadyPullScenarioID,
		warmConnectScenarioID, pushResponseLossScenarioID, forgedCursorScenarioID,
		retentionReconnectScenarioID, schemaQueuedMutationScenarioID, scopeEmptyPullScenarioID,
	}
	runners := make(map[string]func(*testing.T, string))
	for _, id := range slices.Concat(wantHeavy, wantPrimary) {
		runners[id] = func(*testing.T, string) {}
	}
	full, err := corpusScenarioIDs(authored, cell, runners)
	if err != nil {
		t.Fatal(err)
	}
	heavy, includeDataset, err := corpusIOSShardScenarioIDs(authored, cell, runners, "heavy")
	if err != nil || includeDataset || !slices.Equal(heavy, wantHeavy) {
		t.Fatalf("heavy scenarios = %v, dataset = %t, error = %v", heavy, includeDataset, err)
	}
	primary, includeDataset, err := corpusIOSShardScenarioIDs(authored, cell, runners, "primary")
	if err != nil || !includeDataset || !slices.Equal(primary, wantPrimary) {
		t.Fatalf("primary scenarios = %v, dataset = %t, error = %v", primary, includeDataset, err)
	}
	union := slices.Concat(primary, heavy)
	slices.Sort(union)
	slices.Sort(full)
	if !slices.Equal(union, full) {
		t.Fatalf("shards must cover each scenario exactly once: got %v, want %v", union, full)
	}
	if _, _, err := corpusIOSShardScenarioIDs(authored, cell, runners, "unknown"); err == nil {
		t.Fatal("unknown shard accepted")
	}
	// A retired scenario can disappear from both the catalog and the runner map.
	// The full selection is then valid, but neither shard may accept the stale ID.
	authored = slices.DeleteFunc(authored, func(s scenarios.Scenario) bool {
		return s.ID == pendingCycleScenarioID
	})
	delete(runners, pendingCycleScenarioID)
	if _, err := corpusScenarioIDs(authored, cell, runners); err != nil {
		t.Fatal(err)
	}
	for _, shard := range []string{"primary", "heavy"} {
		if _, _, err := corpusIOSShardScenarioIDs(authored, cell, runners, shard); err == nil {
			t.Fatalf("%s accepted a missing heavy scenario", shard)
		}
	}
}

func TestCorpusIOSRejectsInvalidPartitions(t *testing.T) {
	selected := []string{warmConnectScenarioID, pendingCycleScenarioID}
	for _, tc := range []struct {
		name  string
		heavy []string
	}{
		{"duplicate heavy ID", []string{pendingCycleScenarioID, pendingCycleScenarioID}},
		{"empty primary", selected},
		{"empty heavy", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, _, err := corpusIOSPartitions(selected, tc.heavy); err == nil {
				t.Fatal("invalid partition accepted")
			}
		})
	}
}

func TestCorpusRejectsMissingAndExtraRunners(t *testing.T) {
	cell := contract.SupportCellID("SUP-RN-IOS-CURRENT-001")
	authored := []scenarios.Scenario{{
		ID: "SCN-PERF-WARM-CONNECT-001",
		ProofObligations: []scenarios.ProofObligation{{
			ProofType: "native-e2e", SupportCellID: &cell,
		}},
	}}
	runner := func(*testing.T, string) {}
	valid := map[string]func(*testing.T, string){warmConnectScenarioID: runner}
	ids, err := corpusScenarioIDs(authored, string(cell), valid)
	if err != nil || len(ids) != 1 || ids[0] != warmConnectScenarioID {
		t.Fatalf("valid corpus selection: %v, %v", ids, err)
	}
	for name, runners := range map[string]map[string]func(*testing.T, string){
		"missing": nil,
		"nil":     {warmConnectScenarioID: nil},
		"extra":   {warmConnectScenarioID: runner, steadyPullScenarioID: runner},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := corpusScenarioIDs(authored, string(cell), runners); err == nil {
				t.Fatal("incomplete corpus accepted")
			}
		})
	}
	if _, err := corpusScenarioIDs(nil, string(cell), nil); err == nil {
		t.Fatal("empty corpus accepted")
	}
	if _, err := corpusScenarioIDs(append(authored, authored...), string(cell), valid); err == nil {
		t.Fatal("duplicate scenario accepted")
	}
	rebuild := []scenarios.Scenario{
		{ID: rebuildApplyScenarioID, ProofObligations: authored[0].ProofObligations},
		{ID: rebuildCardinalityScenarioID, ProofObligations: authored[0].ProofObligations},
	}
	ids, err = corpusScenarioIDs(rebuild, string(cell), map[string]func(*testing.T, string){rebuildCardinalityScenarioID: runner})
	if err != nil || len(ids) != 1 || ids[0] != rebuildCardinalityScenarioID {
		t.Fatalf("one rebuild execution for both rebuild scenarios: %v, %v", ids, err)
	}
	if _, err := corpusScenarioIDs(rebuild[:1], string(cell), map[string]func(*testing.T, string){rebuildCardinalityScenarioID: runner}); err == nil {
		t.Fatal("rebuild runner without its authored rebuild-cardinality scenario accepted")
	}
}
