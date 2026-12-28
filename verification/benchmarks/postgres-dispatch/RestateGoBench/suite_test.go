package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestJSONPayloadMatchesTheSharedVectors(t *testing.T) {
	raw, err := os.ReadFile("../testdata/payloads.json")
	if err != nil {
		t.Fatal(err)
	}
	var vectors []struct {
		Kind, Head, Checksum string
		Seed, Index, Size    int
	}
	if err := json.Unmarshal(raw, &vectors); err != nil {
		t.Fatal(err)
	}
	checked := 0
	for _, v := range vectors {
		if v.Kind != "json" {
			continue
		}
		checked++
		text := jsonPayload(v.Seed, v.Index, v.Size)
		sum := sha256.Sum256([]byte(text))
		if len(text) != v.Size || !strings.HasPrefix(text, v.Head) || hex.EncodeToString(sum[:8]) != v.Checksum {
			t.Errorf("seed %d, index %d, size %d: got %.80q", v.Seed, v.Index, v.Size, text)
		}
	}
	if checked == 0 {
		t.Fatal("the vectors have no json payload")
	}
}

func TestTheGateHoldsTheHandlerBodies(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const places, runs = 2, 5
		w := newSuiteWorker(0, parseSettings([]byte(`{"contract":{"max_executing_handlers":2}}`)), nil, nil)
		var bodies sync.WaitGroup
		for run := range runs {
			bodies.Go(func() {
				defer func() { _ = recover() }()
				_, leave := w.enter(run, "work", "")
				defer leave()
				time.Sleep(time.Second)
				panic("a body that ends with a panic gives its place back")
			})
		}
		synctest.Wait()
		w.mu.Lock()
		if w.executing != places || w.atGate.Load() != runs-places {
			t.Errorf("%d bodies run and %d wait, expected %d and %d", w.executing, w.atGate.Load(), places, runs-places)
		}
		w.mu.Unlock()
		bodies.Wait()
		if w.executing != 0 || len(w.gate) != 0 || w.tenants[""].peak != places || len(w.entries) != runs {
			t.Errorf("after the bodies: %d run, %d places are taken, the peak was %d, and there are %d entries", w.executing, len(w.gate), w.tenants[""].peak, len(w.entries))
		}
		for _, e := range w.entries {
			if e.executing > places || e.tookNs < time.Second.Nanoseconds() {
				t.Errorf("entry %+v", e)
			}
		}
	})
}
