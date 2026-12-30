package runtime

import (
	"container/list"
	"sync"

	"github.com/eriicafes/workflow-sdk-native/go/protocol"
)

// maxRememberedRuns is the most runs a Runtime remembers, the MAX_ENTRIES
// of the Workflow SDK's consumed positions.
const maxRememberedRuns = 10_000

// memories is what a process remembers of a World's runs between their
// deliveries, as the native core hands it back (protocol.RunMemory),
// forgetting the least recently used run past maxRememberedRuns.
type memories struct {
	mu    sync.Mutex
	order list.List
	runs  map[string]*list.Element
}

// remembered is a run's entry in memories.
type remembered struct {
	runID  string
	memory protocol.RunMemory
}

// get returns what the process remembers of runID, or nil, marking it the
// most recently used.
func (m *memories) get(runID string) *protocol.RunMemory {
	m.mu.Lock()
	defer m.mu.Unlock()
	element, ok := m.runs[runID]
	if !ok {
		return nil
	}
	m.order.MoveToFront(element)
	return &element.Value.(*remembered).memory
}

// set keeps memory as what the process remembers of runID; an empty memory
// forgets the run.
func (m *memories) set(runID string, memory protocol.RunMemory) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if element, ok := m.runs[runID]; ok {
		m.order.Remove(element)
		delete(m.runs, runID)
	}
	if memory.RepeatedSteps == nil && memory.Consumed == nil && len(memory.CompletedWaits) == 0 && memory.Invocation == nil && memory.FenceRefusals == 0 {
		return
	}
	if m.runs == nil {
		m.runs = make(map[string]*list.Element)
	}
	m.runs[runID] = m.order.PushFront(&remembered{runID: runID, memory: memory})
	if m.order.Len() > maxRememberedRuns {
		oldest := m.order.Back()
		m.order.Remove(oldest)
		delete(m.runs, oldest.Value.(*remembered).runID)
	}
}
