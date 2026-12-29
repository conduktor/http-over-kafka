package bridge

// Test-only inspection helpers exposed to package bridge_test.

// InMemoryResponseBytes returns the total len + cap of in-memory zresp slices
// across all assigned partitions of b. When Config.StateDir != "", all
// committed entries offload their responses to responses.dat so this is 0.
func InMemoryResponseBytes(b *Bridge) int {
	b.mu.Lock()
	ws := make([]*partition, 0, len(b.workers))
	for _, w := range b.workers {
		ws = append(ws, w)
	}
	b.mu.Unlock()
	total := 0
	for _, w := range ws {
		w.mu.Lock()
		for _, e := range w.st.entries {
			total += len(e.zresp) + cap(e.zresp)
		}
		w.mu.Unlock()
	}
	return total
}

// OpenDiskFDs returns the number of file descriptors currently held open by
// disk-backed partition stores belonging to b.
func OpenDiskFDs(b *Bridge) int64 {
	return b.openDiskFDs.Load()
}

// PartitionDiskDir returns the directory path used for partition p's disk state.
func PartitionDiskDir(stateDir, service string, partition int32) string {
	return partitionDiskDir(stateDir, service, partition)
}
