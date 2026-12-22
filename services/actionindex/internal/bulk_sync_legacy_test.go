package internal

import (
	"cmp"
	"slices"
	"sync"
)

func legacyMergeChunks(entries []Entry) ([]ChunkToWrite, MergeStats) {
	var stats MergeStats
	stats.EntriesProcessed = len(entries)
	if len(entries) == 0 {
		return nil, stats
	}

	groups := legacyGroupByAccount(entries)

	type result struct {
		chunks []ChunkToWrite
		err    error
	}

	aaChan := make(chan result, 1)
	caChan := make(chan result, 1)
	cwChan := make(chan result, 1)

	go func() {
		chunks, err := legacyBuildAllActions(entries, groups)
		aaChan <- result{chunks, err}
	}()

	go func() {
		chunks, err := legacyBuildContractAction(entries, groups)
		caChan <- result{chunks, err}
	}()

	go func() {
		chunks, err := legacyBuildContractWildcard(entries, groups)
		cwChan <- result{chunks, err}
	}()

	aaResult := <-aaChan
	caResult := <-caChan
	cwResult := <-cwChan

	allChunks := make([]ChunkToWrite, 0, len(aaResult.chunks)+len(caResult.chunks)+len(cwResult.chunks))
	allChunks = append(allChunks, aaResult.chunks...)
	allChunks = append(allChunks, caResult.chunks...)
	allChunks = append(allChunks, cwResult.chunks...)

	stats.AllActionsChunks = len(aaResult.chunks)
	stats.ContractActionChunks = len(caResult.chunks)
	stats.ContractWildcardChunks = len(cwResult.chunks)
	stats.ChunksWritten = len(allChunks)
	for _, chunk := range allChunks {
		stats.BytesWritten += int64(len(chunk.Encoded))
	}

	return allChunks, stats
}

func legacyBuildAllActions(entries []Entry, groups []legacyAccountGroup) ([]ChunkToWrite, error) {
	if len(groups) == 0 {
		return nil, nil
	}

	numWorkers := 8
	if len(groups) < numWorkers {
		numWorkers = len(groups)
	}

	groupChan := make(chan legacyAccountGroup, len(groups))
	for _, g := range groups {
		groupChan <- g
	}
	close(groupChan)

	type workerResult struct {
		chunks []ChunkToWrite
	}
	resultChan := make(chan workerResult, numWorkers)

	var wg sync.WaitGroup
	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var localChunks []ChunkToWrite

			for g := range groupChan {
				chunks := legacyAAChunksForAccount(entries, g)
				localChunks = append(localChunks, chunks...)
			}

			resultChan <- workerResult{chunks: localChunks}
		}()
	}

	go func() {
		wg.Wait()
		close(resultChan)
	}()

	var allChunks []ChunkToWrite
	for res := range resultChan {
		allChunks = append(allChunks, res.chunks...)
	}

	return allChunks, nil
}

func legacyBuildContractAction(entries []Entry, groups []legacyAccountGroup) ([]ChunkToWrite, error) {
	if len(groups) == 0 {
		return nil, nil
	}

	numWorkers := 8
	if len(groups) < numWorkers {
		numWorkers = len(groups)
	}

	groupChan := make(chan legacyAccountGroup, len(groups))
	for _, g := range groups {
		groupChan <- g
	}
	close(groupChan)

	type workerResult struct {
		chunks []ChunkToWrite
	}
	resultChan := make(chan workerResult, numWorkers)

	var wg sync.WaitGroup
	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var localChunks []ChunkToWrite

			for g := range groupChan {
				chunks := legacyCAChunksForAccount(entries, g)
				localChunks = append(localChunks, chunks...)
			}

			resultChan <- workerResult{chunks: localChunks}
		}()
	}

	go func() {
		wg.Wait()
		close(resultChan)
	}()

	var allChunks []ChunkToWrite
	for res := range resultChan {
		allChunks = append(allChunks, res.chunks...)
	}

	return allChunks, nil
}

func legacyBuildContractWildcard(entries []Entry, groups []legacyAccountGroup) ([]ChunkToWrite, error) {
	if len(groups) == 0 {
		return nil, nil
	}

	numWorkers := 8
	if len(groups) < numWorkers {
		numWorkers = len(groups)
	}

	groupChan := make(chan legacyAccountGroup, len(groups))
	for _, g := range groups {
		groupChan <- g
	}
	close(groupChan)

	type workerResult struct {
		chunks []ChunkToWrite
	}
	resultChan := make(chan workerResult, numWorkers)

	var wg sync.WaitGroup
	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var localChunks []ChunkToWrite

			for g := range groupChan {
				chunks := legacyCWChunksForAccount(entries, g)
				localChunks = append(localChunks, chunks...)
			}

			resultChan <- workerResult{chunks: localChunks}
		}()
	}

	go func() {
		wg.Wait()
		close(resultChan)
	}()

	var allChunks []ChunkToWrite
	for res := range resultChan {
		allChunks = append(allChunks, res.chunks...)
	}

	return allChunks, nil
}

func legacyAAChunksForAccount(entries []Entry, g legacyAccountGroup) []ChunkToWrite {
	sortedIndices := make([]int32, len(g.indices))
	copy(sortedIndices, g.indices)

	legacySortIndicesByGlobalSeq(sortedIndices, entries)

	var chunks []ChunkToWrite
	currentSeqs := make([]uint64, 0, min(len(g.indices), ChunkSize))

	for _, idx := range sortedIndices {
		currentSeqs = append(currentSeqs, entries[idx].GlobalSeq)

		if len(currentSeqs) >= ChunkSize {
			baseSeq := currentSeqs[0]
			encoded, _ := EncodeLeanChunk(baseSeq, currentSeqs)
			chunks = append(chunks, ChunkToWrite{
				IndexType: PrefixAccountActions,
				Account:   g.account,
				BaseSeq:   baseSeq,
				Encoded:   encoded,
			})
			currentSeqs = currentSeqs[:0]
		}
	}

	if len(currentSeqs) > 0 {
		baseSeq := currentSeqs[0]
		encoded, _ := EncodeLeanChunk(baseSeq, currentSeqs)
		chunks = append(chunks, ChunkToWrite{
			IndexType: PrefixAccountActions,
			Account:   g.account,
			BaseSeq:   baseSeq,
			Encoded:   encoded,
		})
	}

	return chunks
}

func legacyCAChunksForAccount(entries []Entry, g legacyAccountGroup) []ChunkToWrite {
	sortedIndices := make([]int32, len(g.indices))
	copy(sortedIndices, g.indices)

	legacySortIndicesByContractAction(sortedIndices, entries)

	var chunks []ChunkToWrite
	var currentKey ContractActionKey
	currentSeqs := make([]uint64, 0, min(len(g.indices), ChunkSize))

	for _, idx := range sortedIndices {
		e := &entries[idx]
		key := ContractActionKey{Account: g.account, Contract: e.Contract, Action: e.Action}

		if key != currentKey && len(currentSeqs) > 0 {
			baseSeq := currentSeqs[0]
			encoded, _ := EncodeLeanChunk(baseSeq, currentSeqs)
			chunks = append(chunks, ChunkToWrite{
				IndexType: PrefixContractAction,
				Account:   currentKey.Account,
				Contract:  currentKey.Contract,
				Action:    currentKey.Action,
				BaseSeq:   baseSeq,
				Encoded:   encoded,
			})
			currentSeqs = currentSeqs[:0]
		}

		currentKey = key
		currentSeqs = append(currentSeqs, e.GlobalSeq)

		if len(currentSeqs) >= ChunkSize {
			baseSeq := currentSeqs[0]
			encoded, _ := EncodeLeanChunk(baseSeq, currentSeqs)
			chunks = append(chunks, ChunkToWrite{
				IndexType: PrefixContractAction,
				Account:   currentKey.Account,
				Contract:  currentKey.Contract,
				Action:    currentKey.Action,
				BaseSeq:   baseSeq,
				Encoded:   encoded,
			})
			currentSeqs = currentSeqs[:0]
		}
	}

	if len(currentSeqs) > 0 {
		baseSeq := currentSeqs[0]
		encoded, _ := EncodeLeanChunk(baseSeq, currentSeqs)
		chunks = append(chunks, ChunkToWrite{
			IndexType: PrefixContractAction,
			Account:   currentKey.Account,
			Contract:  currentKey.Contract,
			Action:    currentKey.Action,
			BaseSeq:   baseSeq,
			Encoded:   encoded,
		})
	}

	return chunks
}

func legacyCWChunksForAccount(entries []Entry, g legacyAccountGroup) []ChunkToWrite {
	sortedIndices := make([]int32, len(g.indices))
	copy(sortedIndices, g.indices)

	legacySortIndicesByContractSeq(sortedIndices, entries)

	var chunks []ChunkToWrite
	var currentKey ContractWildcardKey
	currentSeqs := make([]uint64, 0, min(len(g.indices), ChunkSize))

	for _, idx := range sortedIndices {
		e := &entries[idx]
		key := ContractWildcardKey{Account: g.account, Contract: e.Contract}

		if key != currentKey && len(currentSeqs) > 0 {
			baseSeq := currentSeqs[0]
			encoded, _ := EncodeLeanChunk(baseSeq, currentSeqs)
			chunks = append(chunks, ChunkToWrite{
				IndexType: PrefixContractWildcard,
				Account:   currentKey.Account,
				Contract:  currentKey.Contract,
				BaseSeq:   baseSeq,
				Encoded:   encoded,
			})
			currentSeqs = currentSeqs[:0]
		}

		currentKey = key
		currentSeqs = append(currentSeqs, e.GlobalSeq)

		if len(currentSeqs) >= ChunkSize {
			baseSeq := currentSeqs[0]
			encoded, _ := EncodeLeanChunk(baseSeq, currentSeqs)
			chunks = append(chunks, ChunkToWrite{
				IndexType: PrefixContractWildcard,
				Account:   currentKey.Account,
				Contract:  currentKey.Contract,
				BaseSeq:   baseSeq,
				Encoded:   encoded,
			})
			currentSeqs = currentSeqs[:0]
		}
	}

	if len(currentSeqs) > 0 {
		baseSeq := currentSeqs[0]
		encoded, _ := EncodeLeanChunk(baseSeq, currentSeqs)
		chunks = append(chunks, ChunkToWrite{
			IndexType: PrefixContractWildcard,
			Account:   currentKey.Account,
			Contract:  currentKey.Contract,
			BaseSeq:   baseSeq,
			Encoded:   encoded,
		})
	}

	return chunks
}

func legacySortIndicesByGlobalSeq(indices []int32, entries []Entry) {
	n := len(indices)
	if n < 2 {
		return
	}

	for i := 1; i < n; i++ {
		for j := i; j > 0 && entries[indices[j-1]].GlobalSeq > entries[indices[j]].GlobalSeq; j-- {
			indices[j-1], indices[j] = indices[j], indices[j-1]
		}
	}
}

const legacyParallelIndexSortThreshold = 100_000

type legacyChunkRange struct {
	start, end int
}

func legacyMergeInto(dst, src []int32, a, b legacyChunkRange, less func(i, j int32) bool) int {
	i, j, k := a.start, b.start, a.start
	for i < a.end && j < b.end {
		if less(src[i], src[j]) {
			dst[k] = src[i]
			i++
		} else {
			dst[k] = src[j]
			j++
		}
		k++
	}
	for i < a.end {
		dst[k] = src[i]
		i++
		k++
	}
	for j < b.end {
		dst[k] = src[j]
		j++
		k++
	}
	return k
}

func legacySortIndicesByContractAction(indices []int32, entries []Entry) {
	n := len(indices)
	if n < legacyParallelIndexSortThreshold {
		slices.SortFunc(indices, func(i, j int32) int {
			a, b := &entries[i], &entries[j]
			if c := cmp.Compare(a.Contract, b.Contract); c != 0 {
				return c
			}
			if c := cmp.Compare(a.Action, b.Action); c != 0 {
				return c
			}
			return cmp.Compare(a.GlobalSeq, b.GlobalSeq)
		})
		return
	}

	numGoroutines := 16
	chunkSize := (n + numGoroutines - 1) / numGoroutines

	buf1 := legacyGetSortBuf(n)
	buf2 := legacyGetSortBuf(n)
	copy(buf1, indices)

	ranges := make([]legacyChunkRange, 0, numGoroutines)
	for i := 0; i < n; i += chunkSize {
		end := i + chunkSize
		if end > n {
			end = n
		}
		ranges = append(ranges, legacyChunkRange{i, end})
	}

	var wg sync.WaitGroup
	wg.Add(len(ranges))
	for _, r := range ranges {
		go func(start, end int) {
			defer wg.Done()
			slices.SortFunc(buf1[start:end], func(i, j int32) int {
				a, b := &entries[i], &entries[j]
				if c := cmp.Compare(a.Contract, b.Contract); c != 0 {
					return c
				}
				if c := cmp.Compare(a.Action, b.Action); c != 0 {
					return c
				}
				return cmp.Compare(a.GlobalSeq, b.GlobalSeq)
			})
		}(r.start, r.end)
	}
	wg.Wait()

	less := func(i, j int32) bool {
		a, b := &entries[i], &entries[j]
		if a.Contract != b.Contract {
			return a.Contract < b.Contract
		}
		if a.Action != b.Action {
			return a.Action < b.Action
		}
		return a.GlobalSeq < b.GlobalSeq
	}

	src, dst := buf1, buf2
	for len(ranges) > 1 {
		newRanges := make([]legacyChunkRange, 0, (len(ranges)+1)/2)
		wg.Add(len(ranges) / 2)

		for i := 0; i < len(ranges)-1; i += 2 {
			go func(a, b legacyChunkRange) {
				defer wg.Done()
				legacyMergeInto(dst, src, a, b, less)
			}(ranges[i], ranges[i+1])
			newRanges = append(newRanges, legacyChunkRange{ranges[i].start, ranges[i+1].end})
		}

		if len(ranges)%2 == 1 {
			last := ranges[len(ranges)-1]
			copy(dst[last.start:last.end], src[last.start:last.end])
			newRanges = append(newRanges, last)
		}

		wg.Wait()
		ranges = newRanges
		src, dst = dst, src
	}

	if &src[0] != &indices[0] {
		copy(indices, src)
	}

	legacyPutSortBuf(buf1)
	legacyPutSortBuf(buf2)
}

func legacySortIndicesByContractSeq(indices []int32, entries []Entry) {
	n := len(indices)
	if n < legacyParallelIndexSortThreshold {
		slices.SortFunc(indices, func(i, j int32) int {
			a, b := &entries[i], &entries[j]
			if c := cmp.Compare(a.Contract, b.Contract); c != 0 {
				return c
			}
			return cmp.Compare(a.GlobalSeq, b.GlobalSeq)
		})
		return
	}

	numGoroutines := 16
	chunkSize := (n + numGoroutines - 1) / numGoroutines

	buf1 := legacyGetSortBuf(n)
	buf2 := legacyGetSortBuf(n)
	copy(buf1, indices)

	ranges := make([]legacyChunkRange, 0, numGoroutines)
	for i := 0; i < n; i += chunkSize {
		end := i + chunkSize
		if end > n {
			end = n
		}
		ranges = append(ranges, legacyChunkRange{i, end})
	}

	var wg sync.WaitGroup
	wg.Add(len(ranges))
	for _, r := range ranges {
		go func(start, end int) {
			defer wg.Done()
			slices.SortFunc(buf1[start:end], func(i, j int32) int {
				a, b := &entries[i], &entries[j]
				if c := cmp.Compare(a.Contract, b.Contract); c != 0 {
					return c
				}
				return cmp.Compare(a.GlobalSeq, b.GlobalSeq)
			})
		}(r.start, r.end)
	}
	wg.Wait()

	less := func(i, j int32) bool {
		a, b := &entries[i], &entries[j]
		if a.Contract != b.Contract {
			return a.Contract < b.Contract
		}
		return a.GlobalSeq < b.GlobalSeq
	}

	src, dst := buf1, buf2
	for len(ranges) > 1 {
		newRanges := make([]legacyChunkRange, 0, (len(ranges)+1)/2)
		wg.Add(len(ranges) / 2)

		for i := 0; i < len(ranges)-1; i += 2 {
			go func(a, b legacyChunkRange) {
				defer wg.Done()
				legacyMergeInto(dst, src, a, b, less)
			}(ranges[i], ranges[i+1])
			newRanges = append(newRanges, legacyChunkRange{ranges[i].start, ranges[i+1].end})
		}

		if len(ranges)%2 == 1 {
			last := ranges[len(ranges)-1]
			copy(dst[last.start:last.end], src[last.start:last.end])
			newRanges = append(newRanges, last)
		}

		wg.Wait()
		ranges = newRanges
		src, dst = dst, src
	}

	if &src[0] != &indices[0] {
		copy(indices, src)
	}

	legacyPutSortBuf(buf1)
	legacyPutSortBuf(buf2)
}

var legacySortBufPool = sync.Pool{}

func legacyGetSortBuf(n int) []int32 {
	if v := legacySortBufPool.Get(); v != nil {
		if buf := v.([]int32); cap(buf) >= n {
			return buf[:n]
		}
	}
	return make([]int32, n)
}

func legacyPutSortBuf(buf []int32) {
	legacySortBufPool.Put(buf[:0])
}

type legacyAccountGroup struct {
	account uint64
	indices []int32
}

func legacyGroupByAccount(entries []Entry) []legacyAccountGroup {
	counts := make(map[uint64]int32)
	for i := range entries {
		counts[entries[i].Account]++
	}

	groups := make(map[uint64][]int32, len(counts))
	for account, count := range counts {
		groups[account] = make([]int32, 0, count)
	}

	for i := range entries {
		acc := entries[i].Account
		groups[acc] = append(groups[acc], int32(i))
	}

	result := make([]legacyAccountGroup, 0, len(groups))
	for account, indices := range groups {
		result = append(result, legacyAccountGroup{account: account, indices: indices})
	}

	slices.SortFunc(result, func(a, b legacyAccountGroup) int {
		return cmp.Compare(a.account, b.account)
	})

	return result
}
