package corereader

import (
	"fmt"
	"strings"

	"github.com/greymass/roborovski/libraries/chain"
)

type filterKey struct {
	contract uint64
	action   uint64
}

type ActionFilter struct {
	ignoredExact             map[filterKey]struct{}
	ignoredContractWildcards map[uint64]struct{}
	ignoredActionWildcards   map[uint64]struct{}
	hasGlobalFilters         bool
}

type FilterSummary struct {
	GlobalFilters  int
	TotalFilters   int
	GlobalExact    int
	GlobalContract int
	GlobalAction   int
}

func (s FilterSummary) String() string {
	if s.TotalFilters == 0 {
		return "DISABLED (indexing all actions)"
	}
	return fmt.Sprintf("%d filter(s) (global: %d exact, %d contract::*, %d *::action)",
		s.TotalFilters, s.GlobalExact, s.GlobalContract, s.GlobalAction)
}

func NewEmptyFilter() *ActionFilter {
	return &ActionFilter{
		ignoredExact:             make(map[filterKey]struct{}),
		ignoredContractWildcards: make(map[uint64]struct{}),
		ignoredActionWildcards:   make(map[uint64]struct{}),
	}
}

func NewActionFilter(patterns []string) *ActionFilter {
	f := NewEmptyFilter()

	for _, pattern := range patterns {
		pattern = strings.TrimSpace(pattern)
		if pattern == "" {
			continue
		}

		if strings.Contains(pattern, "@") {
			continue
		}

		if !strings.Contains(pattern, "::") {
			contract := chain.StringToName(pattern)
			f.ignoredContractWildcards[contract] = struct{}{}
			continue
		}

		parts := strings.SplitN(pattern, "::", 2)
		contractName := strings.TrimSpace(parts[0])
		actionName := strings.TrimSpace(parts[1])

		isContractWildcard := contractName == "*"
		isActionWildcard := actionName == "*"

		if isContractWildcard && isActionWildcard {
			continue
		} else if isContractWildcard {
			action := chain.StringToName(actionName)
			f.ignoredActionWildcards[action] = struct{}{}
		} else if isActionWildcard {
			contract := chain.StringToName(contractName)
			f.ignoredContractWildcards[contract] = struct{}{}
		} else {
			contract := chain.StringToName(contractName)
			action := chain.StringToName(actionName)
			f.ignoredExact[filterKey{contract, action}] = struct{}{}
		}
	}

	f.hasGlobalFilters = len(f.ignoredExact) > 0 || len(f.ignoredContractWildcards) > 0 || len(f.ignoredActionWildcards) > 0

	return f
}

func (f *ActionFilter) ShouldSkip(contract, action uint64) bool {
	if !f.hasGlobalFilters {
		return false
	}

	if _, found := f.ignoredContractWildcards[contract]; found {
		return true
	}
	if _, found := f.ignoredActionWildcards[action]; found {
		return true
	}
	if _, found := f.ignoredExact[filterKey{contract, action}]; found {
		return true
	}
	return false
}

func (f *ActionFilter) AsFunc() ActionFilterFunc {
	if !f.hasGlobalFilters {
		return nil
	}
	return func(contract, action uint64) bool {
		return f.ShouldSkip(contract, action)
	}
}

func (f *ActionFilter) IsEmpty() bool {
	return !f.hasGlobalFilters
}

func (f *ActionFilter) Summary() FilterSummary {
	globalExact := len(f.ignoredExact)
	globalContract := len(f.ignoredContractWildcards)
	globalAction := len(f.ignoredActionWildcards)
	globalFilters := globalExact + globalContract + globalAction
	return FilterSummary{
		GlobalFilters:  globalFilters,
		TotalFilters:   globalFilters,
		GlobalExact:    globalExact,
		GlobalContract: globalContract,
		GlobalAction:   globalAction,
	}
}

func (f *ActionFilter) HasGlobalFilters() bool {
	return f.hasGlobalFilters
}
