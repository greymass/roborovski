package main

import (
	"github.com/greymass/roborovski/services/coreindex/internal/appendlog"
	"github.com/greymass/roborovski/services/coreindex/internal/fault"
	"github.com/greymass/roborovski/services/coreindex/internal/publish"
)

func armWriterFaults(store *appendlog.SliceStore, publisher *publish.Publisher) {
	store.SetRotateHook(func(firstBlock uint32) { fault.Point("slice_rotated", firstBlock) })
	publisher.FaultHook = func(step publish.Step) error {
		switch step {
		case publish.StepABISynced:
			fault.Point("abi_synced", store.WrittenHead())
		case publish.StepCoreSynced:
			fault.Point("core_synced", store.WrittenHead())
		case publish.StepManifestWritten:
			fault.Point("manifest_dir_synced", publisher.Manifest().Head)
		case publish.StepPublishedWritten:
			fault.Point("published_renamed", publisher.Manifest().Head)
		default:
			bindingFault(publisher, step)
		}
		return nil
	}
}

func armBindingFaults(publisher *publish.Publisher) {
	publisher.FaultHook = func(step publish.Step) error {
		bindingFault(publisher, step)
		return nil
	}
}

func bindingFault(publisher *publish.Publisher, step publish.Step) {
	switch step {
	case publish.StepCoreBindingWritten:
		fault.Point("core_binding_written", 0)
	case publish.StepChainIDCoreWritten:
		fault.Point("chain_id_core_written", publisher.Manifest().Head)
	case publish.StepRecoveryPublished:
		fault.Point("recovery_published", publisher.Manifest().Head)
	}
}

func resetFaults(boundary uint32) func(publish.ResetStep) error {
	return func(step publish.ResetStep) error {
		switch step {
		case publish.ResetManifestWritten:
			fault.Point("reset_manifest_written", boundary)
		case publish.ResetPublishedWritten:
			fault.Point("reset_published_written", boundary)
		case publish.ResetSlicesRemoved:
			fault.Point("reset_slices_removed", boundary)
		case publish.ResetABIIndexReplaced:
			fault.Point("reset_abi_index_replaced", boundary)
		}
		return nil
	}
}
