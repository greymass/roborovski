module github.com/greymass/roborovski/services/roboutil

go 1.25.3

require (
	github.com/greymass/roborovski/libraries/config v1.0.5
	github.com/greymass/roborovski/libraries/logger v1.0.5
	github.com/greymass/roborovski/services/coreindex v1.0.5
)

require (
	github.com/DataDog/zstd v1.5.7 // indirect
	github.com/greymass/go-eosio v0.2.8 // indirect
	github.com/greymass/roborovski/libraries/abicache v1.0.5 // indirect
	github.com/greymass/roborovski/libraries/chain v1.0.5 // indirect
	github.com/greymass/roborovski/libraries/compression v1.0.5 // indirect
	github.com/greymass/roborovski/libraries/coremanifest v1.0.5 // indirect
	github.com/klauspost/compress v1.18.1 // indirect
)

replace (
	github.com/greymass/roborovski/libraries/abicache => ../../libraries/abicache
	github.com/greymass/roborovski/libraries/actionstream => ../../libraries/actionstream
	github.com/greymass/roborovski/libraries/chain => ../../libraries/chain
	github.com/greymass/roborovski/libraries/compression => ../../libraries/compression
	github.com/greymass/roborovski/libraries/config => ../../libraries/config
	github.com/greymass/roborovski/libraries/coremanifest => ../../libraries/coremanifest
	github.com/greymass/roborovski/libraries/corereader => ../../libraries/corereader
	github.com/greymass/roborovski/libraries/corestream => ../../libraries/corestream
	github.com/greymass/roborovski/libraries/encoding => ../../libraries/encoding
	github.com/greymass/roborovski/libraries/enforce => ../../libraries/enforce
	github.com/greymass/roborovski/libraries/fcraw => ../../libraries/fcraw
	github.com/greymass/roborovski/libraries/logger => ../../libraries/logger
	github.com/greymass/roborovski/libraries/openapi => ../../libraries/openapi
	github.com/greymass/roborovski/libraries/profiler => ../../libraries/profiler
	github.com/greymass/roborovski/libraries/server => ../../libraries/server
	github.com/greymass/roborovski/libraries/tracereader => ../../libraries/tracereader
	github.com/greymass/roborovski/services/coreindex => ../coreindex
)
