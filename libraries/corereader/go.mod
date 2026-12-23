module github.com/greymass/roborovski/libraries/corereader

go 1.25.3

require (
	github.com/greymass/roborovski/libraries/chain v0.0.0
	github.com/greymass/roborovski/libraries/compression v0.0.0
	github.com/greymass/roborovski/libraries/coremanifest v0.0.0
	github.com/greymass/roborovski/libraries/corestream v0.0.0
	github.com/greymass/roborovski/libraries/encoding v0.0.0
	github.com/greymass/roborovski/libraries/logger v0.0.0
	github.com/klauspost/compress v1.18.1
)

require (
	github.com/DataDog/zstd v1.5.7 // indirect
	github.com/greymass/roborovski/libraries/enforce v0.0.0 // indirect
	github.com/greymass/roborovski/libraries/server v0.0.0 // indirect
	github.com/json-iterator/go v1.1.12 // indirect
	github.com/modern-go/concurrent v0.0.0-20180306012644-bacd9c7ef1dd // indirect
	github.com/modern-go/reflect2 v1.0.2 // indirect
)

replace (
	github.com/greymass/roborovski/libraries/chain => ../chain
	github.com/greymass/roborovski/libraries/compression => ../compression
	github.com/greymass/roborovski/libraries/coremanifest => ../coremanifest
	github.com/greymass/roborovski/libraries/corestream => ../corestream
	github.com/greymass/roborovski/libraries/encoding => ../encoding
	github.com/greymass/roborovski/libraries/enforce => ../enforce
	github.com/greymass/roborovski/libraries/logger => ../logger
	github.com/greymass/roborovski/libraries/server => ../server
)
