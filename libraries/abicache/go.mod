module github.com/greymass/roborovski/libraries/abicache

go 1.25.3

require (
	github.com/greymass/go-eosio v0.2.8
	github.com/greymass/roborovski/libraries/chain v1.0.3
	github.com/greymass/roborovski/libraries/coremanifest v1.0.3
)

replace (
	github.com/greymass/roborovski/libraries/chain => ../chain
	github.com/greymass/roborovski/libraries/coremanifest => ../coremanifest
)
