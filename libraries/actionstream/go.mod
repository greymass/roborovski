module github.com/greymass/roborovski/libraries/actionstream

go 1.25.3

require (
	github.com/greymass/roborovski/libraries/chain v1.0.3
	github.com/greymass/roborovski/libraries/logger v1.0.3
)

replace (
	github.com/greymass/roborovski/libraries/chain => ../chain
	github.com/greymass/roborovski/libraries/logger => ../logger
)
