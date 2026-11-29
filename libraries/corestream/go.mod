module github.com/greymass/roborovski/libraries/corestream

go 1.25.3

require (
	github.com/greymass/roborovski/libraries/logger v0.0.0
	github.com/greymass/roborovski/libraries/server v0.0.0
)

replace (
	github.com/greymass/roborovski/libraries/logger => ../logger
	github.com/greymass/roborovski/libraries/server => ../server
)
