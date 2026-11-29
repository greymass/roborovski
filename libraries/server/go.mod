module github.com/greymass/roborovski/libraries/server

go 1.25.3

replace (
	github.com/greymass/roborovski/libraries/encoding => ../encoding
	github.com/greymass/roborovski/libraries/enforce => ../enforce
	github.com/greymass/roborovski/libraries/logger => ../logger
)
