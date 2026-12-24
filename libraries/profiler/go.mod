module github.com/greymass/roborovski/libraries/profiler

go 1.25.3

require (
	github.com/google/pprof v0.0.0-20251213031049-b05bdaca462f
	github.com/greymass/roborovski/libraries/logger v1.0.3
)

replace github.com/greymass/roborovski/libraries/logger => ../logger
