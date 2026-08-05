module github.com/smartwalle/dbr/examples

go 1.25.0

replace github.com/smartwalle/dbr v0.0.0 => ../

require (
	github.com/redis/go-redis/v9 v9.21.0
	github.com/smartwalle/dbr v0.0.0
)

require (
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/smartwalle/dotenv v0.0.2 // indirect
	go.uber.org/atomic v1.11.0 // indirect
)
